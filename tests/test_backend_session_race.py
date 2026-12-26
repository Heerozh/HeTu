import asyncio
import contextlib
import itertools
from typing import cast
from unittest.mock import patch

import numpy as np
import pytest
from fixtures.backends import raw_hset
from fixtures.repo_impl import before_row_fetch, shadow_client

from hetu.common.snowflake_id import SnowflakeID
from hetu.data.backend import Backend, RaceCondition, UniqueViolation
from hetu.data.backend.redis_model import RedisModelClient

SnowflakeID().init(1, 0)


async def _read_master(backend: Backend, comp, name: str):
    """从 master 读一行（不受副本滞后影响），用来核对嵌套的两个事务谁提交成功了"""
    async with backend.session("pytest", 1) as session:
        session.only_master = True
        row = await session.using(comp).get(name=name)
        assert row is not None
        return row


async def test_version_race(item_ref, mod_auto_backend):
    from hetu.data.backend import RaceCondition

    # 测试竞态。两个事务的先后用嵌套 session 排定：外层先读，内层在其间整个提交，外层最后
    # 提交。不靠两个协程的 sleep 时间差——长 GC 冻住事件循环时先后会乱（见 test_unique_commit_race）
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    # 数据准备
    async with backend.session("pytest", 1) as session:
        item_repo = session.using(comp)
        row = comp.new_row()
        row.owner = 65535
        row.name = "Self"
        row.time = 233874
        await item_repo.insert(row)
        row.id = SnowflakeID().next_id()
        row.name = "ForUpdt"
        row.time += 1
        await item_repo.insert(row)
        row.id = SnowflakeID().next_id()
        row.name = "ForDel"
        row.time += 1
        await item_repo.insert(row)

    await backend.wait_for_synced()

    async def bump_owner(session, name):
        repo = session.using(comp)
        row = await repo.get(name=name)
        assert row
        row.owner = row.owner + 1  # type: ignore
        await repo.update(row)

    # 测试update_owner和read_only不应该激发RaceCondition：只读事务读过的行被别人改了也不报错
    async with backend.session("pytest", 1) as s1:
        assert len(await s1.using(comp).range("owner", 65535)) > 0
        async with backend.session("pytest", 1) as s2:
            await bump_owner(s2, "Self")
    assert (await _read_master(backend, comp, "Self")).owner == 65536

    # 测试update和del竞态是否激发race condition
    await backend.wait_for_synced()
    with pytest.raises(RaceCondition, match="Version"):
        async with backend.session("pytest", 1) as s1:
            repo = s1.using(comp)
            row = await repo.get(name="ForDel")
            assert row
            repo.delete(row.id)
            async with backend.session("pytest", 1) as s2:
                await bump_owner(s2, "ForDel")
    # 内层的修改提交了，外层的删除没有生效
    assert (await _read_master(backend, comp, "ForDel")).owner == 65536

    # 测试update和update竞态是否激发race condition
    await backend.wait_for_synced()
    with pytest.raises(RaceCondition, match="Version"):
        async with backend.session("pytest", 1) as s1:
            await bump_owner(s1, "ForUpdt")
            async with backend.session("pytest", 1) as s2:
                await bump_owner(s2, "ForUpdt")
    assert (await _read_master(backend, comp, "ForUpdt")).owner == 65536

    # 测试update和不同行update不应该冲突
    await backend.wait_for_synced()
    async with backend.session("pytest", 1) as s1:
        await bump_owner(s1, "ForUpdt")
        async with backend.session("pytest", 1) as s2:
            await bump_owner(s2, "Self")
    assert (await _read_master(backend, comp, "ForUpdt")).owner == 65537
    assert (await _read_master(backend, comp, "Self")).owner == 65537


async def test_stale_read_race(item_ref, mod_auto_backend):
    """
    测试陈旧读（stale read）场景：
    事务1先读行A的值，再用读到的值更新行B；
    在事务1提交前，事务2修改了行A。

    依据严格的事务语义（Snapshot/Serializable Isolation），
    事务1此时持有的是A的陈旧快照，提交时应抛出 RaceCondition。
    """
    from hetu.data.backend import RaceCondition

    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    # 数据准备：插入源行A 与目标行B
    async with backend.session("pytest", 1) as session:
        item_repo = session.using(comp)
        row_a = comp.new_row()
        row_a.owner = 1
        row_a.name = "SourceA"
        row_a.time = 100
        row_a.qty = 1
        await item_repo.insert(row_a)

        row_b = comp.new_row()
        row_b.id = SnowflakeID().next_id()
        row_b.owner = 2
        row_b.name = "TargetB"
        row_b.time = 101
        row_b.qty = 0
        await item_repo.insert(row_b)

    await backend.wait_for_synced()

    # 事务1（外层）先读A；事务2（内层）在此期间修改A并提交；然后事务1把A的旧值写入B。
    # 先后用嵌套 session 排定，不靠 sleep 时间差（见 test_version_race）
    with pytest.raises(RaceCondition):
        async with backend.session("pytest", 1) as s1:
            repo1 = s1.using(comp)
            a = await repo1.get(name="SourceA")
            assert a is not None
            stale_qty = int(a.qty)
            async with backend.session("pytest", 1) as s2:
                repo2 = s2.using(comp)
                a2 = await repo2.get(name="SourceA")
                assert a2 is not None
                a2.qty = a2.qty + 99  # type: ignore
                await repo2.update(a2)
            b = await repo1.get(name="TargetB")
            assert b is not None
            b.qty = stale_qty  # type: ignore
            await repo1.update(b)
    # 事务2对A的修改提交了，事务1写B被拒
    assert (await _read_master(backend, comp, "SourceA")).qty == 100
    assert (await _read_master(backend, comp, "TargetB")).qty == 0


async def test_stale_read_after_reverted_update_race(item_ref, mod_auto_backend):
    """
    读到的行改了又改回原值：提交时不发更新，但和只读的行一样要校验版本。别的事务在这期间
    改了它，本事务基于旧值做的决定照样判竞态（同 test_stale_read_race）
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    async with backend.session("pytest", 1) as session:
        item_repo = session.using(comp)
        for name, time in (("RevertA", 200), ("RevertB", 201)):
            row = comp.new_row()
            row.name, row.time, row.qty = name, time, 1
            await item_repo.insert(row)

    await backend.wait_for_synced()

    with pytest.raises(RaceCondition, match="Version"):
        async with backend.session("pytest", 1) as s1:
            repo1 = s1.using(comp)
            a = await repo1.get(name="RevertA")
            assert a is not None
            stale_qty = int(a.qty)
            a.qty = 50
            await repo1.update(a)
            a.qty = stale_qty
            await repo1.update(a)  # 改回原值
            async with backend.session("pytest", 1) as s2:
                repo2 = s2.using(comp)
                a2 = await repo2.get(name="RevertA")
                assert a2 is not None
                a2.qty = a2.qty + 99  # type: ignore
                await repo2.update(a2)
            b = await repo1.get(name="RevertB")
            assert b is not None
            b.qty = stale_qty + 1  # type: ignore
            await repo1.update(b)
    assert (await _read_master(backend, comp, "RevertA")).qty == 100
    assert (await _read_master(backend, comp, "RevertB")).qty == 1


async def test_reinserted_same_id_is_race(item_ref, mod_auto_backend):
    """
    同一个 id 删掉又插回来（显式 id、upsert(id=)、按 key 的未来调用都会这样）：读到旧行的事务
    提交时要判竞态，不能因为新行的版本号碰巧和旧行一样就放过（ABA）
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    async with backend.session("pytest", 1) as session:
        item_repo = session.using(comp)
        for name, time in (("AbaA", 210), ("AbaB", 211)):
            row = comp.new_row()
            row.name, row.time = name, time
            await item_repo.insert(row)

    await backend.wait_for_synced()
    a_id = int((await _read_master(backend, comp, "AbaA")).id)

    with pytest.raises(RaceCondition, match="Version"):
        async with backend.session("pytest", 1) as s1:
            repo1 = s1.using(comp)
            a = await repo1.get(id=a_id)
            assert a is not None
            async with backend.session("pytest", 1) as s2:
                repo2 = s2.using(comp)
                assert await repo2.get(id=a_id) is not None
                repo2.delete(a_id)
            async with backend.session("pytest", 1) as s3:
                again = comp.new_row(id_=a_id)
                again.name, again.time, again.qty = "AbaA", 212, 99
                await s3.using(comp).insert(again)
            b = await repo1.get(name="AbaB")
            assert b is not None
            b.qty = int(a.qty) + 1
            await repo1.update(b)
    assert (await _read_master(backend, comp, "AbaB")).qty == 1


async def test_version_wraps_at_int32_max(item_ref, mod_auto_backend):
    """_version 是 int32：一行累计改到上限后回绕，照样能读、能改。不回绕的话写进去的
    2147483648 下次读这一行解码就溢出，这行从此读不出来"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    row = comp.new_row()
    row.name, row.time = "Wrap", 220
    async with backend.session("pytest", 1) as session:
        await session.using(comp).insert(row)
    top = 2**31 - 1
    raw_hset(backend, item_ref, int(row.id), _version=str(top))

    for qty in (7, 8):
        async with backend.session("pytest", 1) as session:
            session.only_master = True
            repo = session.using(comp)
            got = await repo.get(id=int(row.id))
            assert got is not None
            got.qty = qty
            await repo.update(got)
    async with backend.session("pytest", 1) as session:
        session.only_master = True
        got = await session.using(comp).get(id=int(row.id))
        assert got is not None and got.qty == 8
        assert 0 < got._version < top


async def test_unique_commit_race(item_ref, mod_auto_backend):
    """
    提交时的 unique 冲突判定：盲写（本事务未曾 get 观察其不存在）撞上并发已提交的同值
    → 确定性 UniqueViolation，不重试（重跑事务体只会再写同一个值）。
    """
    from hetu.data.backend import UniqueViolation

    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    # 两个事务的先后用嵌套 session 排定：外层先开事务写入，内层整个提交完，外层退出时才
    # 提交。不能用两个协程靠 sleep 时间差排序——一次长 GC 冻住事件循环几百毫秒，醒来后
    # 两边会几乎同时进入提交，外层的唯一性 SELECT 看不到内层还没提交完的行，只能撞上
    # UNIQUE 约束变成 RaceCondition
    async def insert_row(session, uni_val):
        row = comp.new_row()
        row.owner = 874233
        row.name = str(uni_val)
        row.time = uni_val
        await session.using(comp).insert(row)

    # 测试insert不同的值应该没有竞态
    async with backend.session("pytest", 1) as s1:
        await insert_row(s1, 111111)
        async with backend.session("pytest", 1) as s2:
            await insert_row(s2, 111112)

    # 相同的time：后提交者是确定性冲突
    with pytest.raises(UniqueViolation, match="UNIQUE"):
        async with backend.session("pytest", 1) as s1:
            await insert_row(s1, 222222)
            async with backend.session("pytest", 1) as s2:
                await insert_row(s2, 222222)

    # 测试update提交时把不同行改成同一个unique值：后提交者是确定性冲突
    await backend.wait_for_synced()

    async def update_row(session, name):
        repo = session.using(comp)
        row = await repo.get(name=str(name))
        assert row
        row.time = 874233
        await repo.update(row)

    with pytest.raises(UniqueViolation, match="UNIQUE"):
        async with backend.session("pytest", 1) as s1:
            await update_row(s1, 111111)
            async with backend.session("pytest", 1) as s2:
                await update_row(s2, 111112)


async def test_update_to_value_set_by_concurrent_self_update_is_race(
    item_ref, mod_auto_backend
):
    """
    并发把本行改成了目标值：commit 的 unique 检查命中的是自身行，不能误判 UniqueViolation，
    应由版本检查报 RaceCondition（Redis：VER 排在 UNIQ 前；SQL：SELECT 跳过自身 → UPDATE
    rowcount 为 0）。
    """
    from hetu.data.backend import RaceCondition

    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as s:
        r = comp.new_row()
        r.name, r.time = "self", 1
        await s.using(comp).insert(r)
    await backend.wait_for_synced()

    with pytest.raises(RaceCondition, match="Version"):
        async with backend.session("pytest", 1) as s:
            s.only_master = True
            row = await s.using(comp).get(name="self")
            assert row is not None
            # 并发：另一事务先把同一行的 time 改成 5 并提交
            async with backend.session("pytest", 1) as s2:
                s2.only_master = True
                r2 = await s2.using(comp).get(name="self")
                assert r2 is not None
                r2.time = 5
                await s2.using(comp).update(r2)
            row.time = 5
            await s.using(comp).update(row)


async def test_update_or_insert_race(item_ref, mod_auto_backend):
    from hetu.data.backend import RaceCondition

    backend = mod_auto_backend()
    comp = item_ref.comp_cls

    # 测试update_or_insert UniqueViolation是否转化为了RaceCondition
    # 这其实是本地unique违反，但为了语义上正确，应该换成RaceCondition。
    # upsert 观察到不存在之后，另一个事务（内层）插入同名行并整个提交完，外层才提交
    # （先后用嵌套 session 排定，不靠 sleep 时间差，见 test_version_race）
    with pytest.raises(RaceCondition):
        async with (
            backend.session("pytest", 1) as s1,
            s1.using(comp).upsert(name="uni_vio") as row,
        ):
            async with backend.session("pytest", 1) as s2:
                intruder = comp.new_row()
                intruder.name = "uni_vio"
                intruder.qty = 7
                await s2.using(comp).insert(intruder)
            row.qty = 1
    assert (await _read_master(backend, comp, "uni_vio")).qty == 7


async def test_insert_after_get_none_is_race(item_ref, mod_auto_backend):
    """
    泛化自 upsert 的特例：若本事务先 `get(unique)` 观察到该值不存在，之后 `commit`
    时却发现远程已被并发插入，应判为 `RaceCondition`（基于过期快照的乐观并发失败），
    而非不可重试的 `UniqueViolation`。

    对照 `test_insert_unique`：未先 get、直接 insert 已存在数据，仍是确定性
    `UniqueViolation`。
    """
    from hetu.data.backend import RaceCondition

    backend = mod_auto_backend()
    comp = item_ref.comp_cls

    # 观察者（外层）先 get 到不存在；入侵者（内层）在其间插入并整个提交；观察者再插入
    # （先后用嵌套 session 排定，不靠 sleep 时间差，见 test_version_race）
    with pytest.raises(RaceCondition):
        async with backend.session("pytest", 1) as observer:
            observer.only_master = True  # 强制 master 读，避免 replica 延迟
            repo = observer.using(comp)
            # 观察到 name="zrc" 不存在
            assert await repo.get(name="zrc") is None
            async with backend.session("pytest", 1) as intruder:
                intruder.only_master = True
                row = comp.new_row()
                row.name = "zrc"
                row.time = 7770001  # time 取不同值，确保冲突只发生在 name 上
                await intruder.using(comp).insert(row)
            row = comp.new_row()
            row.name = "zrc"
            row.time = 7770002
            # 远程已被占用且本事务曾观察其不存在 → commit 时判 Race
            await repo.insert(row)
    assert (await _read_master(backend, comp, "zrc")).time == 7770001


async def test_retry_generator(item_ref, mod_auto_backend):
    import asyncio

    backend = mod_auto_backend()
    retry = 0

    async def write_task(name, sleep):
        async for attempt in backend.session("pytest", 1).retry(50):
            nonlocal retry
            retry += 1
            async with attempt as _session:
                _item_repo = _session.using(item_ref.comp_cls)
                async with _item_repo.upsert(name=name) as _row:
                    await asyncio.sleep(sleep)
                    _row.qty = (_row.qty or 1) + 1
                    _row.time = _row.id

    await asyncio.gather(
        write_task("a", 0.1),
        write_task("a", 0.2),
        write_task("a", 0.3),
        write_task("a", 0.4),
    )

    # 检查结果
    async with backend.session("pytest", 1) as session:
        item_repo = session.using(item_ref.comp_cls)
        row = await item_repo.get(name="a")
        assert row.qty == 5

    print("test_retry_generator retry:", retry)
    assert retry > 4  # 应该有重试发生


# ---------------------------------------------------------------------------
# range 的区间校验（防幻读）：写事务里 range 读过的区间，提交时若"同样的查询现在会返回
# 不同的行"就判竞态。见 docs/superpowers/specs/2026-09-24-range-phantom-check-design.md
# ---------------------------------------------------------------------------


def _item(comp, *, time: int, name: str, owner: int = 0, level: int = 1, **fields):
    """造一行 Item。time / name 是 unique 列，每行要给不同的值（name 最多 8 个字符）"""
    row = comp.new_row(id_=fields.pop("id_", None))
    row.owner, row.time, row.name, row.level = owner, time, name, level
    for key, value in fields.items():
        row[key] = value
    return row


async def _insert_rows(backend: Backend, comp, *rows) -> None:
    async with backend.session("pytest", 1) as session:
        for row in rows:
            await session.using(comp).insert(row)
    await backend.wait_for_synced()


async def _master_range(backend: Backend, comp, **query):
    async with backend.session("pytest", 1) as session:
        session.only_master = True
        return await session.using(comp).range(limit=-1, **query)


async def test_range_phantom_insert_is_race(item_ref, mod_auto_backend):
    """range 读空后决定插入，提交前别的事务往同一区间插了一行 → 本事务判竞态"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    with pytest.raises(RaceCondition, match="Range"):
        async with backend.session("pytest", 1) as s1:
            repo = s1.using(comp)
            assert len(await repo.range(owner=(7, 7), limit=-1)) == 0
            async with backend.session("pytest", 1) as s2:
                await s2.using(comp).insert(_item(comp, owner=7, time=1, name="other"))
            await repo.insert(_item(comp, owner=7, time=2, name="mine"))
    assert len(await _master_range(backend, comp, owner=(7, 7))) == 1


async def test_range_phantom_retry_converges(item_ref, mod_auto_backend):
    """朴素的"查不到就插、查到就加数量"：中途被并发插入同模板的行，重试后改走 update，
    最终只有一行、数量是两次之和"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    intruded = False
    async for attempt in backend.session("pytest", 1).retry(3):
        async with attempt as session:
            session.only_master = True  # 重试要读到内层刚提交的行，不等副本同步
            repo = session.using(comp)
            items = await repo.range(owner=(7, 7), limit=-1)
            hit = items[items.level == 3]  # level 当道具模板
            if not intruded:
                intruded = True
                async with backend.session("pytest", 1) as s2:
                    first = _item(comp, owner=7, level=3, qty=5, time=1, name="first")
                    await s2.using(comp).insert(first)
            if len(hit) == 0:
                second = _item(comp, owner=7, level=3, qty=2, time=2, name="second")
                await repo.insert(second)
            else:
                row = hit[0]
                row.qty += 2
                await repo.update(row)

    rows = await _master_range(backend, comp, owner=(7, 7))
    assert len(rows) == 1 and rows[0].qty == 7


async def test_range_insert_outside_no_race(item_ref, mod_auto_backend):
    """并发插入落在查询区间外，不算冲突"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    async with backend.session("pytest", 1) as s1:
        repo = s1.using(comp)
        assert len(await repo.range(owner=(7, 7), limit=-1)) == 0
        async with backend.session("pytest", 1) as s2:
            await s2.using(comp).insert(_item(comp, owner=8, time=1, name="other"))
        await repo.insert(_item(comp, owner=7, time=2, name="mine"))
    assert len(await _master_range(backend, comp, owner=(7, 7))) == 1


@pytest.mark.parametrize("desc", [False, True])
async def test_range_truncated_observes_returned_rows_only(
    item_ref, mod_auto_backend, desc
):
    """截断读（返回数 == limit）只观察到最后一个返回行为止：插在它外面不算冲突，插在里面算"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    await _insert_rows(
        backend, comp, *(_item(comp, time=t, name=f"t{t}") for t in (10, 20, 30, 40))
    )
    # 升序读到 10、20，观察 [0, 20]；降序读到 40、30，观察 [30, 100]
    outside, inside = (25, 35) if desc else (25, 15)

    async def read_then_insert(intruder_time: int):
        async with backend.session("pytest", 1) as s1:
            repo = s1.using(comp)
            rows = await repo.range(time=(0, 100), limit=2, desc=desc)
            assert list(rows.time) == ([40, 30] if desc else [10, 20])
            async with backend.session("pytest", 1) as s2:
                intruder = _item(comp, time=intruder_time, name=f"t{intruder_time}")
                await s2.using(comp).insert(intruder)
            mine = _item(comp, time=1000 + intruder_time, name=f"m{intruder_time}")
            await repo.insert(mine)

    await read_then_insert(outside)
    await backend.wait_for_synced()
    with pytest.raises(RaceCondition, match="Range"):
        await read_then_insert(inside)


async def test_range_own_writes_no_false_race(item_ref, mod_auto_backend):
    """本事务删掉 / 改走 range 返回的行、再往区间里插入：校验看的是写入前的状态，不误判"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    await _insert_rows(
        backend,
        comp,
        _item(comp, owner=5, time=1, name="a"),
        _item(comp, owner=5, time=2, name="b"),
    )

    async with backend.session("pytest", 1) as s1:
        repo = s1.using(comp)
        rows = await repo.range(owner=(5, 5), limit=-1)
        assert len(rows) == 2
        repo.delete(int(rows[0].id))
        moved = rows[1]
        moved.owner = 6
        await repo.update(moved)
        await repo.insert(_item(comp, owner=5, time=3, name="c"))
    assert list((await _master_range(backend, comp, owner=(5, 5))).name) == ["c"]


async def test_range_phantom_check_off(item_ref, mod_auto_backend):
    """phantom_check=False：只校验返回的行，不管区间里新增的行（同改动前的行为）"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    async with backend.session("pytest", 1) as s1:
        repo = s1.using(comp)
        rows = await repo.range(owner=(7, 7), limit=-1, phantom_check=False)
        assert len(rows) == 0
        async with backend.session("pytest", 1) as s2:
            await s2.using(comp).insert(_item(comp, owner=7, time=1, name="other"))
        await repo.insert(_item(comp, owner=7, time=2, name="mine"))
    assert len(await _master_range(backend, comp, owner=(7, 7))) == 2


async def test_range_read_only_unaffected(item_ref, mod_auto_backend):
    """只读事务不提交，区间被插入也不抛"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    async with backend.session("pytest", 1) as s1:
        repo = s1.using(comp)
        assert len(await repo.range(owner=(7, 7), limit=-1)) == 0
        async with backend.session("pytest", 1) as s2:
            await s2.using(comp).insert(_item(comp, owner=7, time=1, name="other"))


def _intrude_before_row_fetch(backend: Backend, intrude):
    """range 拿到 id 列表之后、取行之前，先跑一次 intrude(session) 并提交。用来构造"ZRANGE 与
    取行之间有行被改"（调用方的 session 要 only_master，用例要带 client_reads）"""

    async def intrude_and_commit():
        async with backend.session("pytest", 1) as intruder:
            intruder.only_master = True
            await intrude(intruder)

    return before_row_fetch(backend, intrude_and_commit)


@pytest.mark.parametrize("write", [True, False])
async def test_range_row_deleted_while_reading(
    item_ref, mod_auto_backend, write, client_reads
):
    """索引读到、取行时已被删的行：读到的不是任何一刻的区间，写事务判竞态；只读事务照旧"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    a = _item(comp, owner=6, time=1, name="a")
    b = _item(comp, owner=6, time=2, name="b")
    await _insert_rows(backend, comp, a, b)

    async def delete_b(session):
        repo = session.using(comp)
        assert await repo.get(id=int(b.id)) is not None
        repo.delete(int(b.id))

    async def read(then_write: bool):
        async with backend.session("pytest", 1) as s1:
            s1.only_master = True
            repo = s1.using(comp)
            with _intrude_before_row_fetch(backend, delete_b):
                rows = await repo.range(owner=(6, 6), limit=-1)
            assert list(rows.id) == [a.id]
            if then_write:
                await repo.insert(_item(comp, owner=9, time=3, name="c"))

    if write:
        with pytest.raises(RaceCondition, match="Inconsistent"):
            await read(True)
    else:
        await read(False)


async def test_range_row_swapped_while_reading(
    item_ref, mod_auto_backend, client_reads
):
    """取行之前一行被改出区间、同时另一行插进来（行数不变）：写事务也要判竞态"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    a = _item(comp, owner=6, time=1, name="a")
    b = _item(comp, owner=6, time=2, name="b")
    await _insert_rows(backend, comp, a, b)

    async def swap(session):
        repo = session.using(comp)
        row = await repo.get(id=int(a.id))
        assert row is not None
        row.owner = 60
        await repo.update(row)
        await repo.insert(_item(comp, owner=6, time=3, name="c"))

    with pytest.raises(RaceCondition):
        async with backend.session("pytest", 1) as s1:
            s1.only_master = True
            repo = s1.using(comp)
            with _intrude_before_row_fetch(backend, swap):
                assert len(await repo.range(owner=(6, 6), limit=-1)) == 2
            await repo.insert(_item(comp, owner=9, time=4, name="d"))


async def test_range_reads_ids_and_rows_on_same_node(
    item_ref, mod_auto_backend, client_reads
):
    """range 查 id 与取行要落在同一个节点：两次各自随机选节点的话，节点间复制进度不同，
    取行时读不到或读到旧版本，会被读取一致性核对误判成竞态"""
    from unittest.mock import PropertyMock

    from hetu.data.backend.session import Session

    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    await _insert_rows(backend, comp, _item(comp, owner=6, time=1, name="a"))

    master = cast(RedisModelClient, backend.master)
    reads: list[tuple[str, str]] = []

    def node(name: str) -> RedisModelClient:
        """master 的替身，当成叫 name 的"节点"，记下在它上面做了哪种读"""

        def recorded(method: str):
            original = getattr(master, method)

            def read(*args):
                reads.append((name, method))
                return original(*args)

            return read

        methods = ("zrange_bylex_", "hgetall_many_", "zlexcount_")
        return shadow_client(master, **{m: recorded(m) for m in methods})

    nodes = itertools.cycle([node("A"), node("B")])
    with patch.object(
        Session, "master_or_servant", new_callable=PropertyMock, side_effect=nodes
    ):
        async with backend.session("pytest", 1) as s1:
            rows = await s1.using(comp).range(owner=(6, 6), limit=-1)
    assert len(rows) == 1
    assert reads == [("A", "zrange_bylex_"), ("A", "hgetall_many_")]


async def test_orphan_index_member_raises_inconsistent_range_read(
    item_ref, mod_auto_backend
):
    """索引里残留了已经不存在的行（比如维护脚本只删了行 key、没删索引）：range 读到它的
    写事务抛 InconsistentRangeRead，带上组件、索引和 id，上层据此判断是不是一直卡在同一行"""
    from hetu.data.backend import InconsistentRangeRead

    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    ghost = _item(comp, owner=6, time=1, name="ghost")
    await _insert_rows(backend, comp, ghost)
    backend.get_table_maintenance().delete_row(item_ref, int(ghost.id))
    await backend.wait_for_synced()

    with pytest.raises(InconsistentRangeRead) as exc_info:
        async with backend.session("pytest", 1) as s1:
            repo = s1.using(comp)
            assert len(await repo.range(owner=(6, 6), limit=-1)) == 0
            await repo.insert(_item(comp, owner=9, time=2, name="mine"))
    err = exc_info.value
    assert (err.comp_name, err.index_name, err.row_id) == ("Item", "owner", ghost.id)


async def test_range_reread_after_phantom_is_race(item_ref, mod_auto_backend):
    """同一事务两次读同一区间、中间被插入：两次结果不同，写事务判竞态"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    with pytest.raises(RaceCondition):
        async with backend.session("pytest", 1) as s1:
            s1.only_master = True
            repo = s1.using(comp)
            assert len(await repo.range(owner=(3, 3), limit=-1)) == 0
            async with backend.session("pytest", 1) as s2:
                await s2.using(comp).insert(_item(comp, owner=3, time=1, name="other"))
            assert len(await repo.range(owner=(3, 3), limit=-1)) == 1
            await repo.insert(_item(comp, owner=99, time=2, name="mine"))


def _rendezvous(parties: int):
    """
    碰头点：先到的等到 `parties` 个都到齐再一起往下走。

    等待有上限：万一某个提交走不到碰头点（比如被别的写锁挡住），不能一直等，否则两边互相
    等死。
    """
    arrived = 0
    everyone = asyncio.Event()

    async def meet():
        nonlocal arrived
        arrived += 1
        if arrived >= parties:
            everyone.set()
        try:
            await asyncio.wait_for(everyone.wait(), timeout=2)
        except TimeoutError:
            pass

    return meet


def _meet_between_check_and_write(backend: Backend, parties: int = 2):
    """
    让每个提交在提交脚本之前碰头：先到的等其他提交也到齐，再一起提交，构造同时提交。Redis 的
    Lua、SQLite 的写事务里校验与写入原子执行，交错不进去，后执行的那个一定看得到先执行的写入。
    """
    master = backend.master
    assert isinstance(master, RedisModelClient)
    meet = _rendezvous(parties)
    orig_commit_script = master.commit_script_

    async def commit_script_(keys, args):
        await meet()
        return await orig_commit_script(keys, args)

    return patch.object(master, "commit_script_", new=commit_script_)


def _raise_unexpected(results, *expected: type[BaseException]) -> None:
    """gather(return_exceptions=True) 的结果里有预期之外的异常，原样抛出"""
    for r in results:
        if isinstance(r, BaseException) and not isinstance(r, expected):
            raise r


async def test_range_phantom_interleaved_commits(item_ref, mod_auto_backend):
    """
    两个事务都读空同一区间、各插一行，同时提交：只能成功一个，另一个判竞态。嵌套 session 的
    用例只覆盖了先后提交，这里覆盖同时提交。
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    async def read_empty_then_insert(n: int):
        async with backend.session("pytest", 1) as session:
            repo = session.using(comp)
            if len(await repo.range(owner=(7, 7), limit=-1)) != 0:
                raise RuntimeError("两个事务都应读到空区间")
            await repo.insert(_item(comp, owner=7, time=n, name=f"t{n}"))

    with _meet_between_check_and_write(backend):
        results = await asyncio.gather(
            read_empty_then_insert(1),
            read_empty_then_insert(2),
            return_exceptions=True,
        )
    _raise_unexpected(results, RaceCondition)
    assert len(await _master_range(backend, comp, owner=(7, 7))) == 1
    assert sum(isinstance(r, RaceCondition) for r in results) == 1


async def test_write_skew_interleaved_commits(item_ref, mod_auto_backend):
    """
    写偏斜：两个事务各读一行、改另一行（都依赖自己读到的那行没变），同时提交：只能成功一个，
    另一个判竞态（纯读行的版本和写入在同一个原子提交里校验）。
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    a = _item(comp, time=1, name="a")
    b = _item(comp, time=2, name="b")
    await _insert_rows(backend, comp, a, b)

    async def read_one_bump_other(read_id: int, write_id: int):
        async with backend.session("pytest", 1) as session:
            repo = session.using(comp)
            assert await repo.get(id=read_id) is not None
            row = await repo.get(id=write_id)
            assert row is not None
            row.qty += 1
            await repo.update(row)

    with _meet_between_check_and_write(backend):
        results = await asyncio.gather(
            read_one_bump_other(int(a.id), int(b.id)),
            read_one_bump_other(int(b.id), int(a.id)),
            return_exceptions=True,
        )
    _raise_unexpected(results, RaceCondition)
    assert sum(isinstance(r, RaceCondition) for r in results) == 1


async def test_unique_blind_insert_interleaved_commits(item_ref, mod_auto_backend):
    """
    两个事务都没读过、直接插同一个 unique 值，同时提交：一个成功，另一个是确定性的
    UniqueViolation（本事务没观察过这个值不存在，重试没用）。
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    async def blind_insert(n: int):
        async with backend.session("pytest", 1) as session:
            await session.using(comp).insert(_item(comp, time=n, name="dup"))

    with _meet_between_check_and_write(backend):
        results = await asyncio.gather(
            blind_insert(1), blind_insert(2), return_exceptions=True
        )
    _raise_unexpected(results, RaceCondition, UniqueViolation)
    assert sum(isinstance(r, UniqueViolation) for r in results) == 1
    assert not any(isinstance(r, RaceCondition) for r in results)
    assert len(await _master_range(backend, comp, name=("dup", "dup"))) == 1


async def test_opposite_order_updates_interleaved_commits(item_ref, mod_auto_backend):
    """两个事务以相反的顺序更新同样两行，同时提交：一个成功，另一个判竞态（重试即可）"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    a = _item(comp, time=1, name="a")
    b = _item(comp, time=2, name="b")
    await _insert_rows(backend, comp, a, b)

    async def bump_both(first: int, second: int):
        async with backend.session("pytest", 1) as session:
            repo = session.using(comp)
            rows = [await repo.get(id=first), await repo.get(id=second)]
            for row in rows:
                assert row is not None
                row.qty += 1
                await repo.update(row)

    with _meet_between_check_and_write(backend):
        results = await asyncio.gather(
            bump_both(int(a.id), int(b.id)),
            bump_both(int(b.id), int(a.id)),
            return_exceptions=True,
        )
    _raise_unexpected(results, RaceCondition)
    assert sum(isinstance(r, RaceCondition) for r in results) == 1


async def test_nonunique_get_none_then_insert_is_race(item_ref, mod_auto_backend):
    """非 unique 列 get 读空后插入，被并发插入同值的行 → 判竞态"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    with pytest.raises(RaceCondition, match="Range"):
        async with backend.session("pytest", 1) as s1:
            repo = s1.using(comp)
            assert await repo.get(owner=9) is None
            async with backend.session("pytest", 1) as s2:
                await s2.using(comp).insert(_item(comp, owner=9, time=1, name="other"))
            await repo.insert(_item(comp, owner=9, time=2, name="mine"))


async def test_nonunique_get_skips_row_deleted_in_txn(item_ref, mod_auto_backend):
    """非 unique 列 get：索引里排在前面的同值行已被本事务删掉，要返回后面那行匹配的。
    返回 None 的话，"get 为 None 就 insert"会插出重复"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    await _insert_rows(
        backend,
        comp,
        _item(comp, owner=5, time=1, name="x"),
        _item(comp, owner=5, time=2, name="y"),
    )

    async with backend.session("pytest", 1) as s1:
        s1.only_master = True
        repo = s1.using(comp)
        first = await repo.get(owner=5)
        assert first is not None
        repo.delete(int(first.id))
        second = await repo.get(owner=5)
        assert second is not None and second.id != first.id


async def test_get_skips_row_moved_in_txn(item_ref, mod_auto_backend):
    """本事务把命中的行改走了索引值：再 get 旧值不能返回它（它已经不匹配了），要返回别的
    匹配行；unique 列没有别的匹配行，读空"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    await _insert_rows(
        backend,
        comp,
        _item(comp, owner=5, time=1, name="x"),
        _item(comp, owner=5, time=2, name="y"),
    )

    async with backend.session("pytest", 1) as s1:
        s1.only_master = True
        repo = s1.using(comp)
        first = await repo.get(owner=5)
        assert first is not None
        old_name = str(first.name)
        first.owner, first.name = 6, "moved"
        await repo.update(first)
        second = await repo.get(owner=5)
        assert second is not None and second.owner == 5 and second.id != first.id
        assert await repo.get(name=old_name) is None


async def test_nonunique_get_none_after_deleting_all_then_insert_is_race(
    item_ref, mod_auto_backend
):
    """本事务删掉了这个值上仅有的一行，get 读空后插入，被并发插入同值的行 → 判竞态。
    读空要校验整个值上没有别的行，不能只看到被删的那一行为止"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    await _insert_rows(backend, comp, _item(comp, owner=5, time=1, name="x"))

    with pytest.raises(RaceCondition, match="Range"):
        async with backend.session("pytest", 1) as s1:
            s1.only_master = True
            repo = s1.using(comp)
            row = await repo.get(owner=5)
            assert row is not None
            repo.delete(int(row.id))
            assert await repo.get(owner=5) is None
            async with backend.session("pytest", 1) as s2:
                await s2.using(comp).insert(_item(comp, owner=5, time=2, name="z"))
            await repo.insert(_item(comp, owner=5, time=3, name="w"))


async def test_nonunique_get_hit_then_insert_after_no_race(item_ref, mod_auto_backend):
    """非 unique 列 get 命中是 limit=1 的截断读：新插入的同值行（id 更大）排在它后面，不算冲突"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    await _insert_rows(backend, comp, _item(comp, owner=2, time=1, name="a"))

    async with backend.session("pytest", 1) as s1:
        repo = s1.using(comp)
        row = await repo.get(owner=2)
        assert row is not None
        async with backend.session("pytest", 1) as s2:
            await s2.using(comp).insert(_item(comp, owner=2, time=2, name="b"))
        row.qty = 3
        await repo.update(row)


async def test_nonunique_get_hit_ignores_rows_sorting_before(
    item_ref, mod_auto_backend
):
    """get 命中只保护返回的那一行：之后插入的同值行即使排在它前面（id 更小），也不算冲突。
    get 的约定是"返回一行匹配的"，不是"第一行"；省掉这次区间校验（每次约 1.3µs master）"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    hit = _item(comp, owner=2, time=1, name="hit")
    await _insert_rows(backend, comp, hit)

    async with backend.session("pytest", 1) as s1:
        repo = s1.using(comp)
        row = await repo.get(owner=2)
        assert row is not None and row.id == hit.id
        async with backend.session("pytest", 1) as s2:
            # 位数相同、数值更小：两个后端都排在命中行前面
            before = _item(comp, owner=2, time=2, name="before", id_=int(hit.id) - 1)
            await s2.using(comp).insert(before)
        row.qty = 3
        await repo.update(row)


async def test_nonunique_get_hit_moved_while_reading_is_race(
    item_ref, mod_auto_backend, client_reads
):
    """get 命中仍要核对读取一致性：取行前命中的行被改走（读回的行已不满足查询），写事务判竞态"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    a = _item(comp, owner=2, time=1, name="a")
    await _insert_rows(backend, comp, a)

    async def move_a(session):
        repo = session.using(comp)
        row = await repo.get(id=int(a.id))
        assert row is not None
        row.owner = 20
        await repo.update(row)

    with pytest.raises(RaceCondition, match="Inconsistent|Range"):
        async with backend.session("pytest", 1) as s1:
            s1.only_master = True
            repo = s1.using(comp)
            with _intrude_before_row_fetch(backend, move_a):
                row = await repo.get(owner=2)
            assert row is not None and row.owner == 20  # 读回的已经被改走了
            await repo.insert(_item(comp, owner=9, time=3, name="c"))


async def test_range_float_index_truncated_commits(item_ref, mod_auto_backend):
    """float32 索引上的截断读，没有并发写时一次提交成功（不能拿读回的浮点值做等值比较，
    MariaDB 的单精度 FLOAT 会对不上，变成永远失败的重试）"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    await _insert_rows(
        backend,
        comp,
        *(
            _item(comp, time=i, name=f"f{i}", model=m)
            for i, m in enumerate((0.1, 0.2, 0.3), 1)
        ),
    )

    async with backend.session("pytest", 1) as s1:
        repo = s1.using(comp)
        assert len(await repo.range(model=(0.0, 1.0), limit=2)) == 2
        await repo.insert(_item(comp, time=10, name="x", model=5.0))


async def test_range_blind_insert_existing_id_is_violation(item_ref, mod_auto_backend):
    """盲插一个已存在的显式 id、之后 range 又读到它：仍是确定性的 UniqueViolation，
    不能被区间校验变成竞态（重跑事务体只会再插同一个 id，无限重试）"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    existing = _item(comp, owner=4, time=1, name="x")
    await _insert_rows(backend, comp, existing)

    with pytest.raises(UniqueViolation):
        async with backend.session("pytest", 1) as s1:
            repo = s1.using(comp)
            dup = _item(comp, owner=4, time=2, name="dup", id_=int(existing.id))
            await repo.insert(dup)
            assert len(await repo.range(owner=(4, 4), limit=-1)) == 1


async def test_unique_absent_then_delete_same_value_is_race(item_ref, mod_auto_backend):
    """get(name=v) 读空，之后又读到并删掉一行 name=v 的行、插入自己的 v：读集前后矛盾，判竞态。
    unique 检查不算本事务删掉的行，所以这种情况不能省掉区间校验"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    with pytest.raises(RaceCondition):
        async with backend.session("pytest", 1) as s1:
            s1.only_master = True
            repo = s1.using(comp)
            assert await repo.get(name="v") is None
            theirs = _item(comp, time=1, name="v")
            async with backend.session("pytest", 1) as s2:
                await s2.using(comp).insert(theirs)
            assert await repo.get(id=int(theirs.id)) is not None
            repo.delete(int(theirs.id))
            await repo.insert(_item(comp, time=2, name="v"))


# ---------------------------------------------------------------------------
# 同一事务里并发读写（asyncio.gather）：读的结果以返回那一刻的缓存为准，读的期间别的协程写的都算，和它们先
# 做完再读一样（见 native/src/repo.cpp 的 IndexRead）
# ---------------------------------------------------------------------------


def _ids(result) -> list[int]:
    """get 返回的一行 / None、range 返回的 recarray，统一成 id 列表"""
    if result is None:
        return []
    if isinstance(result, np.record):
        return [int(result.id)]
    return [int(i) for i in result.id]


def _readers(a):
    """读同一行（a）的几种普通读；owner=6 上可能还有别的行，a 的 model 要和它们都不同"""
    return {
        "get_by_id": lambda repo: repo.get_by_id(int(a.id)),
        "get_id": lambda repo: repo.get(id=int(a.id)),
        "get_unique": lambda repo: repo.get(name=str(a.name)),
        "get_time": lambda repo: repo.get(time=int(a.time)),  # 也是 unique 列
        "get_nonunique": lambda repo: repo.get(model=float(a.model)),
        "range": lambda repo: repo.range(owner=(6, 6), limit=-1),
    }


@contextlib.contextmanager
def _meet_at_row_fetch(
    backend: Backend, parties: int = 2, method: str = "hgetall_many_"
):
    """每个读在取行（按 id 读、range 都是 master 的 hgetall_many_）之前碰头：都查过缓存、都没命中
    之后才一起去读库。method 给 "zrange_bylex_" 就是查索引之前。调用方的 session 要 only_master，用例要带
    client_reads"""
    master = cast(RedisModelClient, backend.master)
    read = getattr(master, method)
    meet = _rendezvous(parties)
    arrived = 0

    async def met(*args):
        nonlocal arrived
        arrived += 1
        await meet()
        return await read(*args)

    with patch.object(master, method, new=met):
        yield
    assert arrived == parties, "没有都去读，用例没测到想测的"


@pytest.mark.parametrize(
    "first, second",
    [
        ("get_by_id", "get_by_id"),
        ("get_by_id", "get_id"),
        ("get_unique", "get_time"),
        ("get_nonunique", "get_nonunique"),
        ("get_nonunique", "get_by_id"),
        ("range", "range"),
        ("get_by_id", "range"),
        ("range", "get_unique"),
        ("range", "get_nonunique"),
    ],
)
async def test_gather_reads_same_row(
    item_ref, mod_auto_backend, first, second, client_reads
):
    """两个读并发读同一行：都读得到，后读完的以缓存里已有的为准，缓存里这一行只有一份，提交时
    只校验一次"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    a = _item(comp, owner=6, time=1, name="a", model=1.5)
    b = _item(comp, owner=6, time=2, name="b")
    await _insert_rows(backend, comp, a, b)
    readers = _readers(a)

    async with backend.session("pytest", 1) as s1:
        s1.only_master = True
        repo = s1.using(comp)
        with _meet_at_row_fetch(backend):
            r1, r2 = await asyncio.gather(readers[first](repo), readers[second](repo))
        assert int(a.id) in _ids(r1) and int(a.id) in _ids(r2)
        read_ids = set(_ids(r1)) | set(_ids(r2))
        assert set(s1.idmap.get_clean_rows()[repo.ref]) == read_ids
        assert len(s1.idmap.filter(repo.ref)) == len(read_ids)  # 每行只有一份
        await repo.insert(_item(comp, owner=9, time=3, name="c"))


@pytest.mark.parametrize(
    "reader", ["get_by_id", "get_unique", "get_nonunique", "range"]
)
@pytest.mark.parametrize("action", ["update", "delete"])
async def test_read_returns_row_changed_in_txn_during_fetch(
    item_ref, mod_auto_backend, reader, action, client_reads
):
    """读库期间，同一事务的别的协程把这一行读进来并改了（非查询列）/ 删了：读回来以缓存为准，
    返回改后的值、None、不在结果里，同顺序执行时命中缓存"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    a = _item(comp, owner=6, time=1, name="a", qty=1, model=1.5)
    await _insert_rows(backend, comp, a)
    read = _readers(a)[reader]

    async with backend.session("pytest", 1) as s1:
        s1.only_master = True
        repo = s1.using(comp)

        async def meddle():
            row = await repo.get(id=int(a.id))
            assert row is not None
            if action == "update":
                row.qty = 7
                await repo.update(row)
            else:
                repo.delete(int(a.id))

        with before_row_fetch(backend, meddle):
            result = await read(repo)
        if action == "update":
            assert _ids(result) == [int(a.id)]
            row = result if isinstance(result, np.record) else result[0]
            assert row.qty == 7
        else:
            assert _ids(result) == []


@pytest.mark.parametrize("reader", ["get_by_id", "range"])
async def test_read_keeps_cached_version_if_row_changed_between_reads(
    item_ref, mod_auto_backend, reader, client_reads
):
    """先到的读放进缓存的是旧版本，后到的读回的是别的事务改过的新版本：以缓存为准（版本号分不出
    新旧，读回的也可能来自更落后的副本），提交时缓存那份的 VER 判竞态"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    a = _item(comp, owner=6, time=1, name="a", qty=1)
    await _insert_rows(backend, comp, a)
    read = _readers(a)[reader]

    with pytest.raises(RaceCondition):
        async with backend.session("pytest", 1) as s1:
            s1.only_master = True
            repo = s1.using(comp)

            async def meddle():
                row = await repo.get(id=int(a.id))
                assert row is not None and row.qty == 1
                async with backend.session("pytest", 1) as s2:
                    s2.only_master = True
                    theirs = await s2.using(comp).get(id=int(a.id))
                    assert theirs is not None
                    theirs.qty = 2
                    await s2.using(comp).update(theirs)

            with before_row_fetch(backend, meddle):
                result = await read(repo)
            row = result if isinstance(result, np.record) else result[0]
            assert row.qty == 1
            await repo.insert(_item(comp, owner=9, time=3, name="c"))


async def test_id_read_returns_none_if_marked_absent_during_fetch(
    item_ref, mod_auto_backend, client_reads
):
    """按 id 读，读库期间同一事务的别的协程读空登记了这个 id、随后它被别的事务插入：读回来以
    读空记录为准，返回 None，读回的行不进缓存，同顺序执行时命中读空记录"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    late = _item(comp, owner=6, time=1, name="late", id_=987654321)

    async with backend.session("pytest", 1) as s1:
        s1.only_master = True
        repo = s1.using(comp)

        async def meddle():
            assert await repo.get(id=int(late.id)) is None
            async with backend.session("pytest", 1) as s2:
                s2.only_master = True
                await s2.using(comp).insert(late)

        with before_row_fetch(backend, meddle):
            assert await repo.get(id=int(late.id)) is None
        assert s1.idmap.get(repo.ref, int(late.id)) == (None, None)


@pytest.mark.parametrize("desc", [False, True])
async def test_range_orders_cached_and_fetched_rows(
    item_ref, mod_auto_backend, desc, client_reads
):
    """range 读库期间，同一事务的别的协程只把中间那一行读进了缓存：重新查缓存后，缓存里的和
    读回的按索引顺序排好，值和库里一样，缓存里每行只有一份"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    a = _item(comp, time=1, name="a", qty=1)
    b = _item(comp, time=2, name="b", qty=2)
    c = _item(comp, time=3, name="c", qty=3)
    await _insert_rows(backend, comp, a, b, c)

    async with backend.session("pytest", 1) as s1:
        s1.only_master = True
        repo = s1.using(comp)

        async def meddle():
            assert await repo.get(id=int(b.id)) is not None

        with before_row_fetch(backend, meddle):
            result = await repo.range(time=(1, 3), limit=-1, desc=desc)
        expected = [c, b, a] if desc else [a, b, c]
        assert _ids(result) == [int(r.id) for r in expected]
        assert result.qty.tolist() == [int(r.qty) for r in expected]
        assert set(s1.idmap.get_clean_rows()[repo.ref]) == {int(r.id) for r in expected}
        assert len(s1.idmap.filter(repo.ref)) == len(expected)  # 每行只有一份


async def test_range_skips_own_insert_deleted_during_fetch(
    item_ref, mod_auto_backend, client_reads
):
    """本事务 insert 的行 p 在区间里；range 读库期间，同一事务的别的协程把要读回的 x 读进了
    缓存（触发重新查缓存）、又删了 p：重新查缓存后 p 成了"缓存里没有"，但它没去读库，结果里
    不该有它（同先删再读），不能按读回的行去填它的位置"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    x = _item(comp, owner=6, time=1, name="x")
    await _insert_rows(backend, comp, x)

    async with backend.session("pytest", 1) as s1:
        s1.only_master = True
        repo = s1.using(comp)
        p = _item(comp, owner=6, time=2, name="p")
        await repo.insert(p)

        async def meddle():
            assert await repo.get(id=int(x.id)) is not None
            repo.delete(int(p.id))

        with before_row_fetch(backend, meddle):
            result = await repo.range(owner=(6, 6), limit=-1)
        assert _ids(result) == [int(x.id)]
        assert int(result[0].time) == 1


@pytest.mark.parametrize("cached", [1, 3], ids=["some_cached", "all_cached"])
async def test_range_returns_rows_as_they_are_now(item_ref, mod_auto_backend, cached):
    """
    range 等回复时，同一事务的别的协程一直在改一行已经在缓存里的：交回来的要是它此刻的样子。交回旧的，调用方接着改完
    update 回去，就把别的协程的修改盖掉了。每一轮事件循环都改一次，读停在哪一步都撞得上
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    rows = [_item(comp, owner=6, time=i, name=f"n{i}", qty=0) for i in range(3)]
    await _insert_rows(backend, comp, *rows)
    busy = int(rows[0].id)

    async with backend.session("pytest", 1) as s1:
        s1.only_master = True
        repo = s1.using(comp)
        for row in rows[:cached]:
            assert await repo.get(id=int(row.id)) is not None
        changes = 0

        async def keep_changing():
            nonlocal changes
            while True:
                row = await repo.get(id=busy)  # 命中缓存，不让出
                assert row is not None
                row.qty += 1
                await repo.update(row)
                changes += 1
                await asyncio.sleep(0)

        other = asyncio.create_task(keep_changing())
        await asyncio.sleep(0)
        result = await repo.range(owner=(6, 6), limit=-1)
        other.cancel()
        assert sorted(_ids(result)) == sorted(int(row.id) for row in rows)
        (mine,) = result[result.id == busy]
        assert mine.qty == changes > 0
        mine.qty += 1000
        await repo.update(mine)
    assert (await _read_master(backend, comp, "n0")).qty == changes + 1000


async def test_range_never_returns_deleted_rows(item_ref, mod_auto_backend):
    """同上，别的协程删掉了已经在缓存里的一行：删了的不能再交回来。从读刚开始到读完，每个时刻各删一次"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    rows = [_item(comp, owner=6, time=i, name=f"n{i}") for i in range(2)]
    await _insert_rows(backend, comp, *rows)
    gone, kept = (int(row.id) for row in rows)

    for steps in itertools.count(1):
        session = backend.session("pytest", 1)
        async with session:
            session.only_master = True
            repo = session.using(comp)
            assert await repo.get(id=gone) is not None
            read = asyncio.create_task(repo.range(owner=(6, 6), limit=-1))
            for _ in range(steps):
                await asyncio.sleep(0)
            if finished := read.done():
                assert sorted(_ids(await read)) == sorted((gone, kept))
            else:
                repo.delete(gone)
                assert _ids(await read) == [kept]
            session.discard()
        if finished:
            break


@pytest.mark.parametrize("action", ["delete", "move"])
@pytest.mark.parametrize("reader", ["get", "range", "range desc"])
async def test_limited_read_replaces_row_taken_by_sibling(
    item_ref, mod_auto_backend, reader, action, client_reads
):
    """
    截断读（get 就是只取一行）等回复时，别的协程把它读到的第一行删了、改走了：换成后面的行，不能少给。get 返回 None 的话，
    调用方以为没有就去插入了
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    rows = [_item(comp, owner=6, time=i, name=f"n{i}") for i in range(4)]
    await _insert_rows(backend, comp, *rows)
    if reader == "range desc":
        rows.reverse()
    first, *rest = (int(row.id) for row in rows)

    async with backend.session("pytest", 1) as s1:
        s1.only_master = True
        repo = s1.using(comp)

        async def take_first():
            row = await repo.get(id=first)
            assert row is not None
            if action == "delete":
                repo.delete(first)
            else:
                row.owner = 7
                await repo.update(row)

        with before_row_fetch(backend, take_first):
            if reader == "get":
                assert _ids(await repo.get(owner=6)) == rest[:1]
            else:
                read = repo.range(owner=(6, 6), limit=2, desc=reader == "range desc")
                assert _ids(await read) == rest[:2]
    left = await _master_range(backend, comp, owner=(6, 6))
    assert sorted(_ids(left)) == sorted(rest)


async def test_gather_insert_if_absent(item_ref, mod_auto_backend, client_reads):
    """
    两个协程都是"没有就插入"，一起去查、库里都没有：先回来的插入了，后回来的要看得见，不能再插一行。owner 列不唯一，多插了没人拦
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    async with backend.session("pytest", 1) as s1:
        s1.only_master = True
        repo = s1.using(comp)

        async def ensure(name: str) -> str:
            found = await repo.get(owner=6)
            if found is None:
                await repo.insert(_item(comp, owner=6, time=ord(name), name=name))
                return name
            return str(found.name)

        with _meet_at_row_fetch(backend, method="zrange_bylex_"):
            names = await asyncio.gather(ensure("a"), ensure("b"))
    assert names[0] == names[1]
    assert (await _master_range(backend, comp, owner=(6, 6))).name.tolist() == names[:1]


@pytest.mark.parametrize("limit", [2, -1])
async def test_range_includes_row_written_by_sibling(
    item_ref, mod_auto_backend, limit, client_reads
):
    """range 等回复时，别的协程插入了一行、改进来一行：按顺序排在结果里，照样占 limit 的名额"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    rows = [_item(comp, time=i, name=f"n{i}") for i in (10, 30, 50, 90)]
    await _insert_rows(backend, comp, *rows)

    async with backend.session("pytest", 1) as s1:
        s1.only_master = True
        repo = s1.using(comp)

        async def write():
            await repo.insert(_item(comp, time=20, name="new"))
            row = await repo.get(id=int(rows[3].id))
            assert row is not None
            row.time = 5
            await repo.update(row)

        with before_row_fetch(backend, write):
            got = await repo.range(time=(1, 60), limit=limit)
        times = [5, 10, 20, 30, 50]
        assert got.time.tolist() == (times[:limit] if limit > 0 else times)


async def test_range_gets_stored_row_back_if_sibling_drops_insert(
    item_ref, mod_auto_backend, client_reads
):
    """
    本事务 insert 的 id 库里已经有了，顶替了库里那行；range 等回复时别的协程又把 insert 的撤掉，库里那行要回到结果里。少了它提交
    照样成功：insert 的没了，没有主键可查
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    rows = [_item(comp, owner=6, time=i, name=f"n{i}") for i in range(4)]
    await _insert_rows(backend, comp, *rows)
    taken = int(rows[1].id)

    async with backend.session("pytest", 1) as s1:
        s1.only_master = True
        repo = s1.using(comp)
        await repo.insert(_item(comp, owner=6, time=99, name="mine", id_=taken))

        async def undo():
            repo.delete(taken)

        with before_row_fetch(backend, undo):
            got = await repo.range(owner=(6, 6), limit=-1)
        assert got.time.tolist() == [0, 1, 2, 3]
        await repo.insert(_item(comp, owner=9, time=100, name="other"))


async def test_range_limit_holds_if_sibling_reverts(
    item_ref, mod_auto_backend, client_reads
):
    """本事务改走过一行，查索引时就多读几行备着；等回复时别的协程又把它改了回来：多读的不能也交出去"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    rows = [_item(comp, owner=6, time=i, name=f"n{i}") for i in range(4)]
    await _insert_rows(backend, comp, *rows)

    async with backend.session("pytest", 1) as s1:
        s1.only_master = True
        repo = s1.using(comp)

        async def move(owner: int):
            row = await repo.get(id=int(rows[0].id))
            assert row is not None
            row.owner = owner
            await repo.update(row)

        await move(7)
        with before_row_fetch(backend, lambda: move(6), method="zrange_bylex_"):
            got = await repo.range(owner=(6, 6), limit=2)
        assert got.time.tolist() == [0, 1]


async def test_range_is_checked_as_far_as_it_finally_saw(
    item_ref, mod_auto_backend, client_reads
):
    """
    提交时校验到哪一行为止，跟着最后的结果走。range 等回复时：
    - 别的协程撤掉了本事务的行，limit 没占满，整段就都看过了：别的事务再往后面插一行是冲突；
    - 别的协程插入了一行，把后面的挤出了 limit：那些行没交出去，别的事务删掉它们不算冲突
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    stored = _item(comp, time=50, name="stored")
    await _insert_rows(backend, comp, stored)

    async def intrude(delete: int | None = None):
        async with backend.session("pytest", 1) as s2:
            s2.only_master = True
            repo = s2.using(comp)
            if delete is None:
                await repo.insert(_item(comp, time=60, name="late"))
            else:
                assert await repo.get(id=delete) is not None
                repo.delete(delete)

    mine = _item(comp, time=10, name="mine")
    with pytest.raises(RaceCondition, match="Range changed"):
        async with backend.session("pytest", 1) as s1:
            s1.only_master = True
            repo = s1.using(comp)
            await repo.insert(mine)

            async def undo():
                repo.delete(int(mine.id))

            with before_row_fetch(backend, undo):
                got = await repo.range(time=(1, 99), limit=2)
            assert got.time.tolist() == [50]
            await intrude()
            await repo.insert(_item(comp, time=100, name="other"))

    async with backend.session("pytest", 1) as s1:
        s1.only_master = True
        repo = s1.using(comp)
        with before_row_fetch(backend, lambda: repo.insert(mine)):
            got = await repo.range(time=(1, 99), limit=1)
        assert got.time.tolist() == [10]
        await intrude(delete=int(stored.id))


async def test_range_read_again_is_checked_to_the_new_end(
    item_ref, mod_auto_backend, client_reads
):
    """
    本事务的行占着 limit 的一个名额，range 等回复时别的协程又把它撤掉：空出来的名额要从头再读一次才补得上。提交时要校验到补上的那一
    行，不是第一次看到的那行：别的事务往两行中间插一行是冲突
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    await _insert_rows(
        backend, comp, *(_item(comp, time=t, name=f"n{t}") for t in (50, 70))
    )
    mine = _item(comp, time=10, name="mine")
    with pytest.raises(RaceCondition, match="Range changed"):
        async with backend.session("pytest", 1) as s1:
            s1.only_master = True
            repo = s1.using(comp)
            await repo.insert(mine)

            async def undo():
                repo.delete(int(mine.id))

            with before_row_fetch(backend, undo):
                got = await repo.range(time=(1, 99), limit=2)
            assert got.time.tolist() == [50, 70]
            await _insert_rows(backend, comp, _item(comp, time=60, name="between"))
            await repo.insert(_item(comp, time=100, name="other"))
