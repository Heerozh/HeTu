#  """
#  @author: Heerozh (Zhang Jianhao)
#  @copyright: Copyright 2024, Heerozh. All rights reserved.
#  @license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
#  @email: heeroz@gmail.com
#  """

from collections.abc import Callable

import numpy as np
import pytest
from fixtures.backends import raw_key_count

from hetu.common.snowflake_id import SnowflakeID
from hetu.data.backend import (
    Backend,
    RaceCondition,
    SessionRepository,
    UniqueViolation,
)
from hetu.data.backend.base import index_member_
from hetu.data.backend.idmap import RangeObservation
from hetu.data.backend.redis_model import RedisModelClient
from hetu.data.backend.session import Session

SnowflakeID().init(1, 0)


async def test_repo_outside(mod_item_model):
    """测试SessionRepo在未进入Session上下文时抛出异常。"""
    backend = Backend.__new__(Backend)
    backend._master, backend._all_clients = None, []  # type: ignore
    session = Session(backend, "pytest", 1)
    async with session as session:
        item_repo = session.using(mod_item_model)

    with pytest.raises(AssertionError, match="Session"):
        await item_repo.range(limit=10, id=(10, 5))


async def test_basic_crud(item_ref, mod_auto_backend: Callable[..., Backend]):
    """测试基本的CRUD操作。"""
    backend = mod_auto_backend()
    # 测试插入数据
    row_ids = []
    async with backend.session("pytest", 1) as session:
        session.only_master = True  # 强制master上读取，防止replica延迟导致测试不通过
        # 插入3行数据
        item_repo = session.using(item_ref.comp_cls)
        row = item_ref.comp_cls.new_row()
        row.name = "Item1"
        row.owner = 1
        row.time = 1
        row_ids.append(row.id)
        await item_repo.insert(row)

        row = item_ref.comp_cls.new_row()
        row.name = "Item2"
        row.owner = 1
        row.time = 2
        row_ids.append(row.id)
        await item_repo.insert(row)

        row = item_ref.comp_cls.new_row()
        row.name = "Item3"
        row.owner = 2
        row.time = 3
        row_ids.append(row.id)
        await item_repo.insert(row)

        # 测试刚添加的缓存
        np.testing.assert_array_equal((await item_repo.get(id=row_ids[2])).time, 3)  # type: ignore

        # 测试提前commit
        await session.commit()

        # 测试Session退出后的repo报错
        with pytest.raises(AssertionError, match="Session"):
            await item_repo.range(limit=10, id=(10, 5))

    # 测试基本的range和get
    async with backend.session("pytest", 1) as session:
        session.only_master = True  # 强制master上读取，防止replica延迟导致测试不通过
        item_repo = session.using(item_ref.comp_cls)
        result = await item_repo.range(limit=10, id=(-np.inf, +np.inf))
        np.testing.assert_array_equal(result.id, row_ids)
        assert (await item_repo.get(id=row_ids[0])).name == "Item1"  # type: ignore
        # 测试第一行dict get不出来的历史bug
        assert (await item_repo.get(name="Item1")).name == "Item1"  # type: ignore
        assert type(await item_repo.get(name="Item1")) is not np.recarray

    # 测试update是否正确
    async with backend.session("pytest", 1) as session:
        session.only_master = True  # 强制master上读取，防止replica延迟导致测试不通过
        item_repo = session.using(item_ref.comp_cls)
        row = await item_repo.get(id=row_ids[0])
        assert row
        row.qty = 2
        await item_repo.update(row)
        # 测试刚update的缓存
        np.testing.assert_array_equal((await item_repo.get(id=row_ids[0])).qty, 2)  # type: ignore
    # 测试写入后
    async with backend.session("pytest", 1) as session:
        session.only_master = True  # 强制master上读取，防止replica延迟导致测试不通过
        item_repo = session.using(item_ref.comp_cls)
        np.testing.assert_array_equal((await item_repo.get(id=row_ids[0])).qty, 2)  # type: ignore

    # 测试delete是否正确
    async with backend.session("pytest", 1) as session:
        session.only_master = True  # 强制master上读取，防止replica延迟导致测试不通过
        item_repo = session.using(item_ref.comp_cls)
        with pytest.raises(LookupError):
            item_repo.delete(row_ids[1])

        await item_repo.get(id=row_ids[1])  # 确保缓存中有数据
        item_repo.delete(row_ids[1])
        # 测试刚delete的缓存
        result = await item_repo.range(limit=10, id=(-np.inf, +np.inf))
        np.testing.assert_array_equal(result.id, [row_ids[0], row_ids[2]])


async def test_insert_unique(item_ref, mod_auto_backend: Callable[..., Backend]):
    """测试插入Unique重复数据"""
    from hetu.data.backend import UniqueViolation

    backend = mod_auto_backend()
    row_ids = []

    # 测试本地缓存中unique违反：
    async with backend.session("pytest", 1) as session:
        session.only_master = True  # 强制master上读取，防止replica延迟导致测试不通过
        item_repo = session.using(item_ref.comp_cls)
        row = item_ref.comp_cls.new_row()
        row.name = "Item1"
        row.owner = 1
        row.time = 1
        row_ids.append(row.id)
        await item_repo.insert(row)

        row = item_ref.comp_cls.new_row()
        row.name = "Item2"
        row.owner = 2
        row.time = 2
        row_ids.append(row.id)
        await item_repo.insert(row)

        # 同事务内重复：在本事务的缓存里就查得到，insert()/update() 处立即抛
        # update 重复time
        row.name = "Item2"
        row.owner = 2
        row.time = 1
        with pytest.raises(UniqueViolation, match="time"):
            await item_repo.update(row)

        # insert 重复name
        row = item_ref.comp_cls.new_row()
        row.name = "Item1"
        row.owner = 3
        row.time = 3
        with pytest.raises(UniqueViolation, match="name"):
            await item_repo.insert(row)
        # insert 重复time
        row.name = "Item3"
        row.owner = 3
        row.time = 1
        with pytest.raises(UniqueViolation, match="time"):
            await item_repo.insert(row)

    # 与库中既有数据冲突：insert()/update() 不再预检，改由 commit（async with 退出）原子判定；
    # 本事务未曾 get 观察其不存在 → 确定性 UniqueViolation，从 async with 退出处抛
    with pytest.raises(UniqueViolation, match="name"):
        async with backend.session("pytest", 1) as session:
            session.only_master = True
            item_repo = session.using(item_ref.comp_cls)
            row = item_ref.comp_cls.new_row()
            row.name = "Item2"
            row.owner = 2
            row.time = 999
            await item_repo.insert(row)  # 此处不再抛

    with pytest.raises(UniqueViolation, match="time"):
        async with backend.session("pytest", 1) as session:
            session.only_master = True
            item_repo = session.using(item_ref.comp_cls)
            row = item_ref.comp_cls.new_row()
            row.name = "Item4"
            row.time = 2
            await item_repo.insert(row)

    # update 改成既有 unique 值，同理在 commit 处抛
    with pytest.raises(UniqueViolation, match="time"):
        async with backend.session("pytest", 1) as session:
            session.only_master = True
            item_repo = session.using(item_ref.comp_cls)
            row = await item_repo.get(name="Item2")
            assert row
            row.time = 1
            await item_repo.update(row)


async def test_unique_blind_insert_is_violation_no_retry(item_ref, mod_auto_backend):
    """规则1：盲 insert 既有 unique 值 → commit 抛 UniqueViolation；Session.retry 不重试"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as s:
        r = comp.new_row()
        r.name, r.time = "taken", 1
        await s.using(comp).insert(r)
    await backend.wait_for_synced()

    attempts = 0
    with pytest.raises(UniqueViolation, match="name"):
        async for attempt in backend.session("pytest", 1).retry(3):
            async with attempt as s:
                attempts += 1
                r = comp.new_row()
                r.name, r.time = "taken", 2
                await s.using(comp).insert(r)  # 不在此抛
    assert attempts == 1


async def test_unique_after_get_none_is_race_and_retries(item_ref, mod_auto_backend):
    """规则2：get(name=x) 读空 → 另一 session 插入 x → insert x：commit 判 RaceCondition；
    Session.retry 包住则重试后 get 命中转 update，整体成功。"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    async def intrude(name: str, time: int):
        async with backend.session("pytest", 1) as s:
            r = comp.new_row()
            r.name, r.time, r.qty = name, time, 1
            await s.using(comp).insert(r)

    with pytest.raises(RaceCondition):
        async with backend.session("pytest", 1) as s:
            s.only_master = True
            repo = s.using(comp)
            assert await repo.get(name="x") is None
            await intrude("x", 5001)
            r = comp.new_row()
            r.name, r.time = "x", 5002
            await repo.insert(r)  # 不在此抛，commit 判 RACE

    attempts = 0
    async for attempt in backend.session("pytest", 1).retry(3):
        async with attempt as s:
            s.only_master = True
            attempts += 1
            repo = s.using(comp)
            row = await repo.get(name="y")
            if row is None:
                await intrude("y", 5003)  # 只在第 1 轮抢先
                row = comp.new_row()
                row.name, row.time = "y", 5004
                await repo.insert(row)
            else:
                row.qty = row.qty + 1
                await repo.update(row)
    assert attempts == 2
    async with backend.session("pytest", 1) as s:
        s.only_master = True
        row = await s.using(comp).get(name="y")
        assert row is not None and row.qty == 2


async def test_unique_after_range_none_is_race(item_ref, mod_auto_backend):
    """等值 range 读空与 get 一样登记 absent：撞车判 RaceCondition；区间 range 不登记"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    async def intrude(name: str, time: int):
        async with backend.session("pytest", 1) as s:
            r = comp.new_row()
            r.name, r.time = name, time
            await s.using(comp).insert(r)

    with pytest.raises(RaceCondition):
        async with backend.session("pytest", 1) as s:
            s.only_master = True
            repo = s.using(comp)
            assert (await repo.range(name=("x", "x"), limit=1)).shape[0] == 0
            await intrude("x", 6001)
            r = comp.new_row()
            r.name, r.time = "x", 6002
            await repo.insert(r)

    # 对照：区间查询读空不算 absent 观察，盲写撞车是确定性冲突（关掉区间校验单看这条规则）
    with pytest.raises(UniqueViolation, match="time"):
        async with backend.session("pytest", 1) as s:
            s.only_master = True
            repo = s.using(comp)
            rows = await repo.range(time=(0, 1000), limit=10, phantom_check=False)
            assert rows.shape[0] == 0
            await intrude("z", 5)
            r = comp.new_row()
            r.name, r.time = "w", 5
            await repo.insert(r)

    # 默认开着区间校验：读过的区间被插入了，先判竞态（重试后区间一致，才轮到确定性冲突）
    with pytest.raises(RaceCondition, match="Range"):
        async with backend.session("pytest", 1) as s:
            s.only_master = True
            repo = s.using(comp)
            assert (await repo.range(time=(2000, 3000), limit=10)).shape[0] == 0
            await intrude("y", 2005)
            r = comp.new_row()
            r.name, r.time = "v", 2005
            await repo.insert(r)


async def test_unique_race_has_priority_over_violation(item_ref, mod_auto_backend):
    """规则3：锚定列 absent 冲突 + 其他 unique 列既有值同时冲突 → RaceCondition；
    对照：只有非 absent 列冲突 → UniqueViolation。"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as s:  # 既有 time=100
        r = comp.new_row()
        r.name, r.time = "a", 100
        await s.using(comp).insert(r)
    await backend.wait_for_synced()

    with pytest.raises(RaceCondition):
        async with backend.session("pytest", 1) as s:
            s.only_master = True
            repo = s.using(comp)
            assert await repo.get(name="anchor") is None
            async with backend.session("pytest", 1) as s2:  # 并发插入 anchor
                r2 = comp.new_row()
                r2.name, r2.time = "anchor", 101
                await s2.using(comp).insert(r2)
            r = comp.new_row()
            r.name, r.time = "anchor", 100  # name 竞态 + time 确定性冲突
            await repo.insert(r)

    with pytest.raises(UniqueViolation, match="time"):
        async with backend.session("pytest", 1) as s:
            r = comp.new_row()
            r.name, r.time = "fresh", 100
            await s.using(comp).insert(r)


async def test_unique_race_on_updated_row_has_priority(item_ref, mod_auto_backend):
    """规则3 补充：本事务 update 的行在提交前被别人改过（版本过期）+ 盲 insert 撞既有 unique
    值同时发生 → RaceCondition（重跑事务体可能就不写那个值了），而不是确定性 UniqueViolation"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as s:  # 既有 time=100；p 是待 update 的行
        r = comp.new_row()
        r.name, r.time = "a", 100
        await s.using(comp).insert(r)
        p = comp.new_row()
        p.name, p.time = "p", 200
        await s.using(comp).insert(p)
    await backend.wait_for_synced()

    with pytest.raises(RaceCondition):
        async with backend.session("pytest", 1) as s:
            s.only_master = True
            repo = s.using(comp)
            p = await repo.get(name="p")
            assert p is not None
            async with backend.session("pytest", 1) as s2:  # 并发改了 p
                repo2 = s2.using(comp)
                p2 = await repo2.get(name="p")
                assert p2 is not None
                p2.qty = 7
                await repo2.update(p2)
            r = comp.new_row()
            r.name, r.time = "fresh", 100  # time 确定性冲突
            await repo.insert(r)
            p.qty = 8
            await repo.update(p)  # p 的版本已过期


async def test_unique_explicit_id_pk_conflict(item_ref, mod_auto_backend):
    """规则4（headless）：显式 id 撞主键，无 get → UniqueViolation；先 get(id=) 读空再撞 → RaceCondition"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as s:
        s.explicit_ids_only = True
        r = comp.new_row(id_=-77)
        r.name, r.time = "pk", 1
        await s.using(comp).insert(r)
    await backend.wait_for_synced()

    with pytest.raises(UniqueViolation, match=r"Item\.id"):
        async with backend.session("pytest", 1) as s:
            s.explicit_ids_only = True
            r = comp.new_row(id_=-77)
            r.name, r.time = "pk2", 2
            await s.using(comp).insert(r)

    with pytest.raises(RaceCondition, match=r"Item\.id"):
        async with backend.session("pytest", 1) as s:
            s.explicit_ids_only = True
            s.only_master = True
            repo = s.using(comp)
            assert await repo.get(id=-78) is None
            async with backend.session("pytest", 1) as s2:  # 并发插入 -78
                s2.explicit_ids_only = True
                r2 = comp.new_row(id_=-78)
                r2.name, r2.time = "pk3", 3
                await s2.using(comp).insert(r2)
            r = comp.new_row(id_=-78)
            r.name, r.time = "pk4", 4
            await repo.insert(r)


async def test_get_negative_cache(item_ref, watched_backend):
    """get 读空后登记 absent，同一事务内再 get 同一值不再打远程；本地新 insert 的行优先；
    非 unique 索引不登记；upsert 内部的二次 get 因此省一次往返"""
    backend, log = watched_backend
    comp = item_ref.comp_cls

    async with backend.session("pytest", 1) as session:
        session.only_master = True
        repo = session.using(comp)
        # unique 列读空：第一次打远程，第二次命中 negative cache
        assert await repo.get(name="nope") is None
        assert log.count("ZRANGE") == 1
        assert await repo.get(name="nope") is None
        assert log.count("ZRANGE") == 1
        # 主键同理
        assert await repo.get(id=424242) is None
        assert log.count("HGETALL") == 1
        assert await repo.get(id=424242) is None
        assert log.count("HGETALL") == 1
        # 非 unique 索引读空不登记，每次都查
        assert await repo.get(owner=777) is None
        assert await repo.get(owner=777) is None
        assert log.count("ZRANGE") == 3

        # 本事务内 insert 曾观察不存在的值后，get 能读到（本地缓存先于 negative cache）
        row = comp.new_row(id_=424242)
        row.name, row.time = "nope", 1
        await repo.insert(row)
        got = await repo.get(name="nope")
        assert got is not None and got.id == 424242
        got = await repo.get(id=424242)
        assert got is not None and got.name == "nope"
        assert log.count("ZRANGE") == 3 and log.count("HGETALL") == 1

        # SystemLock 式：get 读空 + upsert 同一锚定值，只打一次远程
        assert await repo.get(name="lock1") is None
        async with repo.upsert(name="lock1") as lock:
            lock.time = 2
        assert log.count("ZRANGE") == 4

    # 提交后的数据正确
    async with backend.session("pytest", 1) as session:
        session.only_master = True
        repo = session.using(comp)
        assert (await repo.get(name="lock1")) is not None
        assert (await repo.get(id=424242)) is not None


async def test_get_by_id_negative_cache(item_ref, watched_backend):
    """get_by_id 读空同 get(id=)：登记 absent，同一事务内再按 id 读不再打远程，get_by_id 和
    get(id=) 两种写法共用这条记录；本事务 insert 这个 id 之后能读到"""
    backend, log = watched_backend
    comp = item_ref.comp_cls

    async with backend.session("pytest", 1) as session:
        session.only_master = True
        repo = session.using(comp)
        assert await repo.get_by_id(434343) is None
        assert log.count("HGETALL") == 1
        assert await repo.get_by_id(434343) is None
        assert log.count("HGETALL") == 1
        # get_by_id 读空 → get(id=) 不再读库，反过来也一样
        assert await repo.get(id=434343) is None
        assert log.count("HGETALL") == 1
        assert await repo.get(id=434344) is None
        assert log.count("HGETALL") == 2
        assert await repo.get_by_id(434344) is None
        assert log.count("HGETALL") == 2

        # 本事务 insert 曾观察不存在的 id 后能读到（本地缓存先于读空记录）
        row = comp.new_row(id_=434343)
        row.name, row.time = "by_id", 1
        await repo.insert(row)
        got = await repo.get_by_id(434343)
        assert got is not None and got.name == "by_id"
        assert log.count("HGETALL") == 2


async def test_get_by_id_coerces_id_to_int(item_ref, mod_auto_backend):
    """get_by_id 同 get(id=)，先把 id 转成 int：传 5.0 读到 id=5 的行。原来 Redis 拿 "5.0" 拼
    行 key 读空，还按 5.0 登记读空记录（和 5 相等），之后 get(id=5) 也读成 None；SQLite 直接报错"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as s:
        row = comp.new_row(id_=5)
        row.name, row.time = "five", 5
        await s.using(comp).insert(row)
    await backend.wait_for_synced()

    async with backend.session("pytest", 1) as s:
        s.only_master = True
        repo = s.using(comp)
        got = await repo.get_by_id(5.0)
        assert got is not None and int(got.id) == 5
        assert (await repo.get(id=5)) is not None


async def test_get_by_id_repeatable_absent(item_ref, mod_auto_backend):
    """get(id=) 读空、别的事务随后插入这个 id：同一事务里再 get_by_id 仍返回 None，不会一边
    登记着"不存在"、一边把读到的行放进缓存"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as s:
        s.only_master = True
        repo = s.using(comp)
        assert await repo.get(id=-81) is None
        async with backend.session("pytest", 1) as s2:  # 并发插入 -81
            r2 = comp.new_row(id_=-81)
            r2.name, r2.time = "late", 1
            await s2.using(comp).insert(r2)
        assert await repo.get_by_id(-81) is None


async def test_get_by_id_absent_insert_conflict_is_race(item_ref, mod_auto_backend):
    """get_by_id 读空后 insert 同一个 id，撞上并发插入的行：同 get(id=) 判 RaceCondition 重试，
    不是 UniqueViolation"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    with pytest.raises(RaceCondition, match=r"Item\.id"):
        async with backend.session("pytest", 1) as s:
            s.only_master = True
            repo = s.using(comp)
            assert await repo.get_by_id(-79) is None
            async with backend.session("pytest", 1) as s2:  # 并发插入 -79
                r2 = comp.new_row(id_=-79)
                r2.name, r2.time = "by_id2", 2
                await s2.using(comp).insert(r2)
            r = comp.new_row(id_=-79)
            r.name, r.time = "by_id3", 3
            await repo.insert(r)


def _new_item(comp, row_id: int, name: str, time: int, owner: int = 0):
    row = comp.new_row(id_=row_id)
    row.name, row.time, row.owner = name, time, owner
    return row


def _spy_nx_checks(backend: Backend):
    """包住 master.commit_script_，记下每次提交里的 NX 检查（key 不能存在）"""
    from unittest.mock import patch

    import msgpack

    master = backend.master
    captured: list[list] = []
    orig_commit_script = master.commit_script_

    async def spy(keys, args):
        checks = msgpack.unpackb(args[0], raw=True)[0]
        captured.append([chk for chk in checks if chk[0] == b"NX"])
        return await orig_commit_script(keys, args)

    return captured, patch.object(master, "commit_script_", new=spy)


@pytest.mark.parametrize("phantom_check", [True, False])
@pytest.mark.parametrize("how", ["delete", "move"])
async def test_unique_absent_from_truncated_range_then_get_is_checked(
    item_ref, mod_auto_backend, phantom_check, how
):
    """
    本事务自己在这个值上的行占满了 range 的 limit=1：观察被截断到这一行为止，库里这个点其实读
    空了，登记了读空记录。这一行删掉或改走之后，get 靠读空记录返回 None：别的事务插入的同值行
    排在截断点之后（id 更大），提交时也要判竞态（读空记录存的是没被截断的快照）
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    base = 170 + 10 * int(phantom_check) + (0 if how == "delete" else 5)
    name = f"u{base}"
    with pytest.raises(RaceCondition, match=r"Range changed Item\.name"):
        async with backend.session("pytest", 1) as s:
            s.only_master = True
            repo = s.using(comp)
            await repo.insert(_new_item(comp, -base, name, base))
            query = {"name": (name, name), "limit": 1, "phantom_check": phantom_check}
            assert (await repo.range(**query)).id.tolist() == [-base]
            if how == "delete":
                repo.delete(-base)
            else:
                mine = await repo.get(id=-base)
                assert mine is not None
                mine.name = f"m{base}"
                await repo.update(mine)
            async with backend.session("pytest", 1) as s2:  # id 排在截断点之后
                await s2.using(comp).insert(_new_item(comp, base + 1, name, base + 1))
            assert await repo.get(name=name) is None
            await repo.insert(_new_item(comp, -(base + 2), f"u{base + 2}", base + 2))


def _spy_cnt_checks(backend: Backend):
    """包住 master.commit_script_，记下每次提交里的 CNT 检查（区间行数）"""
    from unittest.mock import patch

    import msgpack

    master = backend.master
    captured: list[list] = []
    orig_commit_script = master.commit_script_

    async def spy(keys, args):
        checks = msgpack.unpackb(args[0], raw=True)[0]
        captured.append([chk for chk in checks if chk[0] == b"CNT"])
        return await orig_commit_script(keys, args)

    return captured, patch.object(master, "commit_script_", new=spy)


_CNT_CASES = {
    # 用例: (这个用例用的号, 提交时 name 索引上的 CNT 条数)
    "get_twice": (200, 1),
    "range_off_get_twice": (210, 1),
    "count_off_range_get": (220, 1),
    "range_off_count_get": (230, 1),
    "count_off_upsert": (240, 0),
    "truncated_range_get": (250, 1),
}


@pytest.mark.parametrize("case", list(_CNT_CASES))
async def test_unique_absent_cnt_in_payload(item_ref, mod_auto_backend, case):
    """
    读空记录补登记的观察，提交时实际发出的 CNT：
    - 同一个点只发一条：读空快照之间去重键相同；count 的数目观察和 range 的观察去重键不同，
      但内容相同，提交时只发一条；
    - 之后本事务写了这个值（upsert）：由带竞态标记的 unique 检查代替，不发；
    - 截断的 range 之后 get：发的是整个点，不是截到本事务那一行
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    base, expected = _CNT_CASES[case]
    name, point = f"u{base}", (f"u{base}", f"u{base}")
    captured, spy = _spy_cnt_checks(backend)
    with spy:
        async with backend.session("pytest", 1) as s:
            s.only_master = True
            repo = s.using(comp)
            if case == "get_twice":
                for _ in range(2):
                    assert await repo.get(name=name) is None
            elif case == "range_off_get_twice":
                assert len(await repo.range(name=point, phantom_check=False)) == 0
                for _ in range(2):
                    assert await repo.get(name=name) is None
            elif case == "count_off_range_get":
                assert await repo.count(name=point, phantom_check=False) == 0
                assert len(await repo.range(name=point)) == 0
                assert await repo.get(name=name) is None
            elif case == "range_off_count_get":
                assert len(await repo.range(name=point, phantom_check=False)) == 0
                assert await repo.count(name=point) == 0
                assert await repo.get(name=name) is None
            elif case == "count_off_upsert":
                assert await repo.count(name=point, phantom_check=False) == 0
                async with repo.upsert(name=name) as row:
                    row.time = base
            else:
                await repo.insert(_new_item(comp, -base, name, base))
                assert (await repo.range(name=point, limit=1)).id.tolist() == [-base]
                repo.delete(-base)
                assert await repo.get(name=name) is None
            if case != "count_off_upsert":
                await repo.insert(
                    _new_item(comp, -(base + 1), f"u{base + 1}", base + 1)
                )

    on_name = [chk for chk in captured[-1] if chk[1].endswith(b":index:name")]
    assert len(on_name) == expected, on_name
    if case == "truncated_range_get":
        assert on_name[0][3] == b"[" + name.encode() + b"\x00\xff"  # 到这个值的末尾


@pytest.mark.parametrize("reinsert", [False, True])
@pytest.mark.parametrize("how", ["delete", "move"])
async def test_unique_get_twice_after_own_delete_commits(
    item_ref, mod_auto_backend, how, reinsert
):
    """
    本事务删掉或改走了库里 name=v 的那一行，再 get(name=v) 两次（第二次靠读空记录返回 None），
    还可能再插入一行 v（删了重建）：提交成功。

    第一次 get 读到的只有本事务删改的那一行，读空记录存的快照要留着它：提交时它还在库里，本事务
    提交之后这个值上才没有行。原来快照清空成"库里没有行"，第二次 get 补登记它，提交时 1 行对不上
    0 行，判竞态，每次重试都一样。那一行的 VER 加上 unique 检查已经保证这个值上没有别的行，
    name 索引上不用发 CNT
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    base = 260 + 10 * int(reinsert) + (0 if how == "delete" else 5)
    name = f"u{base}"
    async with backend.session("pytest", 1) as s:
        await s.using(comp).insert(_new_item(comp, -base, name, base))

    captured, spy = _spy_cnt_checks(backend)
    with spy:
        async with backend.session("pytest", 1) as s:
            s.only_master = True
            repo = s.using(comp)
            row = await repo.get(name=name)
            assert row is not None
            if how == "delete":
                repo.delete(-base)
            else:
                row.name = f"m{base}"
                await repo.update(row)
            assert await repo.get(name=name) is None
            observed = len(s.idmap.range_observations()[repo.ref])
            # 靠读空记录返回 None：补登记的快照和上一次 get 登记的观察去重
            assert await repo.get(name=name) is None
            assert len(s.idmap.range_observations()[repo.ref]) == observed
            if reinsert:
                await repo.insert(_new_item(comp, -(base + 1), name, base + 1))

    on_name = [chk for chk in captured[-1] if chk[1].endswith(b":index:name")]
    assert on_name == []
    async with backend.session("pytest", 1) as s:
        s.only_master = True
        got = await s.using(comp).get(name=name)
        if reinsert:
            assert got is not None and int(got.id) == -(base + 1)
        else:
            assert got is None


async def test_absent_record_keeps_the_empty_read(item_ref, mod_auto_backend):
    """
    读空记录里存着那次读空的观察，get 靠这条记录返回 None 时补登记它，提交时校验：
    - 读到的行照抄。get 读到的全是本事务删掉的行时就是那些行，提交时它们还在库里；
    - 记的是整个点。range 截到本事务自己那一行时，它的观察收窄了，记录不跟着收窄；
    - count 数到 0 的换成等价的空区间观察，和 range、get 读空时记的一样
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as s:
        await s.using(comp).insert(_new_item(comp, -180, "u180", 180))

    async with backend.session("pytest", 1) as s:
        s.only_master = True
        repo = s.using(comp)

        def record(name: str) -> RangeObservation:
            seen = s.idmap.absent_observation(repo.ref, "name", name)
            assert seen is not None
            return seen

        def whole_point(name: str, ids: list[int]) -> RangeObservation:
            """name 这个点读全了，库里有 ids 这些行"""
            value = name.encode()
            lo, hi = value + b"\x00", value + b"\x00\xff"
            return RangeObservation(
                "name",
                ids,
                (b"[" + lo, b"[" + hi),
                [index_member_(value, row_id) for row_id in ids],
                (lo, hi),
                name,
                key=RedisModelClient.index_key(item_ref, "name"),
                absent=True,
            )

        assert await repo.get(name="u180") is not None
        repo.delete(-180)
        assert await repo.get(name="u180") is None
        assert record("u180") == whole_point("u180", [-180])

        await repo.insert(_new_item(comp, -181, "u181", 181))
        rows = await repo.range(name=("u181", "u181"), limit=1)
        assert rows.id.tolist() == [-181]
        seen = s.idmap.range_observations()[repo.ref][-1]
        assert seen.bounds == (b"[u181\x00", b"[" + index_member_(b"u181", -181))
        assert record("u181") == whole_point("u181", [])

        assert await repo.count(name=("u182", "u182"), phantom_check=False) == 0
        assert record("u182") == whole_point("u182", [])
        s.discard()


async def test_upsert_none_value(item_ref, mod_auto_backend):
    """upsert 的查询值是 None：直接报 upsert 的错（原来要到里面调 get 时才报，报的是 get 的）"""
    backend: Backend = mod_auto_backend()
    async with backend.session("pytest", 1) as session:
        repo = session.using(item_ref.comp_cls)
        with pytest.raises(ValueError, match="upsert：name 的值不能是 None"):
            async with repo.upsert(name=None) as row:  # type: ignore[arg-type]
                row.time = 1


@pytest.mark.parametrize("reader", ["get_id", "get_by_id"])
async def test_id_absent_read_checked_at_commit(item_ref, mod_auto_backend, reader):
    """按 id 读空、之后只写别的行：commit 时确认这个 id 仍然不存在。没人插入时照常提交；读空
    之后被别的事务插入了，判 RaceCondition（原来提交成功，事务建立在过期的"不存在"上）"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    async def read(repo, row_id):
        if reader == "get_id":
            return await repo.get(id=row_id)
        return await repo.get_by_id(row_id)

    async with backend.session("pytest", 1) as s:
        s.only_master = True
        repo = s.using(comp)
        assert await read(repo, -91) is None
        await repo.insert(_new_item(comp, -92, "u92", 92))

    with pytest.raises(RaceCondition, match=r"Item\.id id=-93 observed absent"):
        async with backend.session("pytest", 1) as s:
            s.only_master = True
            repo = s.using(comp)
            assert await read(repo, -93) is None
            async with backend.session("pytest", 1) as s2:  # 读空之后被插入
                await s2.using(comp).insert(_new_item(comp, -93, "u93", 93))
            await repo.insert(_new_item(comp, -94, "u94", 94))


async def test_id_absent_then_seen_by_range_is_race(item_ref, mod_auto_backend):
    """按 id 读空，之后 range 读到了别的事务刚插入的这一行：前后两次读对不上（range 读到的
    那一行版本没变，VER 过得去），commit 时确认"仍然不存在"失败，判竞态"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    with pytest.raises(RaceCondition, match=r"Item\.id id=-95 observed absent"):
        async with backend.session("pytest", 1) as s:
            s.only_master = True
            repo = s.using(comp)
            assert await repo.get(id=-95) is None
            async with backend.session("pytest", 1) as s2:
                await s2.using(comp).insert(_new_item(comp, -95, "u95", 95, owner=7))
            rows = await repo.range(owner=(7, 7), limit=-1)
            assert rows.id.tolist() == [-95]
            await repo.insert(_new_item(comp, -96, "u96", 96))


@pytest.mark.parametrize("reader", ["range", "count"])
async def test_id_absent_from_range_point_then_get_is_checked(
    item_ref, mod_auto_backend, reader
):
    """读空记录是 range / count 的 id 点查（phantom_check=False，不校验）登记的，之后 get(id=)
    靠这条记录返回 None：这次 get 的 None 照样在 commit 时确认"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    x, other = {"range": (97, 98), "count": (131, 132)}[reader]
    with pytest.raises(RaceCondition, match=rf"Item\.id id=-{x} observed absent"):
        async with backend.session("pytest", 1) as s:
            s.only_master = True
            repo = s.using(comp)
            if reader == "range":
                assert len(await repo.range(id=(-x, -x), phantom_check=False)) == 0
            else:
                assert await repo.count(id=(-x, -x), phantom_check=False) == 0
            async with backend.session("pytest", 1) as s2:
                await s2.using(comp).insert(_new_item(comp, -x, f"u{x}", x))
            assert await repo.get(id=-x) is None
            await repo.insert(_new_item(comp, -other, f"u{other}", other))


@pytest.mark.parametrize("reader", ["range", "count"])
async def test_unique_absent_from_point_read_then_get_is_checked(
    item_ref, mod_auto_backend, reader
):
    """unique 列版的上一条：读空记录是 range / count 的点查（phantom_check=False，不校验）登记
    的，之后 get 靠这条记录返回 None。这次 get 的 None 照样在 commit 时校验：读空之后被别的
    事务插入，判 RaceCondition（原来照常提交，事务建立在过期的"不存在"上）；没人插入时照常提交
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    base = {"range": 120, "count": 140}[reader]  # 同一模块里各参数用各自的值，不互相撞

    async def read_empty(repo, name: str):
        if reader == "range":
            assert len(await repo.range(name=(name, name), phantom_check=False)) == 0
        else:
            assert await repo.count(name=(name, name), phantom_check=False) == 0

    async with backend.session("pytest", 1) as s:
        s.only_master = True
        repo = s.using(comp)
        await read_empty(repo, f"u{base + 1}")
        assert await repo.get(name=f"u{base + 1}") is None
        await repo.insert(_new_item(comp, -(base + 2), f"u{base + 2}", base + 2))

    match = r"Range changed Item\.name observed absent"  # 和区间读的冲突分得开
    with pytest.raises(RaceCondition, match=match):
        async with backend.session("pytest", 1) as s:
            s.only_master = True
            repo = s.using(comp)
            await read_empty(repo, f"u{base + 3}")
            async with backend.session("pytest", 1) as s2:  # 读空之后被插入
                taken = _new_item(comp, -(base + 3), f"u{base + 3}", base + 3)
                await s2.using(comp).insert(taken)
            assert await repo.get(name=f"u{base + 3}") is None
            await repo.insert(_new_item(comp, -(base + 4), f"u{base + 4}", base + 4))


async def test_unique_absent_check_registered_once(item_ref, watched_backend):
    """get 靠读空记录返回 None 时补登记的观察只有一条，也不多读库：连续 get；range
    (phantom_check=False) 读空之后 get 两次；range(phantom_check=True) 读空之后 get"""
    backend, log = watched_backend
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as s:
        s.only_master = True
        repo = s.using(comp)

        def observations() -> int:
            return len(s.idmap.range_observations().get(repo.ref, []))

        for _ in range(3):
            assert await repo.get(name="u161") is None
        assert (observations(), log.count("ZRANGE")) == (1, 1)

        rows = await repo.range(name=("u162", "u162"), phantom_check=False)
        assert len(rows) == 0
        assert (observations(), log.count("ZRANGE")) == (1, 2)  # 关了：不登记
        for _ in range(2):
            assert await repo.get(name="u162") is None
        assert (observations(), log.count("ZRANGE")) == (2, 2)  # 补登记一条，不读库

        assert len(await repo.range(name=("u163", "u163"))) == 0
        assert await repo.get(name="u163") is None
        assert (observations(), log.count("ZRANGE")) == (3, 3)

        assert await repo.count(name=("u164", "u164"), phantom_check=False) == 0
        for _ in range(2):
            assert await repo.get(name="u164") is None
        assert (observations(), log.count("ZRANGE")) == (4, 3)  # 同 range，不读库

        # 没带观察的读空记录（非 id 列登记时都带着，不该有）：get 不信它，照常读库
        s.idmap.mark_absent(repo.ref, "name", "u165")
        assert await repo.get(name="u165") is None
        assert (observations(), log.count("ZRANGE")) == (5, 4)


async def test_id_absent_read_check_in_payload(item_ref, mod_auto_backend):
    """每个按 id 读空过的 id 一条 NX（竞态类）；本事务 insert 了的 id 只有 insert 自己那条；
    只读事务不提交；range 的 id 点查读空不加（由 phantom_check 管）"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    captured, spy = _spy_nx_checks(backend)
    with spy:
        async with backend.session("pytest", 1) as s:
            s.only_master = True
            repo = s.using(comp)
            assert await repo.get(id=-101) is None
            assert await repo.get(id=-101) is None  # 再读命中读空记录，不重复加
            assert await repo.get_by_id(-102) is None
            assert len(await repo.range(id=(-104, -104), phantom_check=False)) == 0
            assert await repo.get(id=-103) is None
            await repo.insert(_new_item(comp, -103, "u103", 103))
        async with backend.session("pytest", 1) as s:  # 只读：不提交
            s.only_master = True
            assert await s.using(comp).get(id=-105) is None

    assert len(captured) == 1
    labels = sorted(chk[3].decode().split(" ", 1)[1] for chk in captured[0])
    assert labels == [
        "id=-101 observed absent",
        "id=-102 observed absent",
        "id=-103 insert",
    ]
    assert {chk[2] for chk in captured[0]} == {b"RACE"}


async def test_upsert(item_ref, mod_auto_backend: Callable[..., Backend]):
    """测试upsert操作"""
    backend = mod_auto_backend()

    async with backend.session("pytest", 1) as session:
        session.only_master = True  # 强制master上读取，防止replica延迟导致测试不通过
        item_repo = session.using(item_ref.comp_cls)

        async with item_repo.upsert(name="item1") as row:
            row.time = 1

        async with item_repo.upsert(name="items4") as row:
            row.time = 4

    async with backend.session("pytest", 1) as session:
        session.only_master = True  # 强制master上读取，防止replica延迟导致测试不通过
        item_repo = session.using(item_ref.comp_cls)

        async with item_repo.upsert(name="item1") as row:
            assert row.time == 1

        async with item_repo.upsert(name="items4") as row:
            assert row.time == 4


async def test_upsert_anchor_overflows_column(
    item_ref, mod_auto_backend: Callable[..., Backend]
):
    """
    str 列定宽，存进去会按列宽截断，查询值却不截断：超过列宽的锚定值新建的行拿原值永远查不到，
    下次 upsert 又读空、去插入，撞上它报 UniqueViolation。所以要新建行时锚定值放不下就报
    ValueError，什么都不写。列宽按字符数算，正好放满的照常
    """
    backend = mod_auto_backend()
    comp = item_ref.comp_cls
    full, cjk = "abcdefgh", "一二三四五六七八"
    assert comp.str_max_len("name") == len(full) == len(cjk)

    async with backend.session("pytest", 1) as session:
        session.only_master = True
        repo = session.using(comp)
        with pytest.raises(ValueError, match="name"):
            async with repo.upsert(name=full + "_alice") as row:
                row.time = 1
        async with repo.upsert(name=full) as row:
            row.time = 2
        async with repo.upsert(name=cjk) as row:
            row.time = 3

    async with backend.session("pytest", 1) as session:
        session.only_master = True
        repo = session.using(comp)
        # 截断后和已有的行同值：以前报的是莫名其妙的 UniqueViolation
        for name in (full + "_bob", cjk + "九"):
            with pytest.raises(ValueError, match="name"):
                async with repo.upsert(name=name) as row:
                    row.time = 4
        async with repo.upsert(name=full) as row:
            assert row.time == 2
        async with repo.upsert(name=cjk) as row:
            assert row.time == 3
    rows = await backend.master.range(item_ref, "time", 1, 4)
    assert sorted(rows.name.tolist()) == sorted([full, cjk])


async def test_point_query_values_are_literal(
    item_ref, mod_auto_backend: Callable[..., Backend]
):
    """
    get / upsert 的值按字面比较，字符串开头的 ( / [ 不是区间标记（只有 range 才解释）。以前
    "(cool)" 永远读空，还按原值登记 negative observation：upsert 或"get 为 None 就 insert"撞上
    已有的那行时判竞态，System 一直重试到上限，任何玩家拿已被占用的名字注册就能触发；
    "[GM]Bob" 查的是 "GM]Bob"，会拿到、改到别人的行
    """
    backend = mod_auto_backend()
    comp = item_ref.comp_cls
    ids = {}
    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        for i, name in enumerate(("(cool)", "GM]Bob", "Alice")):
            row = comp.new_row()
            row.name, row.time = name, 1 + i
            await repo.insert(row)
            ids[name] = int(row.id)

    async with backend.session("pytest", 1) as session:
        session.only_master = True
        repo = session.using(comp)
        got = await repo.get(name="(cool)")
        assert got is not None and int(got.id) == ids["(cool)"]
        assert await repo.get(name="[GM]Bob") is None
        # 已有的行：upsert 命中、改它，不撞 unique、不判竞态
        async with repo.upsert(name="(cool)") as row:
            assert int(row.id) == ids["(cool)"]
            row.qty = 7
        # 没有的值：新建一行，下次 upsert 命中它
        async with repo.upsert(name="[GM]Bob") as row:
            row.time = 4
        # 本事务插入的行、本事务读空登记的 negative observation 也按字面
        row = comp.new_row()
        row.name, row.time = "(new", 5
        await repo.insert(row)
        got = await repo.get(name="(new")
        assert got is not None and int(got.id) == int(row.id)
        assert await repo.get(name="[new") is None

    async with backend.session("pytest", 1) as session:
        session.only_master = True
        repo = session.using(comp)
        async with repo.upsert(name="[GM]Bob") as row:
            assert row.time == 4
        got = await repo.get(name="GM]Bob")
        assert got is not None and int(got.id) == ids["GM]Bob"] and got.time == 2
        got = await repo.get(name="(cool)")
        assert got is not None and got.qty == 7

    # 名字已被占用时 get 读得到那行，没有登记"不存在"：硬插也是确定性的 UniqueViolation，
    # 不会判竞态重试（以前这里是 RaceCondition）
    with pytest.raises(UniqueViolation):
        async with backend.session("pytest", 1) as session:
            repo = session.using(comp)
            await repo.get(name="(cool)")
            row = comp.new_row()
            row.name, row.time = "(cool)", 200
            await repo.insert(row)

    # 提前检查查远程冲突也按字面：撞上 "(cool)"，"[Alice" 和 "Alice" 不是同一个值
    async with backend.session("pytest", 1) as session:
        session.only_master = True
        repo = session.using(comp)
        cases = (("(cool)", ("name", False)), ("[Alice", (None, False)))
        for i, (name, expect) in enumerate(cases):
            row = comp.new_row()
            row.name, row.time = name, 100 + i
            assert await repo.is_unique_conflicts(row, insert=True) == expect, name


async def test_upsert_by_id_does_not_mint_snowflake(
    item_ref, mod_auto_backend: Callable[..., Backend]
):
    """锚定 id 的 upsert 未命中时直接用锚定值建行，不消耗雪花号（默认模式下也如此）。"""
    backend = mod_auto_backend()
    before = (SnowflakeID().last_timestamp, SnowflakeID().sequence)
    async with backend.session("pytest", 1) as session:
        session.only_master = True
        item_repo = session.using(item_ref.comp_cls)
        async with item_repo.upsert(id=-42) as row:
            row.name = "byid"
            row.time = 42
    assert (SnowflakeID().last_timestamp, SnowflakeID().sequence) == before
    row = await backend.master.get(item_ref, -42)
    assert row is not None and row.name == "byid"


async def test_explicit_ids_only(item_ref, mod_auto_backend: Callable[..., Backend]):
    """explicit_ids_only=True（headless）：不发号——insert 必须带非零 id，
    只有锚定 id 的 upsert 允许新建，锚定其它 unique 字段未命中就报错。"""
    backend = mod_auto_backend()
    comp = item_ref.comp_cls

    async with backend.session("pytest", 1) as session:
        session.only_master = True
        session.explicit_ids_only = True
        item_repo = session.using(comp)

        # insert：id == 0 明确报错，而不是静默发号
        with pytest.raises(ValueError, match="id"):
            await item_repo.insert(comp.new_row(id_=0))
        # 显式 id 正常
        row = comp.new_row(id_=-7)
        row.name = "exp7"
        row.time = 7
        await item_repo.insert(row)

        # upsert 锚定 id：未命中允许新建（不发号）
        async with item_repo.upsert(id=-8) as row:
            row.name = "exp8"
            row.time = 8
        # upsert 锚定 id == 0 也算没给 id
        with pytest.raises(ValueError, match="id"):
            async with item_repo.upsert(id=0) as row:
                row.name = "zero"

        # upsert 锚定其它 unique 字段：未命中 → 报错，命中 → 正常 update
        with pytest.raises(LookupError):
            async with item_repo.upsert(name="nope") as row:
                row.time = 99
        async with item_repo.upsert(name="exp7") as row:
            row.time = 77

    row7 = await backend.master.get(item_ref, -7)
    row8 = await backend.master.get(item_ref, -8)
    assert row7 is not None and row7.time == 77
    assert row8 is not None and row8.name == "exp8"

    # 默认（服务器 / Sandbox）行为不变：upsert 其它 unique 字段未命中会发号新建
    async with backend.session("pytest", 1) as session:
        session.only_master = True
        assert session.explicit_ids_only is False
        async with session.using(comp).upsert(name="auto") as row:
            row.time = 100
            assert row.id > 0


async def test_cache_hit_row_is_a_copy(
    item_ref, mod_auto_backend: Callable[..., Backend]
):
    """同一事务内第二次访问同一行会命中事务缓存，拿到的必须是拷贝而不是缓存视图，
    否则改它等于改缓存里的"旧值"，update / upsert 会误报 No fields changed。
    覆盖 get(id=) / get_by_id / upsert(id=) 三条命中缓存的路径。"""
    backend = mod_auto_backend()
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as session:
        session.only_master = True
        repo = session.using(comp)
        row = comp.new_row()
        row.name = "alias"
        row.time = 900
        row.qty = 1
        await repo.insert(row)
        rid = int(row.id)

    async with backend.session("pytest", 1) as session:
        session.only_master = True
        repo = session.using(comp)
        first = await repo.get(name="alias")  # 缓存未命中
        assert first is not None and int(first.id) == rid

        # get_by_id 命中缓存：改了不 update，缓存不能被污染
        hit = await repo.get_by_id(rid)
        assert hit is not None
        hit.qty = 99
        cached, _ = session.idmap.get(repo.ref, rid)
        assert cached is not None and cached.qty == 1

        # get(id=) 命中缓存 → 改 → update 要能判出变化
        row = await repo.get(id=rid)
        assert row is not None
        row.qty = 2
        await repo.update(row)
        reread = await repo.get_by_id(rid)
        assert reread is not None and reread.qty == 2

        # upsert(id=) 命中缓存（内部走 get_by_id）→ 改 → 退出时 update
        async with repo.upsert(id=rid) as r:
            r.qty = 3

    final = await backend.master.get(item_ref, rid)
    # 这个事务只提交了一次更新（插入时的版本号随机起步）
    assert final is not None and final.qty == 3
    assert final._version == first._version + 1


async def test_range_batches_row_reads(filled_item_ref, watched_backend):
    """range 拿到 id 列表后，缓存未命中的行一次往返批量读回（不逐行 get）；
    命中缓存的行不再读、本事务修改可见、已删除的行排除；结果顺序与索引一致"""
    backend, log = watched_backend
    comp = filled_item_ref.comp_cls

    async with backend.session("pytest", 1) as session:
        session.only_master = True
        repo = session.using(comp)
        # 25 行全部未命中：1 次批量读
        rows = await repo.range(owner=(10, 10), limit=100)
        assert rows.shape[0] == 25
        assert log.trips("HGETALL") == 1
        assert log.count("HGETALL") == 25
        assert list(rows.time) == sorted(rows.time)  # 与索引顺序一致

        # 全部命中缓存：不再读远程
        rows = await repo.range(owner=(10, 10), limit=100)
        assert rows.shape[0] == 25
        assert log.trips("HGETALL") == 1

        # 本事务的修改在结果里可见；删除的行被排除
        first = rows[0]
        first.level = 99
        await repo.update(first)
        repo.delete(int(rows[1].id))
        rows = await repo.range(owner=(10, 10), limit=100)
        assert rows.shape[0] == 24
        assert rows[rows.id == first.id].level[0] == 99
        assert log.trips("HGETALL") == 1

    # 部分命中：只批量读未命中的那些（上面删掉的是 time=111，这里避开）
    async with backend.session("pytest", 1) as session:
        session.only_master = True
        repo = session.using(comp)
        cached = await repo.range(time=(113, 115), limit=10)
        assert cached.shape[0] == 3
        log.log.clear()
        rows = await repo.range(time=(113, 122), limit=10)
        assert rows.shape[0] == 10
        assert log.trips("HGETALL") == 1
        assert log.count("HGETALL") == 7
        # 缓存里的行和读回的行按索引顺序拼在一起
        assert list(rows.time) == list(range(113, 123))


async def test_range_interval(filled_item_ref, mod_auto_backend):
    """测试开闭区间"""
    backend: Backend = mod_auto_backend()

    # 测试range的区间是否正确，表内值参考test_data.py的filled_item_ref夹具
    # time范围为110-134，共25个
    async with backend.session("pytest", 1) as session:
        item_repo = session.using(filled_item_ref.comp_cls)
        # 默认查询区间检测
        np.testing.assert_array_equal(
            (await item_repo.range(time=(110, 115))).time, range(110, 116)
        )
        # 左闭右开
        np.testing.assert_array_equal(
            (await item_repo.range(time=("[110", "(115"))).time, range(110, 115)
        )
        # 左开右闭
        np.testing.assert_array_equal(
            (await item_repo.range(time=("(110", "[115"))).time, range(111, 116)
        )
        # 左开右开
        np.testing.assert_array_equal(
            (await item_repo.range(time=("(110", "(115"))).time, range(111, 115)
        )


async def test_range_interval_desc(filled_item_ref, mod_auto_backend):
    """降序的开闭区间与升序相同、只是顺序相反：两端开闭不同时不能互换"""
    backend: Backend = mod_auto_backend()

    # time范围为110-134，name为Itm10-Itm34，见test_data.py的filled_item_ref夹具
    async with backend.session("pytest", 1) as session:
        item_repo = session.using(filled_item_ref.comp_cls)
        np.testing.assert_array_equal(
            (await item_repo.range(time=(110, 115), desc=True)).time,
            range(115, 109, -1),
        )
        # 左闭右开
        np.testing.assert_array_equal(
            (await item_repo.range(time=("[110", "(115"), desc=True)).time,
            range(114, 109, -1),
        )
        # 左开右闭
        np.testing.assert_array_equal(
            (await item_repo.range(time=("(110", "[115"), desc=True)).time,
            range(115, 110, -1),
        )
        # 左开右开
        np.testing.assert_array_equal(
            (await item_repo.range(time=("(110", "(115"), desc=True)).time,
            range(114, 110, -1),
        )
        # 字符串索引同理
        rows = await item_repo.range(name=("(Itm10", "Itm12"), desc=True)
        assert list(rows.name) == ["Itm12", "Itm11"]


async def test_range_infinite(filled_item_ref, mod_auto_backend):
    """测试np.inf作为范围值"""
    backend: Backend = mod_auto_backend()

    # 测试range的区间是否正确，表内值参考test_data.py的filled_item_ref夹具
    # 测试int索引的inf范围，time范围为110-134，共25个
    async with backend.session("pytest", 1) as session:
        item_repo = session.using(filled_item_ref.comp_cls)
        # 左无限右有限
        np.testing.assert_array_equal(
            (await item_repo.range(time=(-np.inf, 115))).time, range(110, 116)
        )
        # 左有限右无限
        np.testing.assert_array_equal(
            (await item_repo.range(time=(120, np.inf))).time, range(120, 130)
        )
        # 左无限右无限
        np.testing.assert_array_equal(
            (await item_repo.range(time=(-np.inf, np.inf), limit=100)).time,
            range(110, 135),
        )

    # 测试float索引的inf范围，model范围为0.0-2.4，共25个
    # （MySQL/MariaDB 不接受 inf 绑定参数，后端须把 float 列的 ±inf 钳到 dtype 极值）
    async with backend.session("pytest", 1) as session:
        item_repo = session.using(filled_item_ref.comp_cls)
        np.testing.assert_array_almost_equal(
            (await item_repo.range(time=(-np.inf, np.inf), limit=99)).model,
            np.arange(0, 2.5, 0.1),
        )
        np.testing.assert_array_almost_equal(
            (await item_repo.range(model=(1.05, np.inf), limit=99)).model,
            np.arange(1.1, 2.5, 0.1),
        )
        np.testing.assert_array_almost_equal(
            (await item_repo.range(model=(-np.inf, 0.45), limit=99)).model,
            np.arange(0, 0.5, 0.1),
        )
        np.testing.assert_array_almost_equal(
            (await item_repo.range(model=(-np.inf, np.inf), limit=99)).model,
            np.arange(0, 2.5, 0.1),
        )

    # 测试字符串类型的无限不允许
    async with backend.session("pytest", 1) as session:
        item_repo = session.using(filled_item_ref.comp_cls)
        with pytest.raises(ValueError, match="str"):
            np.testing.assert_array_equal(
                (await item_repo.range(name=(-np.inf, "Itm15"))).time, range(110, 116)
            )


async def test_range_number_index(filled_item_ref, mod_auto_backend):
    """测试number类型索引的各种range查询"""
    backend: Backend = mod_auto_backend()

    async with backend.session("pytest", 1) as session:
        item_repo = session.using(filled_item_ref.comp_cls)
        ids = (await item_repo.range(id=(-np.inf, np.inf), limit=999)).id

    # 测试各种query是否正确，表内值参考test_data.py的filled_item_ref夹具
    async with backend.session("pytest", 1) as session:
        item_repo = session.using(filled_item_ref.comp_cls)
        # time范围为110-134，共25个
        np.testing.assert_array_equal(
            (await item_repo.range(time=(110, 115))).time, range(110, 116)
        )
        np.testing.assert_array_equal(
            (await item_repo.range(time=(110, 115), desc=True)).time,
            range(115, 109, -1),
        )
        # range owner单项和limit
        assert (await item_repo.range(owner=(10, 10))).shape[0] == 10
        assert (await item_repo.range(owner=(10, 10), limit=30)).shape[0] == 25
        assert (await item_repo.range(owner=(10, 10), limit=8)).shape[0] == 8
        assert (await item_repo.range(owner=(11, 11))).shape[0] == 0
        # range id
        np.testing.assert_array_equal(
            (await item_repo.range(id=(ids[5], ids[10]), limit=999)).id, ids[5:11]
        )
        # 测试range的方向反了
        with pytest.raises(ValueError, match="下界大于上界"):
            await item_repo.range(time=(115, 110))
        # 测试float类型索引
        np.testing.assert_array_equal(
            (await item_repo.range(model=(1.1, 2.3), limit=99)).time,
            range(121, 134),
        )


async def test_query_string_index(filled_item_ref, mod_auto_backend):
    """测试string类型索引的各种query查询"""
    backend: Backend = mod_auto_backend()

    # 测试各种query是否正确，表内值参考test_data.py的filled_item_ref夹具
    async with backend.session("pytest", 1) as session:
        item_repo = session.using(filled_item_ref.comp_cls)
        # range string with int
        with pytest.raises(ValueError, match="str"):
            assert (await item_repo.range(name=(11, 11))).shape[0] == 0
        # range on str typed unique
        assert (await item_repo.range(name=("11", "11"))).shape[0] == 0
        assert (row11 := await item_repo.range(name=("Itm11", "Itm11"))).shape[0] == 1
        assert (await item_repo.range(name=("Itm11", "Itm11"))).time == 111
        # get on name index
        row11_13 = await item_repo.range(name=("Itm11", "Itm13"))
        assert (await item_repo.get(name="Itm11")).id == row11.id  # type: ignore
        assert (await item_repo.get(name="Itm13")).id == row11_13.id[-1]  # type: ignore
        np.testing.assert_array_equal(
            (await item_repo.range(name=("Itm11", "Itm12"))).time, [111, 112]
        )
        # reverse range one row
        assert (await item_repo.range(time=(111, 111))).name == ["Itm11"]
        assert len((await item_repo.range(time=(111, 111))).name) == 1


async def test_string_index_colon_no_collision(item_ref, mod_auto_backend):
    """发现2回归：字符串索引曾用 ':' 分隔 value/row_id，value 内含 ':' 会串扰。
    查询 value=='boss' 不应命中 'boss:1' 等；unique 也不应被 ':' 串扰。"""
    backend = mod_auto_backend()

    async with backend.session("pytest", 1) as session:
        repo = session.using(item_ref.comp_cls)
        for i, nm in enumerate(["boss", "boss:1", "boss:99", "bossX"]):
            row = item_ref.comp_cls.new_row()
            row.name = nm
            row.time = 300 + i  # time 也是 unique，给不同值
            await repo.insert(row)
    await backend.wait_for_synced()

    async with backend.session("pytest", 1) as session:
        repo = session.using(item_ref.comp_cls)
        # 精确查询只能命中自己，不能带出 'boss:1'/'boss:99'
        assert set(
            map(str, (await repo.range(name=("boss", "boss"), limit=99)).name)
        ) == {"boss"}
        assert str((await repo.get(name="boss")).name) == "boss"
        # 含 ':' 的值本身也能被精确查询
        assert set(
            map(str, (await repo.range(name=("boss:1", "boss:1"), limit=99)).name)
        ) == {"boss:1"}

    # unique 串扰：已存在 'zzz:1' 时插入 'zzz' 不应被误判为唯一冲突
    async with backend.session("pytest", 1) as session:
        repo = session.using(item_ref.comp_cls)
        row = item_ref.comp_cls.new_row()
        row.name = "zzz:1"
        row.time = 400
        await repo.insert(row)
    async with backend.session("pytest", 1) as session:
        repo = session.using(item_ref.comp_cls)
        row = item_ref.comp_cls.new_row()
        row.name = "zzz"
        row.time = 401
        await repo.insert(row)  # 旧编码会在此误报 UniqueViolation
    await backend.wait_for_synced()
    async with backend.session("pytest", 1) as session:
        repo = session.using(item_ref.comp_cls)
        assert str((await repo.get(name="zzz")).name) == "zzz"
        assert str((await repo.get(name="zzz:1")).name) == "zzz:1"


async def test_string_index_variable_length_ordering(item_ref, mod_auto_backend):
    """潜伏 bug 回归：变长字符串索引的 range 查询必须保持字符串字典序。
    旧 ':'(0x3A) 分隔符会让『更短的前缀』排到『后接 <0x3A 字符(如数字)的更长值』之后，
    导致 range 漏查/乱序（例如 'a' 会排到 'a0' 之后，range('a','ab') 会漏掉 'a0'/'a9'）。"""
    backend = mod_auto_backend()

    # 'a' 是 'a0'/'a9'/'ab' 的前缀；'0'(0x30)、'9'(0x39) 都 < ':'(0x3A)
    names = ["a", "a0", "a9", "ab"]
    async with backend.session("pytest", 1) as session:
        repo = session.using(item_ref.comp_cls)
        for i, nm in enumerate(names):
            row = item_ref.comp_cls.new_row()
            row.name = nm
            row.time = 500 + i  # time 也是 unique
            await repo.insert(row)
    await backend.wait_for_synced()

    async with backend.session("pytest", 1) as session:
        repo = session.using(item_ref.comp_cls)
        # 升序：必须按字符串序返回且不漏（旧 ':' 方案会漏 'a0'/'a9'）
        rows = await repo.range(name=("a", "ab"), limit=99)
        assert [str(n) for n in rows.name] == ["a", "a0", "a9", "ab"]
        # 降序：必须是严格逆序
        rows_desc = await repo.range(name=("a", "ab"), limit=99, desc=True)
        assert [str(n) for n in rows_desc.name] == ["ab", "a9", "a0", "a"]


async def test_query_bool(filled_item_ref, mod_auto_backend):
    """测试bool类型索引的各种query查询"""
    backend: Backend = mod_auto_backend()

    async with backend.session("pytest", 1) as session:
        item_repo = session.using(filled_item_ref.comp_cls)
        row1 = await item_repo.get(time=115)
        assert row1
        row1.used = True
        await item_repo.update(row1)
        row2 = await item_repo.get(time=117)
        assert row2
        row2.used = True
        await item_repo.update(row2)

    async with backend.session("pytest", 1) as session:
        session.only_master = True  # 强制master上读取，防止replica延迟导致测试不通过
        item_repo = session.using(filled_item_ref.comp_cls)
        assert set((await item_repo.range(used=(True, True))).id) == {
            row1.id,
            row2.id,
        }
        np.testing.assert_array_equal(
            (await item_repo.range(used=(False, False), limit=99)).time,
            sorted(set(range(110, 135)) - {115, 117}),
        )
        np.testing.assert_array_equal(
            (await item_repo.range(used=(0, 1), limit=99)).time,
            sorted(set(range(110, 135)) - {115, 117}) + [115, 117],  # 等与1的排后面
        )
        np.testing.assert_array_equal(
            (await item_repo.range(used=(False, True), limit=99)).time,
            sorted(set(range(110, 135)) - {115, 117}) + [115, 117],  # 等与1的排后面
        )

    # delete
    async with backend.session("pytest", 1) as session:
        item_repo = session.using(filled_item_ref.comp_cls)
        _ = await item_repo.range(used=(True, True))  # 必须get获得乐观锁
        item_repo.delete(row1.id)
        item_repo.delete(row2.id)

    async with backend.session("pytest", 1) as session:
        session.only_master = True  # 强制master上读取，防止replica延迟导致测试不通过
        item_repo = session.using(filled_item_ref.comp_cls)
        assert set((await item_repo.range(used=(True, True))).id) == set()


async def test_string_length_cutoff(filled_item_ref, mod_auto_backend):
    """测试字符串长度截断功能"""
    backend: Backend = mod_auto_backend()

    # 测试插入的字符串超出长度是否截断
    async with backend.session("pytest", 1) as session:
        item_repo = session.using(filled_item_ref.comp_cls)
        row = filled_item_ref.comp_cls.new_row()
        row.name = "reinsert2"  # 超出U8长度会被截断
        await item_repo.insert(row)

    async with backend.session("pytest", 1) as session:
        session.only_master = True  # 强制master上读取，防止replica延迟导致测试不通过
        item_repo = session.using(filled_item_ref.comp_cls)
        assert (await item_repo.get(name="reinsert")) is not None, (
            "超出U8长度应该要被截断，这里没索引出来说明没截断"
        )

        assert (await item_repo.get(name="reinsert")).id == row.id  # type: ignore
        assert len(await item_repo.range("id", -np.inf, +np.inf, limit=999)) == 26


async def test_batch_delete(filled_item_ref, mod_auto_backend):
    """测试批量删除功能"""
    backend: Backend = mod_auto_backend()

    async with backend.session("pytest", 1) as session:
        item_repo = session.using(filled_item_ref.comp_cls)
        rows = await item_repo.range(id=(-np.inf, +np.inf), limit=999)
        for i in reversed(rows.id[4:-1]):  # 保留前4个和最后一个
            item_repo.delete(i)  # 再删掉

    async with backend.session("pytest", 1) as session:
        session.only_master = True  # 强制master上读取，防止replica延迟导致测试不通过
        item_repo = session.using(filled_item_ref.comp_cls)
        np.testing.assert_array_equal(
            (await item_repo.range("id", rows.id[0], rows.id[-1], limit=999)).id,
            rows.id[:4].tolist() + rows.id[-1:].tolist(),
        )
        assert len(await item_repo.range("id", -np.inf, +np.inf, limit=999)) == 5

    # 测试get=None是否正常
    async with backend.session("pytest", 1) as session:
        item_repo = session.using(filled_item_ref.comp_cls)
        x = await item_repo.get(id=999)
        assert x is None
        # 不再设计is_exist/exist方法，因为这样无法利用缓存和乐观锁
        x = await item_repo.get("id", rows.id[5])
        assert x is None


async def test_unique_table(new_component_env, mod_auto_backend):
    """另一个unique table测试， 忘记测试啥了"""
    backend: Backend = mod_auto_backend()

    from hetu.data import BaseComponent, define_component, property_field
    from hetu.data.backend import RaceCondition, TableReference

    @define_component(namespace="pytest")
    class UniqueTest(BaseComponent):
        name: "U8" = property_field("", unique=True, index=True)  # noqa # type: ignore
        timestamp: float = property_field(0, unique=False, index=True)

    # 测试连接数据库并创建表
    model_ref = TableReference(UniqueTest, "pytest", 1)
    table_maint = backend.get_table_maintenance()
    try:
        table_maint.create_table(model_ref)
    except RaceCondition:
        table_maint.flush(model_ref, force=True)

    # 测试insert是否正确
    async with backend.session("pytest", 1) as session:
        ut_repo = session.using(UniqueTest)
        row = UniqueTest.new_row()
        first_row_id = row.id
        assert type(row) is not np.ndarray
        await ut_repo.insert(row)

    await backend.wait_for_synced()

    async with backend.session("pytest", 1) as session:
        ut_repo = session.using(UniqueTest)
        result = await ut_repo.range("id", -np.inf, np.inf)
        assert result.shape[0] == 1

    await backend.wait_for_synced()

    # 测试可用update_or_insert
    async with backend.session("pytest", 1) as session:
        ut_repo = session.using(UniqueTest)
        async with ut_repo.upsert(name="test") as row:
            assert row.name == "test"
            last_row_id = row.id
        async with ut_repo.upsert(name="") as row:
            assert row.id == first_row_id

    await backend.wait_for_synced()

    async with backend.session("pytest", 1) as session:
        ut_repo = session.using(UniqueTest)
        result = await ut_repo.range("name", "test", "test")
        assert result.id[0] == last_row_id


async def test_upsert_limit(mod_item_model):
    """测试upsert不能用于非unique字段（raise ValueError，-O 下也拦得住）"""
    backend = Backend.__new__(Backend)
    backend._master = None  # type: ignore
    with pytest.raises(ValueError, match="unique"):
        async with backend.session("pytest", 1) as session:
            item_repo = SessionRepository(session, mod_item_model)
            async with item_repo.upsert(used=True) as _:
                pass


async def test_session_exception(item_ref, mod_auto_backend):
    """测试Session中途抛出异常时回滚"""
    backend: Backend = mod_auto_backend()

    try:
        async with backend.session("pytest", 1) as session:
            item_repo = session.using(item_ref.comp_cls)
            row = item_ref.comp_cls.new_row()
            row.owner = 123
            await item_repo.insert(row)

            raise RuntimeError("测试异常回滚")

    except RuntimeError:
        pass

    await backend.wait_for_synced()

    # 验证数据没有被提交
    async with backend.session("pytest", 1) as session:
        item_repo = session.using(item_ref.comp_cls)
        row = await item_repo.range(id=(-np.inf, +np.inf), limit=999)
        assert len(row) == 0


async def test_empty_index_after_deleting_all_rows(filled_item_ref, mod_auto_backend):
    """行都删掉之后，表名下一个 key 都不剩（索引的 zset 删空了自动消失）"""
    backend: Backend = mod_auto_backend()

    # 测试更新name后再把所有key删除后index是否正常为空
    async with backend.session("pytest", 1) as session:
        item_repo = session.using(filled_item_ref.comp_cls)
        row = await item_repo.get(time=115)
        assert row
        row.name = "TST1"
        await item_repo.update(row)

    await backend.wait_for_synced()

    async with backend.session("pytest", 1) as session:
        item_repo = session.using(filled_item_ref.comp_cls)
        rows = await item_repo.range("id", -np.inf, +np.inf, limit=999)
        for row in rows:
            item_repo.delete(row.id)

    assert raw_key_count(backend, filled_item_ref) == 0


async def test_unique_batch_add_in_same_session_bug(item_ref, mod_auto_backend):
    """测试同事务中插入多个重复Unique数据应该报错（和test_unique重复了，但这是最早版本的bug）"""
    backend: Backend = mod_auto_backend()

    # 同事务中插入多个重复Unique数据应该失败
    with pytest.raises(UniqueViolation, match="name"):
        async with backend.session("pytest", 1) as session:
            item_repo = session.using(item_ref.comp_cls)

            row = item_ref.comp_cls.new_row()
            row.name = "Item1"
            row.time = 1
            await item_repo.insert(row)

            row = item_ref.comp_cls.new_row()
            row.name = "Item1"
            row.time = 2
            await item_repo.insert(row)

    with pytest.raises(UniqueViolation, match="time"):
        async with backend.session("pytest", 1) as session:
            item_repo = session.using(item_ref.comp_cls)

            row = item_ref.comp_cls.new_row()
            row.name = "Item1"
            row.time = 1
            await item_repo.insert(row)

            row = item_ref.comp_cls.new_row()
            row.name = "Item2"
            row.time = 2
            await item_repo.insert(row)

            row = item_ref.comp_cls.new_row()
            row.name = "Item3"
            row.time = 2
            await item_repo.insert(row)


async def test_unique_batch_upsert_in_same_session_bug(item_ref, mod_auto_backend):
    """测试同事务中upsert多个重复Unique数据应该报错的bug"""
    backend: Backend = mod_auto_backend()

    # 同事务中upsert多个重复Unique数据时，应该成功
    async with backend.session("pytest", 1) as session:
        item_repo = session.using(item_ref.comp_cls)

        async with item_repo.upsert(name="Item1") as row:
            row.time = 1
            last_row_id = row.id

        async with item_repo.upsert(name="Item1") as row:
            row.time = 2
            assert row.id == last_row_id


async def test_unique_remove_then_add_bug(item_ref, mod_auto_backend):
    """测试删除Unique数据后再插入相同Unique数据是否成功"""
    backend: Backend = mod_auto_backend()

    # 删除Unique数据后再插入相同Unique数据应该成功
    async with backend.session("pytest", 1) as session:
        item_repo = session.using(item_ref.comp_cls)

        row = item_ref.comp_cls.new_row()
        row.name = "Item1"
        row.time = 1
        await item_repo.insert(row)

    await backend.wait_for_synced()

    async with backend.session("pytest", 1) as session:
        item_repo = session.using(item_ref.comp_cls)
        fetched_row = await item_repo.get(name="Item1")
        assert fetched_row is not None
        item_repo.delete(fetched_row.id)

        row = item_ref.comp_cls.new_row()
        row.name = "Item1"
        row.time = 2
        await item_repo.insert(row)


async def test_session_insert_then_upsert(item_ref, mod_auto_backend):
    """测试在同一Session中insert后立即upsert同一Unique字段的数据"""
    backend: Backend = mod_auto_backend()

    async with backend.session("pytest", 1) as session:
        item_repo = session.using(item_ref.comp_cls)

        row = item_ref.comp_cls.new_row()
        row.name = "Item1"
        row.time = 1
        await item_repo.insert(row)

        context = item_repo.upsert(name="Item1")

        async with context as upserted_row:
            assert upserted_row.id == row.id
            assert upserted_row.time == 1
            assert context.insert is False


async def test_values_taken_from_a_row_in_every_spelling(item_ref, mod_auto_backend):
    """查询值直接用行里取出来的 numpy 标量，哪种写法都认：常见的由 C++ 收，少见的经 Python 换算"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as session:
        row = comp.new_row(id_=1)
        row.name, row.time = "[GM]a", 7
        await session.using(comp).insert(row)
    await backend.wait_for_synced()
    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        row = await repo.get(id=1)
        assert row is not None
        for column in ("id", "name", "time"):
            value = row[column]
            assert isinstance(value, np.generic)
            for got in (
                await repo.get(**{column: value}),
                await repo.get(column, value),
                await repo.get(column, value, None),
                await repo.get(column, value, {}),
                await repo.get(index_name=column, query_value=value),
            ):
                assert got is not None and got.id == 1, column
        # 超过列宽的 numpy 字符串也一样：查不到，不是报错；要新建行时才报错
        long = np.str_("x" * 50)
        assert await repo.get(name=long) is None
        with pytest.raises(ValueError, match="列宽"):
            async with repo.upsert(name=long):
                pass


@pytest.mark.parametrize("options", [{}, {"_group": None}], ids=["common", "rare"])
@pytest.mark.parametrize("method", ["range", "count"])
async def test_interval_holding_only_the_default_is_not_a_point(
    item_ref, mod_auto_backend, method, options
):
    """
    (0, 0.5) 里只有一个整数，又正好是列的默认值，仍然是区间，不是点查：读空不登记读空记录，之后插入这个值撞上别的事务是
    UniqueViolation。常见的写法由 C++ 收，少见的（这里是带上 _group）经 Python 换算，判定要一样
    """
    async with mod_auto_backend().session("pytest", 1) as session:
        read = getattr(session.using(item_ref.comp_cls), method)
        for bounds, is_point in (((0, 0.5), False), ((0, 0), True)):
            got = await read(time=bounds, phantom_check=False, **options)
            assert (got if method == "count" else len(got)) == 0
            assert session.idmap.observed_absent(item_ref, "time", 0) == is_point


async def test_argument_errors_name_the_public_method(item_ref, mod_auto_backend):
    """参数给多了、给重了，报错里是用户调的那个方法，不是背后接手的内部方法"""
    async with mod_auto_backend().session("pytest", 1) as session:
        repo = session.using(item_ref.comp_cls)
        for method, args in (
            ("get", ("time", 1, None, 5)),
            ("range", ("time", 1, 2, 10, False, True, None, 8)),
            ("count", ("time", 1, 2, 10)),
        ):
            with pytest.raises(TypeError, match=rf"SessionRepository\.{method}\(\) "):
                await getattr(repo, method)(*args)
            with pytest.raises(TypeError, match=rf"SessionRepository\.{method}\(\) "):
                await getattr(repo, method)("time", 1, index_name="time")


# ============ is_unique_conflicts：可选的提前 unique 检查 ============


async def test_is_unique_conflicts_local_and_remote(item_ref, mod_auto_backend):
    """同事务内已有同值行、库里已有同值行，都是确定性冲突 (field, False)；
    都不撞时返回 (None, False)"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as s:
        r = comp.new_row()
        r.name, r.time = "remote", 1
        await s.using(comp).insert(r)
    await backend.wait_for_synced()

    async with backend.session("pytest", 1) as s:
        repo = s.using(comp)
        local = comp.new_row()
        local.name, local.time = "local", 2
        await repo.insert(local)

        row = comp.new_row()
        row.name, row.time = "local", 3  # 撞本事务刚 insert 的行
        assert await repo.is_unique_conflicts(row, insert=True) == ("name", False)
        row.name, row.time = "fresh", 1  # 撞库里既有的行
        assert await repo.is_unique_conflicts(row, insert=True) == ("time", False)
        row.name, row.time = "fresh", 4
        assert await repo.is_unique_conflicts(row, insert=True) == (None, False)


async def test_is_unique_conflicts_observed_absent_is_race(item_ref, mod_auto_backend):
    """本事务 get 观察到某值不存在、之后被别人写入：判为竞态 (field, True)；另一列同时
    是确定性冲突时也优先判竞态。与 commit 时的判定一致"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as s:  # 既有 time=100
        r = comp.new_row()
        r.name, r.time = "a", 100
        await s.using(comp).insert(r)
    await backend.wait_for_synced()

    with pytest.raises(RaceCondition):
        async with backend.session("pytest", 1) as s:
            s.only_master = True
            repo = s.using(comp)
            assert await repo.get(name="anchor") is None
            async with backend.session("pytest", 1) as s2:  # 并发插入 anchor
                r2 = comp.new_row()
                r2.name, r2.time = "anchor", 101
                await s2.using(comp).insert(r2)

            row = comp.new_row()
            row.name, row.time = "anchor", 102
            assert await repo.is_unique_conflicts(row, insert=True) == ("name", True)
            row.time = 100  # time 也撞既有行（确定性），仍优先判竞态
            assert await repo.is_unique_conflicts(row, insert=True) == ("name", True)
            await repo.insert(row)  # commit 也判 RaceCondition


async def test_is_unique_conflicts_ignores_rows_deleted_in_session(
    item_ref, mod_auto_backend
):
    """本事务已 delete 的行占着的 unique 值不算冲突（本地、远程都不算），之后照常插入"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as s:
        r = comp.new_row()
        r.name, r.time = "old", 20
        await s.using(comp).insert(r)
    await backend.wait_for_synced()

    async with backend.session("pytest", 1) as s:
        repo = s.using(comp)
        old = await repo.get(name="old")
        assert old is not None
        repo.delete(old.id)

        row = comp.new_row()
        row.name, row.time = "old", 20
        assert await repo.is_unique_conflicts(row, insert=True) == (None, False)
        await repo.insert(row)
    await backend.wait_for_synced()

    async with backend.session("pytest", 1) as s:
        got = await s.using(comp).get(name="old")
        assert got is not None and got.id == row.id


async def test_is_unique_conflicts_update(item_ref, mod_auto_backend):
    """update 只检查改动了的 unique 列；insert 参数与行是否已在 Session 中不符时断言失败"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as s:
        for name, time in (("a", 1), ("b", 2)):
            r = comp.new_row()
            r.name, r.time = name, time
            await s.using(comp).insert(r)
    await backend.wait_for_synced()

    async with backend.session("pytest", 1) as s:
        repo = s.using(comp)
        row = await repo.get(name="b")
        assert row is not None
        row.qty = 5  # 只改非 unique 列：没有要查的列
        assert await repo.is_unique_conflicts(row) == (None, False)
        row.time = 1  # 改成 a 占着的值
        assert await repo.is_unique_conflicts(row) == ("time", False)

        # 行已在 Session 中却当插入检查、新行却当更新检查
        with pytest.raises(AssertionError):
            await repo.is_unique_conflicts(row, insert=True)
        with pytest.raises(AssertionError):
            await repo.is_unique_conflicts(comp.new_row())


# ============ Session.retry：遇到竞态自动重试 ============


def _no_db_session() -> Session:
    """不连数据库的 Session：事务体不读写时，retry 的控制流与后端无关"""
    backend = Backend.__new__(Backend)
    backend._master = None  # type: ignore
    return Session(backend, "pytest", 1)


@pytest.fixture
def backoff_sleeps(monkeypatch) -> list[float]:
    """记下 retry 每次退避要 sleep 的秒数，不真睡。只替换 session 模块里的 asyncio，
    别的协程照常 sleep"""
    from types import SimpleNamespace

    from hetu.data.backend import session as session_mod

    delays: list[float] = []

    async def fake_sleep(delay):
        delays.append(delay)

    monkeypatch.setattr(session_mod, "asyncio", SimpleNamespace(sleep=fake_sleep))
    return delays


async def test_retry_body_race_exhausted(backoff_sleeps):
    """事务体一直抛 RaceCondition：前几次被吞掉、按指数退避重试，最后一次原样抛出"""
    counts = []
    with pytest.raises(RaceCondition, match="body"):
        async for attempt in _no_db_session().retry(3):
            async with attempt:
                counts.append(attempt.count)
                raise RaceCondition("body")
    assert counts == [1, 2, 3]
    assert backoff_sleeps == [0.1, 0.2]


async def test_retry_stops_after_success(backoff_sleeps):
    """某次成功提交后不再重试"""
    attempts = 0
    async for attempt in _no_db_session().retry(5):
        async with attempt:
            attempts += 1
            if attempts < 3:
                raise RaceCondition("body")
    assert attempts == 3
    assert backoff_sleeps == [0.1, 0.2]


async def test_retry_other_exception_not_retried(backoff_sleeps):
    """RaceCondition 以外的异常不重试，直接抛出"""
    attempts = 0
    with pytest.raises(ValueError, match="boom"):
        async for attempt in _no_db_session().retry(3):
            async with attempt:
                attempts += 1
                raise ValueError("boom")
    assert attempts == 1
    assert backoff_sleeps == []


async def test_retry_backoff_options(backoff_sleeps):
    """次数必须 > 0；backoff 为 None 或返回 0 时重试前不 sleep"""
    from hetu.data.backend.session import AsyncSessionRetryGenerator

    with pytest.raises(ValueError, match="times"):
        _no_db_session().retry(0)

    for backoff in (None, lambda _i: 0):
        attempts = 0
        retry = AsyncSessionRetryGenerator(
            session=_no_db_session(), times=2, backoff=backoff
        )
        async for attempt in retry:
            async with attempt:
                attempts += 1
                if attempts == 1:
                    raise RaceCondition("body")
        assert attempts == 2
    assert backoff_sleeps == []


async def test_retry_commit_race_exhausted(item_ref, mod_auto_backend, backoff_sleeps):
    """每次提交前都被别人抢先改了同一行，commit 一直 RaceCondition：重试耗尽后抛
    RuntimeError，__cause__ 是最后一次的 RaceCondition"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as s:
        r = comp.new_row()
        r.name, r.time = "p", 1
        await s.using(comp).insert(r)
    await backend.wait_for_synced()

    attempts = 0
    with pytest.raises(RuntimeError, match="事务超过最大重试次数") as exc_info:
        async for attempt in backend.session("pytest", 1).retry(3):
            async with attempt as s:
                attempts += 1
                repo = s.using(comp)
                row = await repo.get(name="p")
                assert row is not None
                async with backend.session("pytest", 1) as s2:  # 抢先改掉同一行
                    s2.only_master = True
                    repo2 = s2.using(comp)
                    row2 = await repo2.get(name="p")
                    assert row2 is not None
                    row2.qty = row2.qty + 1
                    await repo2.update(row2)
                row.qty = 100
                await repo.update(row)
    assert attempts == 3
    assert isinstance(exc_info.value.__cause__, RaceCondition)
    assert backoff_sleeps == [0.1, 0.2]


# ============ ctx.session_discard：System 内提前放弃事务 ============


async def test_system_session_discard(
    mod_auto_backend, new_component_env, new_clusters_env
):
    """System 里写入后调用 `ctx.session_discard()`：写入全部放弃不落库，`ctx.repo` 被清空"""
    from hetu.data import BaseComponent, define_component, property_field
    from hetu.manager import ComponentTableManager
    from hetu.system import SystemClusters, SystemContext, define_system
    from hetu.system.caller import SystemCaller

    @define_component(namespace="pytest", force=True)
    class DiscardComp(BaseComponent):
        owner: np.int64 = property_field(0, unique=True)

    repo_after_discard = []

    @define_system(namespace="pytest", components=(DiscardComp,))
    async def write_then_discard(ctx, owner):
        row = DiscardComp.new_row()
        row.owner = owner
        await ctx.repo[DiscardComp].insert(row)
        await ctx.session_discard()
        repo_after_discard.append(dict(ctx.repo))
        return "done"

    SystemClusters().build_clusters("pytest")
    backend = mod_auto_backend()
    tbl_mgr = ComponentTableManager("pytest", "server1", {"default": backend})
    tbl_mgr._flush_all(force=True)

    ctx = SystemContext(
        caller=0,
        connection_id=0,
        address="NotSet",
        group="",
        user_data={},
        timestamp=0,
        request=None,  # type: ignore
        systems=None,  # type: ignore
    )
    ctx.systems = SystemCaller("pytest", tbl_mgr, ctx)
    sys_def = SystemClusters().get_system("write_then_discard", namespace="pytest")
    assert sys_def is not None
    assert await ctx.systems.call_(sys_def, 7) == "done"
    assert repo_after_discard == [{}]

    await backend.wait_for_synced()
    tbl = tbl_mgr.get_table(DiscardComp)
    assert tbl is not None
    async with tbl.session() as session:
        assert await session.using(DiscardComp).get(owner=7) is None


async def test_system_session_commit_race_retry(
    mod_auto_backend, new_component_env, new_clusters_env
):
    """`ctx.session_commit()` 撞 RaceCondition 后整个 System 重跑：重跑时 `ctx.repo`
    必须恢复完整（session_commit 清空的是上一次的），不能是空字典导致 KeyError"""
    from hetu.data import BaseComponent, define_component, property_field
    from hetu.manager import ComponentTableManager
    from hetu.system import SystemClusters, SystemContext, define_system
    from hetu.system.caller import SystemCaller

    @define_component(namespace="pytest", force=True)
    class EarlyCommitComp(BaseComponent):
        owner: np.int64 = property_field(0, unique=True)
        n: np.int32 = property_field(0)

    repo_keys_per_attempt = []

    @define_system(namespace="pytest", components=(EarlyCommitComp,))
    async def bump_then_commit(ctx):
        repo_keys_per_attempt.append(list(ctx.repo))
        async with ctx.repo[EarlyCommitComp].upsert(owner=1) as row:
            row.n += 1
        if ctx.race_count == 0:
            # 读完、提交前被别的事务改掉同一行，让这次 session_commit 撞冲突
            assert tbl is not None
            async with tbl.session() as other:
                other.only_master = True
                other_repo = other.using(EarlyCommitComp)
                other_row = await other_repo.get(owner=1)
                assert other_row is not None
                other_row.n += 10
                await other_repo.update(other_row)
            await backend.wait_for_synced()
        await ctx.session_commit()
        return "done"

    SystemClusters().build_clusters("pytest")
    backend = mod_auto_backend()
    tbl_mgr = ComponentTableManager("pytest", "server1", {"default": backend})
    tbl_mgr._flush_all(force=True)
    tbl = tbl_mgr.get_table(EarlyCommitComp)
    assert tbl is not None
    async with tbl.session() as session:
        row = EarlyCommitComp.new_row()
        row.owner = 1
        await session.using(EarlyCommitComp).insert(row)
    await backend.wait_for_synced()

    ctx = SystemContext(
        caller=0,
        connection_id=0,
        address="NotSet",
        group="",
        user_data={},
        timestamp=0,
        request=None,  # type: ignore
        systems=None,  # type: ignore
    )
    ctx.systems = SystemCaller("pytest", tbl_mgr, ctx)
    sys_def = SystemClusters().get_system("bump_then_commit", namespace="pytest")
    assert sys_def is not None
    assert await ctx.systems.call_(sys_def) == "done"
    assert len(repo_keys_per_attempt) >= 2
    assert all(keys == [EarlyCommitComp] for keys in repo_keys_per_attempt)

    await backend.wait_for_synced()
    async with tbl.session() as session:
        row = await session.using(EarlyCommitComp).get(owner=1)
        assert row is not None
        assert row.n == 11


@pytest.mark.parametrize("query", ["get", "range"])
async def test_single_index_row_is_detached(item_ref, mod_auto_backend, query):
    """单行索引查询的返回值、工作缓存和提交前原值必须独立。"""
    backend = mod_auto_backend()
    comp = item_ref.comp_cls
    row = comp.new_row()
    row.name = "single"
    row.time = 1
    row.qty = 2
    async with backend.session("pytest", 1) as session:
        await session.using(comp).insert(row)
    await backend.wait_for_synced()

    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        if query == "get":
            found = await repo.get(name="single")
        else:
            found = (await repo.range(name=("single", "single")))[0]
        assert found is not None
        found.qty = 7
        cached = await repo.get(id=row.id)
        assert cached is not None and cached.qty == 2
        await repo.update(found)
        found.qty = 99
        cached = await repo.get(id=row.id)
        assert cached is not None and cached.qty == 7
        original = session.idmap.db_row(repo.ref, row.id)
        assert original is not None and original.qty == 2
    await backend.wait_for_synced()
    async with backend.session("pytest", 1) as session:
        saved = await session.using(comp).get(id=row.id)
        assert saved is not None and saved.qty == 7


async def test_untouched_nan_row_stays_clean_read(item_ref, mod_auto_backend):
    """含 NaN 的行在 upsert 里没改：不写入，提交时仍按纯读校验版本；显式 update 也判成
    没有修改"""
    backend = mod_auto_backend()
    comp = item_ref.comp_cls

    def new_item(name: str, time: int, model: float = 0.0):
        row = comp.new_row()
        row.name, row.time, row.model = name, time, model
        return row

    async with backend.session("pytest", 1) as session:
        await session.using(comp).insert(new_item("nan_row", 1, np.nan))
    await backend.wait_for_synced()
    async with backend.session("pytest", 1) as session:
        before = await session.using(comp).get(name="nan_row")
        assert before is not None and np.isnan(before.model)

    # 读了没改，同事务另有写入才会提交：这一行不写，版本不变
    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        async with repo.upsert(name="nan_row") as found:
            pass
        with pytest.raises(ValueError, match="No fields changed"):
            await repo.update(found)
        await repo.insert(new_item("extra_a", 2))
    await backend.wait_for_synced()
    async with backend.session("pytest", 1) as session:
        after = await session.using(comp).get(name="nan_row")
        assert after is not None and after._version == before._version

    # 没改的行按纯读校验：提交前被别的事务改了，要判竞态
    with pytest.raises(RaceCondition):
        async with backend.session("pytest", 1) as s1:
            repo1 = s1.using(comp)
            async with repo1.upsert(name="nan_row"):
                pass
            async with backend.session("pytest", 1) as s2:
                repo2 = s2.using(comp)
                other = await repo2.get(name="nan_row")
                assert other is not None
                other.qty = 5
                await repo2.update(other)
            await repo1.insert(new_item("extra_b", 3))


async def test_range_batch_result_is_detached(filled_item_ref, mod_auto_backend):
    """多行 range 的返回值与缓存、提交时使用的原值必须独立。"""
    backend = mod_auto_backend()
    async with backend.session("pytest", 1) as session:
        session.only_master = True
        repo = session.using(filled_item_ref.comp_cls)
        rows = await repo.range(owner=(10, 10), limit=50)
        assert len(rows) == 25
        row_id = int(rows[0].id)
        original = rows[0].qty
        rows[0].qty = original + 1
        cached = await repo.get(id=row_id)
        assert cached is not None and cached.qty == original
        assert session.idmap.db_row(repo.ref, row_id).qty == original
        await repo.update(rows[0])
        assert session.idmap.db_row(repo.ref, row_id).qty == original
        repeated = await repo.range(owner=(10, 10), limit=50)
        assert repeated[0].qty == original + 1
        repeated[0].qty = original + 2
        assert (await repo.get(id=row_id)).qty == original + 1
    stored = await backend.master.get(filled_item_ref, row_id)
    assert stored.qty == original + 1
