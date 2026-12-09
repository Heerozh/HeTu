"""
repo.count：数索引区间里有几行，不读行（设计稿见
docs/superpowers/specs/2026-12-09-repo-count-design.md）。区间写法与报错同 range；结果算上本事务
自己的改动，和同一事务里的 len(range(..., limit=-1)) 一致；phantom_check 时提交只校验数目。
"""

import asyncio
import itertools
from typing import cast
from unittest.mock import patch

import numpy as np
import pytest
from fixtures.testdata import create_ref

from hetu.common.snowflake_id import SnowflakeID
from hetu.data.backend import (
    Backend,
    RaceCondition,
    SessionRepository,
    TableReference,
)
from hetu.data.backend.redis_model import RedisModelClient

SnowflakeID().init(1, 0)

_serial = itertools.count(1)


def def_rank():
    from hetu.data import BaseComponent, Permission, define_component, property_field

    global Rank

    @define_component(namespace="pytest", permission=Permission.USER, force=True)
    class Rank(BaseComponent):
        faction: np.int32 = property_field(0)
        # 每个阵营里按分数排序
        score: np.int64 = property_field(0, groupby="faction")
        # 阵营内唯一的称号
        title: "U8" = property_field("", unique=True, groupby="faction")  # type: ignore  # noqa

    return Rank


def def_seq_log():
    from hetu.data import BaseComponent, Permission, define_component, property_field

    global SeqLog

    @define_component(namespace="pytest", permission=Permission.USER, force=True)
    class SeqLog(BaseComponent):
        owner: np.int64 = property_field(0, index=True)
        # 每个 owner 各自从 1 连续编号
        seq: np.int64 = property_field(0, commit_seq=True, groupby="owner")

    return SeqLog


@pytest.fixture
async def rank_ref(new_component_env, mod_auto_backend) -> TableReference:
    return create_ref(def_rank(), mod_auto_backend())


@pytest.fixture
async def seq_log_ref(new_component_env, mod_auto_backend) -> TableReference:
    return create_ref(def_seq_log(), mod_auto_backend())


def _item(comp, **fields):
    """
    造一行 Item。time、name 是 unique 列，默认给不重复的值：time 远离用例查的区间，name 最多
    8 个字符
    """
    row = comp.new_row()
    n = next(_serial)
    row.time, row.name = 1_000_000 + n, f"n{n}"
    for key, value in fields.items():
        row[key] = value
    return row


def _rank(comp, **fields):
    """造一行 Rank，title（阵营内 unique）默认给不重复的值"""
    row = comp.new_row()
    row.title = f"t{next(_serial)}"
    for key, value in fields.items():
        row[key] = value
    return row


async def _insert(backend: Backend, comp, *rows) -> list[int]:
    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        for row in rows:
            await repo.insert(row)
    await backend.wait_for_synced()
    return [int(row.id) for row in rows]


async def _other_insert(backend: Backend, comp, **fields) -> int:
    """另一个事务插入一行 Item，返回行 id"""
    row = _item(comp, **fields)
    async with backend.session("pytest", 1) as session:
        await session.using(comp).insert(row)
    return int(row.id)


async def _other_delete(backend: Backend, comp, row_id: int) -> None:
    """另一个事务删掉一行（读 master：行可能刚插入，副本还没有）"""
    async with backend.session("pytest", 1) as session:
        session.only_master = True
        repo = session.using(comp)
        assert await repo.get(id=row_id) is not None
        repo.delete(row_id)


async def _must_get(repo: SessionRepository, row_id: int) -> np.record:
    """按 id 读一行，断言读到了"""
    row = await repo.get(id=row_id)
    assert row is not None
    return row


async def _same_as_range(repo: SessionRepository, *queries: dict) -> None:
    """每个查询：count 和同一事务里的 len(range(limit=-1)) 相同"""
    for query in queries:
        expected = len(await repo.range(limit=-1, **query))
        assert await repo.count(**query) == expected, query


# ---------------------------------------------------------------- 区间写法


async def test_count_bounds(filled_item_ref, mod_auto_backend):
    """
    区间写法同 range：闭区间、( 开区间、±inf、点查、字符串前缀、整数越界钳位、np 标量，kwargs
    与位置参数两种写法；空区间返回 0、不访问数据库
    """
    backend: Backend = mod_auto_backend()
    comp = filled_item_ref.comp_cls
    # 25 行：time 110..134、name Itm10..Itm34、owner 都是 10、model 0.0..2.4、used 都是 0
    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        assert await repo.count(time=(110, 134)) == 25
        assert await repo.count(time=(115, 120)) == 6
        assert await repo.count(time=("(115", "(120")) == 4
        assert await repo.count(time=(130, np.inf)) == 5
        assert await repo.count(time=(-np.inf, np.inf)) == 25
        assert await repo.count(time=(0, 2**70)) == 25  # 越界钳到 int64 的极值
        assert await repo.count(time=(np.int64(120), np.int64(124))) == 5
        assert await repo.count(used=(0, 1000)) == 25  # int8 列，钳到 127
        assert await repo.count(name=("[Itm2", "(Itm3")) == 10
        assert await repo.count(id=(-np.inf, np.inf)) == 25
        # 点查：_right 省略、上下界相同
        assert await repo.count("owner", 10) == 25
        assert await repo.count(owner=(10, 10)) == 25
        assert await repo.count(owner=(11, 11)) == 0
        assert await repo.count("time", 120) == 1
        # 位置参数写法与 kwargs 写法一样
        assert await repo.count("time", 115, 120) == 6
        await _same_as_range(repo, {"model": (0.5, 1.0)}, {"model": ("(0.5", np.inf)})
        # 空区间：两端开区间同值、整数区间里没有整数
        client_cls = type(backend.master)
        with patch.object(client_cls, "zlexcount_", side_effect=AssertionError):
            assert await repo.count(time=("(120", "(120")) == 0
            assert await repo.count(time=("(120", "(121")) == 0


async def test_count_argument_errors_match_range(item_ref, rank_ref, mod_auto_backend):
    """
    参数不合法时抛的异常和 range 相同；phantom_check、_group 只收关键字；位置参数写法里多给的
    kwarg 是分组值，不静默丢掉
    """
    backend: Backend = mod_auto_backend()
    item, rank = item_ref.comp_cls, rank_ref.comp_cls
    cases = [
        (item, {"time": (1, 2), "owner": (1, 2)}),  # 两个区间
        (item, {"time": 5}),  # 没有区间
        (item, {"qty": (1, 2)}),  # 没有这个索引
        (item, {"time": (5, 1)}),  # 下界大于上界
        (item, {"name": (1, 2)}),  # 字符串列给数字边界
        (item, {"time": (0, 10), "owner": 1}),  # 单列索引给分组值
        (rank, {"score": (0, 10)}),  # 复合索引漏了分组值
        (rank, {"score": (0, 10), "faction": 1, "_group": {"faction": 1}}),  # 给了两次
        (rank, {"score": (0, 10), "faction": 2**40}),  # 分组值超出 int32
    ]
    async with backend.session("pytest", 1) as session:
        for comp, query in cases:
            repo = session.using(comp)
            for method in (repo.range, repo.count):
                with pytest.raises(ValueError):
                    await method(**query)
        repo = session.using(item)
        with pytest.raises(ValueError, match="count 的 kwargs 写法"):
            await repo.count(time=5)
        with pytest.raises(ValueError, match="range 的 kwargs 写法"):
            await repo.range(time=5)
        with pytest.raises(TypeError):
            await repo.count("time", 1, 2, False)  # type: ignore
        # 位置参数写法：多给的 kwarg 是分组值，单列索引上报错（原来被静默丢掉，数的是整个区间）
        for method in (repo.range, repo.count):
            with pytest.raises(ValueError, match="不是复合索引"):
                await method("time", 0, 10, owner=7)
        # 复合索引：分组值写成 kwarg 又给了 _group
        repo = session.using(rank)
        for method in (repo.range, repo.count):
            with pytest.raises(ValueError, match="不要再给 _group"):
                await method("score", 0, 10, faction=1, _group={"faction": 1})


# ---------------------------------------------------------------- 本事务的改动


async def test_count_matches_range_with_own_writes(item_ref, mod_auto_backend):
    """
    本事务的 insert / update / delete 之后，count 和同一事务里的 len(range(limit=-1)) 一致：
    insert 进区间、区间外；update 进区间、出区间、区间内改值；删掉区间里的行；insert 后又
    删掉；update 后改回原值。提交时不因为本事务的改动判竞态（CNT 存的是库里的原始数）
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    a, b, c, d = await _insert(
        backend,
        comp,
        _item(comp, owner=1, time=10),
        _item(comp, owner=1, time=20),
        _item(comp, owner=2, time=30),
        _item(comp, owner=2, time=40),
    )
    queries = (
        {"time": (0, 100)},
        {"time": ("(10", 35)},
        {"time": (25, 25)},  # unique 列点查
        {"owner": (1, 1)},
        {"owner": (2, 2)},
        {"owner": (0, np.inf)},
        {"id": (-np.inf, np.inf)},
    )
    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        await _same_as_range(repo, *queries)
        # insert：区间内、区间外
        await repo.insert(_item(comp, owner=1, time=25))
        await repo.insert(_item(comp, owner=3, time=500))
        await _same_as_range(repo, *queries)
        # update：进区间（owner 2 → 1）、出区间（time 20 → 200）、区间内改值（time 10 → 15）
        row = await _must_get(repo, c)
        row.owner, row.time = 1, 35
        await repo.update(row)
        row = await _must_get(repo, b)
        row.time = 200
        await repo.update(row)
        row = await _must_get(repo, a)
        row.time = 15
        await repo.update(row)
        await _same_as_range(repo, *queries)
        # delete；insert 后又删掉；update 后改回原值
        assert await repo.get(id=d) is not None
        repo.delete(d)
        temp = _item(comp, owner=2, time=50)
        await repo.insert(temp)
        repo.delete(int(temp.id))
        row = await _must_get(repo, a)
        row.time = 10
        await repo.update(row)
        await _same_as_range(repo, *queries)
        assert await repo.count(time=(0, 100)) == 3  # a(10)、新插入的 25、c(35)
        assert await repo.count(owner=(2, 2)) == 0
    # 提交成功（上面没抛），库里数到的和事务里数的一致
    async with backend.session("pytest", 1) as session:
        session.only_master = True
        repo = session.using(comp)
        assert await repo.count(time=(0, 100)) == 3
        assert await repo.count(owner=(2, 2)) == 0


async def test_count_composite_groups(rank_ref, mod_auto_backend):
    """
    复合索引：只数给出的那一组；各组分开数（并发也行）加起来就是跨组的数；本事务把行换组、
    组内改分、insert 进组之后和 range 一致；组内 unique 点查
    """
    backend: Backend = mod_auto_backend()
    comp = rank_ref.comp_cls
    scores = {1: [10, 20, 30], 2: [15, 25], 3: [5, 50]}
    rows = [
        _rank(comp, faction=f, score=s) for f, group in scores.items() for s in group
    ]
    ids = await _insert(backend, comp, *rows)
    mine = 20  # "我"的分数：比我高的 1 组 30、2 组 25、3 组 50，全服第 4

    async def above(repo: SessionRepository) -> list[int]:
        return list(
            await asyncio.gather(
                *(repo.count(score=(f"({mine}", np.inf), faction=f) for f in scores)
            )
        )

    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        assert await above(repo) == [1, 1, 1]
        assert sum(await above(repo)) + 1 == 4
        assert await repo.count(score=(-np.inf, np.inf), faction=4) == 0  # 没有行的组
        assert await repo.count("score", 0, 100, _group={"faction": 1}) == 3
        # 位置参数写法也可以把分组值直接写成 kwarg（range 同）
        assert await repo.count("score", 0, 100, faction=1) == 3
        assert len(await repo.range("score", 0, 100, limit=-1, faction=1)) == 3
        title = str(rows[0].title)
        assert await repo.count(title=(title, title), faction=1) == 1
        assert await repo.count(title=(title, title), faction=2) == 0

        # 2 组的 25 分换到 1 组；1 组的 10 分改成 40；3 组 insert 一行 60
        moved = await _must_get(repo, ids[4])
        moved.faction = 1
        await repo.update(moved)
        raised = await _must_get(repo, ids[0])
        raised.score = 40
        await repo.update(raised)
        await repo.insert(_rank(comp, faction=3, score=60))
        queries = [{"score": (-np.inf, np.inf), "faction": f} for f in scores]
        queries += [{"score": (f"({mine}", np.inf), "faction": f} for f in scores]
        await _same_as_range(repo, *queries)
        assert await above(repo) == [3, 0, 2]


async def test_count_commit_seq_skips_own_inserts(seq_log_ref, mod_auto_backend):
    """
    提交序号列的索引：本事务 insert 的行还没有号，数不到（同 range），换了组也数不到；删掉有号
    的行照样扣掉；别的索引上照常数到本事务 insert 的行
    """
    backend: Backend = mod_auto_backend()
    comp = seq_log_ref.comp_cls
    rows = [comp.new_row() for _ in range(3)]
    for row in rows:
        row.owner = 7
    ids = await _insert(backend, comp, *rows)  # 号 1、2、3
    query = {"seq": (1, np.inf), "owner": 7}
    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        new = comp.new_row()
        new.owner = 7
        await repo.insert(new)
        assert await repo.count(**query) == 3
        assert await repo.get(id=ids[0]) is not None
        repo.delete(ids[0])
        assert await repo.count(**query) == 2
        await _same_as_range(repo, query)
        assert await repo.count(owner=(7, 7)) == 3
        # 还没有号的行换到别的组：两个组的号索引上都数不到它
        new.owner = 8
        await repo.update(new)
        other_group = {"seq": (-np.inf, np.inf), "owner": 8}
        assert await repo.count(**other_group) == 0
        assert await repo.count(**query) == 2
        await _same_as_range(repo, query, other_group)
        assert await repo.count(owner=(8, 8)) == 1


# ---------------------------------------------------------------- 提交时的校验


async def test_count_phantom_insert_is_race(item_ref, mod_auto_backend):
    """count 之后别的事务往区间里插了一行，本事务写了别的再提交：判竞态"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    with pytest.raises(RaceCondition, match="Range changed Item.owner"):
        async with backend.session("pytest", 1) as s1:
            repo = s1.using(comp)
            assert await repo.count(owner=(7, 7)) == 0
            await _other_insert(backend, comp, owner=7)
            await repo.insert(_item(comp, owner=99))


async def test_count_only_checks_the_number(item_ref, mod_auto_backend):
    """只校验数目、不管是哪些行：一行出、一行进，数目不变，提交成功"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    (leaver,) = await _insert(backend, comp, _item(comp, owner=7))
    async with backend.session("pytest", 1) as s1:
        repo = s1.using(comp)
        assert await repo.count(owner=(7, 7)) == 1
        async with backend.session("pytest", 1) as s2:
            s2.only_master = True
            other = s2.using(comp)
            row = await other.get(id=leaver)
            assert row is not None
            row.owner = 8
            await other.update(row)
            await other.insert(_item(comp, owner=7))
        await repo.insert(_item(comp, owner=99))


async def test_count_phantom_check_off(item_ref, mod_auto_backend):
    """phantom_check=False：数目变了也不校验，提交成功"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as s1:
        repo = s1.using(comp)
        assert await repo.count(owner=(7, 7), phantom_check=False) == 0
        await _other_insert(backend, comp, owner=7)
        await repo.insert(_item(comp, owner=99))


async def test_count_read_only_unaffected(item_ref, mod_auto_backend):
    """只读事务不提交：count 登记了观察，之后区间变了，退出事务也不抛（没有去校验）"""
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    async with backend.session("pytest", 1) as s1:
        repo = s1.using(comp)
        assert await repo.count(owner=(7, 7)) == 0
        assert s1.idmap.range_observations()
        await _other_insert(backend, comp, owner=7)


async def test_count_and_empty_range_disagree_is_race(item_ref, mod_auto_backend):
    """
    同一区间的 range（读空）和 count（数到 1）互相矛盾，提交前区间又变回其中一次读时的样子：
    照样判竞态。两条观察都要发 CNT：读空的 range 不能把 count 的观察当成"已包含"丢掉，count
    的观察也不能包含读空的 range
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls

    # range 先读空，count 后数到 1，提交前那一行又被删掉（回到 range 读时的样子）
    with pytest.raises(RaceCondition, match="Range changed"):
        async with backend.session("pytest", 1) as s1:
            s1.only_master = True  # 要读到别的事务刚提交的
            repo = s1.using(comp)
            assert len(await repo.range(owner=(7, 7), limit=-1)) == 0
            row_id = await _other_insert(backend, comp, owner=7)
            assert await repo.count(owner=(7, 7)) == 1
            await _other_delete(backend, comp, row_id)
            await repo.insert(_item(comp, owner=99))

    # count 先数到 1，range 后读空，提交前又插进一行（回到 count 读时的数目）
    row_id = await _other_insert(backend, comp, owner=7)
    with pytest.raises(RaceCondition, match="Range changed"):
        async with backend.session("pytest", 1) as s1:
            s1.only_master = True
            repo = s1.using(comp)
            assert await repo.count(owner=(7, 7)) == 1
            await _other_delete(backend, comp, row_id)
            assert len(await repo.range(owner=(7, 7), limit=-1)) == 0
            await _other_insert(backend, comp, owner=7)
            await repo.insert(_item(comp, owner=99))


async def test_count_twice_disagree_is_race(item_ref, mod_auto_backend):
    """
    同一区间 count 两次数到不同的数，提交前数目又变回第一次的：照样判竞态（数目不同的两条观察
    不能当成同一条去重）
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    with pytest.raises(RaceCondition, match="Range changed"):
        async with backend.session("pytest", 1) as s1:
            s1.only_master = True
            repo = s1.using(comp)
            assert await repo.count(owner=(7, 7)) == 0
            row_id = await _other_insert(backend, comp, owner=7)
            assert await repo.count(owner=(7, 7)) == 1
            await _other_delete(backend, comp, row_id)
            await repo.insert(_item(comp, owner=99))


@pytest.mark.parametrize("phantom_check", [True, False])
async def test_count_unique_point_absent(item_ref, mod_auto_backend, phantom_check):
    """
    unique 列点查数到 0，不论 phantom_check 都登记"观察到不存在"（同 range）。之后别的事务插入
    了这个值：
    - 本事务再插入同值：判竞态（重试后能数到它），不是 UniqueViolation；
    - 本事务 get 这个值：直接返回 None，这个 None 在提交时校验，只写别的行也判竞态。
      phantom_check=False 时由 get 补登记这次 count 的观察（设计稿
      2026-12-09-absent-record-check-design.md）
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    for insert_same in (True, False):
        name = f"d{int(phantom_check)}{'i' if insert_same else 'g'}"
        with pytest.raises(RaceCondition):
            async with backend.session("pytest", 1) as s1:
                s1.only_master = True  # 要读到别的事务刚提交的
                repo = s1.using(comp)
                query = {"name": (name, name), "phantom_check": phantom_check}
                assert await repo.count(**query) == 0
                await _other_insert(backend, comp, name=name)
                if insert_same:
                    await repo.insert(_item(comp, name=name))
                else:
                    assert await repo.get(name=name) is None
                    await repo.insert(_item(comp))


async def test_count_never_below_zero(item_ref, mod_auto_backend):
    """
    本事务删掉了缓存里的行，库里那一行却已经被别的事务删了：按原值扣会扣成负数，返回 0；
    提交时那一行的版本对不上，判竞态
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    (row_id,) = await _insert(backend, comp, _item(comp, owner=7))
    with pytest.raises(RaceCondition):
        async with backend.session("pytest", 1) as s1:
            s1.only_master = True
            repo = s1.using(comp)
            assert await repo.get(id=row_id) is not None
            await _other_delete(backend, comp, row_id)
            repo.delete(row_id)
            assert await repo.count(owner=(7, 7)) == 0


async def test_count_lagging_replica_caught_at_commit(item_ref, mod_auto_backend):
    """
    副本滞后：本事务从 master 读到区间里的一行并删掉，count 读到的副本却还没有最新插入的一行，
    少数了一行。结果少算 1（不是负数，不会被钳），提交时 CNT 对不上，判竞态
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    ids = await _insert(backend, comp, *(_item(comp, owner=7) for _ in range(3)))
    client_cls = type(cast(RedisModelClient, backend.master))
    real_zlexcount = client_cls.zlexcount_

    def lagging(self, key, lo, hi):
        async def read():
            return await real_zlexcount(self, key, lo, hi) - 1

        return read()

    with pytest.raises(RaceCondition, match="Range changed"):
        async with backend.session("pytest", 1) as s1:
            s1.only_master = True
            repo = s1.using(comp)
            assert await repo.get(id=ids[0]) is not None
            repo.delete(ids[0])
            with patch.object(client_cls, "zlexcount_", lagging):
                assert await repo.count(owner=(7, 7)) == 1  # 实际是 2
            await repo.insert(_item(comp, owner=99))


async def test_count_float_nan_position(item_ref, mod_auto_backend):
    """
    浮点索引里 NaN 排在极小的正数之间（约 1.1e-308 处，文档里写了）：count(> 0) 把它算进去，
    count(> 1e-30) 不算
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    values = (0.0, np.nan, 1e-30, 1.0)
    await _insert(backend, comp, *(_item(comp, model=v) for v in values))
    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        assert await repo.count(model=("(0", np.inf)) == 3  # NaN、1e-30、1.0
        assert await repo.count(model=("(1e-30", np.inf)) == 1  # 只有 1.0
        assert await repo.count(model=(-np.inf, np.inf)) == 4
        await _same_as_range(
            repo, {"model": ("(0", np.inf)}, {"model": ("(1e-30", np.inf)}
        )
