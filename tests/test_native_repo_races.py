"""
repo 读库读到一半时出事：别的事务改了库、同一个事务的别的协程动了同一行、副本落后、取消、断线、事务已经换了一轮。

出事的时机都从网络上掐（RedisTap）：有内核连接池时，ctx.repo 在 C++ 里直接收发，不经过客户端的任何方法。
"""

import asyncio
import gc
import os
import socket
import sys
import warnings
from collections.abc import AsyncIterator
from types import FrameType
from typing import Any

import numpy as np
import pytest
import redis.exceptions
from fixtures.redis_tap import Command, Disconnect, Meeting, RedisTap

from hetu.common.snowflake_id import SnowflakeID
from hetu.data import BaseComponent, define_component, property_field
from hetu.data.backend import (
    Backend,
    InconsistentRangeRead,
    RaceCondition,
    Session,
    SessionRepository,
    UniqueViolation,
)
from hetu.data.backend.redis import RedisBackendClient, native

SnowflakeID().init(1, 0)

INSTANCE = "races"


@define_component(namespace="pytest", force=True)
class Item(BaseComponent):
    owner: np.int64 = property_field(0, index=True)
    model: np.float32 = property_field(0, index=True)
    time: np.int64 = property_field(0, unique=True)
    name: str = property_field("", dtype="<U8", unique=True)
    qty: np.int32 = property_field(0)


@define_component(namespace="pytest", force=True)
class Log(BaseComponent):
    """每个 owner 各自从 1 连续编号"""

    owner: np.int64 = property_field(0)
    seq: np.int64 = property_field(0, commit_seq=True, groupby="owner")


@pytest.fixture(scope="module")
async def direct(ses_redis_service) -> AsyncIterator[Backend]:
    """不经过代理的后端：造数据、扮演别的事务"""
    backend = Backend({"type": "redis", "master": ses_redis_service[0]})
    backend.post_configure(components=[])
    yield backend
    await backend.close()


@pytest.fixture
def redis_url(ses_redis_service, direct) -> str:
    """清空了数据的库"""
    io = direct.master.io
    if keys := io.keys(f"{INSTANCE}:*"):
        io.delete(*keys)
    return ses_redis_service[0]


@pytest.fixture
async def backend(redis_tap: RedisTap, redis_url) -> Backend:
    """被测的后端，连接都经过 redis_tap。"副本"其实也是 master，没有复制延迟"""
    return await redis_tap.backend(redis_url)


def _session(backend: Backend) -> Session:
    return backend.session(INSTANCE, 1)


def _item(row_id: int, **fields) -> np.record:
    """造一行。time、name 是 unique 列，默认跟着 id 走，不会重复"""
    row = Item.new_row(id_=row_id)
    row.time, row.name = row_id, f"n{row_id}"
    for name, value in fields.items():
        row[name] = value
    return row


async def _insert(backend: Backend, *rows: np.record) -> None:
    async with _session(backend) as session:
        repo = session.using(Item)
        for row in rows:
            await repo.insert(row)


async def _update(backend: Backend, row_id: int, **fields) -> None:
    async with _session(backend) as session:
        repo = session.using(Item)
        row = await repo.get(id=row_id)
        assert row is not None
        for name, value in fields.items():
            row[name] = value
        await repo.update(row)


async def _delete(backend: Backend, row_id: int) -> None:
    async with _session(backend) as session:
        repo = session.using(Item)
        assert await repo.get(id=row_id) is not None
        repo.delete(row_id)


def _ids(result: Any) -> list[int]:
    """get 返回的一行 / None、range 返回的多行，统一成 id 列表"""
    if result is None:
        return []
    return [int(i) for i in np.atleast_1d(result["id"])]


def _cached(session: Session) -> dict[str, Any]:
    """事务缓存里有什么"""
    idmap = session.idmap
    found = {
        "行": {int(i): v for rows in idmap.get_clean_rows().values() for i, v in rows.items()},
        "要写的": [rows for rows in idmap.get_dirty_rows().values() if any(rows[0]) or any(rows[1][0]) or any(rows[2])],
        "观察": [
            (seen.index_name, tuple(seen.ids), seen.bounds, seen.count, seen.rows_only)
            for observations in idmap.range_observations().values()
            for seen in observations
        ],
        "读空的 id": [i for ids in idmap.absent_ids_to_check().values() for i in ids],
    }  # fmt: skip
    return {what: value for what, value in found.items() if value}


# 读同一行的几种写法。这一行是 _item(1, owner=6, model=1.5)
READERS = {
    "get_by_id": lambda repo: repo.get_by_id(1),
    "get_id": lambda repo: repo.get(id=1),
    "get_unique": lambda repo: repo.get(name="n1"),
    "get_time": lambda repo: repo.get(time=1),  # 也是 unique 列
    "get_nonunique": lambda repo: repo.get(model=1.5),
    "range": lambda repo: repo.range(owner=(6, 6), limit=-1),
}


# ================================ 发了哪些命令 ================================


async def test_nothing_to_read_sends_nothing(redis_tap, backend, direct):
    """空区间、limit=0 都不用去数据库，也不登记观察（空区间登记，数目是 0）；参数照样校验"""
    await _insert(direct, _item(1), _item(2))
    async with _session(backend) as session:
        repo = session.using(Item)
        assert len(await repo.range(time=(0, 10), limit=0)) == 0
        assert _cached(session) == {}
        assert len(await repo.range(time=("(1", "(2"))) == 0
        assert await repo.count(time=("(1", "(1")) == 0
        assert await repo.count(time=("(1", "(2")) == 0
        with pytest.raises(ValueError, match="str"):
            await repo.range(name=(1, 1), limit=0)
    assert redis_tap.names() == []


async def test_unique_point_from_cache_sends_nothing(redis_tap, backend, direct):
    """
    unique 列点查：本事务从库里读过、这一列没改过的行就是结果，不去数据库。本事务写成这个值的行（insert 的、改成这个值
    的）不算，库里可能还有同值的行，照样去读
    """
    await _insert(direct, _item(1), _item(2), _item(3))
    async with _session(backend) as session:
        repo = session.using(Item)
        await repo.insert(_item(4))
        moved = await repo.get(name="n2")
        moved.name = "moved"
        await repo.update(moved)
        touched = await repo.get(name="n3")
        touched.qty = 9  # 改的是别的列
        await repo.update(touched)
        redis_tap.log.clear()

        assert _ids(await repo.range(name=("n3", "n3"))) == [3]
        rows = await repo.range("name", "n3", desc=True, phantom_check=False)
        assert _ids(rows) == [3]
        assert _ids(await repo.range(time=(3, 3))) == [3]
        assert _ids(await repo.range(id=(2, 2))) == [2]
        assert redis_tap.names() == []
        assert _ids(await repo.range(name=("n4", "n4"))) == [4]
        assert _ids(await repo.range(name=("moved", "moved"))) == [2]
        assert redis_tap.names() == ["ZRANGE", "ZRANGE"]  # 行都在缓存里，不用取
        # 改走了的旧值：库里读到的那行已经不是这个值了
        assert _ids(await repo.range(name=("n2", "n2"))) == []


async def test_reads_extra_only_for_own_rows_in_range(redis_tap, backend, direct):
    """
    本事务删掉、改走的行，只有原值落在查询区间里的才在数据库的结果里占位置，多读的只是这几行。删改的行少时全算上，见
    repo.cpp 的 kCountAllMovedUpTo
    """
    rows = [_item(i, owner=1) for i in (1, 2, 3)]
    await _insert(direct, *rows, *(_item(i, owner=2) for i in range(100, 120)))
    async with _session(backend) as session:
        repo = session.using(Item)
        for row in await repo.range(owner=(2, 2), limit=-1):
            repo.delete(int(row.id))
        rows = await repo.range(owner=(1, 1), limit=-1)
        repo.delete(1)
        moved = rows[1]
        moved.owner = 9
        await repo.update(moved)
        redis_tap.log.clear()
        assert _ids(await repo.range(owner=(1, 1), limit=1)) == [3]
        assert _ids(await repo.range(owner=(1, 1), limit=1, desc=True)) == [3]
        # 1 行，加上 owner=1 上删掉、改走的 2 行；owner=2 上删掉的 20 行不在区间里
        assert [command.args[-2:] for command in redis_tap.log] == [[b"0", b"3"]] * 2
        session.discard()


async def test_absent_value_is_read_once(redis_tap, backend):
    """
    读空过的 id、unique 列上的值，同一个事务里再读不去数据库；不唯一的列每次都读。本事务 insert 之后读得到。读空登记的观察
    只有一条，range / count 关掉 phantom_check 时不登记，由之后的 get 补上
    """
    async with _session(backend) as session:
        repo = session.using(Item)

        def look() -> tuple[int, int]:
            """(读过几次索引, 登记了几条观察)"""
            return len(redis_tap.log), len(_cached(session).get("观察", ()))

        for _ in range(3):
            assert await repo.get(name="a") is None
        assert look() == (1, 1)
        for _ in range(2):
            assert await repo.get(owner=7) is None
        assert look() == (3, 2)
        assert len(await repo.range(name=("b", "b"), phantom_check=False)) == 0
        assert look() == (4, 2)
        for _ in range(2):
            assert await repo.get(name="b") is None
        assert look() == (4, 3)
        assert await repo.count(name=("c", "c"), phantom_check=False) == 0
        assert look() == (5, 3)
        for _ in range(2):
            assert await repo.get(name="c") is None
        assert look() == (5, 4)

        redis_tap.log.clear()
        assert await repo.get(id=5) is None
        assert await repo.get_by_id(5) is None
        assert await repo.get_by_id(6) is None
        assert await repo.get(id=6) is None
        assert redis_tap.names() == ["HGETALL", "HGETALL"]
        await repo.insert(_item(5, name="a"))
        assert _ids(await repo.get(id=5)) == _ids(await repo.get(name="a")) == [5]
        async with repo.upsert(name="b") as row:  # 锚定的值已经读空过
            row.time = 77
        assert redis_tap.names() == ["HGETALL", "HGETALL"]


async def test_range_fetches_missing_rows_in_one_trip(redis_tap, backend, direct):
    """查完索引，缓存里没有的行一次往返取回来，有的不再取；一次往返最多取 RANGE_PIPELINE_CHUNK 行"""
    await _insert(direct, *(_item(i, owner=1) for i in range(1, 26)))
    async with _session(backend) as session:
        repo = session.using(Item)
        assert _ids(await repo.range(time=(4, 6))) == [4, 5, 6]
        redis_tap.log.clear()
        assert _ids(await repo.range(owner=(1, 1), limit=-1)) == list(range(1, 26))
        assert redis_tap.names() == ["ZRANGE"] + ["HGETALL"] * 22
        assert redis_tap.trips("HGETALL") == 1
        redis_tap.log.clear()
        assert len(await repo.range(owner=(1, 1), limit=-1)) == 25
        assert redis_tap.names() == ["ZRANGE"]

    many = 2 * RedisBackendClient.RANGE_PIPELINE_CHUNK + 5
    await _insert(direct, *(_item(i, owner=2) for i in range(1000, 1000 + many)))
    async with _session(backend) as session:
        redis_tap.log.clear()
        rows = await session.using(Item).range(owner=(2, 2), limit=-1)
        assert _ids(rows) == list(range(1000, 1000 + many))
        assert redis_tap.names() == ["ZRANGE"] + ["HGETALL"] * many
        assert redis_tap.trips("HGETALL") == 3


async def test_index_and_rows_from_the_same_node(redis_tap, backend, direct):
    """查索引和取行要落在同一个节点：各自随机选的话，节点间复制进度不同，会被读取一致性核对误判成竞态"""
    await _insert(direct, _item(1, owner=6))
    used = set()
    for _ in range(40):
        async with _session(backend) as session:
            redis_tap.log.clear()
            assert len(await session.using(Item).range(owner=(6, 6))) == 1
            nodes = {command.node for command in redis_tap.log}
            assert len(redis_tap.log) == 2 and len(nodes) == 1
            used |= nodes
    assert used == {"master", "servant"}  # 权重都是 1，两个节点都有机会


@pytest.mark.parametrize("only_master", [False, True])
async def test_reads_go_to_the_chosen_node(redis_tap, redis_url, direct, only_master):
    """master_weight=0 时事务读都在副本上，master 一次不读；only_master 时反过来。提交总在 master 上"""
    backend = await redis_tap.backend(redis_url, master_weight=0)
    await _insert(direct, _item(1, owner=6, model=1.5))
    for read in READERS.values():
        async with _session(backend) as session:
            session.only_master = not only_master
            reading = read(session.using(Item))
            session.only_master = only_master  # 以 await 那一刻为准
            assert _ids(await reading) == [1]
    async with _session(backend) as session:
        session.only_master = only_master
        repo = session.using(Item)
        assert await repo.count(owner=(6, 6)) == 1
        reads = {command.node for command in redis_tap.log}
        assert reads == {"master" if only_master else "servant"}
        redis_tap.log.clear()
        await repo.insert(_item(2))
    assert [(command.node, command.name) for command in redis_tap.log] == [
        ("master", "EVALSHA")
    ]


# ================================ 查索引和取行之间，别的事务改了库 ================================


@pytest.mark.parametrize("own_writes", [False, True])
@pytest.mark.parametrize("write", [False, True])
async def test_row_deleted_before_fetch(redis_tap, backend, direct, write, own_writes):
    """索引读到、取行时已被删的行不在结果里：读到的不是任何一刻的区间，写事务判竞态，只读事务照旧"""
    await _insert(direct, _item(1, owner=6), _item(2, owner=6))

    async def intrude(_command: Command):
        await _delete(direct, 2)

    async def read() -> None:
        async with _session(backend) as session:
            repo = session.using(Item)
            if own_writes:
                await repo.insert(_item(3, owner=6))
            redis_tap.before("HGETALL", intrude)
            rows = await repo.range(owner=(6, 6), limit=-1)
            assert _ids(rows) == ([1, 3] if own_writes else [1])
            if not write:
                session.discard()
            elif not own_writes:
                await repo.insert(_item(3, owner=9))

    if write:
        with pytest.raises(InconsistentRangeRead) as raised:
            await read()
        error = raised.value
        assert (error.comp_name, error.index_name, error.row_id) == ("Item", "owner", 2)
    else:
        await read()


async def test_row_swapped_before_fetch(redis_tap, backend, direct):
    """取行之前一行被改出区间、同时另一行插进来，行数不变：写事务也要判竞态"""
    await _insert(direct, _item(1, owner=6), _item(2, owner=6))

    async def intrude(_command: Command):
        await _update(direct, 1, owner=60)
        await _insert(direct, _item(3, owner=6))

    with pytest.raises(InconsistentRangeRead):
        async with _session(backend) as session:
            repo = session.using(Item)
            redis_tap.before("HGETALL", intrude)
            assert _ids(await repo.range(owner=(6, 6), limit=-1)) == [1, 2]
            await repo.insert(_item(4, owner=9))


async def test_nonunique_get_hit_moved_before_fetch(redis_tap, backend, direct):
    """get 按不唯一的列命中一行，取行之前它被改走了：返回的行已经不是查的那个值，写事务判竞态"""
    await _insert(direct, _item(1, owner=6))

    async def intrude(_command: Command):
        await _update(direct, 1, owner=60)

    with pytest.raises(InconsistentRangeRead):
        async with _session(backend) as session:
            repo = session.using(Item)
            redis_tap.before("HGETALL", intrude)
            assert _ids(await repo.get(owner=6)) == [1]
            await repo.insert(_item(4, owner=9))


# ================================ 同一个事务的几个协程读写同一行 ================================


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
async def test_gather_reads_same_row(redis_tap, backend, direct, first, second):
    """
    两个读都没命中缓存、都去取同一行：两边拿到同一份，缓存里只有一份，提交时只校验一次
    """
    await _insert(direct, _item(1, owner=6, model=1.5), _item(2, owner=6))
    async with _session(backend) as session:
        repo = session.using(Item)
        redis_tap.before("HGETALL", Meeting(2), times=None)
        results = await asyncio.gather(READERS[first](repo), READERS[second](repo))
        assert all(1 in _ids(result) for result in results)
        read = {row_id for result in results for row_id in _ids(result)}
        assert set(_cached(session)["行"]) == read
        await repo.insert(_item(3, owner=9))


@pytest.mark.parametrize(
    "reader", ["get_by_id", "get_unique", "get_nonunique", "range"]
)
@pytest.mark.parametrize("action", ["update", "delete"])
@pytest.mark.parametrize("point", ["before", "after"])
async def test_row_changed_in_txn_during_fetch(
    redis_tap, backend, direct, reader, action, point
):
    """
    取行期间，同一个事务的别的协程把这一行读进来并改了（不是查询列）、删了：以缓存为准，返回改后的值、None、不在结果里，
    同顺序执行时命中缓存。before 是取行的命令还没到 Redis，after 是读回的行已经在路上
    """
    await _insert(direct, _item(1, owner=6, model=1.5, qty=1))
    async with _session(backend) as session:
        repo = session.using(Item)

        async def meddle(_command: Command):
            row = await repo.get(id=1)
            if action == "delete":
                repo.delete(1)
                return
            row.qty = 7
            await repo.update(row)

        getattr(redis_tap, point)("HGETALL", meddle)
        result = await READERS[reader](repo)
        if action == "delete":
            assert _ids(result) == []
        else:
            assert np.atleast_1d(result["qty"]).tolist() == [7]
            assert (await repo.get(id=1)).qty == 7
    kept = await direct.master.range(repo.ref, "id", 1)
    assert kept.qty.tolist() == ([] if action == "delete" else [7])


@pytest.mark.parametrize("reader", ["get_by_id", "range"])
async def test_cached_version_wins_over_fetched(redis_tap, backend, direct, reader):
    """
    先到的读放进缓存的是旧版本，后到的读回的是别的事务改过的新版本：以缓存为准（版本号分不出新旧，读回的也可能来自更落后的
    副本），提交时缓存那份的 VER 判竞态
    """
    await _insert(direct, _item(1, owner=6, qty=1))
    with pytest.raises(RaceCondition, match="Version mismatch"):
        async with _session(backend) as session:
            repo = session.using(Item)

            async def meddle(_command: Command):
                assert (await repo.get(id=1)).qty == 1
                await _update(direct, 1, qty=2)

            redis_tap.before("HGETALL", meddle)
            result = await READERS[reader](repo)
            assert np.atleast_1d(result["qty"]).tolist() == [1]
            await repo.insert(_item(3, owner=9))


async def test_absent_id_wins_over_fetched(redis_tap, backend, direct):
    """
    按 id 读，取行期间同一个事务的别的协程读空登记了这个 id、随后它被别的事务插入：以读空记录为准返回 None，读回的行
    不进缓存
    """
    async with _session(backend) as session:
        repo = session.using(Item)

        async def meddle(_command: Command):
            assert await repo.get(id=1) is None
            await _insert(direct, _item(1))

        redis_tap.before("HGETALL", meddle)
        assert await repo.get(id=1) is None
        assert session.idmap.get(repo.ref, 1) == (None, None)
        assert _cached(session) == {"读空的 id": [1]}


async def test_own_insert_wins_over_absent(redis_tap, backend):
    """按 id 读，取行期间同一个事务的别的协程 insert 了这个 id：返回 insert 的那行，不登记读空"""
    async with _session(backend) as session:
        repo = session.using(Item)

        async def meddle(_command: Command):
            await repo.insert(_item(1, qty=3))

        redis_tap.after("HGETALL", meddle)
        assert (await repo.get(id=1)).qty == 3
        assert not session.idmap.observed_absent(repo.ref, "id", 1)


@pytest.mark.parametrize("desc", [False, True])
async def test_range_orders_cached_and_fetched_rows(redis_tap, backend, direct, desc):
    """range 取行期间，别的协程只把中间那一行读进了缓存：缓存里的和读回的照样按索引的次序排好"""
    await _insert(direct, *(_item(i, qty=i) for i in (1, 2, 3)))
    async with _session(backend) as session:
        repo = session.using(Item)

        async def meddle(_command: Command):
            assert await repo.get(id=2) is not None

        redis_tap.before("HGETALL", meddle)
        rows = await repo.range(time=(1, 3), limit=-1, desc=desc)
        assert rows.qty.tolist() == ([3, 2, 1] if desc else [1, 2, 3])
        assert _ids(rows) == rows.qty.tolist()
        assert set(_cached(session)["行"]) == {1, 2, 3}


async def test_range_skips_own_insert_deleted_during_fetch(redis_tap, backend, direct):
    """
    range 取行期间，别的协程把要取的行读进了缓存、又删掉了本事务 insert 的那行：它没去读库，结果里不该有它，也不能拿读回
    的行去填它的位置
    """
    await _insert(direct, _item(1, owner=6))
    async with _session(backend) as session:
        repo = session.using(Item)
        await repo.insert(_item(2, owner=6))

        async def meddle(_command: Command):
            assert await repo.get(id=1) is not None
            repo.delete(2)

        redis_tap.before("HGETALL", meddle)
        rows = await repo.range(owner=(6, 6), limit=-1)
        assert rows.time.tolist() == [1]


@pytest.mark.parametrize("point", ["before", "after"])
async def test_cache_moves_during_fetch(redis_tap, backend, direct, point):
    """
    range 取行期间，别的协程往缓存里放了很多行、又拿掉几行：缓存里原来的行存放的位置都变了，结果照样是对的
    """
    await _insert(direct, *(_item(i, owner=6, qty=i) for i in range(1, 41)))
    async with _session(backend) as session:
        repo = session.using(Item)
        for i in range(100, 105):
            await repo.insert(_item(i, owner=7))
        assert len(await repo.range(time=(11, 20), limit=-1)) == 10
        for i in range(41, 46):
            await repo.insert(_item(i, owner=6, qty=i))

        async def meddle(_command: Command):
            for i in range(100, 105):
                repo.delete(i)
            for i in range(1000, 2000):
                await repo.insert(_item(i, owner=7))

        getattr(redis_tap, point)("HGETALL", meddle)
        rows = await repo.range(owner=(6, 6), limit=-1)
        assert _ids(rows) == rows.qty.tolist() == list(range(1, 46))
        assert len(await repo.range(owner=(7, 7), limit=-1)) == 1000
        session.discard()


@pytest.mark.parametrize("action", ["delete", "move"])
@pytest.mark.parametrize("point", ["before", "after"])
@pytest.mark.parametrize("command", ["ZRANGE", "HGETALL"])
async def test_limited_read_replaces_row_taken_by_sibling(
    redis_tap, backend, direct, command, point, action
):
    """
    截断读（get 就是只取一行）收发到一半时，别的协程把它读到的第一行删了、改走了：换成后面的行，不能少给
    """
    await _insert(direct, *(_item(i, owner=6) for i in range(1, 7)))
    async with _session(backend) as session:
        repo = session.using(Item)

        def take(row_id: int):
            async def hook(_command: Command) -> None:
                row = await repo.get(id=row_id)
                if action == "delete":
                    repo.delete(row_id)
                else:
                    row.owner = 7
                    await repo.update(row)

            getattr(redis_tap, point)(command, hook)

        take(1)
        assert _ids(await repo.get(owner=6)) == [2]
        take(3)
        assert _ids(await repo.range(owner=(6, 6), limit=3)) == [2, 4, 5]


async def test_get_sees_row_inserted_by_sibling(redis_tap, backend, direct):
    """get 收发到一半时，别的协程插入了要找的行：库里没有也要返回它"""
    async with _session(backend) as session:
        repo = session.using(Item)

        async def insert(_command: Command) -> None:
            await repo.insert(_item(5, owner=6))

        redis_tap.after("ZRANGE", insert)
        assert _ids(await repo.get(owner=6)) == [5]


async def test_count_sees_writes_during_read(redis_tap, backend, direct):
    """count 读库期间，同一个事务的别的协程删了一行、插了一行、改走一行：都算上，同它们先执行"""
    await _insert(direct, *(_item(i, owner=6) for i in (1, 2, 3)))
    async with _session(backend) as session:
        repo = session.using(Item)

        async def meddle(_command: Command):
            rows = await repo.range(owner=(6, 6))
            repo.delete(1)
            moved = rows[1]
            moved.owner = 7
            await repo.update(moved)
            for row_id in (4, 5, 6):
                await repo.insert(_item(row_id, owner=6))

        redis_tap.after("ZLEXCOUNT", meddle)
        assert await repo.count(owner=(6, 6)) == 4  # 3、4、5、6


async def test_read_while_committing(redis_tap, backend, direct):
    """提交的回复还没到，别的协程接着读：读到的没有错，提交完事务就结束了，读到的不留到下一个事务里"""
    await _insert(direct, _item(1, owner=6))
    session = _session(backend)
    async with session:
        repo = session.using(Item)
        await repo.insert(_item(2, owner=6))
        held = redis_tap.hold_reply("EVALSHA")
        committing = asyncio.create_task(session.commit())
        await held.reached()
        assert _ids(await repo.range(owner=(6, 6))) == [1, 2]
        assert _ids(await repo.get(id=1)) == [1]
        held.release()
        assert await committing == {}
    async with session:
        assert _cached(session) == {}


# ================================ 副本落后 ================================


async def test_count_on_lagging_replica_is_caught(redis_tap, backend, direct):
    """
    副本还没有最新插入的一行，少数了一行：本事务又删过区间里的行，结果不是负数、不会被钳，提交时 CNT 对不上，判竞态
    """
    await _insert(direct, *(_item(i, owner=7) for i in (1, 2, 3)))

    async def one_less(command: Command):
        command.reply = b":%d\r\n" % (int(command.reply[1:]) - 1)

    with pytest.raises(RaceCondition, match="Range changed"):
        async with _session(backend) as session:
            repo = session.using(Item)
            assert await repo.get(id=1) is not None
            repo.delete(1)
            redis_tap.after("ZLEXCOUNT", one_less)
            assert await repo.count(owner=(7, 7)) == 1  # 实际是 2
            await repo.insert(_item(9, owner=99))


async def _look_elsewhere(command: Command) -> None:
    """这条命令读到的是落后的副本，那里还没有这个 key"""
    command.args[1] += b":not-yet"


async def _new_logs(direct: Backend, count: int) -> None:
    """owner=7 的 1..count 号，id 和号一样"""
    async with _session(direct) as session:
        repo = session.using(Log)
        for row_id in range(1, count + 1):
            row = Log.new_row(id_=row_id)
            row.owner = 7
            await repo.insert(row)


async def _consume(repo, limit: int) -> list[int]:
    """提交序号列推荐的消费写法：往后读，缺号时用一次闭区间的 range 确认这一段，返回处理了哪些号"""
    handled: list[int] = []
    rows = await repo.range(seq=(1, np.inf), owner=7, limit=limit, phantom_check=False)
    expected = 1
    for seq in rows.seq.tolist():
        if expected < seq:
            gap = await repo.range(seq=(expected, seq - 1), owner=7, limit=-1)
            handled += gap.seq.tolist()
        handled.append(seq)
        expected = seq + 1
    return handled


async def test_row_missed_on_lagging_replica_is_recovered(redis_tap, backend, direct):
    """
    取行的副本落后，读不到中间那一行：phantom_check=False 时 range 静默跳过它，消费方发现缺号，再读一次补上
    """
    await _new_logs(direct, 4)
    row_key = f"{INSTANCE}:Log:{{CLU1}}:id:3".encode()
    redis_tap.before("HGETALL", _look_elsewhere, match=lambda c: c.args[1] == row_key)
    async with _session(backend) as session:
        assert await _consume(session.using(Log), limit=10) == [1, 2, 3, 4]


async def test_gap_confirmed_on_lagging_replica_is_race(redis_tap, backend, direct):
    """缺号确认的那次读也落到落后的副本、读空了，master 上其实有这一行：提交时判竞态，不能把这一号跳过去"""
    await _new_logs(direct, 4)
    row_key = f"{INSTANCE}:Log:{{CLU1}}:id:3".encode()
    redis_tap.before("HGETALL", _look_elsewhere, match=lambda c: c.args[1] == row_key)
    redis_tap.before("ZRANGE", _look_elsewhere, skip=1)
    with pytest.raises(RaceCondition):
        async with _session(backend) as session:
            assert await _consume(session.using(Log), limit=10) == [1, 2, 4]
            await session.using(Item).insert(_item(1))
    async with _session(backend) as session:
        assert await _consume(session.using(Log), limit=10) == [1, 2, 3, 4]
        await session.using(Item).insert(_item(1))


@pytest.mark.parametrize("limit", [3, -1])
async def test_connection_breaks_between_trips(
    redis_tap, backend, direct, monkeypatch, limit
):
    """
    本事务改过这个索引的 range 分两趟，查完索引要先回到 Task 里合并。取行的命令写不出去（连接刚刚坏了）：换一条连接接着取，索引不用重
    查，结果一样
    """
    await _insert(direct, *(_item(i, owner=6) for i in range(1, 5)))
    loop = asyncio.get_running_loop()
    create_future, open_socket = loop.create_future, native._open_socket
    opened: list[socket.socket] = []
    reading: asyncio.Task | None = None

    async def noting(params) -> socket.socket:
        opened.append(await open_socket(params))
        return opened[-1]

    def breaking() -> asyncio.Future:
        future = create_future()
        if reading and asyncio.current_task() is reading and len(opened) == 1:
            # 收到索引时叫醒 Task 的就是它，这个回调排在 Task 前面
            future.add_done_callback(lambda _: opened[0].shutdown(socket.SHUT_WR))
        return future

    monkeypatch.setattr(native, "_open_socket", noting)
    monkeypatch.setattr(loop, "create_future", breaking)
    expected = [-5, 1, 2, 3, 4][: limit if limit > 0 else None]
    async with _session(backend) as session:
        session.only_master = True  # 每个节点各有一个连接池
        repo = session.using(Item)
        await repo.insert(_item(-5, owner=6))
        assert await repo.get(id=1) is not None  # 这条连接用过了
        redis_tap.log.clear()
        reading = asyncio.create_task(repo.range(owner=(6, 6), limit=limit))
        assert _ids(await reading) == expected
        index, *rows = redis_tap.log
        session.discard()
    assert index.name == "ZRANGE"
    assert [row.name for row in rows] == ["HGETALL"] * len(expected[2:])
    assert {row.conn for row in rows} == {index.conn + 1}


async def test_large_gap_is_one_read(redis_tap, backend, direct):
    """头部裁掉一大段之后，确认这一整段缺口只读一次，代价不随缺口长度增长"""
    await _new_logs(direct, 203)
    async with _session(direct) as session:
        repo = session.using(Log)
        for row in await repo.range(seq=(1, 200), owner=7, limit=-1):
            repo.delete(int(row.id))
    async with _session(backend) as session:
        assert await _consume(session.using(Log), limit=10) == [201, 202, 203]
        assert redis_tap.names() == ["ZRANGE"] + ["HGETALL"] * 3 + ["ZRANGE"]


# ================================ 取消 ================================

# 一次 range 停下来的几个地方：命令还没到 Redis、回复还没交出来；第二条 HGETALL 是已经收到了半批
STOPS = [
    ("before", "ZRANGE", 0),
    ("after", "ZRANGE", 0),
    ("before", "HGETALL", 0),
    ("after", "HGETALL", 0),
    ("after", "HGETALL", 1),
]


async def _still_fine(session: Session, repo) -> None:
    """同一个客户端接着用：读到的都对（没有拿到别人的回复），事务也提交得了"""
    assert _ids(await repo.get(id=5)) == [5]
    assert _ids(await repo.range(time=(4, 5), limit=1)) == [4]
    assert await repo.count(owner=(6, 6)) == 3
    assert _ids(await repo.range(owner=(6, 6), limit=-1)) == [1, 2, 3]
    assert await repo.get(id=404) is None
    await repo.insert(_item(9))
    await session.commit()


@pytest.mark.parametrize("max_connections", [1, 64])
@pytest.mark.parametrize("point, command, skip", STOPS)
async def test_cancel_while_reading(
    redis_tap, redis_url, direct, point, command, skip, max_connections
):
    """
    等回复时取消：事务缓存和没读过一样，迟到的回复不会交给下一个操作。只有一条连接时，后面的读用的就是（或者要等）刚才那条
    """
    backend = await redis_tap.backend(redis_url, max_connections=max_connections)
    await _insert(direct, *(_item(i, owner=6) for i in (1, 2, 3)), _item(4), _item(5))
    async with _session(backend) as session:
        session.only_master = True  # 每个客户端各有各的连接池
        repo = session.using(Item)
        assert await repo.get(id=4) is not None
        before = _cached(session)
        hold = redis_tap.hold_command if point == "before" else redis_tap.hold_reply
        held = hold(command, skip=skip)
        reading = asyncio.create_task(repo.range(owner=(6, 6), limit=-1))
        await held.reached()
        reading.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reading
        assert _cached(session) == before
        held.release()
        await _still_fine(session, repo)


@pytest.mark.parametrize("reader", ["get_by_id", "get_unique", "count"])
async def test_cancel_other_reads(redis_tap, redis_url, direct, reader):
    """get、count 等回复时取消，同上"""
    backend = await redis_tap.backend(redis_url, max_connections=1)
    await _insert(direct, *(_item(i, owner=6) for i in (1, 2, 3)), _item(4), _item(5))
    async with _session(backend) as session:
        session.only_master = True
        repo = session.using(Item)
        if reader == "count":
            command, read = "ZLEXCOUNT", repo.count(owner=(6, 6))
        else:
            command, read = "HGETALL", READERS[reader](repo)
        held = redis_tap.hold_reply(command)
        reading = asyncio.create_task(read)
        await held.reached()
        reading.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reading
        assert _cached(session) == {}
        held.release()
        await _still_fine(session, repo)


async def test_cancel_races_with_the_reply(redis_tap, backend, direct):
    """
    取消和最后一条回复前后脚到，差几轮事件循环都试一遍：要么读完了，要么像没读过一样，缓存里不能只有一半
    """
    await _insert(direct, *(_item(i, owner=6) for i in (1, 2, 3)))
    finished = 0
    for turns in range(200):
        async with _session(backend) as session:
            repo = session.using(Item)
            held = redis_tap.hold_reply("HGETALL", skip=2)
            reading = asyncio.create_task(repo.range(owner=(6, 6), limit=-1))
            await held.reached()
            held.release()
            for _ in range(turns):
                await asyncio.sleep(0)
            reading.cancel()
            try:
                assert _ids(await reading) == [1, 2, 3]
            except asyncio.CancelledError:
                finished = 0
            else:
                finished += 1
            found = _cached(session)
            assert (set(found.get("行", ())), len(found.get("观察", ()))) in (
                (set(), 0),
                ({1, 2, 3}, 1),
            )
            assert _ids(await repo.range(owner=(6, 6), limit=-1)) == [1, 2, 3]
            session.discard()
        if finished == 5:  # 连着几次都是先读完的，再晚也一样了
            break
    else:
        pytest.fail("一直没等到读完")


async def test_cancel_while_waiting_for_connection(redis_tap, redis_url, direct):
    """连接都占着，排队等连接时取消：不影响占着连接的那个读，也不少一个名额"""
    backend = await redis_tap.backend(redis_url, max_connections=1)
    await _insert(direct, *(_item(i, owner=6) for i in (1, 2, 3)), _item(4), _item(5))
    async with _session(backend) as session:
        session.only_master = True
        repo = session.using(Item)
        held = redis_tap.hold_reply("ZRANGE")
        reading = asyncio.create_task(repo.range(owner=(6, 6), limit=-1))
        await held.reached()
        waiting = asyncio.create_task(repo.get(id=4))
        await asyncio.wait([waiting], timeout=0.05)
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
        held.release()
        assert _ids(await reading) == [1, 2, 3]
        await _still_fine(session, repo)


async def test_one_connection_is_enough(redis_tap, redis_url, direct):
    """只有一条连接，几个读排队用：不会互相等死，结果各是各的"""
    backend = await redis_tap.backend(redis_url, max_connections=1)
    await _insert(direct, *(_item(i, owner=i % 3) for i in range(1, 13)))
    async with _session(backend) as session:
        session.only_master = True
        repo = session.using(Item)
        results = await asyncio.gather(
            *(repo.range(owner=(i, i), limit=-1) for i in range(3)),
            *(repo.get(id=i) for i in range(1, 13)),
            *(repo.count(owner=(i, i)) for i in range(3)),
        )
        assert [_ids(rows) for rows in results[:3]] == [
            [i for i in range(1, 13) if i % 3 == owner] for owner in range(3)
        ]
        assert [int(row.id) for row in results[3:15]] == list(range(1, 13))
        assert results[15:] == [4, 4, 4]


# ================================ 断线、超时、出错 ================================


@pytest.mark.parametrize(
    "point, command, skip, half",
    [
        *((*stop, False) for stop in STOPS),
        *((*stop, True) for stop in STOPS if stop[0] == "after"),
    ],
)
async def test_disconnect_while_reading(
    redis_tap, backend, direct, point, command, skip, half
):
    """
    读到一半断线：抛 redis-py 的 ConnectionError，缓存和没读过一样；换条连接接着用。half 是断开之前收到了半条回复
    """
    await _insert(direct, *(_item(i, owner=6) for i in (1, 2, 3)), _item(4), _item(5))

    async def cut(command: Command):
        raise Disconnect(command.reply[: len(command.reply) // 2] if half else b"")

    async with _session(backend) as session:
        repo = session.using(Item)
        assert await repo.get(id=4) is not None
        before = _cached(session)
        getattr(redis_tap, point)(command, cut, skip=skip)
        with pytest.raises(redis.exceptions.ConnectionError):
            await repo.range(owner=(6, 6), limit=-1)
        assert _cached(session) == before
        await _still_fine(session, repo)


async def test_trouble_in_second_batch(redis_tap, backend, direct):
    """
    行太多、分两次往返取：第二批里断线，第一批也不能留在缓存里；第二批里有一行刚被删，只少那一行，次序不乱
    """
    batch = RedisBackendClient.RANGE_PIPELINE_CHUNK
    ids = list(range(1, batch + 201))
    await _insert(direct, *(_item(i, owner=6, qty=i) for i in ids))
    late = f":id:{batch + 100}".encode()

    async def cut(_command: Command):
        raise Disconnect

    async def intrude(_command: Command):
        await _delete(direct, batch + 100)

    async with _session(backend) as session:
        repo = session.using(Item)
        assert _ids(await repo.range(time=(5, 7))) == [5, 6, 7]
        before = _cached(session)
        redis_tap.after("HGETALL", cut, match=lambda c: c.args[1].endswith(late))
        with pytest.raises(redis.exceptions.ConnectionError):
            await repo.range(owner=(6, 6), limit=-1)
        assert _cached(session) == before

        redis_tap.before("HGETALL", intrude)
        rows = await repo.range(owner=(6, 6), limit=-1)
        ids.remove(batch + 100)
        assert _ids(rows) == rows.qty.tolist() == ids


@pytest.mark.parametrize("reader", ["get_by_id", "get_unique", "count"])
async def test_disconnect_other_reads(redis_tap, backend, direct, reader):
    """get、count 等回复时断线，同上"""
    await _insert(direct, *(_item(i, owner=6) for i in (1, 2, 3)), _item(4), _item(5))

    async def cut(_command: Command):
        raise Disconnect

    async with _session(backend) as session:
        repo = session.using(Item)
        redis_tap.after("ZLEXCOUNT" if reader == "count" else "HGETALL", cut)
        with pytest.raises(redis.exceptions.ConnectionError):
            if reader == "count":
                await repo.count(owner=(6, 6))
            else:
                await READERS[reader](repo)
        assert _cached(session) == {}
        await _still_fine(session, repo)


async def test_socket_timeout_while_reading(redis_tap, redis_url, direct):
    """回复一直不来：抛 redis-py 的 TimeoutError，缓存和没读过一样，接着还能用"""
    backend = await redis_tap.backend(redis_url + "?socket_timeout=1")
    await _insert(direct, *(_item(i, owner=6) for i in (1, 2, 3)), _item(4), _item(5))
    async with _session(backend) as session:
        repo = session.using(Item)
        held = redis_tap.hold_reply("HGETALL", skip=1)
        with pytest.raises(redis.exceptions.TimeoutError):
            await repo.range(owner=(6, 6), limit=-1)
        assert _cached(session) == {}
        held.release()
        await _still_fine(session, repo)


@pytest.mark.parametrize("broken", ["missing field", "bad number", "wrong type"])
async def test_unreadable_row(redis_tap, redis_url, direct, broken):
    """
    读回的几行里有一行是坏的（少了字段、不是数字、key 根本不是 hash）：抛异常，缓存里不留下别的几行；这条连接上后面的回复
    照样收完，下一个读拿到的是自己的
    """
    backend = await redis_tap.backend(redis_url, max_connections=1)
    await _insert(direct, *(_item(i, owner=6) for i in (1, 2, 3)), _item(4), _item(5))
    async with _session(backend) as session:
        session.only_master = True
        repo = session.using(Item)
        key = RedisBackendClient.row_key(repo.ref, 2)
        io = direct.master.io
        kept = io.dump(key)
        if broken == "missing field":
            io.hdel(key, "qty")
        elif broken == "bad number":
            io.hset(key, "qty", "many")
        else:
            io.delete(key)
            io.set(key, "x")
        expected = {
            "missing field": KeyError,
            "bad number": ValueError,
            "wrong type": redis.exceptions.ResponseError,
        }[broken]
        with pytest.raises(expected):
            await repo.range(owner=(6, 6), limit=-1)
        with pytest.raises(expected):
            await repo.get(id=2)
        assert _cached(session) == {}
        io.restore(key, 0, kept, replace=True)
        await _still_fine(session, repo)


# ================================ 事务已经换了一轮 ================================


@pytest.mark.parametrize("then", ["ended", "next attempt"])
@pytest.mark.parametrize(
    "reader, command",
    [
        ("get_by_id", "HGETALL"),
        ("get_id", "HGETALL"),
        ("get_unique", "ZRANGE"),
        ("get_unique", "HGETALL"),
        ("get_nonunique", "HGETALL"),
        ("range", "ZRANGE"),
        ("range", "HGETALL"),
        ("count", "ZLEXCOUNT"),
    ],
)
async def test_late_read_leaves_next_attempt_alone(
    redis_tap, backend, direct, reader, command, then
):
    """
    gather 里没收尾的协程：事务已经结束、或者已经开始下一次重试，上一次的读才回来。读到的不能进新的那份事务缓存，否则新的
    一次会带着没读过的行、没做过的观察去提交；这个读自己报错还是返回都行
    """
    await _insert(direct, _item(1, owner=6, model=1.5), _item(2, owner=6))
    session = _session(backend)
    async with session:
        repo = session.using(Item)
        held = redis_tap.hold_reply(command)
        if reader == "count":
            late = asyncio.create_task(repo.count(owner=(6, 6)))
        else:
            late = asyncio.create_task(READERS[reader](repo))
        await held.reached()
        session.discard()
        if then == "ended":
            held.release()
            await asyncio.wait([late])
            assert not session.active
        async with session:
            held.release()
            await asyncio.wait([late])
            assert _cached(session) == {}
            assert late.exception() is None or then == "ended"
            # 别的事务改过那一行，和新的这次没有关系
            await _update(direct, 1, qty=5, owner=66)
            await session.using(Item).insert(_item(3))


async def test_abandoned_read(redis_tap, redis_url, direct):
    """读到一半就没人要了：协程、repo、会话都回收了，回复才到。不出错，连接还能用"""
    backend = await redis_tap.backend(redis_url, max_connections=1)
    await _insert(direct, *(_item(i, owner=6) for i in (1, 2, 3)), _item(4), _item(5))
    session = _session(backend)
    await session.__aenter__()
    session.only_master = True
    assert await session.using(Item).get(id=5) is not None  # 先把连接建好
    held = redis_tap.hold_reply("ZRANGE")
    reading = session.using(Item).range(owner=(6, 6), limit=-1)
    waiting = reading.send(None)  # 不经过 Task，自己推一步：命令发出去了，停在等回复上
    await held.reached()
    reading.close()
    del reading, waiting, session
    gc.collect()
    held.release()
    async with _session(backend) as session:
        session.only_master = True
        await _still_fine(session, session.using(Item))


# ================================ 关闭之后 ================================


@pytest.mark.parametrize("reader", [*READERS, "count"])
async def test_read_after_close(redis_tap, backend, direct, reader):
    """后端关掉之后再读，报的是自己的 ConnectionError，不去连数据库；不用读库的照常"""
    await _insert(direct, _item(1, owner=6, model=1.5), _item(2, owner=6))
    async with _session(backend) as session:
        repo = session.using(Item)
        assert await repo.get(id=2) is not None
        await backend.close()
        redis_tap.log.clear()
        with pytest.raises(ConnectionError, match="连接已关闭"):
            if reader == "count":
                await repo.count(owner=(6, 6))
            else:
                await READERS[reader](repo)
        assert _ids(await repo.get(id=2)) == [2]
        assert len(await repo.range(owner=(6, 6), limit=0)) == 0
    assert redis_tap.names() == []


async def test_close_while_reading(redis_tap, backend, direct):
    """读到一半后端被关掉：这个读要结束（抛连接错误），不能一直等下去"""
    await _insert(direct, _item(1, owner=6))
    async with _session(backend) as session:
        repo = session.using(Item)
        held = redis_tap.hold_reply("ZRANGE")
        reading = asyncio.create_task(repo.range(owner=(6, 6), limit=-1))
        await held.reached()
        async with asyncio.timeout(10):
            await backend.close()
            with pytest.raises((ConnectionError, redis.exceptions.ConnectionError)):
                await reading
        assert _cached(session) == {}
        held.release()


# ================================ 协程该有的样子 ================================


async def test_forgotten_await(redis_tap, backend, direct):
    """忘了写 await：和协程一样有 RuntimeWarning，而且什么都没做。写库的忘了 await 尤其不能悄悄过去"""
    await _insert(direct, _item(1, owner=6))
    async with _session(backend) as session:
        repo = session.using(Item)
        row = await repo.get(id=1)
        row.qty = 9
        before = _cached(session)
        redis_tap.log.clear()
        for forget in (
            lambda: repo.get(id=2),
            lambda: repo.get_by_id(2),
            lambda: repo.range(owner=(6, 6)),
            lambda: repo.count(owner=(6, 6)),
            lambda: repo.insert(_item(3)),
            lambda: repo.update(row),
        ):
            with pytest.warns(
                RuntimeWarning, match=r"coroutine '.*' was never awaited"
            ):
                forget()
        await asyncio.sleep(0)
        assert _cached(session) == before
    assert redis_tap.names() == []


async def test_awaited_later(redis_tap, backend, direct):
    """先建好、之后才 await 的：按 await 那一刻的事务状态执行，参数不对也是 await 时才报"""
    await _insert(direct, _item(1, owner=6))
    async with _session(backend) as session:
        repo = session.using(Item)
        by_name, by_id, everything = (
            repo.get(name="n2"),
            repo.get(id=2),
            repo.range(owner=(6, 6)),
        )
        how_many, wrong = repo.count(owner=(6, 6)), repo.range(nope=(1, 2))
        mine = _item(2, owner=6)
        inserting = repo.insert(mine)
        assert redis_tap.names() == [] and _cached(session) == {}
        mine.qty = 5  # 还没 await，写进去的是改过的
        await inserting
        assert _ids(await by_name) == _ids(await by_id) == [2]
        assert (await repo.get(id=2)).qty == 5
        assert _ids(await everything) == [1, 2]
        assert await how_many == 2
        with pytest.raises(ValueError, match="nope"):
            await wrong

        row = await repo.get(id=1)
        updating = repo.update(row)
        row.qty = 7
        await updating
        assert (await repo.get(id=1)).qty == 7


async def test_awaitables_fit_asyncio(backend, direct):
    """能直接交给 asyncio 的各种工具，也有协程的方法；await 过的不能再 await"""
    await _insert(direct, _item(1, owner=6), _item(2, owner=6))
    async with _session(backend) as session:
        repo = session.using(Item)
        assert asyncio.iscoroutine(reading := repo.get(id=1))
        assert _ids(await asyncio.create_task(reading, name="read")) == [1]
        assert _ids(await asyncio.wait_for(repo.get(name="n2"), 5)) == [2]
        assert _ids(await asyncio.shield(repo.range(time=(1, 2)))) == [1, 2]
        async with asyncio.TaskGroup() as group:
            tasks = [group.create_task(repo.count(owner=(i, i))) for i in (6, 7)]
        assert [task.result() for task in tasks] == [2, 0]

        done = repo.get(id=1)
        await done
        with pytest.raises(RuntimeError, match="cannot reuse already awaited"):
            await done
        with warnings.catch_warnings():
            warnings.simplefilter("error", RuntimeWarning)
            repo.get(id=3).close()  # 主动 close 的不算忘了 await


# ================================ 常见的写法不走慢路径 ================================


async def test_common_forms_stay_in_the_core(backend, direct):
    """
    内核可以把少见的写法交给 `SessionRepository` 的 *_slow_、把读库交给客户端的 Python 方法，结果一样只是慢，比对结果看不出来。常见
    写法、连得上的库不能走那些路
    """
    slow = {
        function.__code__: name
        for name, function in vars(SessionRepository).items()
        if name.endswith("_slow_")
    }
    assert len(slow) == 5
    for name in ("zrange_bylex_", "zlexcount_", "hgetall_many_"):
        slow[getattr(RedisBackendClient, name).__code__] = name
    called: list[str] = []

    def note_calls(frame: FrameType, event: str, _arg: object) -> None:
        if event == "call" and frame.f_code in slow:
            called.append(slow[frame.f_code])

    await _insert(direct, *(_item(i, owner=6) for i in range(1, 8)))
    async with _session(backend) as session:
        repo, logs = session.using(Item), session.using(Log)
        sys.setprofile(note_calls)
        try:
            row = await repo.get(id=1)
            assert _ids(await repo.get(id=row.id)) == [1]
            assert _ids(await repo.get(name="n2")) == [2]
            assert _ids(await repo.get(owner=np.int64(6))) == [1]
            assert await repo.get(id=404) is None
            assert len(await repo.range(owner=(6, 6), limit=3)) == 3
            assert len(await repo.range(time=(1, np.inf), limit=-1, desc=True)) == 7
            assert len(await repo.range(time=("(1", 5), phantom_check=False)) == 4
            assert len(await repo.range(name=("n1", "n3"))) == 3
            assert await repo.count(owner=(6, 6)) == 7
            assert await repo.count(time=(f"({row.time}", np.inf)) == 6
            assert len(await logs.range(seq=(1, np.inf), owner=7, limit=10)) == 0
            assert await logs.get(seq=1, owner=7) is None
            # 第一个参数给索引名的写法
            assert _ids(await repo.get("name", "n4")) == [4]
            assert await logs.get("seq", 1, owner=7) is None
            assert len(await repo.range("owner", 6, 6, 3, True, False)) == 3
            assert len(await logs.range("seq", 1, np.inf, owner=7)) == 0
            assert await repo.count("owner", 6, 6) == 7
            row.qty += 1
            await repo.update(row)
            repo.delete(2)
            await repo.insert(_item(20))
            rows = await repo.range(owner=(0, 6), limit=2)  # 要合并本事务的改动
            assert _ids(rows) == [20, 1]
            async with repo.upsert(name="n3") as hero:
                hero.qty += 1
            assert called == []
            await repo.get(id="3")
            assert called == ["get_slow_", "get_by_id_slow_"]  # 走了的话看得到
        finally:
            sys.setprofile(None)


async def test_transactions_do_not_leak(redis_url, direct):
    """整个事务反复跑：读、写、提交、撞车重试、撤销、读到一半取消。GC 管着的对象个数、进程占的内存都不涨"""
    process = pytest.importorskip("psutil").Process()
    await _insert(direct, *(_item(i, owner=6) for i in range(1, 31)))

    async def once(i: int) -> None:
        async with _session(direct) as session:
            repo = session.using(Item)
            row = await repo.get(id=1 + i % 20)
            assert await repo.get(name="nobody") is None
            assert len(await repo.range(owner=(6, 6), limit=20)) == 20
            assert await repo.count(owner=(6, 6)) == 30
            row.qty += 1
            await repo.update(row)
            await repo.insert(_item(-1 - i % 7, owner=6))
            assert len(await repo.range(owner=(6, 6), limit=-1)) == 31
            async with repo.upsert(name="n25") as known, repo.upsert(time=99) as new:
                known.qty += 1
                new.name = "new"
            repo.delete(int(new.id))
            repo.delete(-1 - i % 7)
            with pytest.raises(UniqueViolation):
                await repo.insert(_item(98, name="n25"))
            waiting = asyncio.ensure_future(repo.range(time=(1, 9)))
            await asyncio.sleep(0)
            waiting.cancel()
            await asyncio.gather(waiting, return_exceptions=True)
            if i % 4 == 0:
                session.discard()
        with pytest.raises(RaceCondition):
            async with _session(direct) as loser:
                repo = loser.using(Item)
                row = await repo.get(id=30)
                await _update(direct, 30, qty=row.qty + 1)
                row.qty += 1
                await repo.update(row)

    async def grown(times: int) -> tuple[int, int]:
        gc.collect()
        objects, memory = len(gc.get_objects()), process.memory_info().rss
        for i in range(times):
            await once(i)
        gc.collect()
        return len(gc.get_objects()) - objects, process.memory_info().rss - memory

    await grown(100)  # 各种缓存先长到头
    # 真漏的话每一轮都涨，别的原因只会偶尔涨一次
    objects, memory = zip(*[await grown(100) for _ in range(4)])
    assert min(objects) < 50, objects
    if "ASAN_OPTIONS" not in os.environ:  # 带内存检查时，释放的内存先留在隔离区里
        assert min(memory) < 100 << 10, memory
