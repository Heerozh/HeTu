"""
没有内核连接池的客户端（SQLite、原生集群……）：`ctx.repo` 的读由 C++ 去等客户端的三个 Python 方法 zrange_bylex_ /
hgetall_many_ / zlexcount_。这里用假的客户端控制它们什么时候返回什么，查 C++ 的可等待对象和 `await 那个方法` 一不一样；读
出来的结果对不对，由各后端都跑的测试管。
"""

import asyncio
import contextvars
import gc
import weakref
from collections.abc import Awaitable, Callable
from typing import Any

import numpy as np
import pytest

from hetu.data import BaseComponent, define_component, property_field
from hetu.data.backend import Session, TableReference
from hetu.data.backend.base import index_member_, index_value_bytes_
from hetu.data.backend.redis_model import RedisModelClient
from hetu.data.rows import schema_of
from hetu.native import core


@define_component(namespace="pytest", force=True)
class Card(BaseComponent):
    owner: np.int64 = property_field(0, index=True)
    name: str = property_field("", unique=True, dtype="<U8")


REF = TableReference(Card, "inst", 1)


def _card(row_id: int, owner: int, name: str) -> np.record:
    row = Card.new_row(id_=row_id)
    row.owner, row.name = owner, name
    row._version = 7
    return row


ROWS = {i: _card(i, i % 2, f"n{i}") for i in range(1, 7)}


def _member(index: str, row: np.record) -> bytes:
    return index_member_(index_value_bytes_(Card, index, row), row.id)


def _raw(row_id: int) -> dict[bytes, bytes]:
    if row_id not in ROWS:
        return {}
    fields = schema_of(Card).row_to_db(ROWS[row_id])
    return {name.encode(): text.encode() for name, text in fields.items()}


class FakeClient:
    """三个读方法都先把调用记进 calls，再返回 answer(答案) 造出来的可等待对象"""

    def __init__(self) -> None:
        self.calls: list[tuple] = []
        self.answer: Callable[[Any], Any] = self.at_once

    @staticmethod
    async def at_once(value: Any) -> Any:
        return value

    index_query_keys_ = RedisModelClient.index_query_keys_
    range_normalize_ = RedisModelClient.range_normalize_
    group_prefix_of_ = RedisModelClient.group_prefix_of_

    def read_pool_(self) -> None:
        return None

    def zrange_bylex_(
        self, key: str, left: bytes, right: bytes, desc: bool, limit: int
    ):
        self.calls.append(("zrange", key, left, right, desc, limit))
        lo, hi = (right[1:], left[1:]) if desc else (left[1:], right[1:])
        index = key.rsplit(":", 1)[1]
        members = sorted(_member(index, row) for row in ROWS.values())
        found = [m for m in members if lo <= m <= hi]
        found = found[::-1] if desc else found
        return self.answer(found if limit < 0 else found[:limit])

    def hgetall_many_(self, ref: TableReference, row_ids):
        self.calls.append(("hgetall", ref, list(row_ids)))
        return self.answer([_raw(row_id) for row_id in row_ids])

    def zlexcount_(self, key: str, lo: bytes, hi: bytes):
        self.calls.append(("zlexcount", key, lo, hi))
        index = key.rsplit(":", 1)[1]
        members = [_member(index, row) for row in ROWS.values()]
        return self.answer(sum(lo[1:] <= m <= hi[1:] for m in members))


class FakeBackend:
    def __init__(self) -> None:
        self.master = self.master_or_servant = FakeClient()


@pytest.fixture
async def opened():
    """(假客户端, repo)"""
    backend = FakeBackend()
    session = Session(backend, "inst", 1)  # type: ignore[arg-type]
    async with _Discarded(session):
        yield backend.master, session.using(Card)


class _Discarded:
    """进入 session，离开时不提交"""

    def __init__(self, session: Session) -> None:
        self.session = session

    async def __aenter__(self) -> Session:
        return await self.session.__aenter__()

    async def __aexit__(self, *_exc: object) -> None:
        self.session.discard()


READS: dict[str, Callable[[Any], Awaitable[Any]]] = {
    "get_by_id": lambda repo: repo.get_by_id(3),
    "get": lambda repo: repo.get(name="n3"),
    "range": lambda repo: repo.range(owner=(0, 1), limit=4),
    "count": lambda repo: repo.count(owner=(1, 1)),
}
reads = pytest.mark.parametrize("read", READS.values(), ids=READS)


# ============ 问什么、怎么用答案 ============


async def test_what_is_asked(opened):
    """各读法调哪几个方法、参数是什么；读过的行不再去取"""
    client, repo = opened
    table = "inst:Card:{CLU1}"
    assert (await repo.get_by_id(3)).name == "n3"
    assert client.calls == [("hgetall", REF, [3])]

    client.calls.clear()
    assert (await repo.get(name="n4")).id == 4
    value = index_value_bytes_(Card, "name", ROWS[4])
    lo, hi = b"[" + value + b"\x00", b"[" + value + b"\x00\xff"
    assert client.calls == [
        ("zrange", f"{table}:index:name", lo, hi, False, 1),
        ("hgetall", REF, [4]),
    ]

    client.calls.clear()
    assert (await repo.range(owner=(0, 1), limit=-1, desc=True)).id.tolist() == [
        5, 3, 1, 6, 4, 2,
    ]  # fmt: skip
    (_zrange, key, left, right, desc, limit), fetched = client.calls
    assert key == f"{table}:index:owner" and left > right and desc and limit == -1
    assert fetched == ("hgetall", REF, [5, 1, 6, 2])  # 3、4 已经在缓存里

    client.calls.clear()
    assert await repo.count(owner=(1, 1)) == 3
    ((_zlexcount, key, lo, hi),) = client.calls
    assert key == f"{table}:index:owner" and lo < hi


async def test_own_writes_are_merged_before_fetching(opened):
    """本事务改过这个索引的：先合并，再只取要返回的库里的行"""
    client, repo = opened
    row = await repo.get_by_id(2)
    row.owner = 9  # 从 0 挪走
    await repo.update(row)
    mine = Card.new_row(id_=100)
    mine.owner, mine.name = 0, "mine"
    await repo.insert(mine)
    client.calls.clear()
    got = await repo.range(owner=(0, 0), limit=2)
    assert got.id.tolist() == [4, 6]
    # 挪走的那行在库的索引里还占着位置，多读一个；取行时没有它
    assert client.calls[0][5] == 3
    assert client.calls[1:] == [("hgetall", REF, [4, 6])]


async def test_empty_answers(opened):
    client, repo = opened
    assert await repo.get_by_id(50) is None
    assert await repo.get(name="none") is None
    assert client.calls[-1][0] == "zrange"  # 索引里没有就不去取行
    assert len(await repo.range(owner=(5, 8))) == 0
    assert await repo.count(owner=(5, 8)) == 0
    # 都登记了观察：再读不用问，提交时要核对
    client.calls.clear()
    assert await repo.get_by_id(50) is None and await repo.get(name="none") is None
    assert client.calls == []


# ============ 和协程一样 ============


@reads
async def test_any_awaitable_will_do(opened, read):
    """客户端可以返回协程、Future、Task，或者内核自己的可等待对象，立刻有结果的也行"""
    client, repo = opened
    want = await read(repo)
    loop = asyncio.get_running_loop()

    def future(value: Any) -> asyncio.Future:
        done = loop.create_future()
        loop.call_soon(done.set_result, value)
        return done

    def finished(value: Any) -> asyncio.Future:
        done = loop.create_future()
        done.set_result(value)
        return done

    async def slow(value: Any) -> Any:
        for _ in range(3):
            await asyncio.sleep(0)
        return value

    for answer in (future, finished, slow, lambda value: loop.create_task(slow(value))):
        repo.session.discard()
        await repo.session.__aenter__()
        client.answer = answer
        got = await read(repo)
        assert np.array_equal(got, want), answer


@reads
async def test_error_from_the_client(opened, read):
    """它抛的异常原样抛出来，操作到此为止"""
    client, repo = opened

    async def broken(_value: Any) -> Any:
        await asyncio.sleep(0)
        raise ConnectionError("boom")

    client.answer = broken
    awaitable = read(repo)
    with pytest.raises(ConnectionError, match="boom"):
        await awaitable
    with pytest.raises(RuntimeError, match="already awaited"):
        await awaitable
    # 出错的读什么都没留下，再读是好的
    client.answer = client.at_once
    assert await read(repo) is not None


@reads
@pytest.mark.parametrize("bad", [None, 5, "text", [b"x", 5], [{b"id": 5}], {}])
async def test_nonsense_from_the_client(opened, read, bad):
    """回复不是说好的样子：抛 Python 异常，不能崩"""
    client, repo = opened
    client.answer = lambda _value: client.at_once(bad)
    if bad == 5 and read is READS["count"]:
        assert await read(repo) == 5
        return
    with pytest.raises((TypeError, KeyError, ValueError)):
        await read(repo)


@reads
async def test_not_awaitable(opened, read):
    client, repo = opened
    client.answer = lambda value: value
    with pytest.raises(TypeError, match="can't be awaited"):
        await read(repo)


@reads
async def test_cancel_reaches_the_client(opened, read):
    """取消传到在等的方法里，它的 finally 会执行"""
    client, repo = opened
    seen: list[str] = []

    async def stuck(_value: Any) -> Any:
        try:
            await asyncio.get_running_loop().create_future()
        except asyncio.CancelledError:
            seen.append("cancelled")
            raise
        finally:
            seen.append("finally")

    client.answer = stuck
    task = asyncio.ensure_future(read(repo))
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert seen == ["cancelled", "finally"]

    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.01):
            await read(repo)
    assert seen == ["cancelled", "finally"] * 2


@reads
async def test_client_may_swallow_the_cancel(opened, read):
    """它接住取消、照样给出结果（或者接着等）的话，读就继续，同 yield from"""
    client, repo = opened
    stuck = False

    async def stubborn(value: Any) -> Any:
        nonlocal stuck
        stuck = True
        try:
            await asyncio.get_running_loop().create_future()
        except asyncio.CancelledError:
            await asyncio.sleep(0)
        return value

    client.answer = stubborn
    task = asyncio.ensure_future(read(repo))
    while not task.done():
        await asyncio.sleep(0)
        if stuck:
            stuck = False
            task.cancel()
    assert not task.cancelled() and task.result() is not None


async def test_throw_and_close_by_hand(opened):
    """不经过 Task，直接 send / throw / close"""
    client, repo = opened
    closed: list[str] = []

    class Step:
        """每次交出一个标记，throw 进来的 KeyError 会接住，当成答案"""

        def __init__(self, value: Any) -> None:
            self.value = value

        def __await__(self):
            try:
                yield "first"
                yield "second"
            except KeyError as e:
                return e.args[0]
            finally:
                closed.append("closed")
            return self.value

    client.answer = Step
    read = repo.get_by_id(3).__await__()
    assert read.send(None) == "first" and read.send(None) == "second"
    with pytest.raises(StopIteration) as done:
        read.send(None)
    assert done.value.value.name == "n3" and closed == ["closed"]

    read = repo.get_by_id(4)
    assert read.send(None) == "first"
    with pytest.raises(StopIteration) as done:
        read.throw(KeyError([_raw(5)]))  # 接住了，拿它当答案
    assert done.value.value.name == "n5"

    read = repo.get_by_id(6)
    read.send(None)
    with pytest.raises(ValueError, match="mine"):
        read.throw(ValueError("mine"))
    with pytest.raises(RuntimeError, match="already awaited"):
        read.send(None)

    read = repo.get_by_id(6)
    read.send(None)
    closed.clear()
    read.close()
    assert closed == ["closed"]
    read.close()  # 再关一次没事
    with pytest.raises(GeneratorExit):
        read = repo.get_by_id(6)
        read.send(None)
        read.throw(GeneratorExit)
    assert closed == ["closed"] * 2


async def test_iterator_without_throw(opened):
    """只有 __next__ 的迭代器也能等，异常就在这里抛"""
    client, repo = opened

    class Plain:
        def __init__(self, _value: Any) -> None:
            self.left = 2

        def __await__(self):
            return self

        def __iter__(self):
            return self

        def __next__(self):
            self.left -= 1
            if self.left < 0:
                raise StopIteration([_raw(3)])

    client.answer = Plain
    assert (await repo.get_by_id(3)).name == "n3"
    read = repo.get_by_id(4)
    read.send(None)
    with pytest.raises(OSError, match="x"):
        read.throw(OSError("x"))
    read = repo.get_by_id(4)
    read.send(None)
    read.close()


async def test_reentered_from_the_client(opened):
    """在等的方法里又去动这个可等待对象：和协程一样报错"""
    client, repo = opened
    errors: list[str] = []

    async def meddle(value: Any) -> Any:
        for touch in (
            lambda: read.send(None),
            lambda: read.close(),
            lambda: read.throw(KeyError()),
        ):
            try:
                touch()
            except ValueError as e:
                errors.append(str(e))
        return value

    client.answer = meddle
    read = repo.get_by_id(3)
    assert (await read).name == "n3"
    assert errors == ["coroutine already executing"] * 3


async def test_same_context(opened):
    client, repo = opened
    var = contextvars.ContextVar("var", default="outside")

    async def look(value: Any) -> Any:
        seen.append(var.get())
        var.set("changed inside")
        return value

    seen: list[str] = []
    client.answer = look
    var.set("caller")
    await repo.get_by_id(3)
    assert seen == ["caller"] and var.get() == "changed inside"  # 和 await 一个协程一样


async def test_abandoned_while_waiting(opened):
    """等到一半没人要了：在等的方法被关掉，环能回收"""
    client, repo = opened
    closed: list[str] = []

    class Marker:
        pass

    async def stuck(_value: Any) -> Any:
        marker = Marker()
        marks.append(weakref.ref(marker))
        try:
            await asyncio.get_running_loop().create_future()
        finally:
            closed.append("closed")

    marks: list[weakref.ref] = []
    client.answer = stuck
    read = repo.get(name="n1")
    read.send(None)
    del read
    assert closed == ["closed"]

    # Task → 可等待对象 → 在等的协程 → Future → Task，外面都不拿着
    task = asyncio.ensure_future(repo.range(owner=(0, 1)))
    await asyncio.sleep(0)
    asyncio.get_running_loop().set_exception_handler(lambda *_: None)
    try:
        del task
        gc.collect()
    finally:
        asyncio.get_running_loop().set_exception_handler(None)
    assert closed == ["closed"] * 2 and all(mark() is None for mark in marks)


async def test_never_awaited(opened):
    client, repo = opened
    read = repo.get_slow_("name", "n1")
    read.close()
    with pytest.warns(RuntimeWarning, match=r"SessionRepository\.get.*never awaited"):
        repo.get(name="n1")
    assert client.calls == []


async def test_no_leaks(opened):
    """各种结局反复来，引用计数不变"""
    import sys

    client, repo = opened

    async def broken(_value: Any) -> Any:
        raise ConnectionError

    async def once(answer: Callable[[Any], Any]) -> None:
        client.answer = answer
        repo.session.discard()
        await repo.session.__aenter__()
        for read in READS.values():
            try:
                await read(repo)
            except ConnectionError, TypeError:
                pass
            waiting = read(repo)
            waiting.close()

    watched = (client, repo, Card, REF, repo.session)
    for answer in (client.at_once, broken, lambda value: value):
        await once(answer)
        gc.collect()
        before = [sys.getrefcount(o) for o in watched]
        for _ in range(50):
            await once(answer)
        gc.collect()
        client.calls.clear()
        after = [sys.getrefcount(o) for o in watched]
        assert all(abs(b - a) <= 2 for a, b in zip(before, after)), (before, after)


def test_only_one_kind_of_awaitable():
    """拒收之后走 Python 的写法返回协程，常见写法返回内核的对象，都算可等待对象"""
    import inspect

    repo = Session(FakeBackend(), "inst", 1).using(Card)  # type: ignore[arg-type]
    for read in (
        repo.get(name="a"),
        repo.get("name", "a", _group=None),
        repo.get_by_id("3"),
    ):
        assert inspect.isawaitable(read)
        read.close()
    assert isinstance(repo, core.Repo)
