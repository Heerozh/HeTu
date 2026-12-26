"""
C++ 内核的收发（native/src/aio.cpp、net.cpp、resp.cpp、commands.cpp）与它的接线（redis/native.py、redis/client.py）。

连接出事、取消、排队这些交错，用由用例指挥的假 Redis（`fixtures.fake_redis`）一步一步摆出来；提交只执行一次、和
redis-py 结果一致这些，在真 Redis 上验证。Linux 上每个用例在标准事件循环和 uvloop 上各跑一遍（见 conftest）。
"""

import asyncio
import collections.abc
import contextlib
import contextvars
import gc
import hashlib
import inspect
import logging
import os
import random
import socket
import sys
import time
import warnings
import weakref
from concurrent.futures import ThreadPoolExecutor
from typing import Any, cast

import hiredis
import numpy as np
import pytest
import redis
from fixtures.backends import ALL_BACKENDS, backend_config_by_name
from fixtures.cluster_proxy import ClusterProxy
from fixtures.commit_payload import pack_payload
from fixtures.contexts import wait_until
from fixtures.event_loops import UvloopSignatureLoop
from fixtures.fake_redis import FakeRedis, Peer
from redis.asyncio import Redis
from redis.asyncio.connection import Connection
from redis.commands.core import AsyncScript
from redis.exceptions import (
    AuthenticationError,
    BusyLoadingError,
    DataError,
    InvalidResponse,
    NoScriptError,
    ResponseError,
)
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from hetu.common.snowflake_id import SnowflakeID
from hetu.common.stats import STATS
from hetu.data import BaseComponent, define_component, property_field
from hetu.data.backend import Backend, RowFormat, TableReference
from hetu.data.backend.redis import RedisBackendClient, native
from hetu.data.backend.redis.pool import HeTuConnectionPool
from hetu.data.rows import schema_of
from hetu.native import core

SnowflakeID().init(1, 0)

# 原生集群模式不走内核的收发
use_standalone_redis = pytest.mark.parametrize(
    "backend_name",
    [name for name in ("redis", "valkey") if name in ALL_BACKENDS],
    indirect=True,
)


@pytest.fixture
async def open_pool():
    """工厂：按数据库 URL 建一个 `core.Pool`，和 RedisBackendClient 建的一样。用例结束时关掉"""
    pools = []

    def _open(url: str, **options) -> Any:
        aio = Redis.from_pool(HeTuConnectionPool.from_url(url, **options))
        pool = native.open_pool(aio)
        pools.append(pool)
        return pool

    yield _open
    for pool in pools:
        pool.close()


@pytest.fixture
async def fake():
    server = FakeRedis()
    await server.start()
    yield server
    await server.close()


@pytest.fixture
async def bare():
    """不替用例握手的假 Redis，配合 `custom_pool`"""
    server = FakeRedis(shake_hands=False)
    await server.start()
    yield server
    await server.close()


@pytest.fixture
async def custom_pool():
    """工厂：用给的 connect() 建 `core.Pool`。连接怎么建、建到一半出什么事由用例定，它的 socket 也拿得到"""
    pools = []

    def _open(
        connect, *, max_connections=1, pool_timeout=None, socket_timeout=None
    ) -> Any:
        loop = asyncio.get_running_loop()
        args = loop, connect, "假地址", max_connections, pool_timeout, socket_timeout
        pool = core.Pool(*args, lambda _seconds, _timeout: None)
        pools.append(pool)
        return pool

    yield _open
    for pool in pools:
        pool.close()


async def dial(server: FakeRedis) -> socket.socket:
    """连上假 Redis，不握手"""
    sock = socket.socket()
    sock.setblocking(False)
    address = "127.0.0.1", server.port
    await asyncio.get_running_loop().sock_connect(sock, address)
    return sock


@pytest.fixture
def redis_url(request, backend_name) -> str:
    """真 Redis（单机）的 URL"""
    return backend_config_by_name(backend_name, request)["master"]


def counts(pool, **expected: int) -> bool:
    """池里各种状态的连接、排队的操作是不是正好这么多，没写的应该是 0"""
    return pool.counts() == {
        "idle": 0,
        "busy": 0,
        "draining": 0,
        "connecting": 0,
        "waiting": 0,
        **expected,
    }


async def outcome(awaitable) -> Any:
    """返回值，或者抛出的异常"""
    async with asyncio.timeout(20):
        return (await asyncio.gather(awaitable, return_exceptions=True))[0]


# ============ 可等待对象：在 asyncio 看来就是协程 ============


async def answer(fake: FakeRedis, *replies: bytes) -> None:
    """等一条连接，挨个收命令、挨个回"""
    peer = await fake.accept()
    for reply in replies:
        await peer.command()
        peer.reply(reply)


async def warm(pool, fake: FakeRedis) -> Peer:
    """建好一条连接、用过一次，现在空闲着"""
    call = asyncio.create_task(pool.execute("PING"))
    peer = await fake.accept()
    await peer.command()
    peer.reply(b"+PONG\r\n")
    assert await call == b"PONG"
    return peer


async def test_awaitable_in_every_way_a_coroutine_is(fake, open_pool):
    """直接 await、create_task、gather、TaskGroup、wait_for、asyncio.timeout"""
    pool = open_pool(fake.url, max_connections=1)
    server = asyncio.create_task(answer(fake, *(b":%d\r\n" % i for i in range(8))))

    awaitable = pool.execute("X")
    assert isinstance(awaitable, collections.abc.Coroutine)
    assert asyncio.iscoroutine(awaitable)
    assert awaitable.__name__ == awaitable.__qualname__ == "Pool.execute"
    assert await awaitable == 0
    task = asyncio.create_task(pool.execute("X"))
    assert "Pool.execute" in repr(task)
    assert await task == 1
    assert await asyncio.gather(pool.execute("X"), pool.execute("X")) == [2, 3]
    async with asyncio.TaskGroup() as group:
        first = group.create_task(pool.execute("X"))
        second = group.create_task(pool.execute("X"))
    assert (first.result(), second.result()) == (4, 5)
    assert await asyncio.wait_for(pool.execute("X"), 5) == 6
    async with asyncio.timeout(5):
        assert await pool.execute("X") == 7
    await server


async def test_awaitable_starts_when_awaited(fake, open_pool):
    """和协程一样，第一次被 await 时才开始做事"""
    pool = open_pool(fake.url)
    awaitable = pool.execute("GET", "a")
    await asyncio.sleep(0)
    assert counts(pool)
    server = asyncio.create_task(answer(fake, b"$1\r\nA\r\n"))
    assert await awaitable == b"A"
    await server


async def test_never_awaited_warns(fake, open_pool):
    """没 await 就被回收：和协程一样报警告，不然忘写 await 会静悄悄丢掉一次写入"""
    pool = open_pool(fake.url)
    with pytest.warns(RuntimeWarning, match=r"'Pool\.execute' was never awaited"):
        pool.execute("GET", "a")
    # 关掉的不算忘了
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        pool.execute("GET", "a").close()
        with pytest.raises(LookupError):
            pool.execute("GET", "a").throw(LookupError())
    assert counts(pool)


async def test_awaited_twice(fake, open_pool):
    pool = open_pool(fake.url)
    awaitable = pool.execute("GET", "a")
    first = asyncio.create_task(awaitable)
    peer = await fake.accept()
    await peer.command()
    # 还在等的时候又有人来等
    with pytest.raises(RuntimeError, match="being awaited already"):
        await awaitable
    peer.reply(b"$1\r\nA\r\n")
    assert await first == b"A"
    # 已经等完了
    with pytest.raises(RuntimeError, match="cannot reuse already awaited"):
        await awaitable
    with pytest.raises(RuntimeError, match="cannot reuse already awaited"):
        await asyncio.create_task(awaitable)
    with pytest.raises(RuntimeError, match="cannot reuse already awaited"):
        awaitable.throw(LookupError())
    awaitable.close()


async def test_send_throw_close(fake, open_pool):
    """协程协议的边角，照协程的样子来"""
    pool = open_pool(fake.url, max_connections=1)
    awaitable = pool.execute("GET", "a")
    with pytest.raises(TypeError, match="non-None value to a just-started"):
        awaitable.send(1)
    for bad in (("text",), (1,), (object,), (), (KeyError, "k", None, 1)):
        with pytest.raises(TypeError):
            awaitable.throw(*bad)
    future = awaitable.send(None)
    assert asyncio.isfuture(future)
    assert future._asyncio_future_blocking is True
    peer = await fake.accept()
    assert await peer.command() == [b"GET", b"a"]
    # 等着的时候关掉：不要结果了，同取消
    awaitable.close()
    awaitable.close()
    assert counts(pool, draining=1)
    with pytest.raises(RuntimeError, match="cannot reuse already awaited"):
        awaitable.send(None)
    peer.reply(b"$-1\r\n")
    await wait_until(lambda: counts(pool, idle=1))

    # throw 类、实例、(类, 值) 都行。给了实例的，抛出来的就是它
    error = KeyError("k")
    for args in (
        (KeyError,),
        (error,),
        (KeyError, "k"),
        (KeyError, error),
        (KeyError, None, None),
    ):
        awaitable = pool.execute("GET", "a")
        awaitable.send(None)
        with pytest.raises(KeyError) as raised:
            awaitable.throw(*args)
        assert (raised.value is error) == (error in args)
        await peer.command()
        peer.reply(b"$-1\r\n")
        await wait_until(lambda: counts(pool, idle=1))


async def test_context_and_cancel_scopes(fake, open_pool):
    """上下文变量、asyncio.timeout 都照旧"""
    pool = open_pool(fake.url, max_connections=1)
    var = contextvars.ContextVar("var", default=0)

    async def read() -> int:
        var.set(7)
        await pool.execute("GET", "a")
        return var.get()

    reading = asyncio.create_task(read())
    peer = await fake.accept()
    await peer.command()
    peer.reply(b"$-1\r\n")
    assert await reading == 7
    assert var.get() == 0

    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await pool.execute("GET", "a")
    assert counts(pool, draining=1)


async def test_waiting_task_survives_gc(fake, open_pool):
    """
    没人留着引用的 Task 在等回复、排队、等建连接时，不会被 GC 当成垃圾收走：事件循环只弱引用 Task，要靠连接池拿着
    """
    pool = open_pool(fake.url, max_connections=1)
    done: list[Any] = []

    async def read(key: str) -> None:
        done.append(await pool.execute("GET", key))

    asyncio.create_task(read("a"))  # 就是要不留引用
    asyncio.create_task(read("b"))
    await asyncio.sleep(0)
    assert counts(pool, connecting=1, waiting=2)
    gc.collect()
    peer = await fake.accept()
    assert await peer.command() == [b"GET", b"a"]
    assert counts(pool, busy=1, waiting=1)
    gc.collect()
    peer.reply(b"$1\r\nA\r\n")
    assert await peer.command() == [b"GET", b"b"]
    peer.reply(b"$1\r\nB\r\n")
    await wait_until(lambda: len(done) == 2)
    assert done == [b"A", b"B"]


def test_abandoned_cycle_is_collected():
    """
    事件循环关了、没做完的 Task 没人要了：Task → 可等待对象 → Future → Task 和经过连接池的环都要能收走
    """
    listener = socket.create_server(("127.0.0.1", 0))
    listener.setblocking(False)
    accepted = []

    class Token:
        """挂在 Task 的栈帧上，看它有没有被收走"""

    async def scenario() -> weakref.ref:
        loop = asyncio.get_running_loop()
        url = f"redis://127.0.0.1:{listener.getsockname()[1]}/0"
        aio = Redis.from_pool(HeTuConnectionPool.from_url(url, max_connections=1))
        pool = native.open_pool(aio)

        async def read(_token: Token) -> None:
            await pool.execute("GET", "a")

        token = Token()
        tasks = [asyncio.ensure_future(read(token)) for _ in range(3)]
        conn, _address = await loop.sock_accept(listener)
        accepted.append(conn)
        assert (await loop.sock_recv(conn, 100)).endswith(b"PING\r\n")
        await loop.sock_sendall(conn, b"+PONG\r\n")
        assert (await loop.sock_recv(conn, 100)).endswith(b"GET\r\n$1\r\na\r\n")
        assert counts(pool, busy=1, waiting=2)
        for task in tasks:
            cast(Any, task)._log_destroy_pending = False
        return weakref.ref(token)

    loop = UvloopSignatureLoop()
    ref = loop.run_until_complete(scenario())
    assert ref() is not None
    loop.close()
    del loop
    gc.collect()
    assert ref() is None
    # 连接也关掉了
    (conn,) = accepted
    conn.settimeout(5)
    assert conn.recv(1) == b""
    conn.close()
    listener.close()


# ============ RESP：解析、命令的写法 ============


def _random_reply(rng: random.Random, depth: int = 0) -> bytes:
    """随便一条 RESP2 回复"""
    match rng.randrange(8 if depth < 4 else 6):
        case 0:
            return b"+%s\r\n" % rng.choice([b"OK", b"", b"PONG", "状态".encode()])
        case 1:
            text = rng.choice(
                ["ERR oops", "WRONGTYPE x", "", "ERR 中文", "NOSCRIPT No"]
            )
            return b"-%s\r\n" % text.encode()
        case 2:
            edge = rng.choice([0, 1, -1, 2**63 - 1, -(2**63)])
            return b":%d\r\n" % rng.choice([edge, rng.getrandbits(63)])
        case 3:
            return b"$-1\r\n"
        case 4 | 5:
            size = rng.choice([0, 1, 2, 7, 100, rng.randrange(20000)])
            data = rng.randbytes(size) if size < 200 else b"\r\n$" * (size // 3)
            return b"$%d\r\n%s\r\n" % (len(data), data)
        case _:
            if rng.random() < 0.1:
                return b"*-1\r\n"
            items = [_random_reply(rng, depth + 1) for _ in range(rng.randrange(6))]
            return b"*%d\r\n%s" % (len(items), b"".join(items))


def _comparable(value: Any) -> Any:
    """异常按类型和内容比"""
    if isinstance(value, Exception):
        return type(value), value.args
    if isinstance(value, list):
        return [_comparable(v) for v in value]
    return value


async def test_parse_same_as_hiredis(fake, open_pool):
    """随机的回复切成随机的小段发过来，解析结果和 redis-py 用的 hiredis 一样"""
    pool = open_pool(fake.url, max_connections=1)
    rng = random.Random(20261225)
    warm_up = asyncio.create_task(pool.execute("X"))
    peer = await fake.accept()
    await peer.command()
    peer.reply(b"+OK\r\n")
    await warm_up
    for _ in range(300):
        data = _random_reply(rng)
        reader = hiredis.Reader(
            protocolError=InvalidResponse,
            replyError=native.BaseParser.parse_error,  # type: ignore[arg-type]
        )
        reader.feed(data)
        call = asyncio.create_task(pool.execute("X"))
        await peer.command()
        cuts = sorted(rng.randrange(len(data) + 1) for _ in range(rng.randrange(4)))
        for start, end in zip([0, *cuts], [*cuts, len(data)]):
            peer.reply(data[start:end])
            # 让客户端先收到这一段
            await asyncio.sleep(0)
            await asyncio.sleep(0)
        got = await outcome(call)
        assert _comparable(got) == _comparable(reader.gets()), data
    assert counts(pool, idle=1)


@pytest.mark.parametrize(
    "garbage",
    [
        b"hello\r\n",
        b"$abc\r\n",
        b"$-2\r\n",
        b"*-2\r\n",
        b":\r\n",
        b":12x\r\n",
        b":12x\n",
        b":99999999999999999999\r\n",
        b":9223372036854775808\r\n",
        b":-9223372036854775809\r\n",
        b"$1099511627777\r\n",  # 不可能有这么长的，不能干等着
        b"*4294967297\r\n",
        b"$3\r\nabcde\r\n",
        b"$3\r\nabc\rx",
        b"$3\r\nabcx\n",
        b"$1\rx",
        b"+OK\rx",
        b"%1\r\n+a\r\n+b\r\n",  # RESP3 的 map，没有协商过
        b"*1\r\n" * 64 + b":1\r\n",
        b":1\r\n:2\r\n",  # 多出来一条
    ],
)
async def test_garbage_reply_drops_the_connection(fake, open_pool, garbage):
    """回复格式不对：之后的回复都对不上号了，连接不能再用。后面的操作换一条连接，不受影响"""
    pool = open_pool(fake.url, max_connections=1)
    call = asyncio.create_task(pool.execute("GET", "a"))
    peer = await fake.accept()
    await peer.command()
    peer.reply(garbage)
    got = await outcome(call)
    if garbage == b":1\r\n:2\r\n":
        assert got == 1
    else:
        assert type(got) is InvalidResponse
    assert await peer.closed_by_client()
    assert counts(pool)

    call = asyncio.create_task(pool.execute("GET", "a"))
    await answer(fake, b"$1\r\nA\r\n")
    assert await call == b"A"


@pytest.mark.parametrize("data", [b"-ERR closing\r\n", b"-ERR clo"])
async def test_unexpected_data_on_idle_connection(fake, open_pool, data):
    """空闲的连接上来了数据（比如服务端断开前说一声原因）：不是谁的回复，连接扔掉。只来了半条也一样，不能等后半条
    来了当成下一个操作的回复"""
    pool = open_pool(fake.url, max_connections=1)
    peer = await warm(pool, fake)
    assert counts(pool, idle=1)
    peer.reply(data)
    await wait_until(lambda: counts(pool))
    assert await peer.closed_by_client()


@pytest.mark.parametrize("what", ["closed", "data"])
async def test_dead_idle_connection_found_before_use(fake, open_pool, what):
    """空闲连接刚刚断了，事件循环还没来得及通知：取出来用之前要看得出来，换一条，调用方不受影响"""
    pool = open_pool(fake.url, max_connections=3)
    calls = [asyncio.create_task(pool.execute("GET", str(i))) for i in range(3)]
    peers = [await fake.accept() for _ in range(3)]
    await wait_until(lambda: counts(pool, busy=3))
    for i, peer in enumerate(peers):
        await peer.command()
        peer.reply(b"$-1\r\n")
        await wait_until(lambda i=i: pool.counts()["idle"] == i + 1)
    await asyncio.gather(*calls)
    # 后还回来的先用
    for peer in peers[1:]:
        with peer.raw() as sock:
            if what == "closed":
                sock.shutdown(socket.SHUT_WR)
            else:
                sock.sendall(b"-ERR closing\r\n")
    # 等数据到。事件循环停着，池还不知道
    time.sleep(0.05)  # noqa: ASYNC251
    # 当场开始，不经过事件循环
    loop = asyncio.get_running_loop()
    call = asyncio.Task(pool.execute("GET", "a"), loop=loop, eager_start=True)
    assert await peers[0].command() == [b"GET", b"a"]
    peers[0].reply(b"$1\r\nA\r\n")
    assert await call == b"A"
    assert counts(pool, idle=1)


async def test_first_piece_fills_the_buffer(fake, open_pool):
    """收到的一段正好填满接收缓冲：接着读会读不到东西，那是还没到，不是断了"""
    pool = open_pool(fake.url, max_connections=1)
    peer = await warm(pool, fake)
    for size in (1 << k for k in range(10, 19)):  # 缓冲是 2 的幂，总有几次正好
        value = b"x" * size * 2
        reply = b"$%d\r\n%s\r\n" % (len(value), value)
        call = asyncio.create_task(pool.execute("GET", "a"))
        await peer.command()
        peer.reply(reply[:size])
        await asyncio.sleep(0.02)
        peer.reply(reply[size:])
        assert await call == value


async def test_batch_cut_anywhere(fake, open_pool):
    """
    一批回复切在任意位置：前面的处理完了、后面的还差一截，要给剩下的腾地方，往前挪还是搬到更大的缓冲，看谁多谁少。内容不能乱
    """
    rng = random.Random(5)
    for _ in range(60):
        pool = open_pool(fake.url, max_connections=1)  # 每次都从最小的缓冲开始
        rows = [{b"f": rng.randbytes(rng.randrange(1, 14000))} for _ in range(3)]
        data = b"".join(
            b"*2\r\n$1\r\nf\r\n$%d\r\n%s\r\n" % (len(row[b"f"]), row[b"f"])
            for row in rows
        )
        call = asyncio.create_task(pool.hgetall_many("k:", [1, 2, 3], 1000))
        peer = await fake.accept()
        for _ in rows:
            await peer.command()
        cut = rng.randrange(len(data))
        peer.reply(data[:cut])
        await asyncio.sleep(0.002)
        peer.reply(data[cut:])
        assert await call == rows


@pytest.mark.skipif(
    "ASAN_OPTIONS" in os.environ, reason="带内存检查时，释放的内存先留在隔离区里"
)
async def test_memory_returned_after_big_ones(fake, open_pool):
    """收过很大的回复、发过很大的命令之后，空闲着的连接不会一直占着那么多内存"""
    process = pytest.importorskip("psutil").Process()

    async def grown(command: tuple[Any, ...], reply: bytes, size: int) -> int:
        """在一条新连接上做完这个，它还开着的时候多占了多少内存"""
        pool = open_pool(fake.url, max_connections=1)
        peer = await warm(pool, fake)
        gc.collect()
        before = process.memory_info().rss
        call = asyncio.create_task(pool.execute(*command))
        await peer.command()
        peer.reply(reply)
        assert len(await call) == size
        del call
        await asyncio.sleep(0)  # 叫醒我们的那个回调还拿着 call，让它走完
        gc.collect()
        after = process.memory_info().rss
        assert counts(pool, idle=1)
        pool.close()
        return after - before

    for command, reply, size in (
        (("GET", "k"), b"$%d\r\n%s\r\n" % (len(BIG), BIG), len(BIG)),
        (("SET", "k", BIG), b"+OK\r\n", 2),
        (("X",), b"*3000000\r\n" + b":1\r\n" * 3_000_000, 3_000_000),
    ):
        await grown(command, reply, size)  # 先做一遍，让别的内存都占好
        assert await grown(command, reply, size) < 32 << 20


async def test_big_reply_in_pieces_is_linear(fake, open_pool):
    """大回复分很多次到，耗时跟着大小走，不是平方级"""
    pool = open_pool(fake.url, max_connections=1)
    warm_up = asyncio.create_task(pool.execute("X"))
    peer = await fake.accept()
    await peer.command()
    peer.reply(b"+OK\r\n")
    await warm_up

    async def cpu_time(items: int) -> float:
        call = asyncio.create_task(pool.execute("X"))
        await peer.command()
        started = time.process_time()
        chunk = b"$10\r\n0123456789\r\n" * 100
        peer.reply(b"*%d\r\n" % items)
        for _ in range(items // 100):
            peer.reply(chunk)
            await peer.writer.drain()
            await asyncio.sleep(0)
        assert await call == [b"0123456789"] * items
        return time.process_time() - started

    await cpu_time(20_000)
    small = min([await cpu_time(20_000) for _ in range(3)])
    big = min([await cpu_time(200_000) for _ in range(2)])
    # 10 倍的数据，平方级就是 100 倍。Windows 的计时一格 15.6ms，small 至少按一格算
    assert big < 40 * max(small, 0.0157)


async def test_command_bytes_same_as_redis_py(fake, open_pool):
    """命令写到网络上的字节和 redis-py 一样；它不收的参数，这里也不收"""
    pool = open_pool(fake.url, max_connections=1)
    rng = random.Random(7)
    pack = Connection(protocol=2).pack_command

    def random_arg() -> Any:
        return rng.choice(
            [
                rng.randbytes(rng.randrange(40)),
                "".join(rng.choice("az09 {}:中文\r\n\0") for _ in range(12)),
                "",
                b"",
                0,
                -1,
                2**63 - 1,
                -(2**63),
                2**80,
                1.5,
                float("inf"),
            ]
        )

    peer = None
    for _ in range(200):
        args = ["CMD", *(random_arg() for _ in range(rng.randrange(5)))]
        call = asyncio.create_task(pool.execute(*args))
        peer = peer or await fake.accept()
        wire = b"".join(pack(*args))
        async with asyncio.timeout(5):
            assert await peer.reader.readexactly(len(wire)) == wire
        peer.reply(b":1\r\n")
        assert await call == 1

    for bad in (True, None, np.int64(1), [1], {}):
        with pytest.raises(DataError):
            pool.execute("CMD", bad)
    with pytest.raises(UnicodeEncodeError):
        pool.execute("CMD", "\ud800")
    with pytest.raises(TypeError):
        pool.execute()


# ============ 连接池：上限、排队、超时 ============


async def test_pool_bounded(open_pool, fake):
    """并发远多于上限：连接数不超过上限，多出来的排队后都能完成；空闲连接接着用"""
    pool = open_pool(fake.url, max_connections=2)
    calls = [asyncio.create_task(pool.execute("GET", str(i))) for i in range(50)]

    both = asyncio.Barrier(2)

    async def serve() -> None:
        peer = await fake.accept()
        await both.wait()  # 机器忙时，第一条可能在第二条连上之前就把 50 次都做完了
        while True:
            _get, key = await peer.command()
            peer.reply(b"$%d\r\n%s\r\n" % (len(key), key))

    servers = [asyncio.create_task(serve()) for _ in range(2)]
    async with asyncio.timeout(20):
        assert await asyncio.gather(*calls) == [str(i).encode() for i in range(50)]
    assert fake.accepted == 2
    assert counts(pool, idle=2)
    assert await pool.execute("GET", "again") == b"again"
    assert fake.accepted == 2
    for server in servers:
        server.cancel()


async def test_pool_queue_is_fifo(fake, open_pool):
    """排队的先来先得，后来的插不了队"""
    pool = open_pool(fake.url, max_connections=1)
    order: list[bytes] = []
    calls = [asyncio.create_task(pool.execute("GET", str(i))) for i in range(6)]
    peer = await fake.accept()
    for i in range(6):
        if i == 3:
            # 连接正忙着，后来的只能排到最后
            calls.append(asyncio.create_task(pool.execute("GET", "late")))
            await asyncio.sleep(0)
        order.append((await peer.command())[1])
        peer.reply(b"$-1\r\n")
    order.append((await peer.command())[1])
    peer.reply(b"$-1\r\n")
    await asyncio.gather(*calls)
    assert order == [b"0", b"1", b"2", b"3", b"4", b"5", b"late"]


async def test_pool_timeout_when_full(fake, open_pool):
    """池满等过 timeout 抛 ConnectionError，同 HeTuConnectionPool；连接还回来后立刻可用"""
    pool = open_pool(fake.url, max_connections=1, timeout=0.5)
    STATS.drain()
    held = asyncio.create_task(pool.execute("GET", "held"))
    peer = await fake.accept()
    await peer.command()
    assert STATS.pool[0] == 0  # 没排队的不记

    started = time.perf_counter()
    with pytest.raises(RedisConnectionError, match="No connection available"):
        await pool.execute("GET", "a")
    assert 0.45 <= time.perf_counter() - started < 3
    waits, seconds, longest, timeouts = STATS.pool
    assert (waits, timeouts) == (1, 1)
    assert longest == pytest.approx(0.5) and seconds == pytest.approx(0.5)
    assert counts(pool, busy=1)

    # 排到了的也记一次，记的是排了多久
    queued = asyncio.create_task(pool.execute("GET", "b"))
    await asyncio.sleep(0.05)
    peer.reply(b"$-1\r\n")
    await held
    assert await peer.command() == [b"GET", b"b"]
    peer.reply(b"$1\r\nB\r\n")
    assert await queued == b"B"
    waits, seconds, longest, timeouts = STATS.pool
    assert (waits, timeouts) == (2, 1)
    assert 0.5 + 0.03 < seconds < 0.5 + 0.5


async def test_pool_timeout_of_many_waiters(fake, open_pool):
    """排队的很多、期限一个挨一个：都会按时超时，不会漏掉谁"""
    pool = open_pool(fake.url, max_connections=1, timeout=0.2)
    held = asyncio.create_task(pool.execute("GET", "held"))
    peer = await fake.accept()
    await peer.command()

    async def wait() -> float:
        started = time.perf_counter()
        with pytest.raises(RedisConnectionError, match="No connection available"):
            await pool.execute("GET", "a")
        return time.perf_counter() - started

    waiting = []
    for _ in range(60):
        waiting.append(asyncio.create_task(wait()))
        await asyncio.sleep(0.001)
    took = await asyncio.gather(*waiting)
    assert min(took) >= 0.19
    assert max(took) < 2
    peer.reply(b"$-1\r\n")
    await held
    assert counts(pool, idle=1)


async def test_connecting_does_not_count_as_waiting(fake, open_pool):
    """在等自己那条连接建好，不受 pool_timeout 限制：那是连接超时管的。也不记进排队统计"""
    server = FakeRedis(shake_hands=False)
    await server.start()
    try:
        pool = open_pool(server.url, max_connections=1, timeout=0.1)
        STATS.drain()
        first = asyncio.create_task(pool.execute("GET", "a"))
        peer = await server.accept()
        assert await peer.command() == [b"PING"]
        # 池子已经满了（名额被正在建的那条占着），这一个是在排队
        second = await outcome(pool.execute("GET", "b"))
        assert isinstance(second, RedisConnectionError)
        await asyncio.sleep(0.1)
        assert not first.done()
        peer.reply(b"+PONG\r\n")
        assert await peer.command() == [b"GET", b"a"]
        peer.reply(b"$1\r\nA\r\n")
        assert await first == b"A"
        assert STATS.pool[0] == 1 and STATS.pool[3] == 1  # 只有超时的那个
    finally:
        await server.close()


async def test_pool_timeout_while_another_is_connecting(bare, custom_pool):
    """名额被一条用着的、一条正在建的占满了：再来的是在排队，照样会等到超时"""
    gate = asyncio.Event()
    gate.set()

    async def connect() -> socket.socket:
        await gate.wait()
        return await dial(bare)

    pool = custom_pool(connect, max_connections=2, pool_timeout=0.1)
    peer = await warm(pool, bare)
    gate.clear()
    busy = asyncio.create_task(pool.execute("GET", "a"))
    await peer.command()
    waiting_for_its_own = asyncio.create_task(pool.execute("GET", "b"))
    await asyncio.sleep(0)
    assert counts(pool, busy=1, connecting=1, waiting=1)
    error = await outcome(pool.execute("GET", "c"))
    assert type(error) is RedisConnectionError
    assert "No connection available" in str(error)
    assert counts(pool, busy=1, connecting=1, waiting=1)
    peer.reply(b"$1\r\nA\r\n")
    assert await busy == b"A"
    assert await peer.command() == [b"GET", b"b"]  # 先空出来的给它
    peer.reply(b"$1\r\nB\r\n")
    assert await waiting_for_its_own == b"B"


async def test_reply_timeout(fake, open_pool):
    """
    回复一直不来：抛 redis-py 的 TimeoutError，连接关掉。同时在等的都会超时，之后的操作用新连接
    """
    pool = open_pool(fake.url + "?socket_timeout=0.5", max_connections=2)
    started = time.perf_counter()
    calls = [asyncio.create_task(pool.execute("GET", str(i))) for i in range(2)]
    peers = [await fake.accept() for _ in range(2)]
    for call in calls:
        assert type(await outcome(call)) is RedisTimeoutError
    assert 0.45 <= time.perf_counter() - started < 3
    assert counts(pool)
    for peer in peers:
        await peer.command()
        assert await peer.closed_by_client()

    call = asyncio.create_task(pool.execute("GET", "a"))
    await answer(fake, b"$1\r\nA\r\n")
    assert await call == b"A"


async def test_reply_timeout_counts_from_last_progress(fake, open_pool):
    """一次操作收很多条回复、或者一条回复分很多次到：只要一直有进展就不算超时，同 redis-py 逐条回复计时"""
    pool = open_pool(fake.url + "?socket_timeout=1", max_connections=1)
    call = asyncio.create_task(pool.hgetall_many("k:", list(range(4)), 1000))
    peer = await fake.accept()
    for _ in range(4):
        await peer.command()
    for piece in (b"*0\r\n", b"*2\r\n$1\r\na", b"\r\n$1\r\nb\r\n", b"*0\r\n*0\r\n"):
        await asyncio.sleep(0.3)
        peer.reply(piece)
    assert await call == [{}, {b"a": b"b"}, {}, {}]


async def test_reply_timeout_counts_from_the_end_of_sending(bare, custom_pool):
    """
    很大的命令发了好一会儿才发完：等回复的时间从发完算起。发完之后也不再监听可写，套接字总是可写的，事件循环会一直空转
    """
    sock = await dial(bare)

    async def connect() -> socket.socket:
        return sock

    pool = custom_pool(connect, socket_timeout=1.2)
    peer = await bare.accept()
    call = asyncio.create_task(pool.execute("SET", "k", BIG))
    await asyncio.sleep(0.6)
    assert await peer.command() == [b"SET", b"k", BIG]
    assert not asyncio.get_running_loop().remove_writer(sock.fileno())
    await asyncio.sleep(0.9)
    peer.reply(b"+OK\r\n")
    assert await call == b"OK"


@pytest.fixture
async def pool_timers(monkeypatch) -> list[float]:
    """连接池每定一次时就记下一个，记的是多久以后"""
    loop = asyncio.get_running_loop()
    call_later = loop.call_later
    delays: list[float] = []

    def noting(delay, callback, *args, **kwargs):
        # 用例自己的 asyncio.timeout 在 uvloop 上也经过这里，不算
        if getattr(callback, "__name__", "") == "on_timer":
            delays.append(delay)
        return call_later(delay, callback, *args, **kwargs)

    monkeypatch.setattr(loop, "call_later", noting)
    return delays


async def test_timer_only_when_something_may_expire(fake, open_pool, pool_timers):
    """定时器只定在最早可能到期的那一刻：不会每隔一会儿就来看一眼，没有谁在等的时候一个都没有"""
    pool = open_pool(fake.url + "?socket_timeout=0.8", max_connections=1, timeout=0.8)
    peer = await warm(pool, fake)
    assert len(pool_timers) == 1
    await asyncio.sleep(0.4)
    calls = [asyncio.create_task(pool.execute("GET", str(i))) for i in range(2)]
    await peer.command()
    await wait_until(lambda: len(pool_timers) == 2)  # 第一个到点了，看下一个是什么时候
    assert pool_timers[1] > 0.2
    await asyncio.sleep(0.1)
    assert len(pool_timers) == 2
    peer.reply(b"$-1\r\n")
    await peer.command()
    peer.reply(b"$-1\r\n")
    await asyncio.gather(*calls)
    await asyncio.sleep(0.8)
    assert len(pool_timers) <= 3
    await asyncio.sleep(0.2)
    assert len(pool_timers) <= 3


async def test_one_timer_for_the_whole_pool(fake, open_pool, pool_timers):
    """超时是整个池一个定时器，不是每条命令挂一个：几百条命令下来，只有第一条定过时"""
    pool = open_pool(fake.url, max_connections=4)

    async def serve() -> None:
        peer = await fake.accept()
        while True:
            await peer.command()
            peer.reply(b":1\r\n")

    servers = [asyncio.create_task(serve()) for _ in range(4)]
    for _ in range(50):
        await asyncio.gather(*(pool.execute("X") for _ in range(8)))
    # 回复超时、池满排队的超时，谁先到期就定谁的
    assert 1 <= len(pool_timers) <= 2
    for server in servers:
        server.cancel()


async def test_no_timeouts_when_disabled(fake, open_pool):
    """两种超时都没设（None）：一直等"""
    aio = Redis.from_pool(
        HeTuConnectionPool.from_url(
            fake.url, max_connections=1, timeout=None, socket_timeout=None
        )
    )
    pool = native.open_pool(aio)
    try:
        first = asyncio.create_task(pool.execute("GET", "a"))
        second = asyncio.create_task(pool.execute("GET", "b"))
        peer = await fake.accept()
        await peer.command()
        await asyncio.sleep(0.05)
        assert counts(pool, busy=1, waiting=1)
        peer.reply(b"$1\r\nA\r\n")
        await peer.command()
        peer.reply(b"$1\r\nB\r\n")
        assert await asyncio.gather(first, second) == [b"A", b"B"]
    finally:
        pool.close()


async def test_command_that_cannot_be_written(fake, open_pool):
    """命令写到一半出错（id 转不成字符串）：只是这次操作失败，写了一半的不会发出去，连接接着用"""

    class BadId:
        def __str__(self) -> str:
            raise LookupError("bad id")

    pool = open_pool(fake.url, max_connections=1)
    first = asyncio.create_task(pool.execute("GET", "a"))
    queued = asyncio.create_task(pool.hgetall_many("k:", [1, BadId()], 1000))
    peer = await fake.accept()
    await peer.command()
    peer.reply(b"$-1\r\n")
    assert await first is None
    assert type(await outcome(queued)) is LookupError  # 排队轮到它的时候
    assert counts(pool, idle=1)
    direct = await outcome(pool.hgetall_many("k:", [1, BadId()], 1000))
    assert type(direct) is LookupError  # 直接拿到空闲连接的
    assert counts(pool, idle=1)
    following = asyncio.create_task(pool.execute("GET", "b"))
    assert await peer.command() == [b"GET", b"b"]
    peer.reply(b"$1\r\nB\r\n")
    assert await following == b"B"


async def test_command_that_cannot_be_written_leaves_nobody_waiting(fake, open_pool):
    """写命令时出错、连接还回来了，期间有别人来排队：接着分给他"""
    pool = open_pool(fake.url, max_connections=1)
    peer = await warm(pool, fake)
    queued = []

    class BadId:
        def __str__(self) -> str:
            queued.append(
                asyncio.Task(
                    pool.execute("GET", "b"),
                    loop=asyncio.get_running_loop(),
                    eager_start=True,
                )
            )
            assert pool.counts()["waiting"] == 1
            raise LookupError("bad id")

    assert type(await outcome(pool.hgetall_many("k:", [BadId()], 1000))) is LookupError
    assert await peer.command() == [b"GET", b"b"]
    peer.reply(b"$1\r\nB\r\n")
    assert await outcome(queued[0]) == b"B"


# ============ 内核调 Python 代码时，又转回来 ============


class ClosingId:
    """写命令时要 str() 它，它趁机关掉连接池"""

    def __init__(self, pool: Any):
        self.pool = pool

    def __str__(self) -> str:
        self.pool.close()
        return "1"


@pytest.mark.parametrize("queued", [False, True])
async def test_pool_closed_while_writing_a_command(fake, open_pool, queued):
    pool = open_pool(fake.url, max_connections=1)
    first = asyncio.create_task(pool.execute("GET", "a"))
    peer = await fake.accept()
    await peer.command()
    if not queued:
        peer.reply(b"$-1\r\n")
        await first
    calls = [
        asyncio.create_task(pool.hgetall_many("k:", [ClosingId(pool)], 1000)),
        asyncio.create_task(pool.execute("GET", "b")),
    ]
    await asyncio.sleep(0)
    if queued:
        peer.reply(b"$-1\r\n")
        await first
    for call in calls:
        assert type(await outcome(call)) is RedisConnectionError
    assert counts(pool)
    assert await peer.closed_by_client()


async def test_pool_closed_while_starting_to_wait(fake, open_pool, monkeypatch):
    """操作已经开始、正要造 Future 来等的时候，池被关掉了：结果这时就有了，不能等一个没人会叫醒的 Future"""
    pool = open_pool(fake.url, max_connections=1)
    await warm(pool, fake)
    loop = asyncio.get_running_loop()
    create_future = loop.create_future

    def closing() -> asyncio.Future:
        monkeypatch.undo()
        pool.close()
        return create_future()

    monkeypatch.setattr(loop, "create_future", closing)
    call = pool.execute("GET", "a")
    with pytest.raises(RedisConnectionError, match="pool is closed"):
        call.send(None)


async def test_operation_dropped_while_handling_its_reply(fake, open_pool):
    """处理回复、写下一轮命令时执行的 Python 代码把这个操作关掉、丢掉了最后一个引用：不能接着用它的内存（在内存检查下
    才看得出来）。写了一半的命令也不能发出去"""
    pool = open_pool(fake.url, max_connections=1)
    peer = await warm(pool, fake)

    class DropsTheCall:
        def __str__(self) -> str:
            calls.pop().close()
            return "2"

    calls = [pool.hgetall_many("k:", [1, DropsTheCall(), 3], 1)]
    calls[0].send(None)
    assert await peer.command() == [b"HGETALL", b"k:1"]
    peer.reply(b"*0\r\n")
    await wait_until(lambda: not calls)
    assert await peer.closed_by_client()
    following = asyncio.create_task(pool.execute("GET", "a"))
    await answer(fake, b"$1\r\nA\r\n")
    assert await following == b"A"


async def test_timer_outlives_the_pool(fake, open_pool, monkeypatch):
    """定时器定好了，句柄却没拿回来（正好这时来了 Ctrl+C），取消不了它：池回收之后它到点，什么也不做"""
    loop = asyncio.get_running_loop()
    call_later = loop.call_later
    unraisable = []
    monkeypatch.setattr(sys, "unraisablehook", lambda args: unraisable.append(args))

    def interrupted(delay, callback, *args, **kwargs):
        handle = call_later(delay, callback, *args, **kwargs)
        # 只对内核的定时器这样：uvloop 的 call_at 也经过这里，asyncio.timeout 会用到
        if getattr(callback, "__name__", "") == "on_timer":
            raise KeyboardInterrupt
        return handle

    aio = Redis.from_pool(
        HeTuConnectionPool.from_url(fake.url + "?socket_timeout=0.1", max_connections=1)
    )
    pool = native.open_pool(aio)
    with monkeypatch.context() as patch:
        call = asyncio.create_task(pool.execute("GET", "a"))
        peer = await fake.accept()
        patch.setattr(loop, "call_later", interrupted)
        await peer.command()
        peer.reply(b"$1\r\nA\r\n")
        assert await call == b"A"
    assert unraisable
    unraisable.clear()
    del call, pool
    assert await peer.closed_by_client()
    await asyncio.sleep(0.2)


async def test_pool_closed_while_dropping_a_connection(fake, open_pool, monkeypatch):
    """断线后正要换条连接重发，池却在这时被关掉了：报错，不能排在关掉的池里没人管"""
    pool = open_pool(fake.url, max_connections=1)
    warm_up = asyncio.create_task(pool.execute("GET", "a"))
    peer = await fake.accept()
    await peer.command()
    peer.reply(b"$-1\r\n")
    await warm_up
    call = asyncio.create_task(pool.execute("SET", "k", BIG))
    await peer.reader.readexactly(1000)

    loop = asyncio.get_running_loop()
    remove_reader = loop.remove_reader

    def closing(fd) -> bool:
        pool.close()
        return remove_reader(fd)

    monkeypatch.setattr(loop, "remove_reader", closing)
    peer.reset()
    assert type(await outcome(call)) is RedisConnectionError
    assert counts(pool)


@pytest.mark.parametrize("seed", range(4))
async def test_reentered_while_calling_python(fake, open_pool, monkeypatch, seed):
    """
    叫醒 Task、增减监听、定时都要执行 Python 代码，它可能转回来取消操作、开始新操作、关掉连接池（GC 触发的析构就会
    这样）。随机挑这些时刻捣乱：不崩，每个操作都有结果，成功的拿到的是自己的回复
    """
    rng = random.Random(seed)
    loop = asyncio.get_running_loop()
    pool: Any = None
    calls: list[asyncio.Task] = []
    interfering = False
    interfered = 0

    def interfere() -> None:
        match rng.randrange(8):
            case 0:
                gc.collect()
            case 1:
                if rng.random() < 0.05:
                    pool.close()
            case 2 | 3:
                rng.choice(calls).cancel()
            case _:
                # 当场开始一个，又当场不要了
                extra = pool.execute("GET", "extra")
                with contextlib.suppress(RedisConnectionError):
                    extra.send(None)
                    extra.close()

    def hook(name: str) -> None:
        original = getattr(loop, name)

        def hooked(*args, **kwargs):
            nonlocal interfering, interfered
            if not calls or interfering or rng.random() > 0.1:
                return original(*args, **kwargs)
            interfering = True
            interfered += 1
            before = rng.random() < 0.5
            if before:
                interfere()
            try:
                return original(*args, **kwargs)
            finally:
                if not before:
                    interfere()
                interfering = False

        monkeypatch.setattr(loop, name, hooked)

    async def answer_all(peer) -> None:
        with contextlib.suppress(
            ConnectionError, asyncio.IncompleteReadError, ValueError
        ):
            while True:
                _name, key, *_rest = await peer.command(within=None)
                if rng.random() < 0.01:
                    return peer.reset()
                reply = b"$%d\r\n%s\r\n" % (len(key), key)
                cut = rng.randrange(len(reply))
                peer.reply(reply[:cut])
                await asyncio.sleep(0)
                peer.reply(reply[cut:])

    async def serve() -> None:
        async with asyncio.TaskGroup() as group:
            while True:
                group.create_task(answer_all(await fake.accept(within=None)))

    async def one(key: str) -> bool:
        padding = [BIG[: 3 << 20]] if rng.random() < 0.02 else []
        try:
            assert await pool.execute("GET", key, *padding) == key.encode()
        except asyncio.CancelledError, RedisConnectionError:
            return False
        return True

    async def settled() -> None:
        """被取消的操作的连接也还了，没有谁还占着、还排着"""
        await wait_until(
            lambda: not any(pool.counts()[k] for k in ("busy", "draining", "waiting"))
        )

    serving = asyncio.create_task(serve())
    for name in (
        "call_soon",
        "call_later",
        "add_reader",
        "remove_reader",
        "add_writer",
        "remove_writer",
    ):
        hook(name)
    succeeded = 0
    for _round in range(10):
        # 不停地 GC，机器忙时一条命令几秒都走不完一个来回，别当成超时。真卡住了由下面的 30 秒发现
        pool = open_pool(fake.url + "?socket_timeout=60", max_connections=3)
        calls += [asyncio.create_task(one(f"k{i}")) for i in range(100)]
        async with asyncio.timeout(30):
            results = await asyncio.gather(*calls, return_exceptions=True)
        calls.clear()
        # 还没跑就被取消的 Task，one 里来不及接
        expected = bool | asyncio.CancelledError
        assert [r for r in results if not isinstance(r, expected)] == []
        succeeded += results.count(True)
        await settled()
    monkeypatch.undo()
    assert interfered > 100 and succeeded > 300
    serving.cancel()


# ============ 取消 ============


@pytest.mark.parametrize("split", [False, True])
async def test_late_reply_not_given_to_next(fake, open_pool, split):
    """
    回复还没到就取消：连接等迟到的回复收完才还，下一个操作拿到的是自己的回复
    """
    pool = open_pool(fake.url, max_connections=1)
    first = asyncio.create_task(pool.execute("GET", "a"))
    peer = await fake.accept()
    assert await peer.command() == [b"GET", b"a"]
    if split:
        peer.reply(b"$5\r\nla")  # 取消的时候已经到了一半
        await asyncio.sleep(0.02)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert counts(pool, draining=1)

    second = asyncio.create_task(pool.execute("GET", "b"))
    await asyncio.sleep(0.02)
    assert counts(pool, draining=1, waiting=1)
    peer.reply(b"te1\r\n" if split else b"$5\r\nlate1\r\n")
    assert await peer.command() == [b"GET", b"b"]
    peer.reply(b"$1\r\nB\r\n")
    assert await second == b"B"
    assert fake.accepted == 1
    assert counts(pool, idle=1)


async def test_cancel_batch_drains_every_reply(fake, open_pool):
    """一次发了几条命令的操作被取消：没到的回复要一条不落地收完"""
    pool = open_pool(fake.url, max_connections=1)
    call = asyncio.create_task(pool.hgetall_many("k:", [1, 2, 3], 1000))
    peer = await fake.accept()
    for _ in range(3):
        await peer.command()
    peer.reply(b"*0\r\n")
    await asyncio.sleep(0.02)
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    following = asyncio.create_task(pool.execute("GET", "b"))
    peer.reply(b"*0\r\n-ERR x\r\n")
    assert await peer.command() == [b"GET", b"b"]
    peer.reply(b"$1\r\nB\r\n")
    assert await following == b"B"


async def test_cancelled_batch_stops_asking(fake, open_pool):
    """分几轮的批量读，第一轮的回复还没到就取消了：后面几轮不用再发"""
    pool = open_pool(fake.url, max_connections=1)
    call = asyncio.create_task(pool.hgetall_many("k:", [1, 2], 1))
    peer = await fake.accept()
    assert await peer.command() == [b"HGETALL", b"k:1"]
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    following = asyncio.create_task(pool.execute("GET", "b"))
    peer.reply(b"*0\r\n")
    assert await peer.command() == [b"GET", b"b"]
    peer.reply(b"$1\r\nB\r\n")
    assert await following == b"B"


async def test_cancelled_reply_never_comes(fake, open_pool):
    """取消之后迟到的回复一直不来：到时间关掉连接，名额不会一直占着"""
    pool = open_pool(fake.url + "?socket_timeout=0.5", max_connections=1)
    call = asyncio.create_task(pool.execute("GET", "a"))
    peer = await fake.accept()
    await peer.command()
    call.cancel()
    following = asyncio.create_task(pool.execute("GET", "b"))
    assert await peer.closed_by_client()
    await answer(fake, b"$1\r\nB\r\n")
    assert await following == b"B"


async def test_cancel_after_reply_arrived(fake, open_pool):
    """回复到了、Task 还没来得及跑就被取消：照样是取消，连接已经还了"""
    pool = open_pool(fake.url, max_connections=1)
    call = asyncio.create_task(pool.execute("GET", "a"))
    peer = await fake.accept()
    await peer.command()
    peer.reply(b"$1\r\nA\r\n")
    # 一轮一轮地看：连接一还就说明叫醒过了，Task 要到下一轮才跑
    while not counts(pool, idle=1):
        await asyncio.sleep(0)
    if not call.done():
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call
    assert counts(pool, idle=1)


async def test_cancel_while_queued_or_connecting(fake, open_pool):
    """排队时取消，让出位置；等建连接时取消，连接建好了给后面的人用"""
    pool = open_pool(fake.url, max_connections=1)
    calls = [asyncio.create_task(pool.execute("GET", str(i))) for i in range(4)]
    await asyncio.sleep(0)
    assert counts(pool, connecting=1, waiting=4)
    calls[0].cancel()  # 正在建的连接是为它建的
    calls[2].cancel()
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert pool.counts()["waiting"] == 2
    peer = await fake.accept()
    for i in (1, 3):
        assert await peer.command() == [b"GET", str(i).encode()]
        peer.reply(b":%d\r\n" % i)
    assert await calls[1] == 1
    assert await calls[3] == 3
    assert fake.accepted == 1

    # 没有别人要了，连接建好后留着
    pool = open_pool(fake.url, max_connections=1)
    call = asyncio.create_task(pool.execute("GET", "a"))
    await asyncio.sleep(0)
    call.cancel()
    await wait_until(lambda: counts(pool, idle=1))


# ============ 断线 ============


async def test_disconnect_in_flight(fake, open_pool):
    """命令发出去之后断线：抛 redis-py 的 ConnectionError，不重发。别的连接不受影响"""
    pool = open_pool(fake.url, max_connections=2)
    lost = asyncio.create_task(pool.execute("GET", "a"))
    peer = await fake.accept()
    await peer.command()
    fine = asyncio.create_task(pool.execute("GET", "b"))
    other = await fake.accept()
    await other.command()
    peer.close()
    assert type(await outcome(lost)) is RedisConnectionError
    assert counts(pool, busy=1)
    other.reply(b"$1\r\nB\r\n")
    assert await fine == b"B"
    assert fake.accepted == 2

    # RST：原来的 OSError 挂在 __cause__ 上
    lost = asyncio.create_task(pool.execute("GET", "c"))
    await other.command()
    other.reset()
    error = await outcome(lost)
    assert type(error) is RedisConnectionError
    assert isinstance(error.__cause__, OSError)


@pytest.mark.parametrize("how", ["close", "reset"])
async def test_idle_connection_closed_by_peer(fake, open_pool, how):
    """空闲连接断了：马上从池里拿掉，不会被取出来用"""
    pool = open_pool(fake.url, max_connections=3)
    calls = [asyncio.create_task(pool.execute("GET", str(i))) for i in range(3)]
    peers = [await fake.accept() for _ in range(3)]
    # 等三条都建好再回：先还回来的连接会给还在等的人，不会等他自己那条
    await wait_until(lambda: counts(pool, busy=3))
    for peer in peers:
        await peer.command()
        peer.reply(b"$-1\r\n")
    await asyncio.gather(*calls)
    assert counts(pool, idle=3)
    getattr(peers[0], how)()
    getattr(peers[2], how)()
    await wait_until(lambda: counts(pool, idle=1))
    call = asyncio.create_task(pool.execute("GET", "a"))
    assert await peers[1].command() == [b"GET", b"a"]
    peers[1].reply(b"$1\r\nA\r\n")
    assert await call == b"A"


BIG = b"x" * (64 << 20)


async def _drain(peer) -> None:
    """把客户端发来的都读掉，直到断开"""
    while await peer.reader.read(1 << 20):
        pass


async def test_large_command_waits_for_writable(fake, open_pool):
    """一次发不完的命令：等可写了接着发，一个字节不差；发送期间事件循环照转"""
    pool = open_pool(fake.url, max_connections=1)
    call = asyncio.create_task(pool.execute("SET", "k", BIG))
    peer = await fake.accept()
    await asyncio.sleep(0.05)
    assert counts(pool, busy=1)
    assert await peer.command() == [b"SET", b"k", BIG]
    peer.reply(b"+OK\r\n")
    assert await call == b"OK"
    # 发完了就不再等可写事件，后面的照常
    following = asyncio.create_task(pool.execute("GET", "k"))
    assert await peer.command() == [b"GET", b"k"]
    peer.reply(b"$-1\r\n")
    assert await following is None


async def test_unsent_command_resent_on_new_connection(fake, open_pool):
    """没发完就断了：服务端肯定没执行，换一条连接从头再发，调用方看不出来"""
    pool = open_pool(fake.url, max_connections=1)
    warm_up = asyncio.create_task(pool.execute("GET", "a"))
    peer = await fake.accept()
    await peer.command()
    peer.reply(b"$-1\r\n")
    await warm_up

    call = asyncio.create_task(pool.execute("SET", "k", BIG))
    queued = asyncio.create_task(pool.execute("GET", "b"))
    await peer.reader.readexactly(1000)
    assert counts(pool, busy=1, waiting=1)
    peer.reset()
    peer = await fake.accept()
    # 重发的排在前面
    assert await peer.command() == [b"SET", b"k", BIG]
    peer.reply(b"+OK\r\n")
    assert await call == b"OK"
    assert await peer.command() == [b"GET", b"b"]
    peer.reply(b"$1\r\nB\r\n")
    assert await queued == b"B"


async def test_cancel_while_waiting_to_be_resent(bare, custom_pool):
    """没发完就断了、等着换条连接重发的时候取消：之后不能再发出去，它可能是一次提交"""
    gate = asyncio.Event()
    gate.set()

    async def connect() -> socket.socket:
        await gate.wait()
        return await dial(bare)

    pool = custom_pool(connect)
    peer = await warm(pool, bare)
    call = asyncio.create_task(pool.execute("SET", "k", BIG))
    await peer.reader.readexactly(1000)
    gate.clear()
    peer.reset()
    await wait_until(lambda: counts(pool, connecting=1, waiting=1))
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    assert counts(pool, connecting=1)
    following = asyncio.create_task(pool.execute("GET", "b"))
    gate.set()
    peer = await bare.accept()
    assert await peer.command() == [b"GET", b"b"]
    peer.reply(b"$1\r\nB\r\n")
    assert await following == b"B"


@pytest.mark.parametrize("state", ["used", "unused", "new"])
async def test_connection_that_cannot_be_written(bare, custom_pool, state):
    """
    写命令时才发现连接坏了。用过的连接多半是早就断了、刚刚才知道：命令没发出去，换一条重来，调用方看不出来。没用过的、刚建好的就写不
    进去，再换多半还是一样：报错
    """
    socks: list[socket.socket] = []

    async def connect() -> socket.socket:
        socks.append(await dial(bare))
        if state == "new":
            socks[0].shutdown(socket.SHUT_WR)  # 只坏这一个方向，写之前看不出来
        return socks[-1]

    pool = custom_pool(connect)
    if state == "used":
        await warm(pool, bare)
    elif state == "unused":
        nobody = asyncio.create_task(pool.execute("GET", "a"))
        await asyncio.sleep(0)
        nobody.cancel()
        await wait_until(lambda: counts(pool, idle=1))
        await bare.accept()
    if state != "new":
        socks[0].shutdown(socket.SHUT_WR)
    call = asyncio.create_task(pool.execute("GET", "b"))
    if state == "used":
        await answer(bare, b"$1\r\nB\r\n")
        assert await call == b"B"
        assert len(socks) == 2
    else:
        error = await outcome(call)
        assert type(error) is RedisConnectionError
        assert "Error while writing to 假地址" in str(error)
        assert isinstance(error.__cause__, OSError)
        assert len(socks) == 1
        assert counts(pool)
    assert socks[0].fileno() == -1  # 关掉了，不等 GC


@pytest.mark.parametrize("method", ["hgetall_many", "get_rows", "get_rows_array"])
async def test_cut_in_a_later_round_restarts_from_the_first(fake, open_pool, method):
    """分几轮的批量读，断在第二轮的命令上：换一条连接从第一轮重来，之前收到的作废"""
    pool = open_pool(fake.url, max_connections=1)
    prefix = "k" * len(BIG)
    args, expected = {
        "hgetall_many": ((prefix, [1, 2], 1), [{}, {}]),
        "get_rows": ((schema_of(NetRow), prefix, [1, 2], 1, False), [None, None]),
        "get_rows_array": ((schema_of(NetRow), prefix, [1, 2], 1), [1, 2]),
    }[method]
    call = asyncio.create_task(getattr(pool, method)(*args))
    peer = await fake.accept()
    assert (await peer.command())[1].endswith(b"k1")
    peer.reply(b"*0\r\n")
    await peer.reader.readexactly(1000)
    peer.reset()

    peer = await fake.accept()
    for end in (b"k1", b"k2"):
        assert (await peer.command())[1].endswith(end)
        peer.reply(b"*0\r\n")
    got = await call
    if method == "get_rows_array":
        rows, got = got
        assert len(rows) == 0
    assert got == expected


@pytest.mark.parametrize("ids", [[1], [1, 2]])
async def test_command_always_cut_is_given_up(fake, open_pool, ids):
    """每次都在同一条命令上掐断（比如代理嫌它太大）：只重来有限的几次就报错，不能没完没了，也不能把空闲连接一条条都
    搭进去。两个 id 的断在第二轮，每次都先收到第一轮的回复"""
    pool = open_pool(fake.url, max_connections=9)
    cut = 0
    go = asyncio.Event()

    async def serve(peer) -> None:
        nonlocal cut
        with contextlib.suppress(asyncio.IncompleteReadError):
            await peer.command()  # PING，或者第一轮的
            await go.wait()
            peer.reply(b"*0\r\n")
            await peer.reader.readexactly(1000)
            cut += 1
            peer.reset()

    async def accept() -> None:
        async with asyncio.TaskGroup() as group:
            while True:
                group.create_task(serve(await fake.accept(within=None)))

    serving = asyncio.create_task(accept())
    if len(ids) == 1:
        # 九条连接都用过一次，空闲着
        calls = [asyncio.create_task(pool.execute("PING")) for _ in range(9)]
        await wait_until(lambda: counts(pool, busy=9))
        go.set()
        await asyncio.gather(*calls)
        await wait_until(lambda: counts(pool, idle=9))
    go.set()
    call = pool.hgetall_many("k" * len(BIG), ids, 1)
    assert type(await outcome(call)) is RedisConnectionError
    assert 1 < cut < 6
    serving.cancel()


@pytest.mark.parametrize("executed", [False, True])
async def test_reply_before_the_command_is_fully_sent(fake, open_pool, executed):
    """
    命令还没发完，回复先来了（比如服务端嫌它太大）：回复照常交给调用方，但这条连接不能再用。接着用的话，下一条命令
    会接在半条旧命令后面；服务端要是还把旧命令收完、又回一条，就成了下一个操作的回复
    """
    pool = open_pool(fake.url, max_connections=1)
    peer = await warm(pool, fake)
    call = asyncio.create_task(pool.execute("SET", "k", BIG))
    await peer.reader.readexactly(1000)
    peer.reply(b"-ERR too big\r\n")
    assert type(await outcome(call)) is ResponseError
    following = asyncio.create_task(pool.execute("GET", "a"))
    if executed:
        with contextlib.suppress(ConnectionError):
            await _drain(peer)
            peer.reply(b"+OK\r\n")
    await answer(fake, b"$1\r\nA\r\n")
    assert await outcome(following) == b"A"


async def test_unsent_command_on_fresh_connection_not_retried(fake, open_pool):
    """刚建好的连接也发不出去：再换一条多半还是一样，报错，不能没完没了地试"""
    pool = open_pool(fake.url, max_connections=1)
    call = asyncio.create_task(pool.execute("SET", "k", BIG))
    peer = await fake.accept()
    await peer.reader.readexactly(1000)
    peer.reset()
    assert type(await outcome(call)) is RedisConnectionError
    assert fake.accepted == 1
    assert counts(pool)


async def test_cancel_half_sent_command(fake, open_pool):
    """命令只发了一半就取消：这条连接没法接着用，关掉。半条命令服务端不会执行"""
    pool = open_pool(fake.url, max_connections=1)
    call = asyncio.create_task(pool.execute("SET", "k", BIG))
    peer = await fake.accept()
    await peer.reader.readexactly(1000)
    following = asyncio.create_task(pool.execute("GET", "b"))
    await asyncio.sleep(0)
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    try:
        async with asyncio.timeout(10):
            await _drain(peer)
    except ConnectionError:
        pass
    await answer(fake, b"$1\r\nB\r\n")
    assert await following == b"B"


async def test_write_timeout(fake, open_pool):
    """对方一直不收：发送也有超时，抛 TimeoutError，不换连接重来"""
    pool = open_pool(fake.url + "?socket_timeout=0.5", max_connections=1)
    warm_up = asyncio.create_task(pool.execute("GET", "a"))
    peer = await fake.accept()
    await peer.command()
    peer.reply(b"$-1\r\n")
    await warm_up
    peer.writer.transport.pause_reading()
    got = await outcome(pool.execute("SET", "k", BIG))
    assert type(got) is RedisTimeoutError
    assert "writing" in str(got)
    assert fake.accepted == 1
    assert counts(pool)


# ============ 建连接、握手 ============


async def test_connecting_is_cancelled(bare, custom_pool):
    """
    建连接的 Task 被取消了（事件循环在收尾）：等连接的操作报连不上，它自己没有被取消。反过来，关掉池时还在建的不用再建了
    """
    tasks: list[asyncio.Task] = []

    async def connect() -> socket.socket:
        tasks.append(cast(asyncio.Task, asyncio.current_task()))
        await asyncio.Event().wait()
        raise AssertionError("到不了这里")

    pool = custom_pool(connect)
    call = asyncio.create_task(pool.execute("GET", "a"))
    await wait_until(lambda: len(tasks) == 1)
    tasks[0].cancel()
    error = await outcome(call)
    assert type(error) is RedisConnectionError
    assert "Connecting to 假地址 was cancelled" in str(error)

    call = asyncio.create_task(pool.execute("GET", "a"))
    await wait_until(lambda: len(tasks) == 2)
    pool.close()
    assert type(await outcome(call)) is RedisConnectionError
    assert await outcome(asyncio.wait([tasks[1]])) == ({tasks[1]}, set())
    assert tasks[1].cancelled()


@pytest.mark.parametrize("trouble", ["raises", "closed", "cannot watch"])
async def test_connection_that_cannot_be_used(bare, custom_pool, monkeypatch, trouble):
    """连接没法用（connect() 当场抛异常、给的 socket 是关掉的、监听不了）：报错，socket 关掉，名额不漏"""
    loop = asyncio.get_running_loop()
    socks: list[socket.socket] = []

    async def good() -> socket.socket:
        socks.append(await dial(bare))
        if len(socks) == 1:
            if trouble == "closed":
                socks[0].close()
            else:
                monkeypatch.setattr(loop, "add_reader", refuse)
        return socks[-1]

    def connect():
        if trouble == "raises" and not socks:
            socks.append(socket.socket())
            socks[0].close()
            raise LookupError("no way")
        return good()

    def refuse(*_args) -> None:
        monkeypatch.undo()
        raise LookupError("cannot watch")

    pool = custom_pool(connect)
    error = await outcome(pool.execute("GET", "a"))
    if trouble == "closed":
        assert type(error) is ValueError and "returned a closed socket" in str(error)
    else:
        assert type(error) is LookupError
    assert counts(pool)
    assert socks[0].fileno() == -1
    if trouble != "raises":
        await bare.accept()
    call = asyncio.create_task(pool.execute("GET", "a"))
    await answer(bare, b"$1\r\nA\r\n")
    assert await call == b"A"


async def test_connected_just_after_the_pool_closed(bare, custom_pool):
    """连接刚建好、池还没接过来就被关掉了：这条连接也要关掉"""
    sock = await dial(bare)

    async def connect() -> socket.socket:
        asyncio.get_running_loop().call_soon(pool.close)
        return sock

    pool = custom_pool(connect)
    assert type(await outcome(pool.execute("GET", "a"))) is RedisConnectionError
    peer = await bare.accept()
    assert await peer.closed_by_client()
    assert sock.fileno() == -1
    assert counts(pool)


async def test_connect_failure(fake, open_pool):
    """连不上：抛 redis-py 的 ConnectionError，名额不漏；恢复后照常"""
    pool = open_pool(fake.url, max_connections=1)
    port = fake.port
    await fake.close()
    calls = [asyncio.create_task(pool.execute("GET", str(i))) for i in range(3)]
    for call in calls:
        error = await outcome(call)
        assert type(error) is RedisConnectionError
        assert f"connecting to 127.0.0.1:{port}" in str(error)
        assert isinstance(error.__cause__, OSError)
    assert counts(pool)

    server = await asyncio.start_server(fake._serve, "127.0.0.1", port)
    try:
        call = asyncio.create_task(pool.execute("GET", "a"))
        await answer(fake, b"$1\r\nA\r\n")
        assert await call == b"A"
    finally:
        server.close()


@pytest.mark.parametrize(
    ("reply", "expected"),
    [
        (b"-LOADING Redis is loading the dataset in memory\r\n", BusyLoadingError),
        (b"-NOAUTH Authentication required.\r\n", AuthenticationError),
        (b"-ERR unknown command 'PING'\r\n", ResponseError),
        (b"$2\r\nhi\r\n", InvalidResponse),
        (None, RedisConnectionError),
    ],
)
async def test_handshake_failure(open_pool, reply, expected):
    """握手没成的不能当成连上了：错误交给调用方，连接关掉"""
    server = FakeRedis(shake_hands=False)
    await server.start()
    try:
        pool = open_pool(server.url, max_connections=1)
        call = asyncio.create_task(pool.execute("GET", "a"))
        peer = await server.accept()
        assert await peer.command() == [b"PING"]
        if reply is None:
            peer.close()
        else:
            peer.reply(reply)
        assert type(await outcome(call)) is expected
        assert reply is None or await peer.closed_by_client()
        assert counts(pool)
    finally:
        await server.close()


async def test_someone_elses_failed_connect(open_pool):
    """给别人建的连接没建成（那个操作已经取消了），不能算在后来的操作头上：它自己还一次都没试过，要给它另建一条"""
    fake = FakeRedis(shake_hands=False)
    await fake.start()
    try:
        pool = open_pool(fake.url, max_connections=4)
        first = asyncio.create_task(pool.execute("GET", "a"))
        stuck = await fake.accept()  # 连上了，握手一直没有回音
        assert await stuck.command() == [b"PING"]
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        second = asyncio.create_task(pool.execute("GET", "b"))
        await asyncio.sleep(0)
        assert counts(pool, connecting=1, waiting=1)
        stuck.close()
        await answer(fake, b"+PONG\r\n", b"$1\r\nB\r\n")
        assert await outcome(second) == b"B"
    finally:
        await fake.close()


async def test_connect_timeouts(open_pool):
    """握手时对方不说话：到时间放弃"""
    server = FakeRedis(shake_hands=False)
    await server.start()
    try:
        pool = open_pool(server.url + "?socket_timeout=0.2", max_connections=1)
        assert type(await outcome(pool.execute("GET", "a"))) is RedisTimeoutError
        assert counts(pool)
    finally:
        await server.close()


@pytest.mark.parametrize(
    ("url", "commands"),
    [
        ("redis://127.0.0.1:{port}/0", [[b"PING"]]),
        ("redis://127.0.0.1:{port}/3", [[b"SELECT", b"3"]]),
        ("redis://:p%40ss@127.0.0.1:{port}", [[b"AUTH", b"p@ss"], [b"PING"]]),
        (
            "redis://me:secret@127.0.0.1:{port}/5?client_name=hetu&protocol=3",
            [
                [b"AUTH", b"me", b"secret"],
                [b"CLIENT", b"SETNAME", b"hetu"],
                [b"SELECT", b"5"],
            ],
        ),
    ],
)
async def test_handshake_commands(open_pool, url, commands):
    """握手发哪些命令：RESP2，不发 HELLO；至少来回一次，确认对面真的有人"""
    server = FakeRedis(shake_hands=False)
    await server.start()
    try:
        pool = open_pool(url.format(port=server.port), max_connections=1)
        call = asyncio.create_task(pool.execute("GET", "a"))
        peer = await server.accept()
        for command in commands:
            assert await peer.command() == command
            peer.reply(b"+OK\r\n")
        assert await peer.command() == [b"GET", b"a"]
        peer.reply(b"$1\r\nA\r\n")
        assert await call == b"A"
    finally:
        await server.close()


async def test_auth_without_acl(open_pool):
    """前面的代理层不认 AUTH 用户名 口令：只发口令再试一次，同 redis-py"""
    server = FakeRedis(shake_hands=False)
    await server.start()
    try:
        url = f"redis://me:secret@127.0.0.1:{server.port}/0"
        pool = open_pool(url, max_connections=1)
        call = asyncio.create_task(pool.execute("GET", "a"))
        peer = await server.accept()
        assert await peer.command() == [b"AUTH", b"me", b"secret"]
        peer.reply(b"-ERR wrong number of arguments for 'auth' command\r\n")
        assert await peer.command() == [b"AUTH", b"secret"]
        peer.reply(b"+OK\r\n")
        assert await peer.command() == [b"PING"]
        peer.reply(b"+PONG\r\n")
        assert await peer.command() == [b"GET", b"a"]
        peer.reply(b"$1\r\nA\r\n")
        assert await call == b"A"
    finally:
        await server.close()


# ============ 关闭、换事件循环 ============


async def test_close_pool(fake, open_pool):
    """关闭：在途的、排队的、等建连接的都报 ConnectionError，连接都关掉，之后不能再用"""
    pool = open_pool(fake.url, max_connections=2)
    busy = asyncio.create_task(pool.execute("GET", "a"))
    peer = await fake.accept()
    await peer.command()
    waiting = [asyncio.create_task(pool.execute("GET", "b")) for _ in range(3)]
    await asyncio.sleep(0)
    assert counts(pool, busy=1, connecting=1, waiting=3)
    pool.close()
    pool.close()
    for call in (busy, *waiting):
        assert type(await outcome(call)) is RedisConnectionError
    assert counts(pool)
    assert await peer.closed_by_client()
    assert type(await outcome(pool.execute("GET", "a"))) is RedisConnectionError


async def test_dropped_pool_closes_connections(fake):
    """池没人用了就回收，连接跟着关掉，不会被事件循环一直拖着"""
    aio = Redis.from_pool(HeTuConnectionPool.from_url(fake.url, max_connections=1))
    pool = native.open_pool(aio)
    call = asyncio.create_task(pool.execute("GET", "a"))
    peer = await fake.accept()
    await peer.command()
    # 有操作在途时池不会消失
    del pool
    peer.reply(b"$1\r\nA\r\n")
    assert await call == b"A"
    del call
    assert await peer.closed_by_client()


# ============ 真 Redis：结果和 redis-py 一样 ============


@define_component(namespace="pytest", force=True)
class NetRow(BaseComponent):
    owner: np.int64 = property_field(0, index=True)
    name: str = property_field("", dtype="<U8", unique=True)
    raw: bytes = property_field(b"", dtype="S6")
    hp: np.float32 = property_field(0)
    flag: np.int8 = property_field(0)


@pytest.fixture
async def clients(request, backend_name):
    """
    连着同一个库的两个 master 客户端：(走内核的, 走 redis-py 的)，还有表的引用
    """
    config = backend_config_by_name(backend_name, request)
    backends = [Backend(config), Backend(config)]
    fast, slow = (cast(RedisBackendClient, b.master) for b in backends)
    slow._native_pools = []
    for backend in backends:
        backend.post_configure([NetRow])
    fast.io.flushdb()
    yield fast, slow, TableReference(NetRow, "native_net", 1)
    for backend in backends:
        await backend.close()


def _fill(client: RedisBackendClient, ref: TableReference, rng: random.Random) -> list:
    """直接写进库里的一批行，混着不存在的、残缺的、多了字段的。返回它们的 id"""
    ids: list[int] = []
    prefix = client.cluster_prefix(ref) + ":id:"
    for _ in range(60):
        row_id = rng.choice([rng.getrandbits(62), -rng.getrandbits(62), 0, 2**63 - 1])
        ids.append(row_id)
        if rng.random() < 0.2:
            continue
        fields: dict[str, Any] = {
            "id": row_id,
            "_version": rng.randrange(1000),
            "owner": rng.randrange(5),
            "name": rng.choice(["", "短", "很长很长很长很长的名字", "a\0b"]),
            "raw": rng.randbytes(rng.randrange(6)),
            "hp": rng.choice([0, -0.0, 1.5, "nan", "inf", 3.4028235e38]),
            "flag": rng.randrange(-128, 128),
        }
        items = list(fields.items())
        rng.shuffle(items)
        if rng.random() < 0.1:
            items.append(("old_field", "x"))
        client.io.hset(prefix + str(row_id), mapping=dict(items))
    return ids


def _same(a: Any, b: Any) -> bool:
    """两种实现的结果一样：类型、内容都要对得上"""
    if isinstance(a, Exception):
        return type(a) is type(b)
    if isinstance(a, (np.ndarray, np.void)):
        return type(a) is type(b) and a.dtype == b.dtype and a.tobytes() == b.tobytes()
    if isinstance(a, (list, tuple)):
        return (
            type(a) is type(b)
            and len(a) == len(b)
            and all(_same(x, y) for x, y in zip(a, b))
        )
    if isinstance(a, dict):
        return a.keys() == b.keys() and all(_same(a[k], b[k]) for k in a)
    return type(a) is type(b) and repr(a) == repr(b)  # 按 repr 比，NaN 也算相等


@use_standalone_redis
async def test_reads_same_as_redis_py(clients):
    """随机的行、随机的读，两种实现的结果、异常类型都一样"""
    fast, slow, ref = clients
    rng = random.Random(20261225)
    ids = _fill(fast, ref, rng)
    assert fast.native_pool_() is not None and slow.native_pool_() is None
    index = "native_net:NetRow:{CLU1}:index:owner"
    fast.io.zadd(index, {b"m%03d" % i: 0 for i in range(100)})
    fast.io.mset({f"n:{i}": i for i in range(0, 10, 2)})

    def some_ids() -> list:
        picked = rng.choices(ids, k=rng.choice([0, 1, 2, 40]))
        return [np.int64(i) if rng.random() < 0.1 else i for i in picked]

    formats = [RowFormat.STRUCT, RowFormat.TYPED_DICT, RowFormat.RAW]
    for _ in range(300):
        picked, one, fmt = some_ids(), rng.choice(ids), rng.choice(formats)
        lo = b"[m%03d" % rng.randrange(100)
        hi = b"[m%03d" % rng.randrange(100)
        desc, limit = rng.random() < 0.5, rng.choice([-1, 0, 1, 10])
        keys = [f"n:{rng.randrange(10)}" for _ in range(rng.randrange(5))]
        calls = {
            "get": (ref, one, fmt),
            "get_many": (ref, picked, fmt),
            "get_many_array_": (ref, picked),
            "hgetall_many_": (ref, picked),
            "zrange_bylex_": (
                index,
                hi if desc else lo,
                lo if desc else hi,
                desc,
                limit,
            ),
            "zlexcount_": (index, lo, hi),
            "kv_get_many_": (keys,),
        }
        name = rng.choice(list(calls))
        got = await outcome(getattr(fast, name)(*calls[name]))
        want = await outcome(getattr(slow, name)(*calls[name]))
        assert _same(got, want), (name, calls[name], got, want)
    assert fast.native_pool_().counts()["idle"] >= 1


@use_standalone_redis
async def test_many_rows_in_rounds(clients, monkeypatch):
    """行数超过一轮的上限：分几轮读，顺序和内容不变"""
    fast, slow, ref = clients
    monkeypatch.setattr(RedisBackendClient, "RANGE_PIPELINE_CHUNK", 7)
    ids = _fill(fast, ref, random.Random(1)) * 3
    for name in ("get_many", "get_many_array_", "hgetall_many_"):
        assert _same(
            await getattr(fast, name)(ref, ids), await getattr(slow, name)(ref, ids)
        )
    keys = [f"n:{i}" for i in range(20)]
    fast.io.mset({key: key for key in keys[::3]})
    assert _same(await fast.kv_get_many_(keys), await slow.kv_get_many_(keys))


@use_standalone_redis
async def test_read_errors_same_as_redis_py(clients):
    """残缺的行、类型不对的 key：异常类型一样，出错之后连接还能接着用"""
    fast, slow, ref = clients
    prefix = fast.cluster_prefix(ref) + ":id:"
    fast.io.hset(prefix + "1", "id", 1)  # 别的字段都没有
    fast.io.set(prefix + "2", "not a hash")
    fast.io.hset(prefix + "3", mapping={"id": 3, "_version": 1, "owner": "x"})
    for ids in ([1], [2], [3], [1, 9, 2], [9, 2, 1], [9]):
        for name in ("get_many", "get_many_array_", "hgetall_many_"):
            got = await outcome(getattr(fast, name)(ref, ids))
            want = await outcome(getattr(slow, name)(ref, ids))
            assert _same(got, want), (name, ids, got, want)
        for fmt in (RowFormat.STRUCT, RowFormat.TYPED_DICT, RowFormat.RAW):
            got = await outcome(fast.get(ref, ids[0], fmt))
            want = await outcome(slow.get(ref, ids[0], fmt))
            assert _same(got, want), (fmt, ids, got, want)
    assert counts(fast.native_pool_(), idle=1)


@use_standalone_redis
async def test_same_commands_as_redis_py(clients):
    """Redis 上执行的命令，种类、条数都不变"""
    fast, slow, ref = clients
    ids = [1, 2, 3]
    counters = [f"n:{i}" for i in range(3)]
    keys, payload = [fast.row_key(ref, 1)], [pack_payload([[], [], [], []])]
    calls = {
        "get": (ref, 1),
        "get_many": (ref, ids),
        "get_many_array_": (ref, ids),
        "hgetall_many_": (ref, ids),
        "zrange_bylex_": ("z", b"[a", b"[b", True, 10),
        "zlexcount_": ("z", b"[a", b"[b"),
        "kv_get_many_": (counters,),
        "commit_script_": (keys, payload),
    }

    # 上面统计用的，还有主从之间的
    background = tuple(
        f"cmdstat_{name}" for name in ("config", "info", "replconf", "psync", "ping")
    )

    async def executed(client, name: str) -> dict[str, int]:
        fast.io.config_resetstat()
        await getattr(client, name)(*calls[name])
        stats = fast.io.info("commandstats")
        return {
            command.removeprefix("cmdstat_"): stat["calls"]
            for command, stat in stats.items()  # type: ignore[union-attr]
            if not command.startswith(background)
        }

    # 连接先建好，不算握手的命令
    await fast.get(ref, 1)
    await slow.get(ref, 1)
    for name in calls:
        got = await executed(fast, name)
        assert got and got == await executed(slow, name), name


@use_standalone_redis
async def test_rows_are_independent(clients):
    """get_many 的各行互不相干，改一行不影响别的，也不影响再读一次"""
    fast, _slow, ref = clients
    ids = _fill(fast, ref, random.Random(2))
    rows = [row for row in await fast.get_many(ref, ids) if row is not None]
    before = rows[1].tobytes()
    rows[0].owner = 77
    assert rows[0].owner == 77 and rows[1].tobytes() == before
    again = await fast.get(ref, int(rows[0].id))
    assert again.owner != 77


# ============ 真 Redis：提交只执行一次 ============

# 提交脚本的替身：数得出执行了几次
COUNTER_LUA = "return {'committed', redis.call('INCRBY', KEYS[1], ARGV[1])}"
COUNTER_SHA = hashlib.sha1(COUNTER_LUA.encode()).hexdigest()


class Counter:
    """经过转发连着真 Redis 的一个池，在上面执行 COUNTER_LUA"""

    KEY = "native_net:counter"

    def __init__(self, url: str, pool: Any, proxy: ClusterProxy):
        self.io = redis.Redis.from_url(url)
        self.io.delete(self.KEY)
        self.io.script_load(COUNTER_LUA)
        self.pool = pool
        self.proxy = proxy

    def commit(self, payload: bytes = b"") -> asyncio.Task:
        args = [b"1", payload]
        return asyncio.create_task(
            self.pool.run_script(COUNTER_SHA, COUNTER_LUA, [self.KEY], args)
        )

    def executed(self) -> int:
        """库里数到几。直连 Redis，不经过转发"""
        return int(self.io.get(self.KEY) or 0)  # type: ignore[arg-type]


@pytest.fixture
async def open_counter(redis_url, open_pool):
    opened: list[Counter] = []

    async def _open(url_query: str = "", **options) -> Counter:
        proxy = ClusterProxy()
        port = await proxy.forward(
            redis.Redis.from_url(redis_url).get_connection_kwargs()["port"]
        )
        pool = open_pool(f"redis://127.0.0.1:{port}/0{url_query}", **options)
        counter = Counter(redis_url, pool, proxy)
        opened.append(counter)
        assert await counter.commit() == [b"committed", 1]
        proxy.commits = 0
        return counter

    yield _open
    for counter in opened:
        counter.pool.close()
        await counter.proxy.close()
        counter.io.close()


@use_standalone_redis
async def test_commit_reply_lost_by_disconnect(open_counter):
    """提交脚本已经执行、回复因断线丢了：抛出去，不重发"""
    counter = await open_counter()
    held = counter.proxy.hold_next_commit()
    call = counter.commit()
    await held.executed()
    held.cut()
    assert type(await outcome(call)) is RedisConnectionError
    assert (counter.proxy.commits, counter.executed()) == (1, 2)
    assert await counter.commit() == [b"committed", 3]


@use_standalone_redis
async def test_commit_reply_lost_by_timeout(open_counter):
    """提交脚本已经执行、回复一直没到"""
    counter = await open_counter("?socket_timeout=0.5")
    held = counter.proxy.hold_next_commit()
    call = counter.commit()
    await held.executed()
    assert type(await outcome(call)) is RedisTimeoutError
    assert (counter.proxy.commits, counter.executed()) == (1, 2)
    assert await counter.commit() == [b"committed", 3]


@use_standalone_redis
async def test_commit_cancelled_reply_comes_late(open_counter):
    """提交发出去之后被取消：迟到的回复不会被当成下一个提交的"""
    counter = await open_counter(max_connections=1)
    held = counter.proxy.hold_next_commit()
    call = counter.commit()
    await held.executed()
    call.cancel()
    following = counter.commit()
    await asyncio.sleep(0.02)
    held.deliver()
    assert await following == [b"committed", 3]
    assert (counter.proxy.commits, counter.executed()) == (2, 3)


@use_standalone_redis
async def test_commit_cut_before_fully_sent(open_counter):
    """提交没发完就断了：换一条连接重发，正好执行一次"""
    counter = await open_counter()
    counter.proxy.cut_next_commits(1)
    assert await outcome(counter.commit(BIG)) == [b"committed", 2]
    assert (counter.proxy.commits, counter.executed()) == (1, 2)


@use_standalone_redis
async def test_commit_script_flushed(open_counter):
    """服务器上没有脚本了（SCRIPT FLUSH、换成了副本）：载入再发"""
    counter = await open_counter()
    counter.io.script_flush()
    assert await counter.commit() == [b"committed", 2]
    assert counter.proxy.commits == 2  # 第一条回 NOSCRIPT，没执行
    assert await counter.commit() == [b"committed", 3]
    assert counter.proxy.commits == 3


@pytest.mark.parametrize(
    "error", ["ERR user_script:1: oops", "OOM not allowed", "BUSY running a script"]
)
async def test_script_error_is_not_resent(fake, open_pool, error):
    """
    提交脚本回了别的错：可能已经执行了一半，Lua 出错不回滚。只有说没有这个脚本的，才肯定没执行、可以载入了再发
    """
    pool = open_pool(fake.url, max_connections=1)
    call = asyncio.create_task(pool.run_script("0" * 40, "return 1", ["k"], [b"v"]))
    peer = await fake.accept()
    assert (await peer.command())[0] == b"EVALSHA"
    peer.reply(b"-%s\r\n" % error.encode())
    assert isinstance(await outcome(call), ResponseError)
    following = asyncio.create_task(pool.execute("GET", "a"))
    assert await peer.command() == [b"GET", b"a"]
    peer.reply(b"$1\r\nA\r\n")
    assert await following == b"A"


async def test_script_still_missing_after_load(fake, open_pool):
    """载入了还说没有：照常报错，不会一直试下去"""
    pool = open_pool(fake.url, max_connections=1)
    call = asyncio.create_task(pool.run_script("0" * 40, "return 1", ["k"], [b"v"]))
    peer = await fake.accept()
    evalsha = [b"EVALSHA", b"0" * 40, b"1", b"k", b"v"]
    assert await peer.command() == evalsha
    peer.reply(b"-NOSCRIPT No matching script.\r\n")
    assert await peer.command() == [b"SCRIPT", b"LOAD", b"return 1"]
    peer.reply(b"$40\r\n%s\r\n" % (b"0" * 40))
    assert await peer.command() == evalsha
    peer.reply(b"-NOSCRIPT No matching script.\r\n")
    assert type(await outcome(call)) is NoScriptError
    assert counts(pool, idle=1)


@use_standalone_redis
async def test_commits_same_as_redis_py(clients):
    """同一份提交，两种实现返回的一样：成功、竞态、唯一冲突"""
    fast, slow, ref = clients
    assert isinstance(fast.lua_commit, AsyncScript)

    def payload(name: str) -> tuple[list, list]:
        row = NetRow.new_row()
        row.name = name
        idmap = core.SessionCore()
        idmap.add_insert(ref, row)
        built = idmap.build_commit()
        assert built is not None
        return built[0], [built[1]]

    first = payload("a")
    assert await fast.commit_script_(*first) == b"committed"
    for commit in (first, payload("a")):
        got = await fast.commit_script_(*commit)
        assert got.startswith(b"UNIQUE")
        assert got == await slow.commit_script_(*commit)
    assert await slow.commit_script_(*payload("b")) == b"committed"


# ============ 真 Redis：连接 ============


@use_standalone_redis
async def test_idle_connection_killed_by_server(redis_url, open_pool):
    """空闲连接被 CLIENT KILL（timeout 配置、重启也一样）之后，下一条命令照常成功"""
    pool = open_pool(redis_url, max_connections=1)
    client_id = await pool.execute("CLIENT", "ID")
    with redis.Redis.from_url(redis_url) as io:
        io.client_kill_filter(_id=client_id)
    await wait_until(lambda: counts(pool))
    assert await pool.execute("CLIENT", "ID") != client_id


@use_standalone_redis
async def test_real_handshake(redis_url, open_pool):
    """带用户名、口令、库号、连接名的 URL"""
    with redis.Redis.from_url(redis_url) as io:
        io.execute_command("ACL", "SETUSER", "nativenet", "on", ">p@ss", "~*", "+@all")
        try:
            address = redis_url.removeprefix("redis://").rpartition("/")[0]
            url = f"redis://nativenet:{{}}@{address}/7?client_name=hetu_net"
            pool = open_pool(url.format("p%40ss"))
            info = (await pool.execute("CLIENT", "INFO")).decode()
            for expected in ("name=hetu_net", "db=7", "user=nativenet", "resp=2"):
                assert expected in info.split(), info
            pool = open_pool(url.format("wrong"))
            assert type(await outcome(pool.execute("PING"))) is AuthenticationError
        finally:
            io.execute_command("ACL", "DELUSER", "nativenet")


@use_standalone_redis
async def test_client_close_and_reset(request, backend_name, caplog):
    """关闭后端时内核的连接也关掉；换事件循环时丢掉、下次重建。日志里说一次走的是内核"""
    caplog.set_level(logging.INFO, logger="HeTu.root")
    backend = Backend(backend_config_by_name(backend_name, request))
    client = cast(RedisBackendClient, backend.master)
    ref = TableReference(NetRow, "native_net", 1)
    assert await client.get(ref, 1) is None
    first = client.native_pool_()
    assert counts(first, idle=1)
    await client.reset_async_connection_pool()
    assert counts(first)
    assert await client.get(ref, 1) is None
    second = client.native_pool_()
    assert second is not first
    told = [r.getMessage() for r in caplog.records if "C++ 内核" in r.getMessage()]
    assert len(told) == 1 and client.urls[0] in told[0]
    await backend.close()
    assert counts(second)
    with pytest.raises(ConnectionError):
        await client.get(ref, 1)


@use_standalone_redis
async def test_client_reads_are_coroutine_functions(request, backend_name):
    """同别的后端：调用时什么都不做，await 时才做事、才报错"""
    backend = Backend(backend_config_by_name(backend_name, request))
    client = cast(RedisBackendClient, backend.master)
    ref = TableReference(NetRow, "native_net", 1)

    def reads() -> list:
        return [
            client.get(ref, 1),
            client.get_many(ref, [1]),
            client.get_many_array_(ref, [1]),
        ]

    with ThreadPoolExecutor(1) as executor:  # 那边没有事件循环
        calls = executor.submit(reads).result()
    one, many, (rows, missing) = [await call for call in calls]
    assert (one, many, len(rows), missing) == (None, [None], 0, [1])
    await backend.close()
    for call in reads():
        assert inspect.iscoroutine(call)
        with pytest.raises(ConnectionError, match="close"):
            await call


@use_standalone_redis
async def test_client_with_several_addresses(request, backend_name):
    """一个客户端挂了几个地址：每个地址一个池，随机选着用"""
    config = backend_config_by_name(backend_name, request)
    urls = [config["master"], *config["servants"]]
    client = RedisBackendClient(urls, is_servant=True)
    ref = TableReference(NetRow, "native_net", 1)
    try:
        for _ in range(60):
            assert await client.get(ref, 1) is None
        assert client._native_pools is not None
        assert [pool.counts()["idle"] for pool in client._native_pools] == [1, 1]
    finally:
        await client.close()


@use_standalone_redis
def test_used_from_another_loop(request, backend_name):
    """连接绑在第一次用到时的事件循环上，换了循环没重置就报错，同 redis-py 那条路"""
    config = backend_config_by_name(backend_name, request)
    ref = TableReference(NetRow, "native_net", 1)
    client = cast(RedisBackendClient, Backend(config).master)

    async def read() -> None:
        assert await client.get(ref, 1) is None

    async def reset_and_read() -> None:
        await client.reset_async_connection_pool()
        await read()
        await client.close()

    with asyncio.Runner(loop_factory=UvloopSignatureLoop) as runner:
        runner.run(read())
    with asyncio.Runner(loop_factory=UvloopSignatureLoop) as runner:
        with pytest.raises(AssertionError, match="同一个coroutine"):
            runner.run(read())
        runner.run(reset_and_read())

    # 第一次用到内核就用错了循环：报错之后，回到原来的循环上照常，连接池没有绑到错的循环上
    client = cast(RedisBackendClient, Backend(config).master)

    async def touch() -> None:
        assert client.aio

    with asyncio.Runner(loop_factory=UvloopSignatureLoop) as right:
        right.run(touch())
        with (
            asyncio.Runner(loop_factory=UvloopSignatureLoop) as wrong,
            pytest.raises(AssertionError, match="同一个coroutine"),
        ):
            wrong.run(read())
        right.run(asyncio.wait_for(read(), 10))
        right.run(client.close())


# ============ 真 Redis：随机地出事 ============

# 每个操作有自己的名字：执行几次就记几次，再把名字和垫着的数据原样还回来
ONCE_LUA = "redis.call('HINCRBY', KEYS[1], ARGV[1], 1) return {ARGV[1], ARGV[2]}"
ONCE_SHA = hashlib.sha1(ONCE_LUA.encode()).hexdigest()


@use_standalone_redis
@pytest.mark.parametrize("seed", range(3))
async def test_chaos(redis_url, open_pool, seed):
    """
    大量操作挤一个小池子，随机取消、杀连接、清掉脚本：每个操作最多执行一次，成功的拿到的一定是自己的回复，最后没有
    谁卡住、名额一个不少
    """
    rng = random.Random(seed)
    key = f"native_net:chaos:{seed}"
    io = redis.Redis.from_url(redis_url)
    io.delete(key)
    pool = open_pool(redis_url, max_connections=4, timeout=5)
    kills: list[int] = []

    async def one(name: str) -> str:
        padding = rng.randbytes(rng.choice([0, 10, 1000, 300_000]))
        await asyncio.sleep(rng.random() * 1.5)
        call = asyncio.ensure_future(
            pool.run_script(ONCE_SHA, ONCE_LUA, [key], [name, padding])
        )
        if rng.random() < 0.3:
            asyncio.get_running_loop().call_later(rng.random() * 0.005, call.cancel)
        try:
            assert await call == [name.encode(), padding]
            return "ok"
        except asyncio.CancelledError:
            return "cancelled"
        except NoScriptError:  # 刚载入又被清掉了
            return "flushed"
        except RedisConnectionError:
            return "lost"

    async def trouble() -> None:
        while True:
            await asyncio.sleep(rng.random() * 0.02)
            if rng.random() < 0.2:
                io.script_flush()
            # 只杀这个池的连接。拿到 id 时它多半已经在给别的操作用了
            client_id = await outcome(pool.execute("CLIENT", "ID"))
            if isinstance(client_id, int):
                await asyncio.sleep(rng.random() * 0.003)
                io.client_kill_filter(_id=str(client_id))
                kills.append(client_id)

    troubles = asyncio.create_task(trouble())
    names = [f"op{i}" for i in range(1500)]
    async with asyncio.timeout(50):
        results = await asyncio.gather(*(one(name) for name in names))
    troubles.cancel()
    executed = {k.decode(): int(v) for k, v in io.hgetall(key).items()}  # type: ignore
    assert set(executed.values()) == {1}
    done = {name for name, result in zip(names, results) if result == "ok"}
    flushed = {name for name, result in zip(names, results) if result == "flushed"}
    assert done <= executed.keys() and not flushed & executed.keys()
    # 出了几次事跟机器快慢有关，只要都出过就行
    assert len(done) > 500 and kills and "cancelled" in results
    # 被取消的操作的连接收完迟到的回复也还了
    await wait_until(lambda: sum(pool.counts().values()) == pool.counts()["idle"])
    assert await pool.execute("PING") == b"PONG"
    io.close()


# ============ 用不了内核时退回 redis-py ============


@pytest.mark.parametrize(
    ("url", "raw_clustering", "reason"),
    [
        ("redis://h:1/0", False, ""),
        ("redis://u:p@h:1/2?socket_timeout=1&client_name=a&protocol=2", False, ""),
        ("redis://h:1/0?max_connections=5&timeout=1&socket_keepalive=no", False, ""),
        ("redis://h:1/0", True, "raw_clustering"),
        ("rediss://h:1/0", False, "rediss://"),
        ("unix:///tmp/redis.sock", False, "unix://"),
        ("redis://h:1/0?retry_on_timeout=yes", False, "retry_on_timeout"),
        ("redis://h:1/0?health_check_interval=9", False, "health_check_interval"),
        ("redis://h:1/0?what=1", False, "what"),
    ],
)
async def test_why_unsupported(url, raw_clustering, reason):
    got = native.why_unsupported(["redis://h:1/0", url], raw_clustering)
    assert reason in got
    assert bool(reason) == bool(got)


class NoReaderLoop(asyncio.SelectorEventLoop):
    """不支持 add_reader 的事件循环"""

    def add_reader(self, fd, callback, *args):
        raise NotImplementedError


@use_standalone_redis
def test_loop_without_add_reader(request, backend_name, caplog):
    """事件循环不支持 add_reader（Windows 上 asyncio.run 默认的 Proactor）：读和提交走 redis-py，只提示一次"""
    config = backend_config_by_name(backend_name, request)
    ref = TableReference(NetRow, "native_net", 2)
    caplog.set_level(logging.INFO, logger="HeTu.root")

    async def main() -> None:
        backend = Backend(config)
        backend.post_configure([NetRow])
        client = cast(RedisBackendClient, backend.master)
        row = NetRow.new_row()
        row.owner, row.name = 5, "fallback"
        async with backend.session("native_net", 2) as session:
            await session.using(NetRow).insert(row)
        got = await client.get(ref, int(row.id))
        assert got is not None and got.owner == 5
        assert len(await client.range(ref, "owner", 5)) >= 1
        assert client.native_pool_() is None
        assert len(cast(Any, client.aio).connection_pool._available_connections) == 1
        await backend.close()

    factory = asyncio.ProactorEventLoop if sys.platform == "win32" else NoReaderLoop
    with asyncio.Runner(loop_factory=factory) as runner:
        runner.run(main())
    told = [r.getMessage() for r in caplog.records if "add_reader" in r.getMessage()]
    assert 1 <= len(told) <= 2  # master、servant 两个客户端各一次
    assert all(factory.__name__ in text for text in told)


# ============ 引用计数、内存 ============


@use_standalone_redis
async def test_no_leaks(clients):
    """反复读写，参数的引用计数、GC 管着的对象个数不涨"""
    fast, _slow, ref = clients
    ids = _fill(fast, ref, random.Random(3))
    pool = fast.native_pool_()
    payload, key = b"v" * 100, "native_net:leak"
    fast.io.set(key, payload)

    async def once() -> None:
        await fast.get(ref, ids[0])
        await fast.get_many(ref, ids)
        await fast.get_many(ref, ids, RowFormat.TYPED_DICT)
        await fast.get_many_array_(ref, ids)
        await fast.hgetall_many_(ref, ids)
        await pool.execute("SET", key, payload)
        await outcome(pool.execute("HGETALL", key))
        await pool.run_script(COUNTER_SHA, COUNTER_LUA, [key + ":n"], [b"1", payload])
        cancelled = asyncio.ensure_future(pool.execute("GET", key))
        await asyncio.sleep(0)
        cancelled.cancel()
        await asyncio.gather(cancelled, return_exceptions=True)

    def snapshot() -> tuple:
        gc.collect()
        refs = [sys.getrefcount(o) for o in (payload, key, ids, pool, COUNTER_LUA)]
        return *refs, sys.getrefcount(ids[0])

    for _ in range(20):
        await once()
    refs, objects = snapshot(), len(gc.get_objects())
    for _ in range(200):
        await once()
    assert snapshot() == refs
    assert len(gc.get_objects()) - objects < 100
