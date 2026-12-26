"""
C++ 内核的 RPC 直通（native/src/rpc.cpp）：哪些调用由它做完、做得对不对。

判定拿随机的 Endpoint 定义、身份、参数和 `EndpointExecutor.execute_check` 比；其余的用手写的上下文，不需要后端。接上真的
System、订阅、顶号的见 test_ws_serve.py，那里每条用例直通、走 Python 各跑一遍。
"""

import asyncio
import gc
import logging
import random
import sys
import time
import tracemalloc
from collections.abc import Callable
from typing import Any, cast

import msgspec
import pytest
from fixtures.ws_memory import MemoryConnection

from hetu.common import Permission
from hetu.common.stats import STATS
from hetu.endpoint import connection
from hetu.endpoint.context import Context
from hetu.endpoint.definer import EndpointDefines
from hetu.endpoint.executor import EndpointExecutor
from hetu.endpoint.response import RejectResponse, ResponseToClient
from hetu.server.conn import ConnectionClosed, Draining
from hetu.server.pipeline import JSONBinaryLayer, MessagePipeline

pytestmark = pytest.mark.timeout(60, method="thread")


class _Checker:
    """顶号检查的替身：到 quiet_until 为止都不用管"""

    quiet_until = float("inf")


class _Client:
    """一条开着直通的连接，和它的客户端。交回 Python 的消息、排队的回复、起的栅栏都记下来"""

    def __init__(self, *functions: Callable[..., Any], caller: int = 0) -> None:
        self.conn = MemoryConnection()
        self.ctx = cast(Any, Context)(
            caller=caller,
            connection_id=1,
            address="",
            group="",
            user_data={},
            timestamp=0,
            request=None,
            systems=None,
        )
        self.checker = _Checker()
        self.endpoints: dict[str, Any] = {}
        for f in functions:
            most = f.__code__.co_argcount - 1
            least = most - len(f.__defaults__ or ())
            self.endpoints[f.__name__] = (f, least, most, False)
        self.log: list[Any] = []
        self.admitted = 0
        self.allowance = float("inf")
        pipe = MessagePipeline()
        pipe.add_layer(JSONBinaryLayer())
        self.conn.start(
            pipe.codec([None]),
            (
                self.endpoints,
                self.ctx,
                self.checker,
                self._admit,
                self._queue,
                self._logged_in,
                lambda sync_id: self.log.append(("sync", sync_id)),
                lambda name, args, e: self.log.append(("failed", name, args, repr(e))),
            ),
        )

    def _admit(self, ctx) -> bool:
        assert ctx is self.ctx
        if self.admitted >= self.allowance:
            return False
        self.admitted += 1
        return True

    async def _queue(self, reply) -> None:
        await asyncio.sleep(0)
        self.log.append(("queued", reply))

    async def _logged_in(self) -> None:
        self.log.append(("logging in", self.ctx.caller))
        await asyncio.sleep(0)
        self.log.append("logged in")

    def send(self, *message: Any) -> None:
        self.conn.client_send_raw(msgspec.msgpack.encode(message))

    def replies(self) -> list[Any]:
        got = []
        while not self.conn.client_inbox.empty():
            got.append(msgspec.msgpack.decode(self.conn.client_inbox.get_nowait()))
        return got

    async def serve(self, *messages: Any) -> Any:
        """发这些消息，处理到有一条要交给 Python（或者都做完了，返回 "idle"）为止，返回交出来的"""
        for message in messages:
            self.send(*message)
        task = asyncio.ensure_future(self.conn.next_message())
        done, _pending = await asyncio.wait([task], timeout=0.2)
        if done:
            return task.result()
        task.cancel()
        await asyncio.wait([task])
        return "idle"


async def echo(ctx, value):
    return ResponseToClient([value])


async def add(ctx, a, b=10):
    await asyncio.sleep(0)
    return ResponseToClient({"sum": a + b})


async def quiet(ctx):
    return 5  # 不是回复，客户端只收到 ok


async def nothing(ctx):
    pass


async def reject(ctx):
    return RejectResponse("busy", "别急")


async def boom(ctx, value):
    raise ValueError(f"bad {value}")


# ============ 做得对不对 ============


async def test_replies():
    client = _Client(echo, add, quiet, nothing, reject)
    STATS.drain()
    handed_back = await client.serve(
        ["rpc", "echo", "名字"],
        ["rpc", "add", 1, 2],
        ["rpc", "add", 1],
        ["rpc", "quiet"],
        ["rpc", "nothing"],
        ["rpc", "reject"],
        ["motd"],
    )
    assert handed_back == ["motd"]
    assert client.replies() == [
        ["rsp", ["名字"]],
        ["rsp", {"sum": 3}],
        ["rsp", {"sum": 11}],
        ["rsp", "ok"],
        ["rsp", "ok"],
        ["rej", "reject", "busy"],
    ]
    assert client.log == []
    assert STATS.drain()["reply"][0] == 6


async def test_context_during_the_call():
    """跑在接收协程自己的任务里；ctx.timestamp 是这次调用的时刻"""
    seen = []

    async def look(ctx):
        seen.append((asyncio.current_task(), ctx.timestamp))
        await asyncio.sleep(0.01)
        seen.append((asyncio.current_task(), ctx.timestamp))

    client = _Client(look)
    client.send("rpc", "look")
    before = time.time()
    task = asyncio.ensure_future(client.conn.next_message())
    await asyncio.sleep(0.05)
    assert [t for t, _stamp in seen] == [task, task]
    assert before <= seen[0][1] == seen[1][1] <= time.time()
    task.cancel()
    await asyncio.wait([task])


async def test_sync_after_the_reply():
    """rpcs 回了 rsp 之后才起栅栏；软拒绝、抛异常的不起"""
    client = _Client(echo, reject, boom)
    assert (
        await client.serve(["rpcs", 7, "echo", 1], ["rpcs", 2**31 - 1, "echo", 2])
        == "idle"
    )
    assert client.log == [("sync", 7), ("sync", 2**31 - 1)]
    client.log.clear()
    assert await client.serve(["rpcs", 8, "reject"], ["rpcs", 9, "boom", 1]) is None
    assert client.log == [("failed", "boom", (1,), "ValueError('bad 1')")]
    assert client.replies() == [["rsp", [1]], ["rsp", [2]], ["rej", "reject", "busy"]]


async def test_queued_when_it_cannot_be_sent_at_once():
    """前面还有没写出去的回复、写缓冲堵着：排队，栅栏等排上了再起"""
    client = _Client(echo)
    client.conn.unsent_replies = 1
    assert await client.serve(["rpcs", 1, "echo", "a"], ["rpc", "echo", "b"]) == "idle"
    assert client.log == [
        ("queued", ["rsp", ["a"]]),
        ("sync", 1),
        ("queued", ["rsp", ["b"]]),
    ]
    assert client.replies() == []


async def test_failed_call():
    """抛了异常：记日志，交出 None，不回复，后面的消息也不处理了"""
    client = _Client(echo, boom)
    assert await client.serve(["rpc", "boom", "x"], ["rpc", "echo", 1]) is None
    assert client.log == [("failed", "boom", ("x",), "ValueError('bad x')")]
    assert client.replies() == []


@pytest.mark.parametrize("kind", ["不是协程函数", "关键字参数", "返回的不能 await"])
async def test_call_that_cannot_even_start(kind):
    """调不起来的也算这次调用抛了异常"""

    def plain(ctx):
        raise KeyError("plain")

    async def keyword(ctx, *, need):
        pass

    def five(ctx):
        return 5

    f = {"不是协程函数": plain, "关键字参数": keyword, "返回的不能 await": five}[kind]
    client = _Client(f)
    assert await client.serve(["rpc", f.__name__]) is None
    assert [entry[:2] for entry in client.log] == [("failed", f.__name__)]


async def test_awaitable_that_is_not_a_coroutine():
    """返回 Future 之类也行，同 Python 里的 await"""

    def later(ctx):
        future = asyncio.get_running_loop().create_future()
        asyncio.get_running_loop().call_soon(
            future.set_result, ResponseToClient(["later"])
        )
        return future

    client = _Client(later)
    assert await client.serve(["rpc", "later"]) == "idle"
    assert client.replies() == [["rsp", ["later"]]]


async def test_unserializable_reply():
    """回复编不出来：异常抛给调用方，由它断开"""

    async def bad(ctx):
        return ResponseToClient([object()])

    client = _Client(bad)
    with pytest.raises(TypeError):
        await client.serve(["rpc", "bad"])
    assert client.replies() == []


async def test_login():
    """登录的那次调用：先等登录钩子做完再回复"""

    async def login(ctx, user_id):
        ctx.caller = user_id
        return ResponseToClient({"id": user_id})

    client = _Client(login, echo)
    assert await client.serve(["rpc", "login", 42], ["rpc", "echo", 1]) == "idle"
    assert client.log == [("logging in", 42), "logged in"]
    assert client.replies() == [["rsp", {"id": 42}], ["rsp", [1]]]


async def test_login_then_raise():
    """登录成功之后又抛了异常：钩子照样跑（同 EndpointExecutor.execute），这次调用算失败"""

    async def login(ctx):
        ctx.caller = 42
        raise ValueError("after login")

    client = _Client(login)
    assert await client.serve(["rpc", "login"]) is None
    assert client.log == [
        ("failed", "login", (), "ValueError('after login')"),
        ("logging in", 42),
        "logged in",
    ]


async def test_login_hook_fails():
    async def login(ctx):
        ctx.caller = 42

    client = _Client(login)

    async def broken():
        raise RuntimeError("hook")

    calls = list(_calls_of(client))
    calls[5] = broken
    _restart(client, tuple(calls))
    assert await client.serve(["rpc", "login"]) is None
    assert client.log == [("failed", "login", (), "RuntimeError('hook')")]


def _calls_of(client: _Client) -> tuple[Any, ...]:
    return (
        client.endpoints,
        client.ctx,
        client.checker,
        client._admit,
        client._queue,
        client._logged_in,
        lambda sync_id: client.log.append(("sync", sync_id)),
        lambda name, args, e: client.log.append(("failed", name, args, repr(e))),
    )


def _restart(client: _Client, calls: tuple[Any, ...]) -> None:
    pipe = MessagePipeline()
    pipe.add_layer(JSONBinaryLayer())
    client.conn.start(pipe.codec([None]), calls)


# ============ 途中断开、取消 ============


async def test_closed_during_the_call():
    """调用途中被断开：调用做完，回复交去排队（发送那一边会发现已经断了），不再处理后面的"""

    async def kicked(ctx):
        client.conn.fail(4001, "kicked")
        await asyncio.sleep(0)
        done.append(1)

    done: list[int] = []
    client = _Client(kicked, echo)
    client.send("rpc", "kicked")
    client.send("rpc", "echo", 1)
    with pytest.raises(ConnectionClosed):
        await client.conn.next_message()
    assert done == [1]
    assert client.log == [("queued", ["rsp", "ok"])]


async def test_draining_during_the_call():
    """关服排空：在途的这次做完、回复，后面的不处理"""

    async def slow(ctx):
        client.conn.stop_receiving()
        await asyncio.sleep(0)
        return ResponseToClient(["done"])

    client = _Client(slow, echo)
    client.send("rpc", "slow")
    client.send("rpc", "echo", 1)
    with pytest.raises(Draining):
        await client.conn.next_message()
    assert client.replies() == [["rsp", ["done"]]]


async def test_cancel_reaches_the_call():
    """取消接收协程，正在跑的调用收到 CancelledError，收尾代码照跑"""
    log = []

    async def wait(ctx):
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            log.append("cancelled")
            raise
        finally:
            log.append("finally")

    client = _Client(wait)
    client.send("rpc", "wait")
    task = asyncio.ensure_future(client.conn.next_message())
    await asyncio.sleep(0.01)
    task.cancel()
    await asyncio.wait([task])
    assert task.cancelled()
    assert log == ["cancelled", "finally"]
    assert (client.log, client.replies()) == ([], [])


async def test_call_that_swallows_the_cancel():
    """调用把取消吞掉了：照协程的规矩接着往下走"""

    async def stubborn(ctx):
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            return ResponseToClient(["still here"])

    client = _Client(stubborn, echo)
    client.send("rpc", "stubborn")
    client.send("rpc", "echo", 1)
    task = asyncio.ensure_future(client.conn.next_message())
    await asyncio.sleep(0.01)
    task.cancel()
    await asyncio.sleep(0.01)
    assert not task.done()
    assert client.replies() == [["rsp", ["still here"]], ["rsp", [1]]]
    task.cancel()
    await asyncio.wait([task])


async def test_already_received_calls_run_after_a_disconnect():
    """客户端发完就断线：已经收到的照样做完，回复交去排队"""

    async def slow(ctx):
        await asyncio.sleep(0.01)

    client = _Client(echo, slow)
    client.send("rpc", "slow")
    for i in range(3):
        client.send("rpc", "echo", i)
    task = asyncio.ensure_future(client.conn.next_message())
    await asyncio.sleep(0)
    client.conn.disconnect()
    with pytest.raises(ConnectionClosed):
        await task
    assert client.log == [("queued", ["rsp", x]) for x in ("ok", [0], [1], [2])]

    # 断线时没在 next_message 里的（Python 在处理别的消息）：剩下的都交回 Python
    client = _Client(echo)
    client.send("rpc", "echo", 1)
    client.conn.disconnect()
    assert await client.conn.next_message() == ["rpc", "echo", 1]


async def test_flood_of_calls_yields_to_others():
    client = _Client(echo)
    for i in range(1000):
        client.send("rpc", "echo", i)
    turns = 0

    async def other():
        nonlocal turns
        while True:
            turns += 1
            await asyncio.sleep(0)

    task = asyncio.ensure_future(other())
    assert await client.serve() == "idle"
    task.cancel()
    assert client.replies() == [["rsp", [i]] for i in range(1000)]
    assert turns >= 10


# ============ 哪些由它做 ============


@pytest.mark.parametrize(
    "message",
    [
        ["rpc"],
        ["rpc", 5],
        ["rpc", ["echo"], 1],
        ["rpc", "no_such", 1],
        ["rpc", "echo"],
        ["rpc", "echo", 1, 2],
        ["rpc", "echo", *range(200)],
        ["rpcs"],
        ["rpcs", 1],
        ["rpcs", "1", "echo", 1],
        ["rpcs", True, "echo", 1],
        ["rpcs", -1, "echo", 1],
        ["rpcs", 2**31, "echo", 1],
        ["rpcs", 2**63, "echo", 1],
        ["rpcs", 1.0, "echo", 1],
        ["rpcs", 1, 5, 1],
        ["RPC", "echo", 1],
        ["sub", "echo", 1],
        [1, "echo", 1],
        [None],
        [["rpc"], "echo", 1],
    ],
)
async def test_anything_unusual_is_handed_back_untouched(message):
    """拿不准的原样交回，什么也没动：没记接收频率、没改时间戳"""
    client = _Client(echo)
    cast(Any, client.ctx).client_limits = [[1, 1]]
    assert await client.serve(message) == message
    assert (client.log, client.replies(), client.admitted) == ([], [], 0)
    assert client.ctx.timestamp == 0


async def test_logged_in_connection_waits_for_the_kick_check():
    """登录了的：到了该查顶号、写心跳的时候就交回去"""
    client = _Client(echo, caller=42)
    client.checker.quiet_until = time.time() + 60
    assert await client.serve(["rpc", "echo", 1]) == "idle"
    client.checker.quiet_until = time.time() - 0.001
    assert await client.serve(["rpc", "echo", 2]) == ["rpc", "echo", 2]
    client.checker.quiet_until = 0
    assert await client.serve(["rpc", "echo", 3]) == ["rpc", "echo", 3]
    client.ctx.caller = 0  # 没登录的不用查
    assert await client.serve(["rpc", "echo", 4]) == "idle"
    assert client.replies() == [["rsp", [1]], ["rsp", [4]]]


async def test_rate_limit():
    """配了上限才去记；超了就交回去，由 Python 告警、断开"""
    client = _Client(echo)
    assert await client.serve(["rpc", "echo", 0]) == "idle"
    assert client.admitted == 0
    client.ctx.client_limits = [[2, 1]]
    client.allowance = 2
    messages = [["rpc", "echo", i] for i in range(1, 5)]
    assert await client.serve(*messages) == ["rpc", "echo", 3]
    assert client.admitted == 2
    assert client.replies() == [["rsp", [0]], ["rsp", [1]], ["rsp", [2]]]


async def test_without_calls_everything_is_handed_back():
    client = _Client(echo)
    _restart(client, cast(Any, None))
    assert await client.serve(["rpc", "echo", 1]) == ["rpc", "echo", 1]


@pytest.fixture
def defines():
    """干净的 Endpoint 定义表，用完恢复"""
    d = EndpointDefines()
    saved = (d._endpoint_map, dict(d._global_endpoint_map), d._direct)
    d._endpoint_map, d._direct = {}, {}
    d._global_endpoint_map.clear()
    yield d
    d._endpoint_map, _, d._direct = saved
    d._global_endpoint_map.clear()
    d._global_endpoint_map.update(saved[1])


def _random_endpoint(rng: random.Random, defines: EndpointDefines, name: str) -> None:
    least = rng.randrange(3)
    most = least + rng.randrange(3)
    params = ["ctx", *(f"a{i}{'=0' if i >= least else ''}" for i in range(most))]
    scope: dict[str, Any] = {}
    code = f"async def {name}({', '.join(params)}): ran.append('{name}')"
    exec(code, scope)  # noqa: S102 参数个数要随机，只能现拼
    scope["ran"] = _ran
    defines.add(
        rng.choice(("game", "game", "game", "global", "other")),
        scope[name],
        True,
        rng.choice([Permission.EVERYBODY, Permission.USER, *Permission, None]),
        guards=[lambda ctx, *args: None] if rng.random() < 0.2 else None,
    )


_ran: list[str] = []


async def test_decision_matches_execute_check(defines, caplog):
    """
    随机的 Endpoint 定义、身份、参数：内核做完的，`execute_check` 一定也放行，而且没有守卫；反过来，放行了、没有守卫、
    权限是 EVERYBODY 或 USER 的，内核一定直接做完，没有白白绕道
    """
    caplog.set_level(logging.CRITICAL)
    direct = handed_back = 0
    for seed in range(60):
        rng = random.Random(seed)
        names = [f"ep{i}" for i in range(12)]
        table = defines.direct_calls("game")
        for name in names:
            _random_endpoint(rng, defines, name)
        client = _Client(caller=rng.choice((0, 0, 42)))
        client.ctx.group = rng.choice(("", "guest", "gm1", "admin"))
        calls = _calls_of(client)
        _restart(client, (table, *calls[1:]))
        executor = EndpointExecutor.__new__(EndpointExecutor)
        executor.namespace, executor.context = "game", client.ctx

        for _ in range(40):
            name = rng.choice([*names, "missing"])
            args = tuple(range(rng.randrange(4)))
            _ran.clear()
            result = await _handled(client, ["rpc", name, *args])
            ep = executor.execute_check(name, args)
            simple = (
                ep is not None
                and not ep.guards
                and ep.permission in (Permission.EVERYBODY, Permission.USER)
            )
            assert result is simple, (seed, name, args, ep)
            assert _ran == ([name] if simple else [])
            direct += simple
            handed_back += not simple
    assert min(direct, handed_back) > 200


async def _handled(client: _Client, message: list[Any]) -> bool:
    """内核做完的返回真，交回来的返回假"""
    client.send(*message)
    client.send("motd")
    first = await client.conn.next_message()
    if first == ["motd"]:
        return True
    assert first == message
    assert await client.conn.next_message() == ["motd"]
    return False


async def test_direct_table_follows_the_definitions(defines):
    """连接手里的那张表随定义更新：后定义的、重定义的、清掉的都反映进去"""
    table = defines.direct_calls("game")
    assert table == {}
    defines.add("game", echo, False, Permission.EVERYBODY)
    defines.add("global", quiet, False, Permission.USER)
    defines.add("other", add, False, Permission.EVERYBODY)
    assert table == {"echo": (echo, 1, 1, False), "quiet": (quiet, 0, 0, True)}
    assert defines.direct_calls("game") is table
    defines.add("game", echo, True, Permission.ADMIN)
    assert set(table) == {"quiet"}
    defines._clear()
    assert set(table) == {"quiet"}  # global 的不清


async def test_quiet_until(monkeypatch):
    """ConnectionAliveChecker.quiet_until：在它之前，is_illegal 确实什么都不用做"""
    monkeypatch.setattr(connection, "CONNECTION_ALIVE_RECHECK_INTERVAL", 5)
    monkeypatch.setattr(connection, "ENDPOINT_CALL_IDLE_TIMEOUT", 100)
    clock = [1000.0]
    monkeypatch.setattr(connection.time, "time", lambda: clock[0])
    touched: list[str] = []
    owner = [42]

    class Table:
        async def servant_get(self, *_args):
            touched.append("read")
            row = type("Row", (), {"owner": owner[0], "_version": 1})
            return row

        async def direct_set(self, *_args, **_fields):
            touched.append("write")

    manager: Any = type("Manager", (), {"get_table": lambda self, _comp: Table()})()
    checker = connection.ConnectionAliveChecker(manager)
    ctx: Any = type("Ctx", (), {"caller": 42, "connection_id": 1})()
    ctx.stale_row_versions_ = ()

    assert checker.quiet_until == 0
    await checker.is_illegal(ctx, "")
    assert checker.quiet_until == 0  # 不是通知模式：每次都要查
    notify = checker.enable_notify_mode()
    rng = random.Random(0)
    quiet = busy = 0
    for _ in range(3000):
        clock[0] += rng.choice((0.0, 0.1, 1.0, 3.0))
        if rng.random() < 0.05:
            notify()
            assert checker.quiet_until == 0
        promised = clock[0] < checker.quiet_until
        touched.clear()
        assert await checker.is_illegal(ctx, "") is False
        assert not (promised and touched)
        quiet += promised
        busy += bool(touched)
    assert min(quiet, busy) > 300
    owner[0] = 0  # 被顶号了
    notify()
    assert await checker.is_illegal(ctx, "") is True
    assert checker.quiet_until == 0


# ============ 内存 ============


async def test_no_leaks():
    """反复直通各种结果，对象个数、内存不涨，消息里的参数不多留引用"""
    messages = [
        ["rpc", "echo", "x" * 100],
        ["rpcs", 5, "add", 1],
        ["rpc", "quiet"],
        ["rpc", "reject"],
        ["motd"],
    ]

    async def rounds(n: int) -> None:
        for _ in range(n):
            client = _Client(echo, add, quiet, reject, boom)
            assert await _handled(client, ["rpc", "echo"]) is False
            for message in messages * 3:
                client.send(*message)
            for _ in range(3):
                assert await client.conn.next_message() == ["motd"]
            client.conn.unsent_replies = 1
            client.send("rpc", "echo", 1)
            client.send("rpc", "boom", 1)
            assert await client.conn.next_message() is None
            client.conn.disconnect()

    await rounds(20)
    gc.collect()
    marker = object()
    refs = sys.getrefcount(marker)
    tracemalloc.start()
    base = tracemalloc.take_snapshot()
    before = len(gc.get_objects())
    await rounds(100)
    await asyncio.sleep(0)
    gc.collect()
    kept = sum(
        s.size_diff for s in tracemalloc.take_snapshot().compare_to(base, "filename")
    )
    tracemalloc.stop()
    assert len(gc.get_objects()) - before < 100
    assert kept < 200_000
    assert sys.getrefcount(marker) == refs


async def test_dropped_connection_with_calls_is_collected():
    """push_queue 和连接互相拿着：断线时放手，不用等 GC；没断线就没人要了的，GC 收得掉"""
    import weakref

    for disconnect in (True, False):
        client = _Client(echo)
        probe = weakref.ref(client.conn)
        assert await client.serve(["rpc", "echo", 1]) == "idle"
        # 像 PushQueue 那样反过来拿着连接
        client.endpoints["loop"] = client.conn
        if disconnect:
            client.conn.disconnect()
            client.endpoints.clear()
        del client
        gc.collect()
        assert probe() is None
