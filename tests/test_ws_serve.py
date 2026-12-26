"""
serve_connection 的单元测试：用内存里的连接（fixtures/ws_memory.py，真的 core.WsConn 加替身 transport），不走网络、
不起 Web 框架，直接驱动握手、收发和拆连接（设计稿 docs/superpowers/specs/2026-11-14-aiohttp-migration-design.md §5.3）。
走真网络、跑在 aiohttp 上的测试在 test_websocket.py。
"""

import asyncio
import itertools
import logging
import random
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from fixtures.backends import REDIS_BACKENDS, SQLITE_BACKENDS
from fixtures.ws_memory import ABORT_DELAY, MemoryConnection

from hetu.common import Permission
from hetu.endpoint import connection
from hetu.endpoint.connection import Connection
from hetu.endpoint.definer import EndpointDefines
from hetu.endpoint.response import RejectResponse, ResponseToClient
from hetu.native import core
from hetu.server import receiver
from hetu.server import websocket as websocket_server
from hetu.server.admission import ShortConnectionLimiter
from hetu.server.conn import ProtocolError
from hetu.server.pipeline import JSONBinaryLayer, MessagePipeline, ServerMessagePipeline
from hetu.server.runtime import WorkerRuntime, setup_message_pipeline

# serve_connection 的逻辑与后端无关，Redis、SQLite 各跑一遍就够了
pytestmark = pytest.mark.parametrize(
    "backend_name",
    [b for b in ("redis", "sqlite") if b in REDIS_BACKENDS + SQLITE_BACKENDS],
    indirect=True,
)

# 独立 instance：别的模块在 server1、pytest_1 等 instance 上按各自的簇建过表
INSTANCE = "ws_serve"


class FakeClient:
    """内存里的连接的客户端一侧：握手、按服务端的流水线（只有 jsonb）编解码"""

    def __init__(self, conn: MemoryConnection):
        self.conn = conn
        self.pipe = MessagePipeline()
        self.pipe.add_layer(JSONBinaryLayer())
        self.pipe_ctx: Any = None

    async def handshake(self) -> None:
        self.conn.client_send_raw(self.pipe.encode(None, []))
        reply = self.pipe.decode(None, await self.conn.client_recv_raw())
        assert isinstance(reply, list)
        self.pipe_ctx, _reply = self.pipe.handshake(reply)

    def send(self, message: Any) -> None:
        self.conn.client_send_raw(self.pipe.encode(self.pipe_ctx, message))

    async def recv(self, timeout: float = 5) -> Any:
        return self.pipe.decode(self.pipe_ctx, await self.conn.client_recv_raw(timeout))

    async def call(self, *message: Any) -> Any:
        self.send(["rpc", *message])
        return await self.recv()


@pytest.fixture(scope="module")
async def mod_runtime(mod_test_app, mod_backend_config):
    """只连后端、拿租约的 runtime，流水线只有 jsonb。连接相关的全局配置按服务器的默认值设"""
    pipe = ServerMessagePipeline()
    saved_layers = (list(pipe._layers), list(pipe._disabled))
    setup_message_pipeline({"PACKET_LAYERS": [{"type": "jsonb"}]})
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(connection, "ENDPOINT_CALL_IDLE_TIMEOUT", 120)
        mp.setattr(connection, "CONNECTION_ALIVE_RECHECK_INTERVAL", 5)
        runtime = WorkerRuntime(
            {
                "NAMESPACE": "pytest",
                "INSTANCES": [INSTANCE],
                "BACKENDS": {"main": mod_backend_config},
            },
            on_lease_lost=lambda: None,
        )
        await runtime.start_backends()
        try:
            yield runtime
        finally:
            await runtime.stop()
            pipe._layers[:], pipe._disabled[:] = saved_layers


@pytest.fixture(autouse=True, params=[True, False], ids=["直通", "走Python"])
def direct(request, monkeypatch) -> Iterator[bool]:
    """RPC 由 C++ 内核直接做完，和都交给 Python 的 rpc() 处理，各跑一遍：客户端看到的要一样"""
    root, replay = logging.getLogger("HeTu.root"), logging.getLogger("HeTu.replay")
    levels = root.level, replay.level
    root.setLevel(logging.INFO)
    replay.setLevel(logging.ERROR)  # 开着回放日志就不直通了
    make = receiver.direct_calls

    def direct_calls(*args):
        calls = make(*args)
        assert calls is not None
        return calls if request.param else None

    monkeypatch.setattr(websocket_server, "direct_calls", direct_calls)
    yield request.param
    root.setLevel(levels[0])
    replay.setLevel(levels[1])


@pytest.fixture
def add_endpoint(mod_test_app) -> Iterator[Callable[..., None]]:
    """临时登记一个 Endpoint，默认谁都能调"""
    defines = EndpointDefines()
    added = []

    def add(func, permission=Permission.EVERYBODY, guards=()):
        defines.add("pytest", func, True, permission, guards=list(guards))
        added.append(func.__name__)

    yield add
    for name in added:
        del defines._endpoint_map["pytest"][name]
    defines._refresh_direct()


# 要查断线 System 次数的用例，每次换一个新用户：同一个用例会跑好几遍，计数留在库里
_user_ids = itertools.count(298_001)


def _serve(runtime: WorkerRuntime, conn: MemoryConnection, instance: str = INSTANCE):
    return asyncio.create_task(
        websocket_server.serve_connection(runtime, conn, instance),
        name=f"serve:{conn.conn_id}",
    )


async def _connect(runtime: WorkerRuntime) -> tuple[FakeClient, asyncio.Task]:
    conn = MemoryConnection()
    task = _serve(runtime, conn)
    client = FakeClient(conn)
    await client.handshake()
    return client, task


async def _finished(
    task: asyncio.Task, timeout: float = 5, *, cancelled: bool = False
) -> None:
    """
    等 serve_connection 自己结束，超时算失败。不能用 asyncio.wait_for：它超时会取消 task，而
    serve_connection 被取消时会照常拆完连接、正常返回，卡住了也测不出来。cancelled 为真时要求它
    以取消结束，否则要求正常返回
    """
    done, _pending = await asyncio.wait({task}, timeout=timeout)
    if not done:
        task.cancel()
        await asyncio.wait({task}, timeout=timeout)
        pytest.fail(f"serve_connection 没有在 {timeout} 秒内自己结束")
    if cancelled:
        assert task.cancelled()
    else:
        task.result()  # 有异常就抛出来


def _spy_disconnect_system(monkeypatch) -> list[int]:
    """记下拆连接时跑了几次断线 System（记的是 connection_id），照常调原来的"""
    calls: list[int] = []
    call = websocket_server._call_disconnect_system

    async def spy(system_caller, context, endpoint_executor):
        calls.append(context.connection_id)
        await call(system_caller, context, endpoint_executor)

    monkeypatch.setattr(websocket_server, "_call_disconnect_system", spy)
    return calls


def _receiver_exit_logs(caplog) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == "HeTu.root" and "接收协程结束" in r.getMessage()
    ]


async def _connection_rows(runtime: WorkerRuntime) -> int:
    table = runtime.table_managers[INSTANCE].get_table(Connection)
    assert table is not None
    return len(await table.servant_range("id", 0, float("inf"), limit=1000))


async def _wait_rows(runtime: WorkerRuntime, expected: int, timeout: float = 5) -> None:
    """等本 instance 的 Connection 行数变成 expected（servant 读，要等复制）"""
    async with asyncio.timeout(timeout):
        while await _connection_rows(runtime) != expected:
            await asyncio.sleep(0.02)


async def _disconnect_count(runtime: WorkerRuntime, user_id: int) -> int:
    """另开一个连接查断线 System 记的次数"""
    client, task = await _connect(runtime)
    count = (await client.call("get_disconnect_count", user_id))[1]
    client.conn.disconnect()
    await _finished(task, 5)
    return count


# ==== 握手 ====


async def test_handshake_timeout(monkeypatch, mod_runtime):
    """客户端连上来不发握手消息：超时断开，不落 Connection 行"""
    monkeypatch.setattr(websocket_server, "HANDSHAKE_TIMEOUT", 0.05)
    before = await _connection_rows(mod_runtime)
    conn = MemoryConnection()
    await _finished(_serve(mod_runtime, conn), 5)
    assert conn.close_code == connection.CLOSE_REJECTED
    assert await _connection_rows(mod_runtime) == before


@pytest.mark.parametrize(
    ("label", "frame"),
    [
        ("文本帧", "hello"),
        ("解不开", b"\xff\xfe"),
        ("不是 list", JSONBinaryLayer().encode(None, {"a": 1})),
        ("层数不对", JSONBinaryLayer().encode(None, [b"x"])),
    ],
)
async def test_bad_handshake_rejected(mod_runtime, label, frame):
    """握手消息格式不对：以 CLOSE_REJECTED 断开，不落 Connection 行"""
    before = await _connection_rows(mod_runtime)
    conn = MemoryConnection()
    task = _serve(mod_runtime, conn)
    conn.client_send_raw(frame)
    await _finished(task, 5)
    assert conn.close_code == connection.CLOSE_REJECTED, label
    assert await _connection_rows(mod_runtime) == before


async def test_unknown_instance_rejected_after_handshake(mod_runtime):
    """路径里的实例名不存在：握手消息收到之后才以 CLOSE_REJECTED 断开（不给扫描器暴露实例信息）"""
    conn = MemoryConnection()
    task = _serve(mod_runtime, conn, instance="no_such_instance")
    conn.client_send_raw(FakeClient(conn).pipe.encode(None, []))
    await _finished(task, 5)
    assert conn.close_code == connection.CLOSE_REJECTED


async def test_disconnect_before_handshake(mod_runtime):
    """握手之前对端就断了：安静地结束，不抛异常"""
    conn = MemoryConnection()
    task = _serve(mod_runtime, conn)
    conn.disconnect()
    await _finished(task, 5)
    assert conn.close_code is None


# ==== 各种断开原因的 close 码 ====


# 报文里字段的类型不对：客户端代码的确定性错误，重连后照样再错。以前这些值传进去，在深处抛 TypeError（或者
# 干脆没被发现），按服务端出错（1011）断开、记带堆栈的 ERROR，客户端退避重连
MALFORMED_MESSAGES = [
    ("Endpoint 名是列表", ["rpc", []]),
    ("Endpoint 名是字典", ["rpc", {"a": 1}]),
    ("Endpoint 名是 null", ["rpc", None]),
    ("rpcs 的 Endpoint 名是列表", ["rpcs", 1, []]),
    ("组件名是列表", ["sub", [], "get", "id", 1]),
    ("组件名是 null", ["sub", None, "table"]),
    ("get 的索引名是列表", ["sub", "IndexComp1", "get", [], 1]),
    ("get 的值是列表", ["sub", "IndexComp1", "get", "value", []]),
    ("按 id get 的值是 null", ["sub", "IndexComp1", "get", "id", None]),
    ("get 的分组值不是字典", ["sub", "IndexComp1", "get", "value", 1, "x"]),
    ("get 的分组值里有列表", ["sub", "IndexComp1", "get", "value", 1, {"g": []}]),
    ("range 的索引名是列表", ["sub", "IndexComp1", "range", [], 0, 10]),
    ("range 的左端是列表", ["sub", "IndexComp1", "range", "value", [], 10]),
    ("range 的右端是字典", ["sub", "IndexComp1", "range", "value", 0, {}]),
    ("range 的 limit 是字符串", ["sub", "IndexComp1", "range", "value", 0, 10, "5"]),
    ("range 的 limit 是 bool", ["sub", "IndexComp1", "range", "value", 0, 10, True]),
    ("range 的 desc 是列表", ["sub", "IndexComp1", "range", "value", 0, 10, 5, []]),
    (
        "range 的 force 是字符串",
        ["sub", "IndexComp1", "range", "value", 0, 10, 5, False, "y"],
    ),
    (
        "range 的分组值不是字典",
        ["sub", "IndexComp1", "range", "value", 0, 10, 5, False, True, []],
    ),
    ("unsub 的 id 是列表", ["unsub", []]),
    ("unsub 的 id 是整数", ["unsub", 5]),
]


@pytest.mark.parametrize(
    ("label", "message"), MALFORMED_MESSAGES, ids=[m[0] for m in MALFORMED_MESSAGES]
)
async def test_malformed_message_closes_with_rejected(
    mod_runtime, caplog, label, message
):
    """报文里字段的类型不对：按非法封包以 4002 断开（客户端别重连），只记警告、不打堆栈"""
    caplog.set_level(logging.INFO, logger="HeTu.root")
    client, task = await _connect(mod_runtime)
    client.send(message)
    await _finished(task, 5)
    assert client.conn.close_code == connection.CLOSE_REJECTED, label
    errors = [
        r
        for r in caplog.records
        if r.name == "HeTu.root" and r.levelno >= logging.ERROR
    ]
    assert errors == [], label
    assert any("[非法操作] 封包" in r.getMessage() for r in caplog.records), label


async def test_wellformed_messages_still_work(mod_runtime):
    """类型都对的报文照常处理：range 不给右端、不存在的订阅 unsub 什么也不做"""
    client, task = await _connect(mod_runtime)
    client.send(["sub", "IndexComp1", "range", "value", 0])
    reply = await client.recv()
    assert reply[0] == "sub"
    client.send(["unsub", "not-subscribed"])
    assert await client.call("report_ctx_timestamp") == ["rsp", "ok"]
    client.conn.disconnect()
    await _finished(task, 5)


async def test_recv_flooding_closes_with_rejected(monkeypatch, mod_runtime):
    """收到的消息超过频率上限：CLOSE_REJECTED"""
    monkeypatch.setitem(mod_runtime.config, "CLIENT_SEND_LIMITS", [[2, 60]])
    client, task = await _connect(mod_runtime)
    for _ in range(3):
        client.send(["rpc", "report_ctx_timestamp"])
    await _finished(task, 5)
    assert client.conn.close_code == connection.CLOSE_REJECTED


async def test_replies_over_server_send_limits_do_not_close(monkeypatch, mod_runtime):
    """
    回复不计入 SERVER_SEND_LIMITS（它只管推送），回复再多也不断开：回复和请求一一对应，已由 CLIENT_SEND_LIMITS 限过
    （设计稿 docs/superpowers/specs/2026-12-10-push-throttle-design.md §3.1）
    """
    monkeypatch.setitem(mod_runtime.config, "SERVER_SEND_LIMITS", [[2, 60]])
    client, task = await _connect(mod_runtime)
    for i in range(5):
        assert await client.call("echo_response", [i]) == ["rsp", [i]]
    assert not task.done()
    client.conn.disconnect()
    await _finished(task, 5)


# ==== 推送超出发送额度时延后发送、不断开（设计稿 2026-12-10-push-throttle） ====


async def _watch_name(client: FakeClient, owner: int) -> str:
    """订 PublicNames 里 owner 那一行（行要先存在），返回 sub_id"""
    client.send(["sub", "PublicNames", "get", "owner", owner])
    reply = await client.recv()
    assert reply[0] == "sub" and reply[1], reply
    return reply[1]


def _pushed_name(frame: list) -> str:
    """一帧 updt 里那一行的名字（这些用例的订阅都是单行的）"""
    (row,) = frame[2].values()
    return row["name"]


class _Frames:
    """在后台一直收客户端一侧的帧，记下（收到的时刻, 帧）"""

    def __init__(self, client: FakeClient) -> None:
        self.items: list[tuple[float, Any]] = []
        self._task = asyncio.create_task(self._run(client))

    async def _run(self, client: FakeClient) -> None:
        loop = asyncio.get_running_loop()
        while True:
            frame = await client.recv(timeout=3600)
            self.items.append((loop.time(), frame))

    def updts(self, sub_id: str) -> list[tuple[float, list]]:
        return [(t, f) for t, f in self.items if f[0] == "updt" and f[1] == sub_id]

    async def until_name(self, sub_id: str, name: str, timeout: float = 5) -> float:
        """等到 sub_id 收到名字是 name 的推送，返回收到的时刻"""
        async with asyncio.timeout(timeout):
            while True:
                for t, frame in self.updts(sub_id):
                    if _pushed_name(frame) == name:
                        return t
                await asyncio.sleep(0.01)

    async def stop(self) -> None:
        self._task.cancel()
        await asyncio.gather(self._task, return_exceptions=True)


async def _close_all(*clients: tuple[FakeClient, asyncio.Task]) -> None:
    for client, task in clients:
        client.conn.disconnect()
        await _finished(task, 5)


async def test_hot_subscription_over_budget_is_throttled_not_closed(
    monkeypatch, mod_runtime
):
    """
    一个订阅持续以高于额度的速率变化：连接不断开，收到的帧数不超过额度（一口气 1 帧、之后每秒 2 帧），停止变化后
    最后收到的是最新的数据
    """
    monkeypatch.setitem(mod_runtime.config, "SERVER_SEND_LIMITS", [[1, 0.5]])
    loop = asyncio.get_running_loop()
    owner = 880001
    writer = await _connect(mod_runtime)
    assert (await writer[0].call("set_public_name", owner, "n0"))[0] == "rsp"
    reader = await _connect(mod_runtime)
    connected_at = loop.time()
    sub_id = await _watch_name(reader[0], owner)
    frames = _Frames(reader[0])
    try:
        last = ""
        # 每 20ms 改一次名、约 1.5 秒：没有额度的话约每秒 10 帧（每个 interval 合一批）
        writes_started = loop.time()
        for i in range(1, 76):
            last = f"n{i}"
            assert (await writer[0].call("set_public_name", owner, last))[0] == "rsp"
            await asyncio.sleep(0.02)
        writing = loop.time() - writes_started
        await frames.until_name(sub_id, last)
        # 停止变化之后再等一个令牌周期加两个合批间隔：最新的那帧之后不能再来旧数据
        await asyncio.sleep(0.5 + 0.2)
        updts = frames.updts(sub_id)
        assert _pushed_name(updts[-1][1]) == last
        # 帧速率约等于额度：上限按额度算（一口气 1 帧、之后每秒 2 帧），下限按写的期间额度的一半算
        assert len(updts) <= 1 + 2 * (loop.time() - connected_at) + 1, len(updts)
        assert len(updts) >= writing, (len(updts), writing)
        assert not reader[1].done(), "连接被断开了"
    finally:
        await frames.stop()
        await _close_all(writer, reader)


async def test_reply_not_delayed_when_push_budget_is_used_up(monkeypatch, mod_runtime):
    """推送把额度用光、还有推送在等额度时发 RPC：回复立刻到（排在等着的推送前面），连接不断开"""
    monkeypatch.setitem(mod_runtime.config, "SERVER_SEND_LIMITS", [[1, 60]])
    loop = asyncio.get_running_loop()
    owner = 880002
    writer = await _connect(mod_runtime)
    await writer[0].call("set_public_name", owner, "a0")
    reader = await _connect(mod_runtime)
    try:
        sub_id = await _watch_name(reader[0], owner)
        await writer[0].call("set_public_name", owner, "a1")
        first = await reader[0].recv()  # 用掉唯一的令牌
        assert first[:2] == ["updt", sub_id] and _pushed_name(first) == "a1"
        await writer[0].call("set_public_name", owner, "a2")
        await asyncio.sleep(0.5)  # 这次的推送交到待发区，在等额度
        start = loop.time()
        assert await reader[0].call("echo_response", ["hi"]) == ["rsp", ["hi"]]
        # 下一个令牌要等 60 秒：回复没等它（留余量给并行跑时忙的机器）
        assert loop.time() - start < 2
        assert not reader[1].done(), "连接被断开了"
    finally:
        await _close_all(writer, reader)


async def test_cold_subscription_gets_through_a_hot_one(monkeypatch, mod_runtime):
    """一热一冷两个订阅、额度不够：订阅之间轮流，冷的那个的变化在有限时间内送达"""
    monkeypatch.setitem(mod_runtime.config, "SERVER_SEND_LIMITS", [[1, 0.25]])
    loop = asyncio.get_running_loop()
    hot, cold = 880003, 880004
    hot_writer = await _connect(mod_runtime)
    cold_writer = await _connect(mod_runtime)
    await hot_writer[0].call("set_public_name", hot, "h0")
    await cold_writer[0].call("set_public_name", cold, "c0")
    reader = await _connect(mod_runtime)
    await _watch_name(reader[0], hot)
    cold_id = await _watch_name(reader[0], cold)
    frames = _Frames(reader[0])
    stop = asyncio.Event()

    async def keep_hot() -> None:
        i = 0
        while not stop.is_set():
            i += 1
            await hot_writer[0].call("set_public_name", hot, f"h{i}")
            await asyncio.sleep(0.02)

    hot_task = asyncio.create_task(keep_hot())
    try:
        await asyncio.sleep(0.5)  # 热订阅先把额度用光
        start = loop.time()
        await cold_writer[0].call("set_public_name", cold, "c1")
        arrived = await frames.until_name(cold_id, "c1", timeout=5)
        # 两个订阅轮流、每秒 4 帧：最多再等一两帧，加上一个合批间隔
        assert arrived - start < 2
        assert not reader[1].done(), "连接被断开了"
    finally:
        stop.set()
        await hot_task
        await frames.stop()
        await _close_all(hot_writer, cold_writer, reader)


@pytest.mark.parametrize("seed", range(6))
async def test_replies_stay_in_order(seed, add_endpoint, mod_runtime):
    """
    回复没有请求 id，SDK 按先后对应。当场发的、排队发的、订阅的占位、推送、写缓冲堵住随机交错，客户端收到的回复都要和请求
    一一对上；推送在它那个订阅的回复之后，sync 在它那次调用的回复之后
    """
    rng = random.Random(seed)

    async def fast(ctx, i):
        return ResponseToClient(["fast", i])

    async def slow(ctx, i):
        await asyncio.sleep(rng.random() * 0.004)
        return ResponseToClient(["slow", i])

    async def guarded(ctx, i):  # 有守卫的不直通
        return ResponseToClient(["guarded", i])

    async def refuse(ctx, i):
        return RejectResponse(f"no{i}")

    for func in (fast, slow, refuse):
        add_endpoint(func)
    add_endpoint(guarded, guards=[lambda ctx, i: None])

    owners = [881000 + 100 * seed + i for i in range(12)]
    writer = await _connect(mod_runtime)
    for owner in owners:
        await writer[0].call("set_public_name", owner, "start")
    client, task = await _connect(mod_runtime)
    wire = client.conn.wire
    stop = asyncio.Event()

    async def push() -> None:
        while not stop.is_set():
            await writer[0].call(
                "set_public_name", rng.choice(owners), str(rng.random())
            )

    async def congest() -> None:
        while not stop.is_set():
            wire.stuck = True
            await asyncio.sleep(rng.random() * 0.01)
            wire.stuck = False
            wire.flush()
            await asyncio.sleep(rng.random() * 0.01)

    expected: list[Any] = []
    unsubscribed = list(owners)

    async def request() -> None:
        for i in range(300):
            name = rng.choice(["fast"] * 4 + ["slow", "guarded", "refuse", "sub"])
            if name == "sub":
                if unsubscribed:
                    owner = unsubscribed.pop()
                    client.send(["sub", "PublicNames", "get", "owner", owner])
                    expected.append(("sub", owner))
                continue
            head = ["rpcs", i] if rng.random() < 0.3 else ["rpc"]
            client.send([*head, name, i])
            reply = ["rej", name, f"no{i}"] if name == "refuse" else ["rsp", [name, i]]
            expected.append((head[0], i, reply))
            if rng.random() < 0.2:
                await asyncio.sleep(rng.random() * 0.01)

    helpers = [asyncio.create_task(f()) for f in (push, congest, request)]
    replied = 0
    pushes = 0
    subs: set[str] = set()
    owed: set[int] = set()  # 回了 rsp、还没等到 sync 的
    try:
        while not helpers[2].done() or replied < len(expected) or owed:
            message = await client.recv(timeout=10)
            if message[0] == "updt":
                assert message[1] in subs
                pushes += 1
                continue
            if message[0] == "sync":
                owed.remove(message[1])
                continue
            kind, key, *reply = expected[replied]
            replied += 1
            if kind == "sub":
                assert message[0] == "sub" and message[2]["owner"] == key
                subs.add(message[1])
                continue
            assert message == reply[0]
            if kind == "rpcs" and message[0] == "rsp":
                owed.add(key)
    finally:
        stop.set()
        await asyncio.wait(helpers)
    helpers[2].result()
    assert pushes > 0
    assert client.conn.unsent_replies == 0
    assert not task.done()
    await _close_all(writer, (client, task))


async def test_kicked_closes_with_kicked(mod_runtime, caplog):
    """
    同一用户在别的连接登录：旧连接收到顶号通知后以 CLOSE_KICKED 断开、拆完（Connection 行删掉），
    新连接照常可用。旧连接的接收协程发现连接已关，安静地退出（不再记"接收协程结束"）
    """
    caplog.set_level(logging.INFO, logger="HeTu.root")
    user_id = next(_user_ids)
    before = await _connection_rows(mod_runtime)
    old, old_task = await _connect(mod_runtime)
    assert await old.call("login", user_id) == ["rsp", {"id": user_id}]
    new, new_task = await _connect(mod_runtime)
    assert await new.call("login", user_id) == ["rsp", {"id": user_id}]
    await _finished(old_task, 10)
    assert old.conn.close_code == connection.CLOSE_KICKED
    assert old.conn.client_close_frame == (
        connection.CLOSE_KICKED,
        connection.CLOSE_KICKED_REASON,
    )
    await _wait_rows(mod_runtime, before + 1)  # 只剩新连接那一行
    assert await new.call("echo_response", ["alive"]) == ["rsp", ["alive"]]
    assert _receiver_exit_logs(caplog) == []
    new.conn.disconnect()
    await _finished(new_task, 5)
    await _wait_rows(mod_runtime, before)


async def _login_releases_slot(runtime: WorkerRuntime, ip: str, user_id: int) -> None:
    """
    适配层在升级 WebSocket 之前占的匿名名额交给 serve_connection：登录成功就不再算匿名连接，名额在登录那次
    调用里还回去
    """
    from hetu.server.admission import AnonymousConnectionLimiter

    limiter = AnonymousConnectionLimiter(1)
    slot = limiter.acquire(ip)
    assert slot is not None
    conn = MemoryConnection(client_ip=ip)
    task = asyncio.create_task(
        websocket_server.serve_connection(runtime, conn, INSTANCE, anonymous_slot=slot)
    )
    client = FakeClient(conn)
    await client.handshake()
    assert await client.call("report_ctx_timestamp") == ["rsp", "ok"]
    assert limiter.count(ip) == 1  # 还没登录，照样占着
    assert await client.call("login", user_id) == ["rsp", {"id": user_id}]
    assert limiter.count(ip) == 0
    assert limiter.acquire(ip) is not None
    conn.disconnect()
    await _finished(task, 5)


async def test_login_releases_anonymous_slot(mod_runtime):
    """登录成功就不再算匿名连接（设计稿 2026-11-29-lazy-connection-row §3.5）"""
    await _login_releases_slot(mod_runtime, "203.0.113.50", 299201)


async def test_login_releases_anonymous_slot_without_owner_watch(
    monkeypatch, mod_runtime
):
    """
    Connection 表不在默认后端上（配了一个不排第一、名叫 "default" 的后端）时不订顶号通知，登录钩子照样要挂上、
    还名额。以前登录钩子只在订顶号通知时才挂
    """
    from hetu.data.backend.table import Table

    class OtherBackend:
        """和默认后端是同一个库，但不是 runtime.default_backend 这个对象"""

        def __init__(self, backend):
            self._backend = backend

        def __getattr__(self, name):
            return getattr(self._backend, name)

    tbl_mgr = mod_runtime.table_managers[INSTANCE]
    real = tbl_mgr.get_table(Connection)
    assert real is not None
    other = Table(
        real.comp_cls,
        real.instance_name,
        real.cluster_id,
        OtherBackend(real.backend),  # type: ignore[arg-type]
    )
    get_table = tbl_mgr.get_table
    monkeypatch.setattr(
        tbl_mgr,
        "get_table",
        lambda comp: other if comp is Connection else get_table(comp),
    )
    await _login_releases_slot(mod_runtime, "203.0.113.51", 299202)


async def test_post_login_kick_recheck_runs_in_background(monkeypatch, mod_runtime):
    """
    登录后订上顶号通知，隔一个复制延迟预算在后台核一次：登录的回复不等它。订上通知之前就被顶号的收不到
    通知，靠这一次以 CLOSE_KICKED 断开（设计稿 2026-11-29-lazy-connection-row §3.3）
    """
    release = asyncio.Event()
    waits: list[float] = []

    async def gated_wait(multiple: float = 1) -> None:
        waits.append(multiple)
        await release.wait()

    async def always_kicked(self, ctx) -> bool:
        return True

    monkeypatch.setattr(connection, "wait_replication_budget", gated_wait)
    client, task = await _connect(mod_runtime)
    assert await client.call("login", 299101) == ["rsp", {"id": 299101}]
    # 回复已经到了，核查还在后台等预算
    assert waits == [1]
    assert not client.conn.closed
    # 订上通知之前就被顶号了：核查读到的是被顶号
    monkeypatch.setattr(connection.ConnectionAliveChecker, "kicked", always_kicked)
    release.set()
    await _finished(task, 5)
    assert client.conn.close_code == connection.CLOSE_KICKED


async def test_disconnect_identity_check_waits_budget(monkeypatch, mod_runtime):
    """
    拆连接时、跑断线 System 之前核查是否被顶号：没记下被顶号的，先隔一个复制延迟预算再读（拆连接不赶这点
    时间），副本落后不超过预算时就不会以用户身份跑断线 System
    """
    events: list[str] = []
    kicked = connection.ConnectionAliveChecker.kicked

    async def recording_wait(multiple: float = 1) -> None:
        events.append("wait")

    async def recording_kicked(self, ctx) -> bool:
        events.append("read")
        return await kicked(self, ctx)

    monkeypatch.setattr(connection, "wait_replication_budget", recording_wait)
    monkeypatch.setattr(connection.ConnectionAliveChecker, "kicked", recording_kicked)
    client, task = await _connect(mod_runtime)
    assert await client.call("login", 299102) == ["rsp", {"id": 299102}]
    # 登录后的后台核查：没看到被顶号，按退避读满几次
    rechecks = len(connection.KICK_RECHECK_BUDGETS)
    await _wait_for(lambda: events.count("read") == rechecks)
    client.conn.disconnect()
    await _finished(task, 5)
    assert events == ["wait", "read"] * (rechecks + 1)


async def test_idle_connection_kick_found_by_backoff_rechecks(monkeypatch, mod_runtime):
    """
    没有调用的连接只能靠后台核查发现被顶号：一次读落到落后的副本、没看到标记，就再隔 5、25 个预算各读一次，看到
    了就以 CLOSE_KICKED 断开。只读一次的话，没有调用的连接就再也发现不了（设计稿 2026-11-29-lazy-connection-row
    §3.3）
    """
    import itertools

    waits: list[float] = []
    results = itertools.chain([False, False], itertools.repeat(True))
    # 真的预算至少 100 ms，登录的回复早就发出去了；这里等待是瞬时的，收到回复之前先卡住
    replied = asyncio.Event()

    async def recording_wait(multiple: float = 1) -> None:
        waits.append(multiple)
        await replied.wait()

    async def lagging_then_kicked(self, ctx) -> bool:
        return next(results)

    monkeypatch.setattr(connection, "wait_replication_budget", recording_wait)
    monkeypatch.setattr(
        connection.ConnectionAliveChecker, "kicked", lagging_then_kicked
    )
    client, task = await _connect(mod_runtime)
    assert await client.call("login", 299103) == ["rsp", {"id": 299103}]
    replied.set()
    await _finished(task, 5)
    assert client.conn.close_code == connection.CLOSE_KICKED
    # 后台核查三次，加上断线 System 之前那次核查（桩不记被顶号，它照样先等一个预算）
    assert waits == [*connection.KICK_RECHECK_BUDGETS, 1]


async def test_kick_after_post_login_rechecks_found_by_notification(
    monkeypatch, mod_runtime
):
    """
    登录后那组后台核查都读完之后才被顶号、又不调用的连接，只能靠顶号通知起的那组核查发现：以 CLOSE_KICKED 断开。
    别的用例都是登录后马上在别处登录，登录后那组核查总比通知先发现，测不到这条路
    """
    monkeypatch.setattr(connection, "replication_budget", lambda: 0.01)
    reads: list[bool] = []
    kicked = connection.ConnectionAliveChecker.kicked

    async def recording_kicked(self, ctx) -> bool:
        result = await kicked(self, ctx)
        reads.append(result)
        return result

    monkeypatch.setattr(connection.ConnectionAliveChecker, "kicked", recording_kicked)
    old, old_task = await _connect(mod_runtime)
    assert await old.call("login", 299401) == ["rsp", {"id": 299401}]
    await _wait_for(lambda: len(reads) == len(connection.KICK_RECHECK_BUDGETS))
    assert reads == [False] * len(connection.KICK_RECHECK_BUDGETS)
    new, new_task = await _connect(mod_runtime)
    assert await new.call("login", 299401) == ["rsp", {"id": 299401}]
    await _finished(old_task, 5)
    assert old.conn.close_code == connection.CLOSE_KICKED
    new.conn.disconnect()
    await _finished(new_task, 5)


async def test_one_background_recheck_per_connection(monkeypatch, mod_runtime):
    """同一条连接同时只留一个后台顶号核查：新的顶号通知取消旧的、重新开始计，不叠加"""
    release = asyncio.Event()
    active = [0, 0]  # 正在等的，最多同时等的
    notified: list[int] = []
    enable = connection.ConnectionAliveChecker.enable_notify_mode

    async def gated_wait(multiple: float = 1) -> None:
        active[0] += 1
        active[1] = max(active[1], active[0])
        try:
            await release.wait()
        finally:
            active[0] -= 1

    def counting_enable(self):
        mark_dirty = enable(self)

        def on_notified() -> None:
            notified.append(1)
            mark_dirty()

        return on_notified

    monkeypatch.setattr(connection, "wait_replication_budget", gated_wait)
    monkeypatch.setattr(
        connection.ConnectionAliveChecker, "enable_notify_mode", counting_enable
    )
    clients = []
    for _ in range(3):  # 同一用户依次在三处登录：第一处收到两次通知，第二处一次
        client, task = await _connect(mod_runtime)
        assert await client.call("login", 299402) == ["rsp", {"id": 299402}]
        clients.append((client, task))
    await _wait_for(lambda: len(notified) >= 3)
    for _ in range(20):  # 让通知起的核查都走到等待上
        await asyncio.sleep(0)
    peak = active[1]
    release.set()
    for client, task in clients:
        client.conn.disconnect()
        await _finished(task, 5)
    assert peak <= len(clients)  # 每条连接最多一个


async def test_no_warning_once_own_row_was_seen(monkeypatch, caplog, mod_runtime):
    """登录后的后台核查读到过本连接的行（owner 是自己），就不告警"读不到本连接的行\""""
    caplog.set_level(logging.WARNING, logger="HeTu.root")
    reads: list[int] = []

    async def instant_wait(multiple: float = 1) -> None:
        pass

    async def sees_own_row(self, ctx) -> bool:
        self.row_seen = True
        reads.append(1)
        return False

    monkeypatch.setattr(connection, "wait_replication_budget", instant_wait)
    monkeypatch.setattr(connection.ConnectionAliveChecker, "kicked", sees_own_row)
    client, task = await _connect(mod_runtime)
    assert await client.call("login", 299108) == ["rsp", {"id": 299108}]
    await _wait_for(lambda: len(reads) == len(connection.KICK_RECHECK_BUDGETS))
    for _ in range(20):
        await asyncio.sleep(0)
    assert not [
        r
        for r in caplog.records
        if "一直读不到本连接的 Connection 行" in r.getMessage()
    ]
    client.conn.disconnect()
    await _finished(task, 5)


async def test_recheck_read_error_keeps_backing_off(monkeypatch, mod_runtime):
    """后台顶号核查某次读失败（副本抖了一下）不放弃后面几次：没有调用的连接还要靠它们发现被顶号"""
    replied = asyncio.Event()
    calls = {"n": 0}

    async def gated_wait(multiple: float = 1) -> None:
        await replied.wait()

    async def flaky_then_kicked(self, ctx) -> bool:
        calls["n"] += 1
        if calls["n"] == 1:
            raise ConnectionError("replica hiccup")
        return True

    monkeypatch.setattr(connection, "wait_replication_budget", gated_wait)
    monkeypatch.setattr(connection.ConnectionAliveChecker, "kicked", flaky_then_kicked)
    client, task = await _connect(mod_runtime)
    assert await client.call("login", 299106) == ["rsp", {"id": 299106}]
    replied.set()
    await _finished(task, 5)
    assert client.conn.close_code == connection.CLOSE_KICKED


async def test_no_background_recheck_once_teardown_starts(monkeypatch, mod_runtime):
    """
    拆连接开始之后，后台顶号核查不再读库：开始拆的时候还在等的那个取消掉，退订之前又来的顶号通知也不起新的。断线
    System 之前那次核查照常读一次
    """
    from hetu.data.sub import SubscriptionBroker

    callbacks: list = []
    watch = SubscriptionBroker.watch_channel
    close = SubscriptionBroker.close

    async def capturing_watch(self, channel, callback):
        callbacks.append(callback)
        await watch(self, channel, callback)

    async def notify_then_close(self):
        for callback in callbacks:  # 拆连接已经开始，退订之前又来了一条顶号通知
            callback()
        await close(self)

    gate = asyncio.Event()
    waits: list[float] = []
    reads: list[int] = []
    kicked = connection.ConnectionAliveChecker.kicked

    async def first_wait_blocks(multiple: float = 1) -> None:
        waits.append(multiple)
        if len(waits) == 1:  # 登录后的后台核查卡在第一次等待上
            await gate.wait()

    async def recording_kicked(self, ctx) -> bool:
        reads.append(1)
        return await kicked(self, ctx)

    monkeypatch.setattr(SubscriptionBroker, "watch_channel", capturing_watch)
    monkeypatch.setattr(SubscriptionBroker, "close", notify_then_close)
    monkeypatch.setattr(connection, "wait_replication_budget", first_wait_blocks)
    monkeypatch.setattr(connection.ConnectionAliveChecker, "kicked", recording_kicked)
    client, task = await _connect(mod_runtime)
    assert await client.call("login", 299107) == ["rsp", {"id": 299107}]
    assert waits == [1]
    client.conn.disconnect()
    await _finished(task, 5)
    gate.set()  # 没取消的话，卡住的那个核查这时会接着读
    for _ in range(20):
        await asyncio.sleep(0)
    assert reads == [1]  # 只有断线 System 之前那一次
    assert waits == [1, 1]


async def test_warns_when_own_row_never_shows_up(monkeypatch, caplog, mod_runtime):
    """
    登录之后后台核查一直读不到本连接的行（副本落后太多、主从切换丢了这次插入）：记一条警告，之后判不出它有没有
    被顶号；不断开
    """
    caplog.set_level(logging.WARNING, logger="HeTu.root")

    async def instant_wait(multiple: float = 1) -> None:
        pass

    async def never_sees_row(self, ctx) -> bool:
        return False  # 读不到：row_seen 一直是 False

    monkeypatch.setattr(connection, "wait_replication_budget", instant_wait)
    monkeypatch.setattr(connection.ConnectionAliveChecker, "kicked", never_sees_row)
    client, task = await _connect(mod_runtime)
    assert await client.call("login", 299104) == ["rsp", {"id": 299104}]
    await _wait_for(
        lambda: any(
            "一直读不到本连接的 Connection 行" in r.getMessage() for r in caplog.records
        )
    )
    assert not client.conn.closed
    client.conn.disconnect()
    await _finished(task, 5)


async def test_fresh_login_with_lagging_replica_is_not_kicked(monkeypatch, mod_runtime):
    """
    刚登录、副本还读不到本连接的行：调用前的核查、后台核查都不判被顶号，调用照常。以前读不到就当被顶号，配了副本、
    走代理时刚登录的玩家可能被 4001 踢下线（设计稿 2026-11-29-lazy-connection-row §1.4）
    """
    from hetu.data.backend.table import Table

    original = Table.servant_get

    def lagging(self):
        real = original.fget(self)  # type: ignore[union-attr]
        if self.comp_cls is not Connection:
            return real

        async def not_there_yet(row_id, *args, **kwargs):
            return None

        return not_there_yet

    async def instant_wait(multiple: float = 1) -> None:
        pass

    monkeypatch.setattr(Table, "servant_get", property(lagging))
    monkeypatch.setattr(connection, "wait_replication_budget", instant_wait)
    monkeypatch.setattr(connection, "CONNECTION_ALIVE_RECHECK_INTERVAL", 0)
    client, task = await _connect(mod_runtime)
    assert await client.call("login", 299105) == ["rsp", {"id": 299105}]
    for i in range(3):
        assert await client.call("echo_response", [i]) == ["rsp", [i]]
    assert not client.conn.closed
    client.conn.disconnect()
    await _finished(task, 5)


async def test_anonymous_connection_touches_no_backend(mod_runtime):
    """没登录的连接，建连、调用、断开都不读写库（设计稿 2026-11-29-lazy-connection-row §2）"""
    from contextlib import ExitStack
    from unittest.mock import patch

    backend = mod_runtime.default_backend
    names = ("get", "get_many", "range", "commit", "direct_set", "is_synced")
    # ctx.repo 读库：有内核连接池的只经过第一个，没有的经过后面三个
    names += ("read_pool_", "zrange_bylex_", "hgetall_many_", "zlexcount_")
    with ExitStack() as stack:
        mocks = [
            stack.enter_context(patch.object(client, name, wraps=getattr(client, name)))
            for client in [backend.master, *backend._servants]
            for name in names
            if hasattr(client, name)
        ]
        client, task = await _connect(mod_runtime)
        assert await client.call("report_ctx_timestamp") == ["rsp", "ok"]
        client.conn.disconnect()
        await _finished(task, 5)
        assert sum(m.call_count for m in mocks) == 0


async def test_setup_failure_closes_with_internal_error(monkeypatch, mod_runtime):
    """初始化失败（订阅管理器建不起来）：CLOSE_INTERNAL_ERROR，断线 System 照常跑"""

    class BrokenBroker:
        def __init__(self, *args, **kwargs):
            raise RuntimeError("broker boom")

    monkeypatch.setattr(websocket_server, "SubscriptionBroker", BrokenBroker)
    disconnects = _spy_disconnect_system(monkeypatch)
    client, task = await _connect(mod_runtime)
    await _finished(task, 5)
    assert client.conn.close_code == connection.CLOSE_INTERNAL_ERROR
    assert len(disconnects) == 1  # initialize 走完了，连接算建立过


@pytest.mark.parametrize("queued", [False, True], ids=["当场发的回复", "排队发的回复"])
async def test_send_error_closes_with_internal_error(monkeypatch, mod_runtime, queued):
    """发回复出了意外的异常：以 CLOSE_INTERNAL_ERROR 断开（不留给框架按正常关闭 1000 断开）"""
    make = ServerMessagePipeline.codec

    def broken_codec(self, pipe_ctx):
        real = make(self, pipe_ctx)

        def encode(_ctx, message):
            raise RuntimeError("encode boom")

        return core.Codec([("python", encode, lambda _ctx, data: real.decode(data), 0)])

    # 握手的回复不经过它，照常发
    monkeypatch.setattr(ServerMessagePipeline, "codec", broken_codec)
    client, task = await _connect(mod_runtime)
    client.conn.unsent_replies += queued
    client.send(["rpc", "report_ctx_timestamp"])
    await _finished(task, 5)
    assert client.conn.close_code == connection.CLOSE_INTERNAL_ERROR


# ==== 收发途中断开 ====


async def test_peer_disconnect_runs_cleanup(mod_runtime, caplog):
    """
    收的途中对端断开：拆连接跑完，断线 System 以用户身份跑，Connection 行删掉。正常掉线不算接收
    协程出错，不记"接收协程结束"（拆连接时会记"连接断开"）
    """
    caplog.set_level(logging.INFO, logger="HeTu.root")
    user_id = next(_user_ids)
    before = await _connection_rows(mod_runtime)
    client, task = await _connect(mod_runtime)
    assert await client.call("login", user_id) == ["rsp", {"id": user_id}]
    client.conn.disconnect()
    await _finished(task, 5)
    await _wait_rows(mod_runtime, before)
    assert await _disconnect_count(mod_runtime, user_id) == 1
    assert _receiver_exit_logs(caplog) == []
    assert any(
        f"连接断开：{client.conn.conn_id}" in r.getMessage() for r in caplog.records
    )


@pytest.mark.parametrize("queued", [False, True], ids=["当场发的回复", "排队发的回复"])
async def test_peer_gone_while_sending_runs_cleanup(mod_runtime, queued):
    """
    发的途中发现对端已断开，断线的通知还没到：拆连接跑完，断线 System 以用户身份跑，Connection 行删掉
    """
    user_id = next(_user_ids)
    before = await _connection_rows(mod_runtime)
    client, task = await _connect(mod_runtime)
    assert await client.call("login", user_id) == ["rsp", {"id": user_id}]
    conn = client.conn
    conn.wire.broken = True
    conn.unsent_replies += queued  # 前面还有没写出去的，这条就得排队，由发送循环发
    client.send(["rpc", "report_ctx_timestamp"])
    await _finished(task, 5)
    assert conn.close_code is None
    await _wait_rows(mod_runtime, before)
    assert await _disconnect_count(mod_runtime, user_id) == 1


async def test_cleanup_is_prompt_when_queue_full_and_send_stuck(
    monkeypatch, mod_runtime
):
    """
    对端不读数据，发送循环卡在 send 上；接收协程这时出错结束，队列满着，PUSH_CLOSE 塞不进去。
    以前只等发送循环：aiohttp 上没有框架来取消连接协程，要等 fail 的 abort 兜底把卡住的 send
    叫醒才能拆连接，还会多一条发送异常。现在收发任意一边结束就拆，远早于 abort 兜底
    """
    monkeypatch.setattr(websocket_server, "PUSH_QUEUE_SIZE", 2)
    client, task = await _connect(mod_runtime)
    client.conn.wire.stuck = True
    # 第一条的回复当场写出、堵住了，第二条的被发送循环取走、卡在 send 上，后两条的把队列塞满
    for _ in range(4):
        client.send(["rpc", "report_ctx_timestamp"])
    client.conn.client_send_raw("not binary")  # 接收协程以 CLOSE_REJECTED 结束
    await _finished(task, ABORT_DELAY / 2)
    assert client.conn.close_code == connection.CLOSE_REJECTED


async def test_framework_cancel_stops_both_sides_before_unsubscribe(
    monkeypatch, mod_runtime
):
    """
    框架取消连接协程（断线、关服时取消 handler）时，照常拆完连接，取消不往外抛。asyncio.wait 被取消
    时不会取消它在等的收发协程，清理要先把这两个停下来，再退订、删行
    """
    from hetu.data.sub import SubscriptionBroker

    running_at_close: list[list[str]] = []
    close = SubscriptionBroker.close

    async def spying_close(self):
        names = {f"client_handler:{conn_id}", f"ws_send:{conn_id}"}
        running_at_close.append(
            [t.get_name() for t in asyncio.all_tasks() if t.get_name() in names]
        )
        await close(self)

    monkeypatch.setattr(SubscriptionBroker, "close", spying_close)
    user_id = next(_user_ids)
    before = await _connection_rows(mod_runtime)
    client, task = await _connect(mod_runtime)
    conn_id = client.conn.conn_id
    assert await client.call("login", user_id) == ["rsp", {"id": user_id}]
    task.cancel()
    await _finished(task, 5)
    assert task.cancelling() == 0  # 吞掉的取消请求已经撤销
    assert running_at_close == [[]]
    await _wait_rows(mod_runtime, before)
    assert await _disconnect_count(mod_runtime, user_id) == 1


def _stall_first_commit(monkeypatch, *, applied: bool) -> asyncio.Event:
    """
    下一次提交（登录的那次）卡住，直到被取消：applied 为真时提交已经执行、回复还没收到，为假时还没发出去。返回
    卡住时置位的事件
    """
    from hetu.data.backend.session import Session

    commit = Session.commit
    stalled = asyncio.Event()

    async def stall_once(self):
        if stalled.is_set():
            return await commit(self)
        if applied:
            await commit(self)
        stalled.set()
        await asyncio.Event().wait()  # 卡在这里，直到被取消

    monkeypatch.setattr(Session, "commit", stall_once)
    return stalled


def _spy_disconnect_callers(monkeypatch) -> list[int]:
    """记下拆连接时断线 System 以谁的身份跑（ctx.caller），照常调原来的"""
    callers: list[int] = []
    call = websocket_server._call_disconnect_system

    async def spy(system_caller, context, endpoint_executor):
        await call(system_caller, context, endpoint_executor)
        callers.append(context.caller)

    monkeypatch.setattr(websocket_server, "_call_disconnect_system", spy)
    return callers


@pytest.mark.parametrize("applied", [True, False], ids=["applied", "not_applied"])
async def test_cancel_during_login_commit_cleans_up(applied, monkeypatch, mod_runtime):
    """
    登录的提交发出去之后、回复回来之前，连接协程被取消（客户端登录完立刻断开，框架取消 handler）：提交可能已经
    执行。ctx.caller 还是 0，断线 System 以匿名身份跑；拆连接按行的状态（可能已落库）去删，已经插入的删掉，没插入的
    重试窗口过后算了（设计稿 2026-11-29-lazy-connection-row §3.4）
    """
    monkeypatch.setattr(connection, "replication_budget", lambda: 0.01)
    callers = _spy_disconnect_callers(monkeypatch)
    before = await _connection_rows(mod_runtime)
    client, task = await _connect(mod_runtime)
    stalled = _stall_first_commit(monkeypatch, applied=applied)
    client.send(["rpc", "login", 299301])
    await asyncio.wait_for(stalled.wait(), 5)
    if applied:
        await _wait_rows(mod_runtime, before + 1)  # 行已经提交（副本上也看得到了）
    # 收发期间被取消：照常拆完再返回，取消不往外抛
    task.cancel()
    await _finished(task, 5)
    await _wait_rows(mod_runtime, before)
    assert callers == [0]


# ==== 关服排空（第 4b 步）====


async def _wait_for(predicate, timeout: float = 5) -> None:
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.01)


async def _received_until_closed(client: FakeClient, timeout: float = 5) -> list[Any]:
    """收客户端这边的消息，直到连接被服务端关掉"""
    received: list[Any] = []
    async with asyncio.timeout(timeout):
        while not (client.conn.client_closed and client.conn.client_inbox.empty()):
            try:
                received.append(await client.recv(timeout=0.05))
            except TimeoutError:
                pass
    return received


async def test_drain_idle_connection_closes_with_going_away(mod_runtime):
    """排空时空闲的连接：正在等的 recv 醒来，马上以 1001 断开，照常拆完（断线 System 以用户身份跑）"""
    user_id = next(_user_ids)
    before = await _connection_rows(mod_runtime)
    client, task = await _connect(mod_runtime)
    assert await client.call("login", user_id) == ["rsp", {"id": user_id}]
    client.conn.stop_receiving()
    await _finished(task, 2)
    assert client.conn.close_code == connection.CLOSE_GOING_AWAY
    await _wait_rows(mod_runtime, before)
    assert await _disconnect_count(mod_runtime, user_id) == 1


async def test_drain_finishes_inflight_rpc_and_skips_unread(add_endpoint, mod_runtime):
    """
    排空时正在执行的 RPC 照常执行完、回复发出去，再以 1001 断开；排在后面、还没读的消息不执行（客户端
    重连后重发也不会重复执行）
    """
    calls: list[Any] = []
    entered, release = asyncio.Event(), asyncio.Event()

    async def gated_echo(ctx, value):
        calls.append(value)
        if not entered.is_set():
            entered.set()
            await release.wait()
        return ResponseToClient(value)

    add_endpoint(gated_echo)
    client, task = await _connect(mod_runtime)
    # 慢链路：回复还在发的时候接收协程就已经停下了，不能这时就拆连接（发送协程会被取消，回复就丢了）
    client.conn.wire.delay = 0.2
    client.send(["rpc", "gated_echo", ["first"]])
    client.send(["rpc", "gated_echo", ["second"]])
    async with asyncio.timeout(5):
        await entered.wait()
    client.conn.stop_receiving()
    release.set()
    assert await _received_until_closed(client) == [["rsp", ["first"]]]
    await _finished(task, 5)
    assert client.conn.close_code == connection.CLOSE_GOING_AWAY
    assert calls == [["first"]]


async def test_drain_with_full_queue_keeps_all_replies(
    monkeypatch, add_endpoint, mod_runtime
):
    """
    排空时队列是满的（链路慢）：PUSH_DRAINED 也要等着塞进去，不能丢。丢了的话接收协程带着异常退出、
    连接直接拆掉，已经执行的调用的回复就都发不出去了
    """
    monkeypatch.setattr(websocket_server, "PUSH_QUEUE_SIZE", 2)
    calls: list[Any] = []

    async def counting_echo(ctx, value):
        calls.append(value)
        return ResponseToClient(value)

    add_endpoint(counting_echo)
    client, task = await _connect(mod_runtime)
    client.conn.wire.delay = 0.2
    for i in range(6):
        client.send(["rpc", "counting_echo", [i]])
    # 第一条当场写出，第二条卡在 send 上，再两条把队列塞满，接收协程卡在塞第五条的回复上
    await _wait_for(lambda: len(calls) >= 5)
    client.conn.stop_receiving()
    received = await _received_until_closed(client, timeout=10)
    await _finished(task, 5)
    assert len(calls) >= 5
    assert received == [["rsp", c] for c in calls]
    assert client.conn.close_code == connection.CLOSE_GOING_AWAY


async def test_drain_waits_for_pending_subscription_reply(monkeypatch, mod_runtime):
    """排空时在后台等着的订阅照常做完，订阅的回复发出去之后才以 1001 断开"""
    from hetu.data import sub as sub_module

    reading, release = asyncio.Event(), asyncio.Event()
    real_read = sub_module.read_whole_table_

    async def gated_read(*args, **kwargs):
        reading.set()
        await release.wait()
        return await real_read(*args, **kwargs)

    monkeypatch.setattr(sub_module, "read_whole_table_", gated_read)
    client, task = await _connect(mod_runtime)
    client.send(["sub", "PublicNames", "table"])
    async with asyncio.timeout(5):
        await reading.wait()
    client.conn.stop_receiving()
    await asyncio.sleep(0.1)
    assert not task.done()  # 在等订阅
    release.set()
    received = await _received_until_closed(client)
    await _finished(task, 5)
    assert [msg[0] for msg in received] == ["sub"]
    assert client.conn.close_code == connection.CLOSE_GOING_AWAY


async def test_drain_before_handshake_ends_quietly(mod_runtime):
    """握手之前就开始排空：安静地结束，不落 Connection 行（断开由适配层收尾）"""
    before = await _connection_rows(mod_runtime)
    conn = MemoryConnection()
    conn.stop_receiving()
    await _finished(_serve(mod_runtime, conn), 2)
    assert await _connection_rows(mod_runtime) == before


async def test_drain_fallback_unblocks_stuck_sender(mod_runtime):
    """
    排空时发送卡住（对端不读数据）：serve_connection 一直等发送那一边。适配层的兜底（fail 再取消收发
    协程，见 AiohttpServer.stop）照样能把它收掉，Connection 行删掉
    """
    before = await _connection_rows(mod_runtime)
    client, task = await _connect(mod_runtime)
    client.conn.wire.stuck = True
    client.send(["rpc", "report_ctx_timestamp"])  # 回复卡在发送上
    # 等回复真的卡在 send 上再排空。以前 sleep 0.1 秒，CI 上服务端握手之后落库 Connection 行慢，
    # 还没读到这条 RPC 就排空了（排在 inbox 里没读的不执行），连接直接以 1001 拆掉
    await asyncio.wait_for(client.conn.wire.blocked.wait(), 10)
    client.conn.stop_receiving()
    await asyncio.sleep(0.3)
    assert not task.done()
    client.conn.fail(connection.CLOSE_GOING_AWAY, "")
    await mod_runtime.tasks.cancel_all(2)
    await _finished(task, 2)
    await _wait_rows(mod_runtime, before)


async def test_protocol_error_is_logged(mod_runtime, caplog):
    """连接上的协议错误（帧格式错、消息超长等）要打出来；对端正常掉线不打"""
    caplog.set_level(logging.INFO, logger="HeTu.root")

    def logged() -> list[logging.LogRecord]:
        return [
            r
            for r in caplog.records
            if r.name == "HeTu.root" and "WS协议异常" in r.getMessage()
        ]

    client, task = await _connect(mod_runtime)
    client.conn.wire.feed(b"\xf0\x00")  # 保留位不是 0
    await _finished(task, 5)
    assert client.conn.client_close_frame == (1002, "")
    records = logged()
    assert len(records) == 1
    assert records[0].exc_info is not None
    assert isinstance(records[0].exc_info[1], ProtocolError)

    caplog.clear()
    client, task = await _connect(mod_runtime)
    client.conn.disconnect()
    await _finished(task, 5)
    assert logged() == []


async def test_motd_is_sent_as_text(mod_runtime):
    """motd 回一条明文文本帧（不走流水线），之后连接照常可用"""
    import hetu

    client, task = await _connect(mod_runtime)
    client.send(["motd"])
    assert await client.conn.client_recv_raw() == (
        f"👋 Welcome to HeTu Database! v{hetu.__version__}"
    )
    assert await client.call("echo_response", ["after motd"]) == ["rsp", ["after motd"]]
    client.conn.disconnect()
    await _finished(task, 5)


# ==== 按 IP 限短连接：断开时扣不扣（设计稿 2026-11-29-flood-limits §4.3）====


@pytest.fixture
def limiter(monkeypatch, mod_runtime) -> ShortConnectionLimiter:
    """本用例自己的限制器：每个 IP 2 次额度、每 300 秒补回 1 次，活不到 60 秒算短连接"""
    lim = ShortConnectionLimiter([[2, 600]], 60)
    monkeypatch.setattr(mod_runtime, "short_connections", lim)
    return lim


def _charges(lim: ShortConnectionLimiter, ip: str) -> int:
    """这个 IP 被扣了几次（额度 2 次，扣到 0 为止，所以最多数到 2）"""
    if ip not in lim:
        return 0
    return 1 if lim.retry_after(ip) == 0 else 2


async def test_short_connection_closed_by_peer_is_charged(limiter, mod_runtime):
    conn = MemoryConnection(client_ip="10.7.0.1")
    task = _serve(mod_runtime, conn)
    await FakeClient(conn).handshake()
    conn.disconnect()
    await _finished(task, 5)
    assert conn.close_code is None
    assert _charges(limiter, "10.7.0.1") == 1


async def test_rejected_connection_is_charged(monkeypatch, limiter, mod_runtime):
    """客户端越界被断开（握手超时，4002）：扣"""
    monkeypatch.setattr(websocket_server, "HANDSHAKE_TIMEOUT", 0.05)
    conn = MemoryConnection(client_ip="10.7.0.2")
    await _finished(_serve(mod_runtime, conn), 5)
    assert conn.close_code == connection.CLOSE_REJECTED
    assert _charges(limiter, "10.7.0.2") == 1


async def test_init_failure_is_not_charged(monkeypatch, limiter, mod_runtime):
    """
    连接建立之前服务器自己出错（初始化失败，以 1011 断开）：不扣，否则服务端出故障时玩家的出口 IP 都会被挡住
    """

    class BrokenBroker:
        def __init__(self, *args, **kwargs):
            raise RuntimeError("broker boom")

    monkeypatch.setattr(websocket_server, "SubscriptionBroker", BrokenBroker)
    conn = MemoryConnection(client_ip="10.7.0.3")
    task = _serve(mod_runtime, conn)
    await FakeClient(conn).handshake()
    await _finished(task, 5)
    assert conn.close_code == connection.CLOSE_INTERNAL_ERROR
    assert _charges(limiter, "10.7.0.3") == 0


@pytest.mark.parametrize(
    ("label", "message", "code"),
    [
        # 报文格式错：按非法封包以 4002 断开
        ("Endpoint 名不是字符串", ["rpc", []], connection.CLOSE_REJECTED),
        # System 抛异常（这里是参数类型不对）：按服务端出错以 1011 断开
        (
            "System 的参数类型不对",
            ["rpc", "login", {"x": 1}],
            connection.CLOSE_INTERNAL_ERROR,
        ),
    ],
)
async def test_client_triggered_close_during_session_is_charged(
    limiter, mod_runtime, label, message, code
):
    """
    会话中途客户端发一条消息就能要到的断开都照扣，包括 1011：System 抛异常就是 1011，按码豁免的话，每条连接用完
    额度就发一条，限制就失效了
    """
    ip = "10.7.0.7"
    for _ in range(2):
        conn = MemoryConnection(client_ip=ip)
        task = _serve(mod_runtime, conn)
        client = FakeClient(conn)
        await client.handshake()
        client.send(message)
        await _finished(task, 5)
        assert conn.close_code == code, label
    assert _charges(limiter, ip) == 2, label


async def test_unexpected_exception_is_not_charged(monkeypatch, limiter, mod_runtime):
    """serve_connection 抛出意外的异常是服务器的问题（适配层随后以 1011 断开）：不扣，异常照常往外抛"""

    class BrokenCaller:
        def __init__(self, *args, **kwargs):
            raise RuntimeError("caller boom")

    monkeypatch.setattr(websocket_server, "SystemCaller", BrokenCaller)
    conn = MemoryConnection(client_ip="10.7.0.8")
    task = _serve(mod_runtime, conn)
    await FakeClient(conn).handshake()
    done, _pending = await asyncio.wait({task}, timeout=5)
    assert done
    assert isinstance(task.exception(), RuntimeError)
    assert _charges(limiter, "10.7.0.8") == 0


async def test_drain_before_handshake_is_not_charged(limiter, mod_runtime):
    """握手之前就开始排空（关服）：不扣"""
    conn = MemoryConnection(client_ip="10.7.0.9")
    conn.stop_receiving()
    await _finished(_serve(mod_runtime, conn), 2)
    assert conn.close_code is None
    assert _charges(limiter, "10.7.0.9") == 0


async def test_drained_connection_is_not_charged(limiter, mod_runtime):
    """关服排空断开（1001）：不扣"""
    conn = MemoryConnection(client_ip="10.7.0.4")
    task = _serve(mod_runtime, conn)
    await FakeClient(conn).handshake()
    conn.stop_receiving()
    await _finished(task, 5)
    assert conn.close_code == connection.CLOSE_GOING_AWAY
    assert _charges(limiter, "10.7.0.4") == 0


async def test_each_connection_gets_its_own_limit_lists(monkeypatch, mod_runtime):
    """
    每个连接拿一份自己的收发档位列表：elevate 换档、System 里就地改都只影响本连接。以前直接把配置里的列表对象
    给了每个连接，System 就地改会改到所有连接
    """
    from hetu.system.context import SystemContext

    contexts: list[SystemContext] = []

    class SpyContext(SystemContext):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            contexts.append(self)

    monkeypatch.setattr(websocket_server, "SystemContext", SpyContext)
    monkeypatch.setitem(mod_runtime.config, "CLIENT_SEND_LIMITS", [[10, 1], [300, 300]])
    monkeypatch.setitem(mod_runtime.config, "SERVER_SEND_LIMITS", [[20, 1]])
    tasks = []
    for _ in range(2):
        client, task = await _connect(mod_runtime)
        assert await client.call("report_ctx_timestamp") == ["rsp", "ok"]
        tasks.append((client, task))
    first, second = contexts
    assert first.client_limits == second.client_limits == [[10, 1], [300, 300]]
    assert first.server_limits == [[20, 1]]
    # 就地改一个连接的，别的连接、配置里那一份都不变
    first.client_limits[0][0] = 99
    first.server_limits[0][0] = 99
    assert second.client_limits == [[10, 1], [300, 300]]
    assert mod_runtime.config["CLIENT_SEND_LIMITS"] == [[10, 1], [300, 300]]
    assert mod_runtime.config["SERVER_SEND_LIMITS"] == [[20, 1]]
    for client, task in tasks:
        client.conn.disconnect()
        await _finished(task, 5)


async def test_long_lived_connection_is_not_charged(limiter, mod_runtime):
    limiter.short_seconds = 0.1
    conn = MemoryConnection(client_ip="10.7.0.6")
    task = _serve(mod_runtime, conn)
    await FakeClient(conn).handshake()
    await asyncio.sleep(0.2)
    conn.disconnect()
    await _finished(task, 5)
    assert _charges(limiter, "10.7.0.6") == 0


async def test_rpcs_sync_waits_for_throttled_pushes(monkeypatch, mod_runtime):
    """
    rpcs 的 sync 照旧排在它等的推送后面，推送在等额度时 sync 跟着等：别的连接改了 A、A 的推送在等额度时，本连接
    rpcs 改 B。先回 rsp，A、B 的推送都发出之后才发 sync
    """
    monkeypatch.setitem(mod_runtime.config, "SERVER_SEND_LIMITS", [[1, 0.5]])
    a_owner, b_owner = 880005, 880006
    writer = await _connect(mod_runtime)
    await writer[0].call("set_public_name", a_owner, "a0")
    await writer[0].call("set_public_name", b_owner, "b0")
    reader = await _connect(mod_runtime)
    a_id = await _watch_name(reader[0], a_owner)
    b_id = await _watch_name(reader[0], b_owner)
    frames = _Frames(reader[0])
    try:
        await writer[0].call("set_public_name", a_owner, "a1")
        await frames.until_name(a_id, "a1")  # 用掉唯一的令牌
        await writer[0].call("set_public_name", a_owner, "a2")
        await asyncio.sleep(0.3)  # A 的这次推送交到待发区，在等额度
        reader[0].send(["rpcs", 7, "set_public_name", b_owner, "b1"])
        async with asyncio.timeout(5):
            while ["sync", 7] not in [f for _t, f in frames.items]:
                await asyncio.sleep(0.01)
        received = [f for _t, f in frames.items]
        sync_at = received.index(["sync", 7])

        def pushed_at(sub_id: str, name: str) -> int:
            return next(
                i
                for i, f in enumerate(received)
                if f[:2] == ["updt", sub_id] and _pushed_name(f) == name
            )

        assert received.index(["rsp", "ok"]) < sync_at
        assert pushed_at(a_id, "a2") < sync_at
        assert pushed_at(b_id, "b1") < sync_at
        assert not reader[1].done(), "连接被断开了"
    finally:
        await frames.stop()
        await _close_all(writer, reader)
