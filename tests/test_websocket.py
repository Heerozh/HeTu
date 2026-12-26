import asyncio
import contextlib
import gc
import itertools
import logging
import math
import os
import time
import warnings
from collections.abc import Iterable
from typing import Any, Callable, cast

import pytest
from fixtures.server_harness import ServerHarness, routine_timeout_for
from websockets.exceptions import ConnectionClosedError, ConnectionClosedOK

import hetu
from hetu import webext
from hetu.data import sub as sub_module
from hetu.endpoint import connection
from hetu.endpoint.definer import EndpointDefines
from hetu.safelogging.default import DEFAULT_LOGGING_CONFIG
from hetu.server import websocket as websocket_server
from hetu.server.runtime import setup_message_pipeline
from hetu.system import SystemClusters

logger = logging.getLogger("HeTu.root")
logger.setLevel(logging.DEBUG)
assert logging.lastResort
logging.lastResort.setLevel(logging.DEBUG)


@pytest.fixture
def ws_redis_url(ses_redis_service) -> str:
    """test_server 用的 Redis 地址（master）"""
    return ses_redis_service[0]


@pytest.fixture
def test_server(request, ws_redis_url):
    SystemClusters()._clear()
    EndpointDefines()._clear()
    # webext 注册表按 模块名.函数名 记路由：别的测试 `import app` 过之后再以 HeTuApp 之名 exec
    # 同一个文件，同一 uri 就会登记两条，挂到 aiohttp 上时两条挨着加，撞"method GET is already
    # registered"，开服失败。先清掉
    webext.clear()

    app_file = os.path.join(os.path.dirname(__file__), "app.py")
    logging_cfg = DEFAULT_LOGGING_CONFIG
    logging_cfg["loggers"]["HeTu.replay"]["level"] = logging.DEBUG
    harness = ServerHarness(
        {
            "APP_FILE": app_file,
            "NAMESPACE": "pytest",
            "INSTANCES": ["pytest_1"],
            "LISTEN": "0.0.0.0:874",
            "PACKET_LAYERS": [
                {"type": "jsonb"},
                {"type": "zlib"},
                {"type": "crypto"},
            ],
            "BACKENDS": {
                "Redis": {
                    "type": "Redis",
                    "master": ws_redis_url,
                }
            },
            "CLIENT_SEND_LIMITS": [[10, 1], [27, 5], [100, 50], [300, 300]],
            "MAX_TABLE_SUBSCRIPTION": 1,
            "LOGGING": logging_cfg,
            "DEBUG": False,
            "WORKER_NUM": 4,
        },
        routine_timeout_for(request.node),
    )

    yield harness

    webext.clear()


def test_websocket_started(test_server):
    # 测试服务器是否正常启动
    # 这行future出现异常是正常的，因为下面的请求很快就关闭了
    response = test_server.get("/")
    assert "Powered by HeTu" in response.text
    assert response.status == 200
    # 因为上面get("/")会启动future线程，也因此启动了redis，所以要切换下connection_pool
    # app.ctx.default_backend.reset_connection_pool() 优化了process，不再需要


def test_custom_http_route(test_server):
    # app.py里用@hetu.define_route注册的普通HTTP端点应该能正常提供服务
    response = test_server.get("/webext-test/abc.zip")
    assert response.status == 200
    assert response.text == "downloaded abc.zip"


# harness 的语义（见 fixtures/server_harness.py 模块说明）。第 2 条（routine 跑在服务的事件循环里、
# 后台任务起来之后）和第 4 条（先关客户端再停服）由下面依赖它们的用例守住，比如
# test_lease_lost_in_single_process_stops_with_failure_code、
# test_shutdown_waits_for_connection_cleanup


@pytest.mark.timeout(20)
def test_harness_reraises_routine_error(test_server):
    """routine 里的异常等服务停下之后原样抛给测试，不包成别的类型"""

    class RoutineError(Exception):
        pass

    async def routine(connect):
        await connect()
        raise RoutineError("raised in routine")

    with pytest.raises(RoutineError, match="raised in routine"):
        test_server.websocket("/hetu/pytest_1", mimic=routine)


@pytest.mark.timeout(20)
def test_harness_swallows_connection_closed_ok(test_server):
    """routine 里客户端正常关闭后再收，抛出的 ConnectionClosedOK 被吞掉，不算测试失败"""

    async def routine(connect):
        client = await connect()
        await client.close()
        await client.recv()

    test_server.websocket("/hetu/pytest_1", mimic=routine)


@pytest.mark.timeout(30)
def test_harness_each_call_restarts_server(test_server):
    """每次调用都完整起停一次服务：每次一个新的 runtime（连接表因此按服务实例隔离），启动钩子
    每次都重新跑，拿到的是新租约"""
    runtimes = []
    leases = []

    async def routine(connect):
        runtimes.append(test_server.runtime)
        leases.append(test_server.runtime.snowflake_lease)
        await connect()

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert len(runtimes) == 2
    assert runtimes[0] is not runtimes[1]
    assert leases[0] is not leases[1]


@pytest.mark.timeout(20)
def test_websocket_call_system(test_server):
    # 测试call和结果
    async def normal_routine(connect):
        client1 = await connect()
        await client1.send(["rpc", "login", 1])
        await client1.recv()

        await client1.send(["sub", "RLSComp", "range", "owner", 1, 999])
        await client1.send(["sub", "IndexComp1", "range", "owner", 1, 999])
        await client1.recv()
        await client1.recv()

        await client1.send(["rpc", "add_rls_comp_value", 1])
        await client1.recv()  # 首次sub这里会卡至少0.5s等待连接
        await client1.recv()

        await client1.send(["rpc", "login", 2])  # 测试重复登录应该无效
        await client1.recv()

        # 正式开始接受sub消息
        await client1.send(["rpc", "add_rls_comp_value", 1])
        await client1.recv()
        await client1.recv()

        # 模拟其他用户修改了用户1订阅的数据
        client2 = await connect()
        await client2.send(["rpc", "login", 2])
        # 这个是rls数据，client1不会收到
        await client2.send(["rpc", "add_rls_comp_value", 9])
        # 这个client1应该收到
        await client2.send(["rpc", "create_row", 2, 9.1, "1"])
        await asyncio.sleep(0.1)

        await client1.recv()  # 因为客户端2并没订阅，测试用户1是否收到

    response1 = test_server.websocket("/hetu/pytest_1", mimic=normal_routine)
    # print(response1.client_received)
    # 测试add_rls_comp_value调用了2次
    id1 = next(iter(response1.client_received[4][2].keys()))
    assert response1.client_received[4][2][id1] == {
        "id": int(id1),
        "owner": 1,
        "value": 101,
    }
    assert response1.client_received[7][2][id1] == {
        "id": int(id1),
        "owner": 1,
        "value": 102,
    }

    # 测试收到连接2的+9.1
    id2 = next(iter(response1.client_received[8][2].keys()))
    assert response1.client_received[8][2][id2] == {
        "id": int(id2),
        "owner": 2,
        "value": 9.1,
    }


@pytest.mark.timeout(20)
def test_websocket_rpcs_sync_arrives_after_push(test_server):
    """rpcs：rsp 照常先到；这次调用引起的订阅推送都到了之后，才来 ["sync", id]"""
    owner = 9101
    frames: list = []
    before: dict = {}
    sub_ids: list = []

    async def routine(connect):
        client = await connect()
        await client.send(["rpc", "login", owner])
        await client.recv()
        await client.send(["sub", "RLSComp", "range", "owner", owner, owner])
        _, sub_id, rows = await client.recv()
        assert sub_id
        sub_ids.append(sub_id)
        before.update({row["owner"]: row["value"] for row in rows or []})
        await client.send(["rpcs", 7, "add_rls_comp_value", 1])
        async with asyncio.timeout(5):
            while not frames or frames[-1] != ["sync", 7]:
                frames.append(await client.recv())

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert frames[0] == ["rsp", "ok"]
    assert frames[-1] == ["sync", 7]
    expected = before.get(owner, 100) + 1
    pushed = [
        row["value"]
        for frame in frames[1:-1]
        if frame[0] == "updt" and frame[1] == sub_ids[0]
        for row in frame[2].values()
        if row
    ]
    assert expected in pushed, f"sync 之前没收到这次写入的推送：{frames}"


@pytest.mark.timeout(20)
def test_websocket_rpcs_without_push_still_syncs(test_server):
    """rpcs 调用没改到本连接订阅的数据：没有推送，sync 照样在约一个 interval 之后到"""
    from hetu.data.backend import MQClient

    frames: list = []
    elapsed: list[float] = []

    async def routine(connect):
        client = await connect()
        await client.send(["rpcs", 3, "echo_response", ["hi"]])
        loop = asyncio.get_running_loop()
        start = loop.time()
        async with asyncio.timeout(5):
            frames.append(await client.recv())
            frames.append(await client.recv())
        elapsed.append(loop.time() - start)

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert frames == [["rsp", ["hi"]], ["sync", 3]]
    assert elapsed[0] >= 1 / MQClient.UPDATE_FREQUENCY - 0.03


@pytest.mark.timeout(20)
def test_websocket_rpcs_sync_after_rows_enter_and_leave_range(test_server):
    """
    rpcs：行进入 / 离开范围订阅的推送也在 sync 之前到。这条路径与行内容更新不同：靠索引频道的通知
    重跑 range、批量读新行，tick 末尾订上新行的行频道之后才交付
    """
    owner = 9102
    lo, hi = 9100.0, 9200.0
    calls: list[list] = []
    sub_ids: list = []

    async def call_awaiting_push(client, sync_id, value):
        await client.send(["rpcs", sync_id, "client_index_upsert_test", owner, value])
        frames: list = []
        async with asyncio.timeout(5):
            while not frames or frames[-1] != ["sync", sync_id]:
                frames.append(await client.recv())
        calls.append(frames)

    async def routine(connect):
        client = await connect()
        await client.send(["rpc", "login", owner])
        await client.recv()
        # 这行先放在范围外
        await client.send(["rpc", "client_index_upsert_test", owner, 0.0])
        await client.recv()
        await client.send(["sub", "IndexComp1", "range", "value", lo, hi])
        _, sub_id, rows = await client.recv()
        assert sub_id
        assert all(row["owner"] != owner for row in rows or [])
        sub_ids.append(sub_id)
        await call_awaiting_push(client, 1, 9150.0)  # 进入
        await call_awaiting_push(client, 2, 0.0)  # 离开

    test_server.websocket("/hetu/pytest_1", mimic=routine)

    def pushed(frames: list) -> dict:
        assert frames[0] == ["rsp", "ok"]
        rows: dict = {}
        for frame in frames[1:-1]:
            if frame[0] == "updt" and frame[1] == sub_ids[0]:
                rows.update(frame[2])
        return rows

    entered = pushed(calls[0])
    row_ids = [rid for rid, row in entered.items() if row and row["owner"] == owner]
    assert row_ids, f"sync 之前没收到进入范围的行：{calls[0]}"
    assert entered[row_ids[0]]["value"] == 9150.0
    left = pushed(calls[1])
    assert row_ids[0] in left and left[row_ids[0]] is None, (
        f"sync 之前没收到离开范围的行：{calls[1]}"
    )


def test_websocket_kick_connect(test_server):
    # 测试踢掉别人的连接
    async def kick_routine(connect):
        client1 = await connect()
        await client1.send(["rpc", "login", 1])
        await client1.recv()
        await client1.send(["rpc", "add_rls_comp_value", 1])
        await client1.recv()

        client2 = await connect()
        await client2.send(["rpc", "login", 1])
        await client2.recv()
        await client2.send(["rpc", "add_rls_comp_value", 2])
        await client2.recv()

        # client2 顶掉了 client1：服务器收到顶号通知后，隔约一个复制延迟预算在副本上核实了就主动断开
        # client1，不用等它再调一次 system。副本落后时要多等几档，等到连接真的关掉
        await asyncio.wait_for(client1.wait_closed(), 5)

        # 测试踢出成功
        with pytest.raises(ConnectionClosedError):
            await client1.send(["rpc", "add_rls_comp_value", 4])

    response1 = test_server.websocket("/hetu/pytest_1", mimic=kick_routine)
    # 用来确定最后一行执行到了，不然在中途报错会被webserver catch跳过，导致test通过
    assert response1.client_sent[-1] == [
        "rpc",
        "add_rls_comp_value",
        4,
    ], "最后一行没执行到"


def test_websocket_kick_without_rpc_after_login(test_server):
    """登录后一次 RPC 都不再调（只挂着订阅）的连接被顶号，也要靠通知主动断开；断开前先发带原因的
    close（4001 kicked），客户端据此提示"账号在别处登录" """
    result = {}

    async def kick_routine(connect):
        client1 = await connect()
        await client1.send(["rpc", "login", 1])
        await client1.recv()

        client2 = await connect()
        await client2.send(["rpc", "login", 1])
        await client2.recv()

        # client1 没有任何后续调用，只能靠后台的顶号核查把它断开（登录后那组，或者 owner 索引值频道的通知起的
        # 那组；只靠通知的情况见 test_ws_serve 的 test_kick_after_post_login_rechecks_found_by_notification）
        with pytest.raises((ConnectionClosedError, ConnectionClosedOK)) as exc_info:
            async with asyncio.timeout(3):
                await client1.recv()
        result["close"] = exc_info.value.rcvd
        await client2.send(["rpc", "add_rls_comp_value", 2])
        await client2.recv()

    response = test_server.websocket("/hetu/pytest_1", mimic=kick_routine)
    assert response.client_sent[-1] == ["rpc", "add_rls_comp_value", 2], (
        "最后一行没执行到"
    )
    close = result["close"]
    assert close is not None and (close.code, close.reason) == (4001, "kicked"), close


def test_websocket_kick_found_on_rpc_sends_close_code(monkeypatch, test_server):
    """通知没把被顶号的连接断开（通知丢了）时，它下次 RPC 核查到被顶号，也一样先发带原因的 close"""
    from hetu.endpoint.connection import ConnectionAliveChecker

    async def never_kicked(self, ctx):
        return False

    # 通知触发的主动核查永远查不到顶号，只剩 RPC 路径
    monkeypatch.setattr(ConnectionAliveChecker, "kicked", never_kicked)
    result = {}

    async def kick_routine(connect):
        client1 = await connect()
        await client1.send(["rpc", "login", 1])
        await client1.recv()

        client2 = await connect()
        await client2.send(["rpc", "login", 1])
        await client2.recv()

        # 登录后的首个调用必核一次（ConnectionAliveChecker._dirty 初值），不依赖通知的时机
        await client1.send(["rpc", "add_rls_comp_value", 1])
        with pytest.raises((ConnectionClosedError, ConnectionClosedOK)) as exc_info:
            async with asyncio.timeout(3):
                await client1.recv()
        result["close"] = exc_info.value.rcvd

    test_server.websocket("/hetu/pytest_1", mimic=kick_routine)
    close = result["close"]
    assert close is not None and (close.code, close.reason) == (4001, "kicked"), close


async def test_rpc_kicked_disconnects_even_in_debug():
    """被顶号不是请求出错：debug 模式也不发 err 帧留着连接，交给 client_handler 带 close 码断开"""
    from hetu.server.receiver import rpc

    class KickedExecutor:
        kicked = True

        async def execute(self, endpoint, *args):
            return False, None

    push_queue: asyncio.Queue = asyncio.Queue()
    code = await rpc(["rpc", "login", 1], cast(Any, KickedExecutor()), push_queue, 1)
    assert code == connection.CLOSE_KICKED
    assert push_queue.empty()


# ==== rpcs：等推送的调用（设计稿 docs/superpowers/specs/2026-10-10-rpcs-sync-design.md）====


class _RpcExecutor:
    """rpc() / rpcs() 用的执行器替身：返回给定的结果，记下调用"""

    def __init__(self, result: tuple, kicked: bool = False):
        self.result = result
        self.kicked = kicked
        self.calls: list = []

    async def execute(self, endpoint, *args):
        self.calls.append((endpoint, args))
        return self.result


class _SyncBroker:
    """rpcs() 用的门面替身：记下 sync_ 的 id，以及那时 push_queue 里已排着几条回复"""

    def __init__(self, queue: asyncio.Queue):
        self.queue = queue
        self.synced: list[tuple[int, int]] = []

    def sync_(self, sync_id: int) -> None:
        self.synced.append((sync_id, self.queue.qsize()))


async def test_rpcs_syncs_after_the_rsp_is_queued():
    """rpcs 照 rpc 执行、照常回 rsp；rsp 入队之后才起栅栏"""
    from hetu.server.receiver import rpcs

    queue: asyncio.Queue = asyncio.Queue()
    broker = _SyncBroker(queue)
    executor = _RpcExecutor((True, None))
    code = await rpcs(
        ["rpcs", 7, "buy", 1, 2], cast(Any, executor), cast(Any, broker), queue
    )
    assert code is None
    assert executor.calls == [("buy", (1, 2))]
    assert queue.get_nowait() == ["rsp", "ok"]
    assert broker.synced == [(7, 1)]


async def test_rpcs_response_to_client_also_syncs():
    from hetu.endpoint.response import ResponseToClient
    from hetu.server.receiver import rpcs

    queue: asyncio.Queue = asyncio.Queue()
    broker = _SyncBroker(queue)
    executor = _RpcExecutor((True, ResponseToClient({"gold": 5})))
    code = await rpcs(["rpcs", 3, "buy"], cast(Any, executor), cast(Any, broker), queue)
    assert code is None
    assert queue.get_nowait() == ["rsp", {"gold": 5}]
    assert broker.synced == [(3, 1)]


@pytest.mark.parametrize(
    ("result", "debug", "close_code", "frame"),
    [
        # 守卫软拒绝：没有提交，回 rej、连接保持
        ((True, "reject"), 0, None, ["rej", "buy", "RATE_LIMITED"]),
        # debug 模式执行失败：回 err、连接保持
        ((False, "boom"), 1, None, ["err", "buy", "boom"]),
        # release 模式非法调用：断开连接
        ((False, None), 0, connection.CLOSE_REJECTED, None),
        # release 模式执行抛异常：断开连接
        ((False, "boom"), 0, connection.CLOSE_INTERNAL_ERROR, None),
    ],
)
async def test_rpcs_no_sync_without_rsp(result, debug, close_code, frame):
    """只在回了 rsp 时才起栅栏：rej / err / 断开都不发 sync"""
    from hetu.endpoint.response import RejectResponse
    from hetu.server.receiver import rpcs

    if result[1] == "reject":
        result = (True, RejectResponse("RATE_LIMITED"))
    queue: asyncio.Queue = asyncio.Queue()
    broker = _SyncBroker(queue)
    ok = await rpcs(
        ["rpcs", 5, "buy"],
        cast(Any, _RpcExecutor(result)),
        cast(Any, broker),
        queue,
        debug,
    )
    assert ok == close_code
    assert (queue.get_nowait() if frame else None) == frame
    assert queue.empty()
    assert broker.synced == []


async def test_rpcs_kicked_disconnects_without_sync():
    from hetu.server.receiver import rpcs

    queue: asyncio.Queue = asyncio.Queue()
    broker = _SyncBroker(queue)
    executor = _RpcExecutor((False, None), kicked=True)
    code = await rpcs(
        ["rpcs", 5, "login", 1], cast(Any, executor), cast(Any, broker), queue, 1
    )
    assert code == connection.CLOSE_KICKED
    assert queue.empty()
    assert broker.synced == []


@pytest.mark.parametrize(
    "data",
    [
        ["rpcs", 7],  # 缺 endpoint
        ["rpcs", "7", "buy"],
        ["rpcs", True, "buy"],
        ["rpcs", 7.0, "buy"],
        ["rpcs", -1, "buy"],
        ["rpcs", 2**31, "buy"],
        ["rpcs", None, "buy"],
    ],
)
async def test_rpcs_rejects_bad_sync_id(data):
    """sync_id 不是 0..2^31-1 的整数（bool 不算）、消息太短：同别的格式错误，抛错让连接断开"""
    from hetu.server.receiver import rpcs

    queue: asyncio.Queue = asyncio.Queue()
    broker = _SyncBroker(queue)
    executor = _RpcExecutor((True, None))
    with pytest.raises(ValueError, match="rpcs"):
        await rpcs(data, cast(Any, executor), cast(Any, broker), queue)
    assert executor.calls == []
    assert queue.empty()
    assert broker.synced == []


async def test_rpcs_accepts_sync_id_bounds():
    from hetu.server.receiver import rpcs

    queue: asyncio.Queue = asyncio.Queue()
    broker = _SyncBroker(queue)
    for sync_id in (0, 2**31 - 1):
        code = await rpcs(
            ["rpcs", sync_id, "buy"],
            cast(Any, _RpcExecutor((True, None))),
            cast(Any, broker),
            queue,
        )
        assert code is None
    assert [sync_id for sync_id, _queued in broker.synced] == [0, 2**31 - 1]


@pytest.mark.timeout(60)
def test_websocket_normal_logout_no_spurious_kick_log(test_server, caplog):
    """已登录连接正常断开：拆连接时自己删了 Connection 行，删行的通知不能被当成"被顶号"记日志"""
    user_id = 199993
    caplog.set_level(logging.INFO, logger="HeTu.root")

    async def routine(connect):
        for _ in range(3):
            client1 = await connect()
            await client1.send(["rpc", "login", user_id])
            await client1.recv()
            await client1.send(["rpc", "add_rls_comp_value", 1])
            await client1.recv()
            await client1.close()

            client2 = await connect()
            for _ in range(
                40
            ):  # 等服务端把这条连接拆完（断线 System 跑过就说明拆到那一步了）
                await client2.send(["rpc", "get_disconnect_count", user_id])
                message = await client2.recv()
                if message[1] >= 1:
                    break
                await asyncio.sleep(0.05)
            await client2.close()
            await asyncio.sleep(0.2)  # 留时间给删行之后可能冒出来的假顶号核查

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    kicked = [r.getMessage() for r in caplog.records if "已被顶号" in r.getMessage()]
    assert kicked == [], f"正常断开被记成了顶号：{kicked}"


@pytest.mark.timeout(20)
def test_websocket_disconnect_system_called(test_server):
    user_id = 199991

    async def disconnect_routine(connect):
        client1 = await connect()
        await client1.send(["rpc", "login", user_id])
        await client1.recv()
        await client1.close()

        client2 = await connect()
        count = 0
        for _ in range(20):
            await client2.send(["rpc", "get_disconnect_count", user_id])
            message = await client2.recv()
            count = message[1]
            if count == 1:
                break
            await asyncio.sleep(0.05)
        assert count == 1

    test_server.websocket("/hetu/pytest_1", mimic=disconnect_routine)


@pytest.mark.timeout(20)
def test_websocket_disconnect_system_missing_skip(monkeypatch, test_server):
    user_id = 199992
    monkeypatch.setattr(websocket_server, "DISCONNECT_SYSTEM", "__not_exists__")

    async def disconnect_routine(connect):
        client1 = await connect()
        await client1.send(["rpc", "login", user_id])
        await client1.recv()
        await client1.close()
        await asyncio.sleep(0.2)

        client2 = await connect()
        await client2.send(["rpc", "get_disconnect_count", user_id])
        message = await client2.recv()
        assert message[1] == 0

    test_server.websocket("/hetu/pytest_1", mimic=disconnect_routine)


async def _wait_server_connections(runtime, count: int, timeout: float = 5) -> None:
    """等服务端只剩 count 条连接：其余的都拆完了（连接协程、拆连接的清理任务都跑完）"""

    def pending() -> int:
        tasks = (*runtime.live_connections, *runtime.cleanup_tasks)
        return sum(1 for t in tasks if not t.done())

    async with asyncio.timeout(timeout):
        while pending() > count:
            await asyncio.sleep(0.02)


@pytest.mark.timeout(20)
def test_websocket_kicked_disconnect_system_not_as_user(test_server):
    """被顶号的连接拆掉时，断线 System 不能再以这个用户的身份跑：账号已经在新连接上登录，
    新连接的登录逻辑可能已经跑过（比如把用户标成在线），再以用户身份跑断线逻辑会把它覆盖掉"""
    user_id = 199995
    counts = {}

    async def routine(connect):
        client1 = await connect()
        await client1.send(["rpc", "login", user_id])
        await client1.recv()

        client2 = await connect()
        await client2.send(["rpc", "login", user_id])
        await client2.recv()

        # 服务器收到顶号通知后主动断开 client1，等它在服务端拆完（断线 System 在拆连接里跑）
        with pytest.raises((ConnectionClosedError, ConnectionClosedOK)):
            async with asyncio.timeout(3):
                await client1.recv()
        await _wait_server_connections(test_server.runtime, 1)
        await client2.send(["rpc", "get_disconnect_count", user_id])
        counts["kicked"] = (await client2.recv())[1]

        # 新连接正常断开，断线 System 照常以用户身份跑
        await client2.close()
        await _wait_server_connections(test_server.runtime, 0)
        client3 = await connect()
        await client3.send(["rpc", "get_disconnect_count", user_id])
        counts["logout"] = (await client3.recv())[1]

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert counts == {"kicked": 0, "logout": 1}


@pytest.mark.timeout(20)
def test_websocket_kicked_unnoticed_disconnect_system_not_as_user(
    monkeypatch, test_server
):
    """顶号通知没到（丢了、或者还在路上）连接就自己断了：拆连接时也要认出它已被顶号"""
    from hetu.data.sub import SubscriptionBroker

    async def no_watch(self, channel, callback):
        pass

    # 收不到顶号通知，服务器不会主动断开被顶号的连接
    monkeypatch.setattr(SubscriptionBroker, "watch_channel", no_watch)
    user_id = 199996
    counts = {}

    async def routine(connect):
        client1 = await connect()
        await client1.send(["rpc", "login", user_id])
        await client1.recv()

        client2 = await connect()
        await client2.send(["rpc", "login", user_id])
        await client2.recv()

        # client1 没发觉自己被顶号，自己断开
        await client1.close()
        await _wait_server_connections(test_server.runtime, 1)
        await client2.send(["rpc", "get_disconnect_count", user_id])
        counts["kicked"] = (await client2.recv())[1]

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert counts == {"kicked": 0}


def test_call_flooding_lv1_normal(test_server):
    # CLIENT_SEND_LIMITS 的每档 [n, t] 是令牌桶：最多连发 n 条、每秒补回 n/t 条。第一档 [10, 1] 登录后
    # 乘 10 是 [100, 1]：第一条（login）用掉未登录时 10 个里的 1 个，登录后还剩 99 个，连着 100 次调用不超限。
    # 多档的组合用假时钟测，见 test_endpoint_connection.py、test_flood_limits.py
    async def normal_routine(connect):
        client1 = await connect()
        for i in range(100):
            await client1.send(["rpc", "login", 1])
            await client1.recv()

    test_server.websocket("/hetu/pytest_1", mimic=normal_routine)


def test_call_flooding_burst(test_server):
    # 登录后一口气发 1000 条：第一档最多连发 100 条，处理期间补回的（每秒 100 个）也远不到 1000 条。
    # 不按"第 101 条"卡边界：服务器边处理边补回令牌，按条数卡边界会不稳
    close = None

    async def flooding_routine(connect):
        nonlocal close
        client1 = await connect()
        await client1.send(["rpc", "login", 1])
        await client1.recv()
        with pytest.raises(ConnectionClosedError) as exc_info:
            for _ in range(1000):
                await client1.send(["rpc", "login", 1])
            while True:
                await client1.recv()
        close = exc_info.value.rcvd

    test_server.websocket("/hetu/pytest_1", mimic=flooding_routine)
    # 超出接收频率上限算客户端越界：带 4002 断开，客户端别重连
    assert close is not None and close.code == connection.CLOSE_REJECTED, close


@pytest.mark.timeout(20)
def test_websocket_table_subscribe(test_server):
    # 整表订阅：["sub", comp, "table"]，回包格式与range一致，之后按行收增量
    async def routine(connect):
        client1 = await connect()
        # 先造两行
        await client1.send(["rpc", "set_public_name", 1, "Alice"])
        await client1.recv()
        await client1.send(["rpc", "set_public_name", 2, "Bob"])
        await client1.recv()

        await client1.send(["sub", "PublicNames", "table"])
        await client1.recv()  # ["sub", "PublicNames.table", [rows...]]

        # 自己改名 -> 收到updt
        await client1.send(["rpc", "set_public_name", 1, "Alice2"])
        await client1.recv()  # rsp
        await client1.recv()  # updt

        # 别人改名/新增/删除 -> 也收到
        client2 = await connect()
        await client2.send(["rpc", "set_public_name", 3, "Carol"])
        await client2.recv()
        await asyncio.sleep(0.3)
        await client1.recv()  # updt insert
        await client2.send(["rpc", "set_public_name", 2, ""])
        await client2.recv()
        await asyncio.sleep(0.3)
        await client1.recv()  # updt delete

    response = test_server.websocket("/hetu/pytest_1", mimic=routine)
    # client_received 混有两个连接的rsp，按帧类型筛
    subs = [m for m in response.client_received if m[0] == "sub"]
    updts = [
        {int(k): v for k, v in m[2].items()}
        for m in response.client_received
        if m[0] == "updt" and m[1] == "PublicNames.table"
    ]
    assert len(subs) == 1 and len(updts) == 3
    sub_reply = subs[0]
    assert sub_reply[1] == "PublicNames.table"
    names = {row["owner"]: row["name"] for row in sub_reply[2]}
    assert names == {1: "Alice", 2: "Bob"}
    ids = {row["owner"]: row["id"] for row in sub_reply[2]}

    # 自己改名
    assert updts[0][ids[1]]["name"] == "Alice2"
    # 别人新增
    (row,) = updts[1].values()
    assert row["owner"] == 3 and row["name"] == "Carol"
    # 别人删除
    assert updts[2] == {ids[2]: None}


@pytest.mark.timeout(20)
def test_websocket_table_subscribe_limit(test_server):
    # MAX_TABLE_SUBSCRIPTION=1：未登录连接订第二张表时被断开
    closed_detected = False

    async def routine(connect):
        nonlocal closed_detected
        client1 = await connect()
        await client1.send(["sub", "PublicNames", "table"])
        await client1.recv()
        await client1.send(["sub", "PublicConfig", "table"])
        # 服务器可能先发回包再关闭，也可能直接关闭，之后任何收发都应失败
        with pytest.raises(ConnectionClosedError):
            await client1.recv()
            await asyncio.sleep(0.3)
            await client1.send(["sub", "PublicNames", "table"])
            await client1.recv()
        closed_detected = True

    response = test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert response.client_received[0][1] == "PublicNames.table"
    assert closed_detected, "连接没有被服务器关闭"


# ==== 整表订阅要先等一个 interval 再全量读（复制延迟预算），等待不能堵住接收协程 ====


async def test_deferred_table_reply_cancelled_before_it_runs_still_rolls_back():
    """
    整表订阅的后半段交给后台（defer_sub_reply_），连接拆掉时接收协程的 finally 立刻取消它，
    这时它常常还没开始跑（比如这条订阅本身就超了订阅数上限，接收协程紧接着就断开连接）。
    后半段也得收到这次取消、跑它自己的回滚；不能一行没跑就被丢掉（以前回滚不执行，还报
    "coroutine '_finish_subscribe_table' was never awaited"）
    """
    from hetu.server.receiver import defer_sub_reply_

    rolled_back: list[None] = []

    async def finish() -> tuple[str | None, list[dict]]:
        try:
            await asyncio.sleep(10)  # 后半段：先等一个 interval 再全量读
        except asyncio.CancelledError:
            rolled_back.append(None)  # 同 SubscriptionBroker._finish：撤掉订阅再抛出
            raise
        return "S", []

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        deferred: set[asyncio.Task] = set()
        reply = defer_sub_reply_(finish(), deferred)
        tasks = list(deferred)
        for task in tasks:  # 接收协程的 finally：它还没让出过事件循环就取消
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        del tasks
        gc.collect()
    assert reply.cancelled()
    assert rolled_back, "后半段一行没跑就被丢了，订阅的回滚没执行"
    assert not [w for w in caught if "never awaited" in str(w.message)]


# ==== sub_call：回复的占位、订阅数上限（设计稿 2026-09-29 §3.3） ====


class _GatedBroker:
    """
    sub_call 用的门面替身：前半段登记、计入订阅数；第 i 次订阅的后半段等 gates[i] 放行后回
    (results[i], [])，results[i] 为 None 的订阅不成立、撤掉登记（同 SubscriptionBroker）
    """

    def __init__(self, results: list[str | None]):
        self.results = results
        self.gates = [asyncio.Event() for _ in results]
        self.begun = 0
        self.registered = 0

    async def begin_subscribe_range(self, table, ctx, *args):
        i = self.begun
        self.begun += 1
        self.registered += 1

        async def finish() -> tuple[str | None, list]:
            await self.gates[i].wait()
            if self.results[i] is None:
                self.registered -= 1
            return self.results[i], []

        return finish()

    def count(self) -> tuple[int, int, int]:
        return 0, self.registered, 0


def _sub_executor(max_index_sub: int):
    from types import SimpleNamespace

    ctx = SimpleNamespace(
        max_row_sub=100, max_index_sub=max_index_sub, max_table_sub=100
    )
    return SimpleNamespace(
        context=ctx, tbl_mgr=SimpleNamespace(get_table=lambda name: object())
    )


RANGE_SUB = ["sub", "Comp", "range", "owner", 1]


async def test_sub_reply_slot_is_taken_before_registering():
    """
    push_queue 满着（客户端网络拥塞）时，订阅先在队列里占到回复的位再登记：一登记，推送协程就可能
    给这个 sub_id 放推送，排到回复前面的话 SDK 当作不认识的订阅丢掉（以前先登记后放占位）
    """
    from hetu.server.receiver import sub_call

    broker = _GatedBroker(["S"])
    broker.gates[0].set()
    push_queue: asyncio.Queue = asyncio.Queue(1)
    push_queue.put_nowait(["updt", "X", {}])
    executor = _sub_executor(max_index_sub=5)
    call = asyncio.create_task(
        sub_call(RANGE_SUB, executor, broker, push_queue, set())  # type: ignore[arg-type]
    )
    await asyncio.sleep(0.01)
    assert broker.begun == 0, "队列满着就先登记了，推送可能排到回复前面"
    push_queue.get_nowait()
    async with asyncio.timeout(1):
        assert await call is True
        assert await push_queue.get_nowait() == ["sub", "S", []]


async def test_sub_limit_waits_for_in_flight_subscriptions():
    """
    订阅数上限按成立的订阅算（dev 逐条处理，不成立的不计入）。前半段就登记、计入的订阅里可能有随后
    不成立的（force=False 的空结果、不存在的行）：到了上限先等在途的都有结果再判，不能算上它们就
    断开连接。都成立的照样超限
    """
    from hetu.server.receiver import sub_call

    executor = _sub_executor(max_index_sub=1)
    # (各次订阅的结果, 第二次订阅是否放行)：第一次随后不成立的放行，都成立的超限
    cases: list[tuple[list[str | None], bool]] = [
        ([None, "S2"], True),
        (["S1", "S2"], False),
    ]
    for results, expected in cases:
        broker = _GatedBroker(results)
        push_queue: asyncio.Queue = asyncio.Queue()
        deferred: set[asyncio.Task] = set()
        assert await sub_call(RANGE_SUB, executor, broker, push_queue, deferred)  # type: ignore[arg-type]
        second = asyncio.create_task(
            sub_call(RANGE_SUB, executor, broker, push_queue, deferred)  # type: ignore[arg-type]
        )
        await asyncio.sleep(0.01)
        assert not second.done(), "到了上限，没等在途的订阅有结果就判了"
        for gate in broker.gates:
            gate.set()
        async with asyncio.timeout(1):
            assert await second is expected


async def test_failed_sub_replies_are_all_retrieved():
    """
    同一连接的几个订阅同时失败（副本挂了、重试用尽）：发送循环只等到第一个占位就断开，别的占位的
    异常也要标成取过了，不然每个都在 gc 时报一条 "Future exception was never retrieved"（绕过限流）
    """
    from hetu.server.receiver import defer_sub_reply_

    loop = asyncio.get_running_loop()
    caught: list[dict] = []
    old_handler = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: caught.append(context))
    try:

        async def finish() -> tuple[str | None, list]:
            raise ConnectionError("replica down")

        deferred: set[asyncio.Task] = set()
        replies = [defer_sub_reply_(finish(), deferred) for _ in range(3)]
        await asyncio.gather(*list(deferred), return_exceptions=True)
        assert all(reply.done() for reply in replies)
        await asyncio.sleep(0)  # 任务的完成回调把它们从 deferred 里撤掉
        assert not deferred
        del replies
        gc.collect()
    finally:
        loop.set_exception_handler(old_handler)
    assert not [c for c in caught if "never retrieved" in c.get("message", "")]


# ==== 发送循环（send_loop）：回复与推送的先后 ====


async def test_push_queue_counts_placeholders():
    """PushQueue 记着排在里面的订阅回复占位（future）有几个，别的回复、哨兵不算"""
    from hetu.server.websocket import PUSH_UPDATES, PushQueue

    queue = PushQueue(8)
    placeholder = asyncio.get_running_loop().create_future()
    for item in (["rsp", "ok"], placeholder, PUSH_UPDATES):
        queue.put_nowait(item)
    assert queue.placeholders == 1
    assert queue.get_nowait() == ["rsp", "ok"]
    assert queue.placeholders == 1
    assert queue.get_nowait() is placeholder
    assert queue.placeholders == 0
    assert await queue.get() is PUSH_UPDATES
    assert queue.placeholders == 0


class _FakeSendWs:
    """send_loop 用的连接替身：记下发出的帧，每帧发完调 on_send（模拟客户端接着发来请求），再等 delay 秒
    （模拟慢链路）"""

    def __init__(self, on_send: Callable[[Any], None] | None = None, delay: float = 0):
        self.frames: list = []
        self.on_send = on_send
        self.delay = delay
        self.failed: list[tuple[int, str]] = []

    async def send(self, frame) -> None:
        self.frames.append(frame)
        if self.on_send is not None:
            self.on_send(frame)
        await asyncio.sleep(self.delay)

    def fail(self, code: int, reason: str) -> None:
        self.failed.append((code, reason))


class _FakeOutbox:
    """
    send_loop 用的门面替身：待发区是个按先后排的 dict（put 合并不改位置，取走的再 put 排到最后），旁边排着 sync。
    sync 记着交来时待发区进过几条（水位），水位之前进来的都取走了才可发，同门面（设计稿 2026-12-10-push-throttle
    §3.5）。开始等的时刻默认按 put 时的 time.monotonic() 记；idle_ 的调用都记下来
    """

    def __init__(self, outbox: dict[str, dict], synced: Iterable[int] = ()):
        self.outbox: dict[str, dict] = {}
        self._meta: dict[str, tuple[int, float]] = {}
        self._seq = 0
        self.synced: list[tuple[int, int]] = []
        self.idle_calls: list[tuple[bool, bool]] = []
        for sub_id, rows in outbox.items():
            self.put(sub_id, rows)
        for sync_id in synced:
            self.sync(sync_id)

    def put(self, sub_id: str, rows: dict, since: float | None = None) -> None:
        if sub_id in self.outbox:
            self.outbox[sub_id].update(rows)
            return
        self._seq += 1
        self.outbox[sub_id] = dict(rows)
        self._meta[sub_id] = (self._seq, time.monotonic() if since is None else since)

    def sync(self, sync_id: int) -> None:
        self.synced.append((sync_id, self._seq))

    def _first_seq(self) -> float:
        return next(iter(self._meta.values()))[0] if self._meta else math.inf

    def has_updates_(self) -> bool:
        return bool(self.outbox)

    def take_pushes_(self, limit: float = math.inf) -> list[tuple[str, dict, float]]:
        taken = []
        for sub_id in list(self.outbox)[: int(min(limit, len(self.outbox)))]:
            taken.append((sub_id, self.outbox.pop(sub_id), self._meta.pop(sub_id)[1]))
        return taken

    def has_synced_(self) -> bool:
        return bool(self.synced) and self.synced[0][1] < self._first_seq()

    def take_synced_(self) -> list[int]:
        first = self._first_seq()
        ready = [sync_id for sync_id, mark in self.synced if mark < first]
        del self.synced[: len(ready)]
        return ready

    def backlog_(self) -> tuple[int, int, float | None]:
        if not self.outbox:
            return 0, 0, None
        rows = sum(len(rows) for rows in self.outbox.values())
        return len(self.outbox), rows, next(iter(self._meta.values()))[1]

    def idle_(self, idle: bool, throttled: bool = False) -> None:
        self.idle_calls.append((idle, throttled))


class _FakeBudget:
    """
    send_loop 用的推送额度替身：令牌数由测试给（tokens），不会自己补回；没有令牌时让发送循环每 WAIT 秒醒来看一次。
    记下用掉了几个、积压告警收到的参数
    """

    WAIT = 0.02

    def __init__(self, tokens: float = math.inf):
        self.tokens = tokens
        self.spent = 0
        self.backlogs: list[tuple[float, int, int]] = []

    def allowance(self) -> float:
        return (
            self.tokens if self.tokens == math.inf else float(math.floor(self.tokens))
        )

    def wait(self) -> float:
        return 0.0 if self.tokens >= 1 else self.WAIT

    def spend(self, count: int) -> None:
        self.tokens -= count
        self.spent += count

    def backlogged(self, waited: float, subs: int, rows: int) -> None:
        self.backlogs.append((waited, subs, rows))


def _start_send_loop(
    ws: _FakeSendWs, outbox: _FakeOutbox, queue, budget: Any = None
) -> asyncio.Task:
    from hetu.server.websocket import send_loop

    return asyncio.create_task(
        send_loop(
            cast(Any, ws),
            cast(Any, outbox),
            queue,
            pack=lambda reply: reply,
            budget=cast(Any, _FakeBudget() if budget is None else budget),
        )
    )


async def _stop(task: asyncio.Task) -> None:
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def _until(predicate, timeout: float = 2) -> None:
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.005)


async def _run_send_loop(
    ws: _FakeSendWs,
    outbox: _FakeOutbox,
    queue,
    until,
    budget: Any = None,
) -> None:
    """跑 send_loop 直到 until(发出的帧) 为真（最多 2 秒），之后停掉它"""
    task = _start_send_loop(ws, outbox, queue, budget)
    try:
        await _until(lambda: until(ws.frames))
    finally:
        await _stop(task)


async def test_send_loop_drained_flushes_pushes_then_goes_away(monkeypatch):
    """
    关服排空：取到 PUSH_DRAINED 时排在前面的回复都已发出，再把待发区的推送、sync 发掉，然后以 1001
    断开。不看发送额度：是服务端要关，这是最后一批
    """
    from hetu.server.receiver import PUSH_DRAINED
    from hetu.server.websocket import PushQueue, send_loop

    # 推送不会被回复压住太久、在普通轮次里先发出去（机器忙时两轮之间可能隔得久），测的是 PUSH_DRAINED 那一轮
    monkeypatch.setattr(websocket_server, "PUSH_MAX_HOLD", 60)

    ws = _FakeSendWs()
    outbox = _FakeOutbox(
        {"sub_1": {"1": {"v": 1}}, "sub_2": {"2": {"v": 2}}}, synced=[7]
    )
    queue = PushQueue(8)
    queue.put_nowait(["rsp", "ok"])
    queue.put_nowait(PUSH_DRAINED)
    budget = _FakeBudget(tokens=0)

    await asyncio.wait_for(
        send_loop(
            cast(Any, ws),
            cast(Any, outbox),
            queue,
            pack=lambda reply: reply,
            budget=cast(Any, budget),
        ),
        2,
    )
    # 待发区在回复之前就有推送：回复优先，推送排在后面（同 test_send_loop_* 的规则）
    assert ws.frames == [
        ["rsp", "ok"],
        ["updt", "sub_1", {"1": {"v": 1}}],
        ["updt", "sub_2", {"2": {"v": 2}}],
        ["sync", 7],
    ]
    assert ws.failed == [(connection.CLOSE_GOING_AWAY, "")]
    assert budget.spent == 0


async def test_send_loop_counts_frames_in_stats(monkeypatch):
    """周期统计：updt 推送与其余帧（回复、sync）分开数帧数和编码之后的字节数"""
    import json

    from hetu.common.stats import STATS
    from hetu.server.receiver import PUSH_DRAINED
    from hetu.server.websocket import PushQueue, send_loop

    monkeypatch.setattr(websocket_server, "PUSH_MAX_HOLD", 60)
    ws = _FakeSendWs()
    outbox = _FakeOutbox({"sub_1": {"1": {"v": 1}}}, synced=[7])
    queue = PushQueue(8)
    queue.put_nowait(["rsp", "ok"])
    queue.put_nowait(PUSH_DRAINED)
    STATS.drain()
    await asyncio.wait_for(
        send_loop(
            cast(Any, ws),
            cast(Any, outbox),
            queue,
            pack=lambda reply: json.dumps(reply).encode(),
            budget=cast(Any, _FakeBudget()),
        ),
        2,
    )
    rsp, updt, sync = ws.frames
    assert STATS.push == [1, len(updt)]
    assert STATS.reply == [2, len(rsp) + len(sync)]


async def test_send_loop_drained_takes_pushes_and_syncs_together():
    """
    关服排空时待发区和 sync 在同一个同步段里取：发推送的时候 hub 又交来一个 tick（新的推送和它后面的
    sync），这个 tick 的推送不发，它的 sync 也不能发，否则客户端会以为那次调用引起的推送都到了
    """
    from hetu.server.receiver import PUSH_DRAINED
    from hetu.server.websocket import PushQueue, send_loop

    outbox = _FakeOutbox({"sub_1": {"1": {"v": 1}}}, synced=[7])

    def new_tick(frame):
        if frame == ["updt", "sub_1", {"1": {"v": 1}}]:
            outbox.put("sub_1", {"1": {"v": 2}})
            outbox.sync(8)

    ws = _FakeSendWs(on_send=new_tick)
    queue = PushQueue(8)
    queue.put_nowait(PUSH_DRAINED)
    await asyncio.wait_for(
        send_loop(
            cast(Any, ws),
            cast(Any, outbox),
            queue,
            pack=lambda reply: reply,
            budget=cast(Any, _FakeBudget()),
        ),
        2,
    )
    assert ws.frames == [["updt", "sub_1", {"1": {"v": 1}}], ["sync", 7]]
    assert ws.failed == [(connection.CLOSE_GOING_AWAY, "")]


async def test_send_loop_does_not_hold_pushes_behind_replies_forever():
    """
    客户端连着发 RPC、链路又慢时 push_queue 里一直排着回复：推送不能一直等到队列空了才发（以前每连接一个
    推送协程，推送与回复在队列里按先后交错；发送循环直接取待发区之后，推送会一直发不出去）。队列里没有订阅
    回复的占位时，推送被回复压住一阵就插一轮；在那之前回复照样先发
    """
    from hetu.server.websocket import PushQueue

    queue = PushQueue(1024)
    calls = itertools.count(1)

    def client_keeps_calling(frame) -> None:
        if frame[0] == "rsp":
            queue.put_nowait(["rsp", next(calls)])  # 回复一发出，客户端又发来一条 RPC

    ws = _FakeSendWs(on_send=client_keeps_calling, delay=0.01)
    queue.put_nowait(["rsp", 0])
    push = ["updt", "S", {1: {"v": 1}}]
    await _run_send_loop(
        ws, _FakeOutbox({"S": {1: {"v": 1}}}), queue, lambda f: push in f
    )
    assert ws.frames[0] == ["rsp", 0], "推送一开始就抢到了排着的回复前面"


async def test_send_loop_never_pushes_ahead_of_a_queued_sub_reply():
    """
    推送只在队列里没有订阅回复的占位时才插到排着的回复前面：新订阅 X 的回复占位还排着（X 已登记，它的
    更新已交到待发区），前面的回复发了再久也不能先推 X 的更新，SDK 会把它当作不认识的订阅丢掉
    """
    from hetu.server.websocket import PushQueue

    queue = PushQueue(1024)
    for i in range(10):
        queue.put_nowait(["rsp", i])  # 每帧 20ms，这些回复要发 200ms
    placeholder = asyncio.get_running_loop().create_future()
    placeholder.set_result(["sub", "X", []])
    queue.put_nowait(placeholder)
    ws = _FakeSendWs(delay=0.02)
    await _run_send_loop(
        ws,
        _FakeOutbox({"X": {1: {"v": 1}}}),
        queue,
        lambda frames: any(f[0] == "updt" for f in frames),
    )
    assert [f[0] for f in ws.frames] == ["rsp"] * 10 + ["sub", "updt"]


async def test_send_loop_waits_for_the_sub_reply_it_is_holding():
    """发送循环在等订阅回复的占位时不插推送（占位是哪个订阅的还不知道），回复发出之后再推"""
    from hetu.server.websocket import PushQueue

    queue = PushQueue(1024)
    placeholder = asyncio.get_running_loop().create_future()
    queue.put_nowait(placeholder)
    ws = _FakeSendWs()
    asyncio.get_running_loop().call_later(0.3, placeholder.set_result, ["sub", "X", []])
    await _run_send_loop(
        ws,
        _FakeOutbox({"S": {1: {"v": 1}}}),
        queue,
        lambda frames: any(f[0] == "updt" for f in frames),
    )
    assert [f[0] for f in ws.frames] == ["sub", "updt"]


async def test_send_loop_sends_sync_after_updates():
    """等推送的调用的 sync 帧和推送同一次从待发区取：先发推送，再发 sync"""
    from hetu.server.websocket import PushQueue

    queue = PushQueue(1024)
    ws = _FakeSendWs()
    await _run_send_loop(
        ws,
        _FakeOutbox({"S": {1: {"v": 1}}}, synced=[7]),
        queue,
        lambda frames: ["sync", 7] in frames,
    )
    assert ws.frames == [["updt", "S", {1: {"v": 1}}], ["sync", 7]]


async def test_send_loop_wakes_for_sync_alone():
    """只有 sync、没有推送：门面叫醒空闲的发送循环后照样发出"""
    from hetu.server.websocket import PUSH_UPDATES, PushQueue

    queue = PushQueue(1024)
    outbox = _FakeOutbox({})
    ws = _FakeSendWs()

    def fence_fired() -> None:
        outbox.sync(9)
        queue.put_nowait(PUSH_UPDATES)  # 门面交来 sync 时叫醒空闲的发送循环

    asyncio.get_running_loop().call_later(0.05, fence_fired)
    await _run_send_loop(ws, outbox, queue, lambda frames: ["sync", 9] in frames)
    assert ws.frames == [["sync", 9]]


async def test_send_loop_never_sends_sync_ahead_of_a_queued_sub_reply():
    """sync 与推送同进同出：排着订阅回复的占位时，前面的回复发了再久也不先发 sync"""
    from hetu.server.websocket import PushQueue

    queue = PushQueue(1024)
    for i in range(10):
        queue.put_nowait(["rsp", i])  # 每帧 20ms，这些回复要发 200ms
    placeholder = asyncio.get_running_loop().create_future()
    placeholder.set_result(["sub", "X", []])
    queue.put_nowait(placeholder)
    ws = _FakeSendWs(delay=0.02)
    await _run_send_loop(
        ws,
        _FakeOutbox({"X": {1: {"v": 1}}}, synced=[7]),
        queue,
        lambda frames: ["sync", 7] in frames,
    )
    assert [f[0] for f in ws.frames] == ["rsp"] * 10 + ["sub", "updt", "sync"]


async def test_send_loop_replies_and_syncs_do_not_spend_budget():
    """
    只有推送用发送额度（SERVER_SEND_LIMITS）：回复、sync 都和客户端的请求一一对应，客户端那一侧已经限过频
    （设计稿 2026-12-10-push-throttle §3.1）
    """
    from hetu.server.websocket import PushQueue

    queue = PushQueue(1024)
    queue.put_nowait(["rsp", "ok"])
    budget = _FakeBudget()
    ws = _FakeSendWs()
    await _run_send_loop(
        ws,
        _FakeOutbox({"S": {1: {"v": 1}}}, synced=[7, 8]),
        queue,
        lambda frames: ["sync", 8] in frames,
        budget=budget,
    )
    assert [f[0] for f in ws.frames] == ["rsp", "updt", "sync", "sync"]
    assert budget.spent == 1, "只有 updt 用额度"


async def test_send_loop_sync_held_behind_replies_goes_out_with_pushes():
    """客户端连着发 RPC 时，被回复压住的 sync 和推送一样，压住一阵就插一轮发出，不会等到队列空"""
    from hetu.server.websocket import PushQueue

    queue = PushQueue(1024)
    calls = itertools.count(1)

    def client_keeps_calling(frame) -> None:
        if frame[0] == "rsp":
            queue.put_nowait(["rsp", next(calls)])  # 回复一发出，客户端又发来一条 RPC

    ws = _FakeSendWs(on_send=client_keeps_calling, delay=0.01)
    queue.put_nowait(["rsp", 0])
    await _run_send_loop(
        ws, _FakeOutbox({}, synced=[7]), queue, lambda frames: ["sync", 7] in frames
    )
    assert ws.frames[0] == ["rsp", 0], "sync 一开始就抢到了排着的回复前面"


@pytest.mark.timeout(30)
def test_websocket_table_subscribe_does_not_block_following_messages(
    monkeypatch, test_server
):
    """整表订阅在等全量读的时候，后面的消息照常执行（另一个连接能先看到后面那个 RPC 的
    写入）；回复没有请求 id、SDK 按顺序对应，所以回复仍按请求顺序送达"""
    real_read = sub_module.read_whole_table_
    gate: dict[str, asyncio.Event] = {}

    async def gated_read(*args, **kwargs):
        gate["reading"].set()
        await gate["release"].wait()
        return await real_read(*args, **kwargs)

    monkeypatch.setattr(sub_module, "read_whole_table_", gated_read)
    result = {}

    async def routine(connect):
        gate["reading"], gate["release"] = asyncio.Event(), asyncio.Event()
        watcher = await connect()
        await watcher.send(["sub", "PublicNames", "range", "owner", 8001, 8002])
        watch_id = (await watcher.recv())[1]
        client = await connect()
        try:
            await client.send(["sub", "PublicNames", "table"])
            async with asyncio.timeout(5):
                await gate["reading"].wait()  # 整表订阅卡在全量读上
            await client.send(["rpc", "set_public_name", 8001, "Early"])
            try:
                async with asyncio.timeout(5):
                    result["early"] = await watcher.recv()
            except TimeoutError:
                result["early"] = None
        finally:
            gate["release"].set()
        order = []
        async with asyncio.timeout(5):
            while len(order) < 2:
                msg = await client.recv()
                if msg[0] in ("sub", "rsp"):
                    order.append(msg[0])
        result["order"] = order
        result["watch_id"] = watch_id

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert result["early"], "整表订阅在等全量读，后面的 RPC 没被执行"
    assert result["early"][:2] == ["updt", result["watch_id"]]
    assert result["order"] == ["sub", "rsp"], "回复没按请求顺序送达"


@pytest.mark.timeout(30)
def test_websocket_range_subscribe_does_not_block_following_messages(
    monkeypatch, test_server
):
    """范围订阅的初始读卡住时（副本慢、在重试），后面的消息照常执行；回复仍按请求顺序送达
    （get / range 的回复也走占位，同整表订阅，设计稿 2026-09-29 §3.3）"""
    from hetu.data.backend.redis_model import RedisModelClient

    real_range = RedisModelClient.range
    gate: dict[str, asyncio.Event] = {}

    async def gated_range(self, table_ref, index_name, left, *args, **kwargs):
        if table_ref.comp_name == "PublicNames" and left == 8201:
            gate["reading"].set()
            await gate["release"].wait()
        return await real_range(self, table_ref, index_name, left, *args, **kwargs)

    monkeypatch.setattr(RedisModelClient, "range", gated_range)
    result = {}

    async def routine(connect):
        gate["reading"], gate["release"] = asyncio.Event(), asyncio.Event()
        watcher = await connect()
        await watcher.send(["sub", "PublicNames", "range", "owner", 8101, 8102])
        watch_id = (await watcher.recv())[1]
        client = await connect()
        try:
            await client.send(["sub", "PublicNames", "range", "owner", 8201, 8202])
            async with asyncio.timeout(5):
                await gate["reading"].wait()  # 范围订阅卡在初始读上
            await client.send(["rpc", "set_public_name", 8101, "Early"])
            try:
                async with asyncio.timeout(5):
                    result["early"] = await watcher.recv()
            except TimeoutError:
                result["early"] = None
        finally:
            gate["release"].set()
        order = []
        async with asyncio.timeout(5):
            while len(order) < 2:
                msg = await client.recv()
                if msg[0] in ("sub", "rsp"):
                    order.append(msg[0])
        result["order"] = order
        result["watch_id"] = watch_id

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert result["early"], "范围订阅在等初始读，后面的 RPC 没被执行"
    assert result["early"][:2] == ["updt", result["watch_id"]]
    assert result["order"] == ["sub", "rsp"], "回复没按请求顺序送达"


@pytest.mark.timeout(30)
def test_websocket_pushes_merge_while_sub_reply_is_pending(monkeypatch, test_server):
    """同一连接上一个订阅的回复还在等初始读时，已有订阅的同一行被改了几次：推送留在待发区按行合并，
    回复发出之后只推一帧、是最新的值，且排在回复后面。发送循环直接取待发区，推送不在 push_queue 里
    逐帧排着（设计稿 2026-09-29-push-path-and-gc §2.2）"""
    from hetu.data.backend.redis_model import RedisModelClient

    real_range = RedisModelClient.range
    gate: dict[str, asyncio.Event] = {}

    async def gated_range(self, table_ref, index_name, left, *args, **kwargs):
        if table_ref.comp_name == "PublicNames" and left == 8401:
            gate["reading"].set()
            await gate["release"].wait()
        return await real_range(self, table_ref, index_name, left, *args, **kwargs)

    monkeypatch.setattr(RedisModelClient, "range", gated_range)
    result = {}

    async def routine(connect):
        gate["reading"], gate["release"] = asyncio.Event(), asyncio.Event()
        client = await connect()
        writer = await connect()
        await client.send(["sub", "PublicNames", "range", "owner", 8301, 8302])
        result["watch_id"] = (await client.recv())[1]
        try:
            await client.send(["sub", "PublicNames", "range", "owner", 8401, 8402])
            async with asyncio.timeout(5):
                await gate["reading"].wait()  # 第二个订阅卡在初始读上，回复占着位
            for name in ("M1", "M2", "M3"):
                await writer.send(["rpc", "set_public_name", 8301, name])
                await writer.recv()
                await asyncio.sleep(0.3)  # 各自一个 tick 交到待发区
        finally:
            gate["release"].set()
        msgs = []
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(1.5):
                while True:
                    msgs.append(await client.recv())
        result["msgs"] = msgs

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    msgs = result["msgs"]
    assert [m[0] for m in msgs] == ["sub", "updt"], msgs
    assert msgs[1][1] == result["watch_id"]
    assert [row["name"] for row in msgs[1][2].values()] == ["M3"]


@pytest.mark.timeout(30)
def test_websocket_table_subscribes_wait_concurrently(monkeypatch, test_server):
    """连着发两个整表订阅：第二个不用排在第一个的等待和全量读后面（登录时常一次订好几张
    表，串行就是每张一个 interval）；回复仍按请求顺序"""
    real_read = sub_module.read_whole_table_
    release: dict[str, asyncio.Event] = {}
    reads: list[str] = []

    async def gated_read(servant, table_ref, max_rows):
        reads.append(table_ref.comp_name)
        if len(reads) == 1:  # 先读的那张表卡住
            await release["event"].wait()
        return await real_read(servant, table_ref, max_rows)

    monkeypatch.setattr(sub_module, "read_whole_table_", gated_read)
    result = {}

    async def routine(connect):
        release["event"] = asyncio.Event()
        client = await connect()
        await client.send(["rpc", "login", 7101])  # 登录后整表订阅数上限才够两张
        await client.recv()
        try:
            await client.send(["sub", "PublicNames", "table"])
            await client.send(["sub", "PublicConfig", "table"])
            try:
                async with asyncio.timeout(5):
                    while len(reads) < 2:
                        await asyncio.sleep(0.01)
                result["concurrent"] = True
            except TimeoutError:
                result["concurrent"] = False
        finally:
            release["event"].set()
        replies = []
        async with asyncio.timeout(5):
            while len(replies) < 2:
                msg = await client.recv()
                if msg[0] == "sub":
                    replies.append(msg[1])
        result["replies"] = replies

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert result["concurrent"], "第二个整表订阅排在了第一个的等待后面"
    assert result["replies"] == ["PublicNames.table", "PublicConfig.table"]


@pytest.mark.timeout(30)
def test_websocket_disconnect_while_table_subscribe_waits(monkeypatch, test_server):
    """整表订阅等全量读期间客户端断开：等待中的后半段要跟着连接一起取消，不能挂在后台"""
    real_read = sub_module.read_whole_table_
    state: dict[str, asyncio.Event] = {}

    async def gated_read(*args, **kwargs):
        state["reading"].set()
        try:
            await state["release"].wait()
        except asyncio.CancelledError:
            state["cancelled"].set()
            raise
        return await real_read(*args, **kwargs)

    monkeypatch.setattr(sub_module, "read_whole_table_", gated_read)
    result = {}

    async def routine(connect):
        for name in ("reading", "release", "cancelled"):
            state[name] = asyncio.Event()
        client = await connect()
        try:
            await client.send(["sub", "PublicNames", "table"])
            async with asyncio.timeout(5):
                await state["reading"].wait()
            await client.close()
            try:
                async with asyncio.timeout(5):
                    await state["cancelled"].wait()
                result["cancelled"] = True
            except TimeoutError:
                result["cancelled"] = False
        finally:
            state["release"].set()

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert result["cancelled"], "断线后整表订阅的后半段还挂在后台"


@pytest.mark.timeout(30)
def test_websocket_duplicate_table_subscribe_while_waiting(monkeypatch, test_server):
    """整表订阅等全量读期间又订同一张表：认得出是重复订阅、不重复登记（未登录上限 1 张，
    重复登记会超限断线）；两个回复按顺序送达，连接照常可用"""
    real_read = sub_module.read_whole_table_
    state: dict[str, asyncio.Event] = {}
    reads: list[None] = []

    async def gated_read(*args, **kwargs):
        reads.append(None)
        await state["release"].wait()
        return await real_read(*args, **kwargs)

    monkeypatch.setattr(sub_module, "read_whole_table_", gated_read)
    result = {}

    async def routine(connect):
        state["release"] = asyncio.Event()
        client = await connect()
        try:
            await client.send(["sub", "PublicNames", "table"])
            await client.send(["sub", "PublicNames", "table"])
            # 等两次全量读都卡上（第一个的后半段 + 重复订阅的那次读）；串行处理时第二条
            # 要等第一条读完才轮到，等不到也照样放行，只看最终结果
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(3):
                    while len(reads) < 2:
                        await asyncio.sleep(0.01)
        finally:
            state["release"].set()
        replies = []
        async with asyncio.timeout(5):
            while len(replies) < 2:
                msg = await client.recv()
                if msg[0] == "sub":
                    replies.append(msg[1])
            await client.send(["rpc", "set_public_name", 7201, "Dup"])
            while (await client.recv())[0] != "rsp":
                pass
        result["replies"] = replies

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert result.get("replies") == ["PublicNames.table", "PublicNames.table"]


def test_check_length():
    from hetu.server.receiver import check_length

    # 闭区间内不报错
    check_length("x", [1, 2, 3], 3, 3)
    check_length("x", [1, 2, 3], 2, 5)
    check_length("x", list(range(9)), 5, 9)  # range 订阅带 desc/force 共 9 项
    # 区间外报错
    with pytest.raises(ValueError, match="Invalid x message"):
        check_length("x", [1, 2], 3, 5)
    with pytest.raises(ValueError, match="got 6"):
        check_length("x", [1, 2, 3, 4, 5, 6], 3, 5)


@pytest.mark.timeout(20)
def test_websocket_invalid_sub_length_disconnects(test_server):
    # 长度不合法的 sub 消息应被拒绝并断开连接
    closed = False

    async def routine(connect):
        nonlocal closed
        client1 = await connect()
        with pytest.raises(ConnectionClosedError):
            await client1.send(["sub", "PublicNames"])  # 缺少查询类型
            await client1.recv()
            await asyncio.sleep(0.3)
            await client1.send(["sub", "PublicNames", "table"])
            await client1.recv()
        closed = True

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert closed, "连接没有被服务器关闭"


@pytest.mark.timeout(20)
def test_websocket_system_crash_closes_with_internal_error(test_server):
    """release 模式 System 执行抛异常：算服务端出错，带 1011 断开（客户端可以重连），不回原因"""
    result = {}

    async def routine(connect):
        client = await connect()
        await client.send(["rpc", "login", 1])
        await client.recv()
        await client.send(["rpc", "crashing_system"])
        with pytest.raises(ConnectionClosedError) as exc_info:
            await client.recv()
        result["close"] = exc_info.value.rcvd

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    close = result["close"]
    assert close is not None, "没收到 close 帧"
    assert (close.code, close.reason) == (
        connection.CLOSE_INTERNAL_ERROR,
        "internal error",
    )


@pytest.mark.timeout(20)
def test_websocket_bad_message_closes_only_that_connection(test_server, caplog):
    """各种非法消息（release 模式）：发的那条连接被断开并记下原因，别的连接照常可用"""
    caplog.set_level(logging.INFO, logger="HeTu.root")

    async def send_raw(ws, data):
        # 绕过客户端 pipeline，直接发原始帧
        await type(ws).send(ws, data)

    # 用例名 → (发送动作, 服务端记录的断开原因)。都是客户端越界，一律带 4002 "rejected" 断开
    cases = {
        "empty_frame": (lambda ws: send_raw(ws, b""), "收到空帧"),
        "text_frame": (lambda ws: send_raw(ws, "hello"), "收到非二进制帧：str"),
        "undecodable": (
            lambda ws: send_raw(ws, b"not a hetu message"),
            "Invalid message encoding",
        ),
        "not_list": (lambda ws: ws.send({"rpc": "login"}), "Invalid message format"),
        "empty_list": (lambda ws: ws.send([]), "Invalid message format"),
        "unknown_msg_type": (lambda ws: ws.send(["bogus"]), "未知消息类型：bogus"),
        "unknown_component": (
            lambda ws: ws.send(["sub", "NoSuchComp", "table"]),
            "订阅请求非法",
        ),
        "unknown_sub_op": (
            lambda ws: ws.send(["sub", "PublicNames", "bogus"]),
            "未知订阅操作：bogus",
        ),
        # 客户端比服务器新，调了服务器还没有的 System
        "rpc_unknown_endpoint": (
            lambda ws: ws.send(["rpc", "no_such_system"]),
            "rpc 调用失败",
        ),
        # 未登录调 USER 权限的 System：执行失败，release 模式直接断开、不回原因
        "rpc_rejected": (
            lambda ws: ws.send(["rpc", "add_rls_comp_value", 1]),
            "rpc 调用失败",
        ),
        "rpcs_rejected": (
            lambda ws: ws.send(["rpcs", 1, "add_rls_comp_value", 1]),
            "rpc 调用失败",
        ),
        "rpcs_bad_sync_id": (
            lambda ws: ws.send(["rpcs", "1", "login", 1]),
            "Invalid rpcs sync_id",
        ),
    }
    closed = []
    close_frames = {}
    healthy_ok = False

    async def routine(connect):
        nonlocal healthy_ok
        healthy = await connect()
        for name, (send_bad, _reason) in cases.items():
            client = await connect()
            with pytest.raises(ConnectionClosedError) as exc_info:
                await send_bad(client)
                await client.recv()
            closed.append(name)
            rcvd = exc_info.value.rcvd
            close_frames[name] = None if rcvd is None else (rcvd.code, rcvd.reason)
        # 别的连接不受影响
        await healthy.send(["rpc", "login", 1])
        await healthy.recv()
        healthy_ok = True

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert closed == list(cases), "有非法消息没让连接断开"
    assert close_frames == dict.fromkeys(
        cases, (connection.CLOSE_REJECTED, "rejected")
    ), close_frames
    assert healthy_ok, "正常连接被连累了"
    close_logs = [
        r.getMessage() for r in caplog.records if "接收协程结束" in r.getMessage()
    ]
    for name, (_send_bad, reason) in cases.items():
        assert any(reason in msg for msg in close_logs), f"{name} 没按预期原因断开"
    assert any(
        "不存在的Component名" in r.getMessage() and "NoSuchComp" in r.getMessage()
        for r in caplog.records
    )


@pytest.mark.timeout(20)
def test_websocket_unsub_stops_updates(test_server):
    """unsub 之后该订阅不再推 updt；同连接的其他订阅照常推"""
    owner_a, owner_b = 7001, 7002
    sub_ids = {}

    async def routine(connect):
        client1 = await connect()
        await client1.send(["rpc", "set_public_name", owner_a, "A"])
        await client1.recv()
        await client1.send(["rpc", "set_public_name", owner_b, "B"])
        await client1.recv()
        for owner in (owner_a, owner_b):
            await client1.send(["sub", "PublicNames", "get", "owner", owner])
            sub_ids[owner] = (await client1.recv())[1]

        await client1.send(["unsub", sub_ids[owner_a]])
        # A 先改、B 后改：A 的订阅要是还在，它的 updt 会先于或随 B 的一起到
        await client1.send(["rpc", "set_public_name", owner_a, "A2"])
        await client1.send(["rpc", "set_public_name", owner_b, "B2"])
        while True:
            msg = await client1.recv()
            if msg[0] == "updt" and msg[1] == sub_ids[owner_b]:
                break
        # 再多等一会儿，迟到的推送也要算上
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.3):
                await client1.recv()

    response = test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert sub_ids[owner_a] and sub_ids[owner_b]
    updts = [m for m in response.client_received if m[0] == "updt"]
    assert [m[1] for m in updts] == [sub_ids[owner_b]], "退订后仍收到了推送"
    (row,) = updts[0][2].values()
    assert row["name"] == "B2"


@pytest.mark.timeout(20)
def test_websocket_motd(test_server):
    """motd 回一条明文文本帧欢迎语（不走 pipeline），之后连接照常可用"""
    motd = None

    async def routine(connect):
        nonlocal motd
        client1 = await connect()
        await client1.send(["motd"])
        # 欢迎语没经过 pipeline 编码，绕过客户端的解码直接收原始帧
        motd = await type(client1).recv(client1)
        await client1.send(["rpc", "login", 1])
        await client1.recv()

    response = test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert motd == f"👋 Welcome to HeTu Database! v{hetu.__version__}"
    assert response.client_received[-1] == ["rsp", {"id": 1}]


@pytest.mark.timeout(20)
def test_websocket_setup_failure_closes_connection(monkeypatch, test_server):
    """初始化出错（这里让订阅管理器构造失败）：连接断开。这时还没登录，没有 Connection 行要清（行在登录时才插入，
    设计稿 2026-11-29-lazy-connection-row §3.1；没登录的连接不碰库见 test_ws_serve 的
    test_anonymous_connection_touches_no_backend）"""

    class BrokenBroker:
        def __init__(self, *args, **kwargs):
            raise RuntimeError("broker boom")

    monkeypatch.setattr(websocket_server, "SubscriptionBroker", BrokenBroker)

    async def routine(connect):
        client1 = (
            await connect()
        )  # 握手在 initialize 之前，能成功；之后服务端初始化失败
        with pytest.raises((ConnectionClosedError, ConnectionClosedOK)):
            await client1.recv()

    test_server.websocket("/hetu/pytest_1", mimic=routine)


@pytest.mark.timeout(30)
def test_shutdown_waits_for_connection_cleanup(monkeypatch, test_server, ws_redis_url):
    """关服要等连接拆完（断线 System、删 Connection 行）再关后端。清理任务不登记进任务表（关服时
    不能被取消），不等的话 loop 一关它就永远挂住：Connection 行留在库里；SQLite 后端还会被它没提交的
    事务一直占着写锁，同进程之后的测试全部 database is locked"""
    import redis

    cleanup = websocket_server._cleanup_connection

    async def slow_cleanup(*args, **kwargs):
        await asyncio.sleep(0.5)  # 负载高时清理比停服慢
        await cleanup(*args, **kwargs)

    monkeypatch.setattr(websocket_server, "_cleanup_connection", slow_cleanup)
    r = redis.Redis.from_url(ws_redis_url)
    pattern = "pytest_1:Connection:*:id:*"
    before = len(r.keys(pattern))

    async def routine(connect):
        client1 = await connect()
        await client1.send(["rpc", "login", 199994])
        await client1.recv()
        # 返回后测试客户端关掉连接就停服，服务端的清理和停服同时进行

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    # 返回时服务器已经停了
    assert len(r.keys(pattern)) == before, "关服没等连接清理，Connection 行留在库里了"


@pytest.mark.timeout(30)
def test_shutdown_stops_background_tasks_before_lease_release(monkeypatch, test_server):
    """关服时 FutureCalls、续约、水位预留三个后台循环都要在释放租约之前停掉。以前它们是 loop
    启动前 app.add_task 的，不进 Sanic 的任务表，Sanic 关服时不取消：release() 写精确水位、
    释放 worker id 时它们还在跑，FutureCalls 可能在释放之后还在发号，续约可能对刚释放的 id
    报租约丢失去重启 worker"""
    import hetu.server.runtime as runtime_mod
    from hetu.data.backend.snowflake_lease import SnowflakeLease

    running: set[str] = set()

    def tracked(name, func):
        async def wrapper(*args, **kwargs):
            running.add(name)
            try:
                return await func(*args, **kwargs)
            finally:
                running.discard(name)

        return wrapper

    monkeypatch.setattr(
        runtime_mod,
        "future_call_task",
        tracked("future_calls", runtime_mod.future_call_task),
    )
    monkeypatch.setattr(
        SnowflakeLease, "renew_forever", tracked("renew", SnowflakeLease.renew_forever)
    )
    monkeypatch.setattr(
        SnowflakeLease,
        "reserve_forever",
        tracked("reserve", SnowflakeLease.reserve_forever),
    )
    seen_at_release: list[set[str]] = []
    release = SnowflakeLease.release

    async def spying_release(self):
        seen_at_release.append(set(running))
        await release(self)

    monkeypatch.setattr(SnowflakeLease, "release", spying_release)

    response = test_server.get("/")
    assert response.status == 200
    assert seen_at_release == [set()], f"释放租约时还在跑：{seen_at_release}"


@pytest.mark.timeout(30)
def test_shutdown_cancels_leftover_connection_tasks_before_lease_release(
    monkeypatch, test_server
):
    """关服时还没结束的连接相关任务（顶号核查之类）要在释放租约之前取消掉：它们会读写库，
    不能活过后端"""
    from hetu.data.backend.snowflake_lease import SnowflakeLease

    leftover: list[asyncio.Task] = []
    seen_at_release: list[list[bool]] = []
    release = SnowflakeLease.release

    async def spying_release(self):
        seen_at_release.append([task.done() for task in leftover])
        await release(self)

    monkeypatch.setattr(SnowflakeLease, "release", spying_release)

    async def routine(connect):
        await connect()
        leftover.append(test_server.runtime.tasks.spawn(asyncio.Event().wait()))

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert seen_at_release == [[True]]
    assert leftover[0].cancelled()


@pytest.mark.timeout(30)
def test_lease_lost_in_single_process_stops_with_failure_code(monkeypatch, test_server):
    """单进程模式没有管理进程（没有 app.multiplexer）。以前续约发现租约丢了就调
    app.m.restart()，抛 AttributeError，续约任务死掉，服务器照常跑却再也发不出号。现在停服并
    记下非 0 退出码，交给 docker/systemd/k8s 重启（app.stop() 自己的退出码是 0）"""
    from hetu.data.backend import snowflake_lease
    from hetu.server.runtime import LEASE_LOST_EXIT_CODE

    monkeypatch.setattr(snowflake_lease, "RENEW_INTERVAL", 0.05)

    async def lost_keep_alive():
        raise SystemExit("lease lost")

    async def routine(connect):
        client = await connect()
        await client.send(["rpc", "echo_response", ["ready"]])
        assert await client.recv() == ["rsp", ["ready"]]
        # 模拟租约过期后被别人拿走：下一次续约就会发现
        lease = test_server.runtime.snowflake_lease
        monkeypatch.setattr(lease.keeper, "keep_alive", lost_keep_alive)
        for _ in range(100):
            if test_server.runtime.exit_code:
                return
            await asyncio.sleep(0.05)

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert test_server.runtime.snowflake_lease.lost
    assert test_server.runtime.exit_code == LEASE_LOST_EXIT_CODE


@pytest.mark.timeout(20)
def test_websocket_fragmented_rpc_and_following_message(test_server):
    """加密压缩包跨多帧（含事件循环切换），必须完整重组且不打乱后续 nonce。"""

    async def routine(connect):
        client = await connect()
        payload = {"message": "分片消息", "values": list(range(50))}
        await client.send(["rpc", "echo_response", payload], fragment_size=1)
        assert await client.recv() == ["rsp", payload]
        await client.send(["rpc", "echo_response", ["next"]])
        assert await client.recv() == ["rsp", ["next"]]

    test_server.websocket("/hetu/pytest_1", mimic=routine)


@pytest.mark.timeout(20)
def test_websocket_streaming_close_mid_fragment(test_server):
    """未收到 FIN 就断线，也必须取消接收器并删除 Connection 行。"""
    from websockets.frames import Opcode

    from hetu.endpoint.connection import Connection

    async def routine(connect):
        table = test_server.runtime.table_managers["pytest_1"].get_table(Connection)
        assert table is not None

        async def count_rows():
            return len(await table.servant_range("id", 0, float("inf"), limit=100))

        # Redis 整个 session 共用、不清库，前面的用例可能留下行：只看本连接带来的变化
        before = await count_rows()
        client = await connect()
        # 登录（行在登录时才插入），然后停在下一条消息的分片中间。
        await client.send(["rpc", "login", 199981])
        assert await client.recv() == ["rsp", {"id": 199981}]
        for _ in range(100):  # 副本上看得到这一行
            if await count_rows() == before + 1:
                break
            await asyncio.sleep(0.02)
        assert await count_rows() == before + 1
        await client.write_frame(False, Opcode.BINARY, b"incomplete")
        await client.close()
        for _ in range(100):
            if await count_rows() == before:
                return
            await asyncio.sleep(0.02)
        pytest.fail("Connection 行未随分片中的断线清理")

    test_server.websocket("/hetu/pytest_1", mimic=routine)


@pytest.mark.timeout(20)
def test_websocket_same_request_id_connections_independent(test_server):
    """连接的任务名不能用客户端给的值（原来用过 Sanic 的 request.id，取自 X-Request-ID 头）。两个连接同名
    时任务表互相覆盖，一个连接拆掉时会把另一个连接的接收协程取消掉，后者之后发的请求再也没人收"""

    async def routine(connect):
        client1 = await connect()
        client2 = await connect()
        for client, tag in ((client1, "c1"), (client2, "c2")):
            await client.send(["rpc", "echo_response", [tag]])
            assert await client.recv() == ["rsp", [tag]]
        await client1.close()
        await asyncio.sleep(0.3)  # 等 client1 的清理跑完
        await client2.send(["rpc", "echo_response", ["still alive"]])
        assert await asyncio.wait_for(client2.recv(), 5) == ["rsp", ["still alive"]]

    test_server.websocket(
        "/hetu/pytest_1", mimic=routine, extra_headers={"X-Request-ID": "dup"}
    )


@pytest.mark.timeout(20)
def test_websocket_fragmented_message_size_limit(test_server, caplog):
    """流式接收也必须遵守消息总长上限，而非仅检查单个分片。超限是协议错误，恰好打一条日志"""
    caplog.set_level(logging.INFO, logger="HeTu.root")
    test_server.config["WEBSOCKET_MAX_SIZE"] = 128

    async def routine(connect):
        client = await connect()
        await client.send(["rpc", "echo_response", ["ready"]])
        assert await client.recv() == ["rsp", ["ready"]]
        # 每帧都小于上限，整条消息超过；必须由 WebSocket 层在解密前拒绝。
        with pytest.raises(ConnectionClosedError) as exc_info:
            await type(client).send(client, [b"x" * 40] * 4)
            await client.recv()
        assert exc_info.value.rcvd is not None
        assert exc_info.value.rcvd.code == 1009

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    protocol_errors = [
        r
        for r in caplog.records
        if r.name == "HeTu.root" and "WS协议异常" in r.getMessage()
    ]
    assert len(protocol_errors) == 1


@pytest.mark.timeout(20)
@pytest.mark.parametrize("message", [["rpc", "x" * 200_000], b"\x00" * 200_000])
def test_websocket_inflated_message_size_limit(test_server, caplog, message):
    """
    压缩后很小、解压后超过 WEBSOCKET_MAX_SIZE 的消息按非法报文断开（4002，客户端别重连），没登录的连接就能发。日志里只
    留一小截，别的连接不受影响
    """
    caplog.set_level(logging.INFO, logger="HeTu.root")
    test_server.config["WEBSOCKET_MAX_SIZE"] = 100_000
    setup_message_pipeline(
        test_server.config
    )  # 管道在建 test_server 时就按原来的配置建好了

    async def routine(connect):
        good, bad = await connect(), await connect()
        with pytest.raises(ConnectionClosedError) as exc_info:
            await bad.send(message)
            await bad.recv()
        assert exc_info.value.rcvd is not None
        assert exc_info.value.rcvd.code == connection.CLOSE_REJECTED
        await good.send(["rpc", "echo_response", ["ok"]])
        assert await good.recv() == ["rsp", ["ok"]]

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    messages = [r.getMessage() for r in caplog.records]
    assert any("DecodedTooLarge" in m for m in messages)
    assert max(map(len, messages)) < 5000


@pytest.mark.timeout(20)
@pytest.mark.parametrize(
    "message",
    [
        ["x" * 90_000],  # 未知的消息类型
        ["rpc", "x" * 90_000],  # 不存在的 Endpoint
        ["rpc", "echo_response", "x" * 90_000, 1, 2, 3],  # 参数个数不对
        ["rpc", ["x" * 90_000]],  # Endpoint 名的类型不对
        ["sub", "x" * 90_000, "table"],  # 不存在的组件
        ["sub", "IndexComp1", "x" * 90_000],  # 未知的订阅操作
        ["rpcs", "x" * 90_000, "echo_response"],  # sync_id 不对
    ],
    ids=lambda m: "-".join(str(x)[:8] for x in m[:3]),
)
def test_websocket_rejected_packet_is_logged_briefly(test_server, caplog, message):
    """断开时日志里只留一小截客户端发来的内容：整个写进去的话，匿名客户端几条消息就能写出好几 MB 日志"""
    caplog.set_level(logging.INFO, logger="HeTu.root")

    async def routine(connect):
        client = await connect()
        with pytest.raises(ConnectionClosedError) as exc_info:
            await client.send(message)
            await client.recv()
        assert exc_info.value.rcvd is not None
        assert exc_info.value.rcvd.code == connection.CLOSE_REJECTED

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    messages = [r.getMessage() for r in caplog.records if r.name == "HeTu.root"]
    assert max(map(len, messages)) < 5000


@pytest.mark.timeout(20)
def test_websocket_abrupt_disconnect_is_not_a_protocol_error(test_server, caplog):
    """对端直接断开 TCP（不发 close 帧）：照常拆连接，不算协议错误、不打它的日志"""
    caplog.set_level(logging.INFO, logger="HeTu.root")

    async def routine(connect):
        client = await connect()
        await client.send(["rpc", "echo_response", ["ready"]])
        assert await client.recv() == ["rsp", ["ready"]]
        client.transport.abort()
        await _wait_server_connections(test_server.runtime, 0)

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    messages = [r.getMessage() for r in caplog.records if r.name == "HeTu.root"]
    assert any("连接断开" in m for m in messages)
    assert not any("WS协议异常" in m for m in messages)


@pytest.mark.timeout(20)
def test_websocket_handshake_timeout_closes_with_rejected(monkeypatch, test_server):
    """连上来不发握手消息：HANDSHAKE_TIMEOUT 后以 4002 断开"""
    monkeypatch.setattr(websocket_server, "HANDSHAKE_TIMEOUT", 0.2)
    codes = []

    async def routine(connect):
        raw = await connect(handshake=False)
        with pytest.raises(ConnectionClosedError) as exc_info:
            await asyncio.wait_for(raw.recv(), 5)
        rcvd = exc_info.value.rcvd
        codes.append(None if rcvd is None else rcvd.code)

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert codes == [connection.CLOSE_REJECTED]


@pytest.mark.timeout(30)
def test_websocket_disconnect_right_after_login_deletes_connection_row(
    test_server, ws_redis_url
):
    """
    客户端发完登录就断开，服务端的登录可能已经提交、也可能还在途中（行在登录时才插入）：拆连接照样要删掉这一行，
    不能留在库里。行刚提交时副本上可能还没有，删行读不到会按复制延迟预算退避重试（设计稿
    2026-11-29-lazy-connection-row §3.4）。走到哪条路是随机的，这里只是端到端的冒烟；提交途中被取消的两种结果
    分别由 test_ws_serve 的 test_cancel_during_login_commit_cleans_up 钉住
    """
    import redis

    r = redis.Redis.from_url(ws_redis_url)
    pattern = "pytest_1:Connection:*:id:*"
    before = len(r.keys(pattern))

    async def routine(connect):
        client = await connect()
        await client.send(["rpc", "login", 199982])
        client.transport.abort()
        await _wait_server_connections(test_server.runtime, 0)

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert len(r.keys(pattern)) == before, (
        "登录之后马上断开的连接把 Connection 行留在库里了"
    )


@pytest.mark.timeout(20)
def test_websocket_path_with_trailing_slash(test_server):
    """带尾斜杠的路径也能连上（原来 Sanic 默认就匹配，aiohttp 上另外注册了一条）"""

    async def routine(connect):
        client = await connect()
        await client.send(["rpc", "echo_response", ["slash"]])
        assert await client.recv() == ["rsp", ["slash"]]

    test_server.websocket("/hetu/pytest_1/", mimic=routine)


def test_no_access_log(test_server, caplog):
    """访问日志交给前面的反向代理：不打"""
    caplog.set_level(logging.DEBUG)
    response = test_server.get("/")
    assert response.status == 200
    access = [r for r in caplog.records if r.name == "aiohttp.access"]
    assert access == []


@pytest.mark.timeout(20)
def test_websocket_disallowed_query_replies_none(test_server):
    """
    客户端查询白名单：没开放的查法回 None（get 回 None 行，range 回空列表），连接不断开，之后的
    消息照常处理。IndexComp2 的 name、owner 都没声明 client_query，查的行是存在的（没有白名单就
    会查到）；id 不能做区间查询
    """
    replies = []

    async def routine(connect):
        client = await connect()
        await client.send(["rpc", "login", 7302])
        await client.recv()
        await client.send(["rpc", "create_row", 7302, 1.0, "7302"])
        await client.recv()
        await client.send(["rpc", "set_public_name", 7301, "A"])
        await client.recv()
        for frame in (
            ["sub", "IndexComp2", "get", "name", "User_7302"],
            ["sub", "IndexComp2", "range", "owner", 7302, None, 10],
            ["sub", "IndexComp2", "range", "owner", 0, 2**31, 10],
            ["sub", "PublicNames", "range", "id", 0, 2**63 - 1, 10],
            ["sub", "PublicNames", "get", "owner", 7301],
        ):
            await client.send(frame)
            replies.append(await client.recv())
        await client.send(["rpc", "echo_response", ["still open"]])
        replies.append(await client.recv())

    test_server.websocket("/hetu/pytest_1", mimic=routine)
    assert replies[:4] == [
        ["sub", None, None],
        ["sub", None, []],
        ["sub", None, []],
        ["sub", None, []],
    ]
    assert replies[4][0] == "sub" and replies[4][1] and replies[4][2]["name"] == "A"
    assert replies[5] == ["rsp", ["still open"]]


# ==== 发送循环按推送额度发（设计稿 2026-12-10-push-throttle §3.6） ====


async def test_send_loop_sends_only_what_the_budget_allows():
    """
    额度不够发完待发区：按开始等的先后发几帧，剩下的留在待发区等额度，连接不断开；等额度时告诉门面它在等额度
    （交来推送不用叫醒它）
    """
    from hetu.server.websocket import PushQueue

    outbox = _FakeOutbox({sid: {1: {"v": sid}} for sid in ("A", "B", "C", "D")})
    budget = _FakeBudget(tokens=2)
    ws = _FakeSendWs()
    task = _start_send_loop(ws, outbox, PushQueue(8), budget)
    try:
        await _until(lambda: (True, True) in outbox.idle_calls)
        assert [f[1] for f in ws.frames] == ["A", "B"]
        assert list(outbox.outbox) == ["C", "D"]
        assert ws.failed == []
        budget.tokens = 1
        await _until(lambda: len(ws.frames) == 3)
        assert ws.frames[-1][1] == "C"
    finally:
        await _stop(task)


async def test_send_loop_replies_go_out_while_waiting_for_budget():
    """推送在等额度：回复照样随到随发，不排在推送后面，连接不断开"""
    from hetu.server.websocket import PushQueue

    queue = PushQueue(8)
    outbox = _FakeOutbox({"A": {1: {"v": 1}}, "B": {1: {"v": 1}}})
    budget = _FakeBudget(tokens=1)
    budget.WAIT = 60  # 等额度要等很久：回复不能等它
    ws = _FakeSendWs()
    task = _start_send_loop(ws, outbox, queue, budget)
    try:
        await _until(lambda: (True, True) in outbox.idle_calls)
        queue.put_nowait(["rsp", "ok"])
        # 额度要 60 秒后才来：回复没等它（留余量给并行跑时忙的机器）
        await _until(lambda: ["rsp", "ok"] in ws.frames, timeout=2)
        assert [f[0] for f in ws.frames] == ["updt", "rsp"]
        assert ws.failed == []
    finally:
        await _stop(task)


async def test_send_loop_sync_waits_for_throttled_pushes():
    """sync 排在它等的推送后面：那些推送在等额度，sync 跟着等；栅栏之后才来的推送不等"""
    from hetu.server.websocket import PushQueue

    outbox = _FakeOutbox({"A": {1: {"v": 1}}, "B": {1: {"v": 1}}}, synced=[7])
    outbox.put("C", {1: {"v": 1}})  # 栅栏之后才来
    budget = _FakeBudget(tokens=1)
    ws = _FakeSendWs()
    task = _start_send_loop(ws, outbox, PushQueue(8), budget)
    try:
        await _until(lambda: (True, True) in outbox.idle_calls)
        assert ws.frames == [["updt", "A", {1: {"v": 1}}]]
        budget.tokens = 1
        await _until(lambda: ["sync", 7] in ws.frames)
        assert [f[:2] for f in ws.frames] == [["updt", "A"], ["updt", "B"], ["sync", 7]]
        assert list(outbox.outbox) == ["C"]
    finally:
        await _stop(task)


async def test_send_loop_counts_throttled_pushes_in_stats():
    """
    周期统计的 throttle：等过额度的推送发出时记一帧和它等了多久（取走时刻 − 开始等的时刻）；额度够、一来就发的不算
    """
    from hetu.common.stats import STATS
    from hetu.server.websocket import PushQueue

    outbox = _FakeOutbox({"A": {1: {"v": 1}}, "B": {1: {"v": 1}}})
    budget = _FakeBudget(tokens=1)
    ws = _FakeSendWs()
    STATS.drain()
    task = _start_send_loop(ws, outbox, PushQueue(8), budget)
    try:
        await _until(lambda: (True, True) in outbox.idle_calls)
        assert STATS.throttle[0] == 0, "A 一来就发了，不算延后"
        await asyncio.sleep(0.1)
        budget.tokens = 1
        await _until(lambda: len(ws.frames) == 2)
    finally:
        await _stop(task)
    frames, total, longest = STATS.throttle
    assert frames == 1
    assert total == longest and longest >= 0.1


async def test_send_loop_reports_backlog_while_waiting():
    """等额度时把待发区的积压（最早那条等了多久、几条、几行）交给额度，由它决定记不记警告"""
    from hetu.server.websocket import PushQueue

    outbox = _FakeOutbox({})
    outbox.put("A", {1: {"v": 1}, 2: {"v": 1}}, since=time.monotonic() - 20)
    budget = _FakeBudget(tokens=0)
    ws = _FakeSendWs()
    task = _start_send_loop(ws, outbox, PushQueue(8), budget)
    try:
        await _until(lambda: budget.backlogs)
    finally:
        await _stop(task)
    waited, subs, rows = budget.backlogs[0]
    assert waited >= 20 and (subs, rows) == (1, 2)
    assert ws.frames == []


async def test_send_loop_paces_pushes_with_real_budget():
    """
    真的 PushBudget（[1, 0.1]：一口气 1 帧、每秒补回 10 帧）：按补回的速度一帧一帧发出去，不空转也不断开
    """
    from fixtures.contexts import make_ctx

    from hetu.server.websocket import PushQueue

    ctx = make_ctx()
    ctx.configure([], [[1, 0.1]], 0, 0)
    outbox = _FakeOutbox({sid: {1: {"v": sid}} for sid in ("A", "B", "C", "D")})
    ws = _FakeSendWs()
    loop = asyncio.get_running_loop()
    start = loop.time()
    task = _start_send_loop(ws, outbox, PushQueue(8), connection.PushBudget(ctx))
    try:
        await _until(lambda: len(ws.frames) == 4)
    finally:
        await _stop(task)
    # 第一帧用一开始满着的那个令牌，后面三帧各等 0.1 秒（定时器可能早醒一点，留余量）
    assert loop.time() - start >= 0.25
    assert [f[1] for f in ws.frames] == ["A", "B", "C", "D"]
    assert ws.failed == []
    # 不空转：每补回一个令牌醒一次，等额度的次数和要等的帧数差不多
    assert outbox.idle_calls.count((True, True)) <= 10, outbox.idle_calls


async def test_send_loop_counts_pushes_delayed_while_replies_keep_coming():
    """
    一轮把待发区全取走、额度正好用光，之后客户端一直有回复排着（队列不空，发送循环不进等额度的分支）：这期间交来、
    等额度补回才发出的推送也算延后。额度补回之后，它压住一阵（PUSH_MAX_HOLD）就插到排着的回复前面
    """
    from hetu.common.stats import STATS
    from hetu.server.websocket import PushQueue

    queue = PushQueue(1024)
    calls = itertools.count(1)

    def client_keeps_calling(frame) -> None:
        if frame[0] == "rsp":
            queue.put_nowait(["rsp", next(calls)])  # 回复一发出，客户端又发来一条 RPC

    ws = _FakeSendWs(on_send=client_keeps_calling, delay=0.01)
    outbox = _FakeOutbox({"A": {1: {"v": 1}}})
    budget = _FakeBudget(tokens=1)
    loop = asyncio.get_running_loop()
    STATS.drain()
    task = _start_send_loop(ws, outbox, queue, budget)

    def pushed() -> list[str]:
        return [f[1] for f in ws.frames if f[0] == "updt"]

    try:
        await _until(lambda: pushed() == ["A"])  # A 一来就发，额度用光
        queue.put_nowait(["rsp", 0])  # 客户端开始一直发 RPC
        await _until(lambda: ["rsp", 0] in ws.frames)
        outbox.put("B", {1: {"v": 1}})
        await asyncio.sleep(0.2)
        assert pushed() == ["A"], "没有额度还发了"
        budget.tokens = 1
        refilled = loop.time()
        await _until(lambda: pushed() == ["A", "B"])
        assert loop.time() - refilled < 1, "额度补回之后，推送一直被回复压着"
    finally:
        await _stop(task)
    frames, total, _longest = STATS.throttle
    assert frames == 1, "队列一直有回复时延后的推送没计入"
    assert total >= 0.2


async def test_send_loop_sends_a_ready_sync_without_budget():
    """
    一帧的额度都没有，但有可发的 sync（它等的推送都已发出，待发区里的是栅栏之后才来的）：sync 照发，推送接着等额度
    """
    from hetu.server.websocket import PushQueue

    outbox = _FakeOutbox({}, synced=[7])
    outbox.put("A", {1: {"v": 1}})  # 栅栏之后才来
    budget = _FakeBudget(tokens=0)
    ws = _FakeSendWs()
    task = _start_send_loop(ws, outbox, PushQueue(8), budget)
    try:
        await _until(lambda: ["sync", 7] in ws.frames)
        await _until(lambda: (True, True) in outbox.idle_calls)
        assert ws.frames == [["sync", 7]]
        assert list(outbox.outbox) == ["A"]
    finally:
        await _stop(task)
