"""
按 IP 限短连接（设计稿 docs/superpowers/specs/2026-11-29-flood-limits-design.md §4）：活不到
SHORT_CONNECTION_SECONDS 秒就断开、而且不是服务器出错或关服断开的连接，每条从它的 IP 扣一次额度，扣完之后这个
IP 的新连接在升级 WebSocket 之前就收到 HTTP 429。以前断开重连就能把收发计数清零，每一轮还要 master 落库、
删 Connection 行。

这里测限制器本身（假时钟）、配置与 hetu start 的检查、起服后的 429。serve_connection 什么时候扣见
test_ws_serve.py。后端用 SQLite，不需要 Docker。
"""

import asyncio
import logging
import sys

import pytest
from fixtures.server_harness import ServerHarness
from websockets.legacy.client import connect as ws_connect
from websockets.legacy.exceptions import InvalidStatusCode

from hetu.__main__ import main
from hetu.endpoint import connection
from hetu.endpoint.definer import EndpointDefines
from hetu.safelogging.default import DEFAULT_LOGGING_CONFIG
from hetu.server.admission import ShortConnectionLimiter, bucket_key
from hetu.server.config import DEFAULTS, rate_limits, short_connection_seconds
from hetu.system import SystemClusters

IP = "203.0.113.7"


def make(limits=None, short_seconds=60.0, **kwargs):
    """造一个用假时钟（t=1000 起）的限制器，默认每个 IP 2 次额度、每 300 秒补回 1 次"""
    clock = [1000.0]
    limiter = ShortConnectionLimiter(
        [[2, 600]] if limits is None else limits,
        short_seconds,
        clock=lambda: clock[0],
        **kwargs,
    )
    return limiter, clock


def test_short_connections_use_up_the_ip():
    limiter, clock = make()
    assert limiter.retry_after(IP) == 0
    limiter.closed(IP, 1.0, None)
    assert limiter.retry_after(IP) == 0
    limiter.closed(IP, 1.0, None)
    # 额度用完：每 300 秒补回 1 次
    assert limiter.retry_after(IP) == pytest.approx(300)
    clock[0] += 100
    assert limiter.retry_after(IP) == pytest.approx(200)
    clock[0] += 200
    assert limiter.retry_after(IP) == pytest.approx(0, abs=1e-6)


def test_other_ips_are_not_affected():
    limiter, _clock = make()
    for _ in range(2):
        limiter.closed(IP, 1.0, None)
    assert limiter.retry_after(IP) > 0
    assert limiter.retry_after("198.51.100.9") == 0


def test_long_lived_connections_are_not_charged():
    limiter, _clock = make()
    for _ in range(10):
        limiter.closed(IP, 60.0, None)  # 活够了 SHORT_CONNECTION_SECONDS
    assert limiter.retry_after(IP) == 0
    assert IP not in limiter


@pytest.mark.parametrize(
    ("code", "exempt"),
    [
        (connection.CLOSE_GOING_AWAY, False),  # 关服
        (None, True),  # 调用方标明免记：握手前排空、连接建立之前服务器出错
        (connection.CLOSE_INTERNAL_ERROR, True),
    ],
)
def test_shutdown_and_exempt_closes_are_not_charged(code, exempt):
    """关服（1001）断开的、调用方标明免记的不扣"""
    limiter, _clock = make()
    for _ in range(10):
        limiter.closed(IP, 1.0, code, exempt=exempt)
    assert limiter.retry_after(IP) == 0


@pytest.mark.parametrize(
    "code",
    [
        None,
        connection.CLOSE_REJECTED,
        connection.CLOSE_KICKED,
        connection.CLOSE_INTERNAL_ERROR,
    ],
)
def test_client_side_closes_are_charged(code):
    """
    对端先断开（None）、客户端越界（4002）、被顶号（4001）都扣。没标明免记的 1011 也扣：处理消息时出了意外的
    异常也是 1011，客户端发一条畸形消息就能要到
    """
    limiter, _clock = make()
    for _ in range(2):
        limiter.closed(IP, 1.0, code)
    assert limiter.retry_after(IP) > 0


def test_charges_stop_at_zero():
    """扣到 0 为止、不欠账：网络抖动时一批短连接扣不出长时间的封锁，最多等一个补回周期"""
    limiter, _clock = make()
    for _ in range(50):
        limiter.closed(IP, 1.0, None)
    assert limiter.retry_after(IP) == pytest.approx(300)


def test_charge_counts_once():
    limiter, _clock = make()
    limiter.charge(IP)
    assert limiter.retry_after(IP) == 0
    limiter.charge(IP)
    assert limiter.retry_after(IP) > 0


@pytest.mark.parametrize(
    "ip", ["localhost", "127.0.0.1", "127.8.9.10", "::1", "[::1]", "::ffff:127.0.0.1"]
)
def test_local_addresses_are_not_limited(ip):
    """服务器自己的连接、本机调试不限（同 MAX_ANONYMOUS_CONNECTION_BY_IP）：回环地址都算，含 IPv6"""
    limiter, _clock = make()
    for _ in range(10):
        limiter.closed(ip, 1.0, None)
    assert limiter.retry_after(ip) == 0
    assert ip not in limiter


def test_ipv6_is_counted_per_64():
    """IPv6 按 /64 算一个 IP：一个用户一般拿到一整个 /64，换一个地址不能换来一个新桶。带不带方括号都一样"""
    limiter, _clock = make()
    limiter.closed("[2001:db8:1:2::a]", 1.0, None)
    limiter.closed("2001:db8:1:2:ffff::b", 1.0, None)
    assert limiter.retry_after("2001:db8:1:2::c") > 0
    assert limiter.retry_after("[2001:db8:1:2::c]") > 0
    assert limiter.retry_after("2001:db8:1:3::a") == 0
    assert len(limiter) == 1


def test_ipv4_mapped_counts_as_ipv4():
    limiter, _clock = make()
    limiter.closed("::ffff:203.0.113.7", 1.0, None)
    limiter.closed("203.0.113.7", 1.0, None)
    assert limiter.retry_after("203.0.113.7") > 0
    assert len(limiter) == 1


@pytest.mark.parametrize(
    ("ip", "key"),
    [
        ("203.0.113.7", "203.0.113.7"),
        ("[2001:db8:1:2::a]", "2001:db8:1:2::/64"),
        ("fe80::1%eth0", "fe80::/64"),
        ("::ffff:203.0.113.7", "203.0.113.7"),
        ("unknown", "unknown"),
        ("_" * 1000, "_" * 64),  # 认不出是 IP 的按原样，最多 64 个字符
    ],
)
def test_bucket_key(ip, key):
    assert bucket_key(ip) == key


def test_disabled_without_limits():
    limiter, _clock = make(limits=[])
    for _ in range(10):
        limiter.closed(IP, 1.0, None)
    assert limiter.retry_after(IP) == 0
    assert len(limiter) == 0


def test_logs_once_when_an_ip_runs_out(caplog):
    """额度用完的那一刻记一条警告，之后再扣、被拒都不再刷屏"""
    caplog.set_level(logging.INFO, logger="HeTu.root")
    limiter, _clock = make()
    for _ in range(10):
        limiter.closed(IP, 1.0, None)
    warnings = [r for r in caplog.records if IP in r.getMessage()]
    assert len(warnings) == 1 and warnings[0].levelno == logging.WARNING


def test_warns_at_most_every_10_minutes_per_ip(caplog):
    """
    一直在刷的 IP 每次补回 1 个、又被扣空都会再空一次（这里每 300 秒一次）：同一个 IP 最多每 10 分钟记一条警告
    """
    caplog.set_level(logging.INFO, logger="HeTu.root")
    limiter, clock = make()  # 2 次额度、每 300 秒补回 1 次
    limiter.closed(IP, 1.0, None)
    for _ in range(7):  # t = 0, 300, ..., 1800 各扣空一次
        limiter.closed(IP, 1.0, None)
        clock[0] += 300
    warned_at = [r.created for r in caplog.records if IP in r.getMessage()]
    assert len(warned_at) == 4  # t = 0、600、1200、1800


def test_refilled_ips_are_forgotten():
    """补满了的 IP（和新来的没区别）不再留着：表里只存还欠着额度的"""
    limiter, clock = make()
    limiter.closed("203.0.113.1", 1.0, None)
    assert "203.0.113.1" in limiter
    clock[0] += 301  # 补满了，也过了清理间隔
    limiter.closed("203.0.113.2", 1.0, None)
    assert "203.0.113.1" not in limiter
    assert "203.0.113.2" in limiter


def test_table_is_bounded():
    """最多存 max_entries 个 IP：满了删最早扣过的（再扣一次算新近的）"""
    limiter, _clock = make(max_entries=3)
    for i in range(3):
        limiter.closed(f"203.0.113.{i}", 1.0, None)
    limiter.closed("203.0.113.0", 1.0, None)  # 又扣了一次，变成最新的
    limiter.closed("203.0.113.3", 1.0, None)
    assert len(limiter) == 3
    assert "203.0.113.1" not in limiter
    for ip in ("203.0.113.0", "203.0.113.2", "203.0.113.3"):
        assert ip in limiter


def test_full_table_does_not_scan(monkeypatch):
    """
    表满了之后再扣一个新 IP 是常数时间：直接删最前面的，不扫表。以前每次都整表扫一遍，10 万条时每次卡事件循环
    约 50 ms
    """
    limiter, clock = make(max_entries=3)
    for i in range(3):
        limiter.closed(f"203.0.113.{i}", 1.0, None)
    scans = []
    monkeypatch.setattr(limiter, "_prune", lambda now: scans.append(now))
    for i in range(3, 10):
        clock[0] += 1  # 不到清理间隔
        limiter.closed(f"203.0.113.{i}", 1.0, None)
    assert scans == []
    assert len(limiter) == 3
    clock[0] += 60  # 到了清理间隔，下一次扣的时候清理一次
    limiter.closed("203.0.113.10", 1.0, None)
    assert len(scans) == 1


# ============ 配置 ============


def test_defaults():
    assert DEFAULTS["SHORT_CONNECTION_LIMITS_BY_IP"] == [[30, 600]]
    assert DEFAULTS["SHORT_CONNECTION_SECONDS"] == 60
    assert rate_limits({}, "SHORT_CONNECTION_LIMITS_BY_IP") == [[30, 600]]
    assert short_connection_seconds({}) == 60
    limiter = ShortConnectionLimiter.from_config({})
    assert limiter.limits == [[30, 600]] and limiter.short_seconds == 60


def test_from_config():
    limiter = ShortConnectionLimiter.from_config(
        {"SHORT_CONNECTION_LIMITS_BY_IP": [[5, 50]], "SHORT_CONNECTION_SECONDS": 2.5}
    )
    assert limiter.limits == [[5, 50]] and limiter.short_seconds == 2.5
    assert (
        ShortConnectionLimiter.from_config({"SHORT_CONNECTION_LIMITS_BY_IP": []}).limits
        == []
    )


@pytest.mark.parametrize("value", [0, -1, True, "60", None, float("inf"), float("nan")])
def test_short_connection_seconds_must_be_positive(value):
    with pytest.raises(ValueError, match="SHORT_CONNECTION_SECONDS"):
        short_connection_seconds({"SHORT_CONNECTION_SECONDS": value})


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("SHORT_CONNECTION_LIMITS_BY_IP", "[[30, 0]]"),
        ("SHORT_CONNECTION_LIMITS_BY_IP", "30"),
        ("SHORT_CONNECTION_SECONDS", "0"),
        ("MAX_ANONYMOUS_CONNECTION_BY_IP", "-1"),
    ],
)
def test_start_rejects_invalid_value_before_startup(
    key, value, tmp_path, monkeypatch, capsys
):
    """配置文件里的值不对：hetu start 读完配置就打出说明、以 2 退出，不开服"""
    monkeypatch.chdir(tmp_path)
    config = tmp_path / "config.yml"
    # app.py 不存在：只测开服之前的步骤
    config.write_text(
        f"""
APP_FILE: app.py
NAMESPACE: pytest
INSTANCES: [cli_start]
LISTEN: 127.0.0.1:0
WORKER_NUM: 1
{key}: {value}
PACKET_LAYERS:
  - type: jsonb
BACKENDS:
  main:
    type: sqlite
    master: sqlite:///{tmp_path / "cli_start.db"}
""",
        encoding="utf-8",
    )
    monkeypatch.setattr(sys, "argv", ["hetu", "start", "--config", str(config)])
    with pytest.raises(SystemExit) as exc_info:
        main()
    assert exc_info.value.code == 2
    assert key in capsys.readouterr().out


# ============ 起服后：升级 WebSocket 之前回 429 ============

NAMESPACE = "short_conn_test"
INSTANCE = "short_conn_1"

# SystemClusters 要求 namespace 下至少有一个 System 才能建簇，放个空的。app 文件每个用例 exec 一遍，
# 定义都带 force=True
APP = """
import hetu
import numpy as np


@hetu.define_component(
    namespace="{ns}", force=True, permission=hetu.Permission.EVERYBODY
)
class Score(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0, index=True)


@hetu.define_system(namespace="{ns}", components=(Score,), force=True)
async def noop(ctx):
    pass


@hetu.define_endpoint(
    namespace="{ns}", force=True, permission=hetu.Permission.EVERYBODY
)
async def login(ctx, user_id):
    await hetu.elevate(ctx, user_id)
    return hetu.ResponseToClient({{"id": ctx.caller}})
"""


@pytest.fixture
def clean_registry():
    """app 文件里的簇、Endpoint 定义是进程级的，用例前后都清掉，免得漏到别的测试文件"""
    SystemClusters()._clear()
    EndpointDefines()._clear()
    yield
    SystemClusters()._clear()
    EndpointDefines()._clear()


async def _wait_connections_closed(server: ServerHarness, timeout: float = 5) -> None:
    """等服务端把连接都拆完：断开时的记账在连接协程结束之前做完"""
    runtime = server.runtime
    async with asyncio.timeout(timeout):
        while runtime.live_connections or runtime.cleanup_tasks:
            await asyncio.sleep(0.01)


@pytest.mark.timeout(30)
def test_ip_with_too_many_short_connections_gets_429(tmp_path, clean_registry):
    """
    同一 IP 两条连上就断的短连接之后，新连接在升级 WebSocket 之前就收到 429（带 Retry-After），被拒的不再扣
    额度；别的 IP、不经代理的本机连接照常连上
    """
    app_file = tmp_path / "app.py"
    app_file.write_text(APP.format(ns=NAMESPACE), "utf-8")
    server = ServerHarness(
        {
            "APP_FILE": str(app_file),
            "NAMESPACE": NAMESPACE,
            "INSTANCES": [INSTANCE],
            "LISTEN": "127.0.0.1:0",
            # 测试客户端固定用这三层
            "PACKET_LAYERS": [{"type": "jsonb"}, {"type": "zlib"}, {"type": "crypto"}],
            "BACKENDS": {
                "main": {
                    "type": "sqlite",
                    "master": f"sqlite:///{tmp_path / 'short_conn.db'}",
                }
            },
            "LOGGING": DEFAULT_LOGGING_CONFIG,
            "DEBUG": False,
            "WORKER_NUM": 1,
            "PROXIES_COUNT": 1,
            "SHORT_CONNECTION_LIMITS_BY_IP": [[2, 600]],
            "SHORT_CONNECTION_SECONDS": 60,
        }
    )
    result = {}

    async def routine(connect):
        assert server.listen_socket is not None
        url = f"ws://127.0.0.1:{server.listen_socket.getsockname()[1]}/hetu/{INSTANCE}"
        # 限制器换上假时钟：连接的时长、补回都按它算，断言的秒数不受机器快慢影响
        limiter = server.runtime.short_connections
        clock = [1000.0]
        limiter.clock = lambda: clock[0]
        for _ in range(2):
            ws = await connect()
            await ws.close()
        await _wait_connections_closed(server)
        # 额度用完；过 150 秒补回半个，还要再等 150 秒
        clock[0] += 150
        statuses = []
        for _ in range(4):
            with pytest.raises(InvalidStatusCode) as exc_info:
                await connect()
            statuses.append(exc_info.value.status_code)
        result["statuses"] = statuses
        result["retry_after"] = exc_info.value.headers.get("Retry-After")
        # 被 429 拒掉的不扣额度：不然 SDK 一重试就把封锁续上
        result["still_waiting"] = round(limiter.retry_after(IP))
        # 别的 IP 照常连上
        other = await ws_connect(url, extra_headers={"X-Forwarded-For": "198.51.100.9"})
        await other.close()
        # 不带代理头：对端地址 127.0.0.1，不限
        for _ in range(3):
            local = await ws_connect(url)
            await local.close()

    server.websocket(
        f"/hetu/{INSTANCE}", routine, extra_headers={"X-Forwarded-For": IP}
    )
    assert result == {"statuses": [429] * 4, "retry_after": "150", "still_waiting": 150}


@pytest.mark.timeout(30)
def test_ip_with_too_many_anonymous_connections_gets_429(tmp_path, clean_registry):
    """
    同一 IP 在本 worker 上的匿名连接到了 MAX_ANONYMOUS_CONNECTION_BY_IP：新连接在升级 WebSocket 之前就收到 429、不带
    Retry-After，被拒的不扣短连接额度；其中一条登录之后不再算匿名连接，名额还回来；别的 IP 照常连上；都断开之后
    名额都还回来（设计稿 docs/superpowers/specs/2026-11-29-lazy-connection-row-design.md §3.5）
    """
    app_file = tmp_path / "app.py"
    app_file.write_text(APP.format(ns=NAMESPACE), "utf-8")
    server = ServerHarness(
        {
            "APP_FILE": str(app_file),
            "NAMESPACE": NAMESPACE,
            "INSTANCES": [INSTANCE],
            "LISTEN": "127.0.0.1:0",
            "PACKET_LAYERS": [{"type": "jsonb"}, {"type": "zlib"}, {"type": "crypto"}],
            "BACKENDS": {
                "main": {
                    "type": "sqlite",
                    "master": f"sqlite:///{tmp_path / 'anonymous_limit.db'}",
                }
            },
            "LOGGING": DEFAULT_LOGGING_CONFIG,
            "DEBUG": False,
            "WORKER_NUM": 1,
            "PROXIES_COUNT": 1,
            "MAX_ANONYMOUS_CONNECTION_BY_IP": 2,
            "SHORT_CONNECTION_LIMITS_BY_IP": [[100, 600]],
        }
    )
    result = {}

    async def routine(connect):
        assert server.listen_socket is not None
        url = f"ws://127.0.0.1:{server.listen_socket.getsockname()[1]}/hetu/{INSTANCE}"
        anonymous = server.runtime.anonymous_connections
        # 记下哪些连接断开时去短连接限制那里记了账：被 429 拒掉的不该出现
        short = server.runtime.short_connections
        charged: list[str] = []
        closed = short.closed

        def counting_closed(ip, lifetime, close_code, *, exempt=False):
            charged.append(ip)
            closed(ip, lifetime, close_code, exempt=exempt)

        short.closed = counting_closed  # type: ignore[method-assign]
        first = await connect()
        second = await connect()
        with pytest.raises(InvalidStatusCode) as exc_info:
            await connect()
        result["status"] = exc_info.value.status_code
        result["retry_after"] = exc_info.value.headers.get("Retry-After")
        result["count_when_full"] = anonymous.count(IP)
        other = await ws_connect(url, extra_headers={"X-Forwarded-For": "198.51.100.9"})
        await other.close()
        # 登录之后不再算匿名连接，名额还回来，同一 IP 又能连一条
        await first.send(["rpc", "login", 7001])
        result["login"] = await first.recv()
        result["count_after_login"] = anonymous.count(IP)
        third = await connect()
        for ws in (first, second, third):
            await ws.close()
        await _wait_connections_closed(server)
        result["count_after_close"] = anonymous.count(IP)
        result["charged"] = charged.count(IP)

    server.websocket(
        f"/hetu/{INSTANCE}", routine, extra_headers={"X-Forwarded-For": IP}
    )
    assert result == {
        "status": 429,
        "retry_after": None,
        "count_when_full": 2,
        "login": ["rsp", {"id": 7001}],
        "count_after_login": 1,
        "count_after_close": 0,
        "charged": 3,  # 连上的三条照常记账，被拒的那条不记
    }


async def _poll(predicate, timeout: float = 5) -> None:
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.01)


@pytest.mark.timeout(30)
def test_anonymous_slot_released_before_handshake_and_429_body(
    monkeypatch, tmp_path, clean_registry
):
    """
    名额从升级之前占到处理函数结束：握手之前就断开的、握手超时被断开的，名额都还回来。到了上限回的 429 正文是
    Too Many Anonymous Connections（和短连接限制的 Too Many Requests 分得开），不带 Retry-After
    """
    import aiohttp

    from hetu.server import websocket as websocket_server

    monkeypatch.setattr(websocket_server, "HANDSHAKE_TIMEOUT", 0.2)
    app_file = tmp_path / "app.py"
    app_file.write_text(APP.format(ns=NAMESPACE), "utf-8")
    server = ServerHarness(
        {
            "APP_FILE": str(app_file),
            "NAMESPACE": NAMESPACE,
            "INSTANCES": [INSTANCE],
            "LISTEN": "127.0.0.1:0",
            "PACKET_LAYERS": [{"type": "jsonb"}, {"type": "zlib"}, {"type": "crypto"}],
            "BACKENDS": {
                "main": {
                    "type": "sqlite",
                    "master": f"sqlite:///{tmp_path / 'anonymous_release.db'}",
                }
            },
            "LOGGING": DEFAULT_LOGGING_CONFIG,
            "DEBUG": False,
            "WORKER_NUM": 1,
            "PROXIES_COUNT": 1,
            "MAX_ANONYMOUS_CONNECTION_BY_IP": 1,
            "SHORT_CONNECTION_LIMITS_BY_IP": [],
        }
    )
    result = {}

    async def routine(connect):
        assert server.listen_socket is not None
        port = server.listen_socket.getsockname()[1]
        anonymous = server.runtime.anonymous_connections
        # 握手之前就断开
        raw = await connect(handshake=False)
        result["while_open"] = anonymous.count(IP)
        await raw.close()
        await _poll(lambda: anonymous.count(IP) == 0)
        # 连上不发握手消息：服务端握手超时断开它
        await connect(handshake=False)
        await _poll(lambda: anonymous.count(IP) == 0)
        # 占满名额之后，直接发一个升级请求看 429 的正文
        holder = await connect()
        upgrade = {
            "Connection": "Upgrade",
            "Upgrade": "websocket",
            "Sec-WebSocket-Version": "13",
            "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ==",
            "X-Forwarded-For": IP,
        }
        async with (
            aiohttp.ClientSession() as http,
            http.get(
                f"http://127.0.0.1:{port}/hetu/{INSTANCE}", headers=upgrade
            ) as response,
        ):
            result["status"] = response.status
            result["body"] = await response.text()
            result["retry_after"] = response.headers.get("Retry-After")
        await holder.close()
        await _poll(lambda: anonymous.count(IP) == 0)

    server.websocket(
        f"/hetu/{INSTANCE}", routine, extra_headers={"X-Forwarded-For": IP}
    )
    assert result == {
        "while_open": 1,
        "status": 429,
        "body": "Too Many Anonymous Connections",
        "retry_after": None,
    }
