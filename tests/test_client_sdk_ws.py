"""
Python 客户端（hetu_client，ClientSDK/python）对真服务器的端到端测试：ServerHarness + tests/app.py，Redis 与
SQLite 各跑一遍（可用 HETU_TEST_BACKENDS 过滤）。设计稿
docs/superpowers/specs/2026-12-06-python-client-sdk-design.md §9.2。

每个用例用不同的 uid：Redis 是整个会话共用的容器，用例之间的行不清。tests/app.py 的 System 返回普通值时
服务端只回 "ok"（只有 ResponseToClient 才回内容），数值都从订阅的本地数据里看。
"""

import asyncio
import logging
import os
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any

import aiohttp
import hetu_client
import pytest
from fixtures.backends import ALL_BACKENDS, backend_config_by_name
from fixtures.server_harness import ServerHarness, routine_timeout_for

from hetu import webext
from hetu.endpoint.definer import EndpointDefines
from hetu.safelogging.default import DEFAULT_LOGGING_CONFIG
from hetu.system import SystemClusters

# 独立 instance：全局 System 注册表在会话内会累积，和别的模块的 instance 同名会撞 cluster_mismatch
INSTANCE = "client_sdk"
PATH = f"/hetu/{INSTANCE}"
# 同 C# SDK 的 HeTuClientBase.TrySendProbe（tests/test_sdk_probe_contract.py 从服务端一侧钉着）
PROBE = ["sub", "Connection", "get", "id", 0]


@contextmanager
def _preserve_loggers() -> Iterator[None]:
    """建 harness 会 dictConfig(LOGGING)，退出时把改过的 logger 恢复原样（同 test_headless_ws）"""
    names = (None, "HeTu.root", "HeTu.replay")
    saved = {}
    for name in names:
        lg = logging.getLogger(name)
        saved[name] = (lg.level, lg.propagate, list(lg.handlers))
    try:
        yield
    finally:
        for name, (level, propagate, handlers) in saved.items():
            lg = logging.getLogger(name)
            lg.setLevel(level)
            lg.propagate = propagate
            lg.handlers[:] = handlers


@pytest.fixture(params=["redis", "sqlite"])
def make_server(request, tmp_path) -> Iterator[Callable[..., ServerHarness]]:
    """返回 make(**配置覆盖)：每次建一个新的 harness。sqlite 每个用例一个新库"""
    backend_name = request.param
    if backend_name not in ALL_BACKENDS:
        pytest.skip(f"HETU_TEST_BACKENDS 未包含 {backend_name}")
    if backend_name == "sqlite":
        backend = {"type": "sqlite", "master": f"sqlite:///{tmp_path / 'sdk.db'}"}
    else:
        backend = backend_config_by_name(backend_name, request)
    app_file = os.path.join(os.path.dirname(__file__), "app.py")

    def make(*, auth_key: str | None = None, **overrides: Any) -> ServerHarness:
        SystemClusters()._clear()
        EndpointDefines()._clear()
        webext.clear()
        crypto: dict[str, Any] = {"type": "crypto"}
        if auth_key:
            crypto["auth_key"] = auth_key
        config = {
            "APP_FILE": app_file,
            "NAMESPACE": "pytest",
            "INSTANCES": [INSTANCE],
            "LISTEN": "127.0.0.1:0",
            "PACKET_LAYERS": [{"type": "jsonb"}, {"type": "zlib"}, crypto],
            "BACKENDS": {"main": backend},
            "LOGGING": DEFAULT_LOGGING_CONFIG,
            "DEBUG": False,
            "WORKER_NUM": 1,
        }
        config.update(overrides)
        return ServerHarness(config, routine_timeout_for(request.node))

    with _preserve_loggers():
        try:
            yield make
        finally:
            webext.clear()


def _values(sub: hetu_client.IndexSubscription) -> list[int]:
    return [row["value"] for row in sub.rows.values()]


@pytest.mark.timeout(60)
def test_login_call_and_subscriptions(make_server):
    async def routine(url: str) -> None:
        async with hetu_client.connect(url) as c:
            assert await c.call_system("login", 101) == {"id": 101}
            sub = await c.watch_range("RLSComp", "owner", 101, 101, 1)
            assert sub is not None and sub.rows == {}
            assert await c.call_system("add_rls_comp_value", 5) == "ok"
            await sub.wait_for(lambda rows: _values(sub) == [105], timeout=5)
            # 等推送的调用：返回时本地数据已经更新
            await c.call_system_await_push("add_rls_comp_value", 1)
            assert _values(sub) == [106]
            row = await c.watch_row("RLSComp", "owner", 101)
            assert row is not None and row.data is not None
            assert row.data["value"] == 106
            assert await c.watch_row("RLSComp", "owner", 999) is None
            assert c.frames_received > 0 and c.bytes_received > 0

    make_server().client(PATH, routine)


@pytest.mark.timeout(60)
def test_rejects_and_release_failures(make_server):
    async def routine(url: str) -> None:
        async with hetu_client.connect(url) as c:
            await c.call_system("login", 102)
            await c.call_system("rate_limited_add", 1)
            with pytest.raises(hetu_client.CallRejected) as rej:
                await c.call_system("rate_limited_add", 1)
            assert rej.value.code == "RATE_LIMITED"
            with pytest.raises(hetu_client.CallRejected) as rej:
                await c.call_system("guarded_add", -1)
            assert rej.value.code == "NEGATIVE"
            # release 模式：System 抛异常，服务端以 1011 断开
            with pytest.raises(hetu_client.ConnectionClosed) as closed:
                await c.call_system("crashing_system")
            assert closed.value.code == hetu_client.CloseCode.INTERNAL_ERROR
        async with hetu_client.connect(url) as c:
            with pytest.raises(hetu_client.ConnectionClosed) as closed:
                await c.call_system("no_such_system")
            assert closed.value.rejected and closed.value.terminal

    make_server().client(PATH, routine)


@pytest.mark.timeout(60)
def test_debug_server_sends_err_frames(make_server):
    async def routine(url: str) -> None:
        async with hetu_client.connect(url) as c:
            await c.call_system("login", 103)
            with pytest.raises(hetu_client.CallFailed) as failed:
                await c.call_system("crashing_system")
            assert "boom for test" in str(failed.value.reason)
            assert await c.call_system("add_rls_comp_value", 1) == "ok"  # 连接还在

    make_server(DEBUG=True).client(PATH, routine)


@pytest.mark.timeout(60)
def test_table_subscription_and_probe(make_server):
    async def routine(url: str) -> None:
        async with hetu_client.connect(url) as c:
            await c.call_system("login", 104)
            names = await c.watch_table("PublicNames")
            assert names is not None
            await c.call_system("set_public_name", 104, "Carol")
            await names.wait_for(
                lambda rows: any(r["name"] == "Carol" for r in rows.values()), timeout=5
            )
            await c.call_system("set_public_name", 104, "")  # 空名字 = 删除
            await names.wait_for(
                lambda rows: all(r["owner"] != 104 for r in rows.values()), timeout=5
            )
            assert await c.watch_table("RLSComp") is None  # 没声明 table_sub
            assert await c.send_raw(PROBE, expect_reply=True) == ["sub", None, None]
            assert await c.call_system("add_rls_comp_value", 1) == "ok"  # 探活不断连接

    make_server().client(PATH, routine)


@pytest.mark.timeout(60)
def test_second_login_kicks_the_first_connection(make_server):
    async def routine(url: str) -> int:
        first = await hetu_client.connect(url)
        await first.call_system("login", 105)
        async with hetu_client.connect(url) as second:
            await second.call_system("login", 105)  # tests/app.py 的 login 缺省顶号
            code = await asyncio.wait_for(first.wait_closed(), 20)
        await first.close()
        return code

    assert make_server().client(PATH, routine) == hetu_client.CloseCode.KICKED


@pytest.mark.timeout(60)
def test_auth_key_handshake(make_server):
    async def routine(url: str) -> None:
        async with hetu_client.connect(url, auth_key="secret") as c:
            assert await c.call_system("login", 106) == {"id": 106}
        with pytest.raises(hetu_client.HandshakeError):
            await hetu_client.connect(url, auth_key="wrong")
        with pytest.raises(hetu_client.HandshakeError):
            await hetu_client.connect(url)  # 未签名的旧格式

    make_server(auth_key="secret").client(PATH, routine)


@pytest.mark.timeout(60)
def test_anonymous_limit_refuses_the_upgrade(make_server):
    # 回环地址不受限：经 PROXIES_COUNT + X-Forwarded-For 装成外部 IP（同 test_short_connection_limit）
    fake_ip = {"X-Forwarded-For": "198.51.100.9"}

    async def routine(url: str) -> None:
        async with hetu_client.connect(url, headers=fake_ip):
            with pytest.raises(hetu_client.ConnectRefused) as refused:
                await hetu_client.connect(url, headers=fake_ip)
            assert refused.value.status == 429

    make_server(MAX_ANONYMOUS_CONNECTION_BY_IP=1, PROXIES_COUNT=1).client(PATH, routine)


@pytest.mark.timeout(120)
def test_many_connections_in_one_loop(make_server):
    """一个事件循环、一个共用的 ClientSession 开 120 条：超过 aiohttp 缺省的 100 条名额，要 limit=0"""

    async def routine(url: str) -> None:
        connector = aiohttp.TCPConnector(limit=0)
        async with aiohttp.ClientSession(connector=connector) as http:

            async def one(uid: int) -> None:
                c = await hetu_client.connect(url, session=http)
                await c.call_system("login", uid)
                sub = await c.watch_range("RLSComp", "owner", uid, uid, 1)
                assert sub is not None
                await c.call_system_await_push("add_rls_comp_value", 1)
                # 等推送的调用是尽力而为。这里服务端和 120 个客户端挤在一个事件循环里，每次写入还叫醒全部
                # 120 个退化成区间的订阅重读，CI 上会落进设计稿 2026-10-10-rpcs-sync §6 的退化场景
                # （SQLite 的通知晚于栅栏才进队列），sync 先于推送（PR #257 的 CI 挂过一次）。本用例测的是
                # 连接数，推送限时等到就行；返回时已经合并的保证由 test_await_push_events_fire_before_return 测
                await sub.wait_for(
                    lambda rows: [r["value"] for r in rows.values()] == [101],
                    timeout=10,
                )
                await c.close()

            await asyncio.gather(*(one(uid) for uid in range(1000, 1120)))

    make_server().client(PATH, routine)


def _value(sub: hetu_client.RowSubscription) -> Any:
    assert sub.data is not None
    return sub.data["value"]


@pytest.mark.timeout(60)
def test_await_push_events_fire_before_return(make_server):
    """
    等推送的调用返回时，这次调用改到的本连接订阅已经发过事件（对照 C# headless 的 AwaitPushIntegrationTests）：
    行改值、行进出区间；私有订阅（RLSComp 按 owner 做 RLS）与共享订阅（IndexComp1 不做 RLS，同一查询在 worker
    内共用一个订阅对象），以及别的连接先订着同一查询。IndexComp1 的各个区间互不重叠
    """

    async def routine(url: str) -> None:
        events: list[str] = []

        async def seen_on_return(c: hetu_client.HeTuClient, system: str, *args: Any):
            """调用返回那一刻已经发生的订阅事件"""
            events.clear()
            await c.call_system_await_push(system, *args, timeout=10)
            return list(events)

        async with hetu_client.connect(url) as c, hetu_client.connect(url) as other:
            await c.call_system("login", 201)
            await other.call_system("login", 202)

            # 行订阅、私有：改值
            await c.call_system_await_push("add_rls_comp_value", 1)  # 建行
            mine = await c.watch_row("RLSComp", "owner", 201)
            assert mine is not None
            want = _value(mine) + 5
            mine.on_update(lambda h: events.append(f"update {_value(h)}"))
            assert f"update {want}" in await seen_on_return(c, "add_rls_comp_value", 5)

            # 行订阅、共享：改值
            await c.call_system_await_push("client_index_upsert_test", 201, 201.0)
            shared = await c.watch_row("IndexComp1", "owner", 201)
            assert shared is not None
            shared.on_update(lambda h: events.append(f"update {_value(h)}"))
            seen = await seen_on_return(c, "client_index_upsert_test", 201, 201.5)
            assert "update 201.5" in seen

            # 区间订阅、私有：还没有行，第一次写入建行即进区间
            band = await other.watch_range("RLSComp", "owner", 202, 202, 10)
            assert band is not None and band.rows == {}
            band.on_insert(lambda h, rid, r: events.append(f"insert {r['owner']}"))
            assert "insert 202" in await seen_on_return(other, "add_rls_comp_value", 1)

            # 区间订阅、共享：行进区间
            entering = await c.watch_range("IndexComp1", "value", 210.0, 211.0, 10)
            assert entering is not None and entering.rows == {}
            entering.on_insert(lambda h, rid, r: events.append(f"insert {r['owner']}"))
            seen = await seen_on_return(c, "client_index_upsert_test", 210, 210.0)
            assert "insert 210" in seen

            # 区间订阅、共享：改出区间、再改回来
            await c.call_system_await_push("client_index_upsert_test", 220, 220.0)
            moving = await c.watch_range("IndexComp1", "value", 220.0, 221.0, 10)
            assert moving is not None
            (rid,) = moving.rows
            moving.on_delete(lambda h, i: events.append(f"delete {i}"))
            moving.on_insert(lambda h, i, r: events.append(f"insert {i}"))
            seen = await seen_on_return(c, "client_index_upsert_test", 220, 230.0)
            assert f"delete {rid}" in seen
            seen = await seen_on_return(c, "client_index_upsert_test", 220, 220.5)
            assert f"insert {rid}" in seen

            # 别的连接先订、本连接后订同一查询：本连接加入它的共享订阅
            await c.call_system_await_push("client_index_upsert_test", 240, 240.0)
            assert await other.watch_range("IndexComp1", "value", 240.0, 241.0, 10)
            joined = await c.watch_range("IndexComp1", "value", 240.0, 241.0, 10)
            assert joined is not None
            (rid,) = joined.rows
            joined.on_update(lambda h, i, r: events.append(f"update {r['value']}"))
            joined.on_delete(lambda h, i: events.append(f"delete {i}"))
            seen = await seen_on_return(c, "client_index_upsert_test", 240, 240.5)
            assert "update 240.5" in seen
            seen = await seen_on_return(c, "client_index_upsert_test", 240, 250.0)
            assert f"delete {rid}" in seen

    make_server().client(PATH, routine)


@pytest.mark.timeout(60)
def test_client_close_is_a_normal_close(make_server):
    """
    主动 close 报 1000。aiohttp 在别的任务卡在 receive() 时 close，先让那次 receive 返回 CLOSING，这时还没有
    close 码：读循环据此收尾的话，主动关闭会被报成 1006
    """

    async def routine(url: str) -> None:
        codes: list[int] = []

        class Hook(hetu_client.Observer):
            def on_closed(self, code: int) -> None:
                codes.append(code)

        c = await hetu_client.connect(url, observer=Hook())
        await c.call_system("login", 301)
        await asyncio.sleep(0.05)  # 读循环卡在 receive() 里
        await c.close()
        assert c.close_code == 1000 and await c.wait_closed() == 1000
        assert codes == [1000]

    make_server().client(PATH, routine)
