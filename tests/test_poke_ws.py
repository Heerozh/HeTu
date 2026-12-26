"""
hetu.poke / on_poke 端到端：起服（tests/app_poke.py），客户端连上、登录，别处戳它，看它的 on_poke 跑没跑、以谁的身份跑。
Redis 与 SQLite 各一遍（可用 HETU_TEST_BACKENDS 过滤）。设计稿 docs/superpowers/specs/2026-12-08-connection-poke-design.md §6
"""

import asyncio
import logging
import os
import time
from contextlib import contextmanager, suppress
from typing import Any

import pytest
from fixtures.backends import ALL_BACKENDS, backend_config_by_name
from fixtures.server_harness import ServerHarness, routine_timeout_for
from websockets.exceptions import ConnectionClosedError

from hetu import webext
from hetu.endpoint.definer import EndpointDefines
from hetu.local import open_local_app
from hetu.safelogging.default import DEFAULT_LOGGING_CONFIG
from hetu.system import SystemClusters

# 独立的实例名：别的模块在同一个库里用别的应用建过表，同名实例会撞 cluster_mismatch
INSTANCE = "poke_ws"
PATH = f"/hetu/{INSTANCE}"


@contextmanager
def _preserve_loggers():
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
def poke_server(request):
    backend_name = request.param
    if backend_name not in ALL_BACKENDS:
        pytest.skip(f"HETU_TEST_BACKENDS 未包含 {backend_name}")
    config = backend_config_by_name(backend_name, request)

    SystemClusters()._clear()
    EndpointDefines()._clear()
    webext.clear()
    app_file = os.path.join(os.path.dirname(__file__), "app_poke.py")
    with _preserve_loggers():
        harness = ServerHarness(
            {
                "APP_FILE": app_file,
                "NAMESPACE": "pytest",
                "INSTANCES": [INSTANCE],
                "LISTEN": "0.0.0.0:874",
                "PACKET_LAYERS": [
                    {"type": "jsonb"},
                    {"type": "zlib"},
                    {"type": "crypto"},
                ],
                "BACKENDS": {"main": config},
                "CLIENT_SEND_LIMITS": [[100, 1]],
                "LOGGING": DEFAULT_LOGGING_CONFIG,
                "DEBUG": False,
                "WORKER_NUM": 1,
            },
            routine_timeout_for(request.node),
        )
        try:
            yield harness
        finally:
            webext.clear()


async def _rpc(client, *call) -> Any:
    await client.send(["rpc", *call])
    return await client.recv()


async def _read(harness, comp_name: str, user_id: int):
    """从 master 读一行（按 owner），没有为 None"""
    table = harness.runtime.table_managers[INSTANCE].get_table(comp_name)
    session = table.session()
    session.only_master = True
    async with session:
        return await session.using(table.comp_cls).get(owner=user_id)


async def _wait_record(harness, user_id: int, pred, timeout: float = 5.0):
    """等 on_poke 记的那一笔满足 pred"""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        rec = await _read(harness, "PokeRecord", user_id)
        if rec is not None and pred(rec):
            return rec
        if loop.time() >= deadline:
            raise AssertionError(f"等不到 on_poke 的记录：{rec}")
        await asyncio.sleep(0.02)


async def _wait_holding(client, timeout: float = 5.0) -> None:
    """等补跑的 on_poke 已经在事务里等着（它在 user_data 里打的标记，和连接共用一个 dict）"""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while (await _rpc(client, "peek", "holding"))[1]["value"] is not True:
        assert loop.time() < deadline, "on_poke 一直没开始等"
        await asyncio.sleep(0.02)


async def _assert_silent(client, seconds: float = 0.3) -> None:
    """这段时间里客户端什么都没收到：没有帧，连接也没断"""
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(client.recv(), seconds)


async def _frames(client, seconds: float) -> list[Any]:
    """这段时间里客户端收到的全部帧"""
    frames = []
    with suppress(TimeoutError):
        async with asyncio.timeout(seconds):
            while True:
                frames.append(await client.recv())
    return frames


def _call_in_other_worker(config: dict, system: str, *args) -> float:
    """
    另一个 worker：另一个线程、另一个事件循环、另一套后端连接（同 test_headless_ws），跑一个会戳人的 System。
    返回它提交并戳完的时刻（time.time()）
    """

    async def main() -> float:
        app = await open_local_app(config, instance=INSTANCE, mint_ids=False)
        try:
            await app.call_system(system, *args)
            return time.time()
        finally:
            await app.aclose()

    return asyncio.run(main())


def test_idle_connection_is_poked_from_another_worker(poke_server):
    """
    A 登录后不再调用；另一个 worker 的 System 提交后戳 A → A 的 on_poke 很快以 A 的身份跑了一次（caller、连接、
    登录时写的 user_data 都是 A 的）；全程 A 收不到多余的帧
    """
    harness = poke_server
    seen: dict[str, float] = {}

    async def routine(connect):
        observer = await connect()
        # 先建好 A 的归属行：另一个 worker 那边只改不建（不发雪花号）
        assert await _rpc(observer, "set_member", 101, 5, 0, 0.0, False) == [
            "rsp",
            "ok",
        ]
        a = await connect()
        login = await _rpc(a, "login", 101, "conn-a")
        conn_id = login[1]["conn"]
        # 登录之后补跑一次
        rec = await _wait_record(harness, 101, lambda r: r.count >= 1)
        assert int(rec.legion) == 5

        poked_at = await asyncio.to_thread(
            _call_in_other_worker, dict(harness.config), "set_member", 101, 7
        )
        rec = await _wait_record(harness, 101, lambda r: r.count >= 2)
        assert (int(rec.connection_id), str(rec.tag), int(rec.legion)) == (
            conn_id,
            "conn-a",
            7,
        )
        seen["latency"] = float(rec.ran_at) - poked_at
        await _assert_silent(a)

    harness.websocket(PATH, routine)
    assert seen["latency"] < 1.0, seen


def test_poke_inside_transaction_rolls_back_and_never_runs(poke_server):
    """在事务里戳：System 抛错回滚（release 模式以 1011 断开调用方），A 的 on_poke 不跑"""
    harness = poke_server

    async def routine(connect):
        a = await connect()
        await _rpc(a, "login", 102, "conn-a")
        await _wait_record(harness, 102, lambda r: r.count >= 1)

        poker = await connect()
        await poker.send(["rpc", "poke_in_transaction", 102])
        with pytest.raises(ConnectionClosedError) as exc_info:
            await poker.recv()
        assert exc_info.value.rcvd is not None and exc_info.value.rcvd.code == 1011

        await asyncio.sleep(0.5)
        rec = await _read(harness, "PokeRecord", 102)
        assert rec is not None and int(rec.count) == 1
        assert await _read(harness, "PokeMember", 102) is None  # 回滚了
        await _assert_silent(a, 0.1)

    harness.websocket(PATH, routine)


def test_poke_offline_user_is_a_no_op(poke_server):
    harness = poke_server

    async def routine(connect):
        client = await connect()
        assert await _rpc(client, "set_member", 999, 1) == ["rsp", "ok"]
        reply = await _rpc(client, "get_poke_record", 999)
        assert reply[1]["count"] == 0

    harness.websocket(PATH, routine)


def test_on_poke_error_keeps_the_connection(poke_server):
    """on_poke 抛错只记日志：A 不断线，之后的调用照常；改好之后再戳照常跑"""
    harness = poke_server
    errors: list[str] = []

    class _Collect(logging.Handler):
        def emit(self, record):
            if record.levelno >= logging.ERROR:
                errors.append(record.getMessage())

    async def routine(connect):
        a = await connect()
        await _rpc(a, "login", 103, "conn-a")
        await _wait_record(harness, 103, lambda r: r.count >= 1)

        # 直接挂在 HeTu.root 上：起服时的 dictConfig 关掉了它的 propagate
        handler = _Collect()
        hetu_logger = logging.getLogger("HeTu.root")
        hetu_logger.addHandler(handler)
        try:
            observer = await connect()
            await _rpc(observer, "set_member", 103, 6, 1)  # mode 1：on_poke 抛错
            loop = asyncio.get_running_loop()
            deadline = loop.time() + 5
            while not any("on_poke" in msg for msg in errors):
                assert loop.time() < deadline, "没等到 on_poke 抛错的日志"
                await asyncio.sleep(0.02)
        finally:
            hetu_logger.removeHandler(handler)

        # 登录时还没有归属行（军团号 0），抛错的那次没改到 user_data
        reply = await _rpc(a, "touch", 1)
        assert reply == ["rsp", {"value": 1, "legion": 0}]
        rec = await _read(harness, "PokeRecord", 103)
        assert rec is not None and int(rec.count) == 1

        await _rpc(observer, "set_member", 103, 6, 0)
        rec = await _wait_record(harness, 103, lambda r: r.count >= 2)
        assert int(rec.legion) == 6

    harness.websocket(PATH, routine)


def test_poked_connection_stops_receiving_old_legion_rows(poke_server):
    """A 按 user_data 里的军团号判可见：被移出军团并被戳之后，原军团新写的行不再推给 A"""
    harness = poke_server

    async def routine(connect):
        observer = await connect()
        await _rpc(observer, "set_member", 104, 5, 0, 0.0, False)
        a = await connect()
        await _rpc(a, "login", 104, "conn-a")
        await a.send(["sub", "LegionMsg", "range", "legion", 5, 5, 100])
        sub = await a.recv()
        assert sub[0] == "sub" and sub[1] is not None and sub[2] == []
        sub_id = sub[1]

        await _rpc(observer, "post_msg", 5, "m1")
        update = await asyncio.wait_for(a.recv(), 5)
        assert update[0] == "updt" and update[1] == sub_id
        ((m1, row),) = update[2].items()
        assert row["text"] == "m1"

        # 被移出军团并被戳
        await _rpc(observer, "set_member", 104, 0)
        await _wait_record(harness, 104, lambda r: int(r.legion) == 0)

        await _rpc(observer, "post_msg", 5, "m2")
        # 新行推出去之后还会补读它一次，和戳几乎同时：落在戳后面的话，m1 按新身份也看不见了，推一次它没了。除此之外什么都不能有
        for frame in await _frames(a, 0.6):
            assert list(frame) == ["updt", sub_id, {m1: None}]

    harness.websocket(PATH, routine)


def test_rpc_runs_while_on_poke_holds_its_transaction(poke_server):
    """on_poke 用自己的 ctx：它在事务里等着的时候，A 的 RPC 照常执行、不等它，各用各的 repo"""
    harness = poke_server

    async def routine(connect):
        observer = await connect()
        await _rpc(
            observer, "set_member", 105, 5, 2, 2.0, False
        )  # on_poke 在事务里等 2 秒
        a = await connect()
        await _rpc(a, "login", 105, "conn-a")  # 约一个预算之后补跑的 on_poke 开始等
        await _wait_holding(a)

        reply = await asyncio.wait_for(_rpc(a, "touch", 7), 5)
        replied = time.time()
        assert reply == ["rsp", {"value": 7, "legion": 5}]

        rec = await _wait_record(harness, 105, lambda r: r.count >= 1, timeout=10)
        assert replied < float(rec.ran_at) - 1.0, "RPC 等了 on_poke"

    harness.websocket(PATH, routine)


def test_disconnect_cancels_running_on_poke(poke_server):
    """on_poke 跑到一半时断开：先取消它、再跑 on_disconnect，它不会在 on_disconnect 之后再写库"""
    harness = poke_server

    async def routine(connect):
        observer = await connect()
        await _rpc(
            observer, "set_member", 106, 5, 2, 1.0, False
        )  # on_poke 在事务里等 1 秒
        a = await connect()
        await _rpc(a, "login", 106, "conn-a")
        await _wait_holding(a)  # 补跑的 on_poke 正在等
        await a.close()

        loop = asyncio.get_running_loop()
        deadline = loop.time() + 5
        while await _read(harness, "PokeDisconnect", 106) is None:
            assert loop.time() < deadline, "on_disconnect 没跑"
            await asyncio.sleep(0.02)
        await asyncio.sleep(1.2)
        assert await _read(harness, "PokeRecord", 106) is None

    harness.websocket(PATH, routine)
