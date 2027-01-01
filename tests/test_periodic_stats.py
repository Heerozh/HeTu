"""
周期统计（STATS_INTERVAL）：累计量、配置校验、统计行的格式、只在配置了时起任务。埋点本身的用例在各自模块的
测试里（test_system_executor / test_system_future / test_websocket / test_backend_redis_pool）。
设计稿 docs/superpowers/specs/2026-12-06-periodic-stats-design.md。
"""

import asyncio
import json
import logging
import time
from types import SimpleNamespace
from typing import Any, cast

import pytest

from hetu.common.stats import STATS, Stats
from hetu.server import stats as stats_server
from hetu.server.config import stats_interval
from hetu.server.runtime import WorkerRuntime


def test_stats_drain_takes_window_and_resets():
    s = Stats()
    s.system("a", 0.5, 2, False)
    s.system("a", 1.25, 0, True)
    s.future_late("b", 3.0)
    s.future_late("b", 1.0)
    s.pushed(10)
    s.replied(5)
    s.throttled(0.5)
    s.throttled(2.0)
    s.outbox_rows(30)
    s.outbox_rows(12)
    s.hub_tick(0.01)
    s.pool_wait(0.2)
    s.pool_wait(5.0, timeout=True)
    assert s.drain() == {
        "hub": [1, 0.01],
        "push": [1, 10],
        "reply": [1, 5],
        "throttle": [2, 2.5, 2.0],
        "outbox": 30,
        "pool": [2, 5.2, 5.0, 1],
        "sys": {"a": [2, 1.75, 1.25, 2, 1]},
        "future": {"b": [2, 4.0, 3.0]},
    }
    assert s.drain() == {
        "hub": [0, 0.0],
        "push": [0, 0],
        "reply": [0, 0],
        "throttle": [0, 0.0, 0.0],
        "outbox": 0,
        "pool": [0, 0.0, 0.0, 0],
        "sys": {},
        "future": {},
    }


def test_stats_interval_config():
    assert stats_interval({}) == 0
    assert stats_interval({"STATS_INTERVAL": 10}) == 10
    assert stats_interval({"STATS_INTERVAL": 0.5}) == 0.5
    for bad in (-1, True, "10", float("inf"), None):
        with pytest.raises(ValueError, match="STATS_INTERVAL"):
            stats_interval({"STATS_INTERVAL": bad})
    with pytest.raises(ValueError, match="STATS_INTERVAL"):
        WorkerRuntime({"STATS_INTERVAL": -1}, on_lease_lost=lambda: None)


class _FakeHub:
    def __init__(self, objects: int, members: int) -> None:
        self.counts = (objects, members)

    def stats_(self) -> tuple[int, int]:
        return self.counts


async def test_stats_task_logs_one_line_per_interval(monkeypatch, caplog):
    """一个窗口一行：前缀 + 紧凑 JSON，窗口量取走后清零；同一个 hub 挂在几个后端名下只数一次"""
    monkeypatch.setattr(stats_server, "LAG_PERIOD", 0.05)
    hub = _FakeHub(3, 7)
    runtime = SimpleNamespace(
        snowflake_lease=SimpleNamespace(worker_id=12),
        live_connections={object(), object()},
        backends={
            "default": SimpleNamespace(sub_hub_=hub),
            "main": SimpleNamespace(sub_hub_=hub),
            "idle": SimpleNamespace(sub_hub_=None),
        },
        table_managers={},
    )
    caplog.set_level(logging.INFO, logger="HeTu.stats")
    task = asyncio.create_task(stats_server.stats_task(cast(Any, runtime), 0.3))
    try:
        await asyncio.sleep(0.1)
        STATS.system("sys_a", 0.02, 1, False)
        STATS.pushed(100)
        async with asyncio.timeout(3):
            while not caplog.records:
                await asyncio.sleep(0.02)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    msg = caplog.records[0].getMessage()
    assert msg.startswith(stats_server.PREFIX)
    line = json.loads(msg.removeprefix(stats_server.PREFIX))
    assert line["w"] == 12
    assert abs(line["t"] - time.time()) < 5
    assert line["conn"] == 2
    assert line["subs"] == [3, 7]
    assert line["due"] == 0
    assert line["sys"] == {"sys_a": [1, 0.02, 0.02, 1, 0]}
    assert line["push"] == [1, 100]
    assert 0.3 <= line["dt"] < 1.0
    assert line["cpu"] >= 0
    assert len(line["lag"]) == 2
    assert STATS.sys == {}  # 取走了


async def test_stats_due_follows_the_future_clock(monkeypatch):
    """`due` 按未来调用的钟数：换了钟（测试服快进）还按墙钟数的话，积压就对不上"""
    from hetu.system.future import set_future_clock

    seen: list[float] = []

    async def fake_count_due(_runtime, now: float) -> int:
        seen.append(now)
        return 0

    monkeypatch.setattr(stats_server, "LAG_PERIOD", 0.01)
    monkeypatch.setattr(stats_server, "count_due", fake_count_due)
    runtime = SimpleNamespace(snowflake_lease=None, live_connections=(), backends={})
    set_future_clock(lambda: 3_000_000_000.0)
    try:
        task = asyncio.create_task(stats_server.stats_task(cast(Any, runtime), 0.02))
        async with asyncio.timeout(3):
            while not seen:
                await asyncio.sleep(0.01)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    finally:
        set_future_clock()
    assert seen[0] == 3_000_000_000.0


async def test_runtime_starts_stats_task_only_when_configured(monkeypatch):
    started: list[float] = []

    async def fake_stats_task(_runtime, interval):
        started.append(interval)

    async def fake_future_call_task(_runtime):
        pass

    from hetu.server import runtime as runtime_module

    monkeypatch.setattr(runtime_module, "stats_task", fake_stats_task)
    monkeypatch.setattr(runtime_module, "future_call_task", fake_future_call_task)
    for config, expect in (({}, []), ({"STATS_INTERVAL": 10}, [10])):
        started.clear()
        runtime = WorkerRuntime(config, on_lease_lost=lambda: None)
        runtime.start_background()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert started == expect
        await runtime.background.cancel_all(1)
