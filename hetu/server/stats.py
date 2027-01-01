"""
周期统计的后台任务：每 `STATS_INTERVAL` 秒把本 worker 的运行统计打成一行日志（logger `HeTu.stats`，
前缀 `📊 [Stats] ` + 紧凑 JSON），各键的含义见设计稿
docs/superpowers/specs/2026-12-06-periodic-stats-design.md §2.2，后来加的 `throttle`、`outbox` 见
docs/superpowers/specs/2026-12-10-push-throttle-design.md §3.10；用户文档在 advanced 的"可操作性可见性：重放与慢日志"一节。

@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024-2026, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com

Background task that logs this worker's runtime counters every `STATS_INTERVAL`
seconds as one line on the `HeTu.stats` logger.
"""

import asyncio
import json
import logging
import os
import time
from typing import TYPE_CHECKING, Any

from ..common.stats import STATS
from ..data.backend import RowFormat
from ..i18n import _
from ..system.future import all_future_call_tables, future_now

if TYPE_CHECKING:
    from .runtime import WorkerRuntime

logger = logging.getLogger("HeTu.stats")

PREFIX = "📊 [Stats] "
# 事件循环延迟的采样间隔（秒）：每隔这么久 sleep 一次，记醒来晚了多少
LAG_PERIOD = 0.5
# 已经到期超过这么多秒、还没被取走的未来调用才算积压（刚到期的正常也要等一下才被取）
DUE_GRACE = 1.0
# 积压每张表至多数到几条（只读 id）
DUE_COUNT_MAX = 1000


async def count_due(runtime: WorkerRuntime, now: float) -> int:
    """此刻已经到期 DUE_GRACE 秒以上、还没被取走的未来调用条数（各表相加，每张至多 DUE_COUNT_MAX）"""
    total = 0
    for tbl in all_future_call_tables(runtime):
        ids = await tbl.backend.master_or_servant.range(
            tbl,
            "scheduled",
            0,
            now - DUE_GRACE,
            DUE_COUNT_MAX,
            False,
            RowFormat.ID_LIST,
        )
        total += len(ids)
    return total


def subscription_counts(runtime: WorkerRuntime) -> list[int]:
    """[订阅对象, 成员]：本 worker 各后端的订阅 hub 相加（还没建 hub 的后端算 0）"""
    objects = members = 0
    seen: set[int] = set()
    for backend in runtime.backends.values():
        hub = backend.sub_hub_
        if hub is None or id(hub) in seen:
            continue
        seen.add(id(hub))
        n, m = hub.stats_()
        objects += n
        members += m
    return [objects, members]


async def stats_task(runtime: WorkerRuntime, interval: float) -> None:
    """
    每 interval 秒打一行统计；其间每 LAG_PERIOD 秒量一次事件循环延迟。开服之前（启动 System）攒的
    先丢掉，第一行从这里算起
    """
    STATS.drain()
    last = time.monotonic()
    cpu_last = time.process_time()
    lag_n = 0
    lag_sum = lag_max = 0.0
    failed = False
    while True:
        before = time.monotonic()
        await asyncio.sleep(LAG_PERIOD)
        now = time.monotonic()
        lag = max(0.0, now - before - LAG_PERIOD)
        lag_n += 1
        lag_sum += lag
        lag_max = max(lag_max, lag)
        if now - last < interval:
            continue
        try:
            # 先读积压：读出错时这个窗口的累计量还留着，并进下一行（dt 也跟着算两个窗口）
            due = await count_due(runtime, future_now())
            cpu = time.process_time()
            lease = runtime.snowflake_lease
            line: dict[str, Any] = {
                "t": round(time.time(), 1),
                "w": lease.worker_id if lease is not None else -1,
                "pid": os.getpid(),
                "dt": round(now - last, 3),
                "cpu": round(cpu - cpu_last, 3),
                "lag": [round(lag_sum / lag_n * 1000, 1), round(lag_max * 1000, 1)],
                "conn": len(runtime.live_connections),
                "subs": subscription_counts(runtime),
                **STATS.drain(),
                "due": due,
            }
            last, cpu_last = now, cpu
            lag_n = 0
            lag_sum = lag_max = 0.0
            logger.info(
                PREFIX + json.dumps(line, ensure_ascii=False, separators=(",", ":"))
            )
            failed = False
        except asyncio.CancelledError:
            raise
        except Exception:
            # 读积压出错（后端断线等）不能让统计停掉：记一次，下个窗口再试；连着出错只记第一次
            if not failed:
                logger.exception(_("⚠️ [📊Stats] 统计行没打出来，下个窗口再试"))
            failed = True
