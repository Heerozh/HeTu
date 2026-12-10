"""
进程级运行统计：各处埋点只做加法，`hetu.server.stats.stats_task` 每 `STATS_INTERVAL` 秒取走一次
（`STATS.drain()`）、打一行日志。设计稿 docs/superpowers/specs/2026-12-06-periodic-stats-design.md。

一个 worker 一个事件循环，埋点都在事件循环里，不加锁。没开统计时没人取，累计量只增：按 System
名记的两张表以 System 个数为上限，其余是几个数。

@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024-2026, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com

Process-wide runtime counters. Hooks only add; the stats task drains them every
`STATS_INTERVAL` seconds into one log line.
"""

from typing import Any


class Stats:
    """一个进程的累计量；`drain()` 取走这一窗口的并清零。"""

    def __init__(self) -> None:
        self._reset()

    def _reset(self) -> None:
        # System 名 → [次, 秒, 最长秒, 冲突, 失败]
        self.sys: dict[str, list[Any]] = {}
        # 未来调用的 System 名 → [条, 晚的秒数之和, 最晚秒]
        self.future: dict[str, list[Any]] = {}
        # 发出的 updt 推送 / 其余帧：[帧, 字节]
        self.push = [0, 0]
        self.reply = [0, 0]
        # 因推送额度（SERVER_SEND_LIMITS）被延后发出的推送：[帧, 延后秒数之和, 最长延后秒]
        self.throttle: list[Any] = [0, 0.0, 0.0]
        # 单个连接的待发区被取走时攒着的行数：窗口里的最大值
        self.outbox = 0
        # 订阅 hub 有活的 tick：[个, 秒]
        self.hub: list[Any] = [0, 0.0]
        # Redis 连接池满了排队：[次, 秒, 最长秒, 超时]
        self.pool: list[Any] = [0, 0.0, 0.0, 0]

    def system(self, name: str, seconds: float, races: int, failed: bool) -> None:
        """一次 System 调用结束（返回或抛出），重试算在同一次里"""
        s = self.sys.get(name)
        if s is None:
            s = self.sys[name] = [0, 0.0, 0.0, 0, 0]
        s[0] += 1
        s[1] += seconds
        s[2] = max(s[2], seconds)
        s[3] += races
        if failed:
            s[4] += 1

    def future_late(self, name: str, late: float) -> None:
        """取出了一条未来调用：late = 取出时刻 − 它到期的时刻"""
        f = self.future.get(name)
        if f is None:
            f = self.future[name] = [0, 0.0, 0.0]
        f[0] += 1
        f[1] += late
        f[2] = max(f[2], late)

    def pushed(self, nbytes: int) -> None:
        self.push[0] += 1
        self.push[1] += nbytes

    def replied(self, nbytes: int) -> None:
        self.reply[0] += 1
        self.reply[1] += nbytes

    def throttled(self, seconds: float) -> None:
        """发出了一帧因推送额度被延后的推送：seconds = 取走时刻 − 它开始等的时刻"""
        t = self.throttle
        t[0] += 1
        t[1] += seconds
        t[2] = max(t[2], seconds)

    def outbox_rows(self, rows: int) -> None:
        """一个连接的待发区被取走时攒着 rows 行（记窗口里的最大值）"""
        self.outbox = max(self.outbox, rows)

    def hub_tick(self, seconds: float) -> None:
        self.hub[0] += 1
        self.hub[1] += seconds

    def pool_wait(self, seconds: float, timeout: bool = False) -> None:
        """连接池满了排了一次队：拿到连接或等满超时"""
        p = self.pool
        p[0] += 1
        p[1] += seconds
        p[2] = max(p[2], seconds)
        if timeout:
            p[3] += 1

    def drain(self) -> dict[str, Any]:
        """取走这一窗口的累计量（秒保留 4 位小数），并清零"""
        out = {
            "hub": [self.hub[0], round(self.hub[1], 4)],
            "push": self.push,
            "reply": self.reply,
            "throttle": [
                self.throttle[0],
                round(self.throttle[1], 4),
                round(self.throttle[2], 4),
            ],
            "outbox": self.outbox,
            "pool": [
                self.pool[0],
                round(self.pool[1], 4),
                round(self.pool[2], 4),
                self.pool[3],
            ],
            "sys": {
                k: [v[0], round(v[1], 4), round(v[2], 4), v[3], v[4]]
                for k, v in self.sys.items()
            },
            "future": {
                k: [v[0], round(v[1], 4), round(v[2], 4)]
                for k, v in self.future.items()
            },
        }
        self._reset()
        return out


STATS = Stats()
