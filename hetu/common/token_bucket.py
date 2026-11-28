"""
令牌桶限流，连接的收发频率上限（`ConnectionFloodChecker`）、按 IP 的短连接限制（`ShortConnectionLimiter`）共用
（设计稿 docs/superpowers/specs/2026-11-29-flood-limits-design.md §3.1）。

@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024-2026, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com

Token buckets for rate limiting.
"""

import math
from collections.abc import Sequence

# 判透支、判够不够时容忍的浮点误差（令牌数）：按补回速率卡点发的，不能因为 0.7 - 0.5 算成 0.19999… 被判超限
_EPSILON = 1e-9


class TokenBuckets:
    """
    一组令牌桶。每档 `[n, t]` 一个桶：最多攒 n 个令牌，每秒补回 n/t 个，一开始是满的。`take` 从每个桶各扣同样
    多，扣完有桶透支（不到 0）就算超限。所以 n 是一口气最多能用多少，n/t 是长期每秒能用多少；几档一起用时每一档
    都要满足。

    档位每次调用都要给（调用方现读，比如 `ctx.client_limits`），可以随时换：按下标对应，已经用掉、还没补回来的
    量照记（新的令牌数 = 新容量 - 已用量），新容量比已用量还小就直接透支；多出来的档从满的开始，少了的档丢掉。
    档位按值比较，就地改了列表里的数也认。时刻 `now` 由调用方给（`time.monotonic` 一类的时钟），往回走的时刻
    当作没走。

    A set of token buckets: tier ``[n, t]`` holds up to n tokens and refills n/t per
    second. Every bucket starts full; ``take`` overdraws when any bucket goes below zero.
    """

    __slots__ = ("_caps", "_limits", "_rates", "_stamp", "_tokens")

    def __init__(self) -> None:
        # 现在用着的档位（原样的 (n, t)，比较用）、各档的容量、每秒补回多少、令牌数
        self._limits: list[tuple[float, float]] = []
        self._caps: list[float] = []
        self._rates: list[float] = []
        self._tokens: list[float] = []
        # 令牌数算到了哪一刻；还没用过是 None
        self._stamp: float | None = None

    def _refill(self, now: float) -> None:
        """按现在的档位补到 now"""
        stamp = self._stamp
        if stamp is not None and now > stamp:
            elapsed = now - stamp
            caps, rates, tokens = self._caps, self._rates, self._tokens
            for i in range(len(tokens)):
                tokens[i] = min(caps[i], tokens[i] + elapsed * rates[i])
        if stamp is None or now > stamp:
            self._stamp = now

    def _same_limits(self, limits: Sequence[Sequence[float]]) -> bool:
        current = self._limits
        if len(limits) != len(current):
            return False
        for (n, t), (n0, t0) in zip(limits, current, strict=True):
            if n != n0 or t != t0:
                return False
        return True

    def _use(self, limits: Sequence[Sequence[float]]) -> None:
        """换成 limits 的档位，没变就什么也不做。调用前要先 _refill 到当前时刻"""
        if self._same_limits(limits):
            return
        old_caps, old_tokens = self._caps, self._tokens
        caps, rates, tokens = [], [], []
        for i, (n, t) in enumerate(limits):
            cap = float(n)
            caps.append(cap)
            rates.append(cap / float(t))
            # 已经用掉、还没补回来的量照记
            tokens.append(
                cap - (old_caps[i] - old_tokens[i]) if i < len(old_caps) else cap
            )
        self._limits = [(n, t) for n, t in limits]
        self._caps, self._rates, self._tokens = caps, rates, tokens

    def take(
        self,
        limits: Sequence[Sequence[float]],
        count: float,
        now: float,
        *,
        floor: float = -math.inf,
    ) -> int | None:
        """
        按 limits 的档位，在 now 这一刻从每个桶各扣 count 个。返回第一个透支的档的下标，都够就返回 None。
        透支了也照扣：欠下的要先补回来；给了 floor 时最多扣到 floor 为止（0 就是不欠账）。count 为 0 只是
        把桶补到 now（比如记下连上的时刻）。

        Take ``count`` tokens from every bucket at ``now`` (never below ``floor``); return
        the index of the first overdrawn tier, or None.
        """
        self._refill(now)
        self._use(limits)
        over = None
        tokens = self._tokens
        for i in range(len(tokens)):
            tokens[i] -= count
            if over is None and tokens[i] < -_EPSILON:
                over = i
            tokens[i] = max(tokens[i], floor)
        return over

    def wait(
        self, limits: Sequence[Sequence[float]], count: float, now: float
    ) -> float:
        """
        从 now 起还要等多少秒，每个桶才都攒够 count 个（已经够了返回 0，某档的容量比 count 还小时永远等不到，
        返回 inf）。不扣。

        Seconds until every bucket holds ``count`` tokens (0 if they already do).
        """
        self._refill(now)
        self._use(limits)
        longest = 0.0
        for cap, rate, tokens in zip(
            self._caps, self._rates, self._tokens, strict=True
        ):
            if tokens >= count - _EPSILON:
                continue
            if cap < count:
                return math.inf
            longest = max(longest, (count - tokens) / rate)
        return longest

    def full(self, now: float) -> bool:
        """
        补到 now 之后每个桶都是满的：和新建的没有区别，不用再留着。

        Whether every bucket is full again at ``now`` (no different from a new one).
        """
        self._refill(now)
        return all(
            tokens >= cap - _EPSILON
            for cap, tokens in zip(self._caps, self._tokens, strict=True)
        )
