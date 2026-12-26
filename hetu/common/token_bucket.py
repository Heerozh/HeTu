"""
令牌桶限流，连接的接收频率上限（`ConnectionFloodChecker`）、推送额度（`PushBudget`）用（设计稿
docs/superpowers/specs/2026-11-29-flood-limits-design.md §3.1、2026-12-10-push-throttle-design.md §3.2）。按 IP 的短连接
限制（`ShortConnectionLimiter`）的
档位格式、语义与它相同，但为了省内存，每个 IP 只存令牌数、自己算。

@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024-2026, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com

Token buckets for rate limiting.
"""

import copy
import logging
import math
from typing import Any

from ..i18n import _

logger = logging.getLogger("HeTu.root")

# 判透支、判够不够时容忍的浮点误差（令牌数）：按补回速率卡点发的，不能因为 0.7 - 0.5 算成 0.19999… 被判超限
_EPSILON = 1e-9


def _is_number(value: Any) -> bool:
    # bool 是 int 的子类，True 不能当成 1
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def parse_tier(tier: Any) -> tuple[float, float] | None:
    """
    一档 `[n, t]` 的容量（n）和每秒补回多少（n/t）。格式不对（不是两个数，n、t 不是有限的正数）返回 None。

    Capacity and refill rate of tier ``[n, t]``, or None if it is malformed.
    """
    try:
        n, t = tier
    except TypeError, ValueError:
        return None
    if not (_is_number(n) and _is_number(t) and 0 < n < math.inf and 0 < t < math.inf):
        return None
    return float(n), float(n) / float(t)


class TokenBuckets:
    """
    一组令牌桶。每档 `[n, t]` 一个桶：最多攒 n 个令牌，每秒补回 n/t 个，一开始是满的。`take` 从每个桶各扣同样
    多，扣完有桶透支（不到 0）就算超限。所以 n 是一口气最多能用多少，n/t 是长期每秒能用多少；几档一起用时每一档
    都要满足。

    档位每次调用都要给（调用方现读，比如 `ctx.client_limits`），可以随时换：按下标对应，已经用掉、还没补回来的
    量照记（新的令牌数 = 新容量 - 已用量），新容量比已用量还小就直接透支；多出来的档从满的开始，少了的档丢掉。
    档位按值比较，就地改了列表里的数也认。格式不对的档（System 里改错了，比如 t 为 0）不生效、记一条错误，同以前
    t 为 0 的档；整个不是列表的话所有档都不生效。时刻 `now` 由调用方给（`time.monotonic` 一类的时钟），往回走的
    时刻当作没走。

    A set of token buckets: tier ``[n, t]`` holds up to n tokens and refills n/t per
    second. Every bucket starts full; ``take`` overdraws when any bucket goes below zero.
    """

    __slots__ = ("_caps", "_limits", "_rates", "_stamp", "_tokens")

    def __init__(self) -> None:
        # 现在用着的档位（调用方给的原样拷一份，比较用）、各档的容量、每秒补回多少、令牌数。不生效的档容量和令牌数
        # 是无穷大、补回 0
        self._limits: Any = []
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

    def _use(self, limits: Any) -> None:
        """换成 limits 的档位，没变就什么也不做（按值比较，任何内容都不抛异常）。调用前要先 _refill 到当前时刻"""
        if limits == self._limits:
            return
        try:
            tiers = list(limits)
        except TypeError:
            tiers = None
        old_caps, old_tokens = self._caps, self._tokens
        caps, rates, tokens = [], [], []
        bad = []
        for i, tier in enumerate(tiers or ()):
            parsed = parse_tier(tier)
            if parsed is None:
                bad.append(tier)
                caps.append(math.inf)
                rates.append(0.0)
                tokens.append(math.inf)
                continue
            cap, rate = parsed
            caps.append(cap)
            rates.append(rate)
            if i < len(old_caps) and old_caps[i] < math.inf:
                # 已经用掉、还没补回来的量照记
                tokens.append(cap - (old_caps[i] - old_tokens[i]))
            else:
                tokens.append(cap)
        if bad or tiers is None:
            logger.error(
                _(
                    "❌ [📞Endpoint] 频率上限的档位格式不对，这几档不生效：{bad}"
                    "（每档要是 [n, t]，n、t 都是正数）。档位：{limits!r}"
                ).format(bad=bad if tiers is not None else limits, limits=limits)
            )
        self._limits = copy.deepcopy(limits)
        self._caps, self._rates, self._tokens = caps, rates, tokens

    def take(self, limits: Any, count: float, now: float) -> int | None:
        """
        按 limits 的档位，在 now 这一刻从每个桶各扣 count 个。返回第一个透支的档的下标，都够就返回 None。
        透支了也照扣：欠下的要先补回来。count 为 0 只是把桶补到 now（比如记下连上的时刻）。

        Take ``count`` tokens from every bucket at ``now``; return the index of the first
        overdrawn tier, or None.
        """
        self._refill(now)
        self._use(limits)
        over = None
        tokens = self._tokens
        for i in range(len(tokens)):
            tokens[i] -= count
            if over is None and tokens[i] < -_EPSILON:
                over = i
        return over

    def try_take(self, limits: Any, count: float, now: float) -> bool:
        """
        同 `take`，但有桶会透支时一个都不扣，返回假。

        Like `take`, but takes nothing and returns False if any bucket would overdraw.
        """
        self._refill(now)
        self._use(limits)
        tokens = self._tokens
        for left in tokens:
            if left - count < -_EPSILON:
                return False
        for i in range(len(tokens)):
            tokens[i] -= count
        return True

    def wait(self, limits: Any, count: float, now: float) -> float:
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

    def available(self, limits: Any, now: float) -> float:
        """
        按 limits 的档位，在 now 这一刻最多能扣几个而每个桶都不透支：各桶令牌数的最小值，向下取整，不到 0 算 0；没有生效
        的档时是 inf。容量不到 1 的档（比如 `[0.5, 1]`）满着时算能扣 1 个，不然永远凑不够一个；扣完透支，要等它再满，
        长期速率仍是 n/t。不扣。推送额度（`PushBudget`）用。

        How many could be taken at ``now`` without overdrawing any bucket (inf when no
        tier is in effect). A tier whose capacity is below one counts as one when full.
        """
        self._refill(now)
        self._use(limits)
        least = math.inf
        for cap, tokens in zip(self._caps, self._tokens, strict=True):
            if cap == math.inf:
                continue  # 不生效的档
            if cap < 1:
                have = 1.0 if tokens >= cap - _EPSILON else 0.0
            else:
                have = float(math.floor(tokens + _EPSILON))
            least = min(least, have)
        return max(least, 0.0)

    def wait_available(self, limits: Any, now: float) -> float:
        """
        从 now 起还要等多少秒才能扣 1 个（`available` ≥ 1），现在就能扣返回 0。容量不到 1 的档要等到满。不扣。
        与 `available` 用同一个容差：等了返回的这么久，`available` 一定 ≥ 1。

        Seconds until one could be taken (``available`` ≥ 1), 0 if it already can.
        """
        self._refill(now)
        self._use(limits)
        longest = 0.0
        for cap, rate, tokens in zip(
            self._caps, self._rates, self._tokens, strict=True
        ):
            need = min(1.0, cap)
            if tokens >= need - _EPSILON:
                continue
            longest = max(longest, (need - tokens) / rate)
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
