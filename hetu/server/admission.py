"""
升级 WebSocket 之前按 IP 把关的两个限制，都只在本 worker 的内存里算、不碰后端，与 Web 框架无关：

- 按 IP 限短连接（`ShortConnectionLimiter`，设计稿 docs/superpowers/specs/2026-11-29-flood-limits-design.md §4）：
  活不到 SHORT_CONNECTION_SECONDS 秒就断开的连接（关服断开的、连接建立之前服务器自己出错的不算），每条从它的 IP 扣
  一次额度；额度用完之前，这个 IP 的新连接在升级 WebSocket 之前就被拒（HTTP 429）。适配层在升级之前查
  `retry_after`，`serve_connection` 断开时调 `closed`。
- 同一 IP 的匿名连接数（`AnonymousConnectionLimiter`，设计稿
  docs/superpowers/specs/2026-11-29-lazy-connection-row-design.md §3.5）：还没登录的连接每个 IP 最多
  MAX_ANONYMOUS_CONNECTION_BY_IP 个，到了上限新连接在升级之前就被拒（HTTP 429）。适配层在升级之前占名额，连接登录
  成功或者处理函数结束时还回去。

@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024-2026, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com

Per-IP admission limits checked before the WebSocket upgrade, kept in worker memory.
"""

import contextlib
import ipaddress
import logging
import time
from collections.abc import Callable, Iterator, Mapping
from typing import Any

from ..endpoint import connection
from ..i18n import _
from .config import max_anonymous_connections, rate_limits, short_connection_seconds

logger = logging.getLogger("HeTu.root")

# 按 close 码免记的只有关服（1001）：是服务器要关。服务器出错（1011）不按码免记：处理消息时出了意外的异常也是
# 1011，客户端发一条畸形的消息、给 System 传个类型不对的参数就能要到。连接建立之前服务器自己出错（初始化失败），
# 由 serve_connection 用 exempt 标明
EXEMPT_CLOSE_CODES = frozenset({connection.CLOSE_GOING_AWAY})
# IPv6 按这么长的前缀算一个"IP"：一个用户（家宽、手机、云主机）一般拿到一整个 /64，按完整地址的话，换一个地址
# 就是一个满的新桶
IPV6_PREFIX = 64
# 认不出是 IP 的地址（代理头里 _ 开头的混淆标识之类）按原样当 key，只取前这么多个字符
MAX_KEY_LENGTH = 64
# 最多每隔多少秒清理一次补满了的 IP
PRUNE_INTERVAL = 60.0
# 最多记多少个 IP（每个约两百字节）。满了直接删最早扣过的，不扫表
MAX_ENTRIES = 10_000
# 同一个 IP 的"短连接太多"警告最多每隔这么多秒记一条：一直在刷的 IP 每次补回 1 个又被扣空都会再空一次
WARN_INTERVAL = 600.0
# 判断够不够 1 个、满没满时容忍的浮点误差（令牌数），同 TokenBuckets
_EPSILON = 1e-9
# 每个 IP 的状态 [算到的时刻, 上次警告的时刻, 各档的令牌数...] 里令牌数从这一项开始
_TOKENS = 2


class ShortConnectionLimiter:
    """
    每个 IP 一组令牌桶（档位 `limits`，格式和语义同 CLIENT_SEND_LIMITS：每档 `[n, t]` 最多攒 n 个、每秒补回 n/t
    个，见 `TokenBuckets`）。

    - `closed`：一条连接断开了。活不到 `short_seconds` 秒、不是以 `EXEMPT_CLOSE_CODES`（关服）断开的、调用方也没
      标明免记（`exempt`，连接建立之前服务器自己出错）的，从它的 IP 扣 1 个（`charge`）。扣到 0 为止、不欠账：
      网络抖动时一批短连接扣不出长时间的封锁，被拒最多等一个补回周期。
    - `retry_after`：这个 IP 的新连接现在能不能进来。能进来返回 0，不能返回还要等多少秒。只看不扣：只给短连接扣
      额度，正常玩家的长连接、NAT 后面一群人同时连、大家一起重连都不受影响。
    - 本机地址（`localhost`、回环地址，见 `connection.is_local_address`）不限，同 MAX_ANONYMOUS_CONNECTION_BY_IP；
      `limits` 为空时不限。IPv6 按 /64 前缀算一个 IP（`bucket_key`）。

    表里只存还没补满的 IP，每个 IP 只存 `[算到的时刻, 上次警告的时刻, 各档的令牌数...]`，档位的容量、补回速度整个
    限制器共用一份。额度用完时记警告，同一个 IP 最多每 `WARN_INTERVAL` 秒一条。
    每 `PRUNE_INTERVAL` 秒最多清理一次补满了的（和新来的没区别）；最多存 `max_entries` 个，满了直接删最早扣过的，
    不扫表。每个 worker 各算一份：同一个 IP 的连接落在哪个 worker 是随机的，N 个 worker 就是 N 份额度，要全局精确
    的限制在网关上做。

    Per-IP token buckets charged by short-lived connections; new connections from an IP
    whose buckets are empty are turned away before the WebSocket upgrade.
    """

    def __init__(
        self,
        limits: list[list[Any]],
        short_seconds: float,
        *,
        clock: Callable[[], float] = time.monotonic,
        max_entries: int = MAX_ENTRIES,
    ) -> None:
        self.limits = limits
        self.short_seconds = short_seconds
        self.clock = clock
        self._max_entries = max_entries
        self._caps = tuple(float(n) for n, _t in limits)
        self._rates = tuple(float(n) / float(t) for n, t in limits)
        # IP -> [算到的时刻, 上次警告的时刻, 各档的令牌数...]。按最近一次扣的先后排（再扣一次就挪到最后），满了从
        # 最前面删
        self._states: dict[str, list[float]] = {}
        self._last_prune = clock()

    @classmethod
    def from_config(cls, config: Mapping[str, Any]) -> ShortConnectionLimiter:
        """按配置项 SHORT_CONNECTION_LIMITS_BY_IP、SHORT_CONNECTION_SECONDS 建，配置不对抛 ValueError"""
        return cls(
            rate_limits(config, "SHORT_CONNECTION_LIMITS_BY_IP"),
            short_connection_seconds(config),
        )

    def __len__(self) -> int:
        return len(self._states)

    def __contains__(self, ip: object) -> bool:
        return isinstance(ip, str) and bucket_key(ip) in self._states

    def _exempt(self, ip: str) -> bool:
        return not self.limits or connection.is_local_address(ip)

    def _refill(self, state: list[float], now: float) -> None:
        elapsed = now - state[0]
        if elapsed <= 0:
            return
        rates = zip(self._caps, self._rates, strict=True)
        for i, (cap, rate) in enumerate(rates, _TOKENS):
            state[i] = min(cap, state[i] + elapsed * rate)
        state[0] = now

    def _wait(self, state: list[float]) -> float:
        """补到当前时刻之后，还要等多少秒每档才都攒够 1 个"""
        longest = 0.0
        for i, rate in enumerate(self._rates, _TOKENS):
            if state[i] < 1 - _EPSILON:
                longest = max(longest, (1 - state[i]) / rate)
        return longest

    def _full(self, state: list[float]) -> bool:
        caps = enumerate(self._caps, _TOKENS)
        return all(state[i] >= cap - _EPSILON for i, cap in caps)

    def retry_after(self, ip: str) -> float:
        """
        这个 IP 的新连接现在能不能进来：能进来返回 0，不能返回还要等多少秒（大于 0）。只看不扣。

        0 if a new connection from ``ip`` may come in, otherwise the seconds to wait.
        """
        if self._exempt(ip):
            return 0.0
        state = self._states.get(bucket_key(ip))
        if state is None:
            return 0.0
        self._refill(state, self.clock())
        return self._wait(state)

    def closed(
        self,
        ip: str,
        lifetime: float,
        close_code: int | None,
        *,
        exempt: bool = False,
    ) -> None:
        """
        一条连接断开了：活了 lifetime 秒，本端第一次 fail 用的 close 码是 close_code（对端先断开、断网的是
        None）。exempt 为真表示调用方确认不该算到客户端头上（关服、连接建立之前服务器自己出错）。其余的短连接
        从它的 IP 扣一次。

        Record a closed connection; charge its IP if it was short-lived, was not closed
        for a shutdown and is not marked ``exempt``.
        """
        if exempt or lifetime >= self.short_seconds or close_code in EXEMPT_CLOSE_CODES:
            return
        self.charge(ip)

    def charge(self, ip: str) -> None:
        """
        从这个 IP 扣一次额度，扣到 0 为止。额度用完的那一刻记一条警告（同一个 IP 最多每 `WARN_INTERVAL` 秒一条）。

        Take one token from every bucket of ``ip``, never going below zero.
        """
        if self._exempt(ip):
            return
        now = self.clock()
        if now - self._last_prune >= PRUNE_INTERVAL:
            self._prune(now)
        key = bucket_key(ip)
        state = self._states.pop(key, None)
        if state is None:
            state = [now, -WARN_INTERVAL, *self._caps]
        else:
            self._refill(state, now)
        # 挪到最后：满了先删最早扣过的
        self._states[key] = state
        was_open = self._wait(state) == 0
        for i in range(_TOKENS, len(state)):
            state[i] = max(0.0, state[i] - 1)
        if (
            was_open
            and now - state[1] >= WARN_INTERVAL
            and (wait := self._wait(state)) > 0
        ):
            state[1] = now
            logger.warning(
                _(
                    "⚠️ [📡WSConnect] {ip} 的短连接太多（活不到 {seconds} 秒就断开），"
                    "暂停接收它的新连接，约 {wait:.0f} 秒后恢复"
                ).format(ip=ip, seconds=self.short_seconds, wait=wait)
            )
        if len(self._states) > self._max_entries:
            del self._states[next(iter(self._states))]

    def _prune(self, now: float) -> None:
        """删掉补满了的 IP：和新来的没有区别"""
        self._last_prune = now
        full = []
        for key, state in self._states.items():
            self._refill(state, now)
            if self._full(state):
                full.append(key)
        for key in full:
            del self._states[key]


class AnonymousSlot:
    """
    一条连接占着的匿名名额（`AnonymousConnectionLimiter.acquire` 给的）。`release()` 可以重复调用，只还一次：连接
    登录成功时还一次，处理函数结束时再还一次。不限的 IP 拿到的名额什么都不做。

    An anonymous connection slot; ``release()`` is idempotent.
    """

    __slots__ = ("_key", "_limiter")

    def __init__(self, limiter: AnonymousConnectionLimiter | None, key: str) -> None:
        self._limiter = limiter
        self._key = key

    def release(self) -> None:
        limiter, self._limiter = self._limiter, None
        if limiter is not None:
            limiter.release_(self._key)


class AnonymousConnectionLimiter:
    """
    同一 IP 在本 worker 上最多开多少个匿名（还没登录的）连接：`limit`（配置项 MAX_ANONYMOUS_CONNECTION_BY_IP），0 为不限。
    按 `bucket_key` 计（IPv6 按 /64），本机地址不限，同 `ShortConnectionLimiter`。

    - `acquire` / `admit`：占一个名额，到了上限给 None。适配层在升级 WebSocket 之前用 `admit`（上下文管理器，退出时
      还名额），占名额和受保护的区域之间不能有 await：在那里被取消的话名额永远还不回去。
    - 名额的 `release()`：连接登录成功时 `serve_connection` 还一次，`admit` 退出时再还一次，只减一次。
    - 计数单独一个 dict、归零就删，大小不超过本 worker 的连接数；不和短连接限制的表合：那张表会清掉补满的、满了删
      最早的，活着的连接的计数不能这样删。
    - 到了上限记警告，同一个 IP 最多每 `WARN_INTERVAL` 秒一条。上次警告的时刻另存一张表（最多 `max_warned` 个，
      满了删最早记的、过期的顺手清掉），不跟着计数归零删掉，否则一个 IP 反复占满再归零就每轮都警告。

    每个 worker 各算一份：同一个 IP 的连接落在哪个 worker 是随机的，N 个 worker 就是 N 份名额，要全局精确的限制在
    网关上做。

    Per-IP cap on anonymous (not yet logged-in) connections in this worker.
    """

    def __init__(
        self,
        limit: int,
        *,
        clock: Callable[[], float] = time.monotonic,
        max_warned: int = MAX_ENTRIES,
    ) -> None:
        self.limit = limit
        self.clock = clock
        self._max_warned = max_warned
        self._counts: dict[str, int] = {}
        # key -> 上次警告的时刻，按记下的先后排（再记一次就挪到最后）
        self._warned: dict[str, float] = {}

    @classmethod
    def from_config(cls, config: Mapping[str, Any]) -> AnonymousConnectionLimiter:
        """按配置项 MAX_ANONYMOUS_CONNECTION_BY_IP 建，配置不对抛 ValueError"""
        return cls(max_anonymous_connections(config))

    def __len__(self) -> int:
        return len(self._counts)

    def count(self, ip: str) -> int:
        """这个 IP 在本 worker 上开着的匿名连接数（不限的 IP 总是 0）"""
        return self._counts.get(bucket_key(ip), 0)

    def acquire(self, ip: str) -> AnonymousSlot | None:
        """
        给这个 IP 占一个匿名名额；到了上限返回 None（并记警告）。

        Take an anonymous slot for ``ip``, or None if it is at the limit.
        """
        if not self.limit or connection.is_local_address(ip):
            return AnonymousSlot(None, "")
        key = bucket_key(ip)
        count = self._counts.get(key, 0)
        if count >= self.limit:
            self._warn(ip, key, count)
            return None
        self._counts[key] = count + 1
        return AnonymousSlot(self, key)

    @contextlib.contextmanager
    def admit(self, ip: str) -> Iterator[AnonymousSlot | None]:
        """
        `acquire` 的上下文管理器形式：进入时占名额（到了上限给 None），不管怎么退出都还回去。

        Context-manager form of ``acquire`` that always releases on exit.
        """
        slot = self.acquire(ip)
        try:
            yield slot
        finally:
            if slot is not None:
                slot.release()

    def release_(self, key: str) -> None:
        """`AnonymousSlot.release` 用：还一个名额，归零就删"""
        count = self._counts.get(key, 0) - 1
        if count > 0:
            self._counts[key] = count
        else:
            self._counts.pop(key, None)

    def _warn(self, ip: str, key: str, count: int) -> None:
        now = self.clock()
        warned = self._warned
        last = warned.get(key)
        if last is not None and now - last < WARN_INTERVAL:
            return
        # 挪到最后；最前面的是最早记的，过期的、超出上限的从前面删
        warned.pop(key, None)
        warned[key] = now
        while warned:
            first = next(iter(warned))
            if len(warned) <= self._max_warned and now - warned[first] < WARN_INTERVAL:
                break
            del warned[first]
        logger.warning(
            _(
                "⚠️ [📡WSConnect] {ip} 的匿名连接太多（本 worker 上已有 {count} 个还没登录），"
                "拒绝它的新连接"
            ).format(ip=ip, count=count)
        )


def bucket_key(ip: str) -> str:
    """
    这个地址算在哪个"IP"上：IPv4 按地址；IPv6 按 /64 前缀（`IPV6_PREFIX`），IPv4 映射的按它的 IPv4 地址；带不带
    方括号都行。认不出是 IP 的按原样，只取前 `MAX_KEY_LENGTH` 个字符。

    The key an address is counted under: the IPv4 address, or the IPv6 /64 prefix.
    """
    try:
        addr = ipaddress.ip_address(ip.strip("[]"))
    except ValueError:
        return ip[:MAX_KEY_LENGTH]
    if isinstance(addr, ipaddress.IPv6Address):
        if addr.ipv4_mapped is not None:
            return str(addr.ipv4_mapped)
        # 用整数构造：带 zone（fe80::1%eth0）的地址不能直接拼成网段字符串
        return str(ipaddress.IPv6Network((int(addr), IPV6_PREFIX), strict=False))
    return str(addr)
