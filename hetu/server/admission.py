"""
按 IP 限短连接（设计稿 docs/superpowers/specs/2026-11-29-flood-limits-design.md §4）：活不到
SHORT_CONNECTION_SECONDS 秒就断开的连接（关服断开的、连接建立之前服务器自己出错的不算），每条从它的 IP 扣一次
额度；额度用完之前，这个 IP 的新连接在升级 WebSocket 之前就被拒（HTTP 429）。只在本 worker 的内存里算，不碰后端。与 Web 框架无关：
适配层在升级之前查 `retry_after`，`serve_connection` 断开时调 `closed`。

@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024-2026, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com

Per-IP limit on short-lived connections, kept in worker memory.
"""

import ipaddress
import logging
import time
from collections.abc import Callable, Mapping
from typing import Any

from ..common.token_bucket import TokenBuckets
from ..endpoint import connection
from ..i18n import _
from .config import rate_limits, short_connection_seconds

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
# 最多记多少个 IP
MAX_ENTRIES = 100_000


class ShortConnectionLimiter:
    """
    每个 IP 一组令牌桶（档位 `limits`，格式同 CLIENT_SEND_LIMITS，见 `TokenBuckets`）。

    - `closed`：一条连接断开了。活不到 `short_seconds` 秒、不是以 `EXEMPT_CLOSE_CODES`（关服）断开的、调用方也没
      标明免记（`exempt`，连接建立之前服务器自己出错）的，从它的 IP 扣 1 个（`charge`）。扣到 0 为止、不欠账：网络抖动时一批短连接扣不出长时间的封锁，被拒最多等一个补回
      周期。
    - `retry_after`：这个 IP 的新连接现在能不能进来。能进来返回 0，不能返回还要等多少秒。只看不扣：只给短连接扣
      额度，正常玩家的长连接、NAT 后面一群人同时连、大家一起重连都不受影响。
    - 本机地址（`localhost`、回环地址，见 `connection.is_local_address`）不限，同 MAX_ANONYMOUS_CONNECTION_BY_IP；
      `limits` 为空时不限。IPv6 按 /64 前缀算一个 IP（`bucket_key`）。

    表里只存还没补满的 IP：每 `PRUNE_INTERVAL` 秒最多清理一次补满了的；最多存 `max_entries` 个，满了先清理，
    还满就删最早扣过的。每个 worker 各算一份：同一个 IP 的连接落在哪个 worker 是随机的，N 个 worker 就是 N 份
    额度，要全局精确的限制在网关上做。

    Per-IP token buckets charged by short-lived connections that were not closed by
    the server for its own reasons; new connections from an IP whose buckets are
    empty are turned away before the WebSocket upgrade.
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
        # 按最近一次扣的先后排（再扣一次就挪到最后），满了从最前面删
        self._buckets: dict[str, TokenBuckets] = {}
        self._last_prune = clock()

    @classmethod
    def from_config(cls, config: Mapping[str, Any]) -> ShortConnectionLimiter:
        """按配置项 SHORT_CONNECTION_LIMITS_BY_IP、SHORT_CONNECTION_SECONDS 建，配置不对抛 ValueError"""
        return cls(
            rate_limits(config, "SHORT_CONNECTION_LIMITS_BY_IP"),
            short_connection_seconds(config),
        )

    def __len__(self) -> int:
        return len(self._buckets)

    def __contains__(self, ip: object) -> bool:
        return isinstance(ip, str) and bucket_key(ip) in self._buckets

    def _exempt(self, ip: str) -> bool:
        return not self.limits or connection.is_local_address(ip)

    def retry_after(self, ip: str) -> float:
        """
        这个 IP 的新连接现在能不能进来：能进来返回 0，不能返回还要等多少秒（大于 0）。只看不扣。

        0 if a new connection from ``ip`` may come in, otherwise the seconds to wait.
        """
        if self._exempt(ip):
            return 0.0
        buckets = self._buckets.get(bucket_key(ip))
        if buckets is None:
            return 0.0
        return buckets.wait(self.limits, 1, self.clock())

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
        从这个 IP 扣一次额度，扣到 0 为止。额度用完的那一刻记一条警告。

        Take one token from ``ip``'s buckets, never going below zero.
        """
        if self._exempt(ip):
            return
        now = self.clock()
        if now - self._last_prune >= PRUNE_INTERVAL:
            self._prune(now)
        key = bucket_key(ip)
        buckets = self._buckets.pop(key, None) or TokenBuckets()
        self._buckets[key] = buckets
        was_open = buckets.wait(self.limits, 1, now) == 0
        buckets.take(self.limits, 1, now, floor=0.0)
        if was_open and (wait := buckets.wait(self.limits, 1, now)) > 0:
            logger.warning(
                _(
                    "⚠️ [📡WSConnect] {ip} 的短连接太多（活不到 {seconds} 秒就断开），"
                    "暂停接收它的新连接，约 {wait:.0f} 秒后恢复"
                ).format(ip=ip, seconds=self.short_seconds, wait=wait)
            )
        if len(self._buckets) > self._max_entries:
            self._prune(now)
            while len(self._buckets) > self._max_entries:
                del self._buckets[next(iter(self._buckets))]

    def _prune(self, now: float) -> None:
        """删掉补满了的 IP：和新来的没有区别"""
        self._last_prune = now
        for ip in [ip for ip, buckets in self._buckets.items() if buckets.full(now)]:
            del self._buckets[ip]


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
