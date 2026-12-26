"""
HeTu 的服务器配置：读配置文件或命令行参数得到的 dict，可以按属性读键。与 Web 框架无关
（原来用的是 sanic.config.Config），设计稿 docs/superpowers/specs/2026-11-14-aiohttp-migration-design.md
§5.2。

@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024-2026, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com

HeTu server config: a dict with attribute access, independent of the web framework.
"""

import math
from collections.abc import Mapping
from typing import Any

from ..i18n import _

# 原来由 Sanic 读取、迁移后仍保留的键，HeTu 自己给默认值（和 Sanic 25.12 的默认值等价，只有
# PROXIES_COUNT 用 0 代替 None，都表示不解析），免得换框架时默认值悄悄变掉。DEBUG 也给个默认值：
# 配日志、建事件循环时要按它。LISTEN_BACKLOG 是新加的，原来写死在代码里（Sanic 100，aiohttp 128）；
# DISCOVERY、MAX_RANGE_LIMIT、SHORT_CONNECTION_LIMITS_BY_IP、SHORT_CONNECTION_SECONDS 也是新加的
DEFAULTS: dict[str, Any] = {
    "DEBUG": False,
    # 关服时等连接拆完、等后台任务停下各自的上限（秒）
    "GRACEFUL_SHUTDOWN_TIMEOUT": 15.0,
    # 关服排空的上限（秒）：各连接不再收新消息，已经收到的处理完、回复发出去再断开。超时还没排空的
    # 直接断开，在途的 RPC 随之取消（设计稿 §5.5）
    "SHUTDOWN_DRAIN_TIMEOUT": 5.0,
    # 一条 ws 消息的最大字节数，解压前、解压后都不能超过（模板里设的是 0.5MB）
    "WEBSOCKET_MAX_SIZE": 2**20,
    # ws ping 的间隔（秒），等 pong 的时间是它的一半，0 为不发 ping
    "WEBSOCKET_PING_INTERVAL": 20,
    # 前置反向代理的层数、从哪个头取客户端真实 IP（0 / None 为不解析，直接用对端地址）
    "PROXIES_COUNT": 0,
    "REAL_IP_HEADER": None,
    "FORWARDED_FOR_HEADER": "X-Forwarded-For",
    # HTTP 请求体的最大字节数，只影响 define_route
    "REQUEST_MAX_SIZE": 100_000_000,
    # 监听队列长度（listen 的 backlog）：已经完成 TCP 握手、还没被 worker 接走的连接最多排多少个。
    # 大批客户端同时重连时，排不下的握手被内核丢掉，客户端要退避重传。内核会截到
    # net.core.somaxconn（设计稿 docs/superpowers/specs/2026-11-14-aiohttp-migration-design.md §12.4）
    "LISTEN_BACKLOG": 2048,
    # 节点发现：开好服后把本节点的地址登记进默认后端 Redis 的 hetu:nodes，网关上的 hetu dns 据此答
    # Caddy 的 DNS 查询（设计稿 docs/superpowers/specs/2026-11-15-node-discovery-design.md）。默认关闭：
    # 只支持 host 网络，现有的 bridge 网络部署照常能开
    "DISCOVERY": False,
    # 客户端 range 订阅单次最多订多少行：limit 要在 1 到它之间，否则按非法操作断开（设计稿
    # docs/superpowers/specs/2026-11-29-range-limit-cap-design.md）。服务端的 repo.range 不受它限制
    "MAX_RANGE_LIMIT": 200,
    # 按 IP 限短连接：活不到 SHORT_CONNECTION_SECONDS 秒就断开（关服、连接建立前服务器出错的不算）的连接，每条从它的
    # IP 扣一次额度，扣完之前这个 IP 的新连接在升级 WebSocket 之前就被拒（HTTP 429）。每档 [n, t] 是令牌桶，
    # 默认最多攒 30 次、每 20 秒补回 1 次；每个 worker 各算一份（设计稿
    # docs/superpowers/specs/2026-11-29-flood-limits-design.md §4）
    "SHORT_CONNECTION_LIMITS_BY_IP": [[30, 600]],
    "SHORT_CONNECTION_SECONDS": 60,
    # 周期统计：每个 worker 每隔这么多秒在 logger HeTu.stats 打一行运行统计，0 为不打（设计稿
    # docs/superpowers/specs/2026-12-06-periodic-stats-design.md）
    "STATS_INTERVAL": 0,
}


def listen_backlog(config: Mapping[str, Any]) -> int:
    """
    配置里的监听队列长度 `LISTEN_BACKLOG`，不是正整数时抛 ValueError。

    The listen backlog (`LISTEN_BACKLOG`) from the config; raises ValueError unless it
    is a positive integer.
    """
    value = config.get("LISTEN_BACKLOG", DEFAULTS["LISTEN_BACKLOG"])
    # bool 是 int 的子类，`LISTEN_BACKLOG: true` 不能当成 1
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(
            _("LISTEN_BACKLOG 必须是正整数，现在是 {value!r}").format(value=value)
        )
    return value


def max_range_limit(config: Mapping[str, Any]) -> int:
    """
    配置里客户端 range 订阅的 limit 上限 `MAX_RANGE_LIMIT`，不是正整数时抛 ValueError。

    The cap on the limit of client range subscriptions (`MAX_RANGE_LIMIT`) from the
    config; raises ValueError unless it is a positive integer.
    """
    value = config.get("MAX_RANGE_LIMIT", DEFAULTS["MAX_RANGE_LIMIT"])
    # bool 是 int 的子类，`MAX_RANGE_LIMIT: true` 不能当成 1
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(
            _("MAX_RANGE_LIMIT 必须是正整数，现在是 {value!r}").format(value=value)
        )
    return value


def short_connection_seconds(config: Mapping[str, Any]) -> float:
    """
    配置里的 `SHORT_CONNECTION_SECONDS`：连接活不到这么多秒就断开算短连接（按 IP 限短连接用），不是正数时抛
    ValueError。

    `SHORT_CONNECTION_SECONDS` from the config; raises ValueError unless it is a
    positive number.
    """
    value = config.get("SHORT_CONNECTION_SECONDS", DEFAULTS["SHORT_CONNECTION_SECONDS"])
    # bool 是 int 的子类，`true` 不能当成 1
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not 0 < value < math.inf
    ):
        raise ValueError(
            _("SHORT_CONNECTION_SECONDS 必须是正数（秒），现在是 {value!r}").format(
                value=value
            )
        )
    return value


def stats_interval(config: Mapping[str, Any]) -> float:
    """
    配置里的周期统计间隔 `STATS_INTERVAL`（秒，0 为关），不是非负数时抛 ValueError。

    The periodic stats interval (`STATS_INTERVAL`, seconds, 0 = off) from the config;
    raises ValueError unless it is a non-negative number.
    """
    value = config.get("STATS_INTERVAL", DEFAULTS["STATS_INTERVAL"])
    # bool 是 int 的子类，`true` 不能当成 1
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not 0 <= value < math.inf
    ):
        raise ValueError(
            _("STATS_INTERVAL 必须是非负数（秒，0 为关），现在是 {value!r}").format(
                value=value
            )
        )
    return value


def max_anonymous_connections(config: Mapping[str, Any]) -> int:
    """
    配置里的 `MAX_ANONYMOUS_CONNECTION_BY_IP`：同一 IP 在一个 worker 上最多开多少个匿名（还没登录的）连接，0 为不限。
    不写、写成 null 都按 0，同以前（它不进 DEFAULTS，10 只是配置模板里的值）；不是非负整数时抛 ValueError。

    `MAX_ANONYMOUS_CONNECTION_BY_IP` from the config (0, missing or null: unlimited);
    raises ValueError unless it is a non-negative integer.
    """
    value = config.get("MAX_ANONYMOUS_CONNECTION_BY_IP")
    if value is None:
        return 0
    # bool 是 int 的子类，`true` 不能当成 1
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(
            _(
                "MAX_ANONYMOUS_CONNECTION_BY_IP 必须是非负整数（0 为不限），现在是 {value!r}"
            ).format(value=value)
        )
    return value


def rate_limits(config: Mapping[str, Any], key: str) -> list[list[Any]]:
    """
    配置里的一组限流档位（`CLIENT_SEND_LIMITS`、`SERVER_SEND_LIMITS` 等）：列表，每项 `[n, t]` 是一个令牌桶，
    最多攒 n 个、每秒补回 n/t 个（`hetu.common.token_bucket.TokenBuckets`）。n 是正整数，t 是正数（秒）。不写、
    写成空列表或 null 都表示不限，返回 []。返回新的列表，每项都是新的 `[n, t]`；格式不对抛 ValueError。

    Rate-limit tiers ``[[n, t], ...]`` from the config (a fresh copy); raises ValueError
    if the value is malformed. A missing, empty or null value means no limit.
    """
    value = config.get(key, DEFAULTS.get(key))
    if value is None:
        return []
    error = ValueError(
        _(
            "{key} 的格式不对：要是列表，每项 [n, t]，n 是正整数、t 是正数（秒），"
            "现在是 {value!r}"
        ).format(key=key, value=value)
    )
    if not isinstance(value, (list, tuple)):
        raise error
    tiers = []
    for tier in value:
        if not isinstance(tier, (list, tuple)) or len(tier) != 2:
            raise error
        n, t = tier
        # bool 是 int 的子类，`true` 不能当成 1
        if isinstance(n, bool) or not isinstance(n, int) or n < 1:
            raise error
        # 令牌桶要算 n/t：t 为 0 会除零，无穷大、NaN 也算不出速率
        if (
            isinstance(t, bool)
            or not isinstance(t, (int, float))
            or not 0 < t < math.inf
        ):
            raise error
        tiers.append([n, t])
    return tiers


class HeTuConfig(dict[str, Any]):
    """
    服务器配置。是一个 dict，键都是大写的，也可以按属性读（`config.NAMESPACE`）。没给的键用
    `DEFAULTS` 里的默认值。

    Server config: a dict of upper-case keys, readable as attributes, with defaults for
    the keys the web server reads.
    """

    def __init__(self, values: Mapping[str, Any] | None = None) -> None:
        super().__init__(DEFAULTS)
        if values is not None:
            self.update_config(values)

    def update_config(self, values: Mapping[str, Any]) -> None:
        """
        合并一份配置，只收大写的键（和原来 Sanic Config 一样：配置文件里小写的键是给 YAML 锚点
        之类用的，不算配置）。
        """
        self.update({key: value for key, value in values.items() if key.isupper()})

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError:
            raise AttributeError(name) from None

    def __setattr__(self, name: str, value: Any) -> None:
        # 按属性写也写进 dict，不然属性读到新值、config["X"] / get 还是旧值
        self[name] = value
