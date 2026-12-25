"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

import asyncio
import itertools
import logging
import random
from collections.abc import Awaitable, Iterable, Sequence
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast, final, overload, override

import numpy as np
import redis

# 这几个子模块运行时都在用（建连接、isinstance、except），不能只在类型检查时 import
import redis.asyncio
import redis.asyncio.cluster
import redis.cluster
import redis.exceptions
from redis.cluster import LoadBalancingStrategy
from redis.commands.core import AsyncScript

from ....common.helper import mask_url_password
from ....i18n import _
from ...rows import schema_of
from ..base import BackendClient, RowFormat
from ..redis_model import RedisModelClient
from . import native
from .cluster_commit import ClusterCommitRunner
from .pool import HeTuConnectionPool

if TYPE_CHECKING:
    from ...component import BaseComponent
    from ..table import TableReference
    from .maint import RedisTableMaintenance
    from .mq import PubSubHub, RedisMQClient

logger = logging.getLogger("HeTu.root")

# C++ 内核能直接从回复解码出来的行格式
_DECODED = (RowFormat.STRUCT, RowFormat.TYPED_DICT)

# direct_set 的回退（服务端不支持 HSETEX 时）：要写的字段都已存在才写，同 HSETEX FXX。字段不在
# （含整行不存在）就什么都不写，不会建出残缺行。返回 1 / 0
# 代价：一次约 1.2~1.4µs，HSET 约 0.09µs。它要写，只能在 master 上跑，只读 Lua 转副本的开关
# （如阿里云的 readonly_lua_route_ronode_enable）帮不上；把 HEXISTS 拆去副本又丢了原子性。按连接
# 心跳最多每 ENDPOINT_CALL_IDLE_TIMEOUT / 5（默认 24 秒）写一次算，10 万在线约占 master 单核 0.5%
DIRECT_SET_LUA = """
for i = 1, #ARGV, 2 do
    if redis.call('HEXISTS', KEYS[1], ARGV[i]) == 0 then
        return 0
    end
end
redis.call('HSET', KEYS[1], unpack(ARGV))
return 1
"""


@final
class RedisBackendClient(RedisModelClient, alias="redis"):
    """
    和Redis后端的操作的类，服务器启动时由server.py根据Config初始化。
    key 布局、索引编码、commit payload 等纯逻辑在 `RedisModelClient`（与 SQLite 后端共用），
    这里只有 I/O：行、索引的读和提交优先走 C++ 内核的连接池（见 `native_pool_`），用不了内核时，以及其余的命令，
    走 redis-py。
    """

    # range/get_many 批量读行时，每个pipeline（一次往返）最多打包的HGETALL条数
    RANGE_PIPELINE_CHUNK = 1000

    # 探测 HSETEX 用的 key：FXX 对不存在的 key 什么都不写，拿它试一次没有副作用
    HSETEX_PROBE_KEY = "hetu:probe:hsetex"
    # 探测遇到连接错误时最多试几次
    HSETEX_PROBE_ATTEMPTS = 3
    # is_lag_free 的结论（None = 还没查到）
    _lag_free: bool | None = None
    # 每个地址一个 C++ 连接池，见 native_pool_。None 是还没建，空的是用不了内核
    _native_pools: list[Any] | None = None
    # 用没用上内核，打过日志了
    _native_reported = False

    def load_commit_scripts(self, file: str | Path):
        # read file to text
        with open(file, "r", encoding="utf-8") as f:
            script_text = f.read()
        return self.register_script_(script_text)

    def register_script_(self, script_text: str):
        """内部方法：把 Lua 脚本载入 master，返回可 await 调用的 Script"""
        assert self._async_ios, _("连接已关闭，已调用过close")
        assert self.is_servant is False, _(
            "Servant不允许加载Lua事务脚本，Lua事务脚本只能在Master上加载"
        )
        assert len(self._async_ios) == 1, _(
            "Lua事务脚本只能在Master上加载，但当前连接池中有多个服务器"
        )
        # 上传脚本到服务器使用同步io
        self._ios[0].script_load(script_text)
        # 注册脚本到异步io，因为master只能有一个连接，直接[0]就行了
        return self._async_ios[0].register_script(script_text)  # type: ignore

    def probe_hsetex_(self) -> bool:
        """
        内部方法：服务端（含前面的代理层）支不支持 `HSETEX key FXX …`（Redis >= 8.0、
        Valkey >= 9.0）。FXX 对不存在的 key 什么都不写，拿不存在的探测 key 试一次没有副作用。
        结论管这个进程的一辈子，所以只在确定不支持时才回退 Lua：网络抖动重试，master 连不上
        照常抛出（启动失败），不悄悄降级。
        """
        io = self._ios[0]
        error: redis.exceptions.RedisError | None = None
        for _attempt in range(self.HSETEX_PROBE_ATTEMPTS):
            try:
                io.execute_command(
                    "HSETEX", self.HSETEX_PROBE_KEY, "FXX", "FIELDS", 1, "f", "v"
                )
                return True
            except (
                redis.exceptions.ConnectionError,
                redis.exceptions.TimeoutError,
            ) as e:
                # 网络抖动，或者有的代理层遇到不认识的命令直接断连接。PING 不通就是前者，
                # 照常抛出；通的话再试，每次都断才算后者
                error = e
                io.ping()
            except redis.exceptions.RedisError as e:
                # 服务端回 unknown command、集群客户端的命令表里没有
                error = e
                break
        logger.info(
            _(
                "ℹ️ [💾Redis] master 上用不了 HSETEX（{err}），direct_set "
                "改用同样语义的 Lua 脚本（稍慢）"
            ).format(err=error)
        )
        return False

    @property
    def io(self) -> redis.Redis | redis.cluster.RedisCluster:
        """随机返回一个同步连接"""
        return random.choice(self._ios)

    def _check_loop(self) -> None:
        # redis-py的async connection用的python的steam.connect，绑定到当前协程
        # 而aio是一个connection pool，断开的连接会放回pool中，所以aio不能跨协程传递。C++ 连接池也一样
        loop_id = hash(asyncio.get_running_loop())
        if self.loop_id == 0:
            self.loop_id = loop_id
        assert loop_id == self.loop_id, _(
            "Backend只能在同一个coroutine中使用。检测到调用此函数的协程发生了变化"
        )

    @property
    def aio(self):
        """随机返回一个异步连接"""
        self._check_loop()
        return random.choice(self._async_ios)

    def read_pool_(self) -> Any:
        """内部方法：内核里的 `ctx.repo` 读之前用它取连接池。关闭之后报的错同别的读方法"""
        if not self._ios:
            raise ConnectionError(_("连接已关闭，已调用过close"))
        return self.native_pool_()

    @override
    def native_pool_(self) -> Any | None:
        """
        内部方法：随机返回一个地址的 C++ 连接池（`core.Pool`），用不了内核时返回 None、照旧走 redis-py。原因见
        `native.why_unsupported`，会打一条日志。

        它和 redis-py 的池各管各的连接，上限都是 `max_connections`。连接池绑在第一次用到时的事件循环上，同 `aio`
        """
        self._check_loop()  # 先核对：连接池会绑在当前的事件循环上
        pools = self._native_pools
        if pools is None:
            pools = self._native_pools = self._open_native_pools()
        if not pools:
            return None
        return pools[0] if len(pools) == 1 else random.choice(pools)

    def _open_native_pools(self) -> list[Any]:
        reason = native.why_unsupported(self.urls, self.raw_clustering)
        if not self._native_reported:
            self._native_reported = True
            url = mask_url_password(self.urls[0])
            if reason:
                logger.info(
                    _(
                        "ℹ️ [💾Redis] {url} 的读写不走 C++ 内核，改用纯 Python 实现"
                        "（结果一样，只是慢一些）：{reason}"
                    ).format(url=url, reason=reason)
                )
            else:
                logger.info(_("✅ [💾Redis] {url} 的读写走 C++ 内核").format(url=url))
        if reason:
            return []
        return [
            native.open_pool(cast(redis.asyncio.Redis, aio)) for aio in self._async_ios
        ]

    def _close_native_pools(self) -> None:
        for pool in self._native_pools or ():
            pool.close()
        self._native_pools = None

    async def reset_async_connection_pool(self):
        """重置异步连接池，用于协程切换后，解决aio不能跨协程传递的问题"""
        self.loop_id = 0
        self._close_native_pools()
        await self._close_hub()
        if self._cluster_commits is not None:
            self._cluster_commits.reset()
        for aio in self._async_ios:
            if isinstance(aio, redis.asyncio.cluster.RedisCluster):
                await aio.aclose()  # 未测试
            else:
                aio.connection_pool.reset()

    # ============ 主要方法 ============

    def __init__(
        self,
        endpoint: str | list[str],
        is_servant,
        raw_clustering: bool = False,
        max_connections: int = 64,
        pool_timeout: float | None = 5.0,
    ):
        """
        Parameters
        ----------
        endpoint
            redis url 或 url 列表，见 CONFIG_TEMPLATE.yml 的 BACKENDS 段。
        is_servant
            是否为只读副本连接。
        raw_clustering
            是否为 Redis 原生集群模式。
        max_connections
            本进程对该地址的异步连接池上限。订阅的 pubsub 走每 worker 一条的独立连接
            （见 PubSubHub），池里只有短命的读写命令，所以不需要很大。redis-py 8 起默认
            只有 100，这里显式给出。standalone 模式下池满会排队（见 HeTuConnectionPool，
            没满时取/还连接不付排队的代价）；原生集群模式下 redis-py 每个节点的池只能设
            上限、满了直接抛 MaxConnectionsError，需要时请调大。原生集群模式下提交事务另有
            自己的池，每个主节点一个，上限同样是它，满了排队（见 ClusterCommitRunner）。
        pool_timeout
            会排队的池（standalone 模式的、原生集群模式下提交事务的）池满时排队等待的秒数，None 为
            一直等，超时抛 ConnectionError。
        """
        super().__init__(endpoint, is_servant)
        self.raw_clustering = raw_clustering
        # redis的endpoint配置为url, 或list of url
        self.urls = [endpoint] if isinstance(endpoint, str) else endpoint
        assert len(self.urls) > 0, _("必须至少指定一个数据库连接URL")

        # 创建连接
        self._ios: list[redis.Redis | redis.cluster.RedisCluster] = []
        self._async_ios: list[
            redis.asyncio.Redis | redis.asyncio.cluster.RedisCluster
        ] = []
        for url in self.urls:
            if self.raw_clustering:
                load_balancing_strategy = None  # 不从任何replica读取
                if is_servant:  # 只从replica读取
                    load_balancing_strategy = LoadBalancingStrategy.ROUND_ROBIN_REPLICAS
                io = redis.cluster.RedisCluster.from_url(
                    url, load_balancing_strategy=load_balancing_strategy
                )
                aio = redis.asyncio.cluster.RedisCluster.from_url(
                    url,
                    load_balancing_strategy=load_balancing_strategy,
                    max_connections=max_connections,
                )
                self._ios.append(io)
                self._async_ios.append(aio)
            else:
                self._ios.append(redis.Redis.from_url(url))
                # 池满排队而不是抛 MaxConnectionsError；from_pool 让 client 接管池的关闭
                pool = HeTuConnectionPool.from_url(
                    url, max_connections=max_connections, timeout=pool_timeout
                )
                self._async_ios.append(redis.asyncio.Redis.from_pool(pool))

        # 测试连接是否正常
        for i, io in enumerate(self._ios):
            try:
                io.ping()
            except redis.exceptions.ConnectionError as e:
                raise ConnectionError(
                    _("无法连接到Redis数据库：{url}").format(
                        url=mask_url_password(self.urls[i])
                    )
                ) from e
            except redis.exceptions.ResponseError as e:
                # redis-py 8 默认 RESP3，每条连接建立后先发 HELLO 握手，所以 PING 还没
                # 发出就可能在这里失败。部分代理层（如云厂商的 Redis 代理版）不实现
                # HELLO，回 unknown command，报错里看不出是哪个后端，这里补上提示。
                if "unknown command" in str(e).lower():
                    raise ConnectionError(
                        _(
                            "Redis数据库 {url} 不支持 HELLO 命令（RESP3 握手）。通常是前面"
                            "挂了不支持 RESP3 的代理层，请在 url 后追加 ?protocol=2 降级到 "
                            "RESP2，master 和 servants 都要加。"
                        ).format(url=mask_url_password(self.urls[i]))
                    ) from e
                raise ConnectionError(
                    _("连接Redis数据库 {url} 时服务端返回错误：{error}").format(
                        url=mask_url_password(self.urls[i]), error=e
                    )
                ) from e

        # 获得db index
        if self.raw_clustering:
            self.dbi = 0  # 集群模式没有db的概念，默认0
        else:
            io = self._ios[0]
            assert isinstance(io, redis.Redis)  # for type checking
            self.dbi = io.connection_pool.connection_kwargs["db"]

        self.lua_commit = None
        # 原生集群模式下提交脚本由它执行（自己的连接，结果未知的不重发），见 ClusterCommitRunner
        self._cluster_commits: ClusterCommitRunner | None = None
        if raw_clustering and not is_servant:
            self._cluster_commits = ClusterCommitRunner(
                cast(redis.asyncio.cluster.RedisCluster, self._async_ios[0]),
                pool_timeout,
            )
        # direct_set 回退用的 Lua，服务端不支持 HSETEX 时由 configure_master 载入；None 即用 HSETEX
        self.direct_set_script = None
        # 本进程共享的 pubsub 分发器，首次 get_mq_client 时在事件循环里懒建
        self._hub: PubSubHub | None = None

        # 限制aio运行的coroutine
        try:
            self.loop_id = hash(asyncio.get_running_loop())
        except RuntimeError:
            self.loop_id = 0

    @override
    def post_configure(
        self, components: Iterable[type[BaseComponent]] | None = None
    ) -> None:
        """
        对数据库做的配置工作放在这，可以做些减少运维压力的工作，或是需要项目加载完成后才能做的初始化工作。
        此项在服务器完全加载完毕后才会执行，在测试环境中，也是最后调用。
        """
        if self.is_servant:
            self.configure_servant()
        else:
            self.configure_master(components)

    def configure_master(
        self, components: Iterable[type[BaseComponent]] | None = None
    ) -> None:
        if not self._ios:
            raise ConnectionError(_("连接已关闭，已调用过close"))

        # 检测redis版本
        def parse_version(x):
            return tuple(map(int, x.split(".")))

        for i, io in enumerate(self._ios):
            info: dict = cast(dict, io.info("server"))  # 防止Awaitable类型检查报错
            redis_ver = parse_version(info["redis_version"])
            assert redis_ver >= (7, 0), "Redis/Valkey 版本过低，至少需要7.0版本"

        # 加载lua脚本，注意redis-py的pipeline里不能用lua，会反复检测script exists性能极低
        commit_script = self.load_commit_scripts(
            Path(__file__).parent.resolve() / "commit_v2.lua"
        )
        # 集群客户端遇到连接错误会自动重发，已经执行、只是回复丢了的提交就会再来一遍，不能让它发
        self.lua_commit = (
            commit_script
            if self._cluster_commits is None
            else partial(self._cluster_commits.run, commit_script)
        )
        # direct_set 优先用原生的 HSETEX FXX（和 HSET 差不多快），不支持的（Redis 7、Valkey 8、
        # 部分代理层）回退到同样语义的 Lua
        self.direct_set_script = (
            None if self.probe_hsetex_() else self.register_script_(DIRECT_SET_LUA)
        )
        # 提示用户schema定义是否符合要求，比如索引类型不能有复数等
        self._schema_checking(components)

    def configure_servant(self) -> None:
        if not self._ios:
            raise ConnectionError(_("连接已关闭，已调用过close"))
            # 检查servants设置

        target_keyspace = "Kghz"
        for i, io in enumerate(self._ios):
            # keyspace 通知只在 key 所在的节点本地产生、只推给连在该节点上的订阅者。集群客户端
            # 的 CONFIG GET/SET 只会发到默认节点，所以要逐个节点设置（主从都要，pubsub 可能
            # 订在从节点上），否则落在别的分片上的行 / 索引永远收不到通知
            if isinstance(io, redis.cluster.RedisCluster):
                node_ios = [
                    (
                        f"{mask_url_password(self.urls[i])} ({node.name})",
                        io.get_redis_connection(node),
                    )
                    for node in io.get_nodes()
                ]
            else:
                node_ios = [(mask_url_password(self.urls[i]), io)]
            for url, node_io in node_ios:
                try:
                    # 设置keyspace通知，先cast防止Awaitable类型检查报错
                    notify_config = cast(
                        dict, node_io.config_get("notify-keyspace-events")
                    )
                    db_keyspace = notify_config["notify-keyspace-events"]
                    db_keyspace = db_keyspace.replace("A", "g$lshztxed")
                    db_keyspace_new = db_keyspace
                    for flag in list(target_keyspace):
                        if flag not in db_keyspace:
                            db_keyspace_new += flag
                    if db_keyspace_new != db_keyspace:
                        node_io.config_set("notify-keyspace-events", db_keyspace_new)
                except (
                    redis.exceptions.NoPermissionError,
                    redis.exceptions.ResponseError,
                ):
                    msg = _(
                        "⚠️ [💾Redis] 无权限调用数据库{url}的config_set命令，数据订阅将"
                        "不起效。可手动设置配置文件：notify-keyspace-events={keyspace}"
                    ).format(url=url, keyspace=target_keyspace)
                    logger.warning(msg)
            # 检查是否是replica模式(目前是把master也当servent的，这个检查不行，对只有master的配置会报错）
            # db_replica = cast(dict, io.config_get("replica-read-only"))
            # if db_replica.get("replica-read-only") != "yes":
            #     msg = (
            #         "⚠️ [💾Redis] servant必须是Read Only Replica模式。"
            #         f"{self.urls[i]} 未设置replica-read-only=yes"
            #     )
            #     logger.warning(msg)
            # 不检查replicaof master地址，因为replicaof的可能是其他replica地址
            # 考虑可以检查pubsub client buff设置，看看能否redis崩了提醒下
            # pubsub值建议为$剩余内存/预估在线数$

    @override
    async def is_synced(self, checkpoint: Any = None) -> tuple[bool, Any]:
        """
        在master库上查询待各个savants数据库同步状态，防止后续事务获取不到数据。
        主要用于关键节点，比如创建新用户连接。
        checkpoint指数据检查点，如写入日志的行数，检查该点之前的数据是否已同步完成。

        返回是否已完成同步，以及master最新checkpoint（可以用来下一次查询）。
        """
        if not self._ios:
            raise ConnectionError(_("连接已关闭，已调用过close"))

        assert not self.is_servant, _("is_synced只能在master上调用")

        info = await self.aio.info("replication")
        master_offset = int(info.get("master_repl_offset", 0))
        if checkpoint is None:
            checkpoint = master_offset
        for key, value in info.items():
            # 兼容 Redis 新旧版本（slave/replica 字段）
            if key.startswith(("slave", "replica")):
                if type(value) is not dict:  # 可能是 replicas_waiting_psync:0
                    continue
                lag_of_offset = checkpoint - int(value.get("offset", 0))
                if lag_of_offset > 0:
                    return False, master_offset
        return True, master_offset

    @override
    async def is_lag_free(self) -> bool:
        """
        本连接是不是连着一台没有任何副本的 master：`INFO replication` 回 `role:master`、
        `connected_slaves:0`。读、写、通知都在这一台上，订阅生效前提交的写入都读得到。
        集群模式、一个客户端挂了几个地址（读落在哪台不定）时不查，回 False。
        结论管这个进程的一辈子（加副本要改配置、重启）；服务端回错（代理层不认 INFO）也记下
        False，网络抖动只回这一次 False、下次再查。
        做读写分离的代理层若把 INFO 转给 master，master 上挂着副本就照常回 False；
        自己回答成"没有副本的 master"、却把读分给副本的代理层会被误判。

        Whether this client is connected to a master with no replica (`INFO replication`
        reports `role:master` and `connected_slaves:0`). Cluster mode and clients with
        several addresses are not probed and return False. The answer is cached for the
        process lifetime; a server error (e.g. a proxy without INFO) is cached as False,
        a network error returns False this time only. A read/write-splitting proxy that
        answers INFO as a replica-less master while routing reads to replicas would be
        misjudged.
        """
        if self._lag_free is not None:
            return self._lag_free
        if self.raw_clustering or len(self._async_ios) != 1:
            self._lag_free = False
            return False
        try:
            info = await self.aio.info("replication")
        except redis.exceptions.ConnectionError, redis.exceptions.TimeoutError:
            return False
        except redis.exceptions.RedisError:
            self._lag_free = False
            return False
        free = info.get("role") == "master" and info.get("connected_slaves", -1) == 0
        self._lag_free = free
        return free

    @override
    async def close(self):
        if not self._ios:
            return

        for io in self._ios:
            io.close()
        self._ios = []

        await self._close_hub()
        self._close_native_pools()
        if self._cluster_commits is not None:
            await self._cluster_commits.aclose()
        for aio in self._async_ios:
            await aio.aclose()
        self._async_ios = []

    async def _close_hub(self):
        if self._hub is not None:
            hub, self._hub = self._hub, None
            await hub.close()

    @overload
    async def get(
        self,
        table_ref: TableReference,
        row_id: int,
        row_format: Literal[RowFormat.STRUCT] = RowFormat.STRUCT,
    ) -> np.record | None: ...
    @overload
    async def get(
        self,
        table_ref: TableReference,
        row_id: int,
        row_format: Literal[RowFormat.RAW] = ...,
    ) -> dict[str, str] | None: ...
    @overload
    async def get(
        self,
        table_ref: TableReference,
        row_id: int,
        row_format: Literal[RowFormat.TYPED_DICT] = ...,
    ) -> dict[str, Any] | None: ...
    @overload
    async def get(
        self,
        table_ref: TableReference,
        row_id: int,
        row_format: RowFormat = ...,
    ) -> np.record | dict[str, str] | dict[str, Any] | None: ...
    @override
    async def get(
        self, table_ref: TableReference, row_id: int, row_format=RowFormat.STRUCT
    ) -> np.record | dict[str, Any] | None:
        """
        从数据库直接获取单行数据。

        Parameters
        ----------
        table_ref: TableReference
            表信息，指定Component、实例名、分片簇id。
        row_id: int
            row id主键
        row_format
            返回数据解码格式，见 "Returns"

        Returns
        -------
        row: np.record or dict[str, any] or None
            如果未查询到匹配数据，则返回 None。
            否则根据 `row_format` 参数返回以下格式之一：

            - RowFormat.STRUCT - **默认值**
                返回 np.record (c-struct) 的单行数据
            - RowFormat.RAW
                返回无类型的原始数据 (dict[str, str])
            - RowFormat.TYPED_DICT
                返回符合Component定义的，有格式的dict类型。
                此方法性能低于 `RowFormat.STRUCT` ，主要用于json后传递给客户端。
        """
        if not self._ios:
            raise ConnectionError(_("连接已关闭，已调用过close"))
        if row_format in _DECODED and (pool := self.native_pool_()) is not None:
            return await pool.get_row(
                schema_of(table_ref.comp_cls),
                self.cluster_prefix(table_ref) + ":id:",
                row_id,
                row_format is RowFormat.TYPED_DICT,
            )
        (row,) = await self.hgetall_many_(table_ref, (row_id,))
        if not row:
            return None
        return self.row_decode_(table_ref.comp_cls, row, row_format)

    @override
    async def get_many(
        self,
        table_ref: TableReference,
        row_ids: Iterable[int],
        row_format: RowFormat = RowFormat.STRUCT,
    ) -> list[np.record | dict[str, str] | dict[str, Any] | None]:
        """批量获取多行数据，见基类。内核直接把回复解码成行，不经过 `hgetall_many_`"""
        if not self._ios:
            raise ConnectionError(_("连接已关闭，已调用过close"))
        if row_format in _DECODED and (pool := self.native_pool_()) is not None:
            return await pool.get_rows(
                schema_of(table_ref.comp_cls),
                self.cluster_prefix(table_ref) + ":id:",
                row_ids,
                self.RANGE_PIPELINE_CHUNK,
                row_format is RowFormat.TYPED_DICT,
            )
        return await super().get_many(table_ref, row_ids, row_format)

    @override
    async def get_many_array_(
        self, table_ref: TableReference, row_ids: list[int]
    ) -> tuple[np.recarray, list[int]]:
        """见基类"""
        if not self._ios:
            raise ConnectionError(_("连接已关闭，已调用过close"))
        if (pool := self.native_pool_()) is not None:
            return await pool.get_rows_array(
                schema_of(table_ref.comp_cls),
                self.cluster_prefix(table_ref) + ":id:",
                row_ids,
                self.RANGE_PIPELINE_CHUNK,
            )
        return await super().get_many_array_(table_ref, row_ids)

    @override
    async def hgetall_many_(
        self, table_ref: TableReference, row_ids: Sequence[int]
    ) -> list[dict[bytes, bytes]]:
        """
        按块pipeline批量HGETALL，返回与row_ids顺序一致的raw dict列表，不存在的为空dict。

        注意这不是跨请求的自动合批（已否决）：只是把**同一个逻辑操作**内部
        的N次读取合并成 ceil(N/CHUNK) 次往返，不会让不相关的请求互相等待。
        同一张表的所有行key都带同一个 {CLU} hash tag，cluster模式下同slot，pipeline可直接用。
        """
        if not self._ios:
            raise ConnectionError(_("连接已关闭，已调用过close"))
        key_prefix = self.cluster_prefix(table_ref) + ":id:"  # 存下前缀组合key快1倍
        if (pool := self.native_pool_()) is not None:
            return await pool.hgetall_many(
                key_prefix, row_ids, self.RANGE_PIPELINE_CHUNK
            )
        aio = self.aio
        if len(row_ids) == 1:
            # 单行直接 HGETALL：redis-py 8 的 pipeline 有固定开销（建对象、HIMPORT 预处理、
            # asyncio.shield 还连接），比单条命令贵一截，而 upsert、get(unique=) 每次都走这里
            return [await aio.hgetall(key_prefix + str(row_ids[0]))]  # type: ignore
        rows: list[dict[bytes, bytes]] = []
        for chunk in itertools.batched(row_ids, self.RANGE_PIPELINE_CHUNK):
            async with aio.pipeline(transaction=False) as pipe:
                for _id in chunk:
                    pipe.hgetall(key_prefix + str(_id))
                rows.extend(await pipe.execute())
        return rows

    @override
    async def kv_get_many_(self, keys: Sequence[str]) -> list[bytes | None]:
        """
        按块 MGET，见基类。同一张表、同一个簇的计数器 key 都在 {CLU<id>} 下，属于同一个 slot，
        cluster 下一条 MGET 就能读完，分块只是为了限制单条命令的耗时。

        - 只有一块时直接一条 MGET，不建 pipeline；
        - pipeline 里用 execute_command：redis-py 的 cluster pipeline 禁用 `pipe.mget`；
        - 不用 `mget_nonatomic`：它按 read_from_replicas 选节点，servant 没设这个参数，会读到 master
        """
        if not self._ios:
            raise ConnectionError(_("连接已关闭，已调用过close"))
        if not keys:
            return []
        chunks = list(itertools.batched(keys, self.RANGE_PIPELINE_CHUNK))
        if (pool := self.native_pool_()) is not None:
            read: list[bytes | None] = []
            for chunk in chunks:
                read += await pool.execute("MGET", *chunk)
            return read
        aio = self.aio
        if len(chunks) == 1:
            return cast(
                list[bytes | None], await aio.execute_command("MGET", *chunks[0])
            )
        async with aio.pipeline(transaction=False) as pipe:
            for chunk in chunks:
                pipe.execute_command("MGET", *chunk)
            results = await pipe.execute()
        return [value for values in results for value in values]

    @override
    def zrange_bylex_(
        self, idx_key: str, b_left: bytes, b_right: bytes, desc: bool, limit: int
    ) -> Awaitable[list[bytes]]:
        """直接交出内核或 redis-py 的 awaitable，见基类"""
        if not self._ios:
            raise ConnectionError(_("连接已关闭，已调用过close"))
        if (pool := self.native_pool_()) is not None:
            by = ("BYLEX", "REV") if desc else ("BYLEX",)
            return pool.execute(
                "ZRANGE", idx_key, b_left, b_right, *by, "LIMIT", 0, limit
            )
        return cast(
            Awaitable[list[bytes]],
            self.aio.zrange(
                name=idx_key, **self.make_zrange_cmd_(b_left, b_right, desc, limit)
            ),
        )

    @override
    def zlexcount_(self, idx_key: str, lo: bytes, hi: bytes) -> Awaitable[int]:
        """
        直接交出内核或 redis-py 的 awaitable，见基类。ZLEXCOUNT 在 redis-py 的 READ_COMMANDS 里，
        原生集群下 servant 照样发到副本（同 ZRANGE）
        """
        if not self._ios:
            raise ConnectionError(_("连接已关闭，已调用过close"))
        if (pool := self.native_pool_()) is not None:
            return pool.execute("ZLEXCOUNT", idx_key, lo, hi)
        return cast(Awaitable[int], self.aio.zlexcount(idx_key, lo, hi))

    @override
    def commit_script_(
        self, keys: list[str], args: list[bytes]
    ) -> Awaitable[bytes | list]:
        """
        执行 commit_v2.lua（`configure_master` 里加载），见基类。不包一层 async：直接交出内核或
        lua_commit 的 awaitable，commit 路径上少一层协程

        断线、超时时脚本可能已经执行了，不重发，原样抛出（原生集群模式见 `ClusterCommitRunner`）
        """
        # 这里不需要判断redis.exceptions.NoScriptError，因为里面会处理
        script = self.lua_commit
        assert script is not None, _(
            "lua_commit脚本没有初始化，请先调用 post_configure"
        )
        # 原生集群模式下是 ClusterCommitRunner，不是 AsyncScript
        if isinstance(script, AsyncScript) and (
            (pool := self.native_pool_()) is not None
        ):
            return pool.run_script(script.sha, script.script, keys, args)
        return cast(Awaitable[bytes | list], script(keys, args))

    @override
    async def direct_set(
        self, table_ref: TableReference, id_: int, **kwargs: str
    ) -> bool:
        """
        UNSAFE! 只用于易失数据! 不会做类型检查! 契约见基类。

        `HSETEX key FXX`：要写的字段都已存在才写，缺行时什么都不建；服务端不支持 HSETEX 时
        回退到同样语义的 Lua（见 `configure_master`）。行频道是行 key 的 keyspace 通知，写入时
        会顺带触发（契约不保证通知）。
        """
        self.check_direct_set_(table_ref, kwargs)
        aio = self.aio
        key = self.row_key(table_ref, id_)
        kvs = list(itertools.chain.from_iterable(kwargs.items()))
        if self.direct_set_script is None:
            written = await aio.execute_command(
                "HSETEX", key, "FXX", "FIELDS", len(kwargs), *kvs
            )
        else:
            written = await self.direct_set_script(keys=[key], args=kvs, client=aio)
        return bool(written)

    def get_table_maintenance(self) -> RedisTableMaintenance:
        """
        获取表维护对象。
        """
        if not self._ios:
            raise ConnectionError(_("连接已关闭，已调用过close"))

        from .maint import RedisTableMaintenance

        return RedisTableMaintenance(self)

    def get_mq_client(self, *others: BackendClient) -> RedisMQClient:
        """
        获取消息队列连接（worker 级订阅器取一个，连接做内部关注时各取一个）。本进程对每个地址
        只有一个 `PubSubHub`（一条 pubsub 连接），首次用到时懒建；返回挂在本地址的 hub 上的轻量
        MQClient。others 是其余 servant：给了的话 MQClient 同时挂在它们的 hub 上，频道分到各副本
        订阅，某个副本断线时换到别的副本（见 `HubMQClient`）。
        """
        from .mq import RedisMQClient

        hubs = [self.mq_hub_()]
        for other in others:
            assert isinstance(other, RedisBackendClient), _(
                "消息队列只能挂在同类后端的连接上"
            )
            hubs.append(other.mq_hub_())
        return RedisMQClient(*hubs)

    def mq_hub_(self) -> PubSubHub:
        """本进程对本地址唯一的 `PubSubHub`（一条 pubsub 连接），首次调用时在当前事件循环里懒建"""
        if not self._ios:
            raise ConnectionError(_("连接已关闭，已调用过close"))
        from .mq import PubSubHub

        if self._hub is None:
            self._hub = PubSubHub(self.aio)  # aio 会断言事件循环一致
        return self._hub
