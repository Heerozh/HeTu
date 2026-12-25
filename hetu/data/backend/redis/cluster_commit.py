"""
原生集群模式（raw_clustering）下怎么执行提交脚本：结果未知的不重发，确定没执行的才重发。

@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

import asyncio
import inspect
from contextlib import suppress
from typing import TYPE_CHECKING, Any, cast, override

from redis.asyncio.client import Redis
from redis.asyncio.cluster import ClusterNode, NodesManager, RedisCluster
from redis.asyncio.connection import AbstractConnection
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import (
    AskError,
    ClusterDownError,
    MovedError,
    RedisError,
    SlotNotCoveredError,
    TryAgainError,
)
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError
from redis.maint_notifications import MaintNotificationsConfig

from .pool import HeTuConnectionPool

if TYPE_CHECKING:
    from redis.commands.core import AsyncScript

# 节点连不上、集群暂时不可用时隔多久再试（秒），同 redis-py 的集群客户端碰到 CLUSTERDOWN 时
RETRY_DELAY = 0.25

# redis-py 8 起，重读拓扑时可以指定刚连不上的节点，最后才问它
_CAN_ASK_LAST = (
    "last_failed_node_name" in inspect.signature(NodesManager.initialize).parameters
)


class _ConnectFailed(Exception):
    """到节点的连接没建成：命令肯定还没发出去。error 是 redis-py 原来的异常"""

    def __init__(self, error: RedisError):
        super().__init__(error)
        self.error = error


class _CommitPool(HeTuConnectionPool):
    """
    一个节点的提交连接池。连接没建成时抛 `_ConnectFailed`，和命令发出去之后的断线、超时分得开：
    两者在 redis-py 里是同一种 ConnectionError / TimeoutError，连报错文字都可能一样（握手时断开）。
    池满排队超时不算连不上，照旧抛 ConnectionError。
    """

    def __init__(self, *args: Any, **kwargs: Any):
        super().__init__(*args, **kwargs)
        # 用之前要先重连的空闲连接，见 distrust_idle
        self._suspects: set[AbstractConnection] = set()

    @override
    async def ensure_connection(self, connection: AbstractConnection) -> None:
        """
        确保这条连接能用，断了就重连。发出去才发现断线就分不清执行没有了，所以要在这里尽量查出来：对端正常关闭
        （EOF）的父类会查；被 RST、keepalive 判死的，asyncio 在读端挂的是异常不是 EOF，父类看不出来，这里自己查
        """
        try:
            writer = connection._writer
            if connection in self._suspects or (writer and writer.is_closing()):
                self._suspects.discard(connection)
                await connection.disconnect()
            await super().ensure_connection(connection)
        except RedisError as e:
            # 名单同 redis-py 的集群客户端，也按确切类型比：口令不对之类是 ConnectionError 的子类，
            # 再试也没用
            if type(e) in RedisCluster.ERRORS_ALLOW_RETRY:
                raise _ConnectFailed(e) from e
            raise

    def distrust_idle(self) -> None:
        """现在空闲的连接，下次用之前都先重连"""
        self._suspects.update(self._available_connections)

    @property
    def idle(self) -> bool:
        """没有正在用的连接，也没人在排队"""
        return not self._in_use_connections and not self._waiters


class ClusterCommitRunner:
    """
    原生集群模式下执行提交脚本。

    提交脚本不能重复执行：已经执行、只是回复丢了（断线、超时）的提交，重发会得到版本冲突，`SystemCaller`
    就把整个 System 重跑一遍，操作生效两次，调用还返回成功。redis-py 的集群客户端正是这么重发的：它把建连接、
    发送、读回复合在一起，连接出错一律重试，分不清命令发出去没有。

    所以这里只用它的拓扑（哪个槽在哪个节点），每个节点另开一个连接池，在上面走单机模式的那条路径（普通客户端 +
    `HeTuConnectionPool`，不重发）。这样每种失败都分得清：

    - 连接没建成（`_ConnectFailed`），或者节点回 CLUSTERDOWN / MOVED / ASK / TRYAGAIN：脚本肯定没执行，
      更正拓扑再发。NOSCRIPT 也是，redis-py 的 `AsyncScript` 会载入脚本再发；
    - 命令发出去之后断线、超时：结果未知，原样抛出，和单机模式一样。

    不能和其它命令共用集群客户端的连接：它碰到 CLUSTERDOWN、每第 5 次 MOVED、流水线出错都会 `aclose()`，把正在等
    回复的连接也一起关掉。共用的话，故障切换那几秒里一条读命令就能让所有在途的提交都变成结果未知。

    依赖的 redis-py 内部接口由 tests/test_backend_redis_cluster_commit.py 钉住。

    Runs the commit script in native cluster mode. A commit whose reply was lost is never
    resent (its outcome is unknown, so the error propagates as in standalone mode); only
    failures that prove the script did not run are retried. Commits use their own
    per-node connection pools, because the cluster client closes connections that are
    still waiting for replies whenever any other command hits a topology problem.
    """

    def __init__(self, aio: RedisCluster, pool_timeout: float | None):
        """
        Parameters
        ----------
        aio
            master 的集群客户端，只用它的拓扑和连接参数。
        pool_timeout
            某个节点的提交连接都在用时排队等待的秒数，见 `HeTuConnectionPool`。
        """
        self._aio = aio
        self._pool_timeout = pool_timeout
        # {节点名: 连着它的客户端}，用到才建
        self._clients: dict[str, Redis] = {}
        # 最近一次重读拓扑的任务，以及它是什么时候开始的（事件循环的时钟）
        self._refresh_task: asyncio.Task[None] | None = None
        self._refresh_started = 0.0

    async def run(
        self, script: AsyncScript, keys: list[str], args: list[bytes]
    ) -> bytes | list:
        """
        在 keys 所在的节点上执行提交脚本，返回脚本的返回值。

        结果未知时抛 redis-py 的 ConnectionError / TimeoutError。肯定没执行、重试完了还是不行时，抛最后一次的错误
        （所有节点都连不上、读不到拓扑时是 RedisClusterException，同 redis-py 的集群客户端）
        """
        aio = self._aio
        if not aio.get_nodes():
            # 这个客户端还没执行过命令，拓扑是空的
            await aio.initialize()
        # 重定向指定的节点，None 就按拓扑查；asking 表示要先发 ASKING
        redirected: ClusterNode | None = None
        asking = False
        # 最多重试几次跟着客户端的 retry 走（redis-py 默认 10 次）
        for retries_left in range(aio.retry.get_retries(), -1, -1):
            node = redirected
            try:
                if node is None:
                    node = cast(ClusterNode, aio.get_node_from_key(keys[0]))
                return await self._run_on(node, asking, script, keys, args)
            except _ConnectFailed as e:
                error = e.error
            except (
                AskError,  # MovedError 是它的子类
                TryAgainError,
                ClusterDownError,
                SlotNotCoveredError,
            ) as e:
                error = e
            # 走到这里脚本肯定没有执行。其它异常都直接抛给调用方，包括结果未知的断线、超时
            if not retries_left:
                raise error
            redirected, asking = await self._recover(error, node)
        raise AssertionError("unreachable")

    async def _run_on(
        self,
        node: ClusterNode,
        asking: bool,
        script: AsyncScript,
        keys: list[str],
        args: list[bytes],
    ) -> bytes | list:
        """在这个节点上执行一次"""
        client = self._clients.get(node.name)
        if client is None:
            client = await self._add_client(node)
        try:
            if asking:
                return await self._run_asking(client, script, keys, args)
            return await script(keys, args, client)
        except RedisConnectionError, RedisTimeoutError:
            # 命令发出去之后断线、超时：可能已经执行了，不能重发。节点要是没了，它的其它空闲连接多半也是
            # 死的，让它们先重连再用，不然后面的提交一个个发进去，又都是结果未知
            cast(_CommitPool, client.connection_pool).distrust_idle()
            raise

    async def _recover(
        self, error: Exception, node: ClusterNode | None
    ) -> tuple[ClusterNode | None, bool]:
        """
        脚本没执行成，为下一次做准备。返回 (下一次发给谁，None 按拓扑查；要不要先发 ASKING)

        node 是刚才发给的节点（还没查到就是 None）。
        """
        match error:
            case MovedError():
                # 槽换了主人，回复里就写着新主人，下一次直接发给它。拓扑在后台重读，之后的提交不用再
                # 绕一趟；等它读完的话，碰上失联的节点要白等一次连接超时
                self._refresh_topology()
                return self._redirect_target(error, node), False
            case AskError():
                # 槽正在迁走，只有这一次要去目标节点，槽的主人还没换
                return self._redirect_target(error, node), True
            case _:
                # 连不上、CLUSTERDOWN、TRYAGAIN、拓扑里没有这个槽：节点在重启，或者集群正在切换、迁移
                await asyncio.sleep(RETRY_DELAY)
                # shield：重读是大家共用的，不能因为这一个提交被取消就半途停掉
                await asyncio.shield(self._refresh_topology(failed=node))
                return None, False

    def _redirect_target(
        self, error: AskError, node: ClusterNode | None
    ) -> ClusterNode:
        """重定向指的节点。刚加进集群、还没有槽的节点不在拓扑里，按同样的连接参数现造一个"""
        # 节点不知道自己的地址时回的 host 是空的，意思是和刚才连的同一个 host
        host = error.host or (node.host if node else "")
        kwargs = cast(dict[str, Any], self._aio.get_connection_kwargs())
        return self._aio.get_node(host, error.port) or ClusterNode(
            host, error.port, **kwargs
        )

    def _refresh_topology(
        self, failed: ClusterNode | None = None
    ) -> asyncio.Task[None]:
        """
        重读一遍拓扑，返回正在读的任务。failed 是刚连不上的节点，最后才问它，免得又等它一次连接超时。

        读一次要占几毫秒 CPU，而节点失联时每个提交都会来要求重读，所以大家共用，两次开始至少隔 RETRY_DELAY 秒。
        出错后等过 RETRY_DELAY 才来要求的，拿到的总是出错之后的拓扑。

        不用 `aio.aclose()` 再 `initialize()`，那样会断开别的命令正在用的连接。
        """
        task = self._refresh_task
        now = asyncio.get_running_loop().time()
        if task is not None and (
            not task.done() or now - self._refresh_started < RETRY_DELAY
        ):
            return task
        kwargs = {}
        if failed is not None and _CAN_ASK_LAST:
            kwargs["last_failed_node_name"] = failed.name
        task = asyncio.create_task(self._aio.nodes_manager.initialize(**kwargs))
        # 后台重读没人等结果：读不到就算了（之后的提交照样会收到 MOVED），别报"异常没人取"
        task.add_done_callback(lambda t: t.cancelled() or t.exception())
        self._refresh_task, self._refresh_started = task, now
        return task

    async def _add_client(self, node: ClusterNode) -> Redis:
        """给一个节点建客户端，顺便关掉已经不在集群里的节点的，免得节点地址常变时越攒越多"""
        client = self._clients[node.name] = self._new_client(node)
        gone = [
            name
            for name, old in self._clients.items()
            if old is not client
            and self._aio.get_node(node_name=name) is None
            and cast(_CommitPool, old.connection_pool).idle
        ]
        for old in [self._clients.pop(name) for name in gone]:
            with suppress(RedisError):
                await old.aclose()
        return client

    def _new_client(self, node: ClusterNode) -> Redis:
        kwargs = dict(node.connection_kwargs)
        # 不重试：出错的那条命令可能已经执行了
        kwargs["retry"] = Retry(NoBackoff(), 0)
        if "maint_notifications_config" in kwargs:
            # 提交连接不收维护通知（RESP3 推送），槽搬走了从 MOVED 知道。开着的话，redis-py 8.1.0（8.2.0 已修）
            # 取连接时把 EOF 当成有推送没读，空闲时已经断了的连接照样拿来用，命令发出去才发现，就成了结果未知
            kwargs.pop("oss_cluster_maint_notifications_handler", None)
            kwargs["maint_notifications_config"] = MaintNotificationsConfig(
                enabled=False
            )
        return Redis.from_pool(
            _CommitPool(
                connection_class=node.connection_class,
                max_connections=node.max_connections,
                timeout=self._pool_timeout,
                **kwargs,
            )
        )

    @staticmethod
    async def _run_asking(
        client: Redis, script: AsyncScript, keys: list[str], args: list[bytes]
    ) -> bytes | list:
        """
        在槽正要迁入的节点上执行：它只放行紧跟在 ASKING 后面的那一条命令，所以在同一条连接上挨着发。顺带先载入
        脚本：刚加进来的节点上没有，等它回 NOSCRIPT 的话 ASKING 已经用掉了
        """
        async with client.pipeline(transaction=False) as pipe:
            pipe.script_load(script.script)
            pipe.execute_command("ASKING")
            pipe.evalsha(script.sha, len(keys), *keys, *args)
            return (await pipe.execute())[-1]

    async def aclose(self) -> None:
        """关闭全部提交连接"""
        task, self._refresh_task = self._refresh_task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        clients, self._clients = self._clients, {}
        for client in clients.values():
            await client.aclose()

    def reset(self) -> None:
        """换事件循环时用：连接、任务都绑在旧的事件循环上，丢掉，下次重建"""
        self._refresh_task = None
        clients, self._clients = self._clients, {}
        for client in clients.values():
            client.connection_pool.reset()
