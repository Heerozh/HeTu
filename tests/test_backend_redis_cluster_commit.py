"""
原生集群模式（raw_clustering）的提交：结果未知的不重发，确定没执行的照常重发。

提交脚本已经在 Redis 执行、但回复丢了（断线、超时）时，重发会得到版本冲突，`SystemCaller` 就把整个 System
重跑一遍：操作生效两次，调用还返回成功。所以结果未知的要抛出去；而连不上节点、CLUSTERDOWN、NOSCRIPT、槽搬走了
这些脚本肯定没执行的情况，仍要自己恢复，不能让玩家断线。

前一类用例在集群各节点前面挡一个 TCP 转发（`fixtures.cluster_proxy`）：提交脚本在真 Redis 上执行完，回复在
路上出事。
"""

import asyncio
import gc
from typing import Any, cast

import numpy as np
import pytest
import redis
from fixtures.backends import REDIS_BACKENDS, backend_config_by_name
from fixtures.cluster_proxy import ClusterProxy
from fixtures.contexts import make_ctx, wait_until
from redis.asyncio.cluster import ClusterNode, NodesManager, RedisCluster
from redis.asyncio.connection import Connection
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import AuthenticationError, ClusterDownError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from hetu.common.snowflake_id import SnowflakeID
from hetu.data import BaseComponent, define_component, property_field
from hetu.data.backend import Backend, Table
from hetu.data.backend.redis import RedisBackendClient, cluster_commit
from hetu.data.backend.redis.pool import HeTuConnectionPool
from hetu.manager import ComponentTableManager
from hetu.system import SystemClusters, define_system
from hetu.system.caller import SystemCaller

SnowflakeID().init(1, 0)

use_redis_cluster_only = pytest.mark.parametrize(
    "backend_name",
    [name for name in REDIS_BACKENDS if name == "redis_cluster"],
    indirect=True,
)

OWNER = 7


class WalletApp:
    """只有一个加钱 System 的应用，数得出 System 跑了几次、提交脚本发了几次"""

    def __init__(self, backend: Backend, proxy: ClusterProxy):
        self.backend = backend
        self.proxy = proxy
        # System 每跑一次记一条当时的 race_count
        self.runs: list[int] = []
        self._row_id = 0

        @define_component(namespace="pytest", force=True)
        class Wallet(BaseComponent):
            owner: np.int64 = property_field(0, unique=True)
            gold: np.int64 = property_field(0)

        @define_system(namespace="pytest", components=(Wallet,), force=True)
        async def add_gold(ctx, owner, amount):
            self.runs.append(ctx.race_count)
            async with ctx.repo[Wallet].upsert(owner=owner) as row:
                row.gold += amount
            return int(row.id)

        SystemClusters().build_clusters("pytest")
        tbl_mgr = ComponentTableManager(
            "pytest", "cluster_commit", {"default": self.backend}
        )
        tbl_mgr._flush_all(force=True)
        self.wallet = Wallet
        self.table = cast(Table, tbl_mgr.get_table(Wallet))
        ctx = make_ctx()
        self._caller = ctx.systems = SystemCaller("pytest", tbl_mgr, ctx)

    @property
    def master(self) -> RedisBackendClient:
        return cast(RedisBackendClient, self.backend.master)

    @property
    def aio(self) -> RedisCluster:
        return cast(RedisCluster, self.master.aio)

    def owner_node(self) -> ClusterNode:
        """钱包表的槽现在归哪个节点（客户端看到的）"""
        node = self.aio.get_node_from_key(self.master.row_key(self.table, 1))
        assert node is not None
        return node

    async def add_gold(self, amount: int = 10) -> None:
        self._row_id = await self._caller.call("add_gold", OWNER, amount)

    async def insert(self, owner: int) -> None:
        """不经过 System，直接提交一个新钱包"""
        row = self.wallet.new_row()
        row.owner = owner
        async with self.table.session() as session:
            await session.using(self.wallet).insert(row)
        assert self.master.io.exists(self.master.row_key(self.table, row.id))

    async def warm_up(self) -> None:
        """先正常加一次 10：钱包行有了，连接也建好了。之后重新计数"""
        await self.add_gold(10)
        self.runs.clear()
        self.proxy.commits = 0

    def gold(self) -> int:
        """库里的钱。走同步客户端直连节点，不经过转发，也不碰被测的异步连接"""
        key = self.master.row_key(self.table, self._row_id)
        return int(self.master.io.hget(key, "gold"))  # type: ignore

    async def close(self) -> None:
        await self.backend.close()
        await self.proxy.close()


@pytest.fixture
async def open_app(request, backend_name, new_component_env, new_clusters_env):
    """工厂：另建一个连同一个集群的 backend 和 `WalletApp`。proxied 时异步连接都经过转发"""
    opened: list[WalletApp] = []

    async def _open(url_query: str = "", *, proxied: bool = True) -> WalletApp:
        config = backend_config_by_name(backend_name, request)
        # master_weight 0：System 里的读全走 servant 客户端，被测的 master 异步客户端上只有提交这一件事。
        # 不然读碰巧走了 master 时，安排好的故障会被读用掉
        backend = Backend(
            {**config, "master": config["master"] + url_query, "master_weight": 0}
        )
        proxy = ClusterProxy()
        master = cast(RedisBackendClient, backend.master)
        if proxied:
            nodes = master.io.get_nodes()  # type: ignore
            await proxy.start(
                cast(RedisCluster, master.aio), [int(node.port) for node in nodes]
            )
        app = WalletApp(backend, proxy)
        opened.append(app)
        backend.post_configure([app.wallet])
        return app

    yield _open
    for app in opened:
        await app.close()


def _connections_to(ports: set[int]) -> list[Connection]:
    """本进程里连着这些端口的 redis-py 异步连接，不管挂在谁的池里"""
    return [
        obj
        for obj in gc.get_objects()
        if isinstance(obj, Connection) and obj.port in ports and obj.is_connected
    ]


async def _wait_eof(connections: list[Connection]) -> None:
    """
    等本进程的事件循环收到这些连接的 EOF。

    对端刚断开、EOF 还没到就发命令，和"发出去之后断线"分不开，结果只能算未知；这里要测的是空闲
    的时候就已经断了的连接
    """
    assert connections
    await wait_until(
        lambda: all(c._reader is None or c._reader.at_eof() for c in connections)
    )


def _before_refresh(monkeypatch, app: WalletApp, hook) -> None:
    """被测的客户端每次重读集群拓扑之前先 await hook()"""
    initialize = NodesManager.initialize

    async def hooked(self, *args, **kwargs):
        if self is app.aio.nodes_manager:
            await hook()
        return await initialize(self, *args, **kwargs)

    # NodesManager 有 __slots__，没法只换一个实例上的
    monkeypatch.setattr(NodesManager, "initialize", hooked)


async def _outcome(call: asyncio.Task):
    """调用的结果：返回值，或者抛出的异常"""
    async with asyncio.timeout(30):
        return (await asyncio.gather(call, return_exceptions=True))[0]


# ============ 结果未知：不重发，抛出去，System 只跑一次 ============


@use_redis_cluster_only
async def test_reply_lost_by_disconnect(open_app):
    """提交脚本已经执行、回复因断线丢了"""
    app = await open_app()
    await app.warm_up()

    held = app.proxy.hold_next_commit()
    call = asyncio.create_task(app.add_gold(10))
    await held.executed()
    held.cut()
    outcome = await _outcome(call)

    assert (len(app.runs), app.proxy.commits, app.gold()) == (1, 1, 20)
    assert isinstance(outcome, RedisConnectionError), outcome
    # 之后的提交不受影响
    await app.add_gold(10)
    assert app.gold() == 30


@use_redis_cluster_only
async def test_idle_connections_reconnect_after_unknown_result(open_app):
    """
    一条提交断线之后，同一个节点的其它空闲连接都先重连再用：节点要是没了，它们多半也是死的，直接发进去又是一个
    结果未知，池里有几条就再断几个玩家
    """
    app = await open_app()
    await app.warm_up()
    await asyncio.gather(app.insert(1), app.insert(2))
    (pool,) = _commit_pools(app).values()
    old_streams = [c._writer for c in pool._available_connections]
    assert len(old_streams) == 2

    held = app.proxy.hold_next_commit()
    call = asyncio.create_task(app.insert(3))
    await held.executed()
    held.cut()
    assert isinstance(await _outcome(call), RedisConnectionError)

    await asyncio.gather(app.insert(4), app.insert(5))
    connections = pool._available_connections
    assert len(connections) == 2
    assert all(c.is_connected and c._writer not in old_streams for c in connections)


@use_redis_cluster_only
async def test_reply_lost_by_timeout(open_app):
    """提交脚本已经执行、回复一直没到，等到超时"""
    app = await open_app("?socket_timeout=2")
    await app.warm_up()

    held = app.proxy.hold_next_commit()
    outcome = await _outcome(asyncio.create_task(app.add_gold(10)))

    assert held.was_executed
    assert (len(app.runs), app.proxy.commits, app.gold()) == (1, 1, 20)
    assert isinstance(outcome, RedisTimeoutError), outcome
    await app.add_gold(10)
    assert app.gold() == 30


@use_redis_cluster_only
async def test_in_flight_commit_not_cut_by_other_commands(open_app):
    """
    别的命令让 redis-py 关掉它的全部节点连接时，在途的提交照常拿到回复。

    redis-py 的集群客户端碰到 CLUSTERDOWN、每第 5 次 MOVED、流水线出错都会 aclose()，正在等回复的连接
    也一起关掉。提交要是和它们共用连接，没有任何网络故障也会丢回复：故障切换那几秒里，一条读命令撞上
    CLUSTERDOWN 就把所有在途的提交都变成结果未知
    """
    app = await open_app()
    await app.warm_up()

    held = app.proxy.hold_next_commit()
    call = asyncio.create_task(app.add_gold(10))
    await held.executed()
    await app.aio.aclose()
    held.deliver()
    outcome = await _outcome(call)

    assert (len(app.runs), app.proxy.commits, app.gold()) == (1, 1, 20)
    assert outcome is None, outcome


# ============ 脚本肯定没执行：自己恢复，调用方看不出来 ============


@use_redis_cluster_only
async def test_idle_connection_closed_by_server(open_app):
    """空闲连接被服务端关掉（timeout 配置、CLIENT KILL、节点重启）之后的下一次提交照常成功"""
    app = await open_app(proxied=False)
    await app.warm_up()

    nodes = app.master.io.get_nodes()
    idle = _connections_to({int(node.port) for node in nodes})
    for node in nodes:
        with redis.Redis(host=node.host, port=node.port) as admin:
            admin.client_kill_filter(_type="normal", skipme=True)
    await _wait_eof(idle)

    await app.add_gold(10)
    assert (len(app.runs), app.gold()) == (1, 20)


@use_redis_cluster_only
async def test_idle_connection_reset(open_app):
    """
    空闲连接被 RST（防火墙 / 负载均衡的空闲超时、对端主机重启）或者 keepalive 判死之后的下一次提交照常成功。

    这时 asyncio 在读端挂的是异常，不是 EOF，redis-py 自己的检查看不出来
    """
    app = await open_app()
    await app.warm_up()
    for connection in _connections_to({app.owner_node().port}):
        transport = cast(Any, connection._writer).transport
        # 事件循环收到 RST 时就是这么关连接的
        transport._force_close(ConnectionResetError(104, "Connection reset by peer"))
    await asyncio.sleep(0)

    await app.insert(99)
    assert app.proxy.commits == 1


@use_redis_cluster_only
async def test_script_flushed(open_app):
    """节点上没有提交脚本了（SCRIPT FLUSH、故障切换到的副本）：重新载入后照常成功"""
    app = await open_app()
    await app.warm_up()
    app.master.io.script_flush()

    await app.add_gold(10)
    # 第一条回 NOSCRIPT，载入后再发一条
    assert (len(app.runs), app.proxy.commits, app.gold()) == (1, 2, 20)


@use_redis_cluster_only
async def test_cluster_down_is_retried(open_app):
    """集群暂时不可用（故障切换期间的 CLUSTERDOWN）：等一等再发，恢复后成功"""
    app = await open_app()
    await app.warm_up()
    app.proxy.reject_next_commits(2, "CLUSTERDOWN The cluster is down")

    await app.add_gold(10)
    assert (len(app.runs), app.proxy.commits, app.gold()) == (1, 1, 20)


@use_redis_cluster_only
async def test_retries_run_out(open_app):
    """一直不可用：重试次数用完后抛出最后一次的错误，次数跟着客户端的 retry 走。System 不重跑"""
    app = await open_app()
    await app.warm_up()
    app.aio.set_retry(Retry(NoBackoff(), 1))
    app.proxy.reject_next_commits(2, "CLUSTERDOWN The cluster is down")

    with pytest.raises(ClusterDownError):
        await app.add_gold(10)
    assert (len(app.runs), app.proxy.commits, app.gold()) == (1, 0, 10)


@use_redis_cluster_only
async def test_topology_refresh_is_shared(open_app, monkeypatch):
    """
    一批提交同时碰上集群不可用：共用重读到的拓扑。每个都自己读一遍的话，每次几毫秒 CPU，节点失联时会把整个
    worker 拖住
    """
    app = await open_app()
    await app.warm_up()
    refreshes = 0

    async def count():
        nonlocal refreshes
        refreshes += 1

    _before_refresh(monkeypatch, app, count)
    owners = range(100, 120)
    app.proxy.reject_next_commits(len(owners), "CLUSTERDOWN The cluster is down")

    await asyncio.gather(*(app.insert(owner) for owner in owners))
    assert app.proxy.commits == len(owners)
    # 机器忙的时候这批提交会前后拉开，可能不止读一次
    assert 1 <= refreshes <= 5


@use_redis_cluster_only
async def test_handshake_failure_is_retried(open_app):
    """
    节点连得上、握手时断开（节点正在重启，前面有端口转发）：连接都没建成，提交还没发出去，重试。

    和"发出去之后断线"抛的是同一种 ConnectionError，不能只看异常类型
    """
    app = await open_app()
    await app.warm_up()
    port = app.owner_node().port
    idle = _connections_to({port})
    app.proxy.restart_node(port, refuse=3)
    await _wait_eof(idle)

    await app.add_gold(10)
    assert app.proxy.refusals_left(port) == 0
    assert (len(app.runs), app.proxy.commits, app.gold()) == (1, 1, 20)


@use_redis_cluster_only
async def test_connection_refused_is_retried(open_app, monkeypatch):
    """节点拒绝连接（进程没起来）：重试，恢复后成功"""
    app = await open_app()
    await app.warm_up()
    owner_port = app.owner_node().port
    idle = _connections_to({owner_port})
    app.proxy.restart_node(owner_port)
    await _wait_eof(idle)

    refused = 0
    open_connection = asyncio.open_connection

    async def refusing(host=None, port=None, **kwargs):
        nonlocal refused
        if port == owner_port and refused < 3:
            refused += 1
            raise ConnectionRefusedError(111, "Connection refused")
        return await open_connection(host, port, **kwargs)

    monkeypatch.setattr(asyncio, "open_connection", refusing)
    await app.add_gold(10)
    assert refused == 3
    assert (len(app.runs), app.proxy.commits, app.gold()) == (1, 1, 20)


# ============ 槽不在原来的节点上了：跟着重定向走 ============


@use_redis_cluster_only
async def test_moved(open_app, monkeypatch):
    """
    拓扑过期、发错了节点：跟着 MOVED 直接发给新主人，不等拓扑重读完（可能正卡在一个失联的节点上）；
    拓扑随后更正过来
    """
    app = await open_app(proxied=False)
    await app.warm_up()
    slot = app.aio.keyslot(app.master.row_key(app.table, 1))
    owner = app.owner_node()
    stranger = next(n for n in app.aio.get_primaries() if n != owner)
    app.aio.nodes_manager.slots_cache[slot] = [stranger]
    refreshable = asyncio.Event()
    _before_refresh(monkeypatch, app, refreshable.wait)

    async with asyncio.timeout(10):
        await app.insert(99)
    refreshable.set()
    await wait_until(lambda: app.owner_node() == owner)


@use_redis_cluster_only
async def test_slot_missing_from_topology(open_app):
    """拓扑里没有这个槽：重读一遍拓扑再发"""
    app = await open_app(proxied=False)
    await app.warm_up()
    slot = app.aio.keyslot(app.master.row_key(app.table, 1))
    del app.aio.nodes_manager.slots_cache[slot]

    await app.insert(99)
    assert app.owner_node()


@use_redis_cluster_only
async def test_ask(open_app):
    """槽正在迁走、key 已经不在原节点上：跟着 ASK 到目标节点执行（ASKING 要在同一条连接上先发）"""
    app = await open_app(proxied=False)
    # 单独用一个簇 id（别的用例不碰的槽），迁移状态只挂在它上面
    cluster_id = 4321
    async with app.backend.session("cluster_commit", cluster_id) as session:
        row = app.wallet.new_row()
        row.owner = 1
        await session.using(app.wallet).insert(row)
    key = f"cluster_commit:Wallet:{{CLU{cluster_id}}}:id:"
    slot = app.aio.keyslot(key)
    owner = app.aio.get_node_from_key(key)
    target = next(n for n in app.aio.get_primaries() if n != owner)
    source = redis.Redis(port=owner.port)
    dest = redis.Redis(port=target.port)

    def asking(*command):
        with dest.pipeline(transaction=False) as pipe:
            pipe.execute_command("ASKING")
            pipe.execute_command(*command)
            return pipe.execute()[1]

    def setslot(node: redis.Redis, *state):
        node.execute_command("CLUSTER", "SETSLOT", slot, *state)

    try:
        # 目标节点上连脚本都没有
        dest.script_flush()
        setslot(dest, "IMPORTING", source.execute_command("CLUSTER", "MYID"))
        setslot(source, "MIGRATING", dest.execute_command("CLUSTER", "MYID"))
        async with app.backend.session("cluster_commit", cluster_id) as session:
            row = app.wallet.new_row()
            row.owner, row.gold = 2, 55
            await session.using(app.wallet).insert(row)
        assert asking("HGET", f"{key}{row.id}", "gold") == b"55"
    finally:
        for left in dest.execute_command("CLUSTER", "GETKEYSINSLOT", slot, 100):  # type: ignore
            asking("UNLINK", left)
        setslot(source, "STABLE")
        setslot(dest, "STABLE")
        source.close()
        dest.close()


# ============ 提交自己的连接池 ============


def _commit_pools(app: WalletApp) -> dict[str, HeTuConnectionPool]:
    """{节点名: 提交用的连接池}"""
    runner = app.master._cluster_commits
    assert runner is not None
    return {
        name: cast(HeTuConnectionPool, client.connection_pool)
        for name, client in runner._clients.items()
    }


@use_redis_cluster_only
async def test_commit_pool_and_redis_internals_pinned(open_app):
    """提交用的是自己的池；依赖的 redis-py 内部接口，redis-py 升级改了会先挂在这"""
    app = await open_app(proxied=False)
    await app.warm_up()
    owner = app.owner_node()
    pools = _commit_pools(app)
    assert list(pools) == [owner.name]
    pool = pools[owner.name]
    assert isinstance(pool, HeTuConnectionPool) and pool._lean
    assert (pool.max_connections, pool.timeout) == (64, 5.0)  # 默认配置

    # 出错不重试
    connection = pool._available_connections[-1]
    assert connection.retry.get_retries() == 0
    # 维护通知开着时 redis-py 8.1.0 查不出空闲连接已经断了（见 _new_client）：节点的连接参数里带着它，
    # 提交的池里要关掉
    assert "maint_notifications_config" in owner.connection_kwargs
    assert not pool.maint_notifications_enabled()
    assert not connection.maint_notifications_config
    # 重试名单里有建连接会抛的两种；重读拓扑能指定最后才问的节点
    assert {RedisConnectionError, RedisTimeoutError} <= set(
        RedisCluster.ERRORS_ALLOW_RETRY
    )
    assert cluster_commit._CAN_ASK_LAST

    # 副本客户端不提交，没有这个池
    assert cast(RedisBackendClient, app.backend.servant)._cluster_commits is None


@pytest.mark.parametrize(
    ("error", "not_sent"),
    [
        (RedisConnectionError("refused"), True),
        (RedisTimeoutError("connect timeout"), True),
        # 再试也没用的：照原样抛，不当作"连不上"去重试
        (AuthenticationError("WRONGPASS"), False),
    ],
)
async def test_connect_errors_told_apart(monkeypatch, error, not_sent):
    """建连接时的错误：连不上的标记成"肯定没发出去"，口令不对之类的原样抛出；名额都要还回去"""

    async def broken(self, connection):
        raise error

    monkeypatch.setattr(HeTuConnectionPool, "ensure_connection", broken)
    pool = cluster_commit._CommitPool(host="127.0.0.1", max_connections=1)
    with pytest.raises(cluster_commit._ConnectFailed if not_sent else type(error)) as e:
        await pool.get_connection()
    assert (e.value.error if not_sent else e.value) is error
    assert pool.idle


@use_redis_cluster_only
async def test_full_pool_waits_once(open_app):
    """提交的连接都在用：排队，等超时了照单机模式抛 ConnectionError，不当作节点连不上再试一轮"""
    app = await open_app("?max_connections=1")
    await app.warm_up()
    (pool,) = _commit_pools(app).values()
    assert pool.max_connections == 1
    pool.timeout = 0.2
    waits = 0
    wait_for_connection = pool._wait_for_connection

    async def counting():
        nonlocal waits
        waits += 1
        return await wait_for_connection()

    pool._wait_for_connection = counting  # type: ignore[method-assign]
    held = app.proxy.hold_next_commit()
    first = asyncio.create_task(app.add_gold(10))
    await held.executed()
    with pytest.raises(RedisConnectionError, match="No connection available"):
        await app.insert(99)
    assert waits == 1
    held.deliver()
    await first
    assert (len(app.runs), app.gold()) == (1, 20)


@use_redis_cluster_only
async def test_clients_of_removed_nodes_are_closed(open_app):
    """节点换了地址（故障后重建）：给新节点建池时，已经不在集群里、又没在用的旧池关掉，不会越攒越多"""
    app = await open_app(proxied=False)
    await app.warm_up()
    runner = app.master._cluster_commits
    assert runner is not None
    owner = app.owner_node()
    # 假装集群里原来有两个别的节点：一个空闲、一个还有提交在途
    idle, busy = (runner._new_client(owner) for _ in range(2))
    await idle.ping()
    in_use = await busy.connection_pool.get_connection()
    runner._clients.update({"10.0.0.1:6379": idle, "10.0.0.2:6379": busy})
    idle_conn = cast(HeTuConnectionPool, idle.connection_pool)._available_connections[0]
    assert idle_conn.is_connected

    stranger = next(n for n in app.aio.get_primaries() if n != owner)
    await runner._add_client(stranger)
    assert set(runner._clients) == {owner.name, stranger.name, "10.0.0.2:6379"}
    assert not idle_conn.is_connected
    assert in_use.is_connected
    await busy.connection_pool.release(in_use)


@use_redis_cluster_only
async def test_reset_and_close(open_app):
    """换事件循环时丢掉提交的连接、下次重建；关闭后端时提交的连接也关掉"""
    app = await open_app(proxied=False)
    await app.warm_up()
    (before,) = _commit_pools(app).values()
    # 真的换循环时旧连接随旧循环一起没了，这里还在同一个循环里，手工关掉
    old_connections = list(before._available_connections)
    await app.master.reset_async_connection_pool()
    assert _commit_pools(app) == {}
    for connection in old_connections:
        await connection.disconnect()

    await app.add_gold(10)
    (after,) = _commit_pools(app).values()
    assert after is not before
    assert app.gold() == 20
    connection = after._available_connections[-1]
    assert connection.is_connected
    await app.backend.close()
    assert not connection.is_connected
    assert _commit_pools(app) == {}
