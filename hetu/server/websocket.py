"""
处理一个 ws 连接：握手、建连接上下文、跑收发两个协程，最后拆连接。与 Web 框架无关，经
`conn.WsConnection` 收发，由各框架的适配层在 ws 握手完成之后调用 `serve_connection`。

@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com

Serve one WebSocket connection, independent of the web framework.
"""

import asyncio
import contextlib
import logging
import time
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

from ..common.stats import STATS
from ..data.sub import SubscriptionBroker
from ..endpoint import connection
from ..endpoint.executor import EndpointExecutor
from ..endpoint.poke import UserPoke
from ..i18n import _
from ..system.caller import SystemCaller
from ..system.context import SystemContext
from .config import max_range_limit, rate_limits
from .conn import ConnectionClosed, Draining
from .pipeline import ServerMessagePipeline
from .poke import PokeRunner, call_poke_system, on_poke_defined
from .receiver import (
    PUSH_CLOSE,
    PUSH_DRAINED,
    client_handler,
    close_connection,
    direct_calls,
)

if TYPE_CHECKING:
    from .admission import AnonymousSlot
    from .conn import WsConnection
    from .runtime import WorkerRuntime

logger = logging.getLogger("HeTu.root")
replay = logging.getLogger("HeTu.replay")
DISCONNECT_SYSTEM = "on_disconnect"
# 等客户端握手消息的时间（秒）
HANDSHAKE_TIMEOUT = 10
# push_queue 最多排多少条要发的回复，满了接收协程就等着（客户端网络拥塞时）
PUSH_QUEUE_SIZE = 1024
# 塞进 push_queue 叫醒空闲等在 get() 上的发送循环去取待发区：hub 把订阅推送交到门面时由它的
# 叫醒函数塞进来（见 SubscriptionBroker.bind_sender_）
PUSH_UPDATES = object()
# 订阅推送最多被排着的回复压住多久（秒，约一个合批间隔），见 send_loop
PUSH_MAX_HOLD = 0.1
# 等推送额度时最少等多久（秒）：浮点误差、定时器略早醒来时算出的等待可能是 0 或极小的数，别空转
THROTTLE_MIN_WAIT = 0.001


class PushQueue(asyncio.Queue[Any]):
    """
    连接的 push_queue：按请求顺序排着要发的回复（RPC 回复、订阅回复的占位）和几个哨兵。

    回复能当场发就不排队（`conn.try_reply`），省掉叫醒发送循环。排进来的计入 `conn.unsent_replies`，发送循环写出去之后
    减掉：前面还有没写出去的，后面的回复就都得排队，先后不乱。

    另记着排在里面的订阅回复占位（future）有几个：一个都没有时，登记过的订阅的回复都已发出（占位先于登记入队），
    发送循环据此判断推送能不能插到排着的回复前面（见 send_loop）
    """

    def __init__(self, conn: WsConnection, maxsize: int = 0) -> None:
        self._conn = conn
        super().__init__(maxsize)

    def _init(self, maxsize: int) -> None:
        super()._init(maxsize)
        self.placeholders = 0

    async def put(self, item: Any) -> None:
        # 哨兵、占位都不是 list
        if type(item) is list and self._conn.try_reply(item):
            log_sent(item)
            return
        await super().put(item)

    def _put(self, item: Any) -> None:
        if isinstance(item, asyncio.Future):
            self.placeholders += 1
            self._conn.unsent_replies += 1
        elif type(item) is list:
            self._conn.unsent_replies += 1
        super()._put(item)

    def _get(self) -> Any:
        item = super()._get()
        if isinstance(item, asyncio.Future):
            self.placeholders -= 1
        return item


def log_sent(message: Any) -> None:
    """回放日志里记一条发给客户端的消息。关着的时候不转成文本"""
    if replay.isEnabledFor(logging.DEBUG):
        replay.debug(">>> " + str(message))


async def serve_connection(
    runtime: WorkerRuntime,
    conn: WsConnection,
    instance: str,
    *,
    anonymous_slot: AnonymousSlot | None = None,
) -> None:
    """
    处理一个 ws 连接，适配层在 ws 握手（HTTP upgrade）完成之后调用，instance 是路径里的实例名。
    anonymous_slot 是适配层在升级之前给这条连接占的匿名名额（`runtime.anonymous_connections`），登录成功时在这里
    还掉；连接结束时由适配层还（重复还没关系）。

    握手、建连接上下文之后，收、发各起一个协程，任意一边结束就拆连接（停收发协程、断线 System、
    删 Connection 行、退订）；关服排空时接收那一边先停，等发送那一边发完回复再拆。返回时连接已经
    拆完。收发期间本协程被取消（框架在断线、关服时取消 handler，比如开了 aiohttp 的
    handler_cancellation）时照常拆完再返回，取消不往外抛；拆连接的任务受 shield 保护，本协程再被
    取消也会跑完。

    不管从哪里结束（握手失败、初始化失败、正常拆完），最后都按这条连接活了多久、本端用什么码断开的，给按 IP 的
    短连接限制记账（`runtime.short_connections`，设计稿 docs/superpowers/specs/2026-11-29-flood-limits-design.md
    §4.3）。

    Serve one WebSocket connection after the framework finished the opening handshake.
    Returns once the connection is torn down.
    """
    limiter = runtime.short_connections
    started = limiter.clock()
    exempt = False
    try:
        exempt = await _serve_connection(runtime, conn, instance, anonymous_slot)
    except Exception:
        # 意外的异常是服务器的问题（适配层随后以 1011 断开），不扣。取消（CancelledError）照常记账
        exempt = True
        raise
    finally:
        limiter.closed(
            conn.client_ip, limiter.clock() - started, conn.close_code, exempt=exempt
        )


async def _serve_connection(
    runtime: WorkerRuntime,
    conn: WsConnection,
    instance: str,
    anonymous_slot: AnonymousSlot | None,
) -> bool:
    """
    serve_connection 的本体：握手、建连接上下文、跑收发、拆连接。返回这条连接要不要免于按 IP 的短连接记账：
    关服（握手前就排空了），或者连接建立之前服务器自己出错（初始化失败），客户端左右不了，返回真；其余返回假
    """
    conn_id = conn.conn_id
    current_task = asyncio.current_task()
    assert current_task, "Must be called in an asyncio task"
    logger.info(
        _("🔗 [📡WSConnect] 新连接：{instance}: {conn_id}").format(
            instance=instance, conn_id=conn_id
        )
    )

    # 获得客户端握手消息
    msg_pipe = ServerMessagePipeline()
    try:
        handshake_msg = await conn.recv(timeout=HANDSHAKE_TIMEOUT)
    except Draining:
        logger.info("New Connect Error: server shutting down before handshake")
        return True  # 关服，不计入短连接
    except ConnectionClosed:
        logger.info("New Connect Error: closed before handshake")
        return False
    if handshake_msg is None:
        logger.info("New Connect Error: handshake timeout")
        close_connection(conn, connection.CLOSE_REJECTED)
        return False
    if not isinstance(handshake_msg, (bytes, bytearray)):
        logger.info("New Connect Error: Invalid handshake message type")
        close_connection(conn, connection.CLOSE_REJECTED)
        return False
    try:
        handshake_msg = msg_pipe.decode(None, handshake_msg)
    except Exception as e:  # noqa: BLE001 握手包来自客户端，解不开都算格式错
        logger.info(f"New Connect Error: undecodable handshake message: {e}")
        close_connection(conn, connection.CLOSE_REJECTED)
        return False
    if not isinstance(handshake_msg, list):
        logger.info("New Connect Error: Invalid handshake message format")
        close_connection(conn, connection.CLOSE_REJECTED)
        return False

    # 进行握手处理，获得连接上下文
    if len(handshake_msg) != msg_pipe.num_handshake_layers:
        logger.info(
            "New Connect Error: client pipeline layers count "
            "does not match server pipeline"
        )
        close_connection(conn, connection.CLOSE_REJECTED)
        return False

    # 在客户端握手后，才返回实例是否存在的错误，防止暴露实例信息给扫描器
    if instance not in runtime.table_managers:
        logger.info(
            _("New Connect Error: 错误的路径，实例名不存在: {instance}").format(
                instance=instance
            )
        )
        close_connection(conn, connection.CLOSE_REJECTED)
        return False
    tbl_mgr = runtime.table_managers[instance]

    # 返回握手结果
    try:
        pipe_ctx, reply = msg_pipe.handshake(handshake_msg)
        await conn.send(reply)
    except ConnectionClosed:
        logger.info("New Connect Error: closed during handshake")
        return False
    except Exception as e:  # noqa: BLE001 握手包来自客户端，出什么异常都只断开该连接
        logger.info(f"New Connect Error: handshake failed: {e}")
        try:
            with contextlib.suppress(ConnectionClosed):
                await conn.send(msg_pipe.encode(None, []))
        finally:
            close_connection(conn, connection.CLOSE_REJECTED)
        return False

    # 之后的消息都由内核编解码
    codec = msg_pipe.codec(pipe_ctx)

    # 初始化Context，一个连接一个Context
    context = SystemContext(
        caller=0,
        connection_id=0,
        address=conn.client_ip,
        group="guest",
        user_data={},
        timestamp=0,
        request=conn.request,
        systems=None,  # type: ignore
    )
    # 接收频率上限与推送额度（令牌桶，见 ConnectionFloodChecker、PushBudget），建 runtime 时已经校验过。每个连接一份
    # 新的列表：elevate 换档、System 里就地改，都只影响本连接，不会改到配置里那一份。运行中把配置改坏了的话这里抛
    # 异常，按服务器出错处理（不计入短连接）
    context.configure(
        client_limits=rate_limits(runtime.config, "CLIENT_SEND_LIMITS"),
        server_limits=rate_limits(runtime.config, "SERVER_SEND_LIMITS"),
        max_row_sub=runtime.config.get("MAX_ROW_SUBSCRIPTION", 1000),
        max_index_sub=runtime.config.get("MAX_INDEX_SUBSCRIPTION", 50),
        max_table_sub=runtime.config.get("MAX_TABLE_SUBSCRIPTION", 20),
    )

    # 初始化System执行器，一个连接一个执行器
    namespace = runtime.config["NAMESPACE"]
    system_caller = SystemCaller(namespace, tbl_mgr, context)
    context.systems = system_caller

    # 初始化Endpoint执行器，一个连接一个执行器
    endpoint_executor = EndpointExecutor(namespace, tbl_mgr, context)

    broker: SubscriptionBroker | None = None
    # 收发两个协程的句柄：拆连接时按句柄取消，不按名字找（名字万一重复会取消到别的连接）
    recv_task: asyncio.Task | None = None
    send_task: asyncio.Task | None = None
    closing = False  # 已进入拆连接流程：之后收到的"被顶号"核查结果不作数
    # 后台的顶号核查（登录后、收到顶号通知后起的），同一时刻只留一个，拆连接时取消
    recheck_task: asyncio.Task | None = None
    # 戳（hetu.poke）的执行器：应用定义了 on_poke 时才有，拆连接时关掉、等它跑完再跑断线 System
    poke_runner: PokeRunner | None = None
    # 关服时要等本连接拆完再关后端，见 WorkerRuntime.wait_connections_closed
    runtime.live_connections.add(current_task)
    current_task.add_done_callback(runtime.live_connections.discard)
    exempt = False
    try:
        # 分配连接 id，不碰后端：Connection 行在登录时（elevate）才插入（设计稿
        # 2026-11-29-lazy-connection-row §3.1）。从登录起不管哪一步失败或被取消，都要走到 finally 里的
        # terminate() 把它删掉：这行没有 TTL 也没有清理任务，漏掉就一直留在库里
        await endpoint_executor.initialize(conn.client_ip)

        # 初始化订阅管理器，一个连接一个订阅管理器
        broker = SubscriptionBroker(
            runtime.default_backend,
            max_table_rows=runtime.config.get("MAX_TABLE_SUBSCRIPTION_ROWS", 100_000),
            max_range_limit=max_range_limit(runtime.config),
        )

        # 被顶号通知：登录后订阅 Connection 表 "owner == 本用户" 这个索引值频道（owner 声明了
        # point_sub），收到通知才重查，RPC 路径上不再每次读库；收到通知还在后台核查几次，被顶号就
        # 断连，不用等它下次调用。订索引值频道而不是本连接那行的行频道：行频道会被本连接自己的心跳
        # HSET(last_active) 每 ENDPOINT_CALL_IDLE_TIMEOUT/5 秒触发一次，白白重查；值频道只在有行
        # "进入"本用户时才有消息（commit 只发进入），心跳碰不到它。顶号正是这样：别处登录的
        # elevate() 在同一个事务里给本行打标记（owner 改成 0，离开，不发）、插入新连接那行（owner 是
        # 本用户，进入，发）。只把本行 owner 改走而没有行进入本用户（后台工具踢人），不会有通知，要等
        # 下次调用时按 CONNECTION_ALIVE_RECHECK_INTERVAL 兜底重查。删掉本行不算踢人：读不到本行
        # 按副本还没同步到算没被顶号（ConnectionAliveChecker）。
        # 频道名与 hub 必须是同一个后端，否则保持每次都查
        conn_tbl = tbl_mgr.get_table(connection.Connection)
        watch_owner: Callable[[int], Awaitable[None]] | None = None
        if conn_tbl is not None and conn_tbl.backend is runtime.default_backend:
            alive_checker = endpoint_executor.alive_checker
            mark_dirty = alive_checker.enable_notify_mode()

            async def recheck_alive():
                # 读副本，只信"看到被打了标记"：触发这次核查的顶号刚提交，副本上可能还没有，所以每次读之前都
                # 等几个复制延迟预算，没读到被顶号就往后再等、再读。没有调用的连接只能靠这里发现（设计稿
                # 2026-11-29-lazy-connection-row §3.3）
                for budgets in connection.KICK_RECHECK_BUDGETS:
                    await connection.wait_replication_budget(budgets)
                    try:
                        kicked = await alive_checker.kicked(context)
                    except Exception as e:  # noqa: BLE001 读库失败不致命：接着等下一档再读，兜底间隔和下次调用也还会查
                        logger.warning(
                            _("⚠️ [📡WSConnect] 顶号核查读库失败：{err}").format(
                                err=f"{type(e).__name__}:{e}"
                            )
                        )
                        continue
                    if closing:
                        # 核查发起于拆连接之前、读回来时已在拆的：读到的被顶号已经记下（断线 System 按它跑），
                        # 不再断开
                        return
                    if kicked:
                        close_msg = _(
                            "⛓️ [📡WSConnect] 连接已被顶号，主动断开：{ctx}"
                        ).format(ctx=context)
                        replay.info(close_msg)
                        logger.info(close_msg)
                        # 先发带原因的 close 再断开，客户端据此提示"账号已在别处登录"
                        close_connection(conn, connection.CLOSE_KICKED)
                        return
                if not alive_checker.row_seen:
                    logger.warning(
                        _(
                            "⚠️ [📡WSConnect] 登录之后一直读不到本连接的 Connection 行（副本落后太多，"
                            "或者主从切换丢了这次插入），之后判不出它有没有被顶号：{ctx}"
                        ).format(ctx=context)
                    )

            def start_recheck() -> None:
                # 同一条连接同时只留一个后台核查：新的通知重新开始计。拆连接已经开始就不起了：断线 System 之前
                # 会再核一次，开始拆的时候还在等的那个也已经取消
                nonlocal recheck_task
                if closing:
                    return
                if recheck_task is not None and not recheck_task.done():
                    recheck_task.cancel()
                recheck_task = runtime.tasks.spawn(recheck_alive())

            def on_owner_changed():
                # 在 hub 的监听协程里同步调用：只置标记 + 起短任务，不能 await
                mark_dirty()
                start_recheck()

            async def watch_owner_(user_id: int) -> None:
                # 登录的那次调用返回前订上；订阅生效之前就被顶号的话收不到通知，订上后在后台核查，
                # 不拖慢登录的回复
                assert broker is not None
                await broker.watch_channel(
                    conn_tbl.backend.servant.index_value_channel(
                        conn_tbl, "owner", user_id
                    ),
                    on_owner_changed,
                )
                start_recheck()

            watch_owner = watch_owner_

        # 戳（hetu.poke）：应用定义了 on_poke 时，登录后订本用户那一行 UserPoke 的行频道（行 key 的 keyspace 通知，
        # 只有 poke 写它，心跳碰不到），收到就交给执行器按复制延迟预算排着跑 on_poke（设计稿
        # docs/superpowers/specs/2026-12-08-connection-poke-design.md §3.3）。频道名与 hub 必须是同一个后端
        poke_tbl = tbl_mgr.get_table(UserPoke)
        watch_poke: Callable[[int], Awaitable[None]] | None = None
        if (
            poke_tbl is not None
            and poke_tbl.backend is runtime.default_backend
            and on_poke_defined()
        ):

            async def run_on_poke() -> None:
                # 拆连接已经开始、已确认被顶号的不跑：连接已经不代表这个用户。被顶号但还没发现的照跑，同它这期间的 RPC
                checker = endpoint_executor.alive_checker
                if closing or not context.caller or checker.kicked_seen:
                    return
                await call_poke_system(system_caller.namespace, tbl_mgr, context)

            runner = poke_runner = PokeRunner(run_on_poke, runtime.tasks.spawn)

            async def watch_poke_(user_id: int) -> None:
                assert broker is not None and poke_tbl is not None
                await broker.watch_channel(
                    poke_tbl.backend.servant.row_channel(poke_tbl, user_id),
                    runner.poked,
                )
                # 订阅生效之前（login System 读完数据到订上之间）来的戳收不到通知：订上之后当作收到一次，补跑
                runner.poked()

            watch_poke = watch_poke_

        async def on_elevated(user_id: int) -> None:
            # 登录钩子总是挂上：登录了就不再算匿名连接，先还名额（订通知失败也还掉），通知模式下再订顶号通知，应用
            # 定义了 on_poke 再订戳的通知
            if anonymous_slot is not None:
                anonymous_slot.release()
            if watch_owner is not None:
                await watch_owner(user_id)
            if watch_poke is not None:
                await watch_poke(user_id)

        endpoint_executor.on_elevated = on_elevated

        # 初始化push消息队列
        push_queue = PushQueue(conn, PUSH_QUEUE_SIZE)

        # 接收频率上限（CLIENT_SEND_LIMITS，超了断开）与推送额度（SERVER_SEND_LIMITS，不够了推送就等着）
        flood_checker = connection.ConnectionFloodChecker()
        push_budget = connection.PushBudget(context)

        # 常见的 RPC 由内核直接做完，其余的消息交给 client_handler
        conn.start(
            codec,
            direct_calls(
                endpoint_executor,
                broker,
                push_queue,
                flood_checker,
                int(runtime.config.get("DEBUG", 0)),
            ),
        )

        def pack(reply) -> bytes:
            log_sent(reply)
            return codec.encode(reply)

        # 订阅推送不另开协程：hub 交到门面的待发区时，发送循环空闲就塞 PUSH_UPDATES 叫醒它，由它
        # 直接取走发送。队列满时不塞：那时发送循环不会等在 get() 上，发完队列会回来取待发区
        def wake_sender() -> None:
            with contextlib.suppress(asyncio.QueueFull):
                push_queue.put_nowait(PUSH_UPDATES)

        broker.bind_sender_(wake_sender)

        # 收、发各起一个协程，下面等任意一边结束。不能只等发送循环：接收协程结束时队列要是满着，
        # PUSH_CLOSE 塞不进去，而发送循环可能正卡在 send 上（对端不读数据），要等到 fail 的
        # abort 兜底才醒，这期间连接拆不掉，还会多打一条发送异常
        recv_task = runtime.tasks.spawn(
            client_handler(
                conn,
                endpoint_executor,
                broker,
                push_queue,
                flood_checker,
                int(runtime.config.get("DEBUG", 0)),
            ),
            name=f"client_handler:{conn_id}",
        )
        send_task = runtime.tasks.spawn(
            _send_side(conn, broker, push_queue, pack, push_budget),
            name=f"ws_send:{conn_id}",
        )

        # 删除当前长连接用不上的临时变量
        del namespace
    except Exception as e:
        # 初始化失败只能断开（这时还没登录，没有 Connection 行）。这是服务器自己的问题（订阅管理器建不起来
        # 之类），客户端左右不了：不计入短连接
        exempt = True
        err_msg = _("❌ [📡WSConnect] 连接初始化异常：{err}").format(
            err=f"{type(e).__name__}:{e}"
        )
        replay.info(err_msg)
        logger.exception(err_msg)
        close_connection(conn, connection.CLOSE_INTERNAL_ERROR)
    else:
        assert recv_task is not None and send_task is not None
        try:
            await asyncio.wait(
                (recv_task, send_task), return_when=asyncio.FIRST_COMPLETED
            )
            if not send_task.done() and _drained(recv_task):
                # 关服排空：接收协程停下了、不再收新消息，等发送协程把排在前面的回复发完、以 1001
                # 断开。不能接收协程一停就拆：发送协程会被取消，回复就发不出去了。排空超时由适配层
                # 兜底（fail 再取消收发协程）
                await asyncio.wait((send_task,))
        except asyncio.CancelledError:
            # 本协程被取消了（框架在断线、关服时取消 handler）：照常拆连接，取消不往外抛（撤销这次
            # 取消请求，免得 cancelling() 一直留着计数）。wait 被取消时不会取消它在等的协程，
            # 由下面的清理去取消
            current_task.uncancel()
        if (protocol_error := conn.protocol_error()) is not None:
            err_msg = _("❌ [📡WSConnect] WS协议异常：{exc}").format(exc=protocol_error)
            replay.info(err_msg)
            logger.error(err_msg, exc_info=protocol_error)
    finally:
        # 连接断开，强制关闭此协程时也会调用。
        # 清理放进独立 task 并 shield：本协程要是在清理里的某个 await 上被取消（框架在断线时取消
        # handler，原来的 Sanic 就是这样），后面的 terminate() 就跑不到，Connection 行同样泄漏；
        # shield 让本协程被取消时清理照常跑完。
        # 不登记进任务表，关服时不能被取消：runtime.stop() 先等它跑完（wait_connections_closed）
        # 再关后端
        closing = True
        # 还在等的后台顶号核查不用再跑了：断线 System 之前会再核一次
        if recheck_task is not None:
            recheck_task.cancel()
        # 戳的执行器：之后的通知不再起任务；还在跑的 on_poke 和收发协程一起取消、等它结束，再跑断线 System，
        # 免得 on_poke 在断线 System 之后又以用户身份写库
        poke_task = poke_runner.close() if poke_runner is not None else None
        cleanup_task = asyncio.create_task(
            _cleanup_connection(
                conn_id,
                (recv_task, send_task, poke_task),
                system_caller,
                context,
                endpoint_executor,
                broker,
            ),
            name=f"ws_cleanup:{conn_id}",
        )
        runtime.cleanup_tasks.add(cleanup_task)  # 保持引用免得被 gc
        cleanup_task.add_done_callback(runtime.cleanup_tasks.discard)
        await asyncio.shield(cleanup_task)
    return exempt


def _drained(recv_task: asyncio.Task) -> bool:
    """接收协程是因为关服排空停下的（client_handler 返回 True）"""
    return (
        recv_task.done()
        and not recv_task.cancelled()
        and recv_task.exception() is None
        and recv_task.result() is True
    )


async def _send_side(
    conn: WsConnection,
    broker: SubscriptionBroker,
    push_queue: PushQueue,
    pack: Callable[[Any], bytes],
    budget: connection.PushBudget,
) -> None:
    """连接的发送协程：跑 send_loop，兜住它的异常。返回时连接已在断开"""
    try:
        await send_loop(conn, broker, push_queue, pack, budget)
    except ConnectionClosed:
        pass  # 对端已断开，或接收协程那边已经 fail 了连接
    except Exception as e:
        err_msg = _("❌ [📡WSSender] 发送数据异常：{err}").format(
            err=f"{type(e).__name__}:{e}"
        )
        replay.info(err_msg)
        logger.exception(err_msg)
        # 不 fail 的话，返回之后由框架按正常关闭（1000）断开，客户端会以为是服务端主动下线
        close_connection(conn, connection.CLOSE_INTERNAL_ERROR)


async def send_loop(
    conn: WsConnection,
    broker: SubscriptionBroker,
    push_queue: PushQueue,
    pack: Callable[[Any], bytes],
    budget: connection.PushBudget,
) -> None:
    """
    连接的发送循环：按顺序发 push_queue 里的回复（没能当场发的 RPC 回复、订阅回复的占位），
    队列空了就取门面的待发区发订阅推送。订阅推送不进队列，留在待发区里按 sub_id / row_id 合并。
    订阅回复的占位先于登记放进队列，队列空了就说明登记之前放的占位都已发出，推送不会抢到它的回复
    前面（设计稿 2026-09-29-push-path-and-gc §2）。
    回复优先，但推送不能一直等队列空：客户端连着发 RPC、链路又慢时队列可能一直不空。推送被排着的回复
    压住超过 PUSH_MAX_HOLD 秒，而队列里一个订阅回复的占位都没有（登记过的订阅的回复都已发出）时，
    先插一轮推送。在等占位的期间不插：那个占位是哪个订阅的还不知道。
    推送按发送额度发（budget，SERVER_SEND_LIMITS，设计稿 2026-12-10-push-throttle §3.6）：每帧推送用掉一个
    令牌，额度不够时按开始等的先后只取一部分，剩下的留在待发区继续合并，订阅之间轮流；一帧的额度都没有时
    等到补回来，等的是 push_queue，回复照常随到随发。回复和 sync 不计额度，发送这一侧不再因为超限断开。
    等推送的调用（rpcs）的 ["sync", id] 随推送一起取、排在它等的推送后面发（门面的 take_synced_，设计稿
    2026-10-10-rpcs-sync §4.5、2026-12-10-push-throttle §3.5），推送被延后时它跟着延后。
    pack 把一条回复 / 推送编成要发的帧。压缩、加密都是按顺序的流，接收协程那边又可能当场发回复，所以编好一帧要马上交给
    conn.send，中间不能 await。
    返回时连接已在断开：收到 PUSH_CLOSE（接收协程已经 fail 了连接）、订阅初始化失败、关服排空（收到
    PUSH_DRAINED，发完排在前面的回复和待发区的推送之后以 1001 断开）。连接已断开时 send 抛出的
    ConnectionClosed 不接，交给调用方
    """
    loop = asyncio.get_running_loop()
    # 能发的推送 / sync 开始被排着的回复压住的时刻；没有能发的、或发出去了就清掉
    held_since: float | None = None
    # 推送正因额度不够在等：之后取走发出的推送计入"因额度延后"的统计（设计稿 2026-12-10-push-throttle §3.10）
    throttling = False
    while True:
        pushes_waiting = broker.has_updates_()
        allowance = budget.allowance() if pushes_waiting else 0.0
        if not pushes_waiting:
            throttling = False
        elif allowance < 1:
            # 有推送、一帧的额度都没有：在限速。不管队列里有没有回复排着，客户端一直发 RPC 时发送循环进不了下面等额度
            # 的分支，在那里才置的话，这期间延后的推送就漏记了
            throttling = True
        ready = (pushes_waiting and allowance >= 1) or broker.has_synced_()
        drain = push_queue.empty()
        if not drain:
            if not ready:
                held_since = None
            elif held_since is None:
                held_since = loop.time()
            elif (
                push_queue.placeholders == 0
                and loop.time() - held_since >= PUSH_MAX_HOLD
            ):
                drain = True
        if drain and ready:
            held_since = None
            # 同一个同步段里先取推送、再取 sync：取到的 sync 所等的推送，要么之前已经发出，要么就在这一轮里
            pushes = broker.take_pushes_(allowance)
            synced = broker.take_synced_()
            budget.spend(len(pushes))
            delayed = throttling
            # 额度用完了还有剩下的：它们在等额度
            throttling = broker.has_updates_()
            now = time.monotonic()
            for sub_id, data, since in pushes:
                frame = pack(["updt", sub_id, data])
                STATS.pushed(len(frame))
                if delayed:
                    STATS.throttled(now - since)
                await conn.send(frame)
            # sync 不计入发送额度：它和客户端的 rpcs 请求一一对应，客户端那一侧已经限过频
            for sync_id in synced:
                frame = pack(["sync", sync_id])
                STATS.replied(len(frame))
                await conn.send(frame)
            continue
        if push_queue.empty():
            timeout = None
            if pushes_waiting:
                # 有推送、一帧的额度都没有（够的话上面已经取走了）：等到补回一个，等的期间回复照常随到随发
                timeout = max(budget.wait(), THROTTLE_MIN_WAIT)
                subs, rows, since = broker.backlog_()
                if since is not None:
                    budget.backlogged(time.monotonic() - since, subs, rows)
            # 空闲等着：这期间交来的推送不算卡住，hub 会塞 PUSH_UPDATES 叫醒这里；在等额度时不叫，到点自己醒
            broker.idle_(True, throttled=timeout is not None)
            try:
                if timeout is None:
                    reply = await push_queue.get()
                else:
                    try:
                        # 超时取消 get 时元素还留在队列里，不会丢
                        async with asyncio.timeout(timeout):
                            reply = await push_queue.get()
                    except TimeoutError:
                        continue
            finally:
                broker.idle_(False)
        else:
            reply = push_queue.get_nowait()
        if reply is PUSH_UPDATES:
            continue
        # 接收协程结束时会塞这个哨兵进来（它已经 fail 了连接）
        if reply is PUSH_CLOSE:
            return
        if reply is PUSH_DRAINED:
            await _send_pending_pushes(conn, broker, pack)
            # 接收协程当场发的回复可能还堵在写缓冲里：断开之后进程很快就退出，剩下的就发不出去了
            await conn.drain()
            close_connection(conn, connection.CLOSE_GOING_AWAY)
            return
        if isinstance(reply, asyncio.Future):
            # 在后台完成的订阅占住的回复位：等它填好再发。回复没有请求 id、SDK 按顺序对应，排在它
            # 后面的回复都得跟着等。等的期间推送不算卡住：hub 照常读、合并进待发区，回复发出之后再推
            broker.idle_(True)
            try:
                reply = await reply
            except Exception as e:
                err_msg = _("❌ [📡WSSender] 订阅初始化异常：{err}").format(
                    err=f"{type(e).__name__}:{e}"
                )
                replay.info(err_msg)
                logger.exception(err_msg)
                close_connection(conn, connection.CLOSE_INTERNAL_ERROR)
                return
            finally:
                broker.idle_(False)
        # 回复不计入发送额度：它和客户端的请求一一对应，已由接收频率上限限过（设计稿 2026-12-10-push-throttle
        # §3.1）
        frame = pack(reply)
        STATS.replied(len(frame))
        await conn.send(frame)
        conn.unsent_replies -= 1


async def _send_pending_pushes(
    conn: WsConnection, broker: SubscriptionBroker, pack: Callable[[Any], bytes]
) -> None:
    """
    关服排空：排在前面的回复都发完了，把待发区里的推送、sync 都发掉再断开，不看发送额度：是服务端要关，
    这是关之前的最后一批。之后才交来的推送不等了，客户端重连、重新订阅时会拿到最新的数据
    """
    # 同 send_loop，在同一个同步段里取待发区和 sync：发推送的时候 hub 又交来的 tick，它的推送不发，它的
    # sync 也不能发（客户端会以为那次调用引起的推送都到了）
    pushes = broker.take_pushes_()
    synced = broker.take_synced_()
    for sub_id, data, _since in pushes:
        frame = pack(["updt", sub_id, data])
        STATS.pushed(len(frame))
        await conn.send(frame)
    for sync_id in synced:
        frame = pack(["sync", sync_id])
        STATS.replied(len(frame))
        await conn.send(frame)


async def _cleanup_connection(
    conn_id: str,
    io_tasks: tuple[asyncio.Task | None, ...],
    system_caller: SystemCaller,
    context: SystemContext,
    endpoint_executor: EndpointExecutor,
    broker: SubscriptionBroker | None,
) -> None:
    """
    拆连接：停收发协程（和还在跑的 on_poke）、调断线 System、删 Connection 行、退订。任何一步失败都不能跳过后面的
    """
    close_msg = _("⛓️ [📡WSConnect] 连接断开：{conn_id}").format(conn_id=conn_id)
    replay.info(close_msg)
    logger.info(close_msg)
    # 收发两个协程都停下来之后才退订、删行：接收协程可能正在处理消息（调 System、订阅），发送
    # 循环可能正卡在 send 上。两个一起取消、一起等，不让发送循环多跑一阵；还在跑的 on_poke 也一起。
    # 用 wait 不用 await task，理由同 TaskRegistry.cancel
    tasks = [task for task in io_tasks if task is not None and not task.done()]
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.wait(tasks)
    # 先退订再删本连接的 Connection 行（在 endpoint_executor.terminate 里）。删行对 owner 值
    # 频道是"离开"，commit 不发（值频道只发进入），被顶号的 watcher 不会因此收到通知；此前
    # 已发起、读回时已在拆连接的核查结果也不作数（见 closing）。
    # 退订等到 UNSUBSCRIBE ack 才返回，之后的通知 Redis 不会再投给本进程
    if broker is not None:
        await broker.close()
    # 断线 System 只给建立起来的连接跑（initialize 走完了）：初始化途中断开、被拒的连接，游戏
    # 逻辑从没见过它
    if endpoint_executor.initialized:
        await _call_disconnect_system(system_caller, context, endpoint_executor)
    await endpoint_executor.terminate()


async def _call_disconnect_system(
    system_caller: SystemCaller,
    context: SystemContext,
    endpoint_executor: EndpointExecutor,
) -> None:
    """调断线 System（没定义就跳过），出错只记日志"""
    try:
        system_caller.call_check(DISCONNECT_SYSTEM)
    except ValueError:
        return
    # 断线System不走Endpoint，要自己打时间戳，否则是上一次rpc的时间（可能很久以前）
    context.timestamp = time.time()
    try:
        # 被顶号的连接已经不代表这个用户：账号在新连接上，新连接的登录逻辑可能已经跑过
        # （比如把用户标成在线），再以用户身份跑断线 System 会把它覆盖掉。改以匿名身份跑，
        # 和库里一致（顶号时本行 owner 已被改成 0）。顶号通知可能丢了、还在路上，这里再核一次；
        # 没确认过被顶号的先隔一个复制延迟预算再读（拆连接不赶这点时间），刚被顶号时副本可能还是旧的。
        # 核查和断线 System 不在一个事务里（Connection 在自己的簇），核查之后、断线 System
        # 提交之前才被顶号的，仍会以用户身份跑
        checker = endpoint_executor.alive_checker
        if context.caller:
            if not checker.kicked_seen:
                await connection.wait_replication_budget()
            if await checker.kicked(context):
                context.caller = 0
        await system_caller.call(DISCONNECT_SYSTEM)
    except BaseException as e:
        err_msg = _(
            "❌ [📡WSDisconnectHook] 断线System调用异常: {system} | {err}"
        ).format(system=DISCONNECT_SYSTEM, err=f"{type(e).__name__}:{e}")
        replay.info(err_msg)
        logger.exception(err_msg)
