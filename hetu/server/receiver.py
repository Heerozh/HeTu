"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

from redis.exceptions import ConnectionError as RedisConnectionError

import hetu  # for obtaining __version__

from ..common.helper import brief
from ..endpoint import connection
from ..endpoint.definer import EndpointDefines
from ..endpoint.response import RejectResponse, ResponseToClient
from ..i18n import _
from .conn import ConnectionClosed, Draining

if TYPE_CHECKING:
    from ..data.sub import SubscriptionBroker
    from ..endpoint.context import Context
    from ..endpoint.executor import EndpointExecutor
    from .conn import WsConnection

logger = logging.getLogger("HeTu.root")
replay = logging.getLogger("HeTu.replay")


# 接收协程结束时塞进 push_queue，让发送循环自己返回（连接已经由接收协程 fail 了）。拆连接不靠它：
# serve_connection 等收发任意一边结束就拆，队列满、塞不进去也没关系
PUSH_CLOSE = object()
# 关服排空：接收协程停下之后塞进 push_queue（await put，不能丢）。发送循环取到它时，排在前面的回复
# 都已发完，再发掉待发区的推送，然后以 1001 断开
PUSH_DRAINED = object()

BAD_SUBS = [
    "sub",
    "fail",
    [{"id": 0, "info": "DEBUG MODE: server rejected the request."}],
]


def check_length(name, data: list, left, right):
    """检查消息长度在 [left, right] 闭区间内，否则抛 ValueError 让连接断开"""
    if not (left <= len(data) <= right):
        raise ValueError(
            f"Invalid {name} message: expected {left}..{right} items, got {len(data)}"
        )


# 订阅查询里的值（索引值、区间两端、分组值）能用的类型：msgpack 带得来的标量（bool 是 int 的子类，也收）
QUERY_VALUE_TYPES = (str, int, float, bytes)


def shown(value: Any) -> str:
    """报错、日志里带上客户端给的一个值：字符串原样，别的按 repr，最多约 100 个字符"""
    return value[:100] if isinstance(value, str) else brief(value, 100)


def check_field(name: str, value: Any, types: type | tuple[type, ...]) -> None:
    """
    报文里一个字段的类型不对时抛 ValueError：按非法封包以 4002 断开，客户端别重连。这是客户端代码的确定性错误，
    重连后照样再错。以前这类值（列表、字典、null）传进去，在深处抛 TypeError，按服务端出错（1011）断开、记带堆栈
    的 ERROR，客户端退避重连
    """
    if not isinstance(value, types):
        # 有意抛 ValueError 而不是 TypeError：接收协程按 ValueError 认出非法封包
        raise ValueError(  # noqa: TRY004
            f"Invalid {name}: {type(value).__name__} {brief(value, 100)}"
        )


def check_group(value: Any) -> None:
    """复合索引的分组值：不给是 None，给的话是 {列名: 标量}"""
    if value is None:
        return
    check_field("group", value, dict)
    for column, group_value in value.items():
        check_field("group column", column, str)
        check_field("group value", group_value, QUERY_VALUE_TYPES)


def _check_range_fields(data: list) -> None:
    """["sub", comp, "range", index, left, right, limit, desc, force, group]，后面几项可以不给"""
    check_field("range index", data[3], str)
    check_field("range left", data[4], QUERY_VALUE_TYPES)
    if len(data) > 5 and data[5] is not None:
        check_field("range right", data[5], QUERY_VALUE_TYPES)
    # bool 是 int 的子类，True 不能当成 1
    if len(data) > 6 and (isinstance(data[6], bool) or not isinstance(data[6], int)):
        raise ValueError(
            f"Invalid range limit: {type(data[6]).__name__} {brief(data[6], 100)}"
        )
    for i, name in ((7, "range desc"), (8, "range force")):
        if len(data) > i:
            check_field(name, data[i], int)  # bool 是 int 的子类，SDK 发的就是 bool
    if len(data) > 9:
        check_group(data[9])


def close_connection(conn: WsConnection, code: int) -> None:
    """按 close 码断开连接，原因只给该码固定的那句。已经在关了就什么也不做"""
    conn.fail(code, connection.CLOSE_REASONS[code])


async def rpc(
    data: list,
    executor: EndpointExecutor,
    push_queue: asyncio.Queue,
    debug: int = 0,
    on_rsp: Callable[[], None] | None = None,
) -> int | None:
    """
    处理Client SDK调用Endpoint的命令。返回 None 表示连接保持，要断开时返回 close 码（见
    `connection.CLOSE_REASONS`）。on_rsp 在 rsp 入队之后调用（rej / err / 断开时不调）
    """
    # print(executor.context, 'rpc', data)
    check_length("rpc", data, 2, 100)
    check_field("rpc endpoint", data[1], str)
    ok, res = await executor.execute(data[1], *data[2:])
    # 如果关闭了replay，为了速度，不执行下面的字符串序列化
    if replay.isEnabledFor(logging.INFO):
        replay.info(f"[EndpointResult][{data[1]}]({ok}, {res!s})")

    if not ok:
        if executor.kicked:
            # 被顶号不是请求出错，debug 模式也断开
            return connection.CLOSE_KICKED
        # 执行失败/非法调用。debug 模式下发独立的 err 帧（区别于成功的 rsp 信封），
        # 把失败原因回传客户端 SDK，便于开发期定位且不污染 ToDict 等反序列化；连接保持。
        # release 模式下直接关闭连接，不向客户端泄露任何原因。
        if debug:
            reason = res if isinstance(res, str) else "server rejected the request."
            await push_queue.put(["err", data[1], reason])
            return None
        # 只用 close 码区分：执行抛异常时 res 是原因字符串，算服务端出错（客户端可以重连）；
        # 没通过调用检查时 res 是 None，是非法调用（客户端别重连）
        if isinstance(res, str):
            return connection.CLOSE_INTERNAL_ERROR
        return connection.CLOSE_REJECTED

    if isinstance(res, RejectResponse):
        # 软拒绝：发 rej 帧，连接保持
        await push_queue.put(["rej", data[1], res.code])
        return None
    if isinstance(res, ResponseToClient):
        await push_queue.put(["rsp", res.message])
    else:
        # 无视返回值，直接返回ok，如果不返回，Request无法对应
        await push_queue.put(["rsp", "ok"])
    if on_rsp is not None:
        on_rsp()
    return None


# rpcs 的 sync_id 上限：SDK 按连接递增生成，int32 足够，各语言的 SDK 都能原样表示
SYNC_ID_MAX = 2**31 - 1


async def rpcs(
    data: list,
    executor: EndpointExecutor,
    broker: SubscriptionBroker,
    push_queue: asyncio.Queue,
    debug: int = 0,
) -> int | None:
    """
    处理 Client SDK 等推送的调用 ``["rpcs", sync_id, endpoint, *args]``：同 rpc 执行、照常回复；回了 rsp
    就在本 worker 的订阅器里起栅栏，这次调用引起的推送发出之后再给客户端发 ``["sync", sync_id]``
    （设计稿 docs/superpowers/specs/2026-10-10-rpcs-sync-design.md）。sync_id 不合法时抛 ValueError，
    同别的格式错误一样断开连接
    """
    check_length("rpcs", data, 3, 101)
    sync_id = data[1]
    # bool 是 int 的子类，不能算
    if type(sync_id) is not int or not 0 <= sync_id <= SYNC_ID_MAX:
        raise ValueError(f"Invalid rpcs sync_id: {brief(sync_id, 100)}")
    return await rpc(
        [data[0], *data[2:]],
        executor,
        push_queue,
        debug,
        on_rsp=lambda: broker.sync_(sync_id),
    )


def defer_sub_reply_(
    finish: Awaitable[tuple[str | None, Any]],
    deferred: set[asyncio.Task],
    reply: asyncio.Future | None = None,
) -> asyncio.Future:
    """
    后台跑完订阅的后半段（等订阅在 worker 级订阅器里初始化好），结果填进占位 reply（不传就新建一个），
    返回它。占位放进 push_queue，发送循环按顺序等它填好：回复没有请求 id、SDK 按顺序对应，排在它
    后面的回复都跟着等；之后给这个订阅的推送也都排在它后面。任务登记在 deferred 里，连接拆掉时由
    接收协程取消
    """
    if reply is None:
        reply = asyncio.get_running_loop().create_future()

    async def fill():
        try:
            sub_id, rows = await finish
        except Exception as e:  # noqa: BLE001 交给发送循环，它等到占位时抛出、记日志、断开
            if not reply.done():
                reply.set_exception(e)
                # 同一连接几个占位同时失败时，发送循环只等到第一个就断开：别的没人取，别在 gc
                # 时各报一条 "never retrieved"
                reply.exception()
        else:
            if not reply.done():  # 发送循环被取消时，它在等的占位也跟着被取消了
                reply.set_result(["sub", sub_id, rows])

    def settle(task: asyncio.Task):
        deferred.discard(task)
        # 被取消（连接在拆）：占位一起作废
        if not reply.done():
            reply.cancel()

    # 当场开跑（eager），跑到后半段的第一个 await 才让出：连接拆掉时接收协程会立刻取消它，常常
    # 就在它还没开始跑的时候（这条订阅本身超了订阅数上限，接收协程紧接着就断开）。还没跑就被
    # 取消的话 fill 一行都不执行，finish 从没开始：它自己的取消回滚（撤掉订阅）不执行，还报
    # "coroutine ... was never awaited"。用 Task 构造而不是 create_task(..., eager_start=True)：
    # 生产在 Linux / macOS 上跑的 uvloop 的 create_task 不收这个参数
    task = asyncio.Task(fill(), loop=asyncio.get_running_loop(), eager_start=True)
    deferred.add(task)
    task.add_done_callback(settle)
    return reply


def _over_sub_limits(broker: SubscriptionBroker, ctx: Context) -> bool:
    """本连接的订阅数（行 / 索引 / 整表）是否超过了上限"""
    num_row_sub, num_idx_sub, num_tbl_sub = broker.count()
    return (
        num_row_sub > ctx.max_row_sub
        or num_idx_sub > ctx.max_index_sub
        or num_tbl_sub > ctx.max_table_sub
    )


async def sub_call(
    data: list,
    executor: EndpointExecutor,
    broker: SubscriptionBroker,
    push_queue: asyncio.Queue,
    deferred: set[asyncio.Task],
) -> bool:
    """处理Client SDK调用订阅的命令"""
    ctx = executor.context
    # print(executor.context, 'sub', data)
    check_length("sub", data, 3, 100)
    check_field("sub component", data[1], str)
    table = executor.tbl_mgr.get_table(data[1])
    if table is None:
        err_msg = _(
            " [非法操作] subscribe了不存在的Component名，注意大小写：{name}"
        ).format(name=shown(data[1]))
        replay.info(err_msg)
        logger.warning(err_msg)
        return False

    op = data[2]
    match op:
        case "get":
            # sub comp get index value [group]：group 是复合索引的分组值 {分组列: 值}
            check_length("get", data, 5, 6)
            check_field("get index", data[3], str)
            check_field("get value", data[4], QUERY_VALUE_TYPES)
            if len(data) > 5:
                check_group(data[5])
        case "range":
            # sub comp range index left [right limit desc force group]
            check_length("range", data, 5, 10)
            _check_range_fields(data)
        case "table":  # sub component_name table
            check_length("table", data, 3, 3)
        case "logic_query":
            # todo 逻辑订阅，query后再通过脚本进行二次筛选，再发送到客户端，更新时也会调用筛选代码
            pass
        case _:
            raise ValueError(_(" [非法操作] 未知订阅操作：{op}").format(op=shown(op)))

    # 先在 push_queue 里占住回复的位，再做前半段（检查、登记）：一登记，推送协程就可能给这个 sub_id
    # 放推送，占位在前才能保证回复先到。队列满着（客户端网络拥塞）时在这里等，这期间还没登记。
    # 后半段（等订阅在 worker 级订阅器里初始化好：订阅频道、读初始行）交给后台，接收协程接着处理
    # 下一条消息
    reply = asyncio.get_running_loop().create_future()
    await push_queue.put(reply)
    finish: Awaitable[tuple[str | None, Any]] | None = None
    try:
        match op:
            case "get":
                finish = await broker.begin_subscribe_get(table, ctx, *data[3:])
            case "range":
                finish = await broker.begin_subscribe_range(table, ctx, *data[3:])
            case "table":
                finish = await broker.begin_subscribe_table(table, ctx)
    except BaseException:
        reply.cancel()  # 前半段出错，连接随即断开：发送循环等到这个占位时当作连接在拆
        raise
    if finish is None:
        reply.set_result(["sub", None, None])
    else:
        defer_sub_reply_(finish, deferred, reply)

    if _over_sub_limits(broker, ctx) and deferred:
        # 订阅数在前半段登记时就计入，其中可能有随后不成立的（force=False 的空结果、不存在或不可见的
        # 行，它们会自己撤掉）；dev 逐条处理，不成立的不计入。到了上限先等在途的都有结果（这期间
        # 不接收新消息，同 dev），再按成立的判
        await asyncio.wait(list(deferred))
    if _over_sub_limits(broker, ctx):
        num_row_sub, num_idx_sub, num_tbl_sub = broker.count()
        err_msg = _(
            " [非法操作] 订阅数超过限制：{num_row_sub}个行订阅，{num_idx_sub}个索引订阅，"
            "{num_tbl_sub}个整表订阅"
        ).format(
            num_row_sub=num_row_sub, num_idx_sub=num_idx_sub, num_tbl_sub=num_tbl_sub
        )
        replay.info(err_msg)
        logger.warning(err_msg)
        return False
    return True


def direct_calls(
    executor: EndpointExecutor,
    broker: SubscriptionBroker,
    push_queue: asyncio.Queue,
    flood_checker: connection.ConnectionFloodChecker,
    debug: int,
) -> tuple[Any, ...] | None:
    """
    交给 `conn.start` 的，C++ 内核直通 RPC 要用到的东西（native/src/rpc.hpp 的 RpcContext，按它的顺序）。直通的调用在
    `conn.next_message` 里就做完、回复了，不会交到 `client_handler`。

    直通不记回放日志、不记每次调用的 DEBUG 日志，失败了也不回原因：这三样开着任何一样，返回 None，这条连接的调用都由
    下面的 `rpc` 处理，和内核没关系时一样。只在连接建立时看一次。
    """
    if debug or replay.isEnabledFor(logging.INFO) or logger.isEnabledFor(logging.DEBUG):
        return None
    return (
        EndpointDefines().direct_calls(executor.namespace),
        executor.context,
        executor.alive_checker,
        flood_checker.admit,
        push_queue.put,
        executor.logged_in_,
        broker.sync_,
        executor.call_failed_,
    )


async def client_handler(
    conn: WsConnection,
    executor: EndpointExecutor,
    broker: SubscriptionBroker,
    push_queue: asyncio.Queue,
    flood_checker: connection.ConnectionFloodChecker,
    debug: int,
):
    """
    连接的接收协程：逐条收客户端的消息并执行。由 serve_connection 起成单独的 task。直通的 RPC（见 `direct_calls`）在
    next_message 里就做完了，到这里的是其余的消息。

    关服排空时（next_message 抛 Draining）不再收新消息：已经收到的这条照常执行完，在后台跑的订阅后半段等它们
    做完，再往 push_queue 塞 PUSH_DRAINED，由发送循环发完回复后断开。这时返回 True，其余情况返回 None
    """
    ctx = executor.context
    last_data = None
    cancelled = False
    # 关服排空：不再收新消息，排着的回复由发送循环发完
    drained = False
    # 连接已经关了（对端断开，或顶号核查、发送那边已经 fail 了它），不算异常，也不用再 fail
    connection_closed = False
    # 在后台跑后半段的订阅（等订阅初始化好），连接拆掉时一起取消
    deferred: set[asyncio.Task] = set()
    # 连接断开后 conn.next_message() 抛 ConnectionClosed；serve_connection 拆连接时取消本协程的，走下面
    # 静默的 CancelledError 出口。
    # 其余出口都在各自分支里写明原因和 close 码（客户端按码决定重不重连），这里只是兜底
    exit_reason = _("接收循环意外结束")
    close_code = connection.CLOSE_INTERNAL_ERROR
    try:
        while True:
            last_data = None
            message = await conn.next_message()
            if message is None:
                # 直通的调用抛了异常，日志已经记了
                exit_reason = _("rpc 调用失败")
                close_code = connection.CLOSE_INTERNAL_ERROR
                return
            if type(message) is not list:
                close_code = connection.CLOSE_REJECTED
                if message:
                    exit_reason = _("收到非二进制帧：{kind}").format(
                        kind=type(message).__name__
                    )
                else:
                    exit_reason = _("收到空帧")
                break
            last_data = message
            # 如果关闭了replay，为了速度，不执行下面的字符串序列化
            if replay.isEnabledFor(logging.DEBUG):
                replay.debug("<<< " + str(last_data))
            # 检查接受上限
            flood_checker.received()
            if flood_checker.recv_limit_reached(
                ctx, "Coroutines(Websocket.client_handler)"
            ):
                exit_reason = _("超出接收频率上限")
                close_code = connection.CLOSE_REJECTED
                return
            # 执行消息
            match last_data[0]:
                # rpc endpoint_name args ... / rpcs sync_id endpoint_name args ...
                case "rpc" | "rpcs":
                    # rpc() 内部按 debug 决定失败时发 err 帧（保持连接）还是关连接；rpcs 回了 rsp
                    # 之后起栅栏，推送发出之后再发 sync
                    if last_data[0] == "rpc":
                        code = await rpc(last_data, executor, push_queue, debug)
                    else:
                        code = await rpcs(
                            last_data, executor, broker, push_queue, debug
                        )
                    if code is not None:
                        close_code = code
                        exit_reason = (
                            _("连接已被顶号")
                            if code == connection.CLOSE_KICKED
                            else _("rpc 调用失败")
                        )
                        return
                case "sub":  # sub component_name get/range args ...
                    sub_ok = await sub_call(
                        last_data, executor, broker, push_queue, deferred
                    )
                    if not sub_ok:
                        if debug:
                            await push_queue.put(BAD_SUBS)
                        else:
                            exit_reason = _("订阅请求非法")
                            close_code = connection.CLOSE_REJECTED
                            return
                case "unsub":  # unsub sub_id
                    check_length("unsub", last_data, 2, 2)
                    check_field("unsub id", last_data[1], str)
                    await broker.unsubscribe(last_data[1])
                case "motd":
                    await conn.send(f"👋 Welcome to HeTu Database! v{hetu.__version__}")
                case _:
                    raise ValueError(
                        _(" [非法操作] 未知消息类型：{msg_type}").format(
                            msg_type=shown(last_data[0])
                        )
                    )
    except Draining:
        drained = True
    except asyncio.CancelledError:
        # print(ctx, 'client_handler normal canceled')
        # 唯一合法的静默出口：连接本来就在被 serve_connection 拆，别再插手
        cancelled = True
    except ConnectionClosed:
        connection_closed = True
    except RedisConnectionError as e:
        exit_reason = _("Redis ConnectionError")
        err_msg = _("❌ [📡WSReceiver] Redis ConnectionError，断开连接: {err}").format(
            err=f"{type(e).__name__}:{e}"
        )
        replay.info(err_msg)
        logger.error(err_msg)
    except ValueError as e:
        # 报文格式错（解不开、长度不对、未知消息类型等）：客户端越界，不是服务端出错
        exit_reason = f"{type(e).__name__}:{e}"
        close_code = connection.CLOSE_REJECTED
        err_msg = _("⚠️ [📡WSReceiver] [非法操作] 封包：{data}，异常：{err}").format(
            data=brief(last_data), err=f"{type(e).__name__}:{e}"
        )
        replay.info(err_msg)
        logger.warning(err_msg)
    except BaseException as e:
        exit_reason = f"{type(e).__name__}:{e}"
        err_msg = _("❌ [📡WSReceiver] 执行异常，封包：{data}，异常：{err}").format(
            data=brief(last_data), err=f"{type(e).__name__}:{e}"
        )
        replay.info(err_msg)
        logger.exception(err_msg)
    finally:
        # 还在后台等的订阅后半段跟着连接取消（订阅回滚，占位的回复随之作废）。排空时不取消，等它们做完
        if not drained:
            for task in list(deferred):
                task.cancel()
        # 除了被取消（连接本来就在拆）和连接已经关了，任何退出路径都必须把连接一起 fail 掉并
        # 留下日志。否则连接会变成"半死"：TCP 仍 ESTABLISHED、协议层 ping/pong 照常、客户端
        # socket 还是 Open，但客户端之后发的每一帧都没人消费，请求永远等不到回应，而且两端
        # 一行错误日志都没有（实测：卡在 WatchRange 上无限等待）。
        # 连接已经关了的不打 INFO：每次正常掉线都会走到这里（next_message 抛 ConnectionClosed），拆连接时
        # 还会记一条"连接断开"
        if not cancelled and not drained:
            if connection_closed:
                logger.debug("[📡WSReceiver] connection closed, receiver exits")
            else:
                close_msg = _(
                    "⛓️ [📡WSReceiver] 接收协程结束，关闭连接：{reason}"
                ).format(reason=exit_reason)
                replay.info(close_msg)
                logger.info(close_msg)
                close_connection(conn, close_code)
            try:
                push_queue.put_nowait(PUSH_CLOSE)
            except asyncio.QueueFull:
                pass  # serve_connection 等到本协程结束就会取消发送协程，不靠 PUSH_CLOSE
    if not drained:
        return None
    try:
        # 等在后台跑的订阅后半段做完再塞（顺带持有它们的引用）。它们的占位已经排在队列里，发送循环
        # 按顺序等占位填好、发出回复
        if deferred:
            await asyncio.wait(list(deferred))
        # 队列满着也要等着塞进去，不能丢：发送循环靠它知道排在前面的回复都发完了
        await push_queue.put(PUSH_DRAINED)
    except asyncio.CancelledError:
        # 排空超时，适配层兜底取消：还在等的订阅一起取消
        for task in list(deferred):
            task.cancel()
        raise
    return True
