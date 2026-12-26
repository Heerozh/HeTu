"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

import asyncio
import ipaddress
import logging
import math
import time
from collections.abc import Callable
from typing import TYPE_CHECKING

import numpy as np

from hetu.data.backend import RaceCondition
from hetu.data.backend.base import MQClient, RowFormat
from hetu.data.backend.session import AsyncSessionRetryGenerator

from ..common.token_bucket import TokenBuckets
from ..data import BaseComponent, Permission, define_component, property_field
from ..i18n import _
from ..safelogging.filter import ContextFilter
from .context import ConnectionRow, Context

if TYPE_CHECKING:
    from ..data.backend.table import Table
    from ..manager import ComponentTableManager

logger = logging.getLogger("HeTu.root")
replay = logging.getLogger("HeTu.replay")

ENDPOINT_CALL_IDLE_TIMEOUT = 0  # 占位符，实际由Config里修改
# 占位符，实际由Config里修改。通知模式下"是否被顶号"检查的兜底重查间隔（秒），0 = 每次调用都查
CONNECTION_ALIVE_RECHECK_INTERVAL = 0
# 拆连接删行最多读几次：读不到时按复制延迟预算的 1、2、4、8 倍退避（默认预算下约 1.5 秒）
DEL_CONNECTION_ATTEMPTS = 5
# 后台顶号核查（登录后、收到顶号通知后）每次读之前等几个复制延迟预算：读到被顶号就停，没读到再往后等。只读一次的话，
# 那一次落到落后超过预算的副本，没有调用的连接就再也发现不了（默认预算下约 0.1、0.5、2.5 秒）
KICK_RECHECK_BUDGETS = (1, 5, 25)
# elevate 的事务第一遍要拒时的返回值：隔一个复制延迟预算再来一遍
_RECHECK = "RECHECK"

# 服务器断开连接时发的 WebSocket close 码。4000-4999 是留给应用自定义的段，河图约定这一段都是
# 终态：客户端别自动重连。其余的码（1006 没收到 close 帧的断网、1011 服务端内部出错）可以重连。
# 原因只给每个码固定的那句，不向客户端泄露细节，细节在服务端日志里

# 被顶号。客户端据此提示"账号已在别处登录"，也别自动重连：重连会重新登录，把对方顶掉
CLOSE_KICKED = 4001
CLOSE_KICKED_REASON = "kicked"
# 客户端越界：非法调用（不存在的 Endpoint、无权限、参数数量不对）、报文格式错、订阅非法、超出接收
# 频率上限。重连后再发同样的请求只会再被断开，所以别重连（客户端比服务器新、调了服务器还没有的
# 接口，也落在这里）。发给客户端的推送超了额度不断开，只是延后（PushBudget）
CLOSE_REJECTED = 4002
# 服务端内部出错：后端连不上、Endpoint 执行抛异常等。客户端可以退避重连
CLOSE_INTERNAL_ERROR = 1011
# 服务器关服（WebSocket 标准的 going away）。客户端可以重连，连上别的 worker / 重启后的服务器。原因
# 留空，同原来 Sanic 关服时发的
CLOSE_GOING_AWAY = 1001

CLOSE_REASONS = {
    CLOSE_KICKED: CLOSE_KICKED_REASON,
    CLOSE_REJECTED: "rejected",
    CLOSE_INTERNAL_ERROR: "internal error",
    CLOSE_GOING_AWAY: "",
}


# C# SDK 的探活（HeTuClientBase.TrySendProbe）订阅这张表的 id 0 行，依赖它的名字和 ADMIN 权限：
# 非 admin 连接在读库之前就被权限挡下、回 ["sub", None, None]。改名、改权限之前先看
# tests/test_sdk_probe_contract.py
@define_component(namespace="core", volatile=True, permission=Permission.ADMIN)
class Connection(BaseComponent):
    # point_sub：顶号检测 watch 的是 "owner == 本用户" 的值频道（见 ConnectionAliveChecker）
    owner: np.int64 = property_field(0, index=True, point_sub=True)
    # 连接地址，登录时写，给后台工具看。要放得下 IPv6：最长 39 个字符，代理头给的带方括号、内嵌 IPv4 的能到 47 个。
    # 不建索引：没有代码按它查（匿名连接数在 worker 内存里计），去掉之后插入、删除各少维护一个索引（设计稿
    # docs/superpowers/specs/2026-11-29-lazy-connection-row-design.md §3.7）
    address: str = property_field("", dtype="<U64")
    device_name: str = property_field("", dtype="<U32")  # 物理设备名
    device_id: str = property_field("", dtype="<U128")  # 设备id
    admin: str = property_field("", dtype="<U16")  # 是否是admin
    created: np.double = property_field(0)  # 连接创建时间
    last_active: np.double = property_field(0)  # 最后活跃时间


def replication_budget() -> float:
    """
    副本复制延迟的预算（秒），和订阅尾随重读用的是同一个：`1 / MQClient.UPDATE_FREQUENCY`。连接记账按副本读，
    副本上没看到的东西隔这么久再确认（设计稿 docs/superpowers/specs/2026-11-29-lazy-connection-row-design.md
    §3.0）。测试要调小预算就 patch 它，别改 UPDATE_FREQUENCY：SQLite 的通知轮询开始时就把间隔取好了。

    The replica lag budget in seconds (the same one subscriptions re-read after).
    """
    return 1 / MQClient.UPDATE_FREQUENCY


async def wait_replication_budget(multiple: float = 1) -> None:
    """等 multiple 个复制延迟预算（`replication_budget`）"""
    await asyncio.sleep(replication_budget() * multiple)


def is_local_address(address: str) -> bool:
    """
    是不是本机地址：`localhost`，或者回环地址（127.0.0.0/8、`::1`，也认 IPv4 映射的 `::ffff:127.0.0.1`），IPv6 带不带
    方括号都行（代理头里取到的带方括号）。服务器自己的连接（future call 之类）、本机调试不按 IP 限制：匿名连接数
    上限、按 IP 的短连接限制（hetu/server/admission.py）都不管它们。

    Whether ``address`` is ``localhost`` or a loopback address (IPv4-mapped included,
    brackets allowed). Such connections are not limited per IP.
    """
    if address == "localhost":
        return True
    try:
        ip = ipaddress.ip_address(address.strip("[]"))
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        return ip.ipv4_mapped.is_loopback
    return ip.is_loopback


async def del_connection(
    tbl_mgr: ComponentTableManager, connection_id: int, *, expected: bool = True
) -> None:
    """
    删掉一个连接的 Connection 行。读副本、按版本删；读不到时当作副本还没同步到这一行，按复制延迟预算
    退避重试（`DEL_CONNECTION_ATTEMPTS` 次，默认预算下约 1.5 秒，设计稿
    2026-11-29-lazy-connection-row §3.4），过了窗口还读不到就算了，不抛异常：expected（这一行应该在）
    时记一条警告，说明这一行漏了
    """
    table = tbl_mgr.get_table(Connection)
    assert table, _("未初始化ComponentTableManager，无法使用Connection组件")

    retries = AsyncSessionRetryGenerator(
        session=table.session(),
        times=DEL_CONNECTION_ATTEMPTS,
        backoff=lambda attempt: replication_budget() * 2**attempt,
    )
    try:
        async for attempt in retries:
            async with attempt as session:
                repo = session.using(Connection)
                connection = await repo.get(id=connection_id)
                if connection is None:
                    # 不回 master 读：代理部署下发给 master 的读也可能落到副本
                    raise RaceCondition(_("连接数据读不到，可能是副本还没同步到，重试"))
                repo.delete(connection_id)
    except RuntimeError as e:
        # 最后一次提交时还冲突，重试器把 RaceCondition 包成 RuntimeError；别的 RuntimeError 照抛
        if not isinstance(e.__cause__, RaceCondition):
            raise
        gave_up = e
    except RaceCondition as e:  # 最后一次还是读不到，循环体里的 RaceCondition 原样抛出
        gave_up = e
    else:
        return
    if expected:
        logger.warning(
            _(
                "⚠️ [📞Endpoint] 删不掉连接 {connection_id} 的 Connection 行，这一行漏了：{err}"
            ).format(connection_id=connection_id, err=gave_up)
        )


async def elevate(ctx: Context, user_id: int, kick_logged_in=True):
    """
    提升到User权限。如果该连接已提权，或user_id已在其他连接登录，返回False。
    如果成功，则ctx.caller会被设置为user_id，同时事务结束，之后将无法调用ctx[Components]。
    本连接的 Connection 行在这里插入（owner 是 user_id），没登录的连接不落库。

    kick_logged_in:
        如果user_id已在其他连接登录，则标记该连接断开并返回True：把它那行的 owner 改成 0（不删行）。
        服务器发现之后（隔约一个复制延迟预算）主动断开该连接，断开前先发 WebSocket close 码
        `CLOSE_KICKED` (4001)、原因 "kicked"，客户端可据此提示。被顶掉的连接的 `on_disconnect` 以
        匿名身份（`ctx.caller == 0`）运行，不会动已在新连接上的这个用户。

    Elevate this connection to USER: on success ``ctx.caller`` becomes ``user_id`` and
    the connection's Connection row is inserted (anonymous connections have no row).
    Returns ``(False, reason)`` if this connection is already elevated, or ``user_id`` is
    logged in on another connection and ``kick_logged_in`` is false (unless that one has
    been idle longer than ``ENDPOINT_CALL_IDLE_TIMEOUT``). With ``kick_logged_in`` the
    other connection is marked (its row's owner set to 0); about one replication budget
    later, once a replica shows the mark, the server closes it with ``CLOSE_KICKED``
    (4001), and its ``on_disconnect`` runs with ``ctx.caller == 0``.

    Notes
    -----
    本方法是一个独立的事务，如果你在System中(另一个事务中）调用此方法，父事务回退时不会回退此方法的结果。
    读都走副本，不读 master（设计稿 docs/superpowers/specs/2026-11-29-lazy-connection-row-design.md §3.2）。

    This is a separate transaction: rolling back a calling System does not undo it.
    """
    # 以下方法可以考虑在system里面再写一套？
    # 不过这个是endpoint负责的东西，用system写会导致互相耦合。但这里已经用了ctx.systems了。
    # 另外elevate加到system里需要用depends调用，作为新人教程第一步太复杂了。
    # 但是现在新人教程也可以用ctx.systems.call("elevate", ...)来调用这个函数了。
    assert ctx.connection_id != 0, _("请先初始化连接")
    tbl_mgr: ComponentTableManager = ctx.systems.tbl_mgr
    table = tbl_mgr.get_table(Connection)
    assert table, _("未初始化ComponentTableManager，无法使用Connection组件")

    # 如果当前连接已提权
    if ctx.caller:
        return False, "CURRENT_CONNECTION_ALREADY_ELEVATED"

    rejected = await _elevate_txn(ctx, table, user_id, kick_logged_in, confirm=False)
    if rejected == _RECHECK:
        # 第一遍读到一条还没闲置的旧连接：落后的副本上可能还留着上一个会话断开时刚删掉的行。隔一个复制延迟
        # 预算再来一遍，还在才拒（以前建连时等过一次全局的副本同步，顺带挡住了这种情况）
        await wait_replication_budget()
        rejected = await _elevate_txn(ctx, table, user_id, kick_logged_in, confirm=True)
    if rejected is not None:
        return False, rejected

    # 事务成功：行一定落过库。和设 ctx.caller 在同一个同步段里（中间没有 await），caller 非 0 就说明行已插入
    ctx.connection_row_ = ConnectionRow.LOGGED_IN
    ctx.caller = user_id

    # 已登录用户扩张限制
    ctx.server_limits = [[limit[0] * 10, limit[1]] for limit in ctx.server_limits]
    ctx.client_limits = [[limit[0] * 10, limit[1]] for limit in ctx.client_limits]
    ctx.max_row_sub *= 50
    ctx.max_index_sub *= 50
    ctx.max_table_sub *= 50

    ContextFilter.set_log_context(str(ctx))
    return True, "SUCCESS"


async def _elevate_txn(
    ctx: Context, table: Table, user_id: int, kick_logged_in: bool, *, confirm: bool
) -> str | None:
    """
    elevate 的事务，RaceCondition 退避重试。成功（含"之前某次登录已经提交，行已经是自己的"）返回 None，要拒返回
    原因；confirm 为假时第一遍要拒的返回 `_RECHECK`，由 elevate 隔一个复制延迟预算再来一遍
    """
    async for attempt in table.session().retry(5):
        async with attempt as session:
            repo = session.using(Connection)
            # 之前某次登录可能已经提交（回复丢了、连接没断：DEBUG 模式下 Endpoint 抛异常不断连接，用户代码也
            # 可能吞掉异常），先按 id 读一次本连接的行。第一次登录不多读
            own = None
            if ctx.connection_row_ is not ConnectionRow.NONE:
                own = await repo.get(id=ctx.connection_id)
            # 如果此用户已经登录
            already = await repo.get(owner=user_id)
            if already is not None and int(already.id) == ctx.connection_id:
                if already.owner != user_id:
                    # 按 owner 读的索引和按 id 读到的本行对不上（两次读落到了同步进度不同的副本）：缓存里的本行
                    # 已经不是自己的了，重读
                    raise RaceCondition(
                        _(
                            "登录时读到的本连接的行前后不一致，可能是副本还没同步到，重试"
                        )
                    )
                # 已登录的"旧连接"就是自己：之前那次提交成功了。下面照常改回自己、刷新 last_active（隔了很久才
                # 重新登录的，不刷新会被 kick_logged_in=False 的登录当成闲置踢掉），提交时按版本校验
                own = already
            elif already is not None:
                idle = time.time() - already.last_active
                # 如果要求强制踢人，或者该连接last_active时间已经超时（说明服务器强关数据残留了）
                if kick_logged_in or idle > ENDPOINT_CALL_IDLE_TIMEOUT:
                    # 顶号：打标记（owner 改成 0），不删行。该连接读到 owner 不是自己才算被顶号，读不到当作
                    # 副本还没同步到（ConnectionAliveChecker），删了它就再也判不出来
                    already.owner = 0
                    await repo.update(already)
                elif not confirm:
                    return _RECHECK
                else:
                    return "USER_ALREADY_LOGGED_IN"
            now = time.time()
            if own is not None:
                # 之前提交过、之后又被别处的登录打了标记：改回自己（再插同一个 id 会主键冲突）。owner 从 0（或别的
                # 用户）变回自己，副本上还没同步到这次改写的旧版本就成了"owner 不是自己"：记下被改写掉的版本，
                # 判被顶号时当作没看到
                ctx.stale_row_versions_.add(int(own._version))
                own.owner = user_id
                own.last_active = now
                await repo.update(own)
            else:
                row = Connection.new_row(ctx.connection_id)
                row.owner = user_id
                # 字符串列写入时按列宽截断
                row.address = ctx.address
                row.created = ctx.connected_at_ or now
                row.last_active = now
                await repo.insert(row)
            # 暂存了写入、提交之前（同一个同步段，中间没有 await）：之后提交途中被取消、提交抛了异常，行都可能
            # 已经落库，拆连接时要去删。在这之前就失败的（参数错、被拒）不记，拆连接不碰库
            ctx.connection_row_ = ConnectionRow.MAYBE
    return None


class ConnectionAliveChecker:
    """
    连接合规性检查（本连接是否已被顶号）。

    **只做非事务的单 key 读写**（`servant_get` / `direct_set`），绝不开 Session：
    它在 System 事务之外的 Endpoint 入口执行，开事务会造成嵌套。读都走副本，不读 master：代理部署下
    发给 master 的读也可能落到副本（设计稿 docs/superpowers/specs/2026-11-29-lazy-connection-row-design.md §3.3）。

    判定只信正面证据：读到本行、而且 owner 不是自己（被别处的登录打了标记，改成 0）才算被顶号；读不到
    当作副本还没同步到本连接刚插入的行，算没被顶号。本连接的行只会被三件事改动：登录时插入、被别处登录
    打标记、自己拆连接时删掉，所以副本落后只会让发现晚一点，不会误判。还有一种：之前那次登录的提交结果
    不明（回复丢了、连接没断），重新登录时把本行改回自己，这时副本上没同步到的旧版本 owner 不是自己，
    所以改写掉的版本记在 `ctx.stale_row_versions_`，读到它们也当作没看到。前提是别人不删本连接的行：
    要让一条连接下线只能打标记，删了它就再也判不出被顶号。

    两种模式：

    - 默认：登录用户每次调用都读一次 Connection 行（裸 executor / Sandbox / future call）。
    - 通知模式（websocket 层 `enable_notify_mode()` 后）：ws 连接登录后订阅了 Connection 表
      "owner == 本用户" 的索引值频道（`owner` 声明了 point_sub）。顶号发生在别处登录的
      `elevate()` 事务里：给本行打标记（owner 改成 0，离开本用户，不发）的同时，插入新连接那行
      （owner 是本用户）——有行进入这个值，commit 发值频道，一定会通知到它；本连接自己的心跳写
      last_active 走行频道，碰不到它。只在收到通知（脏标记）或距上次检查超过
      `CONNECTION_ALIVE_RECHECK_INTERVAL` 时才读。RPC 路径上的那次读因此省掉；间隔是通知丢失时的兜底。
    """

    def __init__(self, tbl_mgr: ComponentTableManager):
        table = tbl_mgr.get_table(Connection)
        assert table
        self.conn_tbl: Table = table
        self.last_active_cache = 0
        self._notify_mode = False
        # 通知模式下：收到本用户 owner 索引值频道的通知置位，下次 is_illegal 必查；
        # 初值 True 让登录后的首个调用核一次
        self._dirty = True
        self._last_check = 0.0
        # 已经确认过被顶号（某次核查读到过）：之后的核查都按被顶号处理、不再读。经代理的下一次读可能落到
        # 更旧的副本，又读到 owner 是自己
        self.kicked_seen = False
        # 在这个时刻（time.time()）之前、又没收到通知，`is_illegal` 什么都不用做：不用查顶号，也不用写心跳。C++ 内核
        # 据此决定一次调用能不能直通（native/src/rpc.cpp），规则都在这里，它只比大小
        self.quiet_until = 0.0
        # 读到过本连接的行（任何一次核查）。登录后的后台核查一直读不到时告警：副本落后太多，或者主从切换丢了
        # 这次插入，之后判不出它是否被顶号
        self.row_seen = False

    def enable_notify_mode(self) -> Callable[[], None]:
        """
        切到通知模式，返回给 `SubscriptionBroker.watch_channel` 的回调。回调只置脏标记，
        可在后端通知接收器的监听协程里同步调用。
        """
        self._notify_mode = True

        def on_change() -> None:
            self._dirty = True
            self.quiet_until = 0.0

        return on_change

    def _rest(self) -> None:
        """刚查过、写过心跳：算出到什么时候为止都不用再管（`quiet_until`）"""
        if not self._notify_mode or self._dirty or self.kicked_seen:
            self.quiet_until = 0.0
            return
        self.quiet_until = min(
            self._last_check + CONNECTION_ALIVE_RECHECK_INTERVAL,
            self.last_active_cache + ENDPOINT_CALL_IDLE_TIMEOUT / 5,
        )

    def _need_check(self, now: float) -> bool:
        if not self._notify_mode:
            return True
        return (
            self._dirty or now - self._last_check >= CONNECTION_ALIVE_RECHECK_INTERVAL
        )

    async def kicked(self, ctx: Context) -> bool:
        """
        读一次本连接的 Connection 行（副本），判断是否已被顶号（非事务、不写 last_active）：读到本行、
        owner 不是自己才算，读不到算没被顶号。给后台的顶号核查、拆连接时决定断线 System 以谁的身份跑用；
        未登录的连接直接返回 False。已经确认过被顶号的（`kicked_seen`）直接返回 True，不再读。
        """
        if self.kicked_seen:
            return True
        if not ctx.caller:
            return False
        conn = await self.conn_tbl.servant_get(ctx.connection_id, RowFormat.STRUCT)
        return self._judge(conn, ctx)

    def _judge(self, conn: np.record | None, ctx: Context) -> bool:
        """按读到的本行判断是否被顶号，顺带记下 row_seen / kicked_seen"""
        if conn is None or int(conn._version) in ctx.stale_row_versions_:
            # 读不到：副本还没同步到本连接刚插入的行（或者本连接正在拆、刚删掉）；读到的是本连接重新登录时
            # 改写掉的旧版本：副本还没同步到那次改写。都算没被顶号
            return False
        self.row_seen = True
        if conn.owner != ctx.caller:
            self.kicked_seen = True
            self.quiet_until = 0.0
            return True
        return False

    async def is_illegal(self, ctx: Context, ex_info: str):
        # 直接数据库检查connect数据是否是自己(可能被别人踢了)，以及要更新last activate
        conn_tbl = self.conn_tbl
        caller, conn_id = ctx.caller, ctx.connection_id
        now = time.time()
        if caller and self.kicked_seen:
            return True  # 已经确认过被顶号（顶号核查读到过），不再读
        if caller and self._need_check(now):
            self._dirty = False
            self._last_check = now
            # 此方法无法通过事务，这里判断通过后可能有其他连接踢了你，等于同时可能有2个连接在执行1个用户的事务，但
            # 问题不大，因为事务是有冲突判断的。不冲突的事务就算一起执行也没啥问题。
            conn = await conn_tbl.servant_get(conn_id, RowFormat.STRUCT)
            # 读不到（副本还没同步到刚插入的行）算没被顶号，见类的说明
            if self._judge(conn, ctx):
                err_msg = _(
                    "⚠️ [📞Endpoint] 当前连接已被顶号（本行被别处的登录打了标记），将断开连接。调用：{ex_info}"
                ).format(ex_info=ex_info)
                replay.info(err_msg)
                logger.warning(err_msg)
                return True

        # idle时间内只往数据库写入5次last_active，防止批量操作时频繁更新。只给已登录的连接写：
        # last_active 只有 elevate 判断旧连接是否闲置时读，匿名连接写它是白占 master
        if caller and now - self.last_active_cache > (ENDPOINT_CALL_IDLE_TIMEOUT / 5):
            await conn_tbl.direct_set(conn_id, last_active=str(now))
            self.last_active_cache = now
        if caller:
            self._rest()
        return False


# todo 崩溃留下的行、last_active超时的连接，要定时任务统一批量删除。只能删确定已经没有活连接的行，不能按
#  last_active 删：心跳只在调用时写，没有调用的活连接早就"超时"了，而别人删了本连接的行，它就再也判不出
#  被顶号（ConnectionAliveChecker 的判定把读不到当作副本还没同步到）


class ConnectionFloodChecker:
    """
    一个连接收消息的频率上限。档位每次都现读 `ctx.client_limits`（配置项 CLIENT_SEND_LIMITS），登录后 `elevate`
    把每档的 n 乘 10。每档 `[n, t]` 是一个令牌桶：最多连发 n 条，每秒补回 n/t 条，几档都要满足（`TokenBuckets`，
    设计稿 docs/superpowers/specs/2026-11-29-flood-limits-design.md §3）。超了就判为 flood、记警告，调用方据此
    断开连接。发给客户端的推送不在这里限，见 `PushBudget`（SERVER_SEND_LIMITS，不够了只是延后，不断开）。

    每收一条先 `received()` 记下，再调 `recv_limit_reached`。clock 是计时用的时钟，测试可以换成假的。

    Per-connection receive rate limit, one token bucket per tier ``[n, t]``.
    """

    def __init__(self, clock: Callable[[], float] = time.monotonic):
        self._clock = clock
        self._recv = TokenBuckets()
        self._received = 0  # 记下了、还没从桶里扣的收到的消息数

    def received(self, count=1):
        self._received += count

    def admit(self, ctx: Context) -> bool:
        """
        没超过上限就记下收到的这一条，返回真；会超的什么也不记、返回假，由调用方照 `received`、`recv_limit_reached`
        去记、去告警。C++ 内核直通时用

        Count one received message if that stays within the limits.
        """
        limits = ctx.client_limits
        return not limits or self._recv.try_take(limits, 1, self._clock())

    def recv_limit_reached(self, ctx: Context, info: str) -> bool:
        count, self._received = self._received, 0
        limits = ctx.client_limits
        if not limits:
            return False
        tier = self._recv.take(limits, count, self._clock())
        if tier is None:
            return False
        n, t = limits[tier]
        err_msg = _(
            "⚠️ [📞Endpoint] [非法操作] "
            "收到消息的频率超过第{tier}档上限 [{n}, {t}]（最多连发{n}条，每{t}秒补回{n}条），"
            "可能是flood攻击，将断开连接。调用：{info}"
        ).format(tier=tier + 1, n=n, t=t, info=info)
        replay.info(err_msg)
        logger.warning(err_msg)
        return True


# 推送因额度积压多久开始记警告（秒）：等推送的调用（rpcs）要等积压发完才收到 sync，Unity 会话客户端的请求超时默认
# 30 秒，超时就断线重连（设计稿 docs/superpowers/specs/2026-12-10-push-throttle-design.md §3.9、§3.10）
PUSH_BACKLOG_WARN = 10
# 积压警告的间隔（秒）：同一个连接两次之间、整个 worker 两条之间都至少隔这么久
PUSH_BACKLOG_WARN_INTERVAL = 60


class BacklogWarnings:
    """
    推送积压警告的 worker 级限频：整个 worker 每 `PUSH_BACKLOG_WARN_INTERVAL` 秒最多记一条，期间别的连接报来的积压只
    计数，下一条带上个数。配置偏低时可能有成千上万个连接同时积压，逐个记会刷屏。每个进程一份（`BACKLOG_WARNINGS`），
    测试可以给 `PushBudget` 传自己的。clock 是计时用的时钟。

    Worker-wide rate limit for push backlog warnings: one line per interval, counting
    the connections it skipped.
    """

    def __init__(self, clock: Callable[[], float] = time.monotonic):
        self._clock = clock
        self._last = -math.inf
        # 上一条之后没逐条记的积压个数
        self._skipped = 0

    def warn(self, ctx: Context, waited: float, subs: int, rows: int) -> None:
        """连接 ctx 的推送积压了：最早的一条已经等了 waited 秒，待发 subs 个订阅、共 rows 行"""
        now = self._clock()
        if now - self._last < PUSH_BACKLOG_WARN_INTERVAL:
            self._skipped += 1
            return
        skipped, self._skipped = self._skipped, 0
        self._last = now
        warn_msg = _(
            "⚠️ [📡WSSender] 推送因发送额度（SERVER_SEND_LIMITS）积压：最早的一条已等了 {waited:.1f} 秒，"
            "待发 {subs} 个订阅、共 {rows} 行。等推送的调用（rpcs）要等积压发完才完成，Unity 会话客户端默认 "
            "30 秒等不到就断线重连；可以调大 SERVER_SEND_LIMITS 或减少订阅。连接：{ctx}"
        ).format(waited=waited, subs=subs, rows=rows, ctx=ctx)
        if skipped:
            warn_msg += _(
                "（上一条之后另有 {skipped} 个连接也积压过，没逐条记）"
            ).format(skipped=skipped)
        replay.info(warn_msg)
        logger.warning(warn_msg)


BACKLOG_WARNINGS = BacklogWarnings()


class PushBudget:
    """
    一个连接的推送额度：`ctx.server_limits`（配置项 SERVER_SEND_LIMITS，登录后 `elevate` 把每档的 n 乘 10），每档
    `[n, t]` 是一个令牌桶，每发一帧推送（一个订阅的变更合成的一帧 updt）扣一个。额度不够时推送留在门面的待发区里继续
    合并，等补回来再发（发送循环），不断开连接；回复、rpcs 的 sync 帧不扣，它们和客户端的请求一一对应，已经由
    CLIENT_SEND_LIMITS 限过频（设计稿 docs/superpowers/specs/2026-12-10-push-throttle-design.md §3.1、§3.3）。

    档位每次都现读，可以随时换（elevate、System 里改），已经用掉、还没补回来的量照记；没有档（不写或 `[]`）为不限。
    clock 是计时用的时钟，测试可以换成假的。

    Per-connection push budget: each push frame takes one token from the
    ``ctx.server_limits`` buckets. Pushes wait in the outbox while the budget is short
    instead of closing the connection; replies and syncs are free.
    """

    def __init__(
        self,
        ctx: Context,
        clock: Callable[[], float] = time.monotonic,
        warnings: BacklogWarnings | None = None,
    ):
        self._ctx = ctx
        self._clock = clock
        self._buckets = TokenBuckets()
        # 本连接上一次报积压的时刻；worker 级的限频（默认是进程的那一份）
        self._warned_at = -math.inf
        self._warnings = BACKLOG_WARNINGS if warnings is None else warnings

    # 没有档（`[]`，System 里设成 None 也算）直接按不限，不经令牌桶：同接收那一侧，None 也不记"档位格式不对"

    def allowance(self) -> float:
        """现在最多能发几帧推送（不扣）；不限时是 inf"""
        limits = self._ctx.server_limits
        if not limits:
            return math.inf
        return self._buckets.available(limits, self._clock())

    def wait(self) -> float:
        """还要等多少秒才能再发一帧推送，现在就能发返回 0"""
        limits = self._ctx.server_limits
        if not limits:
            return 0.0
        return self._buckets.wait_available(limits, self._clock())

    def spend(self, count: int) -> None:
        """发了 count 帧推送：从每个桶各扣 count 个"""
        limits = self._ctx.server_limits
        if count and limits:
            self._buckets.take(limits, count, self._clock())

    def backlogged(self, waited: float, subs: int, rows: int) -> None:
        """
        发送循环因为额度不够要等时调用：待发区里最早的那条推送已经等了 waited 秒，待发 subs 个订阅、共 rows 行。等了
        `PUSH_BACKLOG_WARN` 秒以上就报给 worker 级的限频（`BacklogWarnings`）记警告；同一个连接两次之间至少隔
        `PUSH_BACKLOG_WARN_INTERVAL` 秒，被限频略过时计数的就是连接个数
        """
        if waited < PUSH_BACKLOG_WARN:
            return
        now = self._clock()
        if now - self._warned_at < PUSH_BACKLOG_WARN_INTERVAL:
            return
        self._warned_at = now
        self._warnings.warn(self._ctx, waited, subs, rows)
