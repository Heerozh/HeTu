"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

import inspect
import logging
from collections.abc import Awaitable, Callable
from time import time as now
from typing import TYPE_CHECKING

from ..common import Permission
from ..common.snowflake_id import SnowflakeID
from ..i18n import _
from ..safelogging.filter import ContextFilter
from .connection import (
    ConnectionAliveChecker,
    TooManyAnonymousConnections,
    del_connection,
    new_connection,
)
from .context import Context
from .definer import EndpointDefine, EndpointDefines
from .guard import ClientReject
from .response import RejectResponse

if TYPE_CHECKING:
    from ..manager import ComponentTableManager
    from .response import ResponseToClient

logger = logging.getLogger("HeTu.root")
replay = logging.getLogger("HeTu.replay")


# 端点能用的权限级别；OWNER / RLS 只用于 Component
ENDPOINT_PERMISSIONS = (
    Permission.EVERYBODY,
    Permission.USER,
    Permission.GM,
    Permission.ADMIN,
)


def permission_allows(permission: Permission | None, caller: int, group: str) -> bool:
    """
    生产端点放不放行这个身份调用（`EndpointExecutor.execute_check` 的权限判定）。默认拒绝：
    OWNER / RLS / 未知级别，以及 None（没有端点的内部 System）一律 False。
    `hetu call` 用它判断显式给的身份在线上能不能出现。

    Whether a production endpoint with ``permission`` admits caller/group. Fails closed.
    """
    is_admin = group.startswith("admin")
    match permission:
        case Permission.EVERYBODY:
            return True  # 公开接口，任何连接都可调用
        case Permission.USER:
            return bool(caller)
        case Permission.GM:
            # GM 是已登录的玩家账号（group 以 "gm" 开头）；admin 也放行
            return is_admin or (bool(caller) and group.startswith("gm"))
        case Permission.ADMIN:
            return is_admin
        case _:
            return False


class EndpointExecutor:
    """
    每个连接一个EndpointExecutor实例。
    """

    def __init__(
        self, namespace: str, tbl_mgr: ComponentTableManager, context: Context
    ) -> None:
        self.namespace = namespace
        self.tbl_mgr = tbl_mgr
        self.alive_checker = ConnectionAliveChecker(self.tbl_mgr)
        self.context = context
        # 某次调用里连接完成了登录（ctx.caller 从 0 变为 user_id）时，在该调用返回前 await 一次，
        # 传入 user_id。websocket 层用它订阅"被顶号"通知（要登录后才知道订哪个频道）
        self.on_elevated: Callable[[int], Awaitable[None]] | None = None
        # 某次调用前的核查发现本连接已被顶号（execute 随之返回失败）。websocket 层据此带
        # CLOSE_KICKED 断开，而不是当作普通的调用失败
        self.kicked = False
        # initialize 落库 Connection 行还没走完（途中被取消或出错），见 terminate
        self._insert_pending = False

    async def initialize(self, address: str):
        """
        初始化连接：分配 connection id、落库本连接的 Connection 行，失败则 raise 异常。

        id 先记进 context 再落库：落库途中被取消（客户端在初始化期间断开）或出错时，行可能已经
        提交，之后调 terminate() 照样能删掉它；行没落库的话，删一行不存在的行也无害。
        """
        if self.context.connection_id != 0:
            return
        conn_id = SnowflakeID().next_id()
        self.context.connection_id = conn_id
        self._insert_pending = True
        try:
            await new_connection(self.tbl_mgr, address, conn_id)
        except TooManyAnonymousConnections:
            # 插入之前就被拒了，没有行要删：terminate() 什么也不做，被拒的连接不让库多干活
            self.context.connection_id = 0
            self._insert_pending = False
            raise
        self._insert_pending = False
        self.context.address = address
        ContextFilter.set_log_context(str(self.context))

    @property
    def initialized(self) -> bool:
        """initialize 已经走完：本连接的 Connection 行已经落库，副本也同步了"""
        return self.context.connection_id != 0 and not self._insert_pending

    async def terminate(self):
        """删除连接，失败不抛出异常"""
        if self.context.connection_id == 0:
            return
        # 释放connection。initialize 没走完时，这一行可能刚提交、副本还没同步到，先等同步再删；
        # 也可能根本没插入，读不到不算漏行
        await del_connection(
            self.tbl_mgr,
            self.context.connection_id,
            wait_synced=self._insert_pending,
            expected=not self._insert_pending,
        )

    def execute_check(self, endpoint: str, args: tuple) -> EndpointDefine | None:
        """检查调用是否合法"""
        context = self.context
        namespace = self.namespace

        # 读取保存的endpoint define
        ep = EndpointDefines().get_endpoint(namespace, endpoint)
        if not ep:
            err_msg = _(
                "⚠️ [📞Endpoint] [非法操作] {context} | "
                "不存在的Endpoint, 检查是否非法调用：{namespace}.{endpoint}"
            ).format(context=context, namespace=namespace, endpoint=endpoint)
            replay.info(err_msg)
            logger.warning(err_msg)
            return None

        # 检查权限是否符合。默认拒绝：只有显式放行的权限级别才允许，未处理的级别
        # (OWNER/RLS/未知) 一律失败关闭——即使 -O 去掉了 define_endpoint 定义期的断言。
        if not permission_allows(ep.permission, context.caller, context.group):
            if ep.permission in ENDPOINT_PERMISSIONS:
                err_msg = _(
                    "⚠️ [📞Endpoint] [非法操作] {context} | "
                    "{endpoint}无调用权限，检查是否非法调用：{args}"
                ).format(context=context, endpoint=endpoint, args=args)
            else:
                # OWNER/RLS 或未知权限级别：失败关闭，拒绝调用
                err_msg = _(
                    "⚠️ [📞Endpoint] [非法操作] {context} | "
                    "{endpoint}权限级别不支持，拒绝调用：{permission}"
                ).format(context=context, endpoint=endpoint, permission=ep.permission)
            replay.info(err_msg)
            logger.warning(err_msg)
            return None

        # 检测args数量是否对得上
        if not (ep.arg_count - ep.defaults_count - 1 <= len(args) <= ep.arg_count - 1):
            err_msg = _(
                "❌ [📞Endpoint] [非法操作] {context} | "
                "{namespace}.{endpoint}参数数量不对，检查客户端代码。"
                "要求{min_args}-{max_args}个参数, "
                "传入了{actual_args}个。"
                "调用内容：{args}"
            ).format(
                context=context,
                namespace=namespace,
                endpoint=endpoint,
                min_args=ep.arg_count - ep.defaults_count - 1,
                max_args=ep.arg_count - 1,
                actual_args=len(args),
                args=args,
            )
            replay.info(err_msg)
            logger.warning(err_msg)
            return None

        return ep

    async def execute_(
        self, ep: EndpointDefine, *args
    ) -> tuple[bool, ResponseToClient | str | None]:
        """
        实际调用逻辑，无任何检查
        调用成功返回True，Endpoint返回值
        遇到异常则记录error日志，并返回(False, 异常原因字符串)，表示内部失败或非法调用，此时
        需要立即调用terminate断开连接；该原因仅在server debug模式下回传客户端，便于开发期定位。
        """
        # 开始调用
        ep_name = ep.func.__name__
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(
                _("🔜 [📞Endpoint] 调用Endpoint: {ep_name}{args}").format(
                    ep_name=ep_name, args=args
                )
            )

        # 初始化context值
        context = self.context
        context.timestamp = now()

        # 调用Endpoint
        try:
            # 执行
            rtn = await ep.func(context, *args)
            # logger.debug(f"✅ [📞Endpoint] 调用Endpoint成功: {ep_name}")
            return True, rtn
        except Exception as e:
            err_msg = _(
                "❌ [📞Endpoint] [调用异常] {context} | {ep_name}{args}，"
                "异常：{exc_type}:{exc}"
            ).format(
                context=context,
                ep_name=ep_name,
                args=args,
                exc_type=type(e).__name__,
                exc=e,
            )
            replay.info(err_msg)
            logger.exception(err_msg)
            return False, f"{type(e).__name__}: {e}"
        finally:
            pass

    async def execute(
        self, endpoint: str, *args
    ) -> tuple[bool, ResponseToClient | RejectResponse | str | None]:
        """
        调用Endpoint，返回True表示调用成功，
        返回False表示内部失败或非法调用，此时需要立即调用terminate断开连接：
        执行抛异常时第二个返回值是异常原因字符串（仅server debug模式下回传客户端），
        没通过调用检查（非法调用、被顶号）时是None。服务器据此选断开用的close码。
        """
        # 检查call参数和call权限
        ep = self.execute_check(endpoint, args)
        if ep is None:
            return False, None

        # 直接数据库检查connect数据是否是自己(可能被别人踢了)，以及要更新last activate
        illegal = await self.alive_checker.is_illegal(
            self.context, f"{self.namespace}.{endpoint}"
        )
        if illegal:
            self.kicked = True
            return False, None

        # 调用前守卫(guard)：raise ClientReject 即软拒绝，不开事务、不断连接
        for g in ep.guards:
            try:
                r = g(self.context, *args)
                if inspect.isawaitable(r):
                    await r
            except ClientReject as e:
                replay.info(f"[Rejected][{endpoint}] {e.code} {self.context}")
                logger.info(
                    _("🚧 [📞Endpoint] {endpoint} 被守卫拒绝：{code}").format(
                        endpoint=endpoint, code=e.code
                    )
                )
                return True, RejectResponse(e.code, e.reason)

        # 开始调用
        caller_before = self.context.caller
        result = await self.execute_(ep, *args)
        # 本次调用里登录成功了（elevate 是一次性的，caller 只会从 0 变成 user_id）
        if self.on_elevated is not None and self.context.caller and not caller_before:
            await self.on_elevated(self.context.caller)
        return result
