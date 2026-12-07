"""
连接一侧的 on_poke：每条登录了的连接一个执行器（`PokeRunner`），收到戳的通知后按复制延迟预算排着跑；
`call_poke_system` 以这条连接的身份、用独立的 ctx 跑一次应用的 `on_poke`。发戳的一侧见 `hetu.endpoint.poke`。
设计稿 docs/superpowers/specs/2026-12-08-connection-poke-design.md §3.3、§3.4。

@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024-2026, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com

The connection side of pokes: a per-connection runner and the call of ``on_poke``.
"""

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Coroutine
from typing import TYPE_CHECKING, Any

from ..endpoint import connection
from ..endpoint.poke import POKE_SYSTEM
from ..i18n import _
from ..safelogging.filter import ContextFilter
from ..system.caller import SystemCaller
from ..system.context import SystemContext

if TYPE_CHECKING:
    from ..manager import ComponentTableManager

logger = logging.getLogger("HeTu.root")
replay = logging.getLogger("HeTu.replay")

Spawn = Callable[[Coroutine[Any, Any, None]], asyncio.Task]


def on_poke_defined() -> bool:
    """应用定义了 on_poke（按名字找主 namespace 的，同 on_disconnect）"""
    try:
        SystemCaller.call_check(POKE_SYSTEM)
    except ValueError:
        return False
    return True


class PokeRunner:
    """
    一条连接的 on_poke 执行器。

    - `poked()`：收到戳的通知时调用。在后端通知接收器的监听协程里同步调用，不能 await：只记下到达时刻，没有在跑的
      任务就起一个（`spawn`，服务器传 `runtime.tasks.spawn`，关服时一起取消）。
    - 任务等到"最近一次通知 + 一个复制延迟预算"（`connection.replication_budget()`）才调 `run`：on_poke 读的是副本，
      要等副本同步到戳之前提交的数据。调之前清掉标记，调的期间又来的戳让它调完之后再等、再调一次。所以连着的几次戳
      合并成一两次，最后一次之后至少调一次。
    - `run` 抛出的异常记日志，不影响之后的戳。
    - `close()`：之后的通知不再起任务，取消还在跑的任务并返回它，调用方等它结束再拆连接。

    Per-connection runner of ``on_poke``: merges pokes, runs one replication budget
    after the latest one, and at least once after the last.
    """

    def __init__(
        self, run: Callable[[], Awaitable[None]], spawn: Spawn = asyncio.create_task
    ):
        self._run = run
        self._spawn = spawn
        # 最近一次戳到达的时刻（事件循环的时钟），没有待跑的戳时为 None
        self._poked_at: float | None = None
        self._task: asyncio.Task | None = None
        self._closed = False

    def poked(self) -> None:
        """收到一次戳（同步调用，不阻塞）"""
        if self._closed:
            return
        self._poked_at = asyncio.get_running_loop().time()
        if self._task is None or self._task.done():
            self._task = self._spawn(self._loop())

    async def _loop(self) -> None:
        loop = asyncio.get_running_loop()
        while (poked_at := self._poked_at) is not None:
            delay = poked_at + connection.replication_budget() - loop.time()
            if delay > 0:
                # 睡的期间又来的戳把时刻往后推，醒来重新算
                await asyncio.sleep(delay)
                continue
            self._poked_at = None
            try:
                await self._run()
            except Exception:
                logger.exception(_("❌ [📡WSPokeHook] on_poke 执行器异常"))

    def close(self) -> asyncio.Task | None:
        """不再接收戳；取消还在跑的任务并返回它（没有在跑的返回 None）"""
        self._closed = True
        self._poked_at = None
        task = self._task
        if task is None or task.done():
            return None
        task.cancel()
        return task


async def call_poke_system(
    namespace: str, tbl_mgr: ComponentTableManager, context: SystemContext
) -> None:
    """
    以这条连接的身份跑一次 on_poke，抛出的异常只记日志。

    用独立的 ctx（同未来调用）：`SystemCaller` 每次调用都改写 ctx 的 repo / depend / race_count，连接自己的 ctx 可能
    正在跑 RPC。身份照抄，user_data 传同一个 dict 对象（RLS 判定读的就是它，就地改立即生效）；on_poke 把 user_data
    整个换掉、或者改了 group 的，跑完写回连接的 ctx（没改的不动，RPC 可能刚改过）。

    Run ``on_poke`` once as this connection, on a separate context sharing its
    ``user_data`` dict; exceptions are only logged.
    """
    user_data, group = context.user_data, context.group
    poke_ctx = SystemContext(
        caller=context.caller,
        connection_id=context.connection_id,
        address=context.address,
        group=group,
        user_data=user_data,
        timestamp=time.time(),
        request=context.request,
        systems=None,  # type: ignore[arg-type]
    )
    poke_ctx.systems = SystemCaller(namespace, tbl_mgr, poke_ctx)
    ContextFilter.set_log_context(str(poke_ctx))
    try:
        await poke_ctx.systems.call(POKE_SYSTEM)
    except Exception as e:
        err_msg = _("❌ [📡WSPokeHook] 戳的System调用异常: {system} | {err}").format(
            system=POKE_SYSTEM, err=f"{type(e).__name__}:{e}"
        )
        replay.info(err_msg)
        logger.exception(err_msg)
    finally:
        if poke_ctx.user_data is not user_data:
            context.user_data = poke_ctx.user_data
        if poke_ctx.group != group:
            context.group = poke_ctx.group
