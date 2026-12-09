"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

import asyncio
import logging
import random
import time
from typing import TYPE_CHECKING, Any

from ..common.slowlog import SlowLog
from ..common.stats import STATS
from ..data.backend import InconsistentRangeRead, RaceCondition
from ..i18n import _
from .definer import SystemClusters, SystemDefine
from .lock import SystemLock

if TYPE_CHECKING:
    from ..manager import ComponentTableManager
    from .context import SystemContext


logger = logging.getLogger("HeTu.root")
replay = logging.getLogger("HeTu.replay")
SYSTEM_CLUSTERS = SystemClusters()
SystemClusters = None
SLOW_LOG = SlowLog()

# 同一行连续这么多次 InconsistentRangeRead，就当作索引残留（重试不会自愈），打 error 日志
STUCK_INDEX_RETRIES = 5
# 同一行的 error 至少隔这么多秒才再打一次：卡住的 System 每次被调用都会走到这里，别刷屏
STUCK_INDEX_LOG_INTERVAL = 60.0
_stuck_index_logged: dict[tuple[str, str, int], float] = {}


class RetryBudgetExceeded(RuntimeError):
    """
    事务冲突重试超过了 `call_` 的 retry_budget，事务没有提交。
    ``__cause__`` 是最后一次的 RaceCondition。
    """

    def __init__(self, sys_name: str, race_count: int, retry_budget: float):
        super().__init__(
            _(
                "调用System失败, {sys_name}重试{race_count}次, 超过重试时间{retry_budget}秒"
            ).format(
                sys_name=sys_name, race_count=race_count, retry_budget=retry_budget
            )
        )
        self.race_count = race_count


def _log_stuck_index(sys_name: str, err: InconsistentRangeRead) -> None:
    """同一行连续多次对不上：索引里残留了和行数据不一致的项，告诉运维怎么修"""
    key = (err.comp_name, err.index_name, err.row_id)
    now = time.monotonic()
    last = _stuck_index_logged.get(key)
    if last is not None and now - last < STUCK_INDEX_LOG_INTERVAL:
        return
    _stuck_index_logged[key] = now
    logger.error(
        _(
            "❌ [📞System] {sys_name} 连续 {count} 次重试都卡在 {comp_name}.{index_name} "
            "索引里的 id={row_id}：索引和行数据对不上（行已不存在，或值和索引不符），多半是"
            "索引里残留了旧数据，重试不会自愈。请停服后执行 hetu upgrade 重建索引"
        ).format(
            sys_name=sys_name,
            count=STUCK_INDEX_RETRIES,
            comp_name=err.comp_name,
            index_name=err.index_name,
            row_id=err.row_id,
        )
    )


class SystemCaller:
    """
    System调用器。该调用器实例每个用户连接独立持有一个。
    """

    def __init__(
        self, namespace: str, tbl_mgr: ComponentTableManager, context: SystemContext
    ):
        self.namespace = namespace
        self.tbl_mgr = tbl_mgr
        self.context = context

    @classmethod
    def call_check(cls, system: str) -> SystemDefine:
        """检查system是否存在，并发挥对应的SystemDefine"""
        # 读取保存的system define
        sys = SYSTEM_CLUSTERS.get_system(system)
        if not sys:
            raise ValueError(
                _("不存在的System, 检查是否非法调用：{system}").format(system=system)
            )

        return sys

    async def call_(
        self,
        sys: SystemDefine,
        *args,
        uuid: str = "",
        retry_budget: float | None = None,
    ) -> Any:
        """
        实际调用逻辑，无任何检查
        调用成功返回System返回值
        事务冲突超出重试次数时Raise RuntimeError
        给了retry_budget（秒）时，从开始调用算起超过这么久后再冲突，Raise RetryBudgetExceeded，
        不等到重试次数用完。调用方不能一直等着重试时用，比如串行执行的未来调用循环
        """
        # 周期统计按一次调用记（重试算在里面），见 hetu.common.stats
        start = time.perf_counter()
        failed = True
        try:
            rtn = await self._call_attempts(
                sys, *args, uuid=uuid, retry_budget=retry_budget
            )
            failed = False
            return rtn
        finally:
            STATS.system(
                sys.func.__name__,
                time.perf_counter() - start,
                self.context.race_count,
                failed,
            )

    async def _call_attempts(
        self,
        sys: SystemDefine,
        *args,
        uuid: str = "",
        retry_budget: float | None = None,
    ) -> Any:
        """call_ 的本体：开事务执行，冲突就重试"""
        # 开始调用
        sys_name = sys.func.__name__
        # logger.debug(f"🔜 [📞System] 调用System: {sys_name}")

        # 初始化context值
        context = self.context
        context.race_count = 0
        context.repo = {}
        context.depend = {}

        # 获取system引用的第一个component的session，system只能引用相同session的组件，所以都一样
        tbl_mgr = self.tbl_mgr
        first_comp = next(iter(sys.full_components), None)
        first_table = tbl_mgr.get_table(first_comp) if first_comp else None
        assert first_table, f"TYPING不该走到: System {sys_name} 没有引用任何Component"
        session = first_table.session()

        # 准备context.repo，每次重试开头重新挂上
        repos = {}
        for comp in sys.full_components:
            repo = session.using(comp)
            master = comp.master_ or comp
            repos[master] = repo
        if uuid and SystemLock not in repos:
            raise ValueError(
                _(
                    "调用System {sys_name} 时使用了uuid防重复功能，但该System没有定call_lock=True"
                ).format(sys_name=sys_name)
            )
        # SystemLock.uuid 定宽：放不下的 uuid 存进去会被截断，之后拿原值查不到这把锁，同一个
        # uuid 会再执行一遍
        if uuid and len(str(uuid)) > (max_len := SystemLock.str_max_len("uuid")):
            raise ValueError(
                _("调用System {sys_name} 的uuid超过了 {max_len} 个字符：{uuid}").format(
                    sys_name=sys_name, max_len=max_len, uuid=uuid
                )
            )

        # 复制inherited函数
        for dep_name in sys.full_depends:
            base, _sep, _suffix = dep_name.partition(":")
            dep_sys = SYSTEM_CLUSTERS.get_system(base)
            assert dep_sys, f"TYPING不该走到: System {sys_name} 的依赖 {base} 找不到"
            context.depend[dep_name] = dep_sys.func

        start_time = time.perf_counter()
        # 连续 InconsistentRangeRead 卡在的那一行，以及连续的次数
        stuck_key: tuple[str, str, int] | None = None
        stuck_count = 0
        # 调用系统
        while context.race_count <= sys.max_retry:
            # 开始新的事务，并attach components。上一次System里调过
            # ctx.session_commit()/session_discard()的话context.repo已被清空，要重新挂上
            await session.__aenter__()
            context.repo = dict(repos)

            # 执行system和事务
            try:
                # 先检查uuid是否执行过了
                if uuid and await context.repo[SystemLock].get(uuid=uuid):
                    replay.info(f"[UUIDExist][{sys_name}] 该uuid {uuid} 已执行过")
                    logger.debug(
                        _(
                            "🛑 [📞System] 调用System遇到重复执行: {sys_name}，{uuid} 已执行过"
                        ).format(sys_name=sys_name, uuid=uuid)
                    )
                    return None
                # 标记uuid已执行。必须在执行System前写入：System内可以调用
                # ctx.session_commit()提前结束事务，那时context.repo已被清空，事后再写锁
                # 会KeyError；且提前提交的那个事务里没带上锁，uuid去重也会失效。
                if uuid:
                    async with context.repo[SystemLock].upsert(uuid=uuid) as lock:
                        lock.caller = context.caller
                        lock.called = time.time()
                        lock.name = sys_name
                # 执行
                rtn = await sys.func(context, *args)
                # 执行事务
                await session.commit()
                # logger.debug(f"✅ [📞System] 调用System成功: {sys_name}")
                return rtn
            except RaceCondition as e:
                context.race_count += 1
                # 重试时sleep一段时间，可降低再次冲突率约90%。
                # delay增加会降低冲突率，但也会增加rtt波动。除1:-94%, 2:-91%, 5: -87%, 10: -85%
                delay = random.random() / 5
                # 带上冲突原因（如 "Range changed Item.owner"），方便从日志里找出冲突多的
                # 区间，判断要不要给那次 range 关掉 phantom_check。后面带 "observed absent" 的
                # 是 get 靠读空记录返回的 None 被推翻了，和 range 的 phantom_check 无关
                replay.info(f"[RaceCondition][{sys_name}]{delay:.3f}s retry: {e}")
                logger.debug(
                    _(
                        "🔄 [📞System] 调用System遇到竞态: {sys_name}，{delay}秒后重试"
                    ).format(sys_name=sys_name, delay=delay)
                )
                if isinstance(e, InconsistentRangeRead):
                    key = (e.comp_name, e.index_name, e.row_id)
                    stuck_count = stuck_count + 1 if key == stuck_key else 1
                    stuck_key = key
                    if stuck_count == STUCK_INDEX_RETRIES:
                        _log_stuck_index(sys_name, e)
                else:
                    stuck_key, stuck_count = None, 0
                if (
                    retry_budget is not None
                    and time.perf_counter() - start_time >= retry_budget
                ):
                    raise RetryBudgetExceeded(
                        sys_name, context.race_count, retry_budget
                    ) from e
                await asyncio.sleep(delay)
                continue
            except Exception:
                # err_msg = f"嵌套系统调用异常，调用：{sys_name}{args}，异常：{type(e).__name__}:{e}"
                raise
            finally:
                # 上面如果执行过commit了，那么这句也无害
                session.discard()
                # 记录时间和重试次数到内存
                elapsed = time.perf_counter() - start_time
                SLOW_LOG.log(elapsed, sys_name, context.race_count)

        raise RuntimeError(
            _("调用System失败, 超过{sys_name}重试次数{max_retry}").format(
                sys_name=sys_name, max_retry=sys.max_retry
            )
        )

    async def call(self, system: str, *args, uuid: str = "") -> Any:
        """
        调用一个System。
        服务器会启动一个数据库事务Session，执行System内的所有数据库操作。
        如果遇到事务冲突，则会自动重试，直到成功或超过最大重试次数为止。

        Parameters
        ----------
        system : str
            要调用的System名称
        *args
            传递给System的参数
        uuid : str, optional
            本次调用的唯一标识符，用于防止重复调用（默认不启用）。
            如果提供了uuid，系统会在调用前检查该uuid是否已经执行过，
            使用本功能也需要System定义时`call_lock`设为`True`。

            主要用于未来调用的幂等性，或者你需要嵌套执行System，保证其中一个只执行一次等特殊情况。
            去重只在 call lock 保留期（配置 CALL_LOCK_RETENTION，默认 30 分钟）内有效，过期的
            锁由 future_call_task 定期清理。最长 64 个字符（`str(uuid.uuid4())` 是 36 个），
            超过抛 ValueError。

        Returns
        -------
        如果成功则返回System的返回值 (ResponseToClient | None | Any)。
        抛出异常表示非法调用，或内部失败（代码错误，数据库错误），会自动记录日志。可以不处理扔给
        上级Endpoint，Endpoint收到异常会立即调用terminate断开客户端SDK的连接。

        See Also
        --------
        hetu.system.future.create_future_call : 创建未来调用
        """
        # 检查call参数和call权限
        sys = self.call_check(system)

        # 开始调用
        return await self.call_(sys, *args, uuid=uuid)

    async def remove_call_lock(self, system: str, uuid: str):
        """
        删除call lock，让同一 uuid 能再执行一次。一般不用调用：锁保留 CALL_LOCK_RETENTION 秒后
        由 future_call_task 定期清理。
        """
        sys = SYSTEM_CLUSTERS.get_system(system)
        assert sys

        # 找到第一个lock组件
        def is_lock(_comp):
            return _comp == SystemLock or _comp.master_ == SystemLock

        comp = next((x for x in sys.full_components if is_lock(x)), None)
        assert comp
        tbl_mgr = self.tbl_mgr
        table = tbl_mgr.get_table(comp)
        assert table

        # 删除lock
        async with table.session() as session:
            repo = session.using(comp)
            row = await repo.get(uuid=uuid)
            if row:
                repo.delete(row.id)
