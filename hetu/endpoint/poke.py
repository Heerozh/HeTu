"""
服务器戳用户的连接（`poke`）：写一行信号，被戳的用户在本实例在线的每条连接收到通知后，各自以自己的身份跑一次应用
定义的 System `on_poke`（接收一侧见 `hetu.server.poke`）。设计稿
docs/superpowers/specs/2026-12-08-connection-poke-design.md。

@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024-2026, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com

Poke users' connections: each of their live connections runs the app's ``on_poke``
System once, as itself.
"""

import logging

import numpy as np

from ..data import BaseComponent, Permission, define_component, property_field
from ..data.backend import RaceCondition
from ..i18n import _
from .context import Context

logger = logging.getLogger("HeTu.root")

# 被戳的连接跑的 System 名。同 on_disconnect，按名字找主 namespace 的
POKE_SYSTEM = "on_poke"
# 写信号行的事务最多试几次，冲突退避同 Session.retry
POKE_ATTEMPTS = 5


@define_component(namespace="core", volatile=True, permission=Permission.ADMIN)
class UserPoke(BaseComponent):
    """
    戳人的信号行：行 id 是被戳的用户 id，每戳一次 count 加一。内容没人读，写入本身就是信号：用户的连接登录后订着这一行的
    行频道（行 key 的 keyspace 通知，不用 PUBLISH）。易失表，`hetu upgrade` 时清空
    """

    count: np.int64 = property_field(0)


def _in_transaction(ctx: Context) -> bool:
    """ctx 上有没有开着的事务：System 跑到一半，还没提交、没放弃"""
    repos = getattr(ctx, "repo", None)
    if not repos:
        return False
    # System 返回之后 ctx.repo 不清空（Endpoint 里调完 System 再戳），要看 session 本身还开没开着
    return next(iter(repos.values())).session.active


async def poke(ctx: Context, *user_ids: int) -> None:
    """
    戳这些用户：他们在本实例当前在线的每条连接（不管在哪个 worker），各自以自己的身份（caller、user_data、group 都是
    那条连接的）调一次应用定义的 System ``on_poke(ctx)``，用来按库里的现状刷新连接上的状态，比如把新的军团号写回
    ``ctx.user_data``，之后推送的行就按新值判 RLS。

    - 必须在事务外调用：System 里先 ``await ctx.session_commit()`` 再戳，在事务里调用抛 RuntimeError。所以事务回滚、
      冲突重试时走不到这里，不会戳。
    - 收到之后大约一个复制延迟预算（默认 0.1 秒）才跑，等副本同步到戳之前提交的数据。连着戳几次可能合并成一次，
      但最后一次戳之后至少跑一次。不给客户端发任何帧；``on_poke`` 抛错只记日志、不断开连接。
    - 用户不在线时什么都不发生；0（未登录）跳过；应用没定义 ``on_poke`` 时什么都不做。
    - 不带参数：``on_poke`` 按库里的现状刷新。
    - 尽力而为，有小概率丢失：副本落后超过预算时 ``on_poke`` 可能读到旧值；提交之后、戳之前进程崩溃；写信号行一直
      冲突（副本落后太多），重试几次仍失败时放弃，只记一条警告。

    Poke users: each of their live connections on this instance (on any worker) runs
    the app's ``on_poke(ctx)`` System once, as itself (its own caller, user_data and
    group), typically to refresh connection state such as ``ctx.user_data`` that row
    level security reads on every push.

    Call it outside a transaction (``await ctx.session_commit()`` first); inside one it
    raises RuntimeError, so a rolled back or retried System never pokes. ``on_poke``
    runs about one replication budget after the poke; several pokes may be merged,
    but it always runs at least once after the last one. No frame is sent to the
    client, and an exception in ``on_poke`` is only logged. Offline users and user id
    0 are ignored; without an ``on_poke`` System this does nothing. Pokes are best
    effort and may be lost now and then: a replica lagging beyond the budget, a crash
    between the commit and the poke, or a signal write that keeps conflicting (given
    up with a warning).

    Parameters
    ----------
    ctx: Context
        调用方的上下文（System 或 Endpoint 的 ctx），用它找本实例的表。
    *user_ids: int
        要戳的用户 id，可以有重复。

    Raises
    ------
    RuntimeError
        在事务里调用。

    Notes
    -----
    戳是提交之后的另一次小写入（``core.UserPoke`` 表）。
    用法上，凡是改变归属的地方都戳一下当事人，包括他自己的那次调用（加入军团之后戳自己）：
    ``on_poke`` 可能和这条连接上的调用交错改 ``user_data``，最后一次戳之后至少再跑一次，结果才是对的。

    Examples
    --------
    >>> @hetu.define_system(namespace="ssw", components=(Member,), permission=hetu.Permission.USER)
    ... async def kick_member(ctx: hetu.SystemContext, user_id: int):
    ...     row = await ctx.repo[Member].get(owner=user_id)
    ...     row.legion = 0
    ...     await ctx.repo[Member].update(row)
    ...     await ctx.session_commit()
    ...     await hetu.poke(ctx, user_id)
    """
    if _in_transaction(ctx):
        raise RuntimeError(
            _("hetu.poke 要在事务外调用：先 await ctx.session_commit() 提交，再戳")
        )
    systems = ctx.systems
    try:
        systems.call_check(POKE_SYSTEM)
    except ValueError:
        return  # 应用没定义 on_poke：连接都没订，不用写
    targets = sorted({int(user_id) for user_id in user_ids} - {0})
    if not targets:
        return
    table = systems.tbl_mgr.get_table(UserPoke)
    assert table, _("未初始化ComponentTableManager，无法使用UserPoke组件")
    try:
        async for attempt in table.session().retry(POKE_ATTEMPTS):
            async with attempt as session:
                repo = session.using(UserPoke)
                for user_id in targets:
                    async with repo.upsert(id=user_id) as row:
                        row.count += 1
    except RuntimeError as e:
        # 提交时冲突、重试用尽：重试器把 RaceCondition 包成 RuntimeError。别的 RuntimeError 照抛
        if not isinstance(e.__cause__, RaceCondition):
            raise
        gave_up: Exception = e
    except RaceCondition as e:  # 最后一次的循环体里冲突，原样抛出
        gave_up = e
    else:
        return
    # 一直冲突（副本落后太多之类）：放弃这次戳，只记警告。戳是尽力而为的，调用方的数据已经提交，不能因此让它失败；
    # 更不能把 RaceCondition 抛出去：SystemCaller 会当成这个 System 的冲突，把已经提交了的 System 整个重跑一遍
    logger.warning(
        _(
            "⚠️ [📞Poke] 戳用户 {users} 时写信号行一直冲突，试了 {attempts} 次，放弃，这次戳丢了：{err}"
        ).format(users=targets, attempts=POKE_ATTEMPTS, err=gave_up)
    )
