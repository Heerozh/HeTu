"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from contextvars import ContextVar
from typing import TYPE_CHECKING

from ...i18n import _
from ...native import core
from .base import RaceCondition
from .idmap import IdentityMap

if TYPE_CHECKING:
    from hetu.data.component import BaseComponent

    from . import Backend, BackendClient, SessionRepository


type CommitFn = Callable[
    [IdentityMap], Awaitable[dict[type[BaseComponent], dict[int, int]]]
]
type CommitObserver = Callable[
    [Session, CommitFn], Awaitable[dict[type[BaseComponent], dict[int, int]]]
]

commit_observer: ContextVar[CommitObserver | None] = ContextVar(
    "hetu_commit_observer", default=None
)
"""
提交观察钩子：设置后，本上下文里每次有脏数据的 `Session.commit()` 都改为调用
``observer(session, commit_fn)``，由它决定是否 ``await commit_fn(session.idmap)`` 真正提交
（dry-run 不调）、是否抛异常拒绝（写保护），并可读 ``session.idmap.get_dirty_rows()`` 记账。
它的返回值就是 `Session.commit()` 的返回值（提交序号列发出的号）：真提交时要原样交回
``commit_fn`` 的返回值；返回 None 按没有号处理（空 dict），不让已经成功的提交在调用方那里出错。
只有 `hetu call` / `hetu shell` 在执行用户代码期间设置它；服务器从不设置，每次提交只多一次
``ContextVar.get()``。用 ContextVar 是为了只管到设置它的任务及其子任务：事先建好的后台任务
（如雪花号租约的续约、水位循环）复制的上下文里没有它。

Commit hook used by the CLI (dry-run / write protection / write-set capture / audit).
"""


def new_idmap_() -> IdentityMap:
    """内部方法：新事务的缓存。有 C++ 内核时是 `core.SessionCore`，方法和 `IdentityMap` 完全一样"""
    return IdentityMap() if core is None else core.SessionCore()


class Session(AbstractAsyncContextManager):
    """
    数据库事务类，用于缓存数据修改，并最终提交到数据库。

    Examples
    --------
    标准写法::
        async with backend.session() as session:
            repo = session.using(ComponentClass)
            # do something with repo
            ...
            # 离开时会自动提交数据

    重试体写法::

        async for attempt in backend.session().retry(3):
            async with attempt as session:
                repo = session.using(ComponentClass)
                # do something with repo
                ...

    """

    def __init__(self, backend: Backend, instance: str, cluster_id: int) -> None:
        self.instance_name = instance
        self.cluster_id = cluster_id
        self._backend = backend
        self._master = backend.master
        self._idmap = new_idmap_()
        self._entered = False
        self.only_master = False
        self.explicit_ids_only = False
        """
        为 True 时本 Session 不发雪花号：`insert` 的行 id 必须非零；`upsert` 只有锚定
        `id=<非零显式值>` 时允许新建，锚定其他 unique 字段未命中则抛 `LookupError`。
        供未初始化 `SnowflakeID` 的进程（headless client）使用，服务器与 Sandbox 保持 False。
        """

        # todo 要检测是否在session中又开了一个session，如果是，应该报错，毕竟嵌套session没意义
        #      或者只是在system中不允许开session，因为其他地方他开是明确的，能知道自己嵌套了
        #      或者允许嵌套，但是内部的必须加上lock防止重复运行。但这也意义不大，2者数据互通还是会很多问题

    def clean(self):
        """清除Session缓存的数据状态"""
        self._idmap = new_idmap_()
        self._entered = False

    def using(self, comp_cls: type[BaseComponent]) -> SessionRepository:
        return self._backend.repository_cls_()(self, comp_cls)

    @property
    def master(self) -> BackendClient:
        assert self._entered, "Session must be used in `async with` block"
        return self._master

    @property
    def master_or_servant(self) -> BackendClient:
        assert self._entered, "Session must be used in `async with` block"
        if self.only_master:
            return self._master
        else:
            return self._backend.master_or_servant

    @property
    def idmap(self) -> IdentityMap:
        assert self._entered, "Session must be used in `async with` block"
        return self._idmap

    @property
    def active(self) -> bool:
        """
        事务开着：已经进入（`async with` / `__aenter__`），还没提交或放弃。

        Whether the transaction is open: entered and not yet committed or discarded.
        """
        return self._entered

    async def commit(self) -> dict[type[BaseComponent], dict[int, int]]:
        """
        向数据库提交Session中的所有数据修改

        Returns
        -------
        dict[type[BaseComponent], dict[int, int]]
            The numbers this commit handed out to commit sequence columns
            (``commit_seq``): ``{component class: {row id: number}}``, keyed by the
            component class the repository was opened with (`using` / headless
            ``s[...]``; for a component a headless client declared by name, that is
            ``client.table(name).comp_cls``). Only rows this commit inserted into
            components with a commit sequence column are included; empty dict if
            there are none or nothing changed. The automatic commit on leaving
            ``async with`` gives no numbers, so call this explicitly to get them.

            这次提交里提交序号列（`commit_seq`）发出的号：``{组件类: {行 id: 号}}``，组件类是
            取 repo 时给的那个（`using` / headless 的 ``s[...]``；headless 按组件名声明的，是
            ``client.table(名字).comp_cls``）。只含这次 insert 的、带提交序号列的组件的行，没有
            这样的行（包括没有任何修改）时是空 dict。`async with` 退出时的自动提交不返回号，要拿号
            就显式调用它。

        Exceptions
        --------
        RaceCondition
            数据已被其他事务修改（版本不符）；或主键 / unique 冲突命中了本事务曾 `get`
            观察其不存在的值（基于过期快照）；或本事务 range 读过的区间变了，可重试
        UniqueViolation
            主键 / unique 值已被占用，且本事务从未观察其不存在：确定性冲突，不重试

        Examples
        --------
        >>> async with client.session(ChangeLog) as s:  # headless
        ...     row = ChangeLog.new_row(id_=-cmd_key)
        ...     row.owner = owner
        ...     await s[ChangeLog].insert(row)
        ...     seqs = await s.commit()  # 行里的 seq 仍是 0，号看返回值
        >>> seqs[ChangeLog][row.id]
        """
        # 如果数据库不具备写入通知功能，要在此手动往MQ推送数据变动消息。
        seqs: dict[type[BaseComponent], dict[int, int]] = {}
        if self._idmap.is_dirty:
            observer = commit_observer.get()
            if observer is None:
                seqs = await self._master.commit(self._idmap)
            else:
                # 观察者没交回 commit_fn 的返回值时按没有号处理：提交可能已经成功了，调用方
                # （比如 ctx.session_commit() 要对它取 items）不能因此出错
                seqs = await observer(self, self._master.commit) or {}
        self.clean()
        return seqs

    def discard(self) -> None:
        """放弃Session中的所有数据修改"""
        self.clean()

    async def __aenter__(self):
        self._entered = True
        return self

    async def __aexit__(self, exc_type, exc, tb):
        if exc_type is None:
            await self.commit()
        else:
            self.discard()

    def retry(self, count: int = 5) -> AsyncSessionRetryGenerator:
        """
        返回一个可重试的生成器，当提交数据时遇到RaceCondition异常会自动重试。

        Examples
        --------
        ::
            async for attempt in backend.session().retry(3):
                async with attempt as session:
                    repo = session.using(ComponentClass)
                    # do something with repo
                    ...

        Parameters
        ----------
        count : int
            最大重试次数，默认5次

        Returns
        -------
        一个可以sync for的生成器，每次迭代返回一个attempt对象，可以在async with中使用。
        """
        return AsyncSessionRetryGenerator(
            session=self, times=count, backoff=lambda attempt: (2**attempt) * 0.1
        )


class RetryAttempt(AbstractAsyncContextManager):
    def __init__(self, session, count: int, is_last: bool):
        self.session = session
        self.is_last = is_last
        self.count: int = count  # 记录重试次数，只有在retry中使用才会增加
        self.success = False  # 标记本次尝试是否成功提交

    async def __aenter__(self):
        # 可以在这里做一些清理或 begin 操作
        await self.session.__aenter__()
        return self.session

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        # 1. 如果 Body 内发生了 RaceCondition
        if exc_type and issubclass(exc_type, RaceCondition):
            self.session.discard()
            return not self.is_last  # 抑制异常，不让循环中断

        # 2. 如果 Body 正常，尝试 Commit
        if exc_type is None:
            try:
                await self.session.commit()
                self.success = True
            except RaceCondition as e:
                self.session.discard()
                if self.is_last:
                    raise RuntimeError(_("事务超过最大重试次数。")) from e
                return True  # 同样抑制异常，触发重试

        # 其他异常正常抛出
        return False


class AsyncSessionRetryGenerator:
    def __init__(
        self, *, session: Session, times: int, backoff: Callable[[int], float] | None
    ):
        if times <= 0:
            raise ValueError("times must be > 0")
        self._session = session
        self._times = times
        self._backoff = backoff

    def __aiter__(self) -> AsyncIterator[RetryAttempt]:
        return self._gen()

    async def _gen(self) -> AsyncIterator[RetryAttempt]:
        session = self._session

        for i in range(self._times):
            is_last = i == self._times - 1

            # 把本次 session 交给用户的循环体
            attempt = RetryAttempt(session, i + 1, is_last)
            yield attempt

            if attempt.success:
                return
            else:
                if self._backoff is not None:
                    delay = float(self._backoff(i))
                    if delay > 0:
                        await asyncio.sleep(delay)

        # 理论上走不到这；RetryAttempt最后一次不会抑制异常
        raise RuntimeError("Unreachable code in AsyncSessionRetryGenerator")
