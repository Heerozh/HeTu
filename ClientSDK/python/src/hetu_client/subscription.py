"""
订阅：共享核心 + 句柄，对齐 C# SDK 的 ``Subscription.cs``。

同一连接上的同一个服务端订阅（按服务端回复的 sub_id）只有一个核心，核心持有本地数据；每次 watch 返回一个新
句柄，最后一个句柄放掉时才退订。服务端对同一连接上的重复订阅不计数、一次 unsub 就撤，所以计数只能在客户端做。

Subscriptions: one shared core per server subscription, one handle per watch call.
"""

from __future__ import annotations

import asyncio
import logging
import math
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any

from .errors import ConnectionClosed

if TYPE_CHECKING:
    from .client import HeTuClient

logger = logging.getLogger("hetu_client")

Row = dict[str, Any]


# ---------------------------------------------------------------- 本地校验与查询键


def check_limit(limit: Any) -> int:
    """range 的 limit 必须是 ≥ 1 的 int（bool 不算）：类型不对抛 TypeError、小于 1 抛 ValueError（不然服务端以 4002 断开）。上限由服务端判"""
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise TypeError(f"limit 必须是 int，不能是 {limit!r}")
    if limit < 1:
        raise ValueError(f"limit 至少为 1，不能是 {limit!r}")
    return limit


# 分组值里的数要放得进 64 位整数（int64、uint64 都收，同 C#）：下限含、上限不含
_INT_MIN = -(2**63)
_INT_END = 2**64


def copy_group(group: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """
    复合索引的分组值，规则同 C# 的 CopyGroup：

    - 键是 str，不能是空串、不能含 ``=``（不可能是列名）；
    - 值是 int / bool、整数值的 float（都要放得进 64 位整数）、str、bytes（bytearray / memoryview 拷成 bytes）。

    类型不对抛 TypeError、值不对抛 ValueError：分组值不合法服务端以 4002 断开。None 和空字典都返回 None；返回
    按键排好的拷贝，调用方事后改字典不影响已经发出去的订阅。值原样发，不换类型。
    """
    if not group:
        return None
    for key in group:
        if not isinstance(key, str):
            raise TypeError(f"group 的键必须是 str：{key!r}")
        if not key or "=" in key:
            raise ValueError(f"group 的键不能是空串、不能含 =：{key!r}")
    out: dict[str, Any] = {}
    for key in sorted(group):
        value = group[key]
        if isinstance(value, float):
            if not (math.isfinite(value) and value.is_integer()):
                raise ValueError(f"group 的浮点值必须是整数值：{key}={value!r}")
            _check_int_range(key, value)
        elif isinstance(value, int):  # 含 bool
            _check_int_range(key, value)
        elif isinstance(value, (bytes, bytearray, memoryview)):
            value = bytes(value)
        elif not isinstance(value, str):
            raise TypeError(f"group 的值类型不支持：{key}={value!r}")
        out[key] = value
    return out


def _check_int_range(key: str, value: float) -> None:
    if not _INT_MIN <= value < _INT_END:
        raise ValueError(f"group 的值放不进 64 位整数：{key}={value!r}")


def query_group(index: str, group: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """
    订阅的分组值：``copy_group`` 之外再查一条，``id`` 不是复合索引，带分组值的按 id 订阅服务端以 4002 断开（同
    C#）。空分组就是没有分组
    """
    copied = copy_group(group)
    if copied and index == "id":
        raise ValueError("按 id 订阅不能给分组值：id 不是复合索引")
    return copied


def _tag(value: Any) -> tuple[str, Any]:
    """
    查询键里的一个值：带上类型，不同类型的值不会撞成同一个键（只要求单射）。数不分类型：True 与 1、3 与 3.0、
    -0.0 与 0 是同一个键，服务端把它们当成同一个值（同 C#），只是少发一次订阅
    """
    if isinstance(value, int) or (isinstance(value, float) and value.is_integer()):
        return "num", int(value)
    return type(value).__name__, value


def _group_tag(group: Mapping[str, Any] | None) -> tuple:
    return () if not group else tuple((k, _tag(v)) for k, v in group.items())


def row_key(component: str, index: str, value: Any, group) -> tuple:
    return "get", component, index, _tag(value), _group_tag(group)


def range_key(component, index, left, right, limit, desc, group) -> tuple:
    return (
        "range", component, index, _tag(left), _tag(right), limit, bool(desc),
        _group_tag(group),
    )  # fmt: skip


def table_key(component: str) -> tuple:
    return "table", component


# ---------------------------------------------------------------- 核心


class _Core:
    """一个服务端订阅：本地数据、句柄列表、变化通知。"""

    def __init__(self, client: HeTuClient, component: str, sub_id: str) -> None:
        self.client = client
        self.component = component
        self.sub_id = sub_id
        self.handles: list[_Handle] = []
        self.closed = False  # 连接断了，或者最后一个句柄放掉了
        self._changed = asyncio.get_running_loop().create_future()

    # 句柄管理
    def attach(self) -> _Handle:
        raise NotImplementedError

    def detach(self, handle: _Handle) -> None:
        if handle in self.handles:
            self.handles.remove(handle)
        if not self.handles and not self.closed:
            self.closed = True
            self._notify()
            self.client._subs.release(self)

    # 变化通知（wait_for 用）
    def _notify(self) -> None:
        fut, self._changed = self._changed, asyncio.get_running_loop().create_future()
        if not fut.done():
            fut.set_result(None)

    async def changed(self) -> None:
        await asyncio.shield(self._changed)

    def close(self) -> None:
        """连接断了：停止更新，句柄留着最后的数据"""
        if not self.closed:
            self.closed = True
            self._notify()

    def apply(self, updates: Mapping[int, Row | None]) -> None:
        raise NotImplementedError

    def _fire(self, attr: str, *args: Any) -> None:
        for handle in list(self.handles):
            for cb in list(getattr(handle, attr)):
                try:
                    cb(handle, *args)
                except Exception:  # 回调出错不影响别的句柄和后续推送
                    logger.exception("[hetu_client] %s 回调出错：%s", attr, self.sub_id)


class RowCore(_Core):
    def __init__(self, client, component, sub_id, row: Row) -> None:
        super().__init__(client, component, sub_id)
        self.data: Row | None = row
        self.row_id = int(row["id"])

    def attach(self) -> RowSubscription:
        handle = RowSubscription(self)
        self.handles.append(handle)
        return handle

    def apply(self, updates: Mapping[int, Row | None]) -> None:
        if self.closed:
            return
        for row in updates.values():
            if row is None:
                if self.data is None:
                    continue
                self._fire("_on_delete")  # 回调里还能读到删除前的 data
                self.data = None
            else:
                self.data = row
                self._fire("_on_update")
        self._notify()


class IndexCore(_Core):
    def __init__(self, client, component, sub_id, rows: list[Row]) -> None:
        super().__init__(client, component, sub_id)
        self.rows: dict[int, Row] = {int(r["id"]): r for r in rows}

    def attach(self) -> IndexSubscription:
        handle = IndexSubscription(self)
        self.handles.append(handle)
        return handle

    def apply(self, updates: Mapping[int, Row | None]) -> None:
        if self.closed:
            return
        for row_id, row in updates.items():
            row_id = int(row_id)
            if row is None:
                if row_id not in self.rows:
                    continue
                self._fire("_on_delete", row_id)  # 回调里还能读到删除前的行
                del self.rows[row_id]
            elif row_id in self.rows:
                self.rows[row_id] = row
                self._fire("_on_update", row_id, row)
            else:
                self.rows[row_id] = row
                self._fire("_on_insert", row_id, row)
        self._notify()


# ---------------------------------------------------------------- 句柄


class _Handle:
    def __init__(self, core: _Core) -> None:
        self._core = core
        self.disposed = False

    @property
    def sub_id(self) -> str:
        return self._core.sub_id

    @property
    def component(self) -> str:
        return self._core.component

    @property
    def closed(self) -> bool:
        """放掉了，或者连接断了：不再更新"""
        return self.disposed or self._core.closed

    def dispose(self) -> None:
        """
        放掉这个句柄；同一订阅的最后一个句柄放掉时退订。可以重复调用。

        Release this handle; the subscription is dropped with its last handle.
        """
        if not self.disposed:
            self.disposed = True
            self._core.detach(self)

    def __enter__(self):
        return self

    def __exit__(self, *exc: object) -> None:
        self.dispose()

    @staticmethod
    def _register(callbacks: list, cb: Callable) -> Callable[[], None]:
        callbacks.append(cb)

        def remove() -> None:
            if cb in callbacks:
                callbacks.remove(cb)

        return remove

    def _view(self) -> Any:
        raise NotImplementedError

    async def wait_for(
        self, predicate: Callable[[Any], bool], timeout: float | None = None
    ) -> None:
        """
        调用时和之后每次本地数据变化时检查一次 ``predicate(数据)``，成立就返回；超时抛 ``TimeoutError``，
        连接断了抛 ``ConnectionClosed``。

        Wait until ``predicate(data)`` holds, checking now and after every change.
        """
        async with asyncio.timeout(timeout):
            while not predicate(self._view()):
                if self._core.closed:
                    client = self._core.client
                    raise ConnectionClosed(client.close_code, client.close_reason)
                await self._core.changed()


class RowSubscription(_Handle):
    """
    行订阅的句柄：``data`` 是这一行（删了是 None），``row_id`` 是这一行的 id。

    Handle of a row subscription.
    """

    _core: RowCore

    def __init__(self, core: RowCore) -> None:
        super().__init__(core)
        self._on_update: list[Callable] = []
        self._on_delete: list[Callable] = []

    @property
    def data(self) -> Row | None:
        return self._core.data

    @property
    def row_id(self) -> int:
        return self._core.row_id

    def on_update(self, cb: Callable[[RowSubscription], None]) -> Callable[[], None]:
        """行变了（含新值）时调 ``cb(句柄)``。返回取消函数。"""
        return self._register(self._on_update, cb)

    def on_delete(self, cb: Callable[[RowSubscription], None]) -> Callable[[], None]:
        """行删了时调 ``cb(句柄)``，回调里 ``data`` 还是删除前的值。返回取消函数。"""
        return self._register(self._on_delete, cb)

    def _view(self) -> Row | None:
        return self._core.data


class IndexSubscription(_Handle):
    """
    范围订阅、整表订阅的句柄：``rows`` 是 {行 id: 行}。

    Handle of a range or table subscription.
    """

    _core: IndexCore

    def __init__(self, core: IndexCore) -> None:
        super().__init__(core)
        self._on_insert: list[Callable] = []
        self._on_update: list[Callable] = []
        self._on_delete: list[Callable] = []

    @property
    def rows(self) -> dict[int, Row]:
        return self._core.rows

    def on_insert(
        self, cb: Callable[[IndexSubscription, int, Row], None]
    ) -> Callable[[], None]:
        """有行进入（新建或移入范围）时调 ``cb(句柄, 行 id, 行)``。返回取消函数。"""
        return self._register(self._on_insert, cb)

    def on_update(
        self, cb: Callable[[IndexSubscription, int, Row], None]
    ) -> Callable[[], None]:
        """已有的行变了时调 ``cb(句柄, 行 id, 行)``。返回取消函数。"""
        return self._register(self._on_update, cb)

    def on_delete(
        self, cb: Callable[[IndexSubscription, int], None]
    ) -> Callable[[], None]:
        """有行删除或移出范围时调 ``cb(句柄, 行 id)``，回调里 ``rows`` 还有这一行。返回取消函数。"""
        return self._register(self._on_delete, cb)

    def _view(self) -> dict[int, Row]:
        return self._core.rows


# ---------------------------------------------------------------- 订阅表


class SubscriptionTable:
    """
    一条连接的订阅表：sub_id → 核心、客户端查询键 → sub_id 的别名、在途的 sub 数、待发的退订。

    退订的规矩：有 sub 在途时不发 unsub（不按 id 的 watch_row 可能正落在要撤的订阅上），等在途的全部回来，
    再看这个 sub_id 有没有被新的核心登记：有就丢掉这次退订，没有才发。检查放在真正发送的那一刻（发送锁
    里），之前的任何时刻判断都可能被之后发出的 sub 推翻。
    """

    def __init__(self, client: HeTuClient) -> None:
        self._client = client
        self.cores: dict[str, _Core] = {}
        self.aliases: dict[tuple, str] = {}
        self.in_flight = 0
        self._unsubs: dict[str, str] = {}  # 待发的退订：sub_id → 组件名
        self._flushing = False

    def lookup(self, key: tuple) -> _Core | None:
        sub_id = self.aliases.get(key)
        core = self.cores.get(sub_id) if sub_id is not None else None
        if core is None or core.closed:
            return None
        return core

    def on_reply(self, key: tuple, kind: str, component: str, msg: list, wanted: bool):
        """
        sub 的回复（读循环里同步调用）。登记在这里做：之后的推送紧跟着就可能到。``wanted`` 为假是等的一方
        已经超时或取消：不建句柄，没人用的服务端订阅退订掉。返回句柄或 None。
        """
        sub_id, data = msg[1], msg[2]
        if sub_id is None:
            return None
        core = self.cores.get(sub_id)
        if core is None or core.closed:
            if not wanted:
                # 服务端为这次请求建了订阅，却没人要：退订
                self.unsubscribe_soon(sub_id, component)
                return None
            if kind == "row":
                core = RowCore(self._client, component, sub_id, data)
            else:
                core = IndexCore(self._client, component, sub_id, data)
            self.cores[sub_id] = core
            # 同一个 sub_id 又登记上了：之前排着的退订作废
            self._unsubs.pop(sub_id, None)
        self.aliases[key] = sub_id
        return core.attach() if wanted else None

    def release(self, core: _Core) -> None:
        """核心的最后一个句柄放掉了：撤登记、退订（只在这个 sub_id 登记的还是它时）"""
        if self.cores.get(core.sub_id) is not core:
            return
        del self.cores[core.sub_id]
        for key in [k for k, v in self.aliases.items() if v == core.sub_id]:
            del self.aliases[key]
        self.unsubscribe_soon(core.sub_id, core.component)

    def unsubscribe_soon(self, sub_id: str, component: str) -> None:
        if self._client.closed:
            return
        self._unsubs[sub_id] = component
        self._schedule_flush()

    def sub_settled(self) -> None:
        """一个 sub 回来了（或者等它的连接断了）：没有在途的了就发排着的退订"""
        self.in_flight -= 1
        if self.in_flight == 0 and self._unsubs:
            self._schedule_flush()

    def _schedule_flush(self) -> None:
        if not self._flushing:
            self._flushing = True
            asyncio.get_running_loop().create_task(self._flush())

    async def _flush(self) -> None:
        try:
            await self._client._send_unsubs(self)
        finally:
            self._flushing = False
        # 发送期间又排进来的退订：没有在途的 sub 就接着发（有在途的等 sub_settled 再叫）
        if self._unsubs and self.in_flight == 0 and not self._client.closed:
            self._schedule_flush()

    def take_unsubs(self) -> list[tuple[str, str]]:
        """在发送锁里调：没有在途的 sub 时取走该发的退订（被重新登记的丢掉）"""
        if self.in_flight > 0:
            return []
        out = [(s, c) for s, c in self._unsubs.items() if s not in self.cores]
        self._unsubs.clear()
        return out

    def on_update(self, sub_id: str, updates: Mapping[int, Row | None]) -> _Core | None:
        core = self.cores.get(sub_id)
        if core is not None:
            core.apply(updates)
        return core

    def close_all(self) -> None:
        for core in self.cores.values():
            core.close()
        self._unsubs.clear()
        self.in_flight = 0
