# C++ 内核（native/src）给 Python 用的接口。经 hetu/native.py 的 core 用，不要直接 import。
#
# 只写签名和一句话说明，为什么这样做见对应的 .cpp / .hpp。

import asyncio
import socket
from collections.abc import Awaitable, Buffer, Callable, Iterable
from types import TracebackType
from typing import Any

import numpy as np

from hetu.data.backend.idmap import RangeObservation, RowState
from hetu.data.backend.session import Session
from hetu.data.backend.table import TableReference
from hetu.data.component import BaseComponent

API_VERSION: int

type _SortKey = tuple[bytes, int]  # (索引 member, 行 id)
type _DirtyRows = dict[
    TableReference,
    tuple[
        list[dict[str, str | bytes]],  # insert 的行
        tuple[
            list[dict[str, str | bytes]], list[dict[str, str | bytes]]
        ],  # update 的原值、改了的字段
        list[dict[str, str | bytes]],  # delete 的行
    ],
]
type _ReadVersions = dict[TableReference, dict[int, str]]

# 下面返回 Awaitable 的，返回的都是内核自己的可等待对象，用起来就是协程：有 send / throw / close，能交给 create_task

# ---------------- 组件、行（schema.cpp、codec.cpp、records.cpp） ----------------

class Schema:
    """组件定义在 C++ 侧的样子，经 `rows.schema_of` 取"""

    def __init__(self, comp_cls: type[BaseComponent]) -> None: ...
    def to_dict(self, row: np.record) -> dict[str, Any]: ...
    def decode_rows(self, rows: Iterable[dict[bytes, bytes]]) -> np.recarray: ...
    def index_values(self, index_name: str, rows: np.ndarray) -> list[bytes]: ...
    def row_to_db(self, row: np.record) -> dict[str, str | bytes]:
        """insert 时写进库里的样子"""
    def changes_to_db(self, new: np.record, old: np.record) -> dict[str, str | bytes]:
        """update 时写进库里的样子：只有值变了的字段"""

def record_type(name: str, dtype: np.dtype, metaclass: type[type]) -> type[np.record]:
    """给一个组件造它自己的 np.record 子类"""

finalize_rows: Any  # RowArray.__array_finalize__

def normalize_query(
    schema: Schema, index_name: str, group: tuple, left: Any, right: Any, point: bool
) -> tuple[bytes, bytes, bool, bytes | None, bytes] | None:
    """查询条件 → (lo, hi, 是不是空区间, 点查的值段, 行)，不收的写法是 None。只给测试用"""

# ---------------- 事务缓存（session.cpp、session_object.cpp、commit.cpp） ----------------

class LocalRows:
    """{行 id: 索引 member | None}，只能看个数、整个比较"""

    def __len__(self) -> int: ...

class LocalIndex:
    """本事务在一个索引上的改动"""

    @property
    def placed(self) -> LocalRows: ...
    @property
    def moved(self) -> LocalRows: ...
    @property
    def placed_keys(self) -> list[_SortKey]: ...
    @property
    def moved_keys(self) -> list[bytes]: ...
    def gone(self, row_id: int, /) -> bool: ...
    def placed_between(self, lo: bytes, hi: bytes, /) -> list[_SortKey]: ...
    def moved_between(self, lo: bytes, hi: bytes, /) -> int: ...

class SessionCore:
    """一个事务的缓存：读过、写过的行，读空过的值，读过的区间。`Session.idmap` 就是它"""

    def __init__(self) -> None: ...
    @property
    def is_dirty(self) -> bool: ...
    def build_commit(
        self,
    ) -> tuple[list[str], bytes, list[tuple[type[BaseComponent], list[int]]]] | None:
        """提交脚本的输入 (keys, 打包好的 payload, 要发号的行)，没有放过行时是 None"""
    def get_dirty_rows(self) -> _DirtyRows: ...
    def get_clean_rows(self) -> _ReadVersions: ...
    def first_reference(self) -> TableReference | None: ...

    # 行
    def add_clean(
        self, ref: TableReference, rows: np.record | np.ndarray, /
    ) -> None: ...
    def add_insert(self, ref: TableReference, row: np.record, /) -> None: ...
    def update(self, ref: TableReference, row: np.record, /) -> None: ...
    def mark_deleted(self, ref: TableReference, row_id: int, /) -> None: ...
    def get(
        self, ref: TableReference, row_id: int, /
    ) -> tuple[np.record, RowState] | tuple[None, None]: ...
    def db_row(self, ref: TableReference, row_id: int, /) -> np.record | None:
        """读到时的原样，本事务 insert 的没有"""
    def row_state(self, ref: TableReference, row_id: int, /) -> RowState | None: ...
    def filter(self, ref: TableReference, /, **conditions: Any) -> np.recarray: ...
    def unique_conflict(
        self, ref: TableReference, row: np.record, old: np.record | None, /
    ) -> str | None:
        """本事务里有没有别的行占着 row 的某个 unique 值。给了 old 就只查改动影响到的索引。主键不查"""
    def local_index(
        self, ref: TableReference, index_name: str, /
    ) -> LocalIndex | None: ...

    # 读空过的值
    def mark_absent(
        self,
        ref: TableReference,
        index_name: str,
        value: Any,
        seen: RangeObservation | None = None,
        /,
    ) -> None: ...
    def mark_absent_id(self, ref: TableReference, row_id: int, /) -> None: ...
    def observed_absent(
        self, ref: TableReference, index_name: str, value: Any, /
    ) -> bool: ...
    def absent_observation(
        self, ref: TableReference, index_name: str, value: Any, /
    ) -> RangeObservation | None: ...
    def absent_ids_to_check(self) -> dict[TableReference, list[int]]: ...
    def get_absent_unique_fields(self) -> dict[TableReference, dict[int, set[str]]]: ...

    # 读过的区间
    def add_range_observation(
        self, ref: TableReference, seen: RangeObservation, /
    ) -> None: ...
    def range_observations(self) -> dict[TableReference, list[RangeObservation]]: ...
    def range_observations_to_check(
        self,
    ) -> dict[TableReference, list[RangeObservation]]: ...

# ---------------- ctx.repo（repo.cpp） ----------------

class Repo:
    """`SessionRepository` 的基类，公开的方法和文档见那里"""

    _session: Session
    ref: TableReference
    def get(self, *args: Any, **kwargs: Any) -> Awaitable[np.record | None]: ...
    def get_by_id(self, row_id: Any) -> Awaitable[np.record | None]: ...
    def range(self, *args: Any, **kwargs: Any) -> Awaitable[np.recarray]: ...
    def count(self, *args: Any, **kwargs: Any) -> Awaitable[int]: ...
    def insert(self, row: np.record) -> Awaitable[None]: ...
    def update(self, row: np.record) -> Awaitable[None]: ...
    def upsert(self, **kwargs: Any) -> Upsert: ...
    def delete(self, row_id: int) -> None: ...

    # 条件已经由 SessionRepository._keys 换算好的
    def get_at_(
        self,
        index_name: str,
        lo: bytes,
        hi: bytes,
        probe: np.record,
        is_point: bool,
        /,
    ) -> Awaitable[np.record | None]: ...
    def range_at_(
        self,
        index_name: str,
        lo: bytes,
        hi: bytes,
        probe: np.record,
        is_point: bool,
        limit: int,
        desc: bool,
        phantom_check: bool,
        /,
    ) -> Awaitable[np.recarray]: ...
    def count_at_(
        self,
        index_name: str,
        lo: bytes,
        hi: bytes,
        probe: np.record,
        is_point: bool,
        phantom_check: bool,
        /,
    ) -> Awaitable[int]: ...
    def upsert_at_(
        self,
        index_name: str,
        lo: bytes,
        hi: bytes,
        probe: np.record,
        is_point: bool,
        anchor: Any,
        /,
    ) -> Upsert: ...

class Upsert:
    """`SessionRepository.upsert` 返回的上下文管理器：进入时查，离开时插入或者更新"""

    @property
    def repo(self) -> Repo: ...
    @property
    def insert(self) -> bool | None:
        """是新建的行吗，进入之前是 None"""
    @property
    def row_data(self) -> np.record | None:
        """交给用户改的那一行"""
    @property
    def clean_data(self) -> np.record | None:
        """查到时的原样，新建的是 None"""
    async def __aenter__(self) -> np.record: ...
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None: ...

# ---------------- Redis 收发（net.cpp、commands.cpp） ----------------

class Pool:
    """一个地址的连接池，建法见 redis/native.py 的 open_pool"""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        connect: Callable[[], Awaitable[socket.socket]],
        address: str,
        max_connections: int,
        pool_timeout: float | None,
        socket_timeout: float | None,
        wait_stats: Any,
        /,
    ) -> None: ...
    def execute(self, *command: Any) -> Awaitable[Any]: ...
    def run_script(
        self, sha: str, script: str | bytes, keys: list[str], args: list[bytes], /
    ) -> Awaitable[bytes | list]: ...
    def hgetall_many(
        self, prefix: str, row_ids: Iterable[int], per_round: int, /
    ) -> Awaitable[list[dict[bytes, bytes]]]: ...
    def get_row(
        self, schema: Schema, prefix: str, row_id: int, as_dict: bool, /
    ) -> Awaitable[Any]: ...
    def get_rows(
        self,
        schema: Schema,
        prefix: str,
        row_ids: Iterable[int],
        per_round: int,
        as_dict: bool,
        /,
    ) -> Awaitable[list[Any]]: ...
    def get_rows_array(
        self, schema: Schema, prefix: str, row_ids: Iterable[int], per_round: int, /
    ) -> Awaitable[tuple[np.recarray, list[int]]]: ...
    def counts(self) -> dict[str, int]:
        """空闲、在用、在排空、在连接、在排队的各有几个"""
    def close(self) -> None: ...

# ---------------- 连接的消息管道（pipeline.cpp） ----------------

class Codec:
    """一条连接的消息管道，经 `MessagePipeline.codec` 建"""

    def __init__(
        self, steps: Iterable[tuple[Any, ...]], max_decoded: int | None = None
    ) -> None:
        """steps 是各层的 `native_step_`；某一层解完超过 max_decoded 字节就抛 `DecodedTooLarge`"""
    def encode(self, message: Any, /) -> bytes:
        """编成要发的字节。压缩、加密都是按顺序的流，编出来的要马上发，中间不能再编别的"""
    def decode(self, data: bytes, /) -> Any: ...

# ---------------- WebSocket 连接（ws.cpp） ----------------

class WsConn:
    """
    一条 WebSocket 连接。收发、关闭的约定见 hetu/server/conn.py 的 `WsConnection`；`feed_data` / `feed_eof` 是
    aiohttp 调的，见 hetu/server/adapters/aiohttp_app.py
    """

    unsent_replies: int

    def __init__(
        self,
        transport: Any,
        protocol: Any,
        drain: Callable[[], Awaitable[None]],
        *,
        max_size: int | None = None,
        ping_interval: float | None = None,
        close_timeout: float = 2.0,
        abort_timeout: float = 10.0,
    ) -> None:
        """transport 是 None（升级途中断线了）的，一直是关着的"""
    @property
    def close_code(self) -> int | None: ...
    @property
    def closed(self) -> bool:
        """不能再发了：本端 fail 了，或者发现对端断开了"""
    def feed_data(self, data: Buffer, /) -> tuple[bool, bytes]: ...
    def feed_eof(self) -> None: ...
    def recv(self, timeout: float | None = None) -> Awaitable[str | bytes | None]: ...
    def start(self, codec: Codec, calls: tuple[Any, ...] | None = None, /) -> None:
        """calls 见 hetu/server/receiver.py 的 `direct_calls`"""
    def next_message(self) -> Awaitable[Any]: ...
    def send(self, data: str | bytes, /) -> Awaitable[None]: ...
    def drain(self) -> Awaitable[None]: ...
    def try_reply(self, message: Any, /) -> bool: ...
    def fail(self, code: int, reason: str, /) -> None: ...
    def stop_receiving(self) -> None:
        """关服排空：不再交出新消息，发送照常"""
    def wait_closed(self) -> Awaitable[None]:
        """等到 `closed`，已经是了就马上返回"""
    def protocol_error(self) -> Exception | None: ...
