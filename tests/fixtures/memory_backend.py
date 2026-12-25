"""
内存里的后端：和 SQLite 后端一样模拟 Redis 的数据模型、跑同一份提交脚本（`sqlite/commit.py`），
但没有 I/O、没有线程。给差分测试用：一个事务几毫秒，同一串操作做两遍时，读到的数据、协程的交错
都一样。
"""

import asyncio
import contextlib
from bisect import bisect_left, bisect_right, insort
from collections.abc import Awaitable, Callable, Sequence
from typing import Any, override

from hetu.data.backend import RowFormat, Session, SessionRepository, TableReference
from hetu.data.backend.base import parse_redis_int_
from hetu.data.backend.redis_model import RedisModelClient
from hetu.data.backend.sqlite.commit import run_commit


class MemoryStore:
    """`run_commit` 用到的那部分 `SQLiteStore`"""

    def __init__(self) -> None:
        self.hashes: dict[str, dict[str, bytes]] = {}
        self.zsets: dict[str, list[bytes]] = {}
        self.kv: dict[str, bytes] = {}

    def write_txn(self) -> contextlib.AbstractContextManager:
        return contextlib.nullcontext()

    def hget(self, key: str, field: str) -> bytes | None:
        return self.hashes.get(key, {}).get(field)

    def hgetall(self, key: str) -> dict[bytes, bytes]:
        return {k.encode(): v for k, v in self.hashes.get(key, {}).items()}

    def exists(self, key: str) -> bool:
        return key in self.hashes

    def hset(self, key: str, mapping: dict[str, bytes]) -> None:
        self.hashes.setdefault(key, {}).update(mapping)

    def delete_row(self, key: str) -> bool:
        return self.hashes.pop(key, None) is not None

    def _span(self, key: str, lo: bytes, hi: bytes) -> list[bytes]:
        assert lo[:1] == hi[:1] == b"["
        members = self.zsets.get(key, [])
        return members[bisect_left(members, lo[1:]) : bisect_right(members, hi[1:])]

    def zrange_bylex(
        self,
        key: str,
        start: bytes,
        end: bytes,
        desc: bool = False,
        offset: int = 0,
        num: int = -1,
    ) -> list[bytes]:
        found = self._span(key, *((end, start) if desc else (start, end)))
        if desc:
            found.reverse()
        return found[offset:] if num < 0 else found[offset : offset + num]

    def zlexcount(self, key: str, lo: bytes, hi: bytes) -> int:
        return len(self._span(key, lo, hi))

    def zadd(self, key: str, member: bytes) -> bool:
        members = self.zsets.setdefault(key, [])
        at = bisect_left(members, member)
        if at < len(members) and members[at] == member:
            return False
        insort(members, member)
        return True

    def zrem(self, key: str, member: bytes) -> bool:
        members = self.zsets.get(key, [])
        at = bisect_left(members, member)
        if at == len(members) or members[at] != member:
            return False
        del members[at]
        return True

    def kv_get_int(self, key: str) -> int | None:
        raw = self.kv.get(key)
        return 0 if raw is None else parse_redis_int_(raw)

    def kv_set(self, key: str, value: bytes) -> None:
        self.kv[key] = value

    def notify_insert(self, items: Any, now: float) -> None:
        """通知不管"""


class MemoryClient(RedisModelClient):
    """
    在 `store` 上读写的后端客户端。每次读先让出 `pauses()` 次事件循环，再调 `before_read`：
    前者造出几个协程交错的次序，后者用来在两次读之间插进别的事务的写入。
    """

    def __init__(self, store: MemoryStore) -> None:
        super().__init__("memory", False)
        self.store = store
        self.payloads: list[bytes] = []
        self.pauses: Callable[[], int] = lambda: 0
        self.before_read: Callable[[], None] = lambda: None

    async def _read(self, fn: Callable[..., Any], *args: Any) -> Any:
        for _ in range(self.pauses()):
            await asyncio.sleep(0)
        self.before_read()
        return fn(*args)

    @override
    async def get(  # type: ignore[override]
        self, table_ref: TableReference, row_id: int, row_format=RowFormat.STRUCT
    ):
        row = await self._read(self.store.hgetall, self.row_key(table_ref, row_id))
        return self.row_decode_(table_ref.comp_cls, row, row_format) if row else None

    @override
    async def hgetall_many_(
        self, table_ref: TableReference, row_ids: Sequence[int]
    ) -> list[dict[bytes, bytes]]:
        keys = [self.row_key(table_ref, row_id) for row_id in row_ids]
        return await self._read(lambda: [self.store.hgetall(key) for key in keys])

    @override
    def zrange_bylex_(
        self, idx_key: str, b_left: bytes, b_right: bytes, desc: bool, limit: int
    ) -> Awaitable[list[bytes]]:
        return self._read(
            self.store.zrange_bylex, idx_key, b_left, b_right, desc, 0, limit
        )

    @override
    def zlexcount_(self, idx_key: str, lo: bytes, hi: bytes) -> Awaitable[int]:
        return self._read(self.store.zlexcount, idx_key, lo, hi)

    @override
    async def commit_script_(self, keys: list[str], args: list[bytes]) -> bytes | list:
        self.payloads.append(args[0])
        return run_commit(self.store, args[0])  # type: ignore[arg-type]


class MemoryBackend:
    """`Session` 用到的那部分 `Backend`"""

    def __init__(self, store: MemoryStore) -> None:
        self.master = self.master_or_servant = MemoryClient(store)

    def repository_cls_(self) -> type[SessionRepository]:
        return SessionRepository

    def session(self, instance: str, cluster_id: int) -> Session:
        return Session(self, instance, cluster_id)  # type: ignore[arg-type]
