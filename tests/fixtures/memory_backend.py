"""
内存里的后端：和 SQLite 后端一样模拟 Redis 的数据模型、跑同一份提交脚本（`sqlite/commit.py`），但没有 I/O、没有线程，不用
Docker，一个事务几毫秒。给事务的随机测试用。

每次读库、提交都按 Redis 上同样的命令记进 `RedisTap` 的 log，前后也能插进别的事，和从网络上拦一样。
"""

import asyncio
import contextlib
import itertools
from bisect import bisect_left, bisect_right, insort
from collections.abc import Awaitable, Callable, Sequence
from typing import Any, override

from fixtures.redis_tap import Command, RedisTap

from hetu.data.backend import Backend, BackendClient, RowFormat, TableReference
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
    """在 `store` 上读写的后端客户端，扮演 node 这个节点"""

    def __init__(self, store: MemoryStore, tap: RedisTap, node: str) -> None:
        super().__init__("memory", False)
        self.store = store
        self.tap = tap
        self.node = node
        self.trips = itertools.count(1)

    async def _trip(self, *requests: tuple[tuple, Callable[[], Any]]) -> list[Any]:
        """一次往返：(命令, 怎么执行) 一条条发过去，回复一起回来"""
        trip = next(self.trips)
        commands = []
        for args, _execute in requests:
            raw = [arg if isinstance(arg, bytes) else str(arg).encode() for arg in args]
            commands.append(Command(self.node, 0, trip, raw))
        self.tap.log += commands
        await asyncio.sleep(0)
        replies = []
        for command, (_args, execute) in zip(commands, requests):
            await self.tap.run_hooks("before", command)
            replies.append(execute())
        for command in commands:
            await self.tap.run_hooks("after", command)
        return replies

    @override
    async def get(  # type: ignore[override]
        self, table_ref: TableReference, row_id: int, row_format=RowFormat.STRUCT
    ):
        (row,) = await self.hgetall_many_(table_ref, (row_id,))
        return self.row_decode_(table_ref.comp_cls, row, row_format) if row else None

    @override
    async def hgetall_many_(
        self, table_ref: TableReference, row_ids: Sequence[int]
    ) -> list[dict[bytes, bytes]]:
        keys = [self.row_key(table_ref, row_id) for row_id in row_ids]
        return await self._trip(
            *(
                (("HGETALL", key), lambda key=key: self.store.hgetall(key))
                for key in keys
            )
        )

    @override
    def zrange_bylex_(
        self, idx_key: str, b_left: bytes, b_right: bytes, desc: bool, limit: int
    ) -> Awaitable[list[bytes]]:
        by = ("BYLEX", "REV") if desc else ("BYLEX",)
        command = ("ZRANGE", idx_key, b_left, b_right, *by, "LIMIT", 0, limit)
        read = self.store.zrange_bylex
        return self._one(
            command, lambda: read(idx_key, b_left, b_right, desc, 0, limit)
        )

    @override
    def zlexcount_(self, idx_key: str, lo: bytes, hi: bytes) -> Awaitable[int]:
        command = ("ZLEXCOUNT", idx_key, lo, hi)
        return self._one(command, lambda: self.store.zlexcount(idx_key, lo, hi))

    @override
    def commit_script_(self, keys: list[str], args: list[bytes]) -> Awaitable[Any]:
        command = ("EVALSHA", "sha", len(keys), *keys, *args)
        return self._one(command, lambda: run_commit(self.store, args[0]))  # type: ignore[arg-type]

    async def _one(self, command: tuple, execute: Callable[[], Any]) -> Any:
        (reply,) = await self._trip((command, execute))
        return reply


class MemoryBackend(Backend):
    """读写都在内存里的后端。读都走副本，副本看到的就是 master 的数据"""

    def __init__(self, store: MemoryStore, tap: RedisTap | None = None) -> None:
        # 不调 Backend.__init__：它按配置去连数据库
        tap = tap or RedisTap()
        self._master = MemoryClient(store, tap, "master")
        self._servants = [MemoryClient(store, tap, "servant")]
        self._all_clients = [self._master, *self._servants]

    @property
    def master_or_servant(self) -> BackendClient:
        return self._servants[0]  # 不随机选，免得占用用例播了种的随机数
