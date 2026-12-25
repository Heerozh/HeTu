"""
`Session.using()` 给的 repo 和纯 Python 版逐步比对：同一串操作在两个互不相干的实例名（数据一样）上各做一遍。

- 对照组固定是纯 Python：`SessionRepository` + `IdentityMap` + redis-py 收发，它是标准答案；
- 被测的就是平时用的那个，有 C++ 内核时是内核版。没有内核时两边都是 Python 版，应该处处一样，能查出测试自己的错。

每一步都比返回值（类型、逐字节）、异常（类型、文案）、发给 Redis 的命令、事务缓存的状态；提交时比 payload、结果、提交之后
库里的内容。两边的后端都经过 RedisTap，命令是从网络上看到的。

`test_same_transactions` 的操作是随机的，种子固定。哪个种子失败了，用 `HETU_FUZZ_SEEDS=种子:种子+1` 重放；给大的范围就是长时间
的模糊测试。少见的写法、不合法的参数随机碰不全，由另外几条挨个试一遍。
"""

import asyncio
import itertools
import math
import os
import random
import re
import sys
from collections.abc import Callable, Iterator
from typing import Any

import msgpack
import numpy as np
import pytest
import redis.asyncio
from fixtures.redis_tap import Command, RedisTap
from fixtures.repo_impl import PythonSession, check_implementation, python_url
from numpy.lib.recfunctions import repack_fields

from hetu.common.snowflake_id import SnowflakeID
from hetu.data import BaseComponent, define_component, property_field
from hetu.data.backend import Backend, Session, TableReference, UniqueViolation
from hetu.data.backend.base import (
    index_member_,
    index_value_bytes_,
    literal_bound_,
    row_group_prefix_,
)
from hetu.data.backend.idmap import IdentityMap
from hetu.data.backend.redis_model import FIRST_VERSION_SPAN, RedisModelClient
from hetu.native import core

SnowflakeID().init(1, 0)


# ================================ 组件和取值 ================================


@define_component(namespace="pytest", force=True, table_sub=True)
class Unit(BaseComponent):
    """各种索引都有：唯一的、不唯一的、按组排序的、组内唯一的，整数、浮点、字符串列"""

    owner: np.int64 = property_field(0, index=True, point_sub=True)
    grade: np.int8 = property_field(0, index=True)
    score: np.float32 = property_field(0, index=True)
    code: bytes = property_field(b"", dtype="S3", index=True)
    key: np.int32 = property_field(0, unique=True)
    name: str = property_field("", dtype="<U3", unique=True)
    zone: np.int16 = property_field(0)
    kind: str = property_field("", dtype="<U2")
    slot: np.uint8 = property_field(0, unique=True, groupby="zone")
    rank: np.float64 = property_field(0, groupby=("kind", "zone"))
    note: np.int32 = property_field(0)


@define_component(namespace="pytest", force=True)
class Entry(BaseComponent):
    """带提交序号列的"""

    owner: np.int32 = property_field(0, index=True)
    seq: np.int64 = property_field(0, commit_seq=True, groupby="owner")
    uid: np.int64 = property_field(0, unique=True)
    note: np.int32 = property_field(0)


@define_component(namespace="pytest", force=True)
class Pair(BaseComponent):
    """两个复合索引用的列一样：给出 a 和 b 分不清是查哪个，upsert 也一样。b 的值会超出 int64"""

    a: np.int32 = property_field(0, groupby="b", unique=True)
    b: np.uint64 = property_field(0, groupby="a", unique=True)
    note: np.int32 = property_field(0)


@define_component(namespace="pytest", force=True)
class Rare(BaseComponent):
    """有一列是少见的类型，内核不自己转换"""

    owner: np.int32 = property_field(0, index=True)
    heat: np.float16 = property_field(0, index=True)
    uid: np.int64 = property_field(0, unique=True)
    note: np.int32 = property_field(0)


type Comp = type[BaseComponent]
type Op = tuple[Any, ...]
type Values = dict[str, Any]

# 每个组件唯一的列，除了 id
UNIQUE: dict[Comp, tuple[str, ...]] = {
    Unit: ("key", "name", "slot"),
    Entry: ("uid",),
    Pair: ("a", "b"),
    Rare: ("uid",),
}
IDS = (*range(1, 21), 0, -3, 2**63 - 1, -(2**63))
# 不唯一的列取值范围故意很小，好让不同的操作经常撞上同一个值；唯一的列要比行数多得多，不然插什么都冲突
POOL: dict[str, tuple] = {
    "owner": (0, 1, 2, 3, -1),
    "grade": (0, 1, 2, -128, 127),
    "score": (0.0, -0.0, 0.5, 1.5, -2.5, math.nan, math.inf),
    "code": (b"", b"a", b"ab", b"a\x00b", b"\xff", b"(a"),
    "zone": (0, 1, 2),
    "kind": ("", "a", "é"),
    "rank": (0.0, 1.0, 2.5, -1.0, -math.inf),
    "seq": (0, 1, 2, 3, 4),
    "note": (0, 1, 2),
    "a": (0, 1, 2),
    "b": (*range(24), 2**63 - 1, 2**63, 2**64 - 1),
    "heat": (0.0, 1.5, -2.25, math.nan),
    "key": tuple(range(120)),
    "uid": tuple(range(-60, 60)),
    "slot": tuple(range(24)),
    "name": (
        *("", "a", "ab", "abc", "中", "é中", "[a", "(a", "[", "a\x00b", "😀"),
        *map(str, range(10, 120)),
    ),
}


# ================================ 其中一份 ================================


def _plain(value: Any) -> Any:
    """换成能直接比的。行比类型和字节，NaN、-0.0 也分得清；带上 repr，对不上时才看得懂"""
    match value:
        case np.void():
            kind = type(value), value.dtype.names
            return *kind, value.tobytes(), repr(value.item())
        case np.ndarray():
            kind = type(value), value.dtype.type, value.dtype.names, value.shape
            return *kind, value.tobytes(), repr(value.tolist())
        case list():
            return [_plain(item) for item in value]
        case dict():
            return {key: _plain(item) for key, item in value.items()}
        case tuple():
            return value
        case _:
            return type(value), value


class Side:
    """
    两份里的一份：自己的实例名、后端、会话，和这个事务里读到过、之后拿来改的行。

    每种操作一个方法，名字和参数就是 `Script` 生成的那一串。
    """

    def __init__(self, tap: RedisTap, session: Session, writer: Backend, raw) -> None:
        self.tap = tap
        self.session = session
        self.instance = session.instance_name
        # 别的事务用的后端、造数据用的 redis-py 客户端，都不经过代理
        self.writer = writer
        self.raw: redis.asyncio.Redis = raw
        self.conns: set[int] = set()
        self.start_over()

    def start_over(self) -> None:
        self.session.discard()
        self.session.only_master = self.session.explicit_ids_only = False
        self.tap.log.clear()
        self.repos: dict[Comp, Any] = {}
        self.held: list[tuple[Comp, np.record]] = []
        self.new_rows: list[bytes] = []
        self.last_id = 10**6

    def new_id(self) -> int:
        """代替雪花号：两份各自数，建了几行、什么次序都要一样"""
        self.last_id += 1
        return self.last_id

    def repo(self, comp: Comp) -> Any:
        if comp not in self.repos:
            self.repos[comp] = self.session.using(comp)
        return self.repos[comp]

    def rename(self, data: bytes) -> bytes:
        """实例名换成一样的。两个名字一样长，打包好的 payload 里也能直接换"""
        return data.replace(self.instance.encode(), INSTANCES[0].encode())

    async def attempt(self, op: Op) -> Any:
        name, *args = op
        try:
            return await getattr(self, name)(*args)
        except Exception as error:  # noqa: BLE001 比的就是抛什么
            return error

    def settle(self, op: Op, result: Any) -> Any:
        """留下读到的行，返回能直接比的结果"""
        if isinstance(result, np.void):
            self.held.append((op[1], result))  # type: ignore[arg-type]
        elif isinstance(result, np.ndarray):
            self.held += [(op[1], row) for row in result[:4]]
        elif isinstance(result, Exception):
            return type(result), str(result).replace(self.instance, INSTANCES[0])
        return _plain(result)

    async def run(self, op: Op) -> Any:
        return self.settle(op, await self.attempt(op))

    # ---- 读 ----

    async def call(self, comp: Comp, method: str, args: tuple, kwargs: Values) -> Any:
        """get、get_by_id、range、count。分得清是调用时就报错，还是 await 时才报"""
        try:
            pending = getattr(self.repo(comp), method)(*args, **kwargs)
        except Exception as error:  # noqa: BLE001
            return "没到 await 就报错了", type(error), str(error)
        return await pending

    async def during(
        self, op: Op, point: str, command: str, skip: int, meanwhile: list[Op]
    ) -> Any:
        """
        做 op，等到它的第 skip + 1 条 command 要发给 Redis（before）、或者回复到了还没交出来（after）时，先做完
        meanwhile 里的几步：同一个事务的别的协程、别的事务，正好插在它的两次收发之间
        """
        results: list[Any] = []

        async def go_first(_command: Command) -> None:
            for other in meanwhile:
                results.append(await self.run(other))

        trap = getattr(self.tap, point)(command, go_first, skip=skip)
        result = await self.run(op)
        self.tap.drop(trap)
        return [result, *results, trap.fired]

    async def together(self, ops: list[Op]) -> list[Any]:
        """asyncio.gather 并发读"""
        results = await asyncio.gather(*(self.attempt(op) for op in ops))
        return [self.settle(op, result) for op, result in zip(ops, results)]

    # ---- 写 ----

    def new_row(self, comp: Comp, row_id: int | None, values: Values) -> np.record:
        row = comp.new_row(id_=row_id)
        for name, value in values.items():
            row[name] = value
        return row

    def which_unique(
        self, comp: Comp, row: np.record, error: UniqueViolation
    ) -> UniqueViolation:
        """
        同时撞了几个 unique 列时，Python 版报哪个由 set 的次序决定（字符串的 hash 每个进程都不一样）。报的是其中一个
        就行，文案里换成全部
        """
        check = self.repo(comp)._local_has_unique_conflicts
        found = [name for name in UNIQUE[comp] if check(row, {name})]
        assert any(f"row.{name} " in str(error) for name in found), (found, error)
        return UniqueViolation(re.sub(r"row\.\w+", f"row.{found}", str(error)))

    async def insert(self, comp: Comp, row_id: int | None, values: Values) -> None:
        row = self.new_row(comp, row_id, values)
        try:
            await self.repo(comp).insert(row)
        except UniqueViolation as error:
            raise self.which_unique(comp, row, error) from None
        self.held.append((comp, row))

    async def update(self, which: int, changes: Values | None) -> None:
        """改手里的一行。changes 为 None 是改回库里读到的样子"""
        comp, row = self.held[which]
        repo = self.repo(comp)
        if changes is None:
            clean = self.session.idmap.db_row(repo.ref, int(row.id))
            changes = {} if clean is None else {n: clean[n] for n in clean.dtype.names}
        for name, value in changes.items():
            row[name] = value
        try:
            await repo.update(row)
        except UniqueViolation as error:
            raise self.which_unique(comp, row, error) from None

    async def scribble(self, which: int, changes: Values) -> None:
        """只改手里的行，不 update：缓存不能跟着变"""
        for name, value in changes.items():
            self.held[which][1][name] = value

    async def edit(self, comp: Comp, row_id: int, changes: Values) -> None:
        """按 id 读一行，改几列"""
        if (row := await self.repo(comp).get(id=row_id)) is not None:
            self.held.append((comp, row))
            await self.update(-1, changes)

    async def delete(self, comp: Comp, row_id: Any) -> None:
        self.repo(comp).delete(row_id)

    async def drop(self, comp: Comp, row_id: int) -> None:
        """按 id 读一行，删掉"""
        if await self.repo(comp).get(id=row_id) is not None:
            self.repo(comp).delete(row_id)

    async def upsert(
        self, comp: Comp, kwargs: Values, changes: Values, fill: Values, broken: bool
    ) -> Any:
        """fill 是新建的行才填的；broken 是 async with 里面抛异常"""
        row = None
        try:
            async with self.repo(comp).upsert(**kwargs) as row:
                seen = _plain(row)
                values = changes if row._version else fill | changes
                for name, value in values.items():
                    row[name] = value
                self.held.append((comp, row))
                if broken:
                    raise RuntimeError("async with 里面出错了")
        except UniqueViolation as error:
            assert row is not None
            raise self.which_unique(comp, row, error) from None
        return seen

    async def conflicts(self, comp: Comp, row_id: int, values: Values, insert: bool):
        """is_unique_conflicts。更新时在缓存里的行上改"""
        repo = self.repo(comp)
        row = None if insert else await repo.get(id=row_id)
        if row is None:
            row = self.new_row(comp, row_id, {})
        for name, value in values.items():
            row[name] = value
        field, is_race = await repo.is_unique_conflicts(row, insert)
        # 撞了几列时先查哪一列同样不算数，发的命令也就不一定一样
        self.tap.log.clear()
        return field is not None, is_race

    async def mass(self, comp: Comp, count: int, changes: Values | None) -> None:
        """删掉（changes 为 None）、改掉很多行：range 按本事务改动的多少走两条路"""
        repo = self.repo(comp)
        rows = await repo.range(id=(-np.inf, np.inf), limit=-1, phantom_check=False)
        for row in rows[:count]:
            if changes is None:
                repo.delete(int(row.id))
            else:
                for name, value in changes.items():
                    row[name] = value
                await repo.update(row)

    async def put(
        self, comp: Comp, method: str, args: tuple, values: Values, shape: str
    ) -> Any:
        """把一行换个样子（见 `SHAPES`）交给 insert、update、is_unique_conflicts"""
        row = self.new_row(comp, None, values)
        try:
            found = await getattr(self.repo(comp), method)(SHAPES[shape](row), *args)
        except Exception as error:
            if shape not in ("row", "read-only"):
                # 传进来的不是这个组件的行，报什么错是碰巧，要紧的是报了错、没动缓存
                raise TypeError(shape) from None
            if isinstance(error, UniqueViolation):
                raise self.which_unique(comp, row, error) from None
            raise
        self.tap.log.clear()  # 同 conflicts
        return found and (found[0] is not None, found[1])

    async def use_master(self, only_master: bool) -> None:
        self.session.only_master = only_master

    async def commit(self) -> Any:
        return await self.session.commit()

    # ---- 别的事务、别的人 ----

    def key(self, comp: Comp, row_id: int | str) -> str:
        return RedisModelClient.row_key(TableReference(comp, self.instance, 1), row_id)

    async def others(
        self, comp: Comp, writes: list[tuple[int, Values | None]], version: int
    ) -> None:
        """
        别的事务写库：writes 是 (id, 改哪些列 | None)，None 是删掉，没有的行就新建。新行的版本号是随机的，改成
        version，两份才一样
        """
        new = []
        async with PythonSession(self.writer, self.instance, 1) as session:
            repo = session.using(comp)
            for row_id, values in writes:
                row = await repo.get(id=row_id)
                if values is None:
                    if row is not None:
                        repo.delete(row_id)
                elif row is None:
                    await repo.insert(self.new_row(comp, row_id, values))
                    new.append(row_id)
                else:
                    for name, value in values.items():
                        row[name] = value
                    await repo.update(row)
        for row_id in new:
            await self.raw.hset(self.key(comp, row_id), "_version", str(version))

    async def unnumber(self, seqs: dict[int, int]) -> None:
        """把几行 Entry 的号改成 0、负数：加提交序号列之前就有的历史行，没有号"""
        table = TableReference(Entry, self.instance, 1)
        index = RedisModelClient.index_key(table, "seq")
        for row_id, seq in seqs.items():
            key = self.key(Entry, row_id)
            raw = await self.raw.hgetall(key)
            (row,) = RedisModelClient.rows_decode_(Entry, [raw])
            prefix = row_group_prefix_(Entry, "seq", row)
            zset = RedisModelClient.index_zset_key_(index, prefix)
            old = index_member_(index_value_bytes_(Entry, "seq", row), row_id)
            row.seq = seq
            new = index_member_(index_value_bytes_(Entry, "seq", row), row_id)
            await self.raw.zrem(zset, old)
            await self.raw.zadd(zset, {new: 0})
            await self.raw.hset(key, "seq", str(seq))

    async def tamper(self, comp: Comp, row_id: int, field: str, text: str | None):
        """绕过事务改坏一行：字段没了、写成了别的东西、和索引对不上。field 为空是整行没了、索引还在"""
        key = self.key(comp, row_id)
        if not field:
            await self.raw.delete(key)
        elif text is None:
            await self.raw.hdel(key, field)
        elif await self.raw.exists(key):
            await self.raw.hset(key, field, text)

    # ---- 看 ----

    def commands(self) -> list[tuple[str, list[Any]]]:
        """上次看过之后发给 Redis 的命令：哪个节点、什么参数。提交的 payload 解开来"""
        sent = []
        for command in self.tap.log:
            self.conns.add(command.conn)
            args: list[Any] = [self.rename(arg) for arg in command.args]
            if command.name == "EVALSHA":
                args[-1] = self.payload(args[-1])
            sent.append((command.node, args))
        self.tap.log.clear()
        return sent

    def payload(self, packed: bytes) -> list[Any]:
        """新行的版本号随机，换成问号；记下新行的 key，提交之后要对齐"""
        payload = msgpack.unpackb(packed, raw=True, strict_map_key=False)
        for push in payload[1]:
            start = {b"HSET": 2, b"HSETSEQ": 6}.get(push[0])
            if start is not None and b"id" in push[start::2]:
                at = push.index(b"_version", start) + 1
                assert 1 <= int(push[at]) <= FIRST_VERSION_SPAN
                push[at] = b"?"
                self.new_rows.append(push[start - 1])
        for publish in payload[3]:
            publish[1] = msgpack.unpackb(publish[1], raw=True)
        return payload

    def observation(self, seen: Any, ordered: bool) -> tuple:
        """`RangeObservation.point` 不比：内核不还原它，提交时用不到"""
        names = ("index_name", "ids", "bounds", "members", "missing", "rows_only")
        # 去重不看 query：几次读收窄到同一行时只留先登记的，谁先说不准时这一项就不算数
        query = seen.query if ordered else None
        key = seen.key.replace(self.instance, INSTANCES[0])
        found = (getattr(seen, name) for name in names)
        return *found, query, seen.count, seen.absent, key

    def cache(self, ordered: bool) -> dict[str, dict[str, Any]]:
        """事务缓存的状态，按提交时要用到的几样看"""
        idmap = self.session.idmap
        found: dict[str, dict[TableReference, Any]] = {
            "要写的行": idmap.get_dirty_rows(),
            "只读过的行": {
                ref: [(int(row_id), version) for row_id, version in rows.items()]
                for ref, rows in idmap.get_clean_rows().items()
            },
            "区间观察": {
                ref: [self.observation(seen, ordered) for seen in observations]
                for ref, observations in idmap.range_observations().items()
            },
            "要校验的区间": {
                ref: [self.observation(seen, ordered) for seen in observations]
                for ref, observations in idmap.range_observations_to_check().items()
            },
            "按 id 读空的": idmap.absent_ids_to_check(),
            "读空过的列": {
                ref: {int(row_id): sorted(names) for row_id, names in rows.items()}
                for ref, rows in idmap.get_absent_unique_fields().items()
            },
        }
        for tables in found.values():
            for ref in tables:
                assert (ref.instance_name, ref.cluster_id) == (self.instance, 1)
        return {
            what: {ref.comp_cls.name_: value for ref, value in tables.items()}
            for what, tables in found.items()
        }

    async def dump(self) -> dict[bytes, Any]:
        """库里这个实例的全部内容"""
        # KEYS 的次序每次起 Redis 都不一样，要排好：之后做什么是照着库里的行挑的，种子一样就得一样
        keys = sorted(await self.raw.keys(f"{self.instance}:*"))
        async with self.raw.pipeline(transaction=False) as pipe:
            for key in keys:
                if b":id:" in key:
                    pipe.hgetall(key)
                elif b":index:" in key:
                    pipe.zrange(key, 0, -1)
                else:
                    pipe.get(key)
            values = await pipe.execute()
        return {self.rename(key): value for key, value in zip(keys, values)}

    async def flush(self) -> None:
        if keys := await self.raw.keys(f"{self.instance}:*"):
            await self.raw.delete(*keys)


# ================================ 生成一串操作 ================================

# 一行的各种样子。numpy 从一个 dtype 造另一个时会把行类型一起传过去，所以列少了、重排过、换过字节序的行，类型和组件的行
# 一样，列的位置却不一样了
SHAPES: dict[str, Callable[[np.record], Any]] = {
    "row": lambda row: row,
    "read-only": lambda row: _frozen(row),
    "one-row array": lambda row: np.array([row]),
    "two-row array": lambda row: np.array([row, row]).view(np.recarray),
    "packed": lambda row: repack_fields(row),
    "big-endian": lambda row: row.astype(row.dtype.newbyteorder(">")),
    "fewer fields": lambda row: row[["id", "_version", "note"]],
    "other order": lambda row: row[[*reversed(row.dtype.names or ())]],
    "plain struct": lambda row: np.array(row.item(), dtype=row.dtype.descr)[()],
    "other component": lambda row: Pair.new_row(id_=row.id),
    "tuple": lambda row: row.item(),
    "dict": lambda row: dict(zip(row.dtype.names or (), row.item())),
    "id": lambda row: int(row.id),
    "None": lambda row: None,
}


def _frozen(row: np.record) -> np.record:
    row = row.copy()
    row.setflags(write=False)
    return row


def _odd_values(value: Any) -> list[Any]:
    """查询条件里 value 的各种少见的写法，和差一点的、不合法的值"""
    if isinstance(value, str):
        others: list[Any] = [np.str_(value), value + "\x00", value + "zzzz"]
        others += [value.encode(), 5, "\ud800", None]
        return others + ([int(value)] if value.isdigit() else [])
    if isinstance(value, bytes):
        return [np.bytes_(value), value + b"\x00", value + b"zzzz", "a", "é", 5, None]
    others = [str(value), float(value), value + 0.5, np.float64(value), True, None]
    others += [np.float32(0.1), 2**70, -(2**70), math.nan, math.inf, "x", ""]
    others += [f" {value}", f"{value}.0", str(value).encode()]
    return others + ([np.array(value)[()]] * 3 if isinstance(value, int) else [])


def _every_question(comp: Comp, row: Values) -> Iterator[Op]:
    """照着 row 查 comp 的各种写法、各种参数，每一步只有一处和平常的写法不一样"""

    def mark(kind: str, bound: Any) -> Any:
        if isinstance(bound, bytes):
            return kind.encode() + bound
        return f"{kind}{bound}" if kind else bound

    for index, groups in comp.index_groups_.items():
        value, group = row[index], {name: row[name] for name in groups}
        odd = _odd_values(value)
        queries: list[tuple[str, tuple, Values]] = []
        for asked in (value, *odd):
            queries.append(("get", (), {index: asked, **group}))
            queries.append(("get", (index, asked), group))
        queries += [
            ("get", (), {**group, index: value}),
            ("get", (index, value, group), {}),
            ("get", (), {"index_name": index, "query_value": value, **group}),
        ]
        ends = [(value, value), (value, None), (None, value)]
        for asked in odd:
            ends += [(asked, value), (value, asked), (asked, asked)]
        ends += [(mark(a, value), mark(b, value)) for a in ("", "(", "[") for b in "(["]
        if not isinstance(value, (str, bytes)):
            low, high = value - 1, value + 1
            ends += [
                (mark(a, low), mark(b, high)) for a in ("", "(", "[") for b in "(["
            ]
            ends += [(low, high), (high, low), (low, math.inf), (-math.inf, high)]
            ends += [
                (-math.inf, math.inf),
                (math.inf, math.inf),
                (low + 0.5, high - 0.5),
            ]
            ends += [(np.float32(low), np.float64(high)), (value + 0.2, value + 0.8)]
        for method in ("range", "count"):
            queries += [(method, (), {index: pair, **group}) for pair in ends]
            queries += [
                (method, (index, value), group),
                (method, (index, value, value), group),
                (method, (index, value, value), {"_group": group or None}),
                (method, (), {"index_name": index, "_left": value, **group}),
                (method, (), {index: [value, value], **group}),
                (method, (), {index: (value, value, value), **group}),
                (method, (), {index: np.array([value, value]), **group}),
            ]
            wrong = _wrong_spellings(index, (value, value), group)
            queries += [(method, *spelling) for spelling in wrong]
        for asked in (value, *odd):  # 一行都不要，参数照样得对
            queries.append(("range", (), {index: (asked, value), **group, "limit": 0}))
        queries += [("get", *how) for how in _wrong_spellings(index, (value,), group)]
        for name in groups:
            for asked in _odd_values(group[name]):
                queries.append(("get", (), {index: value, **group, name: asked}))
                queries.append(
                    ("range", (), {index: (value, value), **group, name: asked})
                )
        for method, args, kwargs in queries:
            yield "call", comp, method, args, kwargs

        for asked in (value, *odd):
            yield "upsert", comp, {index: asked, **group}, {}, {}, True
        yield "upsert", comp, {index: value, **group, "note": 1}, {}, {}, True

    whole = {"id": (-math.inf, math.inf)}
    for limit in (0, 1, 2, -1, -7, sys.maxsize, 2**63 - 2, 2**63, -(2**63) - 1, 2**70,
                  np.int64(2), np.int8(1), np.uint64(3), True, False, np.True_, 1.0,
                  np.float64(1), None, "3", (1,)):  # fmt: skip
        yield "call", comp, "range", (), {**whole, "limit": limit}
    for flag in (True, False, 0, 1, 2, None, "", "x", np.True_, np.False_, 0.0):
        yield "call", comp, "range", (), {**whole, "limit": 3, "desc": flag}
        for method in ("range", "count"):
            yield "call", comp, method, (), {**whole, "phantom_check": flag}
    yield "call", comp, "range", ("id", 1, 9, 2, True, False), {}
    yield "call", comp, "range", ("id", 1, 9, 2, True, False, None), {}
    yield "call", comp, "count", ("id", 1, 9, 2), {}
    yield "call", comp, "count", (), {**whole, "limit": 3}
    yield "upsert", comp, {}, {}, {}, True
    for asked in (row["id"], *_odd_values(row["id"])):
        yield "call", comp, "get_by_id", (asked,), {}


def _wrong_spellings(index: str, values: tuple, group: Values) -> list[tuple]:
    """查询的各种不合法的写法：(位置参数, 关键字参数)。values 是一个值，或者区间的两端"""
    value: Any = values[0] if len(values) == 1 else values
    return [
        ((), {}), ((), {"note": value}), ((), {"nope": value}), ((index,), {}),
        ((), {index: value, "note": 1}), ((), {index: value, "owner": 1, "note": 1}),
        ((None, values[0]), {}), ((index, *values), {"_group": {"note": 1}}),
        ((), {index: None}), ((index, *values), {**group, "_group": group}),
        ((index, *values, group), {}), ((), {**group, index: value, "_group": group}),
        ((index, *values), {"_group": [1]}), ((*values, index), group),
    ]  # fmt: skip


class Script:
    """
    决定每一步做什么，只看种子和纯 Python 那份读到的东西，和被测的那份无关。

    一个事务只围着少数几行、两三个索引转，同一行、同一个值才会反复碰到。另有三成的事务盯着唯一的列上的一个值：读空、
    插入、删掉、挪走、别的事务来抢，各种先后都试到
    """

    def __init__(self, seed: int, held: list[tuple[Comp, np.record]]) -> None:
        self.rng = random.Random(seed)
        self.held = held  # 纯 Python 那份手里的行
        # 每三个种子有一个行很多：缓存大了、本事务改得多了，走的是另外几条路
        self.big = seed % 3 == 2
        self.ids = (*range(1, 70), *IDS[20:]) if self.big else IDS
        self.versions = itertools.count(1)
        self.rows: dict[Comp, list[Values]] = {c: [] for c in UNIQUE}  # 库里现有的
        self.cast: dict[Comp, list[Values]] = {c: [] for c in UNIQUE}  # 本事务围着转的
        self.ordered = True
        self.queue: list[Op] = []  # 已经想好的后面几步
        self.gone: list[int] = []  # 这个事务删过的 id
        self.asked_id = 0  # 最近一次查询照着写的那行

    def chance(self, probability: float) -> bool:
        return self.rng.random() < probability

    def new_table(self, comp: Comp) -> Op:
        """一整张表的新数据"""
        self.rows[comp].clear()
        self.cast[comp].clear()
        writes = []
        for row_id in self.rng.sample(self.ids, 45 if self.big else 12):
            values = self.new_values(comp, clash=False)
            if comp is Unit and self.rows[comp] and self.chance(0.3):
                # 和别的行同一个 slot、不同的组。两个组里都没人用才行
                slot = self.rng.choice(self.rows[comp])["slot"]
                used = [row["zone"] for row in self.rows[comp] if row["slot"] == slot]
                if values["zone"] not in used:
                    values["slot"] = slot
            self.rows[comp].append({"id": row_id, "seq": 0} | values)
            writes.append((row_id, values))
        return "others", comp, writes, next(self.versions)

    def begin(self) -> None:
        """换一个事务"""
        rng = self.rng
        self.ordered = True
        self.queue.clear()
        self.gone.clear()
        (self.main,) = rng.choices(list(UNIQUE), (62, 26, 7, 5))
        for comp, rows in self.rows.items():
            self.cast[comp] = rng.sample(rows, min(len(rows), rng.randint(1, 4)))
        self.favorites = {
            comp: rng.sample(list(comp.indexes_), rng.randint(1, 3)) for comp in UNIQUE
        }
        # 每个事务偏好不同的操作，比每一步都按同样的比例挑更容易凑出少见的组合
        self.weights = {
            kind: weight * rng.choice((0.2, 1, 1, 3))
            for kind, weight in (
                (self.read, 40), (self.insert, 9), (self.upsert, 9), (self.delete, 4),
                (self.change, 24), (self.conflicts, 2), (self.others, 6),
                (self.during, 16), (self.together, 1.5), (self.tamper, 0.8),
                (self.mass, 5 if self.big else 0.2), (self.use_master, 1),
            )
        }  # fmt: skip
        self.contest = self.chance(0.3)
        if self.contest:
            self.index = rng.choice(("id", *UNIQUE[self.main]))
            row = self.some_row(self.main)
            if self.chance(0.35):  # 一开始库里没有这个值
                row = {"id": self.free_id(self.main)} | self.new_values(
                    self.main, False
                )
            columns = (*self.main.index_groups_[self.index], self.index)
            self.value = {name: row[name] for name in columns}
            # 和这个值有关的行：占着它的，还有别的组里占着同样的值的
            others = self.rows[self.main]
            same = [r["id"] for r in others if r[self.index] == row[self.index]]
            self.actors = [row["id"], *same]

    def step(self) -> Op:
        if self.queue:
            return self.queue.pop(0)
        if self.contest and self.chance(0.85):
            return self.fight()
        comp = self.main
        if self.chance(0.15):
            comp = self.rng.choice(list(UNIQUE))
        weights = self.weights
        if not self.ordered:
            # 并发读过之后，行放进缓存的先后取决于哪个回复先到。结果和这个先后有关的都不做：按值找行时有几行匹配，
            # 给的是先进缓存的那行
            weights = {
                kind: weights[kind]
                for kind in (self.insert, self.delete, self.change, self.use_master)
            }
        return self.rng.choices(list(weights), list(weights.values()))[0](comp)

    # ---- 读 ----

    def read(self, comp: Comp) -> Op:
        roll = self.rng.random()
        if roll < 0.22:
            return self.by_id(comp)
        if roll < 0.48:
            return self.get(comp)
        return self.range(comp) if roll < 0.82 else self.range(comp, "count")

    def by_id(self, comp: Comp) -> Op:
        row_id: Any = self.row_id(comp)
        if self.chance(0.05):
            odd = (float(row_id), str(row_id), np.int64(row_id), 2**70, None, "x")
            row_id = self.rng.choice(odd)
        if self.chance(0.4):
            return "call", comp, "get_by_id", (row_id,), {}
        if self.chance(0.1):
            return "call", comp, "get", ("id", row_id), {}
        return "call", comp, "get", (), {"id": row_id}

    def get(self, comp: Comp) -> Op:
        row, index = self.some_row(comp), self.some_index(comp)
        value = self.asked(index, row, odd=0.08)
        return "call", comp, "get", *self.spell(comp, index, row, (value,))

    def range(self, comp: Comp, method: str = "range") -> Op:
        rng = self.rng
        row, index = self.some_row(comp), self.some_index(comp)
        args, kwargs = self.spell(comp, index, row, self.bounds(comp, index, row))
        options: Values = {}
        if method == "range":
            if self.chance(0.7):
                usual = (1, 1, 1, 2, 2, 2, 3, 5, -1, -1, -1, 1000, sys.maxsize)
                options["limit"] = rng.choice(usual)
            elif self.chance(0.2):
                odd = (0, 0, 0, -7, np.int64(2), np.int8(1), 2**63, True, 1.0)
                options["limit"] = rng.choice((*odd, None, "3"))
            if self.chance(0.4):
                options["desc"] = (
                    True if self.chance(0.95) else rng.choice((0, 1, None))
                )
        if self.chance(0.3):
            options["phantom_check"] = rng.choice((False, False, False, True, 0, None))
        if len(args) == 3 and method == "range" and self.chance(0.3):
            defaults = {"limit": 10, "desc": False, "phantom_check": True}
            args += tuple((defaults | options).values())
            options = {}
        return "call", comp, method, args, kwargs | options

    def whole_table(self) -> Values:
        return {"id": (-math.inf, math.inf), "limit": -1, "desc": self.chance(0.5)}

    def during(self, comp: Comp) -> Op:
        """
        一次读收发到一半时插进别的操作。

        同一个事务里别的协程写了什么、这次读看不看得到，Python 版只保证一部分（见 `_range_read` 的注释）：缓存里的行
        以缓存为准，但本事务在索引上的改动按读开始时的算。所以查索引的读中间只改没有索引的列，读全的才删行；按 id 读、
        count 没有这个限制
        """
        rng = self.rng
        op = self.read(comp)
        target = self.asked_id
        method, args, kwargs = op[2:]
        if method == "count":
            command, free = "ZLEXCOUNT", True
        elif method == "get_by_id" or "id" in kwargs or args[:1] == ("id",):
            command, free = "HGETALL", method != "range"
        else:
            command, free = rng.choice(("ZRANGE", "HGETALL")), False
        if command == "HGETALL" and method != "count" and self.chance(0.4):
            # 查完索引、取行之前，别的事务把这一行改了、删了。读整张表时多半有的行在缓存里、有的不在
            if self.chance(0.4):
                op = "call", comp, "range", (), self.whole_table()
            change = None if self.chance(0.6) else self.changes(comp) | {"note": 5}
            steal = ("others", comp, [(target, change)], next(self.versions))
            return "during", op, "before", command, 0, [steal]
        kinds = ("read", "read", "others", "others", "edit", "drop", "insert")
        meanwhile: list[Op] = []
        for _ in range(rng.choice((1, 1, 1, 2, 3))):
            kind, row_id = rng.choice(kinds), self.row_id(comp)
            if self.chance(0.5):  # 冲着正在读的那行去
                row_id = target
            if kind == "read":
                meanwhile.append(self.read(comp))
            elif kind == "others":
                meanwhile.append(self.others(comp, row_id))
            elif kind == "drop" and (free or kwargs.get("limit") == -1):
                meanwhile.append(("drop", comp, row_id))
            elif kind == "insert" and free:
                meanwhile.append(self.insert(comp))
            else:
                note = {"note": rng.randrange(10, 99)}
                meanwhile.append(("edit", comp, row_id, note))
        skip = rng.choice((0, 0, 0, 1)) if command == "HGETALL" else 0
        return "during", op, rng.choice(("before", "after")), command, skip, meanwhile

    def together(self, comp: Comp) -> Op:
        self.ordered = self.contest = False
        self.queue.clear()
        return "together", [self.read(comp) for _ in range(self.rng.randint(2, 5))]

    # ---- 写 ----

    def insert(self, comp: Comp) -> Op:
        values = self.new_values(comp)
        if comp is Entry and self.chance(0.05):
            values["seq"] = 3
        if self.chance(0.02):
            values["_version"] = 1
        row_id = self.free_id(comp) if self.chance(0.9) else self.row_id(comp)
        if self.gone and self.chance(0.25):  # 删了又用同一个 id 插回来
            row_id = self.rng.choice(self.gone)
        self.cast[comp].append({"id": row_id, "seq": 0} | values)
        return "insert", comp, None if self.chance(0.15) else row_id, values

    def change(self, comp: Comp) -> Op:
        """改、删手里的行，多半是最近读到的"""
        rng, held = self.rng, self.held
        if not held:
            return self.read(comp)
        which = max(0, len(held) - 1 - int(rng.expovariate(0.4)))
        comp, row = held[which]
        roll = rng.random()
        if roll < 0.1:
            return "update", which, None
        if roll < 0.3:
            self.gone.append(int(row.id))
            return "delete", comp, int(row.id)
        changes = self.changes(comp)
        if roll < 0.4:
            return "scribble", which, changes
        if roll < 0.43:
            changes[rng.choice(("id", "_version"))] = 5
        elif roll < 0.47:
            changes = {}
        now = dict(zip(row.dtype.names, row.item()))  # type: ignore[arg-type]
        self.cast[comp].append(now | changes)
        return "update", which, changes

    def delete(self, comp: Comp) -> Op:
        row_id: Any = self.row_id(comp)
        self.gone.append(row_id)
        if self.chance(0.1) and abs(row_id) < 2**53:
            row_id = self.rng.choice((float(row_id), np.int64(row_id), 2**70))
        return "delete", comp, row_id

    def upsert(self, comp: Comp) -> Op:
        rng = self.rng
        row, index = self.some_row(comp), rng.choice(("id", *UNIQUE[comp]))
        if self.chance(0.04):
            index = self.some_index(comp)
        value = self.asked(index, row, odd=0.04)
        if index in UNIQUE[comp] and self.chance(0.3):
            value = self.fresh(comp, index, row)
        kwargs = {index: value} | {
            name: self.asked(name, row, odd=0.04) for name in comp.index_groups_[index]
        }
        changes = {} if self.chance(0.25) else self.changes(comp)
        fill = self.new_values(comp)
        fill = {name: value for name, value in fill.items() if name not in kwargs}
        self.cast[comp].append(row | fill | changes)
        return "upsert", comp, kwargs, changes, fill, self.chance(0.08)

    def conflicts(self, comp: Comp) -> Op:
        values = self.new_values(comp) if self.chance(0.5) else self.changes(comp)
        return "conflicts", comp, self.row_id(comp), values, self.chance(0.5)

    def mass(self, comp: Comp) -> Op:
        count = self.rng.choice((5, 16, 16, 17, 25, 40))
        # 改动超过 16 行时只多读落在区间里的那几行，不超过就全算上，见 repo._COUNT_ALL_MOVED_UPTO
        tail = {
            "id": (self.row_id(comp), math.inf),
            "limit": self.rng.choice((1, 2, 5)),
        }
        self.queue = [("call", comp, "range", (), tail)]
        if self.chance(0.5):
            return "mass", comp, count, None
        # 池子之外的值，每一行都真的改了
        changes = self.rng.choice(({"note": 9}, {"owner": 7}, {"owner": 3, "note": 8}))
        return "mass", comp, count, changes

    def use_master(self, _comp: Comp) -> Op:
        return "use_master", self.chance(0.5)

    # ---- 别的事务、别的人 ----

    def others(self, comp: Comp, first: int | None = None) -> Op:
        writes: list[tuple[int, Values | None]] = []
        row_ids = {self.row_id(comp) for _ in range(self.rng.randint(1, 3))}
        for row_id in row_ids if first is None else {first, *row_ids}:
            if all(row["id"] != row_id for row in self.rows[comp]):
                writes.append((row_id, self.new_values(comp)))
            elif self.chance(0.3):
                writes.append((row_id, None))
            else:
                note = {"note": self.rng.randrange(10, 99)}  # 保证真的改了
                writes.append((row_id, self.changes(comp) | note))
        return "others", comp, writes, next(self.versions)

    def tamper(self, comp: Comp) -> Op:
        field, text = self.rng.choice((
            ("", None), ("note", None), ("owner", "3"), ("owner", "2.0"), ("owner", "x"),
            ("note", " 7"), ("note", "99999999999"), ("_version", "77"),
        ))  # fmt: skip
        row_id = self.row_id(comp)
        self.queue = [("call", comp, "range", (), self.whole_table())]
        return "tamper", comp, row_id, field, text

    # ---- 争一个值 ----

    def fight(self) -> Op:
        """读、写、抢 self.index 上的同一个值"""
        rng, comp = self.rng, self.main
        if self.index == "slot" and self.chance(0.15):
            return self.collide()
        kinds = ("look", "look", "look", "id", "upsert", "insert", "drop", "leave", "take",
                 "snatch", "snatch", "pass on", "too late", "cover", "check",
                 "during")  # fmt: skip
        who, aside = rng.choice(self.actors), self.new_values(comp, clash=False)
        kind = rng.choice(kinds)
        if self.index == "id" and kind in ("leave", "take", "pass on"):
            kind = "look"  # id 改不了
        match kind:
            case "id":
                return "call", comp, "get_by_id", (who,), {}
            case "check":
                # 占着这个值的行可能刚被自己挪走，这个值也可能读空过、又被别的事务占了
                insert = self.chance(0.6)
                row_id = self.free_id(comp) if insert else who
                values = {k: v for k, v in (aside | self.value).items() if k != "id"}
                self.queue = [
                    self.snatch() if self.chance(0.4) else self.look(),
                    ("conflicts", comp, row_id, values, insert),
                ]
                name = rng.choice(list(self.value))
                if name != "id" and self.chance(0.5):
                    return "edit", comp, who, {name: aside[name]}
                return self.look()
            case "upsert":
                changes = {} if self.chance(0.4) else self.changes(comp)
                fill = {k: v for k, v in aside.items() if k not in self.value}
                return "upsert", comp, dict(self.value), changes, fill, False
            case "insert":
                row_id = self.value.get("id", self.free_id(comp))
                self.actors.append(row_id)
                return "insert", comp, row_id, aside | self.value
            case "drop":
                self.gone.append(who)
                return "drop", comp, who
            case "leave":
                name = rng.choice(list(self.value))
                self.queue = [self.look(self.value | {name: aside[name]})]
                return "edit", comp, who, {name: aside[name]}
            case "take":
                row_id = self.row_id(comp) if self.chance(0.6) else who
                self.actors.append(row_id)
                return "edit", comp, row_id, self.nearby()
            case "snatch":
                return self.snatch()
            case "cover":
                # 库里读空，本事务刚插的行却在结果里；这一行又没了，再读靠的是那次读空的记录
                row_id = self.value.get("id", self.free_id(comp))
                *groups, (index, value) = self.value.items()
                bound = literal_bound_(value)
                covered = {index: (bound, bound), **dict(groups), "limit": 1}
                self.queue = [
                    ("call", comp, "range", (), covered | {"phantom_check": False}),
                    ("drop", comp, row_id),
                    self.look(self.value, "get"),
                ]
                return "insert", comp, row_id, aside | self.value
            case "too late":
                # 读过的行被别的事务先删了，自己又删一遍再数：库里本来就没有它，不能减成负数
                self.queue = [
                    ("others", comp, [(who, None)], next(self.versions)),
                    ("delete", comp, who),
                    self.look(self.value, "count"),
                ]
                return "call", comp, "get_by_id", (who,), {}
            case "pass on":
                # 读过的行把这个值让给了另一行，那一行也读进来：缓存里有两行同值的
                heir = self.row_id(comp)
                give = [
                    (who, {self.index: aside[self.index]}),
                    (heir, dict(self.value)),
                ]
                self.queue = [
                    ("others", comp, give, next(self.versions)),
                    ("call", comp, "get_by_id", (heir,), {}),
                    self.look(self.value, "range"),
                ]
                return "call", comp, "get_by_id", (who,), {}
            case "during":
                op = self.look()
                command = rng.choice(("ZRANGE", "HGETALL"))
                if op[2] == "count":
                    command = "ZLEXCOUNT"
                meanwhile = [self.snatch() if self.chance(0.7) else self.look()]
                point = rng.choice(("before", "after"))
                return "during", op, point, command, 0, meanwhile
        return self.look()

    def collide(self) -> Op:
        """两行的 slot 一样、组不一样，都读进来，再把一行挪到另一行的组里：只改了分组列，也撞上组内唯一"""
        rows = self.rows[Unit]
        pairs = [
            (a, b) for a in rows for b in rows if a["slot"] == b["slot"] and a is not b
        ]
        if not pairs:
            return self.look()
        one, other = self.rng.choice(pairs)
        self.queue = [
            ("call", Unit, "get_by_id", (other["id"],), {}),
            ("edit", Unit, one["id"], {"zone": other["zone"]}),
        ]
        return "call", Unit, "get_by_id", (one["id"],), {}

    def nearby(self) -> Values:
        """这个值，组内唯一的偶尔换到别的组"""
        *groups, _index = self.value
        if not groups or self.chance(0.7):
            return dict(self.value)
        return self.value | {name: self.rng.choice(POOL[name]) for name in groups}

    def look(self, target: Values | None = None, method: str = "") -> Op:
        """读这个值"""
        rng, comp = self.rng, self.main
        target = dict(target or self.nearby())
        *groups, (index, value) = target.items()
        method = method or rng.choice(("get", "get", "range", "range", "count"))
        if method == "get":
            return "call", comp, "get", (), target
        bound = literal_bound_(value)
        if isinstance(value, str) and value.isdigit() and self.chance(0.15):
            bound = int(value)  # 字符串列拿数字查，要报错
        kwargs: Values = {index: (bound, bound), **dict(groups)}
        kwargs["phantom_check"] = self.chance(0.5)
        if method == "range":
            kwargs |= {"limit": rng.choice((1, 1, 2, -1)), "desc": self.chance(0.3)}
        return "call", comp, method, (), kwargs

    def snatch(self) -> Op:
        """别的事务动这个值：删掉、挪走、插一行，或者从一行挪到另一行"""
        rng, comp = self.rng, self.main
        who, aside = rng.choice(self.actors), self.new_values(comp, clash=False)
        writes: list[tuple[int, Values | None]] = []
        if self.index == "id":
            values = None if self.chance(0.5) else aside
            writes.append((self.value["id"], values))
            return "others", comp, writes, next(self.versions)
        away = {self.index: aside[self.index]}
        if comp is Unit and self.chance(0.3):
            away = {"zone": rng.choice(POOL["zone"]), "note": rng.randrange(10, 99)}
        if self.chance(0.6):
            writes.append((who, None if self.chance(0.5) else away))
        if not writes or self.chance(0.5):
            row_id = self.free_id(comp) if self.chance(0.5) else self.row_id(comp)
            self.actors.append(row_id)
            if row_id != who:
                writes.append((row_id, aside | self.value))
        return "others", comp, writes, next(self.versions)

    # ---- 生成参数 ----

    def some_index(self, comp: Comp) -> str:
        if self.chance(0.75):
            return self.rng.choice(self.favorites[comp])
        return self.rng.choice(list(comp.indexes_))

    def some_row(self, comp: Comp) -> Values:
        """查询条件照着一行来写：多半是这个事务碰过的，不然是库里有的，也有随便凑的"""
        if self.cast[comp] and self.chance(0.75):
            row = self.rng.choice(self.cast[comp][-6:])
        elif self.rows[comp] and self.chance(0.7):
            row = self.rng.choice(self.rows[comp])
        else:
            row = {"id": self.rng.choice(self.ids), "seq": 0} | self.new_values(comp)
        self.asked_id = row["id"]
        return row

    def row_id(self, comp: Comp) -> int:
        return self.some_row(comp)["id"]

    def free_id(self, comp: Comp) -> int:
        used = {row["id"] for row in (*self.rows[comp], *self.cast[comp])}
        return self.rng.choice([i for i in self.ids if i not in used] or self.ids)

    def fresh(self, comp: Comp, name: str, group: Values) -> Any:
        """唯一的列上还没人用的值。group 是各分组列的值，组内唯一的只和同组的比"""
        used = {
            row[name]
            for row in (*self.rows[comp], *self.cast[comp])
            if all(row[col] == group[col] for col in comp.index_groups_[name])
        }
        free = [value for value in POOL[name] if value not in used]
        return self.rng.choice(free or POOL[name])

    def new_values(self, comp: Comp, clash: bool = True) -> Values:
        """一整行的值。唯一的列多半不冲突，clash 时偶尔和这个事务碰过的行撞上"""
        names = [
            n for n, _prop in comp.properties_ if n not in ("id", "_version", "seq")
        ]
        values = {name: self.rng.choice(POOL[name]) for name in names}
        for name in UNIQUE[comp]:
            if clash and self.cast[comp] and self.chance(0.08):
                values[name] = self.rng.choice(self.cast[comp])[name]
            else:
                values[name] = self.fresh(comp, name, values)
        return values

    def changes(self, comp: Comp) -> Values:
        """改一两列。有号的行不能换组，Entry 的 owner 少改；提交序号列本来就不能改"""
        values = self.new_values(comp)
        if comp is Entry:
            if self.chance(0.7):
                del values["owner"]
            if self.chance(0.05):
                values["seq"] = 7
        count = self.rng.choice((1, 1, 2, 3))
        names = self.rng.sample(list(values), min(count, len(values)))
        return {name: values[name] for name in names}

    def asked(self, name: str, row: Values, odd: float) -> Any:
        """拿来查 name 这一列的值，odd 是写得少见、不合法的比例"""
        rng = self.rng
        value = row[name]
        if name in POOL and self.chance(0.15):
            value = rng.choice(POOL[name])
        if not self.chance(odd):
            return value
        return rng.choice(_odd_values(value))

    def bounds(self, comp: Comp, name: str, row: Values) -> tuple[Any, Any]:
        rng = self.rng
        low, high = self.asked(name, row, odd=0.03), self.asked(name, row, odd=0.03)
        if self.chance(0.6):
            high = self.asked(name, self.some_row(comp), odd=0.03)
        if self.chance(0.2):
            high = low
        elif not isinstance(low, (str, bytes)) and self.chance(0.4):
            low, high = rng.choice(
                ((low, math.inf), (-math.inf, high), (-np.inf, np.inf))
            )
        try:
            if high < low and self.chance(0.96):  # 剩下的就是传反了的
                low, high = high, low
        except TypeError:
            pass
        return self.marked(low), self.marked(high)

    def marked(self, bound: Any) -> Any:
        """边界前面加上开、闭区间的标记"""
        if not self.chance(0.25):
            return bound
        mark = self.rng.choice("([")
        return mark.encode() + bound if isinstance(bound, bytes) else f"{mark}{bound}"

    def spell(
        self, comp: Comp, index: str, row: Values, values: tuple
    ) -> tuple[tuple, Values]:
        """
        查 index 的几种写法，返回 (位置参数, 关键字参数)。values 是一个值，或者区间的两端；分组值照着 row 给。大多数是
        最常见的 字段=值
        """
        rng = self.rng
        point = len(values) == 1
        group = {
            name: self.asked(name, row, odd=0.03) for name in comp.index_groups_[index]
        }
        value: Any = values[0] if point else values
        if not point and self.chance(0.04):
            value = list(values)
            if all(isinstance(v, (int, float)) and abs(v) < 2**60 for v in values):
                value = np.array(values)
        roll = rng.random()
        if roll < 0.75:
            if group and self.chance(0.2):
                return (), {**group, index: value}
            return (), {index: value, **group}
        if roll < 0.82:
            return (index, *values), group
        if roll < 0.87:
            return (index, *values), {"_group": group or None}
        if roll < 0.91:
            return (index, values[0]), group
        if roll < 0.93:
            names = ("query_value",) if point else ("_left", "_right")
            return (), {"index_name": index, **dict(zip(names, values)), **group}
        if roll < 0.95:
            return (), {index: value, "_group": group}
        return rng.choice(_wrong_spellings(index, values, group))


# ================================ 两份各做一遍、逐步比对 ================================

INSTANCES = ("fuzz-py", "fuzz-it")


def _unordered(value: Any) -> Any:
    """谁先谁后说不准时的比法：列表都排个序"""
    if isinstance(value, dict):
        return {key: _unordered(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return sorted((_unordered(item) for item in value), key=repr)
    return value


def _difference(want: Any, got: Any, path: str = "") -> tuple[str, Any, Any]:
    """一层层往里找到第一处不一样的：(在哪, 那里的两个值)"""
    pairs: Any = ()
    if isinstance(want, dict) and isinstance(got, dict) and want.keys() == got.keys():
        pairs = ((key, want[key], got[key]) for key in want)
    elif isinstance(want, (list, tuple)) and type(want) is type(got):
        missing = "（没有）"
        aligned = itertools.zip_longest(want, got, fillvalue=missing)
        pairs = ((i, a, b) for i, (a, b) in enumerate(aligned))
    for key, a, b in pairs:
        if a != b:
            return _difference(a, b, f"{path}[{key!r}]")
    return path, want, got


def _show(value: Any) -> str:
    """打印一步操作，组件只写名字"""
    if isinstance(value, (list, tuple)):
        return "(" + ", ".join(_show(item) for item in value) + ")"
    return value.name_ if isinstance(value, type) else repr(value)


class Fuzz:
    """跑一个种子"""

    def __init__(self, seed: int, python: Side, subject: Side) -> None:
        self.seed = seed
        self.python = python
        self.sides = (python, subject)
        for side in self.sides:
            side.start_over()
        self.active = python
        self.script = Script(seed, python.held)
        self.trace: list[Op] = []
        self.transaction = self.step = 0
        self.broken = True

    async def run(self, transactions: int) -> None:
        for number in range(transactions):
            self.transaction, self.step = number + 1, 0
            self.trace.clear()
            if self.broken or number % 10 == 0:
                await self.reset()
            await self.run_transaction()

    async def reset(self) -> None:
        """两份都换成同一批新数据"""
        self.broken = False
        for side in self.sides:
            await side.flush()
        for comp in UNIQUE:
            await self.both(self.script.new_table(comp))
        old = [row["id"] for row in self.script.rows[Entry]][:3]
        await self.both(("unnumber", dict(zip(sorted(old), (-3, 0, 0)))))
        await self.same_database()

    async def run_transaction(self) -> None:
        script = self.script
        script.begin()
        keep_repos = script.chance(0.5)
        only_master, explicit_ids = script.chance(0.3), script.chance(0.1)
        for side in self.sides:
            side.held.clear()
            if not keep_repos:  # 不清的话，用的是上一个事务里取的 repo
                side.repos.clear()
            side.session.only_master = only_master
            side.session.explicit_ids_only = explicit_ids
            await side.session.__aenter__()
        for self.step in range(1, script.rng.randint(3, 16)):
            await self.both(script.step())
            if script.chance(0.7):
                self.same_cache()
        self.same_cache()
        if script.chance(0.1):
            for side in self.sides:
                side.session.discard()
        else:
            await self.commit()
        await self.same_database()
        if script.chance(0.1):  # 事务结束之后接着用，两边都要报错
            await self.both(script.read(Unit))

    async def both(self, op: Op) -> None:
        """两边各做一遍 op，比结果、比命令"""
        self.trace.append(op)
        results, commands = [], []
        for side in self.sides:
            self.active = side
            result = await side.run(op)
            if op[0] == "commit" and not self.script.ordered:
                # 有几处冲突时报的是哪一处，看哪一行先读进来
                result = "没提交成" if isinstance(result, tuple) else result
            results.append(result)
            sent: Any = side.commands()
            if op[0] == "together":
                # 谁先读到、后到的还用不用读，说不准：只比读了哪些
                sent = sorted({repr(command) for command in sent})
            elif not self.script.ordered:
                sent = _unordered(sent)
            commands.append(sent)
        self.broken |= op[0] == "tamper"
        self.same("结果", *results)
        self.same("发给 Redis 的命令", *commands)
        self.same("新建的行的 id", *(side.last_id for side in self.sides))

    def same_cache(self) -> None:
        caches = [side.cache(self.script.ordered) for side in self.sides]
        if not self.script.ordered:
            caches = [_unordered(cache) for cache in caches]
        for what in caches[0]:
            self.same(what, *(cache[what] for cache in caches))

    async def commit(self) -> None:
        for side in self.sides:
            side.new_rows.clear()
        await self.both(("commit",))
        for side in self.sides:
            side.session.discard()
        # 刚插入的行版本号是随机的，两份改成一样，之后读到的才一样
        for key in self.python.new_rows:
            version = str(next(self.script.versions))
            for side in self.sides:
                name = key.replace(INSTANCES[0].encode(), side.instance.encode())
                if await side.raw.exists(name):  # 提交失败的没有写进去
                    await side.raw.hset(name, "_version", version)

    async def same_database(self) -> None:
        dumps = [await side.dump() for side in self.sides]
        self.same("库里有哪些 key", *(list(dump) for dump in dumps))
        for key, value in dumps[0].items():
            self.same(f"库里的 {key!r}", value, dumps[1][key])
        if self.broken:
            return
        for comp, rows in self.script.rows.items():
            prefix = self.python.key(comp, "").encode()
            raws = [row for key, row in dumps[0].items() if key.startswith(prefix)]
            decoded = RedisModelClient.rows_decode_(comp, raws)
            rows[:] = [dict(zip(comp.dtypes.names, row)) for row in decoded.tolist()]

    def same(self, what: str, want: Any, got: Any) -> None:
        if want == got:
            return
        where = f"第 {self.transaction} 个事务第 {self.step} 步"
        lines = [f"种子 {self.seed} {where}，{what}对不上"]
        lines += [f"  {i:3} {_show(op)}" for i, op in enumerate(self.trace, 1)]
        path, want, got = _difference(want, got)
        lines += [f"在 {path}", f"纯 Python：{want!r}", f"被测的：  {got!r}"]
        raise AssertionError("\n".join(lines))


# ================================ 用例 ================================


def _seeds(default: int) -> range:
    start, _, stop = os.environ.get("HETU_FUZZ_SEEDS", f"0:{default}").partition(":")
    return range(int(start), int(stop))


@pytest.fixture(scope="module")
async def fuzz_sides(ses_redis_service):
    """
    (纯 Python 的一份, 被测的一份)。两边的"副本"其实都是 master：没有复制延迟，两边读到的才一样；master_weight
    是 0，读该走副本的都走副本，命令发给了谁也能比
    """
    url = ses_redis_service[0]
    taps = RedisTap(), RedisTap()
    writer = Backend({"type": "redis", "master": url})
    writer.post_configure(components=[])
    async with redis.asyncio.Redis.from_url(url) as raw:
        python = await taps[0].backend(python_url(url), master_weight=0)
        subject = await taps[1].backend(url, master_weight=0)
        yield (
            Side(taps[0], PythonSession(python, INSTANCES[0], 1), writer, raw),
            Side(taps[1], subject.session(INSTANCES[1], 1), writer, raw),
        )
    for tap in taps:
        await tap.close()
    await writer.close()


@pytest.fixture
def start_fuzz(fuzz_sides, monkeypatch):
    """种子 → `Fuzz`"""

    def start(seed: int) -> Fuzz:
        python, subject = fuzz_sides
        assert type(python.session._idmap) is IdentityMap
        check_implementation(subject.session, Unit)
        fuzz = Fuzz(seed, python, subject)
        monkeypatch.setattr(SnowflakeID(), "next_id", lambda: fuzz.active.new_id())
        return fuzz

    yield start
    # 对照组的命令都是 redis-py 发的，有内核时被测的那份一条都不是
    python, subject = fuzz_sides
    assert python.conns <= python.tap.redis_py_conns
    if core is not None:
        assert not subject.conns & subject.tap.redis_py_conns


@pytest.mark.filterwarnings("ignore")
@pytest.mark.parametrize("seed", _seeds(16))
async def test_same_transactions(seed, start_fuzz):
    await start_fuzz(seed).run(30)


@pytest.mark.filterwarnings("ignore")
@pytest.mark.parametrize("whose", ["stored", "inserted", "moved", "dropped"])
@pytest.mark.parametrize("comp", list(UNIQUE), ids=lambda comp: comp.name_)
async def test_same_questions(comp, whose, start_fuzz):
    """
    查询的各种写法、各种不合法的参数挨个过一遍。照着四种行来查：库里的，本事务 insert 的、挪到了别的组的、删掉的
    """
    fuzz = start_fuzz(0)
    await fuzz.reset()
    script = fuzz.script
    stored, moved, dropped = (dict(row) for row in script.rows[comp][:3])
    if comp is Unit:  # 名字是数字的，好拿数字去查字符串列
        stored = next(row for row in script.rows[Unit][3:] if row["name"].isdigit())
    values = script.new_values(comp, clash=False)
    if comp is Unit:
        values["score"] = math.nan
    group = {Unit: "zone", Pair: "a"}.get(comp, "owner")
    moves = {group: (moved[group] + 1) % 3, "note": 77}
    if comp is Unit:
        moves["owner"] = moved["owner"] + 1
    before: list[Op] = [
        ("insert", comp, -7, values),
        ("edit", comp, moved["id"], moves),
        ("drop", comp, dropped["id"]),
    ]
    inserted = {"id": -7, "seq": 0} | values
    rows = {"stored": stored, "moved": moved | moves, "dropped": dropped}
    questions = _every_question(comp, rows.get(whose, inserted))
    for number, op in enumerate(questions):
        if number % 40 == 0:  # 换一个事务，免得登记的观察越积越多
            fuzz.trace.clear()
            for side in fuzz.sides:
                side.session.discard()
                side.held.clear()
                await side.session.__aenter__()
            for earlier in before:
                await fuzz.both(earlier)
        await fuzz.both(op)
        fuzz.same_cache()


async def _one_transaction(fuzz: Fuzz, *ops: Op) -> None:
    for side in fuzz.sides:
        side.held.clear()
        await side.session.__aenter__()
    for op in ops:
        await fuzz.both(op)
        fuzz.same_cache()
    await fuzz.commit()
    await fuzz.same_database()


@pytest.mark.filterwarnings("ignore")
@pytest.mark.parametrize("first", ["get", "range", "count"])
@pytest.mark.parametrize(
    "comp, index",
    [(comp, index) for comp, names in UNIQUE.items() for index in names],
    ids=lambda value: value if isinstance(value, str) else value.name_,
)
async def test_same_checks_for_a_free_value(comp, index, first, start_fuzz):
    """
    一个没人占的 unique 值，先读空一次，再用内核不收的写法（给了 `_group`）、走 Python 版读一次，然后插入它。第二次靠第一次
    留下的记录返回，内核留的记录要够 Python 版用：缺了东西，提交时的检查就和全程用 Python 版的不一样
    """
    fuzz = start_fuzz(0)
    await fuzz.reset()
    values = fuzz.script.new_values(comp, clash=False)
    if comp is Unit:
        values["name"] = "zz"  # 开头的 [ ( 对 range 有别的意思
    value, group = values[index], {c: values[c] for c in comp.index_groups_[index]}
    if first == "get":
        asked = {index: value, **group}
    else:
        asked = {index: (value, value), **group, "phantom_check": False}
    await _one_transaction(
        fuzz,
        ("call", comp, first, (), asked),
        ("call", comp, "get", (index, value), {"_group": group or None}),
        ("insert", comp, -7, values),
    )


@pytest.mark.filterwarnings("ignore")
async def test_same_record_when_the_row_is_just_gone(start_fuzz):
    """
    unique 点查在索引里读到了一行，取行之前它被别的事务删了：返回 None，留下读空的记录。再查一次靠记录返回，补登记的观察要和
    Python 版的一样
    """
    fuzz = start_fuzz(0)
    await fuzz.reset()
    row = fuzz.script.rows[Unit][0]
    get: Op = ("call", Unit, "get", (), {"name": row["name"]})
    steal: Op = ("others", Unit, [(row["id"], None)], 77)
    await _one_transaction(
        fuzz,
        ("during", get, "before", "HGETALL", 0, [steal]),
        get,
        ("insert", Unit, -7, fuzz.script.new_values(Unit, clash=False)),
    )


async def _each_alone(fuzz: Fuzz, before: list[Op], ops: list[Op]) -> None:
    """ops 里每一步单独一个事务，都先做一遍 before"""
    for op in ops:
        fuzz.trace.clear()
        for side in fuzz.sides:
            side.held.clear()
            await side.session.__aenter__()
        for step in (*before, op):
            await fuzz.both(step)
        fuzz.same_cache()
        for side in fuzz.sides:
            side.session.discard()


@pytest.mark.filterwarnings("ignore")
@pytest.mark.parametrize("comp", list(UNIQUE), ids=lambda comp: comp.name_)
async def test_same_misshapen_rows(comp, start_fuzz):
    """
    交给 insert、update 的根本不是一行，是别的组件的行，或者类型一样、布局却不一样的行：两份要么都收、收下的一样，要么都
    报错、不动缓存。按这个组件的布局硬读的话，读到的是乱码，还会越界
    """
    fuzz = start_fuzz(0)
    await fuzz.reset()
    stored = fuzz.script.rows[comp][0]
    new = {"id": -8, "_version": 0, **fuzz.script.new_values(comp, clash=False)}
    writes: list[Op] = [
        ("put", comp, method, (), values, shape)
        for values in (new, stored | {"note": 77})
        for method in ("insert", "update")
        for shape in SHAPES
    ]
    before: list[Op] = [("call", comp, "get_by_id", (stored["id"],), {})]
    await _each_alone(fuzz, before, writes)


@pytest.mark.filterwarnings("ignore")
@pytest.mark.parametrize("comp", list(UNIQUE), ids=lambda comp: comp.name_)
async def test_same_writes(comp, start_fuzz):
    """insert、update、delete、is_unique_conflicts：各种来历的行，撞上各种来历的值，主键、版本号、提交序号不对的"""
    fuzz = start_fuzz(0)
    await fuzz.reset()
    script = fuzz.script

    def fresh(row_id: int) -> Values:
        """没人用过的一行值，和前面几次的也不撞"""
        values = {"id": row_id, "_version": 0, **script.new_values(comp, clash=False)}
        script.cast[comp].append(values)
        return values

    def unique_part(row: Values) -> Values:
        return {
            col: row[col]
            for name in UNIQUE[comp]
            for col in (*comp.index_groups_[name], name)
        }

    # 特别大的 id 换成 float 就不是原来那个了
    small = (row for row in script.rows[comp] if abs(row["id"]) < 2**53)
    stored, unread, dropped, moved, raced = itertools.islice(small, 5)
    inserted, new, late, away, taken = map(fresh, (-7, -8, -9, 0, 0))
    unique = UNIQUE[comp][-1]
    group = {col: late[col] for col in comp.index_groups_[unique]}
    # 读空过的值，之后被别的事务占了；读过的一行，之后被别的事务改成了别的值。下一个事务开始时先还原
    intrude = "others", comp, [(-9, late), (raced["id"], unique_part(taken))], 77
    before: list[Op] = [
        ("others", comp, [(-9, None), (raced["id"], unique_part(raced))], 77),
        ("call", comp, "get_by_id", (stored["id"],), {}),
        ("insert", comp, -7, {k: v for k, v in inserted.items() if k != "id"}),
        ("drop", comp, dropped["id"]),
        ("edit", comp, moved["id"], unique_part(away)),
        ("call", comp, "get", (unique, late[unique], group or None), {}),
        ("call", comp, "get_by_id", (raced["id"],), {}),
        intrude,
    ]
    other_id = {"id": -8, "_version": 0}
    rows = [
        new, new | {"id": 0}, new | {"_version": 1}, new | unique_part(taken),
        inserted | {"note": 77}, inserted | other_id,
        stored, stored | {"note": 77}, stored | {"_version": 88, "note": 77},
        stored | unique_part(new), stored | unique_part(inserted),
        unread | {"note": 77}, unread | other_id, dropped | {"note": 77},
        dropped | other_id, moved | other_id, late | other_id,
    ]  # fmt: skip
    if comp is Entry:
        rows = [row | {"seq": 0} if row["id"] == -8 else row for row in rows]
        rows.append(new | {"seq": 3})
        # 有号的、没有号的历史行：号改不了，没有号的能换组
        for seqs in (range(1, 99), (0,), (-3,)):
            row = next(row for row in script.rows[Entry] if row["seq"] in seqs)
            before.append(("call", Entry, "get_by_id", (row["id"],), {}))
            rows += [row | {"seq": 7}, row | {"owner": 9}]
    writes: list[Op] = [
        ("put", comp, method, args, values, "row")
        for values in rows
        for method, args in (
            ("insert", ()),
            ("update", ()),
            ("is_unique_conflicts", (True,)),
            ("is_unique_conflicts", (False,)),
        )
    ]
    for row in (stored, unread, dropped, inserted):
        for row_id in (row["id"], *_odd_values(row["id"])):
            writes.append(("delete", comp, row_id))
    await fuzz.both(intrude)
    await _each_alone(fuzz, before, writes)
