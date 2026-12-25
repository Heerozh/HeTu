"""
C++ 内核的事务缓存（core.SessionCore）与提交组装（build_commit）：随机做同一串操作，逐步和 Python 的
IdentityMap、build_commit_payload_ 比对，Python 实现是标准答案。

- test_same_calls：直接调 IdentityMap 的方法，包括 SessionRepository 不会走到的用法；
- test_same_transactions：真实的 SessionRepository 跑在内存后端上，有并发的协程，也有别的事务插进来写。

种子固定。哪一轮失败了，用 `HETU_FUZZ_SEEDS=种子:种子+1` 重放；给大的范围就是长时间的模糊测试。
"""

import asyncio
import dataclasses
import gc
import math
import os
import random
import sys
import warnings
import weakref
from collections.abc import Sequence
from contextlib import ExitStack
from functools import partial
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import msgpack
import numpy as np
import pytest
from fixtures.memory_backend import MemoryBackend, MemoryClient, MemoryStore

from hetu.common.permission import Permission
from hetu.common.snowflake_id import SnowflakeID
from hetu.data import BaseComponent, define_component, property_field
from hetu.data.backend import SessionRepository, TableReference, redis_model
from hetu.data.backend import session as session_module
from hetu.data.backend.base import BackendClient, resolve_group_
from hetu.data.backend.idmap import (
    IdentityMap,
    RangeObservation,
    RowState,
    changed_fields,
    unique_key_of_query_,
    unique_key_of_row_,
)
from hetu.data.backend.redis_model import msg_packer
from hetu.data.backend.sqlite.commit import run_commit
from hetu.native import core

pytestmark = pytest.mark.skipif(core is None, reason="没有 C++ 内核")

SnowflakeID().init(1, 0)

KINDS = ("i1", "i2", "i4", "i8", "u1", "u2", "u4", "u8", "f2", "f4", "f8",
         "<U3", "<U6", "S4", ">i4", "?", "c8")  # fmt: skip
IDS = (1, 2, 3, 4, 5, 6, 7, 8, -1, -(2**63), 2**63 - 1, 10**18 + 5)


def _seeds(default: int) -> range:
    start, _, stop = os.environ.get("HETU_FUZZ_SEEDS", f"0:{default}").partition(":")
    return range(int(start), int(stop))


# ================================ 随机的组件、随机的值 ================================


def _random_component(number: int) -> type[BaseComponent]:
    rng = random.Random(number)
    kinds = {f"f{i}": rng.choice(KINDS) for i in range(rng.randint(2, 7))}
    groupable = [name for name, kind in kinds.items() if np.dtype(kind).kind in "iuUS"]

    def groups_for(name: str) -> tuple[str, ...]:
        others = [other for other in groupable if other != name]
        if not others or rng.random() < 0.5:
            return ()
        return tuple(rng.sample(others, rng.randint(1, min(3, len(others)))))

    body: dict[str, Any] = {"__annotations__": {}}
    for name, kind in kinds.items():
        dtype = np.dtype(kind)
        options: dict[str, Any] = {"hidden": rng.random() < 0.3}
        if dtype.kind != "c" and rng.random() < 0.6:
            options |= {"index": True, "unique": rng.random() < 0.5}
            options["groupby"] = groups_for(name)
            if not options["groupby"] and not options["hidden"]:
                options["point_sub"] = rng.random() < 0.4
        default = {"U": "", "S": b"", "f": 0.0}.get(dtype.kind, 0)
        body["__annotations__"][name] = dtype.type
        body[name] = property_field(default, dtype=kind, **options)
    if rng.random() < 0.4:
        body["__annotations__"]["seq"] = np.int64
        body["seq"] = property_field(0, commit_seq=True, groupby=groups_for("seq"))
    rls: dict[str, Any] = {}
    if rng.random() < 0.4:
        judge = rng.choice(list(kinds))
        rls = {"permission": Permission.RLS, "rls_compare": ("eq", judge, "caller")}
    define = define_component(
        namespace="pytest", force=True, table_sub=rng.random() < 0.6, **rls
    )
    return define(type(f"Fuzz{number}", (BaseComponent,), body))


COMPONENTS = [_random_component(i) for i in range(60)]


def _random_value(rng: random.Random, dtype: np.dtype) -> Any:
    """取值范围故意很小：重复的值、来回改才碰得到各种冲突"""
    match dtype.kind:
        case "i" | "u":
            info = np.iinfo(dtype)
            if rng.random() < 0.1:
                return int(rng.choice((info.min, info.max)))
            return rng.randrange(4)
        case "f":
            nan = math.nan
            return rng.choice((0.0, -0.0, 1.5, 0.1, -2.5, nan, -nan, math.inf))
        case "c":
            return complex(rng.randrange(2), rng.randrange(2))
        case "U":
            return rng.choice(("", "a", "b", "中", "a\x00b", "é长" * 5))
        case _:
            return rng.choice((b"", b"a", b"\x00b", b"\xff\x00", b"abcdef"))


def _fill(rng: random.Random, row: np.record, names) -> None:
    for name in names:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            row[name] = _random_value(rng, row.dtype[name])


def _data_fields(comp: type[BaseComponent]) -> list[str]:
    """能随便改的字段：id、_version 不能改，提交序号由提交脚本写"""
    reserved = ("id", "_version", comp.commit_seq_)
    return [name for name, _prop in comp.properties_ if name not in reserved]


def _plain(value: Any) -> Any:
    """换成能直接比的东西：行比字节，NaN 也分得清"""
    match value:
        case np.void():
            return "row", type(value), value.tobytes()
        case np.ndarray():
            return "rows", type(value), value.dtype.type, value.shape, value.tobytes()
        case float() if math.isnan(value):
            return "nan"
        case RowState() | np.generic() | str() | bytes():
            return value
        case RangeObservation():
            return tuple(_plain(v) for v in dataclasses.astuple(value))
        case dict():
            return [(_plain(k), _plain(v)) for k, v in value.items()]
        case list() | tuple():
            return type(value), [_plain(v) for v in value]
        case Exception():
            return type(value), str(value)
        case _:
            return value


def _outcome(func, *args, **kwargs) -> Any:
    try:
        return func(*args, **kwargs)
    except Exception as e:  # noqa: BLE001 比的就是抛什么
        return e


# ================================ 直接调 IdentityMap 的方法 ================================


class _Calls:
    """两种实现各拿一份，每个方法都在两边各调一遍、比结果"""

    def __init__(self, seed: int, ids: Sequence[int] = IDS) -> None:
        self.seed = seed
        self.ids = ids
        self.rng = rng = random.Random(seed)
        self.py, self.native = IdentityMap(), core.SessionCore()
        self.client = MemoryClient(MemoryStore())
        comps = rng.sample(COMPONENTS, rng.randint(1, 3))
        self.refs = [TableReference(comp, "pytest", 1) for comp in comps]
        self.stranger = TableReference(comps[0], "pytest", 2)  # 不在同一个事务组
        # 数据库里的行，会被别的事务改
        self.db: dict[TableReference, dict[int, np.record]] = {}
        for ref in self.refs:
            known = rng.sample(ids, rng.randint(0, len(ids) * 2 // 3))
            self.db[ref] = {row_id: self.new_row(ref, row_id) for row_id in known}
        self.locals: list[tuple[Any, Any, TableReference, str]] = []
        self.queries: dict[tuple[TableReference, str], list[tuple]] = {}
        self.absents: list[tuple[TableReference, str, Any]] = []

    # ---- 造数据 ----

    def new_row(self, ref: TableReference, row_id: int, version=None) -> np.record:
        comp = ref.comp_cls
        row = comp.new_row(id_=row_id)
        _fill(self.rng, row, _data_fields(comp))
        if version is None:
            version = self.rng.choice((1, 7, 2**31 - 1))
            if comp.commit_seq_:
                row[comp.commit_seq_] = self.rng.randrange(4)
        row._version = version
        return row

    def ref(self) -> TableReference:
        ref = self.rng.choice(self.refs)
        # 内容一样的另一个 TableReference 也是同一张表
        return dataclasses.replace(ref) if self.rng.random() < 0.2 else ref

    def row_id(self, ref: TableReference) -> Any:
        """多半是缓存里有的"""
        cached = list(self.py._row_states.get(ref, ()))
        if cached and self.rng.random() < 0.8:
            row_id = int(self.rng.choice(cached))
        else:
            row_id = self.rng.choice(self.ids)
        return self.rng.choice((row_id, row_id, np.int64(row_id)))

    def odd_id(self, ref: TableReference) -> Any:
        odd = (2**70, -(2**64), "5", 5.0, 1.5, True, np.uint64(2**63 + 5), np.int8(3))
        return self.rng.choice((*odd, *(self.row_id(ref) for _ in range(20))))

    def index(self, ref: TableReference) -> str:
        return self.rng.choice(list(ref.comp_cls.indexes_))

    def unique(self, ref: TableReference) -> str:
        return self.rng.choice(sorted(ref.comp_cls.uniques_))

    # ---- 两边各调一遍 ----

    def both(self, name: str, *args, **kwargs) -> Any:
        want = _outcome(getattr(self.py, name), *args, **kwargs)
        got = _outcome(getattr(self.native, name), *args, **kwargs)
        assert _plain(got) == _plain(want), (name, args, kwargs)
        return want

    def step(self) -> None:
        steps = (
            (self.read_rows, 6), (self.look, 5), (self.insert, 5), (self.update, 9),
            (self.delete, 3), (self.absent, 4), (self.absent_id, 2), (self.observe, 5),
            (self.local, 5), (self.match, 3), (self.change_db, 2), (self.misuse, 1),
            (self.summary, 1),
        )  # fmt: skip
        funcs, weights = zip(*steps)
        self.rng.choices(funcs, weights)[0]()

    def read_rows(self) -> None:
        rng, ref = self.rng, self.ref()
        ids = rng.sample(list(self.db[ref]), rng.randint(0, len(self.db[ref])))
        if rng.random() < 0.9:
            ids = [i for i in ids if self.py.row_state(ref, i) is None]
        rows = [self.db[ref][i] for i in ids]
        if rows and rng.random() < 0.1:
            # 索引里有残留时，同一批里会读到不止一次；几次之间行还可能变了
            for _ in range(rng.choice((1, 1, 2))):
                rows.append(rows[-1].copy() if len(rows) > len(ids) else rows[0].copy())
                if rng.random() < 0.4:
                    _fill(rng, rows[-1], _data_fields(ref.comp_cls)[:1])
        batch: Any = np.array(rows, dtype=ref.comp_cls.dtypes)
        if len(rows) == 1 and rng.random() < 0.7:
            batch = batch[0]
        elif rng.random() < 0.1:
            batch = batch[::2]  # 不挨着的
        self.both("add_clean", ref, batch)
        batch["id"] = 99  # 缓存要是没拷贝，两边就对不上了

    def look(self) -> None:
        ref = self.ref()
        name = self.rng.choice(
            ("get", "row_state", "is_deleted", "db_row", "has_rows", "many")
        )
        if name == "has_rows":
            self.both(name, ref)
        elif name == "many":
            ids = [self.row_id(ref) for _ in range(self.rng.randrange(6))]
            self.both("lookup", ref, ids)
            self.both("has_any", ref, ids)
        else:
            self.both(name, ref, self.odd_id(ref))

    def insert(self) -> None:
        rng, ref = self.rng, self.ref()
        free = [i for i in self.ids if self.py.row_state(ref, i) is None]
        # 缓存里已经有的 id 也能插进去：SessionRepository 会拦，IdentityMap 不管
        row_id = rng.choice(free if free and rng.random() < 0.95 else self.ids)
        version = 0 if rng.random() < 0.95 else 3
        row = self.new_row(ref, row_id, version)
        self.both("add_insert", ref, row)
        row.id = 99

    def update(self) -> None:
        rng, ref = self.rng, self.ref()
        row_id = self.row_id(ref)
        row, _state = self.py.get(ref, row_id)
        if row is None:
            row = self.new_row(ref, int(row_id))
        fields = _data_fields(ref.comp_cls)
        changed = rng.sample(fields, rng.randint(0, min(3, len(fields))))
        original = self.py.db_row(ref, row_id)
        if original is not None and rng.random() < 0.3:
            for name in changed:
                row[name] = original[name]  # 改回原值
        else:
            _fill(rng, row, changed)
        if rng.random() < 0.03:
            row._version = 123
        if ref.comp_cls.commit_seq_ and rng.random() < 0.02:
            row[ref.comp_cls.commit_seq_] = 9
        self.both("update", ref, row)

    def delete(self) -> None:
        ref = self.ref()
        self.both("mark_deleted", ref, self.odd_id(ref))

    def absent(self) -> None:
        rng, ref = self.rng, self.ref()
        name = self.unique(ref) if rng.random() < 0.9 else rng.choice(("f0", "nope"))
        value: Any = self.absent_value(ref, name)
        if self.absents and rng.random() < 0.3:
            ref, name, value = rng.choice(self.absents)
        self.absents.append((ref, name, value))
        if (roll := rng.random()) < 0.5:
            seen = None
            if name in ref.comp_cls.indexes_ and rng.random() < 0.6:
                seen = self.observation(ref, name)
            self.both_with_observation("mark_absent", ref, name, value, seen=seen)
        elif roll < 0.8:
            self.both("observed_absent", ref, name, value)
        else:
            self.both("absent_observation", ref, name, value)

    def absent_value(self, ref: TableReference, name: str) -> Any:
        rng, comp = self.rng, ref.comp_cls
        if name not in comp.indexes_ or rng.random() < 0.1:
            nan = math.nan  # 同一个 NaN 对象，按 Python 的规则算同一个键
            odd = (1.5, 5.0, "太长太长太长太长", "a\x00", b"ab\x00", None, nan, 2**70)
            odd += (True, (1, 2), "\ud800", np.float32(0.1), np.str_("a"), 0.1, "5")
            return rng.choice(odd)
        row = self.new_row(ref, rng.choice(self.ids))
        if rng.random() < 0.5 and (cached := self.py._row_cache.get(ref)) is not None:
            row = rng.choice(list(cached) or [row])
        key = unique_key_of_row_(comp, name, row)
        if not isinstance(key, tuple) and rng.random() < 0.3:
            return row[name]  # numpy 标量，两种都收
        return key

    def absent_id(self) -> None:
        ref = self.ref()
        row_id = self.odd_id(ref)
        if not isinstance(row_id, (str, float)):  # 要先能转成 int
            self.both("mark_absent_id", ref, row_id)

    # ---- 区间观察 ----

    def query(self, ref: TableReference, index: str) -> tuple | None:
        """随机的查询条件 (left, right, group, group_values)。不合法的返回 None"""
        rng, comp = self.rng, ref.comp_cls
        asked = self.queries.setdefault((ref, index), [])
        if asked and rng.random() < 0.6:
            return rng.choice(asked)  # 同一个查询读几次，换着 limit、方向读
        some = rng.choice([self.new_row(ref, 1), *self.db[ref].values()])
        groups = comp.index_groups_[index]
        group = {col: some[col].item() for col in groups} or None
        dtype = comp.dtype_map_[index]
        left = some[index].item() if rng.random() < 0.6 else _random_value(rng, dtype)
        right = None if rng.random() < 0.5 else _random_value(rng, dtype)
        try:
            group_values = resolve_group_(comp, index, group)
            if right is not None and right < left:
                left, right = right, left
            self.client.zrange_args_(ref, index, left, right, False, group)
        except ValueError:
            return None
        asked.append((left, right, group, group_values))
        return asked[-1]

    def observation(self, ref: TableReference, index: str) -> RangeObservation | None:
        """对 self.db 做一次查询得到的观察，同 _range_read、count"""
        rng, client = self.rng, self.client
        if (query := self.query(ref, index)) is None:
            return None
        left, right, group, group_values = query
        desc = rng.random() < 0.4
        key, b_left, b_right, _ = client.zrange_args_(
            ref, index, left, right, desc, group
        )
        rows = np.array(list(self.db[ref].values()), dtype=ref.comp_cls.dtypes)
        lo, hi = sorted((b_left[1:], b_right[1:]))
        members = sorted(
            (m for m in client.index_sort_keys_(ref, index, rows) if lo <= m <= hi),
            reverse=desc,
        )
        point = BackendClient.point_query_value_(
            ref.comp_cls.dtype_map_[index], left, right
        )
        if point is not None:
            point = unique_key_of_query_(point, group_values)
        if rng.random() < 0.2:
            counted = RangeObservation(index, [], (b"[" + lo, b"[" + hi), [], (lo, hi))
            counted.key, counted.count = key, len(members)
            counted.point = rng.choice((None, point))
            return counted
        limit = rng.choice((-1, -1, 1, 2))
        members = members[: limit if limit > 0 else None]
        _ids, seen = client.range_observation_(
            index, key, members, b_left, b_right, limit, desc
        )
        if members and rng.random() < 0.15:
            client.shrink_observation_(seen, rng.choice(members), desc)
        seen.point = point
        seen.rows_only = rng.random() < 0.15
        seen.absent = not members and rng.random() < 0.3
        if members and rng.random() < 0.01:
            seen.missing = seen.ids[:1]
        return seen

    def both_with_observation(self, name: str, *args, seen: Any) -> None:
        """观察各给一份：SessionRepository 之后还可能改自己手里的那份"""
        copies = [
            seen and dataclasses.replace(seen, ids=[*seen.ids], members=[*seen.members])
            for _ in range(2)
        ]
        want = _outcome(getattr(self.py, name), *args, copies[0])
        got = _outcome(getattr(self.native, name), *args, copies[1])
        assert _plain(got) == _plain(want), (name, args, seen)

    def observe(self) -> None:
        rng, ref = self.rng, self.ref()
        index = self.index(ref)
        if (seen := self.observation(ref, index)) is None:
            return
        if seen.ids and rng.random() < 0.95:  # 读到的行照常放进缓存
            fresh = [i for i in seen.ids if self.py.row_state(ref, i) is None]
            if fresh:
                rows = [self.db[ref][i] for i in fresh]
                self.both("add_clean", ref, np.array(rows, dtype=rows[0].dtype))
        if not seen.expected_rows and seen.point is not None:
            snapshot = seen.absent_snapshot(seen.point)
            self.both_with_observation(
                "mark_absent", ref, index, seen.point, seen=snapshot
            )
        if rng.random() < 0.8:
            self.both_with_observation("add_range_observation", ref, seen=seen)
        if rng.random() < 0.15:
            # 再登记一次，有的差一项：完全相同的才只留一条
            changes = ({}, {"rows_only": not seen.rows_only}, {"missing": seen.ids[:1]})
            again = dataclasses.replace(seen, **rng.choice(changes))
            self.both_with_observation("add_range_observation", ref, seen=again)

    # ---- 本事务在索引上的改动 ----

    def local(self) -> None:
        rng, ref = self.rng, self.ref()
        if self.locals and rng.random() < 0.3:
            # 之前取的、没再同步过的：读库期间别的协程写了，手里这份不变
            want, got, ref, index = rng.choice(self.locals)
        else:
            index = self.index(ref)
            want = self.py.local_index(ref, index)
            got = self.native.local_index(ref, index)
            assert (got is None) == (want is None)
            if want is None:
                return
            self.locals.append((want, got, ref, index))
        assert (len(got.placed), len(got.moved)) == (len(want.placed), len(want.moved))
        assert got.placed == want.placed and got.moved == want.moved
        for row_id in self.ids:
            assert got.gone(row_id) == want.gone(row_id)
        query = self.query(ref, index)
        if query is None or rng.random() < 0.5:
            return
        left, right, group, _values = query
        lo, hi = self.client.index_query_keys_(ref, index, left, right, group=group)
        exact = [*(key for key, _id in want.placed_keys), *want.moved_keys]
        if exact and rng.random() < 0.4:  # 截断读的一端就是看到的最后一行的排序键
            lo, hi = (rng.choice((end, rng.choice(exact))) for end in (lo, hi))
        sort_keys = partial(self.client.index_sort_keys_, ref, index)
        # C++ 里自己编码的那条路，Python 版没有，结果应该一样
        for keys in (sort_keys, None) if rng.random() < 0.5 else (None, sort_keys):
            args = (lo, hi) if keys is None else (lo, hi, keys)
            placed = want.placed_between(lo, hi, sort_keys)
            assert got.placed_between(*args) == placed
            moved = want.moved_between(lo, hi, sort_keys)
            assert got.moved_between(*args) == moved
        assert got.placed_keys == want.placed_keys
        assert got.moved_keys == want.moved_keys
        assert got.placed == want.placed and got.moved == want.moved

    # ---- 按值找行 ----

    def match(self) -> None:
        rng, ref = self.rng, self.ref()
        comp = ref.comp_cls
        index = self.index(ref)
        dtype = comp.dtype_map_[index]
        some = self.new_row(ref, 1)
        if rng.random() < 0.6 and (cached := self.py._row_cache.get(ref)) is not None:
            some = rng.choice(list(cached) or [some])
        value: Any = some[index]
        if rng.random() < 0.3:
            odd = (value.item(), 1, 1.0, 0.1, "a", "a\x00", b"a", "太长太长太长太长")
            odd += (True, 2**70, -1, np.float64(0.1), np.int8(1), math.nan, None)
            value = rng.choice(odd)
        groups = comp.index_groups_[index]
        # 分组值给的是规范化过的 python 值
        group = tuple(some[col].item() for col in groups)
        self.both("match", ref, index, value, group)
        conditions = {col: some[col] for col in (*groups, index)}
        if rng.random() < 0.3:
            conditions = {
                name: some[name]
                for name in rng.sample(list(comp.dtype_map_), rng.randrange(3))
            }
        elif rng.random() < 0.3:
            conditions[index] = value
        assert dtype is not None
        self.both("filter", ref, **conditions)

    # ---- 其他 ----

    def change_db(self) -> None:
        """别的事务改了库：之后读到的和之前的对不上"""
        rng, ref = self.rng, self.ref()
        rows = self.db[ref]
        row_id = rng.choice(self.ids)
        if row_id in rows and rng.random() < 0.3:
            del rows[row_id]
        else:
            rows[row_id] = self.new_row(ref, row_id)

    def misuse(self) -> None:
        rng, ref = self.rng, self.ref()
        row = self.new_row(ref, rng.choice(self.ids), 0)
        rows = np.array([row, row], dtype=row.dtype)
        wrong = np.zeros(1, dtype=[("id", "i8"), ("_version", "i4"), ("other", "i4")])
        rng.choice((
            lambda: self.both("add_clean", self.stranger, row),
            lambda: self.both("add_insert", self.stranger, row),
            lambda: self.both("update", self.stranger, row),
            lambda: self.both("add_insert", ref, rows),
            lambda: self.both("update", ref, rows),
            lambda: self.both("add_clean", ref, wrong),
            lambda: self.both("add_clean", ref, wrong[0]),
            lambda: self.both("add_insert", ref, wrong[0]),
            lambda: self.both("update", ref, wrong[0]),
        ))()  # fmt: skip

    def summary(self) -> None:
        assert self.native.is_dirty == self.py.is_dirty
        self.both("first_reference")
        self.both("is_same_txn_group", self.ref())
        self.both("is_same_txn_group", self.stranger)
        self.both("get_commit_rows")
        self.both("get_dirty_rows")
        self.both("get_clean_rows")
        for name in ("absent_ids_to_check", "range_observations", "inconsistent_range"):
            self.both(name)
        self.both("range_observations_to_check")
        want, got = (impl.get_absent_unique_fields() for impl in (self.py, self.native))
        assert got == want
        self.payload()

    def payload(self) -> None:
        def python(idmap):
            random.seed(self.seed)
            keys, payload, seq_rows = self.client.build_commit_payload_(idmap)
            return keys, msg_packer.pack(payload), seq_rows

        def native():
            random.seed(self.seed)
            built = self.native.build_commit()
            return python(self.native) if built is None else built

        want = _outcome(python, self.py)
        assert _plain(_outcome(native)) == _plain(want)
        # Python 版读内核的缓存，结果也一样：build_commit 返回 None 时走的就是它
        assert _plain(_outcome(python, self.native)) == _plain(want)
        absent_ids = {i for ids in self.py._absent_ids.values() for i in ids}
        huge = any(not -(2**63) <= i < 2**63 for i in absent_ids)
        if not huge and not isinstance(want, Exception):
            assert self.native.build_commit() is not None  # 正常情况不该退回 Python


@pytest.fixture
def same_versions():
    """新行随机起步的版本号，两种实现从同一个随机数流里取"""

    def randrange(span: int) -> int:
        return random.getrandbits(span.bit_length() - 1)

    state = random.getstate()
    with patch.object(redis_model, "random", SimpleNamespace(randrange=randrange)):
        yield
    random.setstate(state)


@pytest.mark.parametrize("seed", _seeds(400))
def test_same_calls(seed, same_versions):
    calls = _Calls(seed)
    for _ in range(calls.rng.randint(5, 60)):
        calls.step()
    calls.summary()


@pytest.mark.parametrize("seed", range(12))
def test_same_calls_with_many_rows(seed, same_versions):
    """行多了走的是另外几条路：按 id、按值找行用散列表，排好序的改动整批增删"""
    calls = _Calls(seed, ids=range(-150, 300))
    for _ in range(400):
        calls.step()
    calls.summary()


# ================================ 真实的 SessionRepository ===============================


class _Script:
    """
    一串随机的事务。做什么只由种子和前面读到的东西决定，所以两种实现跑出来的 trace 应该一字不差
    """

    def __init__(self, seed: int) -> None:
        self.rng = random.Random(seed)
        self.store = MemoryStore()
        self.backend = MemoryBackend(self.store)
        self.client = self.backend.master
        self.comps = self.rng.sample(COMPONENTS, self.rng.randint(1, 3))
        self.trace: list[Any] = []
        self.rows: list[tuple[Any, np.record]] = []  # 本事务读到过的 (repo, 行)
        self.queries: dict[Any, list[tuple]] = {}  # 本事务查过的区间

    async def run(self) -> list[Any]:
        for _ in range(8):
            self.other_transaction()
        self.client.pauses = lambda: self.rng.choice((0, 0, 1, 2, 3))
        self.client.before_read = lambda: (
            self.other_transaction() if self.rng.random() < 0.08 else None
        )
        for _ in range(self.rng.randint(1, 4)):
            await self.transaction()
        self.trace += [self.store.hashes, self.store.zsets, self.store.kv]
        return self.trace

    def other_transaction(self) -> None:
        """别的事务提交了一次。两种实现跑的时候都用 Python 版组装"""
        rng, idmap = self.rng, IdentityMap()
        ref = TableReference(rng.choice(self.comps), "pytest", 1)
        for row_id in rng.sample(IDS, rng.randint(1, 4)):
            raw = self.store.hgetall(self.client.row_key(ref, row_id))
            if not raw:
                idmap.add_insert(ref, self.random_row(ref.comp_cls, row_id))
                continue
            (row,) = self.client.rows_decode_(ref.comp_cls, [raw])
            idmap.add_clean(ref, row)
            if rng.random() < 0.4:
                idmap.mark_deleted(ref, row_id)
            else:
                self.edit(row)
                idmap.update(ref, row)
        try:
            _keys, payload, _seq_rows = self.client.build_commit_payload_(idmap)
        except ValueError:
            return  # 改了有号的行的分组列
        run_commit(self.store, msg_packer.pack(payload))  # type: ignore[arg-type]

    def random_row(self, comp: type[BaseComponent], row_id: int) -> np.record:
        row = comp.new_row(id_=row_id)
        _fill(self.rng, row, _data_fields(comp))
        return row

    def edit(self, row: np.record) -> None:
        names = [n for n in row.dtype.names or () if n not in ("id", "_version", "seq")]
        _fill(self.rng, row, self.rng.sample(names, self.rng.randint(0, 2)))

    async def transaction(self) -> None:
        rng = self.rng
        session = self.backend.session("pytest", 1)
        await session.__aenter__()
        self.rows.clear()
        self.queries.clear()
        repos = [session.using(comp) for comp in self.comps]
        for _ in range(rng.randint(1, 10)):
            together = rng.choice((1, 1, 1, 2, 4))
            await asyncio.gather(
                *(self.operation(rng.choice(repos)) for _ in range(together))
            )
        sent = len(self.client.payloads)
        # 内核组装到一半退回 Python 时已经取过几个版本号，重新播种才不会带歪后面的
        random.seed(rng.random())
        try:
            result: Any = await session.commit()
        except Exception as e:  # noqa: BLE001
            result = e
            session.discard()
        self.trace.append(("commit", _plain(result), self.client.payloads[sent:]))

    async def operation(self, repo) -> None:
        operations = (self.by_id, self.by_id, self.by_index, self.by_index, self.range_,
                      self.range_, self.count, self.insert, self.insert, self.update,
                      self.update, self.upsert, self.delete,
                      self.conflicts)  # fmt: skip
        operation = self.rng.choice(operations)
        at = len(self.trace)
        self.trace.append((operation.__name__, "started"))
        try:
            result = await operation(repo)
        except Exception as e:  # noqa: BLE001 比的就是抛什么
            result = e
        self.trace[at] += (_plain(result),)
        for row in result if isinstance(result, np.ndarray) else [result]:
            if isinstance(row, np.record):
                self.rows.append((repo, row))

    def query(
        self, comp: type[BaseComponent], index: str
    ) -> tuple[Any, dict[str, Any]]:
        dtypes = comp.dtype_map_
        group = {
            c: _random_value(self.rng, dtypes[c]) for c in comp.index_groups_[index]
        }
        return _random_value(self.rng, dtypes[index]), group

    async def by_id(self, repo):
        row_id = self.rng.choice((*IDS, 2**70, np.int64(3)))
        if self.rng.random() < 0.5:
            return await repo.get_by_id(row_id)
        return await repo.get(id=row_id)

    async def by_index(self, repo):
        index = self.rng.choice(list(repo.ref.comp_cls.indexes_))
        value, group = self.query(repo.ref.comp_cls, index)
        if self.rng.random() < 0.1:
            value = self.rng.choice((1.5, "zz", "(a", 2**70, "太长太长太长太长"))
        if self.rng.random() < 0.3:
            return await repo.get(index, value, _group=group or None)
        return await repo.get(**{index: value, **group})

    def bounds(self, repo) -> tuple[str, tuple, dict[str, Any]]:
        rng = self.rng
        asked = self.queries.setdefault(repo, [])
        if asked and rng.random() < 0.4:
            return rng.choice(asked)  # 同一个查询读几次，换着 limit、方向读
        index = rng.choice(list(repo.ref.comp_cls.indexes_))
        left, group = self.query(repo.ref.comp_cls, index)
        right, _group = self.query(repo.ref.comp_cls, index)
        if index == "id":
            left, right = rng.choice(IDS), rng.choice(IDS)
        if isinstance(left, (int, float)) and rng.random() < 0.4:
            left, right = rng.choice(((-math.inf, math.inf), (left, math.inf)))
        if rng.random() < 0.3:
            right = left
        elif not isinstance(left, complex) and right < left:
            left, right = right, left
        if isinstance(left, (int, str)) and rng.random() < 0.2:
            left = f"({left}"
        asked.append((index, (left, right), group))
        return asked[-1]

    async def range_(self, repo):
        index, bounds, group = self.bounds(repo)
        return await repo.range(
            limit=self.rng.choice((-1, -1, 0, 1, 2, 3, sys.maxsize)),
            desc=self.rng.random() < 0.4,
            phantom_check=self.rng.random() < 0.7,
            **{index: bounds, **group},
        )

    async def count(self, repo):
        index, bounds, group = self.bounds(repo)
        phantom_check = self.rng.random() < 0.7
        return await repo.count(phantom_check=phantom_check, **{index: bounds, **group})

    async def insert(self, repo):
        row = self.random_row(repo.ref.comp_cls, self.rng.choice(IDS))
        await repo.insert(row)
        return row

    def known_row(self, repo) -> np.record:
        rows = [row for owner, row in self.rows if owner is repo]
        if rows and self.rng.random() < 0.95:
            row = self.rng.choice(rows)
            return row if self.rng.random() < 0.2 else row.copy()
        return self.random_row(repo.ref.comp_cls, self.rng.choice(IDS))

    async def update(self, repo):
        row = self.known_row(repo)
        self.edit(row)
        await repo.update(row)
        return row

    async def upsert(self, repo):
        index = self.rng.choice(sorted(repo.ref.comp_cls.uniques_))
        value, group = self.query(repo.ref.comp_cls, index)
        row_id = self.rng.choice(IDS)
        async with repo.upsert(**{index: value, **group}) as row:
            found = row.copy()
            if index != "id" and row._version == 0:
                row.id = found.id = row_id  # 雪花号每次不一样，换成固定的
            self.edit(row)
        return found

    async def delete(self, repo):
        row_id = self.known_row(repo).id
        repo.delete(row_id)

    async def conflicts(self, repo):
        return await repo.is_unique_conflicts(
            self.known_row(repo), insert=self.rng.random() < 0.5
        )


async def _run_script(seed: int, native: bool) -> list[Any]:
    with ExitStack() as stack:
        if not native:
            stack.enter_context(patch.object(session_module, "core", None))
        random.seed(seed)
        return await _Script(seed).run()


@pytest.mark.parametrize("seed", _seeds(400))
async def test_same_transactions(seed, same_versions):
    want = await _run_script(seed, native=False)
    got = await _run_script(seed, native=True)
    for i, (a, b) in enumerate(zip(want, got, strict=False)):
        assert b == a, f"第 {i} 步，前面是 {want[max(0, i - 5) : i]}"
    assert len(got) == len(want)


# ================================ 固定的用例 ================================


@define_component(namespace="pytest", force=True)
class Hero(BaseComponent):
    name: str = property_field("", dtype="<U8", unique=True)
    raw: bytes = property_field(b"", dtype="S4", unique=True)
    power: np.float64 = property_field(0.0, unique=True)
    guild: np.int64 = property_field(0, index=True)
    slot: np.int32 = property_field(0, unique=True, groupby="guild")
    gold: np.int64 = property_field(0)


HERO = TableReference(Hero, "pytest", 1)
CLIENT = MemoryClient(MemoryStore())


def _hero(row_id: int, version: int = 1, **values: Any) -> np.record:
    row = Hero.new_row(id_=row_id)
    row.name, row.raw, row.power, row.slot = (
        f"n{row_id}",
        b"%d" % row_id,
        row_id,
        row_id,
    )
    row._version = version
    for name, value in values.items():
        row[name] = value
    return row


def _both() -> tuple[Any, Any]:
    return IdentityMap(), core.SessionCore()


def _payload(idmap: Any) -> list:
    """解开的 payload。两种实现的随机版本号从同一个数起"""
    random.seed(1)
    if isinstance(idmap, IdentityMap):
        return CLIENT.build_commit_payload_(idmap)[1]
    return msgpack.unpackb(idmap.build_commit()[1], unicode_errors="surrogateescape")


def _as_text(payload: list) -> list:
    """Python 组装的 payload 换成解包之后的样子：bytes 都成了 str"""
    packed = msg_packer.pack(payload)
    return msgpack.unpackb(packed, unicode_errors="surrogateescape")


def test_group_is_not_settled_by_an_empty_cache():
    """缓存还空着时不能就此认定某张表属于这个事务组：之后先来的可能是别的组"""
    other = TableReference(Hero, "pytest", 2)
    for idmap in _both():
        with pytest.raises(ValueError, match="not in cache"):
            idmap.update(HERO, _hero(1))  # 断言时还没有别的表
        idmap.add_clean(other, _hero(1))
        with pytest.raises(AssertionError, match="different transaction context"):
            idmap.add_clean(HERO, _hero(1))


def test_match_with_extra_group_values():
    """分组值多给了：多的不管，同 zip"""
    for idmap in _both():
        idmap.add_clean(HERO, _hero(1, guild=7))
        for index, value, group in (
            ("slot", 1, (7, 8, 9)),
            ("slot", 1, [7]),
            ("guild", 7, (1, 2)),
        ):
            rows = idmap.match(HERO, index, value, group)
            assert rows is not None and rows["id"].tolist() == [1]


def test_reread_after_dropped_insert():
    """
    insert 又删掉的 id，之后从库里读到（别的事务刚插入）：它还在写入记录里，但和没写过一样，不算本
    事务的改动。拿原值和当前值比的话，NaN 和自己也不等，会当成改过
    """
    for idmap in _both():
        idmap.add_insert(HERO, _hero(1, 0))
        idmap.mark_deleted(HERO, 1)
        idmap.add_clean(HERO, _hero(1, power=math.nan))
        local = idmap.local_index(HERO, "power")
        assert not local.placed and not local.moved and not local.gone(1)


def test_row_read_three_times_in_one_batch():
    """
    索引里有残留时，一批里可能把同一行读到几次，每一份都有自己的排序键。行又改了要拿掉旧的排序键，
    拿掉、留下哪些都照 Python 版
    """
    keys = []
    for idmap in _both():
        rows = [_hero(1, guild=guild) for guild in (1, 2, 2)]
        idmap.add_clean(HERO, np.array(rows, dtype=Hero.dtypes))
        sort_keys = partial(CLIENT.index_sort_keys_, HERO, "guild")
        for guild in (3, 4):
            idmap.update(HERO, _hero(1, guild=guild))
            local = idmap.local_index(HERO, "guild")
            local.placed_between(b"", b"\xff", sort_keys)
            local.moved_between(b"", b"\xff", sort_keys)
        keys.append((local.placed_keys, local.moved_keys))
    assert keys[0] == keys[1]


def test_absent_point_ignores_trailing_nul(same_versions):
    r"""
    点查的值结尾带 \x00：np.bytes_ 的 item() 会去掉它，读空记录、观察里都按去掉后的算。认不出来的
    话，插入这个值之后还会多发一条本来由 unique 检查保证的 CNT
    """
    payloads = []
    for idmap in _both():
        key, lo, hi, _ = CLIENT.zrange_args_(HERO, "raw", b"\xff\x00", None, False)
        _ids, seen = CLIENT.range_observation_("raw", key, [], lo, hi, 1, False)
        seen.point = np.bytes_(b"\xff\x00")
        idmap.mark_absent(HERO, "raw", seen.point, seen.absent_snapshot(seen.point))
        assert idmap.observed_absent(HERO, "raw", b"\xff")
        idmap.add_range_observation(HERO, seen)
        idmap.add_insert(HERO, _hero(1, 0, raw=b"\xff"))
        assert idmap.range_observations_to_check() == {}
        payloads.append(_payload(idmap))
    assert payloads[1] == _as_text(payloads[0])


def test_absent_value_then_read_and_moved(same_versions):
    """
    先看到某个 unique 值没有行，后来又读到了，再把它挪给别的行：读集本身就矛盾。UNIQ 检查豁免本次要
    ZREM 的 member，证明不了当初的"没有"，区间还得单独校验
    """
    payloads = []
    for idmap in _both():
        key, lo, hi, _ = CLIENT.zrange_args_(HERO, "name", "a", None, False)
        _ids, seen = CLIENT.range_observation_("name", key, [], lo, hi, 1, False)
        seen.point = "a"
        idmap.mark_absent(HERO, "name", "a", seen)
        idmap.add_range_observation(HERO, seen)
        idmap.add_insert(HERO, _hero(2, 0, name="a"))
        assert idmap.range_observations_to_check() == {}
        idmap.add_clean(HERO, _hero(1, name="a"))
        idmap.update(HERO, _hero(1, name="b"))
        assert idmap.range_observations_to_check() == {HERO: [seen]}
        payloads.append(_payload(idmap))
    assert payloads[1] == _as_text(payloads[0])


def test_lone_surrogate(same_versions):
    """
    落单的代理字符存得进 U 列，编不成 UTF-8：查它读空照常记录，有这样的行时提交报 UnicodeEncodeError
    """
    for idmap in _both():
        idmap.mark_absent(HERO, "name", "\ud800")
        assert idmap.observed_absent(HERO, "name", "\ud800")
        assert not idmap.observed_absent(HERO, "name", "\ud801")
        idmap.add_insert(HERO, _hero(1, 0, name="\ud800"))
        with pytest.raises(UnicodeEncodeError):
            _payload(idmap)


def test_huge_absent_id(same_versions):
    """按超出 int64 的 id 读空：不会有这样的行，但不能报错，提交时照样确认它不存在"""
    payloads = []
    for idmap in _both():
        for row_id in (2**70, 5, -(2**70), 7):
            idmap.mark_absent_id(HERO, row_id)
        assert idmap.observed_absent(HERO, "id", 2**70)
        assert idmap.absent_ids_to_check() == {HERO: [-(2**70), 5, 7, 2**70]}
        idmap.add_insert(HERO, _hero(5, 0))
        if not isinstance(idmap, IdentityMap):
            assert idmap.build_commit() is None  # 少见，交给 Python 组装
        random.seed(1)
        payloads.append(CLIENT.build_commit_payload_(idmap)[1])
    assert payloads[0] == payloads[1]
    checked = [c[3] for c in payloads[0][0] if c[0] == "NX" and c[2] == "RACE"][1:]
    assert checked == [f"Hero.id id={i} observed absent" for i in (-(2**70), 7, 2**70)]


def test_long_payload(same_versions):
    """msgpack 的长度有几档写法：超过 65535 项的数组、超过 65535 字节的字符串都要对"""

    @define_component(namespace="pytest", force=True)
    class Wide(BaseComponent):
        text: str = property_field("", dtype="<U70000")

    ref = TableReference(Wide, "pytest", 1)
    packed = []
    for idmap in _both():
        for row_id, text in enumerate(("x" * 31, "x" * 32, "中" * 22000, "x" * 65536)):
            row = Wide.new_row(id_=row_id)
            row.text = text
            idmap.add_insert(ref, row)
        random.seed(1)
        if isinstance(idmap, IdentityMap):
            packed.append(msg_packer.pack(CLIENT.build_commit_payload_(idmap)[1]))
        else:
            packed.append(idmap.build_commit()[1])
    assert packed[0] == packed[1]

    indexed = {f"i{k}": np.int8 for k in range(9)}
    body: dict[str, Any] = {name: property_field(0, index=True) for name in indexed}
    many = define_component(namespace="pytest", force=True)(
        type("Many", (BaseComponent,), {"__annotations__": indexed, **body})
    )
    ref = TableReference(many, "pytest", 1)
    rows = np.zeros(6000, dtype=many.dtypes)
    rows["id"] = np.arange(6000)
    packed.clear()
    for idmap in _both():
        for row in rows:
            idmap.add_insert(ref, row)
        random.seed(1)
        if isinstance(idmap, IdentityMap):
            payload = CLIENT.build_commit_payload_(idmap)[1]
            assert len(payload[1]) > 65535
            packed.append(msg_packer.pack(payload))
        else:
            packed.append(idmap.build_commit()[1])
    assert packed[0] == packed[1]


def test_unique_conflict_matches_repository():
    """
    Table::unique_conflict（C++ 的 repo 用，这里经只给测试用的方法调）和
    SessionRepository._local_has_unique_conflicts 判得一样。几个索引都冲突时报哪个不要求一样
    """
    rng = random.Random(5)
    for comp in (*COMPONENTS, Hero):
        ref = TableReference(comp, "pytest", 1)
        fields = _data_fields(comp)
        for count in (4, 60):  # 行多时按散列表找
            native, python = core.SessionCore(), IdentityMap()
            for row_id in range(count):
                row = comp.new_row(id_=row_id)
                _fill(rng, row, fields)
                for idmap in (native, python):
                    idmap.add_insert(ref, row)
                if rng.random() < 0.3:
                    for idmap in (native, python):
                        idmap.mark_deleted(ref, row_id)
            session = SimpleNamespace(idmap=python)
            repo: Any = SimpleNamespace(_session=session, ref=ref)
            conflicts = partial(SessionRepository._local_has_unique_conflicts, repo)
            affected_uniques = partial(SessionRepository._affected_uniques, repo)
            for _ in range(20):
                row = comp.new_row(id_=1000)
                _fill(rng, row, fields)
                uniques = comp.uniques_ - {"id"}
                got = native.unique_conflict(ref, row, None)
                assert (got is None) == (conflicts(row, uniques) is None)
                assert got is None or conflicts(row, {got}) == got
                # update：只查改动影响到的索引
                old, _state = python.get(ref, rng.randrange(count))
                if old is None:
                    continue
                row = old.copy()
                _fill(rng, row, rng.sample(fields, 1))
                changed = changed_fields(row, old)
                affected = affected_uniques(set(changed))
                got = native.unique_conflict(ref, row, old)
                assert (got is None) == (conflicts(row, affected) is None)
                assert got is None or got in affected


def test_native_observation_as_python_object():
    """C++ 里登记的观察，给 Python 看时造成 RangeObservation，样样都要还原"""
    bounds = (b"[a\x00", b"[c\x00\xff")
    members = [b"b\x00x", b"a\x00y"]
    full = RangeObservation("guild", [3, -1], bounds, members, (b"a\x00", b"d"))
    full.missing, full.rows_only, full.absent, full.key = [9], True, True, "a:键"
    counted = RangeObservation("name", [], bounds, [], bounds, key="k", count=0)
    for seen in (full, counted):
        copy = core.SessionCore().copy_observation(HERO, seen)
        assert copy == seen and copy is not seen
        assert type(copy) is RangeObservation


def test_observation_object_keeps_the_point():
    """点查的观察还要还原查的是什么值，类型也要对：Python 版拿它去和行里的值比"""
    rng = random.Random(3)
    bounds = (b"[a", b"[b")
    checked = 0
    for comp in COMPONENTS:
        ref = TableReference(comp, "pytest", 1)
        for index in comp.indexes_:
            kinds = [comp.dtype_map_[c] for c in (*comp.index_groups_[index], index)]
            # float16、大端的列内核自己不查，没有这样的观察
            if any(k == np.float16 or not k.isnative for k in kinds):
                continue
            for _ in range(20):
                row = comp.new_row(id_=int(rng.choice(IDS)))
                for name in comp.dtypes.names:
                    if name not in ("id", "_version"):
                        row[name] = _random_value(rng, comp.dtype_map_[name])
                key = unique_key_of_row_(comp, index, row)
                parts = key if isinstance(key, tuple) else (key,)
                if any(isinstance(v, float) and math.isnan(v) for v in parts):
                    continue  # 不算点查
                seen = RangeObservation(index, [], bounds, [], bounds, point=key)
                copy = core.SessionCore().copy_observation(ref, seen)
                assert copy == seen
                got = copy.point if isinstance(key, tuple) else (copy.point,)
                assert [type(v) for v in got] == [type(v) for v in parts]
                checked += 1
    assert checked > 1000


def test_cycles_are_collected():
    """缓存里的 Python 对象反过来引用缓存时，垃圾回收能发现这个环"""

    class Holder:
        pass

    holder = Holder()
    holder.core = core.SessionCore()  # type: ignore[attr-defined]
    holder.core.add_insert(HERO, _hero(1, 0))  # type: ignore[attr-defined]
    holder.local = holder.core.local_index(HERO, "guild")  # type: ignore[attr-defined]
    holder.core.mark_absent(HERO, "name", holder)  # type: ignore[attr-defined]
    gone = weakref.ref(holder)
    del holder
    gc.collect()
    assert gone() is None


def test_no_leaks(same_versions):
    """整个流程跑很多遍，引用计数、Python 的内存块都不涨"""
    key, lo, hi, _ = CLIENT.zrange_args_(HERO, "guild", 0, 5, False)
    clean = np.array([_hero(i) for i in range(1, 4)], dtype=Hero.dtypes)
    changed = clean[0].copy()
    changed.gold, changed.guild = 5, 9
    fresh, wrong = _hero(9, 0), _hero(1, 3)
    sort_keys = partial(CLIENT.index_sort_keys_, HERO, "guild")

    def round_() -> None:
        idmap = core.SessionCore()
        idmap.add_clean(HERO, clean)
        members = sort_keys(clean)
        ids, seen = CLIENT.range_observation_("guild", key, members, lo, hi, -1, False)
        idmap.add_range_observation(HERO, seen)
        idmap.mark_absent(HERO, "name", "nobody", seen)
        idmap.mark_absent(HERO, "name", "a name that does not fit")
        idmap.absent_observation(HERO, "name", "nobody")
        idmap.mark_absent_id(HERO, 77)
        idmap.mark_absent_id(HERO, 2**70)
        idmap.update(HERO, changed)
        idmap.add_insert(HERO, fresh)
        idmap.mark_deleted(HERO, ids[1])
        local = idmap.local_index(HERO, "guild")
        local.placed_between(b"", b"\xff", sort_keys)
        local.moved_between(b"", b"\xff")
        assert local.placed and repr(local.moved) and local.placed != {}
        idmap.get(HERO, 1)
        idmap.db_row(HERO, 1)
        idmap.lookup(HERO, [1, 2, 55])
        idmap.match(HERO, "name", "n1")
        idmap.filter(HERO, gold=1.5, name="n1")
        idmap.get_commit_rows()
        idmap.get_absent_unique_fields()
        idmap.range_observations_to_check()
        idmap.absent_ids_to_check()
        for bad in (
            lambda: idmap.add_clean(HERO, clean),
            lambda: idmap.update(HERO, wrong),
            lambda: idmap.mark_deleted(HERO, 12345),
            lambda: idmap.filter(HERO, nope=1),
            lambda: idmap.add_range_observation(HERO, None),
            lambda: local.placed_between(1, 2),
            lambda: core.SessionCore(1),
        ):
            with pytest.raises((ValueError, AssertionError, AttributeError, TypeError)):
                bad()
        assert idmap.build_commit() is None  # 有超出 int64 的 id
        small = core.SessionCore()
        small.add_clean(HERO, clean[0])
        small.update(HERO, changed)
        assert small.build_commit() is not None

    watched = (HERO, Hero, Hero.dtypes, clean, changed, fresh, None, RangeObservation)
    for _ in range(200):
        round_()
    gc.collect()
    counts, blocks = [sys.getrefcount(o) for o in watched], sys.getallocatedblocks()
    for _ in range(2000):
        round_()
    gc.collect()
    after = [sys.getrefcount(o) for o in watched]
    assert [b - a for a, b in zip(counts, after)] == pytest.approx([0] * 8, abs=3)
    assert sys.getallocatedblocks() - blocks < 1000  # 一轮漏一块就有 2000
