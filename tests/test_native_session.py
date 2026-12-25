"""
C++ 内核的事务缓存（core.SessionCore，就是 `Session.idmap`）和提交组装（build_commit），直接调它的方法。

- test_recorded_calls：随机调各个方法，包括 ctx.repo 不会走到的用法，每一步返回什么、最后组装出来的提交内容，都和录下来的
  （tests/data/native_session_calls.txt）一样。有意改了行为就重新录，见 fixtures/recorded.py；
- 其余是固定的用例。

ctx.repo 怎么用它、用得对不对，由 test_native_repo.py 拿模型比；别的固定用例在 test_backend_idmap.py。
"""

import dataclasses
import gc
import math
import random
import sys
import warnings
import weakref
from collections.abc import Sequence
from typing import Any

import msgpack
import numpy as np
import pytest
from fixtures.commit_payload import commit_payload
from fixtures.memory_backend import MemoryBackend, MemoryStore
from fixtures.recorded import Recording, recorded
from fixtures.redis_tap import Command, RedisTap
from fixtures.txn_script import IDS, RANDOM_COMPONENTS, Entry, fits
from fixtures.wire_text import WireText

from hetu.common.snowflake_id import SnowflakeID
from hetu.data import BaseComponent, define_component, property_field
from hetu.data.backend import InconsistentRangeRead, TableReference
from hetu.data.backend.base import (
    BackendClient,
    from_sortable_bytes,
    index_member_,
    index_value_bytes_,
    member_value_,
    resolve_group_,
)
from hetu.data.backend.idmap import RangeObservation, RowState
from hetu.data.backend.redis_model import RedisModelClient
from hetu.native import core

SnowflakeID().init(1, 0)

INSTANCE = "pytest"


def new_cache() -> core.SessionCore:
    return core.SessionCore()


# ================================ 随机的值 ================================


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


def _is_nan(value: Any) -> bool:
    return isinstance(value, float) and math.isnan(value)


def _value_on(comp: type[BaseComponent], index: str, row: np.record) -> Any:
    """一行在索引上的值：单列索引是值，复合索引是 (分组值…, 值)"""
    value = row[index].item()
    groups = comp.index_groups_[index]
    return (*(row[col].item() for col in groups), value) if groups else value


# ================================ 随机调各个方法 ================================


class _Calls:
    """
    随机调一串方法，每一步做了什么、返回什么记进 log。做什么只看种子和前面的返回值，所以同一个种子总是同一串
    """

    def __init__(self, seed: int, log: Recording) -> None:
        self.log = log
        self.rng = rng = random.Random(seed)
        self.cache = new_cache()
        comps = rng.sample(RANDOM_COMPONENTS, rng.randint(1, 3))
        self.wire = WireText(INSTANCE, comps)
        self.refs = [TableReference(comp, INSTANCE, 1) for comp in comps]
        self.stranger = TableReference(comps[0], INSTANCE, 2)  # 不在同一个事务组
        self.names: dict[Any, str] = {}  # 写进 log 的行、观察，第二次起只写编号
        # 库里的行，会被别的事务改
        self.db: dict[TableReference, dict[int, np.record]] = {}
        for ref in self.refs:
            known = rng.sample(IDS, rng.randint(0, len(IDS) * 2 // 3))
            self.db[ref] = {row_id: self.new_row(ref, row_id) for row_id in known}
        self.locals: list[tuple[Any, TableReference, str]] = []
        self.queries: dict[tuple[TableReference, str], list[tuple]] = {}
        self.absents: list[tuple[TableReference, str, Any]] = []

    # ---- 写进 log 的样子 ----

    def label(self, kind: str, key: Any, text: str) -> str:
        """内容第一次出现时写全、编个号，之后只写编号"""
        if key in self.names:
            return self.names[key]
        self.names[key] = f"{kind}{len(self.names) + 1}"
        return f"{self.names[key]}{{{text}}}"

    def show(self, value: Any) -> str:
        match value:
            case np.void():
                fields = zip(value.dtype.names or (), value.item())
                text = " ".join(f"{name}={item!r}" for name, item in fields)
                return self.label("行", (type(value), value.tobytes()), text)
            case np.ndarray():
                return f"[{', '.join(map(self.show, value))}]"
            case RangeObservation():
                return self.show_observation(value)
            case TableReference():
                return value.comp_cls.name_
            case RowState():
                return value.name
            case set():
                return repr(sorted(value))
            case dict():
                keys = [int(k) if isinstance(k, np.integer) else k for k in value]
                pairs = map(
                    "{}: {}".format,
                    map(self.show, keys),
                    map(self.show, value.values()),
                )
                return f"{{{', '.join(pairs)}}}"
            case list() | tuple():
                text = ", ".join(map(self.show, value))
                return f"[{text}]" if isinstance(value, list) else f"({text})"
            case type():
                return value.__name__
            case Exception():
                return f"{type(value).__name__}: {value}"
        return repr(value)

    def show_observation(self, seen: RangeObservation) -> str:
        key = seen.key.encode()
        parts = [self.wire.span(key, *seen.bounds)]
        if tuple(b"[" + end for end in seen.query) != seen.bounds:
            full = self.wire.span(key, *(b"[" + end for end in seen.query))
            parts.append(f"查的是 {full}")
        assert len(seen.members) == len(seen.ids)
        parts.append(f"读到 {self.members(seen.key, seen.members)}")
        for name in ("point", "missing", "rows_only", "count", "absent"):
            value = getattr(seen, name)
            if value is not None and value is not False and value != []:
                parts.append(f"{name}={value!r}")
        plain = dataclasses.astuple(seen)
        return self.label("观察", repr(plain), "，".join(parts))

    def members(self, key: str, members: Sequence[bytes]) -> str:
        bounds = (self.wire.bound(key.encode(), b"[" + m, True)[1] for m in members)
        return f"[{', '.join(bound[:-1] for bound in bounds)}]"

    def call(self, name: str, *args: Any, **kwargs: Any) -> Any:
        """调一个方法，记下参数和结果"""
        what = [name, *map(self.show, args)]
        what += [f"{key}={self.show(value)}" for key, value in kwargs.items()]
        try:
            result = getattr(self.cache, name)(*args, **kwargs)
        except Exception as error:  # noqa: BLE001 抛什么也是结果
            result = error
        text = self.show(result)
        self.log.step(" ".join(what), *([] if result is None else [text]))
        return result

    # ---- 造数据 ----

    def new_row(self, ref: TableReference, row_id: int, version=None) -> np.record:
        comp = ref.comp_cls
        row = comp.new_row(id_=row_id)
        _fill(self.rng, row, _data_fields(comp))
        if version is None:
            version = self.rng.choice((1, 7, 2**31 - 2, 2**31 - 1))
            if comp.commit_seq_:
                row[comp.commit_seq_] = self.rng.randrange(4)
        row._version = version
        return row

    def ref(self) -> TableReference:
        ref = self.rng.choice(self.refs)
        # 内容一样的另一个 TableReference 也是同一张表
        return dataclasses.replace(ref) if self.rng.random() < 0.2 else ref

    def cached(self, ref: TableReference) -> list[int]:
        return [i for i in IDS if self.cache.row_state(ref, i) is not None]

    def fresh(self, ref: TableReference) -> list[int]:
        return [i for i in IDS if self.cache.row_state(ref, i) is None]

    def row_id(self, ref: TableReference) -> Any:
        """多半是缓存里有的"""
        cached = self.cached(ref)
        known = cached and self.rng.random() < 0.8
        row_id = self.rng.choice(cached if known else IDS)
        return self.rng.choice((row_id, row_id, np.int64(row_id)))

    def odd_id(self, ref: TableReference) -> Any:
        odd = (2**70, -(2**64), "5", 5.0, 1.5, True, np.uint64(2**63 + 5), np.int8(3))
        return self.rng.choice((*odd, *(self.row_id(ref) for _ in range(20))))

    def index(self, ref: TableReference) -> str:
        return self.rng.choice(list(ref.comp_cls.indexes_))

    # ---- 每种方法一个 ----

    def step(self) -> None:
        steps = (
            (self.read_rows, 6), (self.look, 4), (self.insert, 5), (self.update, 9),
            (self.delete, 3), (self.absent, 4), (self.absent_id, 2), (self.observe, 5),
            (self.local, 5), (self.filter, 3), (self.conflict, 3), (self.change_db, 2),
            (self.misuse, 1), (self.summary, 1),
        )  # fmt: skip
        funcs, weights = zip(*steps)
        self.rng.choices(funcs, weights)[0]()

    def read_rows(self) -> None:
        rng, ref = self.rng, self.ref()
        ids = rng.sample(list(self.db[ref]), rng.randint(0, len(self.db[ref])))
        if rng.random() < 0.9:
            fresh = self.fresh(ref)
            ids = [i for i in ids if i in fresh]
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
        self.call("add_clean", ref, batch)
        batch["id"] = 99  # 缓存要是没拷贝，之后就对不上了

    def look(self) -> None:
        ref = self.ref()
        self.call(
            self.rng.choice(("get", "row_state", "db_row")), ref, self.odd_id(ref)
        )

    def insert(self) -> None:
        rng, ref = self.rng, self.ref()
        fresh = self.fresh(ref)
        # 缓存里已经有的 id 也能插进去：ctx.repo 会拦，缓存不管
        row_id = rng.choice(fresh if fresh and rng.random() < 0.95 else IDS)
        row = self.new_row(ref, row_id, 0 if rng.random() < 0.95 else 3)
        self.call("add_insert", ref, row)
        row.id = 99

    def update(self) -> None:
        rng, ref = self.rng, self.ref()
        row_id = self.row_id(ref)
        row, _state = self.cache.get(ref, row_id)
        if row is None:
            row = self.new_row(ref, int(row_id))
        fields = _data_fields(ref.comp_cls)
        changed = rng.sample(fields, rng.randint(0, min(3, len(fields))))
        original = self.cache.db_row(ref, row_id)
        if original is not None and rng.random() < 0.3:
            for name in changed:
                row[name] = original[name]  # 改回原值
        else:
            _fill(rng, row, changed)
        if rng.random() < 0.03:
            row._version = 123
        if ref.comp_cls.commit_seq_ and rng.random() < 0.02:
            row[ref.comp_cls.commit_seq_] = 9
        self.call("update", ref, row)

    def delete(self) -> None:
        ref = self.ref()
        self.call("mark_deleted", ref, self.odd_id(ref))

    def absent(self) -> None:
        rng, ref = self.rng, self.ref()
        name = rng.choice(sorted(ref.comp_cls.uniques_))
        value = self.absent_value(ref, name)
        if self.absents and rng.random() < 0.3:
            ref, name, value = rng.choice(self.absents)
        if value is None:
            return
        self.absents.append((ref, name, value))
        if (roll := rng.random()) < 0.5:
            seen = self.observation(ref, name) if rng.random() < 0.6 else None
            self.call("mark_absent", ref, name, value, seen)
        elif roll < 0.8:
            self.call("observed_absent", ref, name, value)
        else:
            self.call("absent_observation", ref, name, value)

    def absent_value(self, ref: TableReference, name: str) -> Any:
        rng, comp = self.rng, ref.comp_cls
        rows = [*self.cache.filter(ref), self.new_row(ref, rng.choice(IDS))]
        row = rng.choice(rows if rng.random() < 0.5 else rows[-1:])
        value = _value_on(comp, name, row)
        if any(map(_is_nan, value if isinstance(value, tuple) else (value,))):
            return None  # 没有行会等于 NaN，不会登记读空
        if not isinstance(value, tuple) and rng.random() < 0.3:
            return row[name]  # numpy 标量，两种都收
        return value

    def absent_id(self) -> None:
        ref = self.ref()
        self.call("mark_absent_id", ref, int(self.row_id(ref)))

    # ---- 区间观察 ----

    def query(self, ref: TableReference, index: str) -> tuple | None:
        """随机的查询条件 (左, 右, 分组值)。不合法的返回 None"""
        rng, comp = self.rng, ref.comp_cls
        asked = self.queries.setdefault((ref, index), [])
        if asked and rng.random() < 0.6:
            return rng.choice(asked)  # 同一个查询读几次，换着 limit、方向读
        some = rng.choice([self.new_row(ref, 1), *self.db[ref].values()])
        group = {col: some[col].item() for col in comp.index_groups_[index]} or None
        dtype = comp.dtype_map_[index]
        left = some[index].item() if rng.random() < 0.6 else _random_value(rng, dtype)
        right = None if rng.random() < 0.5 else _random_value(rng, dtype)
        if right is None and not fits(comp, index, left):
            return None  # 放不进列里的值不会登记读空
        try:
            if right is not None and right < left:
                left, right = right, left
            RedisModelClient.zrange_args_(ref, index, left, right, False, group)
        except ValueError:
            return None
        asked.append((left, right, group))
        return asked[-1]

    def observation(self, ref: TableReference, index: str) -> RangeObservation | None:
        """对 self.db 查一次索引得到的观察，同 range、count"""
        rng, comp = self.rng, ref.comp_cls
        if (query := self.query(ref, index)) is None:
            return None
        left, right, group = query
        desc = rng.random() < 0.4
        zrange = RedisModelClient.zrange_args_
        key, low, high, _empty = zrange(ref, index, left, right, False, group)
        members = {
            index_member_(index_value_bytes_(comp, index, row), row_id): row_id
            for row_id, row in self.db[ref].items()
        }
        found = sorted((m for m in members if low[1:] <= m <= high[1:]), reverse=desc)
        point = BackendClient.point_query_value_(comp.dtype_map_[index], left, right)
        if point is not None:
            point = (*resolve_group_(comp, index, group), point.item())
            point = point if group else point[0]
        seen = RangeObservation(index, [], (low, high), [], (low[1:], high[1:]))
        seen.key, seen.point = key, point
        if rng.random() < 0.2:
            seen.count = len(found)
            seen.point = rng.choice((None, point))
            return seen
        limit = rng.choice((len(found), len(found), 1, 2))
        if found and rng.random() < 0.15:  # 合并本事务的行时又收窄了
            limit = rng.randint(1, len(found))
        if 0 < limit <= len(found):  # 没读全的只看到最后这一行为止
            found = found[:limit]
            last = b"[" + found[-1]
            seen.bounds = (last, high) if desc else (low, last)
        seen.members = found
        seen.ids = [members[member] for member in found]
        seen.rows_only = rng.random() < 0.15
        seen.absent = not found and rng.random() < 0.3
        if found and rng.random() < 0.01:
            seen.missing = seen.ids[:1]
        return seen

    def observe(self) -> None:
        rng, ref = self.rng, self.ref()
        index = self.index(ref)
        if (seen := self.observation(ref, index)) is None:
            return
        if seen.ids and rng.random() < 0.95:  # 读到的行照常放进缓存
            fresh = self.fresh(ref)
            if rows := [self.db[ref][i] for i in seen.ids if i in fresh]:
                self.call("add_clean", ref, np.array(rows, dtype=rows[0].dtype))
        if not (seen.ids or seen.count) and seen.point is not None:
            snapshot = dataclasses.replace(
                seen, missing=[], rows_only=False, count=None, absent=True
            )
            self.call("mark_absent", ref, index, seen.point, snapshot)
        if rng.random() < 0.8:
            self.call("add_range_observation", ref, seen)
        if rng.random() < 0.15:
            # 再登记一次，有的差一项：完全相同的才只留一条
            changes = ({}, {"rows_only": not seen.rows_only}, {"missing": seen.ids[:1]})
            again = dataclasses.replace(seen, **rng.choice(changes))
            self.call("add_range_observation", ref, again)

    # ---- 本事务在索引上的改动 ----

    def local(self) -> None:
        rng, ref = self.rng, self.ref()
        if self.locals and rng.random() < 0.3:
            # 之前取的、没再同步过的：读库期间别的协程写了，手里这份不变
            local, ref, index = rng.choice(self.locals)
        else:
            index = self.index(ref)
            local = self.cache.local_index(ref, index)
            if local is None:
                return
            self.locals.append((local, ref, index))
        gone = [row_id for row_id in IDS if local.gone(row_id)]
        lines = [f"放进来 {len(local.placed)}，走了 {len(local.moved)}，不算数 {gone}"]
        query = self.query(ref, index)
        if query is not None and rng.random() < 0.5:
            left, right, group = query
            args = RedisModelClient.zrange_args_(ref, index, left, right, False, group)
            key, low, high = args[0], args[1][1:], args[2][1:]
            exact = [*(member for member, _id in local.placed_keys), *local.moved_keys]
            exact = [member for member in exact if low <= member <= high]
            if exact and rng.random() < 0.4:  # 截断读的一端就是看到的最后一行
                low, high = rng.choice(((low, exact[-1]), (exact[0], high)))
            placed = local.placed_between(low, high)
            assert all(row_id == _id_of(member) for member, row_id in placed)
            text = self.members(key, [member for member, _id in placed])
            span = self.wire.span(key.encode(), b"[" + low, b"[" + high)
            left_in = local.moved_between(low, high)
            lines.append(f"在 {span} 里：放进来 {text}，走了 {left_in} 行")
        self.log.step(f"local_index {ref.comp_cls.name_} {index}", *lines)

    # ---- 按值找行 ----

    def filter(self) -> None:
        rng, ref = self.rng, self.ref()
        comp = ref.comp_cls
        some = rng.choice([*self.cache.filter(ref), self.new_row(ref, 1)])
        if rng.random() < 0.4:
            names = rng.sample(list(comp.dtype_map_), rng.randrange(3))
        else:
            index = self.index(ref)
            names = [*comp.index_groups_[index], index]
        conditions: dict[str, Any] = {name: some[name] for name in names}
        if names and rng.random() < 0.3:
            value = some[names[-1]]
            odd = (value.item(), 1, 1.0, 0.1, "a", "a\x00", b"a", "太长太长太长太长")
            odd += (True, 2**70, -1, np.float64(0.1), np.int8(1), math.nan, None)
            conditions[names[-1]] = rng.choice(odd)
        self.call("filter", ref, **conditions)

    def conflict(self) -> None:
        """insert 查全部 unique 索引，update 只查改动影响到的"""
        rng, ref = self.rng, self.ref()
        row = self.new_row(ref, 1000)
        rows = [*self.cache.filter(ref)]
        old = None
        if rows and rng.random() < 0.5:
            old = rng.choice(rows)
            row = old.copy()
            _fill(rng, row, rng.sample(_data_fields(ref.comp_cls), 1))
        self.call("unique_conflict", ref, row, old)

    # ---- 其他 ----

    def change_db(self) -> None:
        """别的事务改了库：之后读到的和之前的对不上"""
        rng, ref = self.rng, self.ref()
        rows = self.db[ref]
        row_id = rng.choice(IDS)
        if row_id in rows and rng.random() < 0.3:
            del rows[row_id]
        else:
            rows[row_id] = self.new_row(ref, row_id)

    def misuse(self) -> None:
        rng, ref = self.rng, self.ref()
        row = self.new_row(ref, rng.choice(IDS), 0)
        rows = np.array([row, row], dtype=row.dtype)
        wrong = np.zeros(1, dtype=[("id", "i8"), ("_version", "i4"), ("other", "i4")])
        # 别的事务组的表，在缓存空着的时候来是可以的
        other = ref if self.cache.first_reference() is None else self.stranger
        name, *args = rng.choice((
            ("add_clean", other, row), ("add_insert", other, row),
            ("update", other, row), ("add_insert", ref, rows),
            ("update", ref, rows), ("add_clean", ref, wrong),
            ("add_clean", ref, wrong[0]),
            ("add_insert", ref, wrong[0]),
            ("update", ref, wrong[0]),
        ))  # fmt: skip
        self.call(name, *args)

    def summary(self) -> None:
        """整个缓存的样子，和现在提交的话会发什么"""
        lines = [f"is_dirty {self.cache.is_dirty}"]
        for name in (
            "first_reference", "get_dirty_rows", "get_clean_rows",
            "absent_ids_to_check", "get_absent_unique_fields", "range_observations",
            "range_observations_to_check",
        ):  # fmt: skip
            found = getattr(self.cache, name)()
            if isinstance(found, dict):
                for ref, value in found.items():
                    lines.append(f"{name} {self.show(ref)} {self.show(value)}")
            else:
                lines.append(f"{name} {self.show(found)}")
        try:
            built = self.cache.build_commit()
        except Exception as error:  # noqa: BLE001
            lines.append(self.show(error))
        else:
            if built is not None:
                (key,), packed, numbers = built
                lines.append(f"提交，和 {self.wire.row(key.encode())} 同一个节点")
                lines += self.wire.payload(packed)
                lines += [f"要发号的行 {self.show(pair)}" for pair in numbers]
        self.log.step("现在的样子", *lines)


def _id_of(member: bytes) -> int:
    return int(member[-16:], 16) - 2**63


# 挑法同 test_native_repo.py 的 RECORDED_SEEDS
RECORDED_SEEDS = (
    2, 28, 37, 47, 60, 94, 104, 114, 134, 176, 212, 298, 347, 363, 372, 374, 404, 431, 468, 538,
    557, 559, 583, 597, 612, 615, 644, 665, 680, 703, 717, 725, 797, 803, 815, 836, 866, 897, 939,
    940, 966, 1037, 1075, 1082, 1106, 1180, 1214, 1217, 1218, 1245, 1268, 1272, 1373, 1375, 1397,
    1473,
)  # fmt: skip


@pytest.mark.parametrize("seed", RECORDED_SEEDS)
def test_recorded_calls(seed):
    with recorded("native_session_calls", f"种子 {seed}") as log:
        calls = _Calls(seed, log)
        for _ in range(calls.rng.randint(5, 60)):
            calls.step()
        calls.summary()


# ================================ 很多行 ================================


def _member(comp: type[BaseComponent], index: str, row: np.record | None) -> bytes:
    """这一行在索引里的那一项。没有这一行的是空的"""
    if row is None:
        return b""
    return index_member_(index_value_bytes_(comp, index, row), int(row.id))


class _ManyRows:
    """一个缓存，和两个记着每行读到时、现在各是什么样的普通 dict"""

    def __init__(self, rng: random.Random) -> None:
        self.rng = rng
        self.comp = rng.choice(RANDOM_COMPONENTS)
        self.ref = TableReference(self.comp, INSTANCE, 1)
        self.fields = _data_fields(self.comp)
        self.cache = core.SessionCore()
        self.clean: dict[int, np.record] = {}
        self.now: dict[int, np.record | None] = {}  # 删掉的是 None
        self.unused = rng.sample(range(-200, 400), 600)

    def new_row(self, version: int) -> np.record:
        row = self.comp.new_row(id_=self.unused.pop())
        _fill(self.rng, row, self.fields)
        row._version = version
        return row

    def step(self) -> None:
        rng, ref = self.rng, self.ref
        alive = [row_id for row_id, row in self.now.items() if row is not None]
        roll = rng.random()
        if roll < 0.1 or not alive:
            rows = [self.new_row(1) for _ in range(rng.choice((1, 2, 20)))]
            self.cache.add_clean(ref, np.array(rows, dtype=self.comp.dtypes))
            self.clean |= {int(row.id): row for row in rows}
            self.now |= {int(row.id): row for row in rows}
        elif roll < 0.4:
            row = self.new_row(0)
            self.cache.add_insert(ref, row)
            self.now[int(row.id)] = row
        elif roll < 0.9:
            row = self.now[rng.choice(alive)].copy()  # type: ignore[union-attr]
            _fill(rng, row, rng.sample(self.fields, 1))
            self.cache.update(ref, row)
            self.now[int(row.id)] = row
        else:
            row_id = rng.choice(alive)
            self.cache.mark_deleted(ref, row_id)
            if row_id in self.clean:
                self.now[row_id] = None
            else:
                del self.now[row_id]  # 自己插入的，当它没插过

    def check_rows(self) -> None:
        """按 id、按值找到的行"""
        for row_id in self.rng.sample(range(-200, 400), 20):
            row, state = self.cache.get(self.ref, row_id)
            row = None if state is RowState.DELETE else row
            assert _bytes(row) == _bytes(self.now.get(row_id))
            assert _bytes(self.cache.db_row(self.ref, row_id)) == _bytes(
                self.clean.get(row_id)
            )
        index = self.rng.choice(list(self.comp.indexes_))
        columns = (*self.comp.index_groups_[index], index)
        alive = [row for row in self.now.values() if row is not None]
        some = self.rng.choice(alive)
        same = [row for row in alive if all(row[c] == some[c] for c in columns)]
        found = self.cache.filter(self.ref, **{name: some[name] for name in columns})
        assert sorted(found.id.tolist()) == sorted(int(row.id) for row in same)

    def check_index(self) -> None:
        """本事务让哪些行在一个索引上换了地方"""
        rng, comp = self.rng, self.comp
        index = rng.choice(list(comp.indexes_))
        moves = {}
        for row_id, row in self.now.items():
            was = _member(comp, index, self.clean.get(row_id))
            now = _member(comp, index, row)
            if was != now:
                moves[row_id] = was, now
        local = self.cache.local_index(self.ref, index)
        assert local is not None
        assert {i for i in range(-200, 400) if local.gone(i)} == moves.keys()
        ends = sorted(end for move in moves.values() for end in move if end)
        low, high = sorted(rng.choices(ends or [b""], k=2))
        assert local.placed_between(low, high) == sorted(
            (now, row_id)
            for row_id, (was, now) in moves.items()
            # 插入的行在提交序号列上还没有号，不知道会排在哪
            if now and low <= now <= high and (was or index != comp.commit_seq_)
        )
        assert local.moved_between(low, high) == sum(
            bool(was) and low <= was <= high for was, _now in moves.values()
        )


def _bytes(row: np.record | None) -> bytes | None:
    return None if row is None else row.tobytes()


@pytest.mark.parametrize("seed", range(12))
def test_many_rows(seed):
    """
    行多了走的是另外几条路：按 id、按值找行用散列表，排好序的改动整批增删。和普通的 dict 挨个算出来的比
    """
    rows = _ManyRows(random.Random(seed))
    for _ in range(300):
        rows.step()
        if rows.rng.random() < 0.1 and rows.cache.is_dirty:
            rows.check_rows()
            rows.check_index()


# ================================ 固定的用例 ================================


@define_component(namespace="pytest", force=True)
class Hero(BaseComponent):
    name: str = property_field("", dtype="<U8", unique=True)
    raw: bytes = property_field(b"", dtype="S4", unique=True)
    power: np.float64 = property_field(0.0, unique=True)
    guild: np.int64 = property_field(0, index=True)
    slot: np.int32 = property_field(0, unique=True, groupby="guild")
    gold: np.int64 = property_field(0)


HERO = TableReference(Hero, INSTANCE, 1)


def _hero(row_id: int, version: int = 1, **values: Any) -> np.record:
    row = Hero.new_row(id_=row_id)
    row.name, row.raw = f"n{row_id}", b"%d" % row_id
    row.power = row.slot = row_id
    row._version = version
    for name, value in values.items():
        row[name] = value
    return row


def _seen(index: str, left: Any, right: Any = None, rows=()) -> RangeObservation:
    """查一次 HERO 的索引、读到 rows 这几行，得到的观察"""
    key, low, high, _ = RedisModelClient.zrange_args_(HERO, index, left, right, False)
    members = [
        index_member_(index_value_bytes_(Hero, index, row), row.id) for row in rows
    ]
    ids, query = [int(row.id) for row in rows], (low[1:], high[1:])
    seen = RangeObservation(index, ids, (low, high), members, query, key=key)
    seen.point = left if right is None else None
    return seen


def _checks(cache: core.SessionCore, op: bytes) -> list[list]:
    """现在提交的话，发的检查里叫这个名字的"""
    return [check for check in commit_payload(cache)[0] if check[0] == op]


@pytest.mark.parametrize("instance, cluster", [(INSTANCE, 2), ("other", 1)])
def test_group_is_not_settled_by_an_empty_cache(instance, cluster):
    """缓存还空着时不能就此认定某张表属于这个事务组：之后先来的可能是别的组"""
    other = TableReference(Hero, instance, cluster)
    cache = core.SessionCore()
    with pytest.raises(ValueError, match="not in cache"):
        cache.update(HERO, _hero(1))  # 断言时还没有别的表
    cache.add_clean(other, _hero(1))
    for refused in (
        lambda: cache.add_clean(HERO, _hero(1)),
        lambda: cache.add_insert(HERO, _hero(1, 0)),
        lambda: cache.update(HERO, _hero(1)),
        lambda: cache.add_range_observation(HERO, _seen("guild", 1)),
    ):
        with pytest.raises(AssertionError, match="different transaction context"):
            refused()


def test_reread_after_dropped_insert():
    """
    insert 又删掉的 id，之后从库里读到（别的事务刚插入）：它还在写入记录里，但和没写过一样，不算本
    事务的改动。拿原值和当前值比的话，NaN 和自己也不等，会当成改过
    """
    cache = core.SessionCore()
    cache.add_insert(HERO, _hero(1, 0))
    cache.mark_deleted(HERO, 1)
    cache.add_clean(HERO, _hero(1, power=math.nan))
    local = cache.local_index(HERO, "power")
    assert local is not None
    assert not len(local.placed) and not len(local.moved) and not local.gone(1)


def test_row_read_three_times_in_one_batch():
    """
    索引里有残留时，一批里可能把同一行读到几次，每一份都有自己的排序键，都算在这一行头上。行又改了，拿掉哪些、留下哪些，提交时核对几次
    版本，照录下来的
    """
    wire = WireText(INSTANCE, [Hero])
    cache = new_cache()
    rows = [_hero(1, guild=guild) for guild in (1, 2, 2)]
    with recorded("native_session_calls", "一批里同一行读到三次") as log:
        cache.add_clean(HERO, np.array(rows, dtype=Hero.dtypes))
        for guild in (3, 4, 2):
            cache.update(HERO, _hero(1, guild=guild))
            local = cache.local_index(HERO, "guild")
            assert local is not None
            placed = local.placed_between(b"", b"\xff")
            gone = local.moved_between(b"", b"\xff")
            assert placed == local.placed_keys and gone == len(local.moved_keys)
            log.step(
                f"改成 {guild}",
                f"放进来的 {[_guild_of(member) for member, _ in placed]}",
                f"走了的 {[_guild_of(member) for member in local.moved_keys]}",
                *wire.payload(cache.build_commit()[1]),
            )


def _guild_of(member: bytes) -> int:
    return from_sortable_bytes(np.dtype(np.int64), member_value_(member)).item()


def test_absent_point_ignores_trailing_nul():
    r"""
    点查的值结尾带 \x00：np.bytes_ 的 item() 会去掉它，读空记录、观察里都按去掉后的算。认不出来的
    话，插入这个值之后还会多发一条本来由 unique 检查保证的 CNT
    """
    cache = core.SessionCore()
    seen = _seen("raw", b"\xff\x00")
    seen.point = np.bytes_(b"\xff\x00")
    cache.mark_absent(HERO, "raw", seen.point, seen)
    assert cache.observed_absent(HERO, "raw", b"\xff")
    cache.add_range_observation(HERO, seen)
    assert cache.range_observations_to_check() == {HERO: [seen]}
    cache.add_insert(HERO, _hero(1, 0, raw=b"\xff"))
    assert cache.range_observations_to_check() == {}
    assert _checks(cache, b"CNT") == []


@pytest.mark.parametrize("last", ["insert", "read"])
@pytest.mark.parametrize("then", ["moved", "deleted", "kept"])
def test_absent_value_then_read(then, last):
    """
    先看到某个 unique 值没有行，后来又读到了：读集本身就矛盾，区间一定得单独校验。那一行接着挪走、删掉，再把这个值给别的行，也一样：
    UNIQ 检查豁免本次要 ZREM 的 member，证明不了当初的"没有"
    """
    cache = new_cache()
    seen = _seen("name", "b")
    cache.mark_absent(HERO, "name", "b", seen)
    cache.add_range_observation(HERO, seen)

    def insert() -> None:
        if then != "kept":  # 值还被那一行占着，插不进去
            cache.add_insert(HERO, _hero(9, 0, name="b"))

    def read() -> None:
        for row_id, name in ((1, "b"), (2, "a"), (3, "z")):  # 还有别的值也腾出来了
            cache.add_clean(HERO, _hero(row_id, name=name))
            if then == "deleted":
                cache.mark_deleted(HERO, row_id)
            elif then == "moved":
                cache.update(HERO, _hero(row_id, name=f"{name}{row_id}"))
            else:
                cache.update(HERO, _hero(row_id, name=name, gold=1))

    if last == "insert":
        read()
        insert()
    else:
        insert()
        if then != "kept":
            assert cache.range_observations_to_check() == {}
            assert _checks(cache, b"CNT") == []
        read()
    assert cache.range_observations_to_check() == {HERO: [seen]}
    ((_cnt, key, low, high, count, label),) = _checks(cache, b"CNT")
    assert (key.decode(), low, high, count) == (seen.key, *seen.bounds, 0)
    assert label == b"Hero.name"


@pytest.mark.parametrize("order", [1, -1], ids=["short first", "whole first"])
def test_covered_reads_are_checked_once(order):
    """
    同一个查询读了几次、截断在不同的地方：只校验包含别的那一条。count 只保证数目，不能代替别的，也不能被代替；两次读之间行变了的
    对不上，都要校验
    """
    heroes = [_hero(i, guild=i) for i in (1, 2, 3, 4)]
    whole = _seen("guild", 0, 9, heroes)
    backwards = _seen("guild", 0, 9, heroes[::-1])
    low, high = whole.bounds
    first_two = _seen("guild", 0, 9, heroes[:2])
    first_two.bounds = low, b"[" + first_two.members[-1]
    last_two = _seen("guild", 0, 9, heroes[:1:-1])  # 倒着读的
    last_two.bounds = b"[" + last_two.members[-1], high
    counted = _seen("guild", 0, 9)
    counted.count = 4
    moved = _seen("guild", 0, 9, [heroes[0], _hero(2, guild=1)])
    moved.bounds = low, b"[" + moved.members[-1]

    def checked(*seen: RangeObservation) -> list[tuple]:
        cache = new_cache()
        cache.add_insert(HERO, _hero(9, 0))
        for one in seen[::order]:
            cache.add_range_observation(HERO, one)
        return sorted(
            (low, high, n) for _, _, low, high, n, _ in _checks(cache, b"CNT")
        )

    assert checked(first_two, last_two, whole) == [(low, high, 4)]
    assert checked(first_two, last_two, backwards) == [(low, high, 4)]
    assert checked(first_two, counted) == [
        (low, first_two.bounds[1], 2),
        (low, high, 4),
    ]
    assert checked(moved, whole) == [(low, moved.bounds[1], 2), (low, high, 4)]


def test_lone_surrogate():
    """落单的代理字符存得进 U 列，编不成 UTF-8：有这样的行时提交报 UnicodeEncodeError，不能把乱码写进库"""
    cache = core.SessionCore()
    cache.add_insert(HERO, _hero(1, 0, name="\ud800"))
    with pytest.raises(UnicodeEncodeError):
        cache.build_commit()


def test_absent_ids_are_checked_in_order():
    """按 id 读空过的，提交时按 id 从小到大确认还不存在。本事务 insert 了的由主键检查管，撞上了判竞态"""
    cache = core.SessionCore()
    for row_id in (2**63 - 1, 5, -(2**63), 7, 5):
        cache.mark_absent_id(HERO, row_id)
    assert cache.absent_ids_to_check() == {HERO: [-(2**63), 5, 7, 2**63 - 1]}
    cache.add_insert(HERO, _hero(5, 0))
    assert cache.absent_ids_to_check() == {HERO: [-(2**63), 7, 2**63 - 1]}
    checks = [(code, label) for _nx, _key, code, label in _checks(cache, b"NX")]
    assert checks == [
        (b"RACE", b"Hero.id id=5 insert"),
        *(
            (b"RACE", b"Hero.id id=%d observed absent" % row_id)
            for row_id in (-(2**63), 7, 2**63 - 1)
        ),
    ]


def _fields(cache: core.SessionCore) -> list[dict[bytes, bytes]]:
    """提交时写的各行 {字段: 值}。顺便确认打包用的是最短的写法"""
    built = cache.build_commit()
    assert built is not None
    payload = msgpack.unpackb(built[1], raw=True)
    assert msgpack.packb(payload, use_bin_type=False) == built[1]
    hsets = [push[2:] for push in payload[1] if push[0] == b"HSET"]
    return [dict(zip(push[::2], push[1::2], strict=True)) for push in hsets]


def test_numbers_are_only_given_by_the_commit():
    """
    提交序号只能由提交脚本发，有号的行不能换组：绕过 repo 直接改缓存的，组装提交时报错。没有号的行是加这一列之前就有的，可以换组
    """
    ref = TableReference(Entry, INSTANCE, 1)

    def cache_with(number: int, **changes: int) -> core.SessionCore:
        row = Entry.new_row(id_=1)
        row._version, row.seq = 1, number
        cache = new_cache()
        cache.add_clean(ref, row)
        for name, value in changes.items():
            row[name] = value
        cache.update(ref, row)
        return cache

    assert _fields(cache_with(0, owner=2)) == [{b"_version": b"2", b"owner": b"2"}]
    for refused in (cache_with(0, seq=5), cache_with(1, seq=5), cache_with(1, owner=2)):
        with pytest.raises(ValueError, match="commit_seq"):
            refused.build_commit()


def test_float32_text():
    """float32 的列，插入时照 float64 写，只改这一列时照 float32 写：读回来都是同一个数。沿用的是最早 Python 实现的写法"""

    @define_component(namespace="pytest", force=True)
    class Light(BaseComponent):
        heat: np.float32 = property_field(0)

    ref = TableReference(Light, INSTANCE, 1)
    row = Light.new_row(id_=1)
    row.heat = 0.1
    cache = core.SessionCore()
    cache.add_insert(ref, row)
    assert _fields(cache)[0][b"heat"] == b"0.10000000149011612"
    row._version = 1
    cache = core.SessionCore()
    cache.add_clean(ref, row)
    row.heat = 0.2
    cache.update(ref, row)
    assert _fields(cache)[0][b"heat"] == b"0.2"


def test_long_payload():
    """msgpack 的长度有几档写法：超过 65535 项的数组、超过 65535 字节的字符串都要对"""

    @define_component(namespace="pytest", force=True)
    class Wide(BaseComponent):
        text: str = property_field("", dtype="<U70000")

    ref = TableReference(Wide, INSTANCE, 1)
    cache = core.SessionCore()
    texts = ("x" * 31, "x" * 32, "x" * 255, "x" * 256, "中" * 22000, "x" * 65536)
    for row_id, text in enumerate(texts):
        row = Wide.new_row(id_=row_id)
        row.text = text
        cache.add_insert(ref, row)
    assert [row[b"text"].decode() for row in _fields(cache)] == [*texts]

    indexed = {f"i{k}": np.int8 for k in range(9)}
    body: dict[str, Any] = {name: property_field(0, index=True) for name in indexed}
    many = define_component(namespace="pytest", force=True)(
        type("Many", (BaseComponent,), {"__annotations__": indexed, **body})
    )
    ref = TableReference(many, INSTANCE, 1)
    rows = np.zeros(6000, dtype=many.dtypes)
    rows["id"] = np.arange(6000)
    cache = core.SessionCore()
    for row in rows:
        cache.add_insert(ref, row)
    assert [int(row[b"id"]) for row in _fields(cache)] == [*range(6000)]
    assert len(commit_payload(cache)[1]) == 6000 * (1 + len(many.indexes_))


@pytest.mark.parametrize("length", [1, 32, 33, 60])
def test_value_channel_name(length):
    """
    值频道的名字里是值的编码，长的换成摘要。订阅的那边在 Python 里算这个名字，和提交时发的对不上就收不到通知
    """

    @define_component(namespace="pytest", force=True)
    class Note(BaseComponent):
        title: str = property_field("", dtype="<U60", unique=True, point_sub=True)

    ref = TableReference(Note, INSTANCE, 1)
    row = Note.new_row(id_=1)
    row.title = title = "x" * length
    cache = new_cache()
    cache.add_insert(ref, row)
    *_, channels = commit_payload(cache)
    client = RedisModelClient
    key = client.index_key(ref, "title")
    assert channels == [client.value_channel_(key, title.encode()).encode()]


def _taken(row: np.record, indexes: set[str], rows: list, comp) -> set[str]:
    """哪些索引上的值，rows 里已经有行占着"""
    return {
        index
        for index in indexes
        if _value_on(comp, index, row) in [_value_on(comp, index, r) for r in rows]
    }


def test_unique_conflict():
    """
    有没有别的行占着同样的 unique 值，和挨个比一遍的结果一样。几个索引都冲突时报哪个不要求一样
    """
    rng = random.Random(5)
    for comp in (*RANDOM_COMPONENTS, Hero):
        ref = TableReference(comp, INSTANCE, 1)
        fields = _data_fields(comp)
        uniques = {index for index in comp.uniques_ if index != "id"}
        for count in (4, 60):  # 行多时按散列表找
            cache, alive = core.SessionCore(), []
            for row_id in range(count):
                row = comp.new_row(id_=row_id)
                _fill(rng, row, fields)
                cache.add_insert(ref, row)
                if rng.random() < 0.3:
                    cache.mark_deleted(ref, row_id)
                else:
                    alive.append(row)

            for _ in range(20):
                row = comp.new_row(id_=1000)
                _fill(rng, row, fields)
                got = cache.unique_conflict(ref, row, None)
                assert got in (_taken(row, uniques, alive, comp) or {None})
                # update：只查改动影响到的索引，自己原来的值不算撞
                if not alive:
                    continue
                old = rng.choice(alive)
                row = old.copy()
                _fill(rng, row, rng.sample(fields, 1))
                changed = {name for name in fields if row[name] != old[name]}
                touched = {
                    index
                    for index in uniques
                    if changed & {index, *comp.index_groups_[index]}
                }
                got = cache.unique_conflict(ref, row, old)
                assert got in (_taken(row, touched, alive, comp) or {None})


async def test_observation_from_a_real_read():
    """ctx.repo 读库时登记的观察，给 Python 看的样子样样都对"""
    store = MemoryStore()
    tap = RedisTap()
    backend, others = MemoryBackend(store, tap), MemoryBackend(store)
    heroes = {i: _hero(i, 0, guild=i // 3) for i in range(1, 7)}
    async with others.session(INSTANCE, 1) as session:
        for hero in heroes.values():
            await session.using(Hero).insert(hero)

    def expected(index: str, left, right, ids, cut=False, **more) -> RangeObservation:
        seen = _seen(index, left, right, [heroes[i] for i in ids])
        if cut:  # 读满了 limit 行，只看到最后这一行为止
            seen.bounds = seen.bounds[0], b"[" + seen.members[-1]
        return dataclasses.replace(seen, **more)

    # 0 号公会是 1、2，1 号是 3、4、5，2 号是 6
    async with backend.session(INSTANCE, 1) as session:
        repo = session.using(Hero)
        await repo.get(guild=2)
        await repo.range(guild=(0, 1), limit=4)
        await repo.range(guild=(1, 2), desc=True, limit=-1)
        await repo.count(guild=(1, 1))
        assert await repo.get(slot=9, guild=1) is None
        key, low, high, _ = RedisModelClient.zrange_args_(
            HERO, "slot", 9, None, False, {"guild": 1}
        )
        nobody = RangeObservation(
            "slot", [], (low, high), [], (low[1:], high[1:]), point=(1, 9), key=key
        )
        assert session.idmap.range_observations()[HERO] == [
            expected("guild", 2, None, [6], cut=True, rows_only=True),
            expected("guild", 0, 1, [1, 2, 3, 4], cut=True),
            expected("guild", 1, 2, [6, 5, 4, 3]),
            expected("guild", 1, 1, [], count=3),
            nobody,
        ]
        absent = dataclasses.replace(nobody, absent=True)
        assert session.idmap.absent_observation(HERO, "slot", (1, 9)) == absent
        session.discard()

    async def drop_first(_command: Command) -> None:
        async with others.session(INSTANCE, 1) as other:
            assert await other.using(Hero).get(id=2) is not None
            other.using(Hero).delete(2)

    async with backend.session(INSTANCE, 1) as session:
        tap.before("HGETALL", drop_first)
        rows = await session.using(Hero).range(power=(1.5, 3.5))
        assert rows.id.tolist() == [3]
        torn = expected("power", 1.5, 3.5, [2, 3], missing=[2])
        assert session.idmap.range_observations() == {HERO: [torn]}
        session.discard()


async def test_observation_keeps_the_point():
    """点查的观察里，查的是什么值要还原出来，类型也对：单列索引是值，复合索引是 (分组值…, 值)"""
    rng = random.Random(3)
    session = MemoryBackend(MemoryStore()).session(INSTANCE, 1)
    checked = 0
    for comp in RANDOM_COMPONENTS:
        for index, groups in comp.index_groups_.items():
            kinds = [comp.dtype_map_[name] for name in (*groups, index)]
            if any(kind == np.float16 or not kind.isnative for kind in kinds):
                continue  # 这两种列少见，不还原，给的是 None
            for _ in range(5):
                row = comp.new_row(id_=int(rng.choice(IDS)))
                _fill(rng, row, _data_fields(comp))
                value = _value_on(comp, index, row)
                parts = value if groups else (value,)
                if index == "id" or any(map(_is_nan, parts)):
                    continue  # 按 id 读不登记区间，NaN 不算点查
                async with session:
                    repo = session.using(comp)
                    group = dict(zip(groups, parts)) or None
                    assert await repo.get(index, parts[-1], group) is None
                    (seen,) = session.idmap.range_observations()[repo.ref]
                    got = seen.point if groups else (seen.point,)
                    assert got == parts
                    assert [type(v) for v in got] == [type(v) for v in parts]
                    checked += 1
    assert checked > 500


def test_cycles_are_collected():
    """缓存里的 Python 对象反过来引用缓存时，垃圾回收能发现这个环"""

    class Holder:
        pass

    holder = Holder()
    cache = holder.cache = core.SessionCore()  # type: ignore[attr-defined]
    cache.add_insert(HERO, _hero(1, 0))
    holder.local = cache.local_index(HERO, "guild")  # type: ignore[attr-defined]
    seen = _seen("guild", 1)
    seen.point = holder
    cache.add_range_observation(HERO, seen)
    gone = weakref.ref(holder)
    del holder, cache, seen
    gc.collect()
    assert gone() is None


def test_no_leaks():
    """整个流程跑很多遍，引用计数、Python 的内存块都不涨"""
    clean = np.array([_hero(i) for i in range(1, 4)], dtype=Hero.dtypes)
    changed = clean[0].copy()
    changed.gold, changed.guild = 5, 9
    fresh, wrong = _hero(9, 0), _hero(1, 3)
    everyone, nobody = _seen("guild", 0, 5, clean), _seen("name", "nobody")

    def round_() -> None:
        cache = core.SessionCore()
        cache.add_clean(HERO, clean)
        cache.add_range_observation(HERO, everyone)
        cache.mark_absent(HERO, "name", "nobody", nobody)
        cache.mark_absent(HERO, "name", "a name that does not fit")
        cache.absent_observation(HERO, "name", "nobody")
        cache.mark_absent_id(HERO, 77)
        cache.update(HERO, changed)
        cache.add_insert(HERO, fresh)
        cache.mark_deleted(HERO, 2)
        local = cache.local_index(HERO, "guild")
        assert local is not None
        local.placed_between(b"", b"\xff")
        local.moved_between(b"", b"\xff")
        assert local.placed and repr(local.moved) and local.placed != {}
        cache.get(HERO, 1)
        cache.db_row(HERO, 1)
        cache.row_state(HERO, 55)
        cache.filter(HERO, gold=1.5, name="n1")
        cache.unique_conflict(HERO, wrong, changed)
        cache.get_dirty_rows()
        cache.get_clean_rows()
        cache.get_absent_unique_fields()
        cache.range_observations_to_check()
        cache.absent_ids_to_check()
        for bad in (
            lambda: cache.add_clean(HERO, clean),
            lambda: cache.update(HERO, wrong),
            lambda: cache.mark_deleted(HERO, 12345),
            lambda: cache.filter(HERO, nope=1),
            lambda: cache.mark_absent_id(HERO, 2**70),
            lambda: cache.add_range_observation(HERO, None),
            lambda: local.placed_between(1, 2),
            lambda: core.SessionCore(1),
        ):
            with pytest.raises(
                (ValueError, AssertionError, AttributeError, TypeError, OverflowError)
            ):
                bad()
        assert cache.build_commit() is not None
        torn = core.SessionCore()
        torn.add_range_observation(HERO, dataclasses.replace(everyone, missing=[2]))
        torn.add_insert(HERO, fresh)
        with pytest.raises(InconsistentRangeRead):
            torn.build_commit()

    watched = (HERO, Hero, Hero.dtypes, clean, changed, fresh, None, everyone)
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
