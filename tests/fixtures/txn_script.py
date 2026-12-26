"""
随机生成一串串事务，给 tests/test_native_repo.py 用：用到的组件、各列取什么值、每一步做什么。

每一步是一个元组：(操作的名字, 参数…)，由 txn_fuzz.py 的 `Side` 去做。做什么只看种子和模型那边读到了什么，和被测的无关，
所以同一个种子总是同一串。
"""

import itertools
import math
import random
import sys
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from functools import cache, partial
from typing import Any

import numpy as np
from fixtures.txn_model import Transaction, position, value_on

from hetu.common.permission import Permission
from hetu.data import BaseComponent, define_component, property_field
from hetu.data.backend import BackendClient
from hetu.data.backend.base import literal_bound_

type Comp = type[BaseComponent]
type Op = tuple[Any, ...]
type Values = dict[str, Any]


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


COMPONENTS: dict[Comp, int] = {Unit: 62, Entry: 26, Pair: 7, Rare: 5}
"""组件和它占的比重"""

IDS = (*range(1, 21), 0, -3, 2**63 - 1, -(2**63))
# 不唯一的列取值范围故意很小，好让不同的操作经常撞上同一个值；唯一的列要比行数多得多，不然插什么都冲突
_POOLS: dict[str, tuple] = {
    "owner": (0, 1, 2, 3, -1),
    "grade": (0, 1, 2, -128, 127),
    "score": (0.0, -0.0, 0.5, 1.5, -2.5, math.nan, math.inf),
    "code": (b"", b"a", b"ab", b"a\x00b", b"\xff", b"(a"),
    "zone": (0, 1, 2),
    "kind": ("", "a", "é"),
    "rank": (0.0, 1.0, 2.5, -1.0, -math.inf),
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

KINDS = ("i1", "i2", "i4", "i8", "u1", "u2", "u4", "u8", "f2", "f4", "f8",
         "<U3", "<U6", "S4", ">i4", "?", "c8")  # fmt: skip


def random_component(number: int) -> Comp:
    """各种类型的列、各种索引随便凑的一个组件"""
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
    body["__annotations__"]["note"] = np.int32
    body["note"] = property_field(0)
    rls: dict[str, Any] = {}
    if rng.random() < 0.4:
        judge = rng.choice(list(kinds))
        rls = {"permission": Permission.RLS, "rls_compare": ("eq", judge, "caller")}
    define = define_component(
        namespace="pytest", force=True, table_sub=rng.random() < 0.6, **rls
    )
    return define(type(f"Fuzz{number}", (BaseComponent,), body))


RANDOM_COMPONENTS = [random_component(i) for i in range(60)]


def uniques(comp: Comp) -> list[str]:
    """唯一的列，除了 id"""
    return [name for name in comp.indexes_ if name in comp.uniques_ and name != "id"]


@cache
def pool(comp: Comp, name: str) -> tuple:
    """这一列都取哪些值"""
    if comp in COMPONENTS and name in _POOLS:
        return _POOLS[name]
    dtype, many = comp.dtype_map_[name], name in comp.uniques_
    match dtype.kind:
        case "i" | "u":
            info = np.iinfo(dtype)
            return *range(120 if many else 3), int(info.min), int(info.max)
        case "f" if many:
            return tuple(i / 2 for i in range(-60, 60))
        case "f":
            return 0.0, -0.0, 0.5, -2.5, math.nan, math.inf
        case "c":
            return 0j, 1 + 0j, 1j
        case "U":
            return ("", "a", "中", "a\x00b", *(map(str, range(120)) if many else ()))
        case _:
            more = (b"%d" % i for i in range(120)) if many else ()
            return (b"", b"a", b"\x00b", b"\xff", *more)


# ================================ 查询的各种写法 ================================


def odd_values(value: Any) -> list[Any]:
    """查询条件里 value 的各种少见的写法，和差一点的、不合法的值"""
    if isinstance(value, str):
        number = int(value) if value.isdecimal() else 5
        return [np.str_(value), value + "zzzz", value.encode(), number, None]
    if isinstance(value, bytes):
        return [np.bytes_(value), value + b"\x00", value + b"zzzz", "a", "é", 5, None]
    others = [str(value), float(value), value + 0.5, np.float64(value), True, None]
    others += [np.float32(0.1), 2**70, -(2**70), math.nan, math.inf, "x", ""]
    others += [f" {value}", f"{value}.0", str(value).encode(), np.array(value)[()]]
    return others


def fits(comp: Comp, name: str, value: Any) -> bool:
    """name 这一列有没有可能等于 value。放不进列里的，没有行会等于它，查不查库没有约定"""
    dtype = comp.dtype_map_[name]
    if dtype.kind == ("U" if isinstance(value, str) else "S"):
        return np.array(value, dtype).item() == value
    if isinstance(value, float) and math.isnan(value):
        return dtype.kind == "f"
    return BackendClient.point_query_value_(dtype, value, None) is not None


def wrong_spellings(index: str, values: tuple, group: Values) -> list[tuple]:
    """查询的各种不合法的写法：(位置参数, 关键字参数)。values 是一个值，或者区间的两端"""
    value: Any = values[0] if len(values) == 1 else values
    return [
        ((), {}), ((), {"note": value}), ((), {"nope": value}), ((index,), {}),
        ((), {index: value, "note": 1}), ((), {index: value, "owner": 1, "note": 1}),
        ((None, values[0]), {}), ((index, *values), {"_group": {"note": 1}}),
        ((), {index: None}), ((index, *values), {**group, "_group": group}),
        ((index, *values, group), {}), ((), {**group, index: value, "_group": group}),
        ((index, *values), {"_group": [1]}), ((*values, index), group),
        ((index, *values), {**group, "note": 1}),
    ]  # fmt: skip


def every_question(
    comp: Comp, row: Values, indexes: Iterable[str]
) -> Iterator[tuple[Op, bool]]:
    """
    照着 row 查这几个索引，各种写法、各种参数，每一步只有一处和平常的写法不一样。第二项是 False 的，查的是列里放不下的值，见 `fits`
    """

    def mark(kind: str, bound: Any) -> Any:
        if isinstance(bound, bytes):
            return kind.encode() + bound
        return f"{kind}{bound}" if kind else bound

    for index in indexes:
        groups = comp.index_groups_[index]
        value, group = row[index], {name: row[name] for name in groups}
        points = [(asked, fits(comp, index, asked)) for asked in odd_values(value)]
        odd = [asked for asked, _fits in points]
        points.insert(0, (value, True))
        for asked, known in points:
            yield ("call", comp, "get", (), {index: asked, **group}), known
            yield ("call", comp, "get", (index, asked), group), known
            yield ("peek", comp, {index: asked, **group}), known
            for method in ("range", "count"):
                pair = {index: (asked, asked), **group}
                yield ("call", comp, method, (), pair), known
        yield ("peek", comp, {index: value, **group, "note": 1}), True
        yield ("call", comp, "get", (), {**group, index: value}), True
        yield ("call", comp, "get", (index, value, group), {}), True
        named = {"index_name": index, "query_value": value, **group}
        yield ("call", comp, "get", (), named), True

        ends = [(value, None), (None, value)]
        for asked in odd:
            ends += [(asked, value), (value, asked)]
        ends += [(mark(a, value), mark(b, value)) for a in ("", "(", "[") for b in "(["]
        if not isinstance(value, (str, bytes)):
            low, high, inf = value - 1, value + 1, math.inf
            ends += [
                (mark(a, low), mark(b, high)) for a in ("", "(", "[") for b in "(["
            ]
            ends += [(low, high), (high, low), (low, inf), (-inf, high), (-inf, inf)]
            ends += [(inf, inf), (low + 0.5, high - 0.5), (value + 0.2, value + 0.8)]
            ends += [(np.float32(low), np.float64(high))]
        for method in ("range", "count"):
            queries = [((), {index: pair, **group}) for pair in ends]
            queries += [
                ((index, value), group),
                ((index, value, value), group),
                ((index, value, value), {"_group": group or None}),
                ((index, value, value, 2, True, False, group or None), {}),
                ((), {"index_name": index, "_left": value, **group}),
                ((), {index: [value, value], **group}),
                ((), {index: (value, value, value), **group}),
                ((), {index: np.array([value, value]), **group}),
                *wrong_spellings(index, (value, value), group),
            ]
            for args, kwargs in queries:
                yield ("call", comp, method, args, kwargs), True
        for asked in (value, *odd):  # 一行都不要，参数照样得对
            nothing = {index: (asked, value), **group, "limit": 0}
            yield ("call", comp, "range", (), nothing), True
        for args, kwargs in wrong_spellings(index, (value,), group):
            yield ("call", comp, "get", args, kwargs), True
        for name in groups:
            for asked in odd_values(group[name]):
                point = {index: value, **group, name: asked}
                yield ("call", comp, "get", (), point), True
                pair = point | {index: (value, value)}
                yield ("call", comp, "range", (), pair), True


def every_option(comp: Comp, row: Values) -> Iterator[tuple[Op, bool]]:
    """limit、desc、phantom_check 的各种写法，和别的零碎。同 `every_question`"""
    whole = {"id": (-math.inf, math.inf)}
    for limit in (0, 1, 2, -1, -7, sys.maxsize, 2**63 - 2, 2**63, -(2**63) - 1, 2**70,
                  np.int64(2), np.int8(1), np.uint64(3), True, False, np.True_, 1.0,
                  np.float64(1), None, "3", (1,)):  # fmt: skip
        yield ("call", comp, "range", (), {**whole, "limit": limit}), True
    for flag in (True, False, 0, 1, 2, None, "", "x", np.True_, np.False_, 0.0):
        yield ("call", comp, "range", (), {**whole, "limit": 3, "desc": flag}), True
        for method in ("range", "count"):
            yield ("call", comp, method, (), {**whole, "phantom_check": flag}), True
    for given in (4, 5, 6):
        yield ("call", comp, "range", ("id", 1, 9, 2, True, False)[:given], {}), True
    for group in (None, {"note": 1}):
        given = "id", 1, 9, 2, True, False, group
        yield ("call", comp, "range", given, {}), True
    yield ("call", comp, "count", ("id", 1, 9, 2), {}), True
    yield ("call", comp, "count", (), {**whole, "limit": 3}), True
    yield ("call", comp, "count", (), {**whole, "desc": True}), True
    yield ("peek", comp, {}), True
    for given in ((), (row["id"], 1)):
        yield ("call", comp, "get_by_id", given, {}), True
    for name in ("row_id", "id"):
        yield ("call", comp, "get_by_id", (), {name: row["id"]}), True
    for asked in (row["id"], *odd_values(row["id"])):
        yield ("call", comp, "get_by_id", (asked,), {}), fits(comp, "id", asked)


# ================================ 生成一串操作 ================================


class Script:
    """
    一个事务只围着少数几行、两三个索引转，同一行、同一个值才会反复碰到。另有三成的事务盯着唯一的列上的一个值：读空、
    插入、删掉、挪走、别的事务来抢，各种先后都试到。提交之前多半再让别的事务动一动本事务看过的东西，贴着边动：差一点点就该冲突、
    差一点点就不该
    """

    def __init__(
        self,
        seed: int,
        comps: dict[Comp, int],
        txn: Transaction,
        held: list[tuple[Comp, Values]],
        odd: float,
    ) -> None:
        self.rng = random.Random(seed)
        self.txn = txn  # 模型那边的事务，和它手里读到过的行
        self.held = held
        # 每三个种子有一个行很多：缓存大了、本事务改得多了，走的是另外几条路
        self.big = seed % 3 == 2
        self.ids = (*range(1, 70), *IDS[20:]) if self.big else IDS
        self.versions = itertools.count(1)
        self.comps = comps
        self.rows: dict[Comp, list[Values]] = {c: [] for c in comps}  # 库里现有的
        self.cast: dict[Comp, list[Values]] = {c: [] for c in comps}  # 本事务围着转的
        self.ordered = True
        self.queue: list[Op] = []  # 已经想好的后面几步
        self.gone: list[int] = []  # 这个事务删过的 id
        self.asked_id = 0  # 最近一次查询照着写的那行
        self.odd = odd  # 写得少见、不合法的比例，按这个倍数来
        self.free_writes = (
            odd > 0
        )  # 读到一半时，同一事务的别的协程可以随便写，见 interrupted

    def chance(self, probability: float) -> bool:
        return self.rng.random() < probability

    def new_table(self, comp: Comp) -> Op:
        """一整张表的新数据"""
        rows = self.rows[comp]
        rows.clear()
        self.cast[comp].clear()
        writes = []
        for row_id in self.rng.sample(self.ids, 45 if self.big else 12):
            values = self.new_values(comp, clash=False)
            for name in uniques(comp):
                if rows and comp.index_groups_[name] and self.chance(0.3):
                    # 和别的行同一个值、不同的组
                    shared = values | {name: self.rng.choice(rows)[name]}
                    values = values if self.taken(comp, shared) else shared
            if not self.taken(comp, values):
                rows.append({"id": row_id, "seq": 0} | values)
                writes.append((row_id, values))
        # 有的表一上来版本号就是最大的，再改一次就要绕回去
        version = 2**31 - 1 if self.chance(0.2) else next(self.versions)
        return "others", comp, writes, version

    def taken(self, comp: Comp, values: Values) -> bool:
        """库里已经有行占着其中的哪个 unique 值了"""
        return any(
            value_on(comp, name, row) == value_on(comp, name, values)
            for name in uniques(comp)
            for row in self.rows[comp]
        )

    def begin(self) -> None:
        """换一个事务"""
        rng = self.rng
        self.ordered = True
        self.queue.clear()
        self.gone.clear()
        (self.main,) = rng.choices(list(self.comps), list(self.comps.values()))
        for comp, rows in self.rows.items():
            self.cast[comp] = rng.sample(rows, min(len(rows), rng.randint(1, 4)))
        self.favorites = {
            comp: rng.sample(
                list(comp.indexes_), min(len(comp.indexes_), rng.randint(1, 3))
            )
            for comp in self.comps
        }
        # 每个事务偏好不同的操作，比每一步都按同样的比例挑更容易凑出少见的组合
        self.weights = {
            kind: weight * rng.choice((0.2, 1, 1, 3))
            for kind, weight in (
                (self.read, 40), (self.insert, 9), (self.upsert, 9), (self.delete, 4),
                (self.change, 24), (self.conflicts, 2), (self.others, 6),
                (self.during, 16), (self.together, 1.5),
                (self.mass, 5 if self.big else 0.2), (self.use_master, 1),
            )
        }  # fmt: skip
        self.contest = self.chance(0.3)
        if self.contest:
            self.index = rng.choice(("id", *uniques(self.main)))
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
            comp = self.rng.choice(list(self.comps))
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

    @contextmanager
    def plain_values(self) -> Iterator[None]:
        """这期间只查列里放得下的值：放不下的，没有行会等于它，查不查库、先查什么都没有约定"""
        odd, self.odd = self.odd, 0.0
        yield
        self.odd = odd

    def read(self, comp: Comp) -> Op:
        roll = self.rng.random()
        if roll < 0.22:
            return self.by_id(comp)
        if roll < 0.48:
            return self.get(comp)
        return self.range(comp) if roll < 0.82 else self.range(comp, "count")

    def by_id(self, comp: Comp) -> Op:
        row_id: Any = self.row_id(comp)
        if self.chance(0.05 * self.odd):
            odd = (float(row_id), str(row_id), np.int64(row_id), 2**70, None, "x")
            row_id = self.rng.choice(odd)
        if self.chance(0.4):
            return "call", comp, "get_by_id", (row_id,), {}
        if self.chance(0.1):
            return "call", comp, "get", ("id", row_id), {}
        return "call", comp, "get", (), {"id": row_id}

    def get(self, comp: Comp) -> Op:
        row, index = self.some_row(comp), self.some_index(comp)
        value = self.asked(comp, index, row, odd=0.08)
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
                odd = (True, 1.0, None, "3") if self.odd else ()
                options["limit"] = rng.choice((0, 0, -7, np.int64(2), np.int8(1), *odd))
            if self.chance(0.4):
                options["desc"] = True if self.chance(0.95) else rng.choice((0, 1))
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
        with self.plain_values():
            return self.interrupted(comp)

    def interrupted(self, comp: Comp) -> Op:
        """
        一次读收发到一半时插进别的操作。

        只插同一个事务的别的协程时，随便写什么：库没变，读完那一刻该看到什么是定的。别的事务也在写的话，查索引的读可能要从头再读，
        读到的是前后哪一刻的库没有约定；所以那时只改没有索引的列，读全的才删行。按 id 读、count 没有这个限制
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
        meanwhile: list[Op] = []
        if self.free_writes and self.chance(0.5):
            for _ in range(rng.choice((1, 1, 1, 2, 3))):
                row_id = target if self.chance(0.5) else self.row_id(comp)
                meanwhile.append(self.sibling(comp, row_id))
            point = rng.choice(("before", "after"))
            skip = rng.choice((0, 0, 0, 1)) if command == "HGETALL" else 0
            return "during", op, point, command, skip, meanwhile
        kinds = ("read", "read", "others", "others", "edit", "drop", "insert")
        for _ in range(rng.choice((1, 1, 1, 2, 3))):
            kind, row_id = rng.choice(kinds), self.row_id(comp)
            if self.chance(0.5):  # 冲着正在读的那行去
                row_id = target
            if kind == "read":
                meanwhile.append(self.read(comp))
            elif kind == "others":
                meanwhile.append(self.others(comp, row_id))
            elif (
                kind == "drop"
                and (free or kwargs.get("limit") == -1)
                and (
                    # 撤掉自己插入的行，库里又正好有同一个 id 的话，要从头再读
                    (comp, row_id) in self.txn.read
                    or (comp, row_id) not in self.txn.mine
                )
            ):
                meanwhile.append(("drop", comp, row_id))
            elif kind == "insert" and free:
                meanwhile.append(self.insert(comp))
            else:
                note = {"note": rng.randrange(10, 99)}
                meanwhile.append(("edit", comp, row_id, note))
        skip = rng.choice((0, 0, 0, 1)) if command == "HGETALL" else 0
        return "during", op, self.moment(comp, command), command, skip, meanwhile

    def sibling(self, comp: Comp, row_id: int) -> Op:
        """同一个事务的别的协程做一步"""
        kinds = ("read", "edit", "edit", "drop", "drop", "insert")
        match self.rng.choice(kinds):
            case "read":
                return self.read(comp)
            case "edit":
                changes = self.changes(comp)
                if (read := self.txn.read.get((comp, row_id))) and self.chance(0.3):
                    changes = {name: read[name] for name in self.new_values(comp)}
                return "edit", comp, row_id, changes
            case "drop":
                self.gone.append(row_id)
                return "drop", comp, row_id
        return self.insert(comp)

    def moment(self, comp: Comp, command: str) -> str:
        """插在 command 之前还是之后"""
        stored = self.txn.db.tables[comp]
        if command == "ZRANGE" and any(self.txn.inserted(comp, i) for i in stored):
            # 查到了被自己顶替的行，名额不够会再查一次。插在两次之间的话，看到的是后一次的库，模型只查一次
            return "before"
        return self.rng.choice(("before", "after"))

    def together(self, comp: Comp) -> Op:
        self.ordered = self.contest = False
        self.queue.clear()
        return "together", [self.read(comp) for _ in range(self.rng.randint(2, 5))]

    # ---- 写 ----

    def insert(self, comp: Comp) -> Op:
        values = self.new_values(comp)
        if comp.commit_seq_ and self.chance(0.05):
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
            self.gone.append(row["id"])
            return "delete", comp, row["id"]
        changes = self.changes(comp)
        if roll < 0.4:
            return "scribble", which, changes
        if roll < 0.43:
            changes[rng.choice(("id", "_version"))] = 5
        elif roll < 0.47:
            changes = {}
        self.cast[comp].append(row | changes)
        return "update", which, changes

    def delete(self, comp: Comp) -> Op:
        row_id: Any = self.row_id(comp)
        self.gone.append(row_id)
        if self.chance(0.1) and abs(row_id) < 2**53:
            row_id = self.rng.choice((float(row_id), np.int64(row_id), 2**70))
        return "delete", comp, row_id

    def upsert(self, comp: Comp) -> Op:
        rng = self.rng
        row, index = self.some_row(comp), rng.choice(("id", *uniques(comp)))
        if self.chance(0.04):
            index = self.some_index(comp)
        value = self.asked(comp, index, row, odd=0.04)
        if index in uniques(comp) and self.chance(0.3):
            value = self.fresh(comp, index, row)
        kwargs = {index: value} | {
            name: self.asked(comp, name, row, odd=0.04)
            for name in comp.index_groups_[index]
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
        # 自己改动的行多了、少了，查索引时多读几行的算法不一样
        tail = {
            "id": (self.row_id(comp), math.inf),
            "limit": self.rng.choice((1, 2, 5)),
        }
        self.queue = [("call", comp, "range", (), tail)]
        if self.chance(0.5):
            return "mass", comp, count, None
        # 池子之外的值，每一行都真的改了
        changes: Values = {"note": 9}
        if "owner" in comp.dtype_map_ and self.chance(0.6):
            changes = self.rng.choice(({"owner": 7}, {"owner": 3, "note": 8}))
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

    def spoil(self) -> Op | None:
        """提交之前，别的事务动一下本事务看过的，或者正要写的。动了之后还提不提交得成，由模型说"""
        rng, txn = self.rng, self.txn
        # 集合里的次序每次运行都不一样，不能拿来挑
        absent_ids = sorted(txn.absent_ids, key=lambda key: (key[0].name_, key[1]))
        targets: list[Any] = [*txn.looks, *txn.mine, *absent_ids, *txn.absent]
        if not targets:
            return None
        target = rng.choice(targets)
        if isinstance(target, tuple):
            comp, *_ = target
            if len(target) == 3:  # 读空过的值，被人占了
                index = target[1]
                columns = (*comp.index_groups_[index], index)
                taken = dict(zip(columns, target[2]))
                if not all(map(partial(fits, comp), taken, taken.values())):
                    return None  # 列里放不下，没人占得了
                row_id = taken.pop("id", self.free_id(comp))
                values = self.new_values(comp, clash=False) | taken
            else:  # 手里的行，读空过的 id
                row_id = target[1]
                values = self.new_values(comp, clash=False)
            stored = any(row["id"] == row_id for row in self.rows[comp])
            if stored:
                values = rng.choice((None, {"note": rng.randrange(10, 99)}, values))
                if values and comp.commit_seq_:
                    values = {"note": rng.randrange(10, 99)}
            writes = [(row_id, values)]
        else:
            comp = target.span.comp
            if (write := self.beside(target)) is None:
                return None
            writes = [write]
        return "others", comp, writes, next(self.versions)

    def beside(self, look: Any) -> tuple[int, Values] | None:
        """紧挨着看过的那一段的两头放一行：可能正好在里面，也可能正好在外面"""
        span = look.span
        comp, index = span.comp, span.index
        if index == comp.commit_seq_:
            return None
        used = {row["id"] for row in self.rows[comp]}
        free = [row_id for row_id in self.ids if row_id not in used]
        if not free:
            return None
        base = self.new_values(comp, clash=False)
        columns = (*comp.index_groups_[index], index)
        if span.point and not all(map(partial(fits, comp), columns, span.point)):
            return None  # 列里放不下，没人占得了
        seen = [
            row for row in self.rows[comp] if row["id"] in getattr(look, "found", ())
        ]
        if span.point:
            base |= dict(zip(columns, span.point))
        elif seen:
            base |= {name: seen[0][name] for name in comp.index_groups_[index]}
        spots = []
        for row_id in free:
            values = (row_id,) if index == "id" else (base[index], *pool(comp, index))
            for value in values:
                row = base | {"id": row_id, "seq": 0, index: value}
                spots.append((position(comp, index, row), row))
        spots.sort(key=lambda spot: spot[0])
        below = [row for at, row in spots if at < span.low]
        inside = [row for at, row in spots if span.holds(at)]
        above = [row for at, row in spots if at > span.high]
        rows = [*below[-1:], *inside[:1], *inside[-1:], *above[:1]]
        row = dict(self.rng.choice(rows))
        row.pop("seq")
        return row.pop("id"), row

    # ---- 争一个值 ----

    def fight(self) -> Op:
        """读、写、抢 self.index 上的同一个值"""
        rng, comp = self.rng, self.main
        if len(self.value) > 1 and self.chance(0.15):
            return self.collide()
        kinds = ("look", "look", "look", "id", "upsert", "insert", "drop", "leave", "take",
                 "snatch", "snatch", "pass on", "too late", "cover", "check",
                 "during")  # fmt: skip
        if self.free_writes:
            kinds += ("undo",)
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
            case "undo" if self.rows[comp]:
                # 插入的 id 库里已经有了，顶替了库里那行；读到一半时别的协程又把它撤掉，轮到库里那行
                stored = rng.choice(self.rows[comp])
                index = self.some_index(comp)
                span = {n: stored[n] for n in comp.index_groups_[index]}
                span |= {index: (literal_bound_(stored[index]),) * 2}
                span["limit"] = rng.choice((1, 2, -1))
                command = rng.choice(("ZRANGE", "HGETALL"))
                read = "call", comp, "range", (), span
                undo = [("drop", comp, stored["id"])]
                point = rng.choice(("before", "after"))
                self.queue = [("during", read, point, command, 0, undo)]
                values = {n: v for n, v in stored.items() if n in aside}
                own = aside | values if self.chance(0.5) else aside | self.value
                return "insert", comp, stored["id"], own
            case "during":
                op = self.look()
                command = rng.choice(("ZRANGE", "HGETALL"))
                if op[2] == "count":
                    command = "ZLEXCOUNT"
                if self.free_writes and self.chance(0.5):
                    meanwhile = [self.shove() for _ in range(rng.choice((1, 1, 2)))]
                    point = rng.choice(("before", "after"))
                    return "during", op, point, command, 0, meanwhile
                meanwhile = [self.snatch() if self.chance(0.7) else self.look()]
                point = self.moment(comp, command)
                return "during", op, point, command, 0, meanwhile
        return self.look()

    def shove(self) -> Op:
        """同一个事务的别的协程动这个值：删掉、挪走、插一行、挪来一行"""
        rng, comp = self.rng, self.main
        who, aside = rng.choice(self.actors), self.new_values(comp, clash=False)
        kind = rng.choice(("drop", "insert", "leave", "take"))
        if kind == "drop" or (self.index == "id" and kind != "insert"):
            return "drop", comp, who
        if kind == "leave":
            return "edit", comp, who, {self.index: aside[self.index]}
        if kind == "take":
            row_id = self.row_id(comp)
            self.actors.append(row_id)
            return "edit", comp, row_id, self.nearby()
        row_id = self.value.get("id", self.free_id(comp))
        self.actors.append(row_id)
        return "insert", comp, row_id, aside | self.value

    def collide(self) -> Op:
        """两行的值一样、组不一样，都读进来，再把一行挪到另一行的组里：只改了分组列，也撞上组内唯一"""
        comp, index = self.main, self.index
        groups, rows = comp.index_groups_[index], self.rows[comp]
        pairs = [
            (a, b) for a in rows for b in rows if a[index] == b[index] and a is not b
        ]
        if not pairs:
            return self.look()
        one, other = self.rng.choice(pairs)
        self.queue = [
            ("call", comp, "get_by_id", (other["id"],), {}),
            ("edit", comp, one["id"], {name: other[name] for name in groups}),
        ]
        return "call", comp, "get_by_id", (one["id"],), {}

    def nearby(self) -> Values:
        """这个值，组内唯一的偶尔换到别的组"""
        *groups, _index = self.value
        if not groups or self.chance(0.7):
            return dict(self.value)
        return self.value | {
            name: self.rng.choice(pool(self.main, name)) for name in groups
        }

    def look(self, target: Values | None = None, method: str = "") -> Op:
        """读这个值"""
        rng, comp = self.rng, self.main
        target = dict(target or self.nearby())
        *groups, (index, value) = target.items()
        method = method or rng.choice(("get", "get", "range", "range", "count"))
        if method == "get":
            return "call", comp, "get", (), target
        bound = literal_bound_(value)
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
        if (groups := comp.index_groups_[self.index]) and self.chance(0.3):
            group = rng.choice(groups)
            away = {group: rng.choice(pool(comp, group)), "note": rng.randrange(10, 99)}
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
        values = pool(comp, name)
        return self.rng.choice([v for v in values if v not in used] or values)

    def new_values(self, comp: Comp, clash: bool = True) -> Values:
        """一整行的值。唯一的列多半不冲突，clash 时偶尔和这个事务碰过的行撞上"""
        names = [
            n for n, _prop in comp.properties_ if n not in ("id", "_version", "seq")
        ]
        values = {name: self.rng.choice(pool(comp, name)) for name in names}
        for name in uniques(comp):
            if clash and self.cast[comp] and self.chance(0.08):
                values[name] = self.rng.choice(self.cast[comp])[name]
            else:
                values[name] = self.fresh(comp, name, values)
        return values

    def changes(self, comp: Comp) -> Values:
        """改一两列。有号的行不能换组，提交序号列的分组列少改；它自己本来就不能改"""
        values = self.new_values(comp)
        if seq := comp.commit_seq_:
            for name in comp.index_groups_[seq]:
                if self.chance(0.7):
                    del values[name]
            if self.chance(0.05):
                values[seq] = 7
        hidden = [name for name in comp.hidden_fields_ if name in values]
        if hidden and self.chance(0.2):  # 只改客户端看不到的列，不该通知订了整张表的
            values = {name: values[name] for name in hidden}
        count = self.rng.choice((1, 1, 2, 3))
        names = self.rng.sample(list(values), min(count, len(values)))
        return {name: values[name] for name in names}

    def asked(self, comp: Comp, name: str, row: Values, odd: float) -> Any:
        """拿来查 name 这一列的值，odd 是写得少见、不合法的比例"""
        rng = self.rng
        value = row[name]
        if name not in ("id", "seq") and self.chance(0.15):
            value = rng.choice(pool(comp, name))
        if not self.chance(odd * self.odd):
            return value
        return rng.choice(odd_values(value))

    def bounds(self, comp: Comp, name: str, row: Values) -> tuple[Any, Any]:
        rng = self.rng
        low, high = (
            self.asked(comp, name, row, odd=0.03),
            self.asked(comp, name, row, odd=0.03),
        )
        if self.chance(0.6):
            high = self.asked(comp, name, self.some_row(comp), odd=0.03)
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
            name: self.asked(comp, name, row, odd=0.03)
            for name in comp.index_groups_[index]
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
        if roll < 0.95 or not self.odd:
            return (), {index: value, "_group": group}
        return rng.choice(wrong_spellings(index, values, group))
