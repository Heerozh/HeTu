"""
朴素的事务模型：一个事务每一步该返回什么、抛什么，最后提交得成还是不成，照着约定用最笨的写法再写一遍，给 C++ 内核当标准
答案（tests/test_native_repo.py）。**改事务的语义先改这里**，再让内核跟上。

库就是几个 dict，查索引是把整张表扫一遍再排序，提交是把看过的东西重新看一遍。没有任何省事的花样，慢，但一眼看得出对不对。
约定出自 `SessionRepository`、`RaceCondition`、`UniqueViolation` 的文档。

只管用户看得见的：返回值、抛哪一类异常、提交成不成、成了之后库里什么样、通知哪些订阅。发了哪些命令、payload 长什么样、参数写错时
报错怎么说，归录下来的答案管（fixtures/recorded.py）。

用法和 `Session`、`SessionRepository` 一样，行是普通的 dict：{列: python 值}。
"""

import asyncio
from collections import Counter, defaultdict
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from typing import Any, Self

import numpy as np

from hetu.data import BaseComponent
from hetu.data.backend import BackendClient, RaceCondition, UniqueViolation
from hetu.data.backend.base import (
    group_prefix_,
    index_member_,
    index_value_bytes_,
    literal_bound_,
    overflows_column_,
    resolve_group_,
)
from hetu.data.backend.redis_model import RedisModelClient

type Comp = type[BaseComponent]
type Row = dict[str, Any]
type Key = tuple[Comp, int]


class BadCall(Exception):
    """参数写错了，或者事务已经结束了还在用。报哪种错不归模型管，要紧的是报了错、事务不受影响"""


# ================================ 索引 ================================


def position(comp: Comp, index: str, row: Row) -> bytes:
    """
    一行排在索引的哪里：先比分组列，再比本字段，都一样的比 id。用的就是写进库里的编码（base.py），C++ 自己另有一份
    """
    return index_member_(index_value_bytes_(comp, index, row), row["id"])


def value_on(comp: Comp, index: str, row: Row) -> tuple:
    """(分组值…, 值)。unique 索引上，两行不能一样"""
    return tuple(row[col] for col in (*comp.index_groups_[index], index))


@dataclass(frozen=True)
class Span:
    """索引上的一段：排在 low 和 high 之间的行，两端都含"""

    comp: Comp
    index: str
    low: bytes
    high: bytes
    point: tuple | None
    """只查一个值时，是这个值，写法同 `value_on`"""

    @property
    def unique_point(self) -> bool:
        """查的是 unique 索引上的一个值：最多只有一行"""
        return self.point is not None and self.index in self.comp.uniques_

    def holds(self, position: bytes) -> bool:
        return self.low <= position <= self.high


class Database:
    """库：每张表是 {id: 行}。提交序号列每一组发到了几号另外记着"""

    def __init__(self) -> None:
        self.tables: dict[Comp, dict[int, Row]] = defaultdict(dict)
        self.numbers: Counter[tuple] = Counter()

    def within(self, span: Span) -> dict[int, bytes]:
        """落在这一段的行：{id: 排在哪}"""
        rows = self.tables[span.comp].values()
        found = {row["id"]: position(span.comp, span.index, row) for row in rows}
        return {row_id: at for row_id, at in found.items() if span.holds(at)}


# ================================ 事务 ================================


@dataclass
class Look:
    """看过一次索引：当时库里落在 span 里的是 found 这些行。提交时再看一次，还得一样"""

    span: Span
    found: dict[int, bytes]
    replaced: frozenset[int] = frozenset()
    """当时也在 span 里，可是自己插入了同一个 id 的行：在自己眼里库里那行已经被顶替了，不在 found 里"""
    torn: bool = False
    """有的行查索引时还在，去取时没了：看到的不是任何一刻的库"""
    hit_only: bool = False
    """get 查到了：说的是"有这么一行"，只管这一行，span 里来了别的行不要紧"""


@dataclass
class Tally:
    """数过一次：当时 span 里有 number 行。只保证数目，不管是哪些行"""

    span: Span
    number: int


async def _no_wait(_point: str, _command: str) -> None:
    await asyncio.sleep(0)


class Transaction:
    """
    一个事务。读到过的行手里都留着一份，之后再碰到它，不管库里变没变，看到的都是手里这份。

    pause 在每次读库的前后各调一次，给的是 "before" / "after" 和 Redis 上对应的命令：真读库时，别的协程、别的事务就插在这些地方
    """

    def __init__(
        self,
        db: Database,
        new_id: Callable[[], int],
        pause: Callable[[str, str], Awaitable[None]] = _no_wait,
    ) -> None:
        self.db = db
        self.new_id = new_id
        self.pause = pause
        self.only_master = self.explicit_ids_only = False
        self.told: set[tuple] = set()
        """最近一次提交叫醒了哪些订阅：订整张表的 (组件, 变动的行 id)，只订一个值的 (组件, 索引, 有行进来的值)"""
        self.discard()

    def discard(self) -> None:
        self.active = False
        self.read: dict[Key, Row] = {}
        """从库里读到的行，读到时的样子"""
        self.mine: dict[Key, Row | None] = {}
        """手里的行现在的样子，按到手的先后。读到的、插入的都在，读到过又删掉的是 None"""
        self.updated: set[Key] = set()
        self.looks: list[Look | Tally] = []
        self.absent: dict[tuple[Comp, str, tuple | None], Look | None] = {}
        """unique 的列上读空过的值，和读空的那一次看到了什么。本事务从此认定没有它"""
        self.absent_ids: set[Key] = set()
        """按 id 读空过的"""

    async def __aenter__(self) -> Self:
        self.active = True
        return self

    def using(self, comp: Comp) -> Repository:
        return Repository(self, comp)

    # ---- 读 ----

    async def load(self, comp: Comp, row_ids: Iterable[int]) -> dict[int, Row]:
        """按 id 取行，没有的不在结果里"""
        rows, table = {}, self.db.tables[comp]
        for row_id in row_ids:
            await self.pause("before", "HGETALL")
            if row_id in table:
                rows[row_id] = dict(table[row_id])
        for _row_id in row_ids:
            await self.pause("after", "HGETALL")
        return rows

    def keep(self, comp: Comp, row: Row) -> None:
        self.read[comp, row["id"]] = row
        self.mine[comp, row["id"]] = dict(row)

    def moves(self, comp: Comp, index: str) -> tuple[dict, dict]:
        """
        本事务让哪些行在索引上换了地方：(现在在哪, 原来在哪)，都是 {id: 排在哪}。插入的没有原来，删掉的没有现在。还没
        提交，库里的索引上看到的是原来的
        """
        now, before = {}, {}
        for (owner, row_id), row in self.mine.items():
            if owner is not comp:
                continue
            read = self.read.get((comp, row_id))
            was = read and position(comp, index, read)
            at = row and position(comp, index, row)
            if was == at:
                continue
            if was:
                before[row_id] = was
            # 插入的行在提交序号列上还没有号，不知道会排在哪
            if at and (read or index != comp.commit_seq_):
                now[row_id] = at
        return now, before

    def inserted(self, comp: Comp, row_id: int) -> bool:
        """手里的这一行是自己插入的"""
        return bool(self.mine.get((comp, row_id))) and (comp, row_id) not in self.read

    def on(self, span: Span) -> list[Row]:
        """手里正好是这个值的行，按到手的先后"""
        comp, index = span.comp, span.index
        return [
            row
            for (owner, _id), row in self.mine.items()
            if owner is comp and row and value_on(comp, index, row) == span.point
        ]

    async def search(
        self, span: Span, limit: int, desc: bool, own_rows: bool
    ) -> tuple[list[Row], Look, bool]:
        """
        查索引、取行：库里的行去掉自己删掉、改走、顶替了的，加上自己放进来的（own_rows），排序，取前 limit 行。自己的改动以读完
        的那一刻为准：取行的时候别的协程可能又写了，得重新挑，缺的接着取。最后一项是库里这一段有没有行，不管自己的
        """
        comp, found = span.comp, {}
        if span.low < span.high:  # 空的区间不用查
            await self.pause("before", "ZRANGE")
            found = self.db.within(span)
            await self.pause("after", "ZRANGE")
        fetched: dict[int, Row] = {}
        asked: set[int] = set()
        while True:
            now, before = self.moves(comp, span.index)
            replaced = {i for i in found if self.inserted(comp, i)}
            gone = now.keys() | before.keys() | replaced
            at = {i: where for i, where in found.items() if i not in gone}
            if own_rows:
                at |= {i: where for i, where in now.items() if span.holds(where)}
            ids = sorted(at, key=at.__getitem__, reverse=desc)
            full = 0 < limit <= len(ids)
            if full:
                ids = ids[:limit]
            wanted = [i for i in ids if (comp, i) not in self.mine and i not in asked]
            if not wanted:
                break
            asked |= {*wanted}
            fetched |= await self.load(comp, wanted)

        stored = bool(found)
        if full:  # 没读全：只看到最后这一行为止
            last = at[ids[-1]]
            span = replace(span, low=last) if desc else replace(span, high=last)
            found = {i: where for i, where in found.items() if span.holds(where)}
        others = {i: where for i, where in found.items() if i not in replaced}
        look = Look(span, others, frozenset(found.keys() & replaced))
        rows = []
        for row_id in ids:
            # 取行的时候，别的协程可能已经把这一行读到手、改了：以手里的为准
            if (comp, row_id) not in self.mine:
                if row_id not in fetched:
                    look.torn = True
                    continue
                self.keep(comp, fetched[row_id])
            row = self.mine[comp, row_id]
            assert row is not None  # 删掉的上面没挑
            rows.append(dict(row))
        return rows, look, stored

    # ---- 提交 ----

    @property
    def dirty(self) -> bool:
        """写过没有。改了又改回原样的也算写过"""
        return bool(self.updated) or any(
            row is None or key not in self.read for key, row in self.mine.items()
        )

    async def commit(self) -> dict[Comp, dict[int, int]]:
        """
        没写过就什么都不检查。返回给新行发了哪些号 {组件: {id: 号}}。

        看过的东西变了是 RaceCondition，重试就能看见新的；写的值被占了是 UniqueViolation，重试也没用。两样都有时先算前者
        """
        numbers: dict[Comp, dict[int, int]] = {}
        self.told = set()
        if self.dirty:
            taken = self.taken()
            # 要写的值，之前读空过
            absent = [self.absent[value] for value in taken if value in self.absent]
            if self.outdated() or None in absent:
                raise RaceCondition
            looks = [*self.looks, *filter(None, absent)]
            for look in sorted(looks, key=self.replacing):
                # 顶替了的行还在库里，就是主键冲突。看过的一段里少了它，不算变。这一段是这样、顶替过行的另一段又变了的，C++ 报哪个
                # 要看两条检查谁在前，这里一律算变了；随机用例还没碰到过
                if self.replacing(look):
                    raise UniqueViolation("id")
                if self.changed(look):
                    raise RaceCondition
            if taken:
                raise UniqueViolation(*(index for _comp, index, _value in taken))
            self.told = self.notices()
            numbers = self.save()
        self.discard()
        return numbers

    def notices(self) -> set[tuple]:
        """声明了 table_sub 的表、point_sub 的索引才通知"""
        told: set[tuple] = set()
        for (comp, row_id), row in self.mine.items():
            read = self.read.get((comp, row_id))
            changes = (
                changed_columns(row, read) if row and read else set(comp.dtype_map_)
            )
            # 只改了 hidden 的列，客户端看不出来。RLS 拿来判断的那一列例外：改了它，行会变得可见、不可见
            quiet = set(comp.hidden_fields_)
            if comp.rls_compare_:
                quiet.discard(comp.rls_compare_[1])
            if comp.table_sub_ and changes - quiet:
                told.add((comp, row_id))
        for comp in {comp for comp, _row_id in self.mine}:
            for index in comp.point_subs_:
                now, _before = self.moves(comp, index)
                came = [self.mine[comp, row_id] for row_id in now]
                told |= {(comp, index, row[index]) for row in came if row}
        return told

    def outdated(self) -> bool:
        """读到过的行、读空过的 id，有没有哪个现在不是那样了"""
        tables = self.db.tables
        for (comp, row_id), row in self.read.items():
            if tables[comp].get(row_id, {}).get("_version") != row["_version"]:
                return True
        if any(row_id in tables[comp] for comp, row_id in self.absent_ids):
            return True
        return any(map(self.inconsistent, self.looks))

    def inconsistent(self, look: Look | Tally) -> bool:
        """查索引和取行之间，行没了，或者被改到了别处：看到的不是任何一刻的库"""
        if isinstance(look, Tally):
            return False
        comp, index = look.span.comp, look.span.index
        rows = {row_id: self.read.get((comp, row_id)) for row_id in look.found}
        return look.torn or any(
            row and position(comp, index, row) != look.found[row_id]
            for row_id, row in rows.items()
        )

    def replacing(self, look: Look | Tally) -> bool:
        if isinstance(look, Tally) or look.hit_only:
            return False
        return not look.replaced.isdisjoint(self.db.tables[look.span.comp])

    def changed(self, look: Look | Tally) -> bool:
        """看过的那一段，现在再看还一样不"""
        now = self.db.within(look.span)
        if isinstance(look, Tally):
            return len(now) != look.number
        return not look.hit_only and now != look.found

    def taken(self) -> list[tuple[Comp, str, tuple]]:
        """要写的主键、unique 值里，库里有别的行占着的：[(组件, 索引, 值)]"""
        taken = []
        for comp in {comp for comp, _row_id in self.mine}:
            for index in comp.uniques_:
                now, before = self.moves(comp, index)
                # 自己删掉、改走的行正好把值腾出来，不算占着
                rows = self.db.tables[comp].values()
                others = [row for row in rows if row["id"] not in before]
                held = {value_on(comp, index, row) for row in others}
                mine = [self.mine[comp, row_id] for row_id in now]
                values = [value_on(comp, index, row) for row in mine if row]
                taken += [(comp, index, value) for value in values if value in held]
        return taken

    def save(self) -> dict[Comp, dict[int, int]]:
        """写进库。新行的版本号是随机的，先写 0，由用例去填"""
        numbers: dict[Comp, dict[int, int]] = {}
        for (comp, row_id), row in self.mine.items():
            table, read = self.db.tables[comp], self.read.get((comp, row_id))
            if row is None:
                del table[row_id]
            elif read is None:
                if seq := comp.commit_seq_:
                    group = comp, value_on(comp, seq, row)[:-1]
                    self.db.numbers[group] += 1
                    row[seq] = self.db.numbers[group]
                    numbers.setdefault(comp, {})[row_id] = row[seq]
                table[row_id] = row
            elif changes := changed_columns(row, read):
                # 只写改了的列
                table[row_id] |= {name: row[name] for name in changes}
                # 从 1 到 int32 的最大值，循环着用
                table[row_id]["_version"] = read["_version"] % (2**31 - 1) + 1
        return numbers


def changed_columns(row: Row, old: Row) -> set[str]:
    """值不一样的列。原来是 NaN、现在还是 NaN 的不算改"""

    def same(a: Any, b: Any) -> bool:
        return a == b or (a != a and b != b)  # noqa: PLR0124

    return {name for name in row if not same(row[name], old[name])}


class Repository:
    """事务里一张表的读写，方法、参数都和 `SessionRepository` 一样"""

    def __init__(self, txn: Transaction, comp: Comp) -> None:
        self.txn = txn
        self.comp = comp

    # ---- 读 ----

    async def get_by_id(self, row_id: Any) -> Row | None:
        """手里有就是手里的；读空过的一直是没有"""
        txn, key = self.txn, (self.comp, _checked(int, row_id))
        self.check_active()

        def known() -> bool:
            return key in txn.mine or (self.comp, "id", key[1:]) in txn.absent

        if not known():
            fetched = await txn.load(self.comp, key[1:])
            if fetched and not known():
                txn.keep(self.comp, fetched[key[1]])
        if key in txn.mine:
            row = txn.mine[key]
            return row and dict(row)
        txn.absent.setdefault((self.comp, "id", key[1:]), None)
        txn.absent_ids.add(key)
        return None

    async def get(
        self, index_name=None, query_value=None, _group=None, **kwargs
    ) -> Row | None:
        asked = _read_point(self.comp, index_name, query_value, _group, kwargs)
        return await self.find(*asked)

    async def find(self, index: str, value: Any, group: tuple) -> Row | None:
        """index 上等于 value 的一行，先在手里找，再去库里找"""
        if index == "id":
            return await self.get_by_id(value)
        # 值按字面比，开头的 ( [ 不是开闭区间的标记
        span = _span(self.comp, index, literal_bound_(value), None, group)
        self.check_active()
        txn = self.txn
        if row := self.in_hand(span):
            return row
        absent = self.comp, index, span.point
        if span.unique_point and (seen := txn.absent.get(absent)):
            txn.looks.append(seen)
            return None
        # 查 NaN 的不是查一个值：它和谁都不等，在手里按值找不到，和查一段一样挑
        rows, look, _stored = await txn.search(span, 1, False, span.point is None)
        if not rows and (row := self.in_hand(span)):
            return row  # 读的时候，别的协程插入、读进来了一行
        look.hit_only = bool(rows)
        txn.looks.append(look)
        if rows:
            return rows[0]
        if span.unique_point:
            txn.absent.setdefault(absent, look)
        return None

    def in_hand(self, span: Span) -> Row | None:
        """手里正好是这个值的第一行"""
        for row in self.txn.on(span):
            # 插入的行还没有号，按提交序号查不到它
            numbered = (self.comp, row["id"]) in self.txn.read
            if span.index != self.comp.commit_seq_ or numbered:
                return dict(row)
        return None

    async def range(
        self, index_name=None, _left=None, _right=None, limit=10, desc=False,
        phantom_check=True, _group=None, **kwargs,
    ) -> list[Row]:  # fmt: skip
        """phantom_check 关掉时，只保证返回的行没变，不管区间里来没来别的行"""
        span = _read_span(self.comp, index_name, _left, _right, _group, kwargs)
        if type(limit) is bool or not isinstance(limit, (int, np.integer)):
            raise BadCall(limit)
        self.check_active()
        if limit == 0:
            return []
        txn = self.txn
        if span.unique_point and (rows := txn.on(span)):
            # 手里从库里读到的行就是这个值，不会再有第二行，不用去库里看
            olds = [txn.read.get((self.comp, row["id"])) for row in rows]
            if all(old and value_on(self.comp, span.index, old) == span.point
                   for old in olds):  # fmt: skip
                return [dict(row) for row in rows[: limit if limit > 0 else None]]
        rows, look, stored = await txn.search(span, int(limit), bool(desc), True)
        if span.unique_point and not stored:
            txn.absent.setdefault((self.comp, span.index, span.point), Look(span, {}))
        if phantom_check:
            txn.looks.append(look)
        return rows

    async def count(
        self, index_name=None, _left=None, _right=None, *, phantom_check=True,
        _group=None, **kwargs,
    ) -> int:  # fmt: skip
        """
        库里的数目，减去自己删掉、改走的，加上自己放进来的。没读行，不知道自己删改的行库里还在不在、插入的 id 库里是不是已经
        有了，所以可能对不上，但不会小于 0
        """
        span = _read_span(self.comp, index_name, _left, _right, _group, kwargs)
        self.check_active()
        txn, number = self.txn, 0
        if span.low < span.high:
            await txn.pause("before", "ZLEXCOUNT")
            number = len(txn.db.within(span))
            await txn.pause("after", "ZLEXCOUNT")
        if span.unique_point and number == 0:
            txn.absent.setdefault((self.comp, span.index, span.point), Look(span, {}))
        if phantom_check:
            txn.looks.append(Tally(span, number))
        now, before = txn.moves(self.comp, span.index)
        came, left = (sum(map(span.holds, m.values())) for m in (now, before))
        return max(0, number - left + came)

    # ---- 写 ----

    async def insert(self, row: Row) -> None:
        txn, key, seq = self.txn, (self.comp, row["id"]), self.comp.commit_seq_
        self.check_active()
        assert row["_version"] == 0
        if seq and row[seq] != 0:
            raise ValueError("号由提交时发")
        if txn.explicit_ids_only and row["id"] == 0:
            raise ValueError("要自己给 id")
        if key in txn.mine and txn.mine[key] is None:
            raise ValueError("删掉的行不能用同一个 id 插回来")
        assert key not in txn.mine, "已经有这一行了"
        self.check_duplicates(row, self.comp.uniques_)
        txn.mine[key] = dict(row)

    async def update(self, row: Row) -> None:
        txn, key = self.txn, (self.comp, row["id"])
        self.check_active()
        if (old := txn.mine.get(key)) is None:
            raise LookupError("没读过，或者已经删了")
        changes = changed_columns(row, old)
        if "_version" in changes or not changes:
            raise ValueError("版本号不能改，也不能什么都没改")
        if seq := self.comp.commit_seq_:
            read = txn.read.get(key)
            numbered = read and read[seq] > 0
            if seq in changes:
                raise ValueError("号不能改")
            if numbered and changes & set(self.comp.index_groups_[seq]):
                raise ValueError("有号的行不能换到别的组")
        self.check_duplicates(row, _touched(self.comp, changes))
        txn.mine[key] = dict(row)
        if key in txn.read:
            txn.updated.add(key)

    def delete(self, row_id: Any) -> None:
        txn, key = self.txn, (self.comp, row_id)
        self.check_active()
        if txn.mine.get(key) is None:
            raise LookupError("没读过，或者已经删了")
        if key in txn.read:
            txn.mine[key] = None
        else:
            del txn.mine[key]  # 自己插的，当它没插过

    def check_duplicates(self, row: Row, indexes: set[str]) -> None:
        """手里不能有两行在 unique 的列上一样。撞了几列就报几列"""
        others = [
            other
            for (comp, row_id), other in self.txn.mine.items()
            if comp is self.comp and row_id != row["id"] and other
        ]
        same = [
            index
            for index in indexes
            for other in others
            if value_on(self.comp, index, other) == value_on(self.comp, index, row)
        ]
        if same:
            raise UniqueViolation(*same)

    @asynccontextmanager
    async def upsert(self, **kwargs) -> AsyncIterator[Row]:
        """按 unique 的值找一行，没有就新建。改完退出时写回去，没改就不写"""
        index, value, group = _read_point(self.comp, None, None, None, kwargs, True)
        found = await self.find(index, value, group)
        if found:
            row = dict(found)
        elif index == "id":
            row = self.new_row(_checked(np.int64, int(value)))
        elif self.txn.explicit_ids_only:
            raise LookupError("没有这一行，又不能自己发 id")
        else:
            point = _span(self.comp, index, literal_bound_(value), None, group).point
            if point is None or overflows_column_(self.comp, index, point[-1]):
                raise ValueError("放不进列里，存了也查不到")
            columns = (*self.comp.index_groups_[index], index)
            row = self.new_row(self.txn.new_id()) | dict(zip(columns, point))
        yield row
        if not found:
            await self.insert(row)
        elif changed_columns(row, found):
            await self.update(row)

    def new_row(self, row_id: int) -> Row:
        names = self.comp.dtypes.names or ()
        return dict(zip(names, self.comp.new_row(id_=row_id).item()))

    async def is_unique_conflicts(self, row: Row, insert=False):
        """
        这一行现在就去写，会撞在哪几列上：(列, 是不是竞态)，没撞是空的。`SessionRepository` 只报其中一列
        """
        txn, comp = self.txn, self.comp
        self.check_active()
        old = txn.mine.get((comp, row["id"]))
        assert (old is None) == bool(insert)
        indexes = _touched(comp, changed_columns(row, old) if old else set(row))
        try:
            self.check_duplicates(row, indexes)
        except UniqueViolation as error:
            return set(error.args), False
        taken = set()
        for index in indexes:
            value = value_on(comp, index, row)
            for other in txn.db.tables[comp].values():
                key = comp, other["id"]
                mine = txn.mine.get(key, other)
                # 自己删掉、改走的不算
                left = mine is None or (
                    key in txn.updated and value_on(comp, index, mine) != value
                )
                if value_on(comp, index, other) == value and not left:
                    taken.add(index)
        # 有读空过的就是竞态：重试能看见它
        races = {i for i in taken if (comp, i, value_on(comp, i, row)) in txn.absent}
        return (races, True) if races else (taken, False)

    def check_active(self) -> None:
        if not self.txn.active:
            raise BadCall("事务已经结束了")


def _touched(comp: Comp, changes: set[str]) -> set[str]:
    """这些列改了，影响到哪些 unique 索引"""
    return {
        index
        for index in comp.uniques_
        if changes & {index, *comp.index_groups_[index]}
    }


# ================================ 读懂参数 ================================


def _checked(function: Callable, *args) -> Any:
    """照产品里的规则检查、换算，不收的都算参数写错了"""
    try:
        return function(*args)
    except (ValueError, TypeError, OverflowError) as error:
        raise BadCall(error) from None


def _read_point(
    comp: Comp, index: str | None, value: Any, group: Any, kwargs: Row, unique=False
) -> tuple[str, Any, tuple]:
    """
    查一个值的两种写法：字段=值，复合索引把分组列一起写上；或者 (索引名, 值)，分组值另给。返回 (索引, 值, 分组值)
    """
    if index is None and value is None:
        names = list(kwargs)
        if len(kwargs) > 1:
            groups = comp.index_groups_
            names = [n for n in names if n in groups and {n, *groups[n]} == set(kwargs)]
            names = [n for n in names if not unique or n in comp.uniques_]
        if len(names) != 1 or (group is not None and len(kwargs) > 1):
            raise BadCall("分不清查的是哪个索引")
        (index,) = names
        value = kwargs[index]
        kwargs = {name: kwargs[name] for name in kwargs if name != index}
    if index is None or value is None or (kwargs and group is not None):
        raise BadCall("两种写法混在一起了，或者漏了")
    if index not in (comp.uniques_ if unique else comp.indexes_):
        raise BadCall("没有这个索引")
    return index, value, _checked(resolve_group_, comp, index, kwargs or group)


def _read_span(
    comp: Comp, index: str | None, left: Any, right: Any, group: Any, kwargs: Row
) -> Span:
    """查一段的两种写法：字段=(下界, 上界)，复合索引把分组列一起写上；或者 (索引名, 下界, 上界)，分组值另给"""
    if index is None and left is None:
        names = [name for name, value in kwargs.items() if _is_pair(value)]
        if len(names) != 1:
            raise BadCall("分不清查的是哪个索引")
        (index,) = names
        left, right = kwargs[index]
        if right is None:
            raise BadCall("没说上界")
        kwargs = {name: kwargs[name] for name in kwargs if name != index}
    if not index or left is None or (kwargs and group is not None):
        raise BadCall("两种写法混在一起了，或者漏了")
    if index not in comp.indexes_:
        raise BadCall("没有这个索引")
    values = _checked(resolve_group_, comp, index, kwargs or group)
    return _span(comp, index, left, right, values)


def _is_pair(value: Any) -> bool:
    if isinstance(value, np.ndarray):
        return value.shape == (2,)
    return isinstance(value, (tuple, list)) and len(value) == 2


def _span(comp: Comp, index: str, left: Any, right: Any, group: tuple) -> Span:
    if left is None:
        raise BadCall("没说查什么值")
    left, right = (v.item() if isinstance(v, np.generic) else v for v in (left, right))
    dtype, prefix = comp.dtype_map_[index], group_prefix_(comp, index, group)
    low, high = _checked(
        RedisModelClient.range_normalize_, dtype, left, right, False, prefix
    )
    point = BackendClient.point_query_value_(dtype, left, right)
    # 两端开头的 [ 是给 Redis 看的
    return Span(
        comp,
        index,
        low[1:],
        high[1:],
        None if point is None else (*group, point.item()),
    )
