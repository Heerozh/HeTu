"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

import logging
from bisect import bisect_left, bisect_right, insort
from collections.abc import Callable, Collection
from dataclasses import dataclass, field, replace
from enum import Enum
from operator import itemgetter
from typing import TYPE_CHECKING, cast

import numpy as np

from ..rows import RowArray
from .base import index_value_bytes_, index_value_bytes_list_

if TYPE_CHECKING:
    from ..component import BaseComponent
    from .table import TableReference

logger = logging.getLogger("HeTu.root")


class RowState(Enum):
    """行状态枚举"""

    CLEAN = 0  # 干净，无变化
    INSERT = 1  # 新插入
    UPDATE = 2  # 需更新数据
    DELETE = 3  # 需从数据库删除


@dataclass(slots=True)
class RangeObservation:
    """
    本事务一次 `range` 读的"观察"：commit 时校验同样的查询现在返回的行没变（防幻读）。
    由后端的 `range_read_` 生成，`bounds` 只有生成它的那个后端看得懂。

    截断读（返回数 == limit）只观察到最后一个返回行为止，区间后面新增的行不在观察里。

    `count` 读（后端的 `range_count_`）也用它：只数了行数、没读行，`count` 是数到的数，
    `ids` / `members` 为空，commit 时只校验数目（见 `count` 字段）。
    """

    index_name: str
    # 索引快照里读到的 id（按索引顺序），个数即期望行数
    ids: list[int]
    # 后端相关的校验参数
    bounds: tuple
    # 读到的各行的排序键（Redis / SQLite 就是 ZRANGE 原样的 member），与 ids 一一对应。
    # 事务里的 range 按它合并本事务的行，commit 前按它核对读取一致性
    members: list[bytes]
    # 这次查询匹配的排序键闭区间 (lo, hi)，两端都含、按字节序比较，区间为空时 lo > hi
    # （排序键见 BackendClient.index_sort_keys_）。截断读的 bounds 会收窄，它不变：事务里
    # 的 range 按它挑出落在区间里的本事务的行；同一查询读了几次，后端按它归组去重
    query: tuple[bytes, bytes]
    # 等值点查的值，否则 None。复合索引是 (分组值…, 值) 元组（见 unique_key_of_query_）：只在
    # 本字段是点查时才有，组内区间查询仍是 None
    point: object | None = None
    # 取行时已读不到（ZRANGE 与取行之间被删）的 id
    missing: list[int] = field(default_factory=list)
    # 只保护返回的行、不校验区间（get 命中：约定是"返回一行匹配的"，那一行由 VER 管）。
    # 读取一致性照样核对
    rows_only: bool = False
    # 读的那个 zset（复合索引每组一个，见 RedisModelClient.index_zset_key_），commit 时的区间
    # 校验查它。由后端的 range_read_ 填上
    key: str = ""
    # count 读的观察：数据库里数到的行数（本事务的改动修正之前），commit 时区间里还是这么多行
    # 就算没变。range 读的观察为 None，行数是 len(ids)。
    # count 的观察 ids、members 为空，不能当成"区间里的全部内容"：不参与 _covers 的包含判断
    # （它只保证数目，不保证是哪些行），point 也留空、不参与 _implied_by_unique
    count: int | None = None
    # 读空记录存的观察（见 absent_snapshot）：get 靠读空记录返回 None 时补登记它，提交时校验
    # 失败的报错带上 "observed absent"，和区间读的冲突分开
    absent: bool = False

    @property
    def expected_rows(self) -> int:
        """commit 时观察区间里应有的行数：count 读是数到的数，range 读是读到的行数"""
        return len(self.ids) if self.count is None else self.count

    def absent_snapshot(self, point: object) -> RangeObservation:
        """
        unique 点查读空时，读空记录存的观察。point 是读空记录的键（`unique_key_of_query_`）。

        读到的行照抄。库里读空时（`_range_read`、count 数到 0）本来就没有；get 读到的全是
        本事务删掉、改走的行时（合并本事务的改动之后才读空）就是那些行：提交时它们还在库里，
        本事务提交之后这个点上才没有行。清空成"库里没有行"的话，get 靠读空记录补登记它，提交时
        那几行对不上 0 行，每次重试都一样，事务永远提交不了。

        拷一份而不是存这个对象本身：range 合并本事务的行时，截断读会把它原地收窄
        （`shrink_observation_`），收窄后的只校验到本事务那一行为止，读空记录说的却是整个点。
        count 的观察（只数了数）换成等价的空区间观察：数到 0 和读空是一回事，这样同一个点的
        读空观察去重键都相同，也能由 `_implied_by_unique` 免掉
        """
        return replace(
            self,
            ids=list(self.ids),
            members=list(self.members),
            missing=[],
            point=point,
            rows_only=False,
            count=None,
            absent=True,
        )


@dataclass(slots=True)
class LocalIndex:
    """
    本事务在一个索引上的改动，事务里的 range、get 据此修正数据库读到的结果（见
    `IdentityMap.local_index`）：

    - placed：要按当前值放进结果的行，即本事务 insert 的行、update 改了这一列的行
    - moved：数据库索引里还在原值上、本事务眼里已经不在那儿的库里行，即删掉的行、update 改了
      这一列的行。数据库会读到它们，要多读这么多行，再从结果里拿掉

    两边都是 {行 id: 排序键}（placed 是当前值的，moved 是原值的），排序键和数据库索引的 member
    是同一套（见 `BackendClient.index_sort_keys_`），另按排序键排好一份列表，用来二分取区间。
    排序键用到时才算、每行只算一次，没算的是 None：get 只要知道哪些行要拿掉、多读几行，
    用不上排序键。
    """

    # 按行 id 从缓存里取当前行（结构化数组），给 placed 的行算排序键
    current_rows: Callable[[Collection[int]], np.ndarray]
    placed: dict[int, bytes | None] = field(default_factory=dict)
    placed_keys: list[tuple[bytes, int]] = field(default_factory=list)
    moved: dict[int, bytes | None] = field(default_factory=dict)
    moved_keys: list[bytes] = field(default_factory=list)
    # 还没算排序键的：placed 的行 id；moved 的 {行 id: 原值}
    unkeyed_placed: set[int] = field(default_factory=set)
    unkeyed_moved: dict[int, np.record] = field(default_factory=dict)
    # 处理到了 IdentityMap 写入记录的哪个位置
    synced: int = 0

    def gone(self, row_id: int) -> bool:
        """数据库读到的这一行要从结果里拿掉：删掉了、改走了，或者要按当前值另放"""
        return row_id in self.placed or row_id in self.moved

    def placed_between(
        self, lo: bytes, hi: bytes, sort_keys: Callable[[np.ndarray], list[bytes]]
    ) -> list[tuple[bytes, int]]:
        """placed 里排序键落在 [lo, hi] 的 (排序键, 行 id)，按排序键升序"""
        if self.unkeyed_placed:
            rows = self.current_rows(self.unkeyed_placed)
            entries = list(zip(sort_keys(rows), rows["id"].tolist()))
            self.placed.update((row_id, key) for key, row_id in entries)
            _add_sorted(self.placed_keys, entries)
            self.unkeyed_placed.clear()
        keys = self.placed_keys
        start = bisect_left(keys, lo, key=itemgetter(0))
        return keys[start : bisect_right(keys, hi, lo=start, key=itemgetter(0))]

    def moved_between(
        self, lo: bytes, hi: bytes, sort_keys: Callable[[np.ndarray], list[bytes]]
    ) -> int:
        """moved 里排序键落在 [lo, hi] 的有几行"""
        if self.unkeyed_moved:
            clean = list(self.unkeyed_moved.values())
            rows = np.array(clean, dtype=clean[0].dtype)
            keys = sort_keys(rows)
            self.moved.update(zip(rows["id"].tolist(), keys))
            _add_sorted(self.moved_keys, keys)
            self.unkeyed_moved.clear()
        keys = self.moved_keys
        return max(0, bisect_right(keys, hi) - bisect_left(keys, lo))

    def forget(self, row_ids: Collection[int]) -> None:
        """把这些行从 placed、moved 里拿掉"""
        placed: list[tuple[bytes, int]] = []
        moved: list[bytes] = []
        for row_id in row_ids:
            if row_id in self.placed:
                if (key := self.placed.pop(row_id)) is None:
                    self.unkeyed_placed.discard(row_id)
                else:
                    placed.append((key, row_id))
            if row_id in self.moved:
                if (key := self.moved.pop(row_id)) is None:
                    del self.unkeyed_moved[row_id]
                else:
                    moved.append(key)
        if placed:
            self.placed_keys = _remove_sorted(self.placed_keys, placed)
        if moved:
            self.moved_keys = _remove_sorted(self.moved_keys, moved)

    def place(self, row_id: int) -> None:
        """要按当前值放进结果的行"""
        self.placed[row_id] = None
        self.unkeyed_placed.add(row_id)

    def move(self, row_id: int, clean: np.record) -> None:
        """数据库里还在原值 clean 上的行"""
        self.moved[row_id] = None
        self.unkeyed_moved[row_id] = clean


def _add_sorted(items: list, new: list) -> None:
    """把 new 加进排好序的 items（原地）"""
    if len(new) == 1:
        insort(items, new[0])
    else:
        items.extend(new)
        items.sort()


def _remove_sorted(items: list, gone: list) -> list:
    """从排好序的 items 里拿掉 gone（都在 items 里），返回拿掉后的列表。拿得少就逐个二分删，
    拿得多就整个重建"""
    if len(gone) * 8 < len(items):
        for item in gone:
            del items[bisect_left(items, item)]
        return items
    drop = set(gone)
    return [item for item in items if item not in drop]


def _row_to_db(row: np.record, bytes_fields: frozenset[str]) -> dict[str, str | bytes]:
    """整行转成提交用的 {字段: 值}：一律 str()，bytes 字段原样保留字节"""
    assert row.dtype.names  # for type checker, could be removed by python -O
    ret: dict[str, str | bytes] = dict(zip(row.dtype.names, map(str, row.item())))
    for name in bytes_fields:
        ret[name] = bytes(row[name])
    return ret


def _id_positions(ids: np.ndarray, wanted: Collection[int]) -> list[int] | np.ndarray:
    """
    ids 里属于 wanted 的位置，用来从缓存里挑行。缓存不大时在 Python 里扫一遍最快（几十行
    约 1µs）；np.isin 的固定开销约 8µs，缓存大了才划算
    """
    if len(ids) > 128:
        return np.isin(ids, list(wanted))
    wanted_set = wanted if isinstance(wanted, set) else set(wanted)
    return [i for i, row_id in enumerate(ids.tolist()) if row_id in wanted_set]


def _norm(value: object) -> object:
    """np 标量归一成 python 原生值（同 `IdentityMap._norm_value`）"""
    return value.item() if isinstance(value, np.generic) else value


def unique_key_of_row_(
    comp_cls: type[BaseComponent], index_name: str, row: np.record | np.void
) -> object:
    """
    一行在 unique 索引上的值，negative observation（`mark_absent`）与本事务写入值的比较都用它：
    单列索引是规范化后的值，复合索引是 (分组值…, 值) 元组。查询侧用 `unique_key_of_query_`，
    两边得到同一种形式
    """
    value = _norm(row[index_name])
    groups = comp_cls.index_groups_[index_name]
    if not groups:
        return value
    return (*(_norm(row[col]) for col in groups), value)


def unique_key_of_query_(value: object, group_values: tuple) -> object:
    """
    查询侧的 `unique_key_of_row_`：value 是本字段的点查值，group_values 是 `resolve_group_`
    规范化后的分组值（单列索引为 ()）
    """
    value = _norm(value)
    return (*group_values, value) if group_values else value


def changed_fields(new: np.record, old: np.record) -> list[str]:
    """
    同一 dtype 的两行之间值有变化的字段名。先按字节比较，字节相同就算没变，所以没动过
    的 NaN 不算变更（按值比较 NaN != NaN，会让没改的行也发一次更新）；字节不同再比值，
    0.0 与 -0.0 这类值相等的仍算没变，与按值比较一致。
    """
    new_bytes, old_bytes = new.tobytes(), old.tobytes()
    if new_bytes == old_bytes:
        return []
    fields = new.dtype.fields
    assert fields  # for type checker, could be removed by python -O
    return [
        name
        for name, (dt, offset, *_) in fields.items()
        if new_bytes[offset : offset + dt.itemsize]
        != old_bytes[offset : offset + dt.itemsize]
        and new[name] != old[name]
    ]


class IdentityMap:
    """
    用于缓存和管理事务中的对象。
    SessionComponentTable会经由本类来查询和缓存对象。
    BackendSession在提交时可以通过本类，获得脏对象列表，然后想办法合并成事务指令。

    有 C++ 内核时用的是它的 C++ 版（native/src/session.cpp），方法、结果完全一样。改了这里的语义
    要一起改那边，tests/test_native_session.py 会逐步比对。
    """

    def __init__(self) -> None:
        # 每个Component类型对应一个缓存
        # {TableReference: np.recarray} - 存储行数据，是 _row_buf 前 n 行的视图
        self._row_cache: dict[TableReference, np.recarray] = {}
        # 行缓存的底层缓冲，容量不够时按倍数扩容：逐行追加均摊 O(1)，不用每行复制整个缓存
        self._row_buf: dict[TableReference, np.recarray] = {}
        # 状态为 DELETE 的行 id，filter 用它一次性排除已删除的行
        self._deleted: dict[TableReference, set[int]] = {}
        # 本事务每张表的写入记录：insert / update / delete 过的行 id，按写入顺序，同一行可能
        # 出现多次。range 据此判断这张表有没有写过，并增量维护各索引上的改动（见 local_index）
        self._writes: dict[TableReference, list[int]] = {}
        # 本事务在各索引上的改动 {(表, 索引名): LocalIndex}，range 用到这个索引时才建、才更新
        self._local_indexes: dict[tuple[TableReference, str], LocalIndex] = {}

        # 储存查询到的行数据初始值，用于对比变更
        self._row_clean: dict[TableReference, dict[int, np.record]] = {}

        # {TableReference: {row_id: RowState}} - 存储每行的状态
        self._row_states: dict[TableReference, dict[int, RowState]] = {}

        # 本事务对“等值精确查询读到不存在”的观察记录（读空记录，negative observation）。
        # {TableReference: {(index_name, normalized_value): 那次读空的区间观察 | None}}
        # 用途：
        # - commit 时主键 / unique 冲突若命中这里的 (列, 值)，说明本事务是基于“它不存在”的
        #   过期快照做的决策，应判为 RaceCondition 而非 UniqueViolation（见
        #   get_absent_unique_fields）；
        # - get 再读同一个值直接返回 None。这个 None 提交时要校验：按 id 读的见 _absent_ids；
        #   unique 列的靠那次读空的观察（CNT），这里存着它的快照（RangeObservation.
        #   absent_snapshot），get 靠读空记录返回 None 时补登记（见 absent_observation）
        self._absent: dict[
            TableReference, dict[tuple[str, object], RangeObservation | None]
        ] = {}
        # 按 id 读（get(id=) / get_by_id）读空过的 id：commit 时确认它们仍然不存在（见
        # absent_ids_to_check）。按 unique 列读空的不在这里，由那次读空的区间观察校验
        self._absent_ids: dict[TableReference, set[int]] = {}

        # 本事务 range 读的观察，commit 时校验区间没变（防幻读），见 RangeObservation；
        # _range_keys 给完全相同的观察去重
        self._ranges: dict[TableReference, list[RangeObservation]] = {}
        self._range_keys: dict[TableReference, set[tuple]] = {}

    @property
    def is_dirty(self) -> bool:
        """检查是否有脏数据"""
        for states in self._row_states.values():
            if any(state != RowState.CLEAN for state in states.values()):
                return True
        return False

    def first_reference(self) -> TableReference | None:
        # range 读空的表只有观察、没有缓存行，也要参与"同一事务组"的判定
        for refs in (self._row_cache, self._ranges):
            if refs:
                return next(iter(refs.keys()))
        return None

    def is_same_txn_group(self, other: TableReference) -> bool:
        first_reference = self.first_reference()
        if first_reference is None:
            return True
        return first_reference.is_same_txn_group(other)

    def _cache(self, table_ref: TableReference):
        if table_ref not in self._row_cache:
            return self._new_cache(table_ref)
        return (
            self._row_cache[table_ref],
            self._row_clean[table_ref],
            self._row_states[table_ref],
        )

    def _new_cache(
        self,
        table_ref: TableReference,
        first_rows: np.record | np.recarray | None = None,
    ):
        """
        新建该表的缓存。给了 first_rows 就直接拷贝，省掉空 recarray 和 np.append；
        单行和范围读取共用此路径，行状态都由调用方标记。
        """
        if first_rows is None:
            cache = np.empty(0, dtype=table_ref.comp_cls.dtypes).view(RowArray)
        else:
            # 必须拷贝：结构化数组的标量下标是源数组的视图，reshape 也不复制
            cache = first_rows.copy().reshape(-1).view(RowArray)
        clean_cache: dict[int, np.record] = {}
        states: dict[int, RowState] = {}
        self._row_buf[table_ref] = self._row_cache[table_ref] = cache
        self._row_clean[table_ref] = clean_cache
        self._row_states[table_ref] = states
        return cache, clean_cache, states

    def _append_rows(
        self, table_ref: TableReference, rows: np.record | np.recarray
    ) -> None:
        """
        把一行或一批行追加到缓存末尾。缓冲容量不够时按倍数扩容，均摊每行 O(1)：原来每行
        np.append 复制整个缓存，事务里行一多就是平方级（行大时尤其明显）。
        """
        cache = self._row_cache[table_ref]
        buf = self._row_buf[table_ref]
        size = len(cache)
        end = size + (1 if rows.ndim == 0 else len(rows))
        if end > len(buf):
            grown = np.empty(max(end, 2 * len(buf), 16), dtype=buf.dtype)
            grown[:size] = cache
            buf = self._row_buf[table_ref] = grown.view(RowArray)
        buf[size:end] = rows
        self._row_cache[table_ref] = cast(np.recarray, buf[:end])

    def add_clean(
        self, table_ref: TableReference, row_s: np.record | np.recarray
    ) -> None:
        """
        添加 一个/多个 查询到的对象到row缓存中。
        如果数据行已存在，则会报错ValueError。
        """
        # 检测新添加数据，和之前的数据是否在同一个实例/集群下
        assert self.is_same_txn_group(table_ref), (
            f"{table_ref} has different transaction context"
        )
        # 检测comp_cls和row格式是否一致
        assert row_s.dtype == table_ref.comp_cls.dtypes, (
            f"row dtype({row_s.dtype}) does not match component class "
            f"({table_ref.comp_cls.name_}, {table_ref.comp_cls.dtypes})"
        )

        single = row_s.ndim == 0
        if table_ref not in self._row_cache:
            # 首批读取直接建立独立缓存，不用先创建空数组再追加。
            _, clean_cache, states = self._new_cache(table_ref, row_s)
        else:
            # 初始化该component的缓存
            _, clean_cache, states = self._cache(table_ref)

            # 查找是否已存在该ID的行：缓存里的行都有状态，查状态字典，不扫缓存
            ids = [row_s["id"]] if single else row_s["id"]
            if existing := [row_id for row_id in ids if row_id in states]:
                raise ValueError(f"Row with id {existing} already exists in cache")

            # 添加新行
            self._append_rows(table_ref, row_s)

        # 标记为CLEAN
        if single:
            # 如果是单行数据，直接添加状态
            row_s = cast(np.record, row_s)
            row_id = row_s["id"]
            states[row_id] = RowState.CLEAN
            clean_cache[row_id] = row_s.copy()
        else:
            # 一次复制整批原值；record 只引用这个独立快照，与调用方和工作缓存隔离。
            clean_rows = row_s.copy()
            ids = clean_rows["id"]
            states.update(dict.fromkeys(ids, RowState.CLEAN))
            clean_cache.update(zip(ids, clean_rows))

    def get(
        self, table_ref: TableReference, row_id: int
    ) -> tuple[np.record | None, RowState | None]:
        """
        从缓存中获取指定ID的行。

        Returns
        -------
        如果缓存中有则返回行数据，否则返回None
        """
        if table_ref not in self._row_cache:
            return None, None

        cache = self._row_cache[table_ref]
        if len(cache) == 0:
            return None, None

        # 查找指定ID的行
        idx = np.where(cache["id"] == row_id)[0]
        if len(idx) == 0:
            return None, None

        # 主要提供状态：是否已删除
        states = self._row_states[table_ref]

        # recarray是基于ndarray的，传入参数可以用np.ndarray类型，返回值
        # 应该使用np.recarray类型以保留字段名访问特性(row.field_name)
        # 必须返回拷贝：结构化数组的标量下标是缓存本体的视图，直接交给调用方，调用方改字段
        # 就把缓存里的"旧值"一起改了，之后 update/upsert 拿它与缓存比对会判成"没有变化"。
        return cast(np.record, cache[idx[0]].copy()), states.get(row_id)

    def add_insert(self, table_ref: TableReference, row: np.record) -> None:
        """
        添加一个新插入的对象到缓存，并标记为INSERT状态。
        """
        assert row.ndim == 0, "不能用np.recarry类型，请用np.recarry[0]转换为record"

        # 检测新添加数据，和之前的数据是否在同一个实例/集群下
        assert self.is_same_txn_group(table_ref), (
            f"{table_ref} has different transaction context"
        )
        # 检测comp_cls和row格式是否一致
        assert row.dtype == table_ref.comp_cls.dtypes, (
            f"row dtype({row.dtype}) does not match component class "
            f"({table_ref.comp_cls.name_}, {table_ref.comp_cls.dtypes})"
        )

        assert row["_version"] == 0, f"不得修改_version字段，{row['_version']}"

        # 添加到缓存
        _, _, states = self._cache(table_ref)
        self._append_rows(table_ref, row)

        # 标记为INSERT（删掉的行同 id 再插回来，就不再算已删除）
        states[row["id"]] = RowState.INSERT
        self._writes.setdefault(table_ref, []).append(int(row["id"]))
        if deleted := self._deleted.get(table_ref):
            deleted.discard(row["id"])

    def update(self, table_ref: TableReference, row: np.record) -> None:
        """
        更新一个对象到缓存，并标记为UPDATE状态。
        """
        assert row.ndim == 0, "不能用np.recarry类型，请用np.recarry[0]转换为record"
        # 检测新添加数据，和之前的数据是否在同一个实例/集群下
        assert self.is_same_txn_group(table_ref), (
            f"{table_ref} has different transaction context"
        )
        # 检测comp_cls和row格式是否一致
        assert row.dtype == table_ref.comp_cls.dtypes, (
            f"row dtype({row.dtype}) does not match component class "
            f"({table_ref.comp_cls.name_}, {table_ref.comp_cls.dtypes})"
        )

        if table_ref not in self._row_cache:
            raise ValueError(f"Component {table_ref} not in cache")

        cache, _, states = self._cache(table_ref)

        # 查找并更新行
        row_id = row["id"]
        idx = np.where(cache["id"] == row_id)[0]
        if len(idx) == 0:
            raise ValueError(f"Row with id {row_id} not found in cache")

        assert row["_version"] == cache[idx[0]]["_version"], "不得修改_version字段"

        # 如果是删除状态，不能更新
        if states.get(row_id) == RowState.DELETE:
            raise ValueError(
                f"Row with id {row_id} is marked as DELETE and cannot be updated"
            )

        cache[idx[0]] = row

        # 如果是新插入的行，保持INSERT状态；否则标记为UPDATE
        if states.get(row_id) != RowState.INSERT:
            states[row_id] = RowState.UPDATE
        self._writes.setdefault(table_ref, []).append(int(row_id))

    def mark_deleted(self, table_ref: TableReference, row_id: int) -> None:
        """
        标记指定ID的对象为删除状态。本事务 insert、数据库里没有的行直接从缓存去掉，当它
        没插过。
        """
        if table_ref not in self._row_states:
            raise ValueError(f"Component {table_ref} not in cache")

        cache, clean_cache, states = self._cache(table_ref)

        # 查找行必须已存在
        found = cache["id"] == row_id
        if not found.any():
            raise ValueError(f"Row with id {row_id} not found in cache")

        self._writes.setdefault(table_ref, []).append(int(row_id))

        # 数据库里没有的行（本事务 insert 的）提交时不用管，直接忘掉；标成 DELETE 会被当成
        # 库里的行去删，版本校验必然失败，每次重试都一样。按有没有数据库态判断、不按 INSERT
        # 状态：删掉库里的行再用同一个 id insert，状态也是 INSERT，忘掉就把那行的删除也丢了
        if row_id not in clean_cache:
            # 拿掉之后的行另存一份，作为新的缓冲（下次追加时再扩容）
            remaining = cast(np.recarray, cache[~found])
            self._row_buf[table_ref] = self._row_cache[table_ref] = remaining
            del states[row_id]
            return

        # 标记为DELETE
        states[row_id] = RowState.DELETE
        self._deleted.setdefault(table_ref, set()).add(row_id)

    def is_deleted(self, table_ref: TableReference, row_id: int) -> bool:
        """
        检查指定ID的对象是否被标记为删除状态。
        """
        if table_ref not in self._row_states:
            return False

        states = self._row_states[table_ref]
        return states.get(row_id) == RowState.DELETE

    @staticmethod
    def _norm_value(value: object) -> object:
        """把np标量归一成python原生值，保证mark/observe两侧key一致。"""
        return value.item() if isinstance(value, np.generic) else value

    def mark_absent(
        self,
        table_ref: TableReference,
        index_name: str,
        value: object,
        obs: RangeObservation | None = None,
    ) -> None:
        """
        登记一条读空记录：本事务等值查询 `index_name==value`（主键或 unique 列；复合索引的
        value 带着分组值，见 `unique_key_of_query_`）读到了不存在。get / get_by_id 读空、
        range / count 的 unique 点查读空时调用。

        obs 是那次读空的观察的快照（`RangeObservation.absent_snapshot`；unique 列读空有，按 id
        读空没有）。调用方可能没登记那次的观察（range / count 关掉了 phantom_check），get 靠
        这条记录返回 None 时要补登记，见 `absent_observation`。同一个值登记多次时留第一个不为
        None 的：之后 get 靠这条记录返回的 None 是第一次读空得出的，提交时校验的也该是它。同一个
        点的快照一般都一样（整个点、读到的行相同，去重键也相同）；不一样（一次库里没有，一次读到
        本事务删改的行）说明两次读看到的库不同，后来那次读的结果由它自己的观察管
        """
        absent = self._absent.setdefault(table_ref, {})
        key = (index_name, self._norm_value(value))
        if absent.get(key) is None:
            absent[key] = obs

    def absent_observation(
        self, table_ref: TableReference, index_name: str, value: object
    ) -> RangeObservation | None:
        """
        登记这条读空记录的那次读空的区间观察；没有这条读空记录、或者它是按 id 读空登记的
        （没有观察）时为 None。

        get 靠读空记录返回 None 时用 `add_range_observation` 把它登记上：那次读要是 range /
        count 关掉了 phantom_check，观察就没登记过，提交时没有任何检查兜着这个 None。和已经
        登记的读空观察去重键相同的不重复登记；和 count 自己登记的数目观察去重键不同，提交时
        两条 CNT 内容相同，只发一条（见 `RedisModelClient._range_checks`）
        """
        absent = self._absent.get(table_ref)
        if not absent:
            return None
        return absent.get((index_name, self._norm_value(value)))

    def observed_absent(
        self, table_ref: TableReference, index_name: str, value: object
    ) -> bool:
        """
        本事务是否曾观察到 `index_name==value` 不存在（见 `mark_absent`）。
        """
        absent = self._absent.get(table_ref)
        if not absent:
            return False
        return (index_name, self._norm_value(value)) in absent

    def mark_absent_id(self, table_ref: TableReference, row_id: int) -> None:
        """
        登记一次按 id 读（`get(id=)` / `get_by_id`）读空：除了读空记录（同
        `mark_absent(table_ref, "id", row_id)`），commit 时还要确认这个 id 仍然不存在（见
        `absent_ids_to_check`）。
        """
        self.mark_absent(table_ref, "id", row_id)
        self._absent_ids.setdefault(table_ref, set()).add(int(row_id))

    def absent_ids_to_check(self) -> dict[TableReference, list[int]]:
        """
        commit 时要确认仍然不存在的 id：按 id 读空过、本事务又没有 insert 它的。insert 的主键
        检查就是这一条（撞车时同样判竞态，见 `get_absent_unique_fields`），不重复发。

        本事务之后又读到了这一行的（比如 range 读到了别的事务刚插入的它）照样要查：前后两次
        读对不上，commit 时判竞态。

        Returns
        -------
        {TableReference: [row_id, ...]}，按 id 排序；没有要查的表不出现。
        """
        ret: dict[TableReference, list[int]] = {}
        for table_ref, row_ids in self._absent_ids.items():
            states = self._row_states.get(table_ref, {})
            ids = sorted(i for i in row_ids if states.get(i) != RowState.INSERT)
            if ids:
                ret[table_ref] = ids
        return ret

    def get_absent_unique_fields(self) -> dict[TableReference, dict[int, set[str]]]:
        """
        对每个待 INSERT / UPDATE 的行，返回其 unique 列（含 id）中本事务曾观察"该值不存在"
        （见 `mark_absent`）的列集合。commit 据此把主键 / unique 冲突判为 `RaceCondition`
        （基于过期快照的乐观并发失败，重试可解）而非 `UniqueViolation`（确定性冲突）。

        Returns
        -------
        {TableReference: {row_id: {field, ...}}}，没有 absent 列的行不出现。
        """
        ret: dict[TableReference, dict[int, set[str]]] = {}
        for table_ref, absent in self._absent.items():
            states = self._row_states.get(table_ref)
            if not absent or not states:
                continue
            dirty_ids = [
                row_id
                for row_id, state in states.items()
                if state == RowState.INSERT or state == RowState.UPDATE
            ]
            # 只查 absent 里出现过的 unique 列，通常 0~2 个
            comp_cls = table_ref.comp_cls
            candidates = comp_cls.uniques_ & {field for field, _ in absent}
            if not dirty_ids or not candidates:
                continue
            cache = self._row_cache[table_ref]
            rows_absent: dict[int, set[str]] = {}
            for row in cache[np.isin(cache["id"], dirty_ids)]:
                # 复合索引的键是 (分组值…, 值)：只按本字段比的话，别的组读空也会算进来
                fields = {
                    field
                    for field in candidates
                    if (field, unique_key_of_row_(comp_cls, field, row)) in absent
                }
                if fields:
                    rows_absent[int(row["id"])] = fields
            if rows_absent:
                ret[table_ref] = rows_absent
        return ret

    def add_range_observation(
        self, table_ref: TableReference, obs: RangeObservation
    ) -> None:
        """
        登记一次 range / count 读的观察，commit 时由后端校验。完全相同的观察只留一条：count
        的观察没有 ids、members，数到的数不同就是不同的观察
        """
        assert self.is_same_txn_group(table_ref), (
            f"{table_ref} has different transaction context"
        )
        key = (
            obs.index_name,
            obs.bounds,
            tuple(obs.ids),
            tuple(obs.members),
            tuple(obs.missing),
            obs.rows_only,
            obs.count,
        )
        seen = self._range_keys.setdefault(table_ref, set())
        if key not in seen:
            seen.add(key)
            self._ranges.setdefault(table_ref, []).append(obs)

    def range_observations(self) -> dict[TableReference, list[RangeObservation]]:
        """本事务全部 range 读的观察 {TableReference: [RangeObservation, ...]}"""
        return self._ranges

    def range_observations_to_check(
        self,
    ) -> dict[TableReference, list[RangeObservation]]:
        """
        需要后端单独校验区间的观察（Redis 用来决定发哪些 CNT）：`range_observations()`
        去掉只保护返回行的（`rows_only`，get 命中），以及 unique 列点查里已由其他检查保证
        不变的：

        - 命中一行，且该行有数据库态：它的 VER 保证它仍是这个值，unique 保证没有第二行；
        - 读空，且本事务把一行写成了这个值（insert，或 update 改成这个值）、又没删掉或改走
          任何数据库态为这个值的行：这个值的 unique 检查带着 RACE 标记（读空时登记过 absent），
          保证提交时除本事务删掉、改走的行外没有这个值（提交脚本豁免本次要 ZREM 的 member），
          再排除"删掉、改走了这个值的行"就等价于读空。删掉或改走过这样的行，说明本事务先看到
          "没有"、后又读到"有"，读集本身矛盾，要校验区间。
        """
        ret: dict[TableReference, list[RangeObservation]] = {}
        for table_ref, observations in self._ranges.items():
            # 每个 unique 列的写入值 / 删除原值，一次 commit 只扫一遍缓存行
            writes: dict[str, tuple[set[object], set[object]]] = {}
            keep = [
                obs
                for obs in observations
                if not obs.rows_only
                and not self._implied_by_unique(table_ref, obs, writes)
            ]
            if keep:
                ret[table_ref] = keep
        return ret

    def inconsistent_range(self) -> tuple[str, str, int] | None:
        """
        有 range 读在取行时发现索引里的行已被删（读到的不是任何一刻的区间）时，返回
        (组件名, 索引名, 行 id)，否则 None。commit 据此直接判竞态，不用去数据库。
        """
        for table_ref, observations in self._ranges.items():
            for obs in observations:
                if obs.missing:
                    return table_ref.comp_cls.name_, obs.index_name, obs.missing[0]
        return None

    def db_row(self, table_ref: TableReference, row_id: int) -> np.record | None:
        """
        该行在本事务里的数据库态：读取时的原样副本（commit 时 VER 校验的就是它的版本）。
        本事务新 insert 的行、或不在缓存里的行返回 None。
        """
        return self._row_clean.get(table_ref, {}).get(row_id)

    def has_rows(self, table_ref: TableReference) -> bool:
        """这张表在本事务的缓存里有没有行（读到的、写入的都算）"""
        return len(self._row_cache.get(table_ref, ())) > 0

    def row_state(self, table_ref: TableReference, row_id: int) -> RowState | None:
        """这一行在缓存里的状态，不在缓存里为 None。只查状态字典，不扫缓存数组（同 `get`
        返回的状态，但缓存里行多时快得多）"""
        states = self._row_states.get(table_ref)
        return None if states is None else states.get(row_id)

    def has_any(self, table_ref: TableReference, row_ids: Collection[int]) -> bool:
        """这些 id 里有没有已经在缓存里的（读到的、本事务写入的、删掉的都算）"""
        states = self._row_states.get(table_ref)
        if not states:
            return False
        return any(row_id in states for row_id in row_ids)

    def lookup(
        self, table_ref: TableReference, row_ids: list[int]
    ) -> tuple[np.recarray | None, dict[int, int], list[int]]:
        """
        一批 id 查缓存，返回 (rows, index_of, miss_ids)：rows 是缓存里有的行（拷贝，没有时为
        None），index_of 是 {id: 在 rows 里的下标}，miss_ids 是缓存里没有的 id（保持原顺序）。
        已删除的行两边都不在。比逐个 get 省：有没有看状态字典，缓存里的行一次取出。
        """
        states = self._row_states.get(table_ref)
        if not states:
            return None, {}, list(row_ids)
        hit_ids: list[int] = []
        miss_ids: list[int] = []
        for row_id in row_ids:
            state = states.get(row_id)
            if state is None:
                miss_ids.append(row_id)
            elif state != RowState.DELETE:
                hit_ids.append(row_id)
        if not hit_ids:
            return None, {}, miss_ids
        cache = self._row_cache[table_ref]
        rows = cast(np.recarray, cache[_id_positions(cache["id"], hit_ids)])
        index_of = {row_id: i for i, row_id in enumerate(rows["id"].tolist())}
        return rows, index_of, miss_ids

    def match(
        self,
        table_ref: TableReference,
        index_name: str,
        value: object,
        group: tuple = (),
    ) -> np.recarray | None:
        """
        缓存里 `index_name == value` 的行（排除已删除的，拷贝），没有时返回 None。同 `filter`
        的单条件版，没有匹配时不造空数组，没命中的常见情况更便宜。复合索引的 group 是
        `resolve_group_` 规范化后的分组值，各分组列也要相等（分组列只有整数和字符串，numpy 的
        `==` 与索引编码的相等一致，结尾的 `\\x00` 也忽略）。
        """
        cache = self._row_cache.get(table_ref)
        if cache is None or len(cache) == 0:
            return None
        mask = cache[index_name] == value
        if group:
            for col, group_value in zip(
                table_ref.comp_cls.index_groups_[index_name], group
            ):
                mask &= cache[col] == group_value
        if not mask.any():
            return None
        if deleted := self._deleted.get(table_ref):
            mask &= ~np.isin(cache["id"], list(deleted))
            if not mask.any():
                return None
        return cast(np.recarray, cache[mask])

    def local_index(
        self, table_ref: TableReference, index_name: str
    ) -> LocalIndex | None:
        """
        本事务在 `index_name` 索引上的改动（见 LocalIndex），这张表本事务没写过时返回 None。
        增量维护：只处理上次之后写过的行。
        """
        writes = self._writes.get(table_ref)
        if not writes:
            return None
        local = self._local_indexes.get((table_ref, index_name))
        if local is None:
            local = LocalIndex(lambda row_ids: self._current_rows(table_ref, row_ids))
            self._local_indexes[table_ref, index_name] = local
        if local.synced < len(writes):
            pending = set(writes[local.synced :])
            local.synced = len(writes)
            self._sync_local_index(table_ref, index_name, local, pending)
        return local

    def _current_rows(
        self, table_ref: TableReference, row_ids: Collection[int]
    ) -> np.ndarray:
        """缓存里这些行的当前值（拷贝）。用不带字段属性的结构化数组，取列比 recarray 快"""
        cache = self._row_cache[table_ref].view(np.ndarray)
        return cache[_id_positions(cache["id"], row_ids)]

    def _sync_local_index(
        self,
        table_ref: TableReference,
        index_name: str,
        local: LocalIndex,
        row_ids: set[int],
    ) -> None:
        """按这些行现在的状态，重新放它们在 local 里的位置"""
        if local.placed or local.moved:
            local.forget(row_ids)
        states = self._row_states[table_ref]
        clean_rows = self._row_clean[table_ref]
        # 提交序号列：本事务 insert 的行还没有号（是 0），它在这个索引上的位置要到提交时才定，
        # 不放进结果。按 0 放的话会排在组的最前面，desc 取"最新 N 条"会把它当成最老的一行
        place_inserts = index_name != table_ref.comp_cls.commit_seq_
        updated: list[int] = []
        for row_id in row_ids:
            state = states.get(row_id)
            if state == RowState.DELETE:
                local.move(row_id, clean_rows[row_id])
            elif state == RowState.INSERT or state == RowState.UPDATE:
                if row_id in clean_rows:
                    updated.append(row_id)
                elif place_inserts:
                    local.place(row_id)  # 本事务 insert 的
            # 没有状态的：本事务 insert 了又删掉，当它没插过
        if updated:
            # 改了这一列的两边都放；没改的两边都不放：它在数据库结果里的位置不变，取行时
            # 拿到的就是缓存里的当前值
            rows = self._current_rows(table_ref, updated)
            comp_cls = table_ref.comp_cls
            if not comp_cls.index_groups_[index_name]:
                for row_id, value in zip(rows["id"].tolist(), rows[index_name]):
                    clean = clean_rows[row_id]
                    if clean[index_name] != value:
                        local.place(row_id)
                        local.move(row_id, clean)
                return
            # 复合索引：分组列、本字段改了哪个都算，按值段（与 commit 写索引时同一个编码）比
            values = index_value_bytes_list_(comp_cls, index_name, rows)
            for row_id, value in zip(rows["id"].tolist(), values):
                clean = clean_rows[row_id]
                if index_value_bytes_(comp_cls, index_name, clean) != value:
                    local.place(row_id)
                    local.move(row_id, clean)

    def _implied_by_unique(
        self,
        table_ref: TableReference,
        obs: RangeObservation,
        writes: dict[str, tuple[set[object], set[object]]],
    ) -> bool:
        """见 range_observations_to_check。writes 是按列缓存的 _unique_writes 结果"""
        index_name = obs.index_name
        # count 的观察没有 ids，下面按 len(ids) 判"命中一行 / 读空"对它不成立
        if (
            obs.point is None
            or obs.count is not None
            or index_name not in table_ref.comp_cls.uniques_
        ):
            return False
        if len(obs.ids) == 1:
            return self.db_row(table_ref, obs.ids[0]) is not None
        if len(obs.ids) != 0 or not self.observed_absent(
            table_ref, index_name, obs.point
        ):
            return False
        if index_name not in writes:
            writes[index_name] = self._unique_writes(table_ref, index_name)
        written, deleted = writes[index_name]
        point = self._norm_value(obs.point)
        return point in written and point not in deleted

    def _unique_writes(
        self, table_ref: TableReference, index_name: str
    ) -> tuple[set[object], set[object]]:
        """
        本事务在该列上写入的值（insert 的值，update 改成的新值），以及腾出的原值（删掉的行、
        update 改走了这一列的行的数据库态）。复合索引的值是 (分组值…, 值) 元组（见
        `unique_key_of_row_`）。
        """
        written: set[object] = set()
        deleted: set[object] = set()
        states = self._row_states.get(table_ref)
        if not states:
            return written, deleted
        comp_cls = table_ref.comp_cls
        clean_rows = self._row_clean[table_ref]
        for row in self._row_cache[table_ref]:
            row_id = int(row["id"])
            state = states.get(row_id)
            clean = clean_rows.get(row_id)
            clean_value = (
                None
                if clean is None
                else unique_key_of_row_(comp_cls, index_name, clean)
            )
            if state == RowState.DELETE:
                if clean is not None:
                    deleted.add(clean_value)
            elif state == RowState.INSERT or state == RowState.UPDATE:
                value = unique_key_of_row_(comp_cls, index_name, row)
                if value != clean_value:
                    written.add(value)
                    if clean is not None:
                        # 改走了：提交脚本会豁免它原来的 member（同一事务里挪 unique 值），
                        # 和删掉一样算腾出了原值
                        deleted.add(clean_value)
        return written, deleted

    def get_clean_rows(self) -> dict[TableReference, dict[int, str]]:
        """
        返回本事务读过、提交时不写的行，以及它们读取时的 `_version`：仍处于CLEAN状态的行
        （被读取但未被修改/删除/重新插入），加上 update 过但改回了原值的行（提交时不发更新，
        见 `get_dirty_rows`）。提交时用于对这些行做严格的乐观锁检查，避免事务依赖的陈旧读
        （stale read）。

        Returns
        -------
        {TableReference: {row_id: _version_str}}
        """
        return self.get_commit_rows()[1]

    def get_dirty_rows(
        self,
    ) -> dict[
        TableReference,
        tuple[
            list[dict[str, str | bytes]],
            tuple[list[dict[str, str | bytes]], list[dict[str, str | bytes]]],
            list[dict[str, str | bytes]],
        ],
    ]:
        """
        返回所有脏对象的列表，用来提交给数据库，按INSERT、UPDATE、DELETE状态分开。
        既然是提交给数据库用，所以返回的数据都是str类型；只有 bytes（S 类型）字段
        是原样的 bytes，str() 会把它变成 "b'...'" 这种 repr 文本

        Returns
        -------
        {TableReference: (inserts, updates, deletes)} 每个Table各3个修改列表，格式如下：
        inserts: [row_dict, ]
        updates: ([old_row_dict, ], [changed_fields_dict, ]}  # changed_fields_dict只包含变更的字段
        deletes: [old_row_dict, ]
        """
        return self.get_commit_rows()[0]

    def get_commit_rows(
        self,
    ) -> tuple[
        dict[
            TableReference,
            tuple[
                list[dict[str, str | bytes]],
                tuple[list[dict[str, str | bytes]], list[dict[str, str | bytes]]],
                list[dict[str, str | bytes]],
            ],
        ],
        dict[TableReference, dict[int, str]],
    ]:
        """
        提交用：返回 (`get_dirty_rows()`, `get_clean_rows()`)。一行改回了原值没有，要逐字段
        比过才知道，扫脏行时顺便登记它的版本，不用为此再比一遍
        """
        dirties = {}
        read_versions: dict[TableReference, dict[int, str]] = {}

        for table_ref, states in self._row_states.items():
            # 初始化各状态列表
            inserts, updates, deletes = [], ([], []), []
            versions: dict[int, str] = {}

            cache = self._row_cache[table_ref]
            bytes_fields = table_ref.comp_cls.bytes_fields_

            clean_cache = self._row_clean[table_ref]
            old_rows, new_rows = updates
            dirty_ids: list[int] = []
            for row_id, state in states.items():
                if state != RowState.CLEAN:
                    dirty_ids.append(row_id)
                elif (clean_row := clean_cache.get(row_id)) is not None:
                    versions[row_id] = str(clean_row["_version"])
            # 单行事务直接按已有状态分派，避免 np.isin 掩码和 recarray 副本。
            # 多行仍先用 NumPy 筛掉 CLEAN 行，避免大范围读取、少量写入时逐行
            # 创建 record；INSERT/UPDATE/DELETE 共用一次筛选。
            if len(cache) > 1:
                dirty_rows = cache[np.isin(cache["id"], dirty_ids)] if dirty_ids else ()
            else:
                dirty_rows = cache
            for row in dirty_rows:
                row_id = row["id"]
                state = states[row_id]
                if state == RowState.INSERT:
                    inserts.append(_row_to_db(row, bytes_fields))
                elif state == RowState.UPDATE:
                    old = clean_cache[row_id]
                    # 只写有变化的字段
                    if fields := changed_fields(row, old):
                        new_fields: dict[str, str | bytes] = {
                            field: bytes(row[field])
                            if field in bytes_fields
                            else str(row[field])
                            for field in fields
                        }
                        old_rows.append(_row_to_db(old, bytes_fields))
                        new_rows.append(new_fields)
                    else:
                        # 改回了原值：不发空更新，但和只读的行一样校验版本。本事务用的是
                        # 读到的值，别人在这期间改了它就是陈旧读
                        versions[int(row_id)] = str(old["_version"])
                elif state == RowState.DELETE:
                    # 按数据库里的原值删：Redis 据此清索引，改过的索引列要清的是原值
                    deletes.append(_row_to_db(clean_cache[row_id], bytes_fields))

            dirties[table_ref] = (inserts, updates, deletes)
            if versions:
                read_versions[table_ref] = versions

        return dirties, read_versions

    def filter(self, table_ref: TableReference, **kwargs) -> np.recarray:
        """
        选择出idmap中条件符合index=value的行，排除已删除的行。支持多条件过滤。

        示例:
            rows = id_map.filter(Item, index_name=value, ...)

        Returns
        -------
        滤后的行数据，可能只有0行
        """
        if table_ref not in self._row_cache:
            return np.empty(0, dtype=table_ref.comp_cls.dtypes).view(RowArray)

        cache = self._row_cache[table_ref]

        # 构建过滤掩码
        mask = np.ones(len(cache), dtype=bool)
        for index_name, value in kwargs.items():
            mask &= cache[index_name] == value

        # 排除已删除的行。一次向量化判断：逐行判断是 Python 循环，insert 的 unique 检查每次
        # 都要调本方法，事务里行一多就成了平方级
        if deleted := self._deleted.get(table_ref):
            mask &= ~np.isin(cache["id"], list(deleted))

        return cast(np.recarray, cache[mask])
