"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

from collections.abc import Mapping
from functools import partial
from operator import itemgetter
from typing import TYPE_CHECKING, Any, cast

import numpy as np

from ...i18n import _
from ..rows import RowArray
from .base import (
    BackendClient,
    RowFormat,
    UniqueViolation,
    literal_bound_,
    overflows_column_,
    resolve_group_,
)
from .idmap import (
    LocalIndex,
    RangeObservation,
    RowState,
    changed_fields,
    unique_key_of_query_,
    unique_key_of_row_,
)
from .table import TableReference

if TYPE_CHECKING:
    from hetu.data.component import BaseComponent

    from .session import Session

IndexScalar = (
    np.integer
    | np.floating
    | np.str_
    | np.bytes_
    | np.bool_
    | int
    | float
    | str
    | bytes
    | bool
)
Int64 = np.int64 | int
# 后端区间参数收的 python 原生值
PyScalar = int | float | str | bytes | bool
# 数据库能收的最大 limit（int64）
_MAX_LIMIT = (1 << 63) - 1
# 事务里的 range 要为本事务删掉、改走的库里行多读索引：不超过这么多行时全算上，不细算哪些原值
# 在查询区间里。细算要先规范化查询区间（worker 上约 3µs），多读十几个索引项在 master 上约
# 0.6µs；行多了才值得细算，免得删了几千行之后每次 range 都在 master 上多读几千项
_COUNT_ALL_MOVED_UPTO = 16


def _to_py(value: IndexScalar) -> PyScalar:
    """np 标量转成 python 原生值"""
    return value.item() if isinstance(value, np.generic) else value


def _is_bounds(value: object) -> bool:
    """
    kwargs 写法里"字段=(下界, 上界)"的判定：两项的 tuple / list / 一维 ndarray。str、bytes、np
    标量都不算，长度为 2 的 "s1"、b"ab" 是复合索引的分组值，不能被拆成区间
    """
    if isinstance(value, np.ndarray):
        return value.shape == (2,)
    return isinstance(value, (tuple, list)) and len(value) == 2


class SessionRepository:
    """从数据库查询数据并放入Session缓存，`System`的`ctx.repo[...]`返回的便是此类。"""

    def __init__(self, session: Session, comp_cls: type[BaseComponent]) -> None:
        self._session = session
        self.ref: TableReference = TableReference(
            comp_cls, session.instance_name, session.cluster_id
        )
        """`TableReference`对象，表示当前repo关联的数据库`Table`信息"""

    @property
    def session(self) -> Session:
        """获取所属的内部`Session`对象。"""
        return self._session

    def _affected_uniques(self, fields: set[str]) -> set[str]:
        """这些列改了会影响到的 unique 索引：复合 unique 索引改了分组列也算"""
        comp_cls = self.ref.comp_cls
        uniques = comp_cls.uniques_
        column_indexes = comp_cls.column_indexes_
        return {
            name
            for col in fields
            for name in column_indexes.get(col, ())
            if name in uniques
        }

    def _local_has_unique_conflicts(self, row: np.record, fields: set) -> str | None:
        """
        在Session本地缓存中检查Unique索引冲突。fields 是 unique 索引名，复合 unique 索引按
        本字段和所有分组列一起比（组内唯一）。
        """
        idmap = self._session.idmap
        ref = self.ref
        index_groups = ref.comp_cls.index_groups_
        for unique_index in fields:
            if unique_index == "id":
                # 主键不用查：调用方已用 _get_changed_fields 确认缓存里没有这个 id 的有效行
                continue
            columns = (*index_groups[unique_index], unique_index)
            rows = idmap.filter(ref, **{col: row[col] for col in columns})
            if len(rows) > 0:
                return unique_index
        return None

    async def remote_has_unique_conflicts_(
        self, row: np.record, fields: set
    ) -> str | None:
        """
        内部方法，在远程数据库中检查Unique索引冲突。
        """
        session = self._session
        client = session.master_or_servant
        ref = self.ref
        index_groups = ref.comp_cls.index_groups_
        for unique_index in fields:
            value: np.generic = row[unique_index]
            group = {col: row[col].item() for col in index_groups[unique_index]}
            # 行里的值按字面查：以 ( / [ 开头的字符串不能被当成区间标记
            literal = literal_bound_(value.item())
            existing_row = await client.range(
                ref,
                unique_index,
                literal,
                literal,
                1,
                False,
                RowFormat.ID_LIST,
                group=group or None,
            )
            if len(existing_row) > 0:
                # 如果existing_row的id存在于mark_deleted中，则不算冲突
                if session.idmap.is_deleted(ref, existing_row[0]):
                    continue
                # 本事务已经把这一列的值从那行挪走了（同一事务里挪 unique 值）：提交时豁免，
                # 这里也不算冲突
                cached, state = session.idmap.get(ref, existing_row[0])
                if (
                    cached is not None
                    and state == RowState.UPDATE
                    and unique_key_of_row_(ref.comp_cls, unique_index, cached)
                    != unique_key_of_row_(ref.comp_cls, unique_index, row)
                ):
                    continue
                return unique_index
        return None

    def _get_changed_fields(self, row: np.record):
        """
        根据row.id对比缓存，获取修改的字段列表。
        如果id在修改字段中，表示没有找到旧数据。
        """
        idmap = self._session.idmap
        old_row, row_stat = idmap.get(self.ref, row["id"])
        assert row.dtype.names  # for type checker, could be removed by python -O
        if old_row is None or row_stat == RowState.DELETE:
            return set(row.dtype.names)
        else:
            return set(changed_fields(row, old_row))

    async def is_unique_conflicts(
        self, row: np.record, insert=False
    ) -> tuple[str | None, bool]:
        """
        检查一行数据的Unique索引在本地和远程数据库中是否有冲突。

        这是**可选的提前检查**（每个 unique 字段 1 次往返）：`insert` / `update` 默认不再
        调用本方法，等价的判定在 `commit()` 时由后端原子执行（见
        `IdentityMap.get_absent_unique_fields`）。想在事务体内提前失败、或据此分支时可
        显式调用。

        Parameters
        ----------
        row : np.record
            待检查的行数据，必须是 `c-struct` 格式。
        insert : bool
            如果为True，表示这是一个插入操作，否则是更新操作，要求之前已获取过旧数据。

        Returns
        -------
        (field, is_race)
            `field` 为冲突的unique列名，无冲突时为 None。`is_race` 为 True 表示该冲突
            应作为 `RaceCondition` 处理：远程冲突命中了一个「本事务曾观察其不存在」的列
            （基于过期快照的乐观并发失败，重试可解）；False 则是确定性冲突，应
            `UniqueViolation`。

            注意优先级：只要有任一 observed-absent 列发生远程冲突就判为竞态，即便另有
            非 observed-absent 列也冲突——否则像 `upsert` 在锚定列与其他unique列同时撞车
            时会错误退化为 UniqueViolation，破坏「重试后转为 update」的语义。
        """
        changed_fields = self._get_changed_fields(row)
        if not insert:
            # 如果有id字段，表示没有找到旧数据
            assert "id" not in changed_fields, _(
                "row id({row_id})在session中未寻到，更新操作必须有旧数据。"
            ).format(row_id=row.id)
        else:
            assert "id" in changed_fields, _(
                "session中已存在该row id({row_id})，插入操作必须没有旧数据。"
            ).format(row_id=row.id)

        changed_fields = self._affected_uniques(changed_fields)

        # 本地（同事务）冲突：确定性，非竞态
        if field := self._local_has_unique_conflicts(row, changed_fields):
            return field, False

        # 远程冲突：优先判定「本事务曾观察其不存在」的列 → 竞态
        idmap = self._session.idmap
        comp_cls = self.ref.comp_cls
        absent_fields = {
            f
            for f in changed_fields
            if idmap.observed_absent(self.ref, f, unique_key_of_row_(comp_cls, f, row))
        }
        if field := await self.remote_has_unique_conflicts_(row, absent_fields):
            return field, True
        if field := await self.remote_has_unique_conflicts_(
            row, changed_fields - absent_fields
        ):
            return field, False

        return None, False

    async def get_by_id(self, row_id: Int64) -> np.record | None:
        """
        按主键 id 读一行，读到的放入`Session`缓存，和 `get(id=row_id)` 完全一样。
        命中缓存（含本事务新 insert 的行）时不去数据库查询。

        读空会登记"本事务观察到该 id 不存在"：同一事务内再读这个 id（`get_by_id` 或
        `get(id=)`）直接返回 None，不再查询数据库。commit 时确认这个 id 仍然不存在：读空之后
        被别的事务插入了，或者读空读到的是落后的副本，判为 `RaceCondition` 重试；本事务
        insert 这个 id 撞车时同样判竞态，而不是 `UniqueViolation`。

        Parameters
        ----------
        row_id: Int64
            行的主键 id。

        Returns
        -------
        row: np.record or None
            读空（含本事务删掉的行）返回 None，否则返回 np.record (c-struct) 格式的行。
        """
        return await self._get_by_id(int(row_id))

    def _cached_by_id(self, row_id: int) -> tuple[bool, np.record | None]:
        """
        按 id 读时本事务里已有的答案：缓存里有这一行（本事务删掉的算 None），或者读空记录里
        有。返回 (有没有答案, 答案)
        """
        idmap = self._session.idmap
        # 先查状态字典：不在缓存里的不用扫缓存数组（idmap.get 要扫）。按 id 读读库前后各查
        # 一次，缓存里行多时，没命中的读每次省下一次扫描
        if (row_stat := idmap.row_state(self.ref, row_id)) is not None:
            if row_stat == RowState.DELETE:
                return True, None
            row, _ = idmap.get(self.ref, row_id)
            return True, row
        if idmap.observed_absent(self.ref, "id", row_id):
            # 读空记录也可能是 range 的 id 点查登记的（那边按 phantom_check 校验）。这次是按 id
            # 读到的 None，commit 时同样要确认它仍然不存在
            idmap.mark_absent_id(self.ref, row_id)
            return True, None
        return False, None

    async def _get_by_id(self, row_id: int) -> np.record | None:
        """
        按 id 读，`get_by_id` 和 `get(id=)` 共用：缓存（含本事务新 insert 的行）→ 读空记录 →
        读数据库。读到的放进缓存；读空登记读空记录（主键恒为 unique），commit 时确认它仍然
        不存在
        """
        known, row = self._cached_by_id(row_id)
        if known:
            return row
        fetched = await self._session.master_or_servant.get(
            self.ref, row_id, RowFormat.STRUCT
        )
        # 读库期间，同一事务的别的协程可能已经把这一行读进缓存、改了它，或者读空登记了它
        # （asyncio.gather 并发读）：以本事务里已有的为准，同顺序执行时后一个读命中缓存一样。
        # 缓存里那份和读回的版本不同也用缓存的：版本号分不出新旧，提交时它的 VER 照常校验
        known, row = self._cached_by_id(row_id)
        if known:
            return row
        idmap = self._session.idmap
        if fetched is not None:
            idmap.add_clean(self.ref, fetched)
        else:
            idmap.mark_absent_id(self.ref, row_id)
        return fetched

    def _point_kwargs(
        self,
        kwargs: dict[str, IndexScalar],
        explicit_group: Mapping[str, Any] | None = None,
        unique_only: bool = False,
    ) -> tuple[str, IndexScalar, Mapping[str, Any] | None]:
        """
        get / upsert 的 kwargs 写法 → (索引名, 查询值, 分组值)。只给一个 kwarg 就是单列写法，分组值
        可以另用 `_group` 给（复合索引漏了分组值由之后的 resolve_group_ 报错）；给了多个时，键
        集合要正好是某个索引的 {本字段} ∪ 分组列，这时不能再给 `_group`。unique_only（upsert）
        只在 unique 索引里匹配
        """
        comp_cls = self.ref.comp_cls
        if len(kwargs) == 1:
            ((index_name, query_value),) = kwargs.items()
            return index_name, query_value, explicit_group
        if explicit_group is not None:
            raise ValueError(
                _(
                    "{comp_name} 的查询：kwargs 写法里分组值直接写成 字段=值，不要再给 _group"
                ).format(comp_name=comp_cls.name_)
            )
        index_groups = comp_cls.index_groups_
        keys = set(kwargs)
        matched = [
            name
            for name in kwargs
            if name in index_groups
            and keys == {name, *index_groups[name]}
            and (not unique_only or name in comp_cls.uniques_)
        ]
        if not matched:
            raise ValueError(
                _(
                    "{comp_name} 的查询条件 {keys} 对不上任何索引：要么只给一个有索引的字段，"
                    "要么正好给出复合索引的本字段和全部分组列"
                ).format(comp_name=comp_cls.name_, keys=sorted(keys))
            )
        if len(matched) > 1:
            if unique_only:
                raise ValueError(
                    _(
                        "{comp_name} 的 upsert 条件 {keys} 同时匹配了 {matched} 几个 unique "
                        "索引，无法区分"
                    ).format(
                        comp_name=comp_cls.name_, keys=sorted(keys), matched=matched
                    )
                )
            raise ValueError(
                _(
                    "{comp_name} 的查询条件 {keys} 同时匹配了 {matched} 几个索引，"
                    "请用 index_name、_group 参数指定"
                ).format(comp_name=comp_cls.name_, keys=sorted(keys), matched=matched)
            )
        index_name = matched[0]
        group = {col: kwargs[col] for col in index_groups[index_name]}
        return index_name, kwargs[index_name], group

    async def get(
        self,
        index_name: str | None = None,
        query_value: IndexScalar | None = None,
        _group: Mapping[str, Any] | None = None,  # 参数前加_防止和用户字段冲突
        **kwargs: IndexScalar,
    ) -> np.record | None:
        """
        从数据库获取单行数据，并放入Session缓存。
        推荐通过"id"主键查询，这样无须查询索引，如果缓存命中，不会去数据库查询；否则会执行1-2次查询。
        主键或 unique 列读空会登记"本事务观察到该值不存在"：同一事务内再次 `get` 同一值直接返回
        None（不再查询数据库），commit 时若该值已被并发写入（或读空读到的是落后的副本）则判为
        `RaceCondition` 重试。`range`、`count` 的等值点查读空也会登记这条记录（不论
        `phantom_check`），`get` 靠它返回的 None 同样在 commit 时校验。
        结果按本事务眼里的数据：本事务新 insert 的行能查到，删掉的、已改走这个值的行不算匹配。
        例外是提交序号列（`commit_seq`）：本事务 insert 的行还没有号（是 0），按这一列查不到它们，
        按 id、按别的索引能查到。

        非 unique 列同样会在提交时校验：读空而提交前已有匹配的行（被并发插入，或读到了滞后的
        副本）判 `RaceCondition`，所以"get 为 None 就 insert"的写法是安全的；命中时只保证返回的
        这一行没被改过，之后别的事务再插入同值的行不算冲突。

        Parameters
        ----------
        index_name: str | None
            辅助参数，如果不便使用kwargs参数时使用，要和 `query_value` 一起给。
        query_value: IndexScalar | None
            辅助参数，如果不便使用kwargs参数时使用，要和 `index_name` 一起给。
        _group: Mapping[str, Any] | None
            辅助参数，复合索引（groupby）的分组值 {分组列: 值}，配合 `index_name` 使用。
            位置参数写法也可以把分组值直接写成 kwarg，如 `get("slot", 1, owner=7)`。
        kwargs: IndexScalar
            查询字段和值，例如 `id=1234567890`。只能查询一个有索引的字段；复合索引要同时给出
            全部分组列，例如 `get(name="abc", zone=3)`（组内查询）。值按字面比较：字符串开头的
            `(` / `[` 不是区间标记（只有 `range` 才解释），`get(name="[GM]Bob")` 查的就是
            "[GM]Bob"。

        Examples
        --------
        ::

            item = await session.using(Item).get(id=1234567890)

        Returns
        -------
        row: np.record or None
            如果未查询到匹配数据，则返回 None。如果查询到数据，则返回查询到的第一行数据。
            返回 np.record (c-struct) 格式。
        """
        if index_name is None and query_value is None:
            index_name, query_value, _group = self._point_kwargs(kwargs, _group)
        else:
            # 位置参数写法，同 range、count：两个都要给（原来只给 index_name 时会悄悄改用
            # kwargs 里的字段）；多给的 kwarg 是复合索引的分组值，不能静默丢掉（单列索引上
            # 给了，由之后的 resolve_group_ 报错）
            comp_name = self.ref.comp_cls.name_
            if index_name is None or query_value is None:
                raise ValueError(
                    _(
                        "{comp_name} 的 get：位置参数写法要同时给出 index_name 和 "
                        "query_value，否则都不给、改用 字段=值 的 kwargs 写法"
                    ).format(comp_name=comp_name)
                )
            if kwargs:
                if _group is not None:
                    raise ValueError(
                        _(
                            "{comp_name} 的查询：kwargs 写法里分组值直接写成 字段=值，"
                            "不要再给 _group"
                        ).format(comp_name=comp_name)
                    )
                _group = kwargs

        comp_cls = self.ref.comp_cls

        if index_name not in comp_cls.indexes_:
            raise ValueError(
                _("{comp_name} 组件没有叫 {index_name} 的索引").format(
                    comp_name=comp_cls.name_, index_name=index_name
                )
            )
        # 复合索引要正好给出全部分组列，单列索引不能给（不合法抛 ValueError）
        group_values = resolve_group_(comp_cls, index_name, _group)

        idmap = self._session.idmap
        # 如果不是主键，直接用range方法
        if index_name != "id":
            # 查询值按字面比较：字符串开头的 ( / [ 不是区间标记（range 才是）。否则 "(cool)"
            # 永远读空、还按原值登记 negative observation，插入时撞上已有的那行会判竞态一直重试
            literal = literal_bound_(query_value)
            # 去cache查询（含本事务新 insert 的行，所以要先于 negative cache）。查询值先按列
            # 类型换算（同 range 的点查）：数值列拿 "10" 查和拿 10 查一样，缓存里的行、
            # negative cache 都按换算后的值比
            point = BackendClient.point_query_value_(
                comp_cls.dtype_map_[index_name], literal, None
            )
            if point is None:
                value = query_value
                rows = idmap.filter(
                    self.ref,
                    **{index_name: query_value},
                    **dict(zip(comp_cls.index_groups_[index_name], group_values)),
                )
            else:
                value = point
                rows = idmap.match(self.ref, index_name, point, group_values)
            if (
                rows is not None
                and len(rows) > 0
                and index_name == comp_cls.commit_seq_
            ):
                # 提交序号列：本事务 insert 的行还没有号（是 0），不在这个索引上（同 range）
                rows = rows[
                    [
                        idmap.db_row(self.ref, row_id) is not None
                        for row_id in rows["id"].tolist()
                    ]
                ]
            if rows is not None and len(rows) > 0:
                return rows[0]

            # negative cache：本事务已观察过该值不存在，事务内可重复读，不再打远程
            # （upsert 内部会再 get 一次锚定值，SystemLock 等流程因此省一次往返）。复合索引
            # 的键带着分组值，别的组读空不算
            is_unique = index_name in comp_cls.uniques_
            absent_key = unique_key_of_query_(value, group_values)
            if is_unique and idmap.observed_absent(self.ref, index_name, absent_key):
                # 这条读空记录可能是 range / count 关掉 phantom_check 时登记的，那次读没有登记
                # 观察。这里靠它返回 None，commit 时要和自己读空一样校验这个值上仍然没有别的行：
                # 把那次读空的观察登记上（已登记过的去重，正常路径不多一条 CNT）。同按 id 读
                # 的 _cached_by_id 补 mark_absent_id
                obs = idmap.absent_observation(self.ref, index_name, absent_key)
                if obs is not None:
                    idmap.add_range_observation(self.ref, obs)
                    return None
                # 没带观察的读空记录（非 id 列登记时都带着，不该出现）：没有东西能在提交时校验
                # 这个 None，不信它，下面照常读库

            # cache未命中，去数据库查询。本事务删掉的、改走了这个值的行由 _range_read 拿掉（多读
            # 几行补上），读空时也就读全了这个值，校验的是整个值上没有别的行
            rows, obs = await self._range_read(
                index_name,
                _to_py(literal),
                None,
                1,
                False,
                own_rows=False,
                group=_group,
                group_values=group_values,
            )
            # 命中：get 的约定是"返回一行匹配的"，只保护这一行（VER），不校验有没有同值新行
            # 排到它前面，省一次区间校验；读空：要校验这个值上仍然没有别的行
            obs.rows_only = rows.shape[0] > 0
            idmap.add_range_observation(self.ref, obs)
            if rows.shape[0] > 0:
                return rows[0]
            # 等值查询unique列读空：登记negative observation，供commit判定竞态。数据库读空时
            # _range_read 已登记过；读到的都是本事务删掉、改走了的行时要在这里登记，带上刚登记
            # 的观察的快照。快照照抄读到的那些行：提交时它们还在库里（见 absent_snapshot）
            if is_unique:
                snapshot = obs.absent_snapshot(absent_key)
                idmap.mark_absent(self.ref, index_name, absent_key, snapshot)
            return None
        else:
            return await self._get_by_id(int(query_value))

    def _range_query(
        self,
        method: str,
        index_name: str | None,
        _left: IndexScalar | None,
        _right: IndexScalar | None,
        _group: Mapping[str, Any] | None,
        kwargs: Mapping[str, tuple[IndexScalar, IndexScalar] | IndexScalar],
    ) -> tuple[str, PyScalar, PyScalar | None, Mapping[str, Any] | None, tuple]:
        """
        range、count 的区间参数 → (索引名, 下界, 上界, 分组值, 规范化后的分组值)。两种写法：
        kwargs 里恰好一个 字段=(下界, 上界)、其余是复合索引的分组值；或者 index_name、_left、
        _right，分组值用 _group 给、或者直接写成 kwarg（两样不能都给）。索引不存在、分组值
        不合法抛 ValueError。边界只把 np 标量转成 python 值，由后端规范化、校验。method 是
        报错消息里的方法名
        """
        if index_name is None and _left is None:
            # 恰好一个 字段=(下界, 上界)，其余 kwarg 是复合索引的分组值
            ranged = [name for name, value in kwargs.items() if _is_bounds(value)]
            if len(ranged) != 1:
                raise ValueError(
                    _(
                        "{method} 的 kwargs 写法要有且只有一个 字段=(下界, 上界)，其余是复合"
                        "索引的分组值，收到：{keys}"
                    ).format(method=method, keys=sorted(kwargs))
                )
            index_name = ranged[0]
            _left, _right = cast(tuple[IndexScalar, IndexScalar], kwargs[index_name])
            group_kwargs = {
                name: value for name, value in kwargs.items() if name != index_name
            }
        else:
            assert index_name, _("不使用kwargs形式时，index_name不能为空")
            assert _left is not None, _("不使用kwargs形式时，left不能为空")
            # 位置参数写法里多给的 kwarg 同样是复合索引的分组值（如 range("level", 1, 10,
            # zone=3)），不能静默丢掉：单列索引上给了，由之后的 resolve_group_ 报错
            group_kwargs = dict(kwargs)
        if group_kwargs and _group is not None:
            raise ValueError(
                _(
                    "{comp_name} 的查询：kwargs 写法里分组值直接写成 字段=值，不要再给 "
                    "_group"
                ).format(comp_name=self.ref.comp_cls.name_)
            )
        _group = group_kwargs or _group

        # assert np.isscalar(left), (
        #     f"left必须为标量类型(数字，字符串等), 你的:{type(left)}, {left}"
        # )
        # assert np.isscalar(right), (
        #     f"right必须为标量类型(数字，字符串等), 你的:{type(right)}, {right}"
        # )

        comp_cls = self.ref.comp_cls

        # 判断index_name存在
        if index_name not in comp_cls.indexes_:
            raise ValueError(
                _("{comp_name} 组件没有叫 {index_name} 的索引").format(
                    comp_name=comp_cls.name_, index_name=index_name
                )
            )
        # 复合索引要正好给出全部分组列，单列索引不能给（不合法抛 ValueError）
        group_values = resolve_group_(comp_cls, index_name, _group)
        left, right = _to_py(_left), None if _right is None else _to_py(_right)
        return index_name, left, right, _group, group_values

    async def range(
        self,
        index_name: str | None = None,
        _left: IndexScalar | None = None,  # 参数前加_防止和用户字段冲突
        _right: IndexScalar | None = None,
        limit: int = 10,
        desc: bool = False,
        phantom_check: bool = True,
        _group: Mapping[str, Any] | None = None,
        **kwargs: tuple[IndexScalar, IndexScalar] | IndexScalar,
    ) -> np.recarray:
        """
        从数据库查询索引，返回区间内数据，限制 `limit` 条。
        本指令会去数据库执行 1～2 次往返：先查索引拿 id 列表，缓存未命中的行再一次批量读回。

        结果按本事务眼里的数据（同 `get`）：本事务 `insert` 的行、`update` 后落进区间的行
        会出现在结果里，和库里的行按索引顺序排在一起；`delete` 掉的、索引列改走了的行不在
        结果里，也不占 `limit` 名额。unique 列点查（如 `name=("x", "x")`）命中本事务从库里
        读过、这一列没改过的行时，直接返回、不去数据库。例外是提交序号列（`commit_seq`）的
        索引：本事务 insert 的行还没有号（是 0），它的位置要到提交时才定，不在结果里。

        读到的区间会在提交时校验（防幻读）：若同样的查询届时会返回不同的行——别的事务往
        区间里插了一行、删改了返回的行，或者这次读到的是滞后的副本——提交时抛
        `RaceCondition`，`System` 会自动重试。所以"range 查不到就 insert、查到就 update"
        的写法是安全的。

        截断读（返回了 `limit` 行）也防幻读，和语法一致，只保护看到的前 `limit` 行：
        区间外的行本来就没读到，它们的增减不算冲突。**用 range 判断"有没有"时必须读全**
        （`limit=-1`），否则没读到的行会被当成不存在。

        Parameters
        ----------
        index_name: str | None
            辅助参数，如果不便使用kwargs参数时使用。
        _left: IndexScalar | None
            辅助参数，如果不便使用kwargs参数时使用。
        _right: IndexScalar | None
            辅助参数，如果不便使用kwargs参数时使用。
        _group: Mapping[str, Any] | None
            辅助参数，复合索引（groupby）的分组值 {分组列: 值}，配合 `index_name` 使用。
            位置参数写法也可以把分组值直接写成 kwarg，如 `range("level", 1, 10, zone=3)`。
        kwargs: IndexScalar
            查询字段和区间，例如 `level=(1, 10)`。只能查询一个字段，且该字段必须有索引。
            复合索引（groupby）要同时用等值给出全部分组列，例如 `range(level=(1, 10), zone=3)`，
            结果只含这一组的行；区间之外的 kwarg 都是分组值。
            默认闭区间，如果要自定义区间，请转换为字符串并开头指定 `(` 或 `[`。所以字符串
            边界本身以 `(` / `[` 开头时（比如玩家名 "[GM]Bob"），要在前面再加一个 `[`；只查
            一个值请用 `get`，它按字面比较。
            区间里没有值（比如两端都是开区间、值又相同）时返回空；下界大于上界报
            `ValueError`。
            不限下界或上界时传 `-inf` / `inf`（`float("inf")` 或 `np.inf`），比如
            `level=(10, np.inf)` 是 10 级及以上；读全表用 `id=(-np.inf, np.inf)` 并设
            `limit=-1`。只有数值字段能这么写，字符串字段的边界只能是 str / bytes。
            整数字段超出类型范围的边界（含 ±inf）钳到类型的极值：int8 字段上
            `(0, 1000)` 就是 `(0, 127)`，不会溢出或报错；小数边界向区间内取整，
            `(0.5, 10)` 就是 `(1, 10)`。
            * 如果要查询的字段和参数冲突，请使用辅助参数方式。
        limit: int
            限制返回的行数，越少越快。负数表示不限制行数。
        desc: bool
            是否降序排列。区间照样按 (下界, 上界) 给出。
        phantom_check: bool
            提交时是否校验区间，默认 True。读写频繁的区间（如"读最新 N 条消息再插一条"），
            且逻辑不依赖"区间里没有别的行"时可关掉，大幅提升性能。关掉后返回的行仍然
            参与版本校验，只是不管区间里新增的行。unique 列点查读空之后，同一事务里 `get`
            这个值返回的 None 照样在提交时校验（`get` 的约定）。

        Returns
        -------
        row: np.recarray
            返回 `numpy.recarray`，如果没有查询到数据，返回空 `numpy.recarray`。
            `numpy.recarray` 是一种 c-struct array。

        Notes
        -----
        如何复合条件查询？
        "某一组里按某字段排序"请声明复合索引（`property_field(groupby=...)`）。其他组合条件，
        请利用python的特性，先在数据库上筛选出最少量的数据，然后本地二次筛选::

            items = await session.using(Item).range(level=(10, 20), limit=100)
            few_items = items[items.amount < 10]

        由于python numpy支持SIMD，比直接在数据库复合查询快。
        """
        index_name, left, right, _group, group_values = self._range_query(
            "range", index_name, _left, _right, _group, kwargs
        )
        comp_cls = self.ref.comp_cls
        # limit 先校验、换成 int，不然走哪条路（数据库、合并、点查命中）报的错不一样
        if type(limit) is bool or not isinstance(limit, (int, np.integer)):
            raise TypeError(
                _("range 的 limit 必须是整数，收到：{limit}").format(limit=repr(limit))
            )
        limit = int(limit)

        if limit == 0:
            # 一行都不要，不用去数据库；参数照样校验
            self._session.master_or_servant.check_range_(
                self.ref, index_name, left, right, limit, desc, group=_group
            )
            return np.empty(0, dtype=comp_cls.dtypes).view(RowArray)
        idmap = self._session.idmap
        if index_name in comp_cls.uniques_ and idmap.has_rows(self.ref):
            hit = self._unique_point_hit(
                index_name, left, right, limit, desc, _group, group_values
            )
            if hit is not None:
                return hit
        rows, obs = await self._range_read(
            index_name,
            left,
            right,
            limit,
            desc,
            group=_group,
            group_values=group_values,
        )
        if phantom_check:
            idmap.add_range_observation(self.ref, obs)
        return rows

    async def count(
        self,
        index_name: str | None = None,
        _left: IndexScalar | None = None,  # 参数前加_防止和用户字段冲突
        _right: IndexScalar | None = None,
        *,
        phantom_check: bool = True,
        _group: Mapping[str, Any] | None = None,
        **kwargs: tuple[IndexScalar, IndexScalar] | IndexScalar,
    ) -> int:
        """
        数索引区间里有几行，不读行本身：Redis 上是一次 ZLEXCOUNT，O(log N)，不随区间里的行数
        变慢。区间写法、分组值、参数校验和报错与 `range` 相同。

        典型用途是排行榜上的"我的排名"：名次 = 分数比我高的行数 + 1，同分同名次（"1224"
        式）::

            me = await ctx.repo[Player].get(id=player_id)
            rank = await ctx.repo[Player].count(score=(f"({me.score}", np.inf)) + 1

        复合索引要给出全部分组列，只数这一组；跨组的数（比如按阵营分组的索引上的全服名次）
        把各组的 count 相加。

        结果按本事务眼里的数据（同 `range`）：本事务 insert 的、update 进区间的行算在内，
        delete 掉的、索引列改走了的行不算。例外同 `range`：提交序号列（`commit_seq`）的索引
        上，本事务 insert 的行还没有号，数不到。

        `phantom_check` 为 True 时，提交时校验数目：同样的区间现在数出来不是这个数（别的事务
        插进、删掉、改走了行，或者这次读到的是滞后的副本）判 `RaceCondition`，`System` 会自动
        重试。只校验数目、不管是哪些行：一行出、一行进不算冲突。只读的 `System` 不提交，什么
        都不校验：读到的是某个副本当时的数，几次 count（比如各组分开数）也不是同一时刻的。

        Count the rows in an index range without reading them: one ZLEXCOUNT on
        Redis, O(log N) however many rows the range holds. Ranges, group values,
        argument checks and errors are those of `range`. A player's rank on a
        leaderboard is ``count(score=(f"({my_score}", np.inf)) + 1``, ties sharing a
        rank; on a composite index give every group-by column, and add up the counts
        of each group to count across groups. The result reflects this transaction's
        own inserts, updates and deletes, like `range` (rows this transaction inserts
        into a `commit_seq` index have no number yet and are not counted). With
        `phantom_check`, the commit checks that the range still holds the same
        number of rows (only the number, not which rows) and raises `RaceCondition`
        otherwise; read-only Systems don't commit, so nothing is checked there.

        Parameters
        ----------
        index_name: str | None
            辅助参数，如果不便使用kwargs参数时使用。
            Positional form: the index to count on.
        _left: IndexScalar | None
            辅助参数，区间下界。Positional form: lower bound.
        _right: IndexScalar | None
            辅助参数，区间上界；省略时数等于 `_left` 的行。
            Positional form: upper bound; omitted counts the rows equal to `_left`.
        phantom_check: bool
            只收关键字。提交时是否校验数目，默认 True。"分数比我高的"这类读写频繁的区间（有人
            越过我的分数就会变），名次只用来展示、记日志时可以关掉，免得白白重试。关掉后提交时
            不校验数目：结果是碰上的副本当时的数（加上本事务的改动），副本滞后时可能是旧的；本事务
            删改过区间里的行时，还可能和本事务读到的行对不上，但不会小于 0。unique 列点查数到 0
            照样登记读空记录，同 `range`。
            Keyword-only. Whether the commit checks the number of rows (default
            True). Turn it off for busy ranges whose count is only displayed or
            logged. The number is not checked at commit then: it is what the
            replica it read held at that moment (plus this transaction's changes),
            so it may be stale, and if this transaction deleted or changed rows in
            the range it may not match the rows it read (it is never below 0). A
            unique point that counts 0 is still recorded as absent, as with
            `range`.
        _group: Mapping[str, Any] | None
            只收关键字。复合索引（groupby）的分组值 {分组列: 值}，配合 `index_name` 使用；
            也可以直接写成 kwarg，如 `count("level", 1, 10, zone=3)`。
            Keyword-only. Group-by values of a composite index for the positional
            form, which may also be given as keyword arguments.
        kwargs: IndexScalar
            查询字段和区间，同 `range`，例如 `level=(1, 10)`；复合索引同时用等值给出全部
            分组列，例如 `count(level=(1, 10), zone=3)`。默认闭区间，开区间用字符串开头的
            `(`，比如 `score=(f"({my_score}", np.inf)` 是"大于 my_score"。
            The field and its range, as in `range`, plus every group-by column of
            a composite index; ranges are closed unless a string bound starts with
            `(`.

        Returns
        -------
        int
            区间里的行数。The number of rows in the range.

        Examples
        --------
        按阵营分组的分数（`score = property_field(0, groupby="faction")`）上算全服名次::

            above = await asyncio.gather(*(
                ctx.repo[Player].count(score=(f"({me.score}", np.inf), faction=f)
                for f in FACTIONS
            ))
            rank = sum(above) + 1
        """
        index_name, left, right, group, group_values = self._range_query(
            "count", index_name, _left, _right, _group, kwargs
        )
        ref = self.ref
        comp_cls = ref.comp_cls
        client = self._session.master_or_servant
        db_count, obs = await client.range_count_(
            ref, index_name, left, right, group=group
        )
        idmap = self._session.idmap
        if db_count == 0 and index_name in comp_cls.uniques_:
            # unique 列点查读空：同 _range_read 登记 negative observation，不看 phantom_check：
            # 之后 get 这个值直接返回 None，插入这个值撞车时判竞态而不是 UniqueViolation。带上
            # 这次的观察：phantom_check=False 时没登记它，get 靠这条记录返回 None 时补登记，
            # 提交时照样校验。复合索引的键带着分组值
            point = BackendClient.point_query_value_(
                comp_cls.dtype_map_[index_name], left, right
            )
            if point is not None:
                absent_key = unique_key_of_query_(point, group_values)
                idmap.mark_absent(
                    ref, index_name, absent_key, obs.absent_snapshot(absent_key)
                )
        # 本事务的改动：库里的数 - 删掉、改走的行里原值在区间里的 + insert、改进来的行里当前值
        # 在区间里的。读库之后再算，读库期间同一事务别的协程的写入也算上（同它们先执行）
        result = db_count
        local = idmap.local_index(ref, index_name)
        if local is not None and (local.placed or local.moved):
            lo, hi = obs.query
            sort_keys = partial(client.index_sort_keys_, ref, index_name)
            if local.moved:
                # 要精确，不能用 _moved_in_range：它行少时故意全算上，只为多读几行索引
                result -= local.moved_between(lo, hi, sort_keys)
            if local.placed:
                result += len(local.placed_between(lo, hi, sort_keys))
            # 删改的行按缓存里的原值减。缓存里的行读自较新的节点、这次读的副本落后（还没有
            # 这一行，或者还是不在区间里的旧值）时会少算，极端时是负数，不往外交负数。
            # phantom_check 时提交能发现：删改的行有 VER，提交时库里还是读到的版本、在原值上，
            # CNT 再确认库里的数没变，两者都对上，提交那一刻的结果就是返回的数
            result = max(0, result)
        if phantom_check:
            idmap.add_range_observation(ref, obs)
        return result

    def _unique_point_hit(
        self,
        index_name: str,
        left: PyScalar,
        right: PyScalar | None,
        limit: int,
        desc: bool,
        group: Mapping[str, Any] | None = None,
        group_values: tuple = (),
    ) -> np.recarray | None:
        """
        unique 列点查：本事务从库里读过、这一列没改过的行就是结果，直接返回，不去数据库
        （同 get）；没有时返回 None。提交时这一行的 VER 加 unique 检查保证它仍是这个值上唯一
        的一行，不用登记区间观察。
        本事务写成这个值的行（insert 的、update 改成这个值的）不算：提交前它可能又离开这个值，
        库里也可能本来就有同值的行，要去数据库读。复合 unique 索引的"这个值"是 (组, 值)：
        数据库态在所有分组列上也要相等，换了组的行同样不算。
        """
        ref = self.ref
        dtype = ref.comp_cls.dtype_map_[index_name]
        point = BackendClient.point_query_value_(dtype, left, right)
        if point is None:
            return None
        idmap = self._session.idmap
        hit = idmap.match(ref, index_name, point, group_values)
        if hit is None:
            return None
        groups = ref.comp_cls.index_groups_[index_name]
        for row_id in hit["id"].tolist():
            db_row = idmap.db_row(ref, row_id)
            if db_row is None or db_row[index_name] != point:
                return None
            if any(db_row[col] != value for col, value in zip(groups, group_values)):
                return None
        # 参数错误（比如字符串列拿数字查）照样报，和去数据库时一样
        self._session.master_or_servant.check_range_(
            ref, index_name, left, right, limit, desc, group=group
        )
        if 0 < limit < len(hit):
            # 缓存里有两行是这个值，只会是先后读进来、中间被别的事务改过，提交时 VER 会判竞态
            hit = cast(np.recarray, hit[:limit])
        return hit

    async def _range_read(
        self,
        index_name: str,
        left: PyScalar,
        right: PyScalar | None,
        limit: int,
        desc: bool,
        own_rows: bool = True,
        group: Mapping[str, Any] | None = None,
        group_values: tuple = (),
    ) -> tuple[np.recarray, RangeObservation]:
        """
        range、get 读数据库的主体：读索引，按本事务的改动修正，截到 limit，取行、放入缓存，返回
        结果和这次读取的观察。观察由调用方登记：range 按 phantom_check 登记，get 命中时改成只
        保护返回的行。

        本事务写过这张表时，数据库读到的行按本事务的改动修正——拿掉删掉的、改走了的行，放进
        insert 的、改进区间的行（按当前值）——再按索引顺序合并。合并用后端的排序键（见
        `BackendClient.index_sort_keys_`），区间匹配和顺序与数据库完全一致。先只读索引、合并出
        要返回哪些行，再只取其中库里的行：被本事务的行挤出 limit 的库里行不取，观察也收到看到的
        最后一行为止，别的事务改它们不算冲突。区间校验只针对数据库里的行：提交时它们没变，加上
        本事务自己的改动，读到的结果就还成立。

        own_rows=False 时不放进本事务的行：get 先在缓存里找过，找不到才来，本事务的行不会匹配。

        取行和查索引用同一个节点：各自随机选的话，节点间的复制进度不同，读取一致性核对会把这种
        滞后误判成竞态。

        复合索引：group 是原样的分组值（给后端查询），group_values 是 `resolve_group_` 规范化
        后的（登记观察、negative observation 用）。排序键带着组前缀，本事务别的组的行落不进
        这次查询的区间。
        """
        ref = self.ref
        comp_cls = ref.comp_cls
        idmap = self._session.idmap
        client = self._session.master_or_servant

        local = idmap.local_index(ref, index_name)
        if local is not None and not (local.placed or local.moved):
            local = None  # 写过这张表，但没碰这个索引
        read_limit = limit
        if local is not None and limit > 0 and local.moved:
            # 本事务删掉、改走的行在数据库索引里还占着原来的位置，在区间里的有几行就多读几行，
            # 剩下的才够 limit 行。多读的只是索引，取行只取看到的
            read_limit += self._moved_in_range(local, index_name, left, right, group)
            if read_limit > _MAX_LIMIT:
                # limit 用很大的数表示不限（如 sys.maxsize），加上多读的就超出数据库能收的范围
                read_limit = -1
        row_ids, obs = await client.range_read_(
            ref, index_name, left, right, read_limit, desc, group=group
        )
        # 等值点查的值（判定规则同订阅侧 point_query_value_），不是点查为 None
        point = BackendClient.point_query_value_(
            comp_cls.dtype_map_[index_name], left, right
        )
        # unique 列读空时与 get 一样登记 negative observation，让"先 range 确认不存在再写"
        # 的写法撞车时判竞态而非 UniqueViolation。区间查询不登记：区间里的值数不过来，由提交时
        # 的区间校验管。复合索引的键带着分组值。带上这次读的观察的快照：range 关掉
        # phantom_check 时不登记它，之后 get 靠这条读空记录返回 None 时补登记。存快照是因为
        # 下面合并本事务的行时，截断读会把 obs 原地收窄（见 absent_snapshot）
        if not row_ids and point is not None and index_name in comp_cls.uniques_:
            absent_key = unique_key_of_query_(point, group_values)
            idmap.mark_absent(
                ref, index_name, absent_key, obs.absent_snapshot(absent_key)
            )

        ids = row_ids
        if local is not None:
            # (排序键, 行 id)：数据库读到的行拿掉本事务删掉、改走的，放进区间里本事务的行
            merged = [
                (key, row_id)
                for key, row_id in zip(obs.members, row_ids)
                if not local.gone(row_id)
            ]
            if own_rows and local.placed:
                sort_keys = partial(client.index_sort_keys_, ref, index_name)
                if placed := local.placed_between(*obs.query, sort_keys):
                    merged.extend(placed)
                    merged.sort(key=itemgetter(0), reverse=desc)
            if 0 < limit <= len(merged):
                del merged[limit:]
                # 截断读只观察到看到的最后一行为止，同库里直接读到 limit 行
                client.shrink_observation_(obs, merged[-1][0], desc)
            ids = [row_id for _key, row_id in merged]

        # 取行：缓存里有的（含本事务的行）直接用，没有的一次批量读回、放入缓存
        cached, index_of, miss_ids = idmap.lookup(ref, ids)
        fetched: np.recarray | None = None
        missing: list[int] = []
        if miss_ids:
            # 读不到的行是读索引与取行之间刚被删除的，跳过（记进观察，commit 直接判竞态）
            fetched, missing = await client.get_many_array_(ref, miss_ids)
            if cached is not None or idmap.has_any(ref, miss_ids):
                # 读库期间，同一事务的别的协程（asyncio.gather）可能把其中一些行读进了缓存，也
                # 可能改了、删了原来就在缓存里的：重新查一次，都以缓存此刻的内容为准，缓存里还
                # 没有的才放进去，同顺序执行时命中缓存一样。交回旧的内容，调用方改完 update
                # 回去，就把别的协程的修改盖掉了。版本不同也用缓存的：版本号分不出新旧，提交时
                # 它的 VER 照常校验。
                # 结果里是哪些行不保证：本事务的改动只按读开始时合并（local、截断都在读之前
                # 算好），别的协程在读的期间改了查询列的话，可能有不满足查询条件的行，也不一定
                # 和哪种顺序执行一致。读索引期间写也一样
                cached, index_of, miss_ids = idmap.lookup(ref, ids)
                fetched = cast(np.recarray, fetched[np.isin(fetched["id"], miss_ids)])
            if len(fetched) == 1:
                # 点查通常只取一行：单行缓存路径比按批加入快
                idmap.add_clean(ref, fetched[0])
            elif len(fetched) > 1:
                idmap.add_clean(ref, fetched)
        # 复合索引的点查值带着分组值（同 negative observation 的键），提交时据此判定 unique 点查
        # 是否已由别的检查保证
        obs.point = (
            unique_key_of_query_(point, group_values)
            if group_values and point is not None
            else point
        )
        obs.missing = missing
        if fetched is not None and len(miss_ids) == len(ids):
            # 全是读回的行：读回的这批就是结果。缓存存的是拷贝，返回值与缓存互不影响
            return fetched, obs

        # 按顺序整批填进结果：缓存里的、读回的各一次。两边都不在的跳过：读索引之后被删了
        # （读回时已读不到，或者同一事务的别的协程删了它）。读回的按实际读回的行算：重新查过
        # 缓存时，miss_ids 里可能有没去读库的 id（本事务 insert 的行在读库期间被删掉）
        fetched_ids = set() if fetched is None else set(fetched["id"].tolist())
        cached_pos: list[int] = []
        cached_idx: list[int] = []
        fetched_pos: list[int] = []
        size = 0
        for row_id in ids:
            if (i := index_of.get(row_id)) is not None:
                cached_pos.append(size)
                cached_idx.append(i)
            elif row_id in fetched_ids:
                fetched_pos.append(size)
            else:
                continue
            size += 1
        result = np.empty(size, dtype=comp_cls.dtypes)
        if cached is not None and cached_pos:
            result[cached_pos] = cached[cached_idx]
        if fetched is not None and fetched_pos:
            result[fetched_pos] = fetched
        return result.view(RowArray), obs

    def _moved_in_range(
        self,
        local: LocalIndex,
        index_name: str,
        left: PyScalar,
        right: PyScalar | None,
        group: Mapping[str, Any] | None = None,
    ) -> int:
        """
        本事务删掉、改走的库里行里，原值落在这次查询区间里的有几行（数据库会读到它们）。行不多
        时全算上、不细算（见 `_COUNT_ALL_MOVED_UPTO`）
        """
        if len(local.moved) <= _COUNT_ALL_MOVED_UPTO:
            return len(local.moved)
        client = self._session.master_or_servant
        lo, hi = client.index_query_keys_(
            self.ref, index_name, left, right, group=group
        )
        sort_keys = partial(client.index_sort_keys_, self.ref, index_name)
        return local.moved_between(lo, hi, sort_keys)

    async def insert(self, row: np.record) -> None:
        """
        向Session中添加一行待插入数据。

        只在本地 IdentityMap 检查 unique：同一事务内已有同值行 → 立即抛 `UniqueViolation`。
        与数据库既有数据的主键 / unique 冲突不在此检查（0 往返），由 `commit()` 原子判定：
        本事务曾 `get`（或等值 `range` / `count`）观察该值不存在 → `RaceCondition`（自动重试），
        否则 → `UniqueViolation`。
        要提前确认可调用 `is_unique_conflicts`。

        本事务删掉的库里的行，不能再用同一个 id insert（`upsert` 锚定这个 id 新建也一样），
        抛 `ValueError`：要改这行请直接 `update`。

        提交序号列（`commit_seq`）由提交脚本发号，insert 时它必须是 0，否则抛 `ValueError`。

        Parameters
        ----------
        row: np.record
            待插入的行数据，必须是 `c-struct` 格式。
        """
        assert row["_version"] == 0, "Insert row's _version must be 0."
        seq_name = self.ref.comp_cls.commit_seq_
        if seq_name is not None and row[seq_name] != 0:
            raise ValueError(
                _(
                    "{comp_name}.{field} 是提交序号列（commit_seq），号由提交时发，insert 时"
                    "必须是 0，收到：{value}"
                ).format(
                    comp_name=self.ref.comp_cls.name_,
                    field=seq_name,
                    value=row[seq_name],
                )
            )
        if self._session.explicit_ids_only and int(row["id"]) == 0:
            raise ValueError(
                _(
                    "{comp_name} 的 insert 行 id 为 0：本 Session 不发雪花号，"
                    "请用 new_row(id_=...) 显式给出非零 id"
                ).format(comp_name=self.ref.comp_cls.name_)
            )
        if self._session.idmap.is_deleted(self.ref, row["id"]):
            # 放行的话缓存里会有两行同 id：事务内按 id 读到的是删掉的旧行，提交时也不会
            # 先删再插，只会报主键冲突
            raise ValueError(
                _(
                    "{comp_name} 的行 id={row_id} 已在本事务中删除，不能再用同一个 id "
                    "insert；要改这行请直接 update，不要先删再插"
                ).format(comp_name=self.ref.comp_cls.name_, row_id=row.id)
            )

        changed_fields = self._get_changed_fields(row)
        assert "id" in changed_fields, _(
            "session中已存在该row id({row_id})，插入操作必须没有旧数据。"
        ).format(row_id=row.id)

        # 本地（同事务）unique 检查，0 往返；与库中既有数据的冲突由 commit 判定
        if field := self._local_has_unique_conflicts(
            row, self._affected_uniques(changed_fields)
        ):
            raise UniqueViolation(
                f"Insert failed: row.{field} violates a unique index "
                "(duplicate within transaction)"
            )

        self._session.idmap.add_insert(self.ref, row)

    async def update(self, row: np.record) -> None:
        """
        向Session中添加一行待更新数据。

        只在本地 IdentityMap 检查 unique（同事务内重复 → 立即抛 `UniqueViolation`）；
        与数据库既有数据的冲突由 `commit()` 判定，规则同 `insert`。

        提交序号列（`commit_seq`）不能改；库里已经有号的行也不能改它的分组列（搬到别的组会和那
        一组的号重复），都抛 `ValueError`。本事务 insert、还没提交的行，以及库里号 ≤ 0（没有号的
        历史行）可以改分组列。

        Parameters
        ----------
        row : np.record
            待更新的行数据，必须是 `c-struct` 格式。
        """
        changed_fields = self._get_changed_fields(row)
        # 检查row.id在cache中存在
        if "id" in changed_fields:
            raise LookupError("Cannot update: row id not found in cache.")

        # 检查和cache中的_version一致
        if "_version" in changed_fields:
            raise ValueError("Cannot update _version field.")

        # 检查有修改的列
        if len(changed_fields) == 0:
            raise ValueError("No fields changed, cannot update.")

        if (seq_name := self.ref.comp_cls.commit_seq_) is not None:
            self._check_commit_seq_update(row, seq_name, changed_fields)

        # 本地（同事务）unique 检查，0 往返；与库中既有数据的冲突由 commit 判定
        if field := self._local_has_unique_conflicts(
            row, self._affected_uniques(changed_fields)
        ):
            raise UniqueViolation(
                f"Update failed: row.{field} violates a unique index "
                "(duplicate within transaction)"
            )

        self._session.idmap.update(self.ref, row)

    def _check_commit_seq_update(
        self, row: np.record, seq_name: str, changed_fields: set[str]
    ) -> None:
        """
        update 时提交序号列的限制：号不能改；有号的行（库里的号 > 0）不能改分组列。分组列和库里
        的值比（`db_row`），不和缓存比：本事务 insert 的行没有 db_row，号在提交时按最终的组发
        """
        comp_cls = self.ref.comp_cls
        if seq_name in changed_fields:
            raise ValueError(
                _(
                    "{comp_name}.{field} 是提交序号列（commit_seq），号由提交时发，不能修改"
                ).format(comp_name=comp_cls.name_, field=seq_name)
            )
        groups = comp_cls.index_groups_[seq_name]
        if not groups or changed_fields.isdisjoint(groups):
            return
        db_row = self._session.idmap.db_row(self.ref, int(row["id"]))
        if db_row is None or db_row[seq_name] <= 0:
            return
        moved = [col for col in groups if row[col] != db_row[col]]
        if moved:
            raise ValueError(
                _(
                    "{comp_name}.{cols} 是提交序号列 {field} 的分组列，这一行已经有号"
                    "（{seq}），不能改分组列：搬到别的组会和那一组的号重复"
                ).format(
                    comp_name=comp_cls.name_,
                    cols=", ".join(moved),
                    field=seq_name,
                    seq=int(db_row[seq_name]),
                )
            )

    def upsert(self, **kwargs: IndexScalar) -> UpsertContext:
        """
        使用async with语法，根据Unique索引，查询并返回一行数据，如果不存在则返回新行数据。
        在退出上下文时，自动插入新行，或是更新已有行。

        Examples
        --------
        ::

            async with session.using(Order).upsert(id=1234567890) as order:
                order.status = "completed"

        Parameters
        ----------
        kwargs: IndexScalar
            查询字段和值，例如 `id=1234567890`。只能查询一个字段，且该字段必须为unique索引。
            组内唯一的复合索引（`unique=True, groupby=...`）要同时给出全部分组列，例如
            `upsert(name="abc", zone=3)`，新建的行会写入这些分组值。
            值和 `get` 一样按字面比较，开头的 `(` / `[` 不是区间标记。
            字符串锚定值超过列宽时没有行能匹配，要新建行时抛 ValueError（存进去会被截断，之后
            拿这个值查不到它）。
        """
        index_name, query_value, group = self._point_kwargs(kwargs, unique_only=True)
        if query_value is None:
            # 不然要到 UpsertContext 里调 get 时才报错，报的是 get 位置参数写法的错，看不懂
            raise ValueError(
                _("{comp_name} 的 upsert：{index_name} 的值不能是 None").format(
                    comp_name=self.ref.comp_cls.name_, index_name=index_name
                )
            )

        # 检查index_name存在且为unique索引。用 raise 不用 assert：-O 下 assert 会被去掉，非 unique
        # 的锚（比如提交序号列）就会被放过去
        comp_cls = self.ref.comp_cls
        if index_name not in comp_cls.uniques_:
            raise ValueError(
                _(
                    "upsert只能用于unique索引，{comp_name}组件的{index_name}不是unique索引"
                ).format(comp_name=comp_cls.name_, index_name=index_name)
            )
        # 分组值当场校验（漏给、多给、值不合法都抛 ValueError），新行要写规范化后的值
        group_values = resolve_group_(comp_cls, index_name, group)

        return UpsertContext(self, index_name, query_value, group, group_values)

    def delete(self, row_id: int) -> None:
        """
        向Session中添加一行待删除数据。

        Parameters
        ----------
        row_id : int
            待删除行的主键ID。
        """
        old_row, row_stat = self._session.idmap.get(self.ref, row_id)
        if old_row is None or row_stat == RowState.DELETE:
            raise LookupError("Row not existing: not in cache or already deleted.")

        self._session.idmap.mark_deleted(self.ref, row_id)


class UpsertContext:
    """用于在事务中执行UpdateOrInsert操作的上下文管理器。"""

    def __init__(
        self,
        repo: SessionRepository,
        index_name: str,
        query_value: IndexScalar,
        group: Mapping[str, Any] | None = None,
        group_values: tuple = (),
    ) -> None:
        self.clean_data = None
        self.row_data = None
        self.insert = None
        self.repo = repo
        self.index_name = index_name
        self.query_value = query_value
        # 复合 unique 索引的分组值：原样的给 get 查询，规范化后的写进新行
        self.group = group
        self.group_values = group_values

    async def __aenter__(self) -> np.record:
        existing_row = await self.repo.get(
            self.index_name, self.query_value, _group=self.group
        )
        if existing_row is not None:
            self.row_data = existing_row
            self.clean_data = existing_row.copy()
            self.insert = False
        elif self.index_name == "id":
            # 锚定主键：新行直接用锚定值做 id，不发雪花号（也就不依赖 SnowflakeID 初始化）
            self.row_data = self.repo.ref.comp_cls.new_row(id_=int(self.query_value))
            self.insert = True
        elif self.repo.session.explicit_ids_only:
            raise LookupError(
                _(
                    "{comp_name}.{index_name}={value} 不存在：本 Session 不发雪花号，"
                    "upsert 只允许命中已有行，或改用 upsert(id=...) 显式给出 id"
                ).format(
                    comp_name=self.repo.ref.comp_cls.name_,
                    index_name=self.index_name,
                    value=self.query_value,
                )
            )
        else:
            comp_cls = self.repo.ref.comp_cls
            # 字符串列存进去会按列宽截断，查询值却不截断：锚定值放不下的话，新行存的是截断后的
            # 值，拿原值永远查不到它，下次 upsert 又读空、去插入，撞上这一行报 UniqueViolation
            if overflows_column_(comp_cls, self.index_name, self.query_value):
                raise ValueError(
                    _(
                        "upsert 的锚定值超过了 {comp_name}.{index_name} 的列宽 {max_len}："
                        "{value}。新行存进去会被截断，之后拿这个值查不到它"
                    ).format(
                        comp_name=comp_cls.name_,
                        index_name=self.index_name,
                        max_len=comp_cls.str_max_len(self.index_name),
                        value=repr(self.query_value),
                    )
                )
            self.row_data = comp_cls.new_row()
            self.row_data[self.index_name] = self.query_value
            for col, value in zip(
                comp_cls.index_groups_[self.index_name], self.group_values
            ):
                self.row_data[col] = value
            self.insert = True
        return self.row_data

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        if exc_type is None:
            assert self.row_data is not None
            if self.insert:
                # 锚定字段在 __aenter__ 已 get 读空、并被登记为“观察不存在”。若提交前被
                # 并发插入，commit 会据此把锚定字段的冲突判为 RaceCondition（重试后 get
                # 命中转 update）；非锚定的其他unique列冲突仍是确定性 UniqueViolation。
                # 见 IdentityMap.get_absent_unique_fields。
                await self.repo.insert(self.row_data)
            else:
                assert self.clean_data is not None
                # 无修改不更新，行保持 CLEAN，提交时按纯读校验版本。和 update、提交用同一个
                # changed_fields 判定，否则含 NaN 的行会在这里判成有修改、提交时判成没修改，
                # 既不写入也不校验版本
                if not changed_fields(self.row_data, self.clean_data):
                    return
                await self.repo.update(self.row_data)
