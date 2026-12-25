"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, NoReturn, cast

import numpy as np

from ...i18n import _
from ...native import core
from ..rows import RowArray, schema_of
from .base import (
    BackendClient,
    RowFormat,
    UniqueViolation,
    literal_bound_,
    overflows_column_,
    resolve_group_,
)
from .idmap import RowState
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
# 数据库能收的最大 limit、行 id（int64）
_INT64_MAX = (1 << 63) - 1

IN_CORE: dict[str, Callable[..., Any]] = {}
"""`SessionRepository` 里实现在 C++ 的方法：{名字: 只有签名和文档的声明}。C++ 的方法不带签名，生成 API 文档时用它"""


def in_core[F: Callable[..., Any]](stub: F) -> F:
    """
    方法实现在 C++ 里（`core.Repo` 的同名方法，native/src/repo.cpp），Python 这里只有签名和文档。类上留下的就是 C++ 的
    方法，调用时不经过 Python。
    """
    IN_CORE[stub.__name__] = stub
    return cast(F, getattr(core.Repo, stub.__name__))


def _slow_path[F: Callable[..., Any]](method: F) -> F:
    """`*_slow_` 方法：参数给多了之类的报错里写用户调的那个方法，不写它自己的名字"""
    public = method.__name__.removesuffix("_slow_")
    method.__qualname__ = f"SessionRepository.{public}"
    return method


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


class SessionRepository(core.Repo):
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

    # ============ 读 ============

    @in_core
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
        raise NotImplementedError

    @in_core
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
        以返回的那一刻为准：读的期间 `asyncio.gather` 的别的协程做的 insert、update、delete 也算。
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
        raise NotImplementedError

    @in_core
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
            `limit=-1`。只有数值字段能这么写，字符串字段的边界只能是 str / bytes。边界写
            `None` 报 `ValueError`。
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
        raise NotImplementedError

    @in_core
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
        raise NotImplementedError

    # ============ 写 ============

    @in_core
    async def insert(self, row: np.record) -> None:
        """
        向Session中添加一行待插入数据。

        只在本事务的缓存里检查 unique：同一事务内已有同值行 → 立即抛 `UniqueViolation`。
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
        raise NotImplementedError

    @in_core
    async def update(self, row: np.record) -> None:
        """
        向Session中添加一行待更新数据。

        只在本事务的缓存里检查 unique（同事务内重复 → 立即抛 `UniqueViolation`）；
        与数据库既有数据的冲突由 `commit()` 判定，规则同 `insert`。

        提交序号列（`commit_seq`）不能改；库里已经有号的行也不能改它的分组列（搬到别的组会和那
        一组的号重复），都抛 `ValueError`。本事务 insert、还没提交的行，以及库里号 ≤ 0（没有号的
        历史行）可以改分组列。

        Parameters
        ----------
        row : np.record
            待更新的行数据，必须是 `c-struct` 格式。
        """
        raise NotImplementedError

    @in_core
    def upsert(self, **kwargs: IndexScalar) -> core.Upsert:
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
        raise NotImplementedError

    @in_core
    def delete(self, row_id: int) -> None:
        """
        向Session中添加一行待删除数据。

        Parameters
        ----------
        row_id : int
            待删除行的主键ID。
        """
        raise NotImplementedError

    # ============ 提前检查 unique 冲突 ============

    def _unique_value(self, index_name: str, row: np.record) -> Any:
        """一行在 unique 索引上的值：单列索引是值，复合索引是 (分组值…, 值)"""
        value = row[index_name].item()
        groups = self.ref.comp_cls.index_groups_[index_name]
        return (*(row[col].item() for col in groups), value) if groups else value

    async def _remote_unique_conflict(
        self, row: np.record, fields: list[str]
    ) -> str | None:
        """row 在这些 unique 索引上的值，数据库里有没有别的行占着。返回占着的那个索引"""
        session = self._session
        client = session.master_or_servant
        index_groups = self.ref.comp_cls.index_groups_
        for name in fields:
            group = {col: row[col].item() for col in index_groups[name]}
            # 行里的值按字面查：以 ( / [ 开头的字符串不能被当成区间标记
            literal = literal_bound_(row[name].item())
            existing = await client.range(
                self.ref,
                name,
                literal,
                literal,
                1,
                False,
                RowFormat.ID_LIST,
                group=group or None,
            )
            if not existing:
                continue
            # 本事务删掉的、已经把这个值挪走的行不算：提交时豁免，这里也不算冲突
            cached, state = session.idmap.get(self.ref, existing[0])
            if state == RowState.DELETE:
                continue
            if cached is not None and state == RowState.UPDATE:
                taken = self._unique_value(name, row)
                if self._unique_value(name, cached) != taken:
                    continue
            return name
        return None

    async def is_unique_conflicts(
        self, row: np.record, insert=False
    ) -> tuple[str | None, bool]:
        """
        检查一行数据的Unique索引在本地和远程数据库中是否有冲突。

        这是**可选的提前检查**（每个 unique 字段 1 次往返）：`insert` / `update` 默认不再
        调用本方法，等价的判定在 `commit()` 时由后端原子执行。想在事务体内提前失败、或据此
        分支时可显式调用。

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
        ref, idmap = self.ref, self._session.idmap
        comp_cls = ref.comp_cls
        old, state = idmap.get(ref, row["id"])
        if state == RowState.DELETE:
            old = None
        if insert:
            assert old is None, _(
                "session中已存在该row id({row_id})，插入操作必须没有旧数据。"
            ).format(row_id=row.id)
        else:
            assert old is not None, _(
                "row id({row_id})在session中未寻到，更新操作必须有旧数据。"
            ).format(row_id=row.id)

        # 本地（同事务）冲突：确定性，非竞态
        if field := idmap.unique_conflict(ref, row, old):
            return field, False

        # 改了的列影响到的 unique 索引：复合 unique 索引改了分组列也算
        if old is None:
            changed = comp_cls.prop_idx_map_
        else:
            changed = schema_of(comp_cls).changes_to_db(row, old)
        fields = {
            name
            for col in changed
            for name in comp_cls.column_indexes_.get(col, ())
            if name in comp_cls.uniques_
        }
        # 远程冲突：优先判定「本事务曾观察其不存在」的列 → 竞态
        absent = {
            name
            for name in fields
            if idmap.observed_absent(ref, name, self._unique_value(name, row))
        }
        if field := await self._remote_unique_conflict(row, sorted(absent)):
            return field, True
        if field := await self._remote_unique_conflict(row, sorted(fields - absent)):
            return field, False
        return None, False

    # =========================================================================
    # 以下是内部方法，内核（native/src/repo.cpp）会调。
    # C++ 只收常见的写法，别的交给 *_slow_：核对参数、报错，或者换算成内核收的条件再交回去。读写的规则都在 C++
    # 里，这里没有。refuse_* 是内核判定不能写时来报错的，文案要翻译，所以放在 Python 里
    # =========================================================================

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

    def _range_query(
        self,
        method: str,
        index_name: str | None,
        _left: IndexScalar | None,
        _right: IndexScalar | None,
        _group: Mapping[str, Any] | None,
        kwargs: Mapping[str, tuple[IndexScalar, IndexScalar] | IndexScalar],
    ) -> tuple[str, PyScalar, PyScalar | None, Mapping[str, Any] | None]:
        """
        range、count 的区间参数 → (索引名, 下界, 上界, 分组值)。两种写法：
        kwargs 里恰好一个 字段=(下界, 上界)、其余是复合索引的分组值；或者 index_name、_left、
        _right，分组值用 _group 给、或者直接写成 kwarg（两样不能都给）。边界只把 np 标量转成
        python 值，由 `_keys` 规范化、校验。method 是报错消息里的方法名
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
            if _left is None or _right is None:
                # 上界是 None 的不拦的话，会当成只查下界那一个值
                raise ValueError(
                    _(
                        "{comp_name} 的查询：{index_name} 的上下界都不能是 None。数值字段不限"
                        "下界、上界时写 -inf、inf；只查一个值，两端写成一样的"
                    ).format(comp_name=self.ref.comp_cls.name_, index_name=index_name)
                )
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

        left, right = _to_py(_left), None if _right is None else _to_py(_right)
        return index_name, left, right, _group

    def _keys(
        self,
        index_name: str,
        left: PyScalar,
        right: PyScalar | None,
        group: Mapping[str, Any] | None,
    ) -> tuple[str, bytes, bytes, np.record, bool]:
        """
        查询条件换算成内核收的样子：索引名、匹配的排序键闭区间、一行填好了分组值（和点查的值）的
        数据、是不是点查，`core.Repo` 的 `*_at_` 方法要的就是它们。索引不存在，边界、分组值不合法抛
        ValueError
        """
        comp_cls = self.ref.comp_cls
        if index_name not in comp_cls.indexes_:
            raise ValueError(
                _("{comp_name} 组件没有叫 {index_name} 的索引").format(
                    comp_name=comp_cls.name_, index_name=index_name
                )
            )
        if left is None:
            # 不拦的话，浮点列会当成查 NaN
            raise ValueError(
                _("{comp_name} 的查询：{index_name} 的值不能是 None").format(
                    comp_name=comp_cls.name_, index_name=index_name
                )
            )
        # 复合索引要正好给出全部分组列，单列索引不能给
        group_values = resolve_group_(comp_cls, index_name, group)
        lo, hi = self._session.master_or_servant.index_query_keys_(
            self.ref, index_name, left, right, group=group
        )
        probe = np.zeros(1, dtype=comp_cls.dtypes)[0]
        for col, value in zip(comp_cls.index_groups_[index_name], group_values):
            probe[col] = value
        point = BackendClient.point_query_value_(
            comp_cls.dtype_map_[index_name], left, right
        )
        if point is not None:
            probe[index_name] = point
        return index_name, lo, hi, probe, point is not None

    @_slow_path
    async def get_by_id_slow_(self, row_id: Any) -> np.record | None:
        """内部方法：`get_by_id` 的少见写法"""
        row_id = int(row_id)
        if not -_INT64_MAX - 1 <= row_id <= _INT64_MAX:
            return None  # 存不下的 id，不会有这一行
        return await self.get_by_id(row_id)

    @_slow_path
    async def get_slow_(
        self,
        index_name: str | None = None,
        query_value: IndexScalar | None = None,
        _group: Mapping[str, Any] | None = None,
        **kwargs: IndexScalar,
    ) -> np.record | None:
        """内部方法：`get` 的少见写法"""
        comp_name = self.ref.comp_cls.name_
        if index_name is None and query_value is None:
            index_name, query_value, _group = self._point_kwargs(kwargs, _group)
        else:
            # 位置参数写法，同 range、count：两个都要给；多给的 kwarg 是复合索引的分组值，不能
            # 静默丢掉（单列索引上给了，由 _keys 报错）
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
        if index_name == "id" and query_value is not None:  # None 由 _keys 报错
            resolve_group_(self.ref.comp_cls, "id", _group)
            return await self.get_by_id_slow_(query_value)
        # 查询值按字面比较：字符串开头的 ( / [ 不是区间标记（range 才是）。否则 "(cool)" 永远读空，插入时撞上已有的
        # 那行会判竞态，一直重试
        literal = literal_bound_(_to_py(query_value))
        return await self.get_at_(*self._keys(index_name, literal, None, _group))

    @_slow_path
    async def range_slow_(
        self,
        index_name: str | None = None,
        _left: IndexScalar | None = None,
        _right: IndexScalar | None = None,
        limit: int = 10,
        desc: bool = False,
        phantom_check: bool = True,
        _group: Mapping[str, Any] | None = None,
        **kwargs: tuple[IndexScalar, IndexScalar] | IndexScalar,
    ) -> np.recarray:
        """内部方法：`range` 的少见写法"""
        keys = self._keys(
            *self._range_query("range", index_name, _left, _right, _group, kwargs)
        )
        if type(limit) is bool or not isinstance(limit, (int, np.integer)):
            raise TypeError(
                _("range 的 limit 必须是整数，收到：{limit}").format(limit=repr(limit))
            )
        if limit == 0:
            return np.empty(0, dtype=self.ref.comp_cls.dtypes).view(RowArray)
        if not -_INT64_MAX <= limit <= _INT64_MAX:
            limit = -1  # 用很大的数表示不限
        return await self.range_at_(*keys, limit, desc, phantom_check)

    @_slow_path
    async def count_slow_(
        self,
        index_name: str | None = None,
        _left: IndexScalar | None = None,
        _right: IndexScalar | None = None,
        *,
        phantom_check: bool = True,
        _group: Mapping[str, Any] | None = None,
        **kwargs: tuple[IndexScalar, IndexScalar] | IndexScalar,
    ) -> int:
        """内部方法：`count` 的少见写法"""
        keys = self._keys(
            *self._range_query("count", index_name, _left, _right, _group, kwargs)
        )
        return await self.count_at_(*keys, phantom_check)

    @_slow_path
    def upsert_slow_(self, **kwargs: IndexScalar) -> core.Upsert:
        """内部方法：`upsert` 的少见写法"""
        comp_cls = self.ref.comp_cls
        index_name, query_value, group = self._point_kwargs(kwargs, unique_only=True)
        if query_value is None:
            raise ValueError(
                _("{comp_name} 的 upsert：{index_name} 的值不能是 None").format(
                    comp_name=comp_cls.name_, index_name=index_name
                )
            )
        if index_name not in comp_cls.uniques_:
            raise ValueError(
                _(
                    "upsert只能用于unique索引，{comp_name}组件的{index_name}不是unique索引"
                ).format(comp_name=comp_cls.name_, index_name=index_name)
            )
        if index_name == "id":
            return self.upsert(id=self._stored_id(query_value))
        literal = literal_bound_(_to_py(query_value))
        keys = self._keys(index_name, literal, None, group)
        return self.upsert_at_(*keys, query_value)

    def _stored_id(self, value: Any) -> int:
        """upsert 锚定的 id。存不下的抛 ValueError"""
        row_id = int(value)
        if not -_INT64_MAX - 1 <= row_id <= _INT64_MAX:
            raise ValueError(
                _("upsert 的锚定值放不进 {comp_name}.id：{value}").format(
                    comp_name=self.ref.comp_cls.name_, value=repr(value)
                )
            )
        return row_id

    def refuse_upsert_(self, index_name: str, query_value: Any) -> NoReturn:
        """内部方法：upsert 没查到、又不能新建，由内核调用，在这里报错"""
        comp_cls = self.ref.comp_cls
        if self._session.explicit_ids_only:
            raise LookupError(
                _(
                    "{comp_name}.{index_name}={value} 不存在：本 Session 不发雪花号，"
                    "upsert 只允许命中已有行，或改用 upsert(id=...) 显式给出 id"
                ).format(
                    comp_name=comp_cls.name_, index_name=index_name, value=query_value
                )
            )
        # 新行存进去的不是锚定的值，拿它永远查不到这一行：下次 upsert 又读空、去插入，撞上这一行报 UniqueViolation
        if overflows_column_(comp_cls, index_name, query_value):
            raise ValueError(
                _(
                    "upsert 的锚定值超过了 {comp_name}.{index_name} 的列宽 {max_len}："
                    "{value}。新行存进去会被截断，之后拿这个值查不到它"
                ).format(
                    comp_name=comp_cls.name_,
                    index_name=index_name,
                    max_len=comp_cls.str_max_len(index_name),
                    value=repr(query_value),
                )
            )
        raise ValueError(
            _(
                "upsert 的锚定值放不进 {comp_name}.{index_name} 列：{value}。新行存进去就"
                "不是它了，之后拿这个值查不到这一行"
            ).format(
                comp_name=comp_cls.name_,
                index_name=index_name,
                value=repr(query_value),
            )
        )

    def refuse_write_(
        self, insert: bool, why: str, row: np.record, index_name: str | None
    ) -> NoReturn:
        """
        内部方法：这一行不能 insert / update，由内核判定、调用，在这里报错。why 是原因（见
        native/src/repo.cpp 的 insert_row、update_row），index_name 是撞了哪个 unique 索引
        """
        comp_cls = self.ref.comp_cls
        comp_name, seq_name = comp_cls.name_, comp_cls.commit_seq_ or ""
        if why == "array":
            raise AssertionError(
                _("不能用np.recarry类型，请用np.recarry[0]转换为record")
            )
        if why == "unique":
            raise UniqueViolation(
                f"{'Insert' if insert else 'Update'} failed: row.{index_name} violates "
                "a unique index (duplicate within transaction)"
            )
        if insert:
            if why == "version":
                raise AssertionError("Insert row's _version must be 0.")
            if why == "seq":
                raise ValueError(
                    _(
                        "{comp_name}.{field} 是提交序号列（commit_seq），号由提交时发，insert 时"
                        "必须是 0，收到：{value}"
                    ).format(comp_name=comp_name, field=seq_name, value=row[seq_name])
                )
            if why == "id":
                raise ValueError(
                    _(
                        "{comp_name} 的 insert 行 id 为 0：本 Session 不发雪花号，"
                        "请用 new_row(id_=...) 显式给出非零 id"
                    ).format(comp_name=comp_name)
                )
            if why == "deleted":
                raise ValueError(
                    _(
                        "{comp_name} 的行 id={row_id} 已在本事务中删除，不能再用同一个 id "
                        "insert；要改这行请直接 update，不要先删再插"
                    ).format(comp_name=comp_name, row_id=row["id"])
                )
            assert why == "exists", why
            raise AssertionError(
                _("session中已存在该row id({row_id})，插入操作必须没有旧数据。").format(
                    row_id=row["id"]
                )
            )
        if why == "missing":
            raise LookupError("Cannot update: row id not found in cache.")
        if why == "version":
            raise ValueError("Cannot update _version field.")
        if why == "unchanged":
            raise ValueError("No fields changed, cannot update.")
        if why == "seq":
            raise ValueError(
                _(
                    "{comp_name}.{field} 是提交序号列（commit_seq），号由提交时发，不能修改"
                ).format(comp_name=comp_name, field=seq_name)
            )
        assert why == "seq group", why
        db_row = self._session.idmap.db_row(self.ref, row["id"])
        assert db_row is not None
        groups = comp_cls.index_groups_[seq_name]
        raise ValueError(
            _(
                "{comp_name}.{cols} 是提交序号列 {field} 的分组列，这一行已经有号"
                "（{seq}），不能改分组列：搬到别的组会和那一组的号重复"
            ).format(
                comp_name=comp_name,
                cols=", ".join(col for col in groups if row[col] != db_row[col]),
                field=seq_name,
                seq=int(db_row[seq_name]),
            )
        )
