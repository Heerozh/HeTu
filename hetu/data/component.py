"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

import inspect
import json
import keyword
import logging
import operator
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, ClassVar, Literal, cast, overload

import numpy as np

from ..common import Singleton, csharp_keyword
from ..common.permission import Permission
from ..common.snowflake_id import SnowflakeID
from ..i18n import _
from ..native import core
from .rows import RowArray, row_dtype, schema_of

logger = logging.getLogger("HeTu.root")
SNOWFLAKE_ID = SnowflakeID()

# 单行数据是 np.record、多行是 np.recarray，两者读属性都是 numpy 自己的属性优先、字段其次：
# 字段叫 size 的话 row.size 读到的是 numpy 的 size（写却写进字段），rows.shape = ... 还可能
# 被当成 reshape。按运行时的 dir() 取，numpy 升级新加的属性也能挡住
NUMPY_ROW_ATTRS = frozenset(dir(np.record)) | frozenset(dir(np.recarray))

# property_field(client_query=...) 能取的值：点查、点查加区间、只能点查自己（值 == ctx.caller）
CLIENT_QUERIES = ("point", "range", "caller")


@dataclass
class Property:
    """
    Component属性定义的内部数据结构。

    一般不直接实例化此类，而是通过 `property_field(...)` 在Component类中声明字段。
    Component使用c-struct like的定长数据模型，因此字段值不支持 `None` / nullable，
    也无法区分“未设置”和“设置为默认值”。有nullable需求的列应拆成单独Component，
    再通过 `owner` 或其他字段关联。
    """

    default: Any
    """属性默认值。所有字段都必须有默认值，且不能为 `None`。"""

    unique: bool = False
    """是否是唯一索引。用于高效精确查询；开启后要求字段值唯一并强制启用 `index`。"""

    index: bool = False
    """是否是排序索引。开启后可按该字段进行索引查询；索引数量应控制。"""

    dtype: str | type = ""
    """字段数据类型。建议使用长度明确的NumPy dtype；留空时由type hint推导。"""

    point_sub: bool = False
    """是否支持高效点订阅（该索引的"值频道"）。开启后强制启用 `index`。"""

    hidden: bool = False
    """是否对客户端隐藏。开启后订阅推给客户端的行不带该字段，客户端也不能按它查询。"""

    groupby: tuple[str, ...] = ()
    """
    分组列。给了就建复合索引：按分组列分组、组内按本字段排序，查询时要同时给出全部分组列的值；
    `unique` 表示组内唯一。开启后强制启用 `index`。
    """

    commit_seq: bool = False
    """提交序号列：提交成功时由提交脚本发号，按组（`groupby`）从 1 连续编号。开启后强制启用 `index`。"""

    client_query: str | None = None
    """
    客户端订阅能怎么按这个索引查：`"point"`、`"range"`、`"caller"`，None 表示按默认。只是订阅入口
    的访问规则、不进 schema，定义之后以组件的 `client_queries_` 为准（按 schema 重建的 Property
    上它总是 None）。
    """


def property_field(
    default: Any,
    unique: bool = False,
    index: bool | None = None,
    dtype: str | type = "",
    point_sub: bool = False,
    hidden: bool = False,
    groupby: str | tuple[str, ...] | list[str] = (),
    commit_seq: bool = False,
    client_query: Literal["point", "range", "caller"] | None = None,
) -> Any:
    """
    Define a Component field declaration helper.

    定义 Component 的属性字段。它通常与 type hint 一起使用，在
    `@define_component` 处理 class 时被解析为内部 `Property` 定义。

    Examples
    --------
    >>> import numpy as np
    >>> class Position(BaseComponent):
    ...     x: np.float32 = property_field(default=0)
    ...     owner: np.int64 = property_field(default=0, unique=True)
    ...     name: str = property_field(default="hero", dtype="U16")

    Parameters
    ----------
    default : Any
        属性默认值。所有字段都必须提供默认值，且不能为 `None`。
        HeTu 的 Component 使用 c-struct like 的定长数据模型，不支持 nullable。
    unique : bool, default False
        是否为唯一索引。开启后字段值必须唯一，并会自动启用 `index`。
    index : bool | None, default None
        是否建立索引。

        - `None` 表示沿用 `unique or point_sub or groupby or commit_seq` 的值；
        - `False` 表示不建立普通索引；
        - `True` 表示建立普通索引。

        当 `unique`、`point_sub`、`groupby`、`commit_seq` 任一项开启时，即使显式传入
        `False`，后续定义阶段也会警告并强制修正为 `True`。
    dtype : str | type, default ""
        字段数据类型。留空时默认使用属性的 type hint。

        推荐使用长度明确的 NumPy dtype，例如 `np.int64`、`np.float32`、
        `"U8"`、`"<U32"`。字符串类型需要显式指定长度。
    point_sub : bool, default False
        该索引是否支持高效点订阅。开启后，点查询订阅（`range(Comp, field=v)`，省略
        `right` 或 `left == right`）只在有行进入 / 离开 `v` 时被叫醒；代价是每次有行
        "进入"某个值（insert、或字段改成该值），commit 都要多发一条 PUBLISH。
        不开启时，该索引上的点查询订阅退化为区间订阅：该索引任何写入都会叫醒它（服务器会
        打印警告）。常用于 `owner`、`zone` 这类"每人只订自己那个值"的索引。复合索引
        （`groupby`）用不上它，写了会警告并忽略，见 `groupby`。

        Whether point subscriptions on this index are efficient: a point query
        subscription only wakes up when rows enter or leave its value, at the cost of
        one PUBLISH per "enter" on commit. Without it, point subscriptions fall back to
        range-subscription behavior (woken by any write to the index) with a warning.
        Not used by composite (`groupby`) indexes: ignored with a warning.
    hidden : bool, default False
        是否对客户端隐藏该字段。开启后订阅（行 / 范围 / 整表）推给客户端的行不带这个字段，
        管理员连接也一样；只改了 hidden 字段的写入，客户端看不出变化，不推送。客户端也不能按
        hidden 字段订阅（会被拒绝，否则能用查询条件试探出它的值），所以不能同时声明
        `point_sub`。只影响发给客户端的数据：服务端代码照常读写，`ResponseToClient`
        返回的数据不过滤，`hetu build` 生成的客户端类不含该字段。改动它和改权限一样要跑
        `hetu upgrade`（只更新 schema 版本，不搬数据）。

        Hide the field from clients. Rows pushed by subscriptions (row / range /
        table) omit it, for admin connections too, and a write that only changes
        hidden fields is not pushed. Clients cannot subscribe by a hidden field
        either (rejected, since query conditions could probe its value), so it cannot
        be combined with `point_sub`. Server-side code reads and writes it as usual;
        `ResponseToClient` data is not filtered, and classes generated by
        `hetu build` leave it out. Changing it requires `hetu upgrade`, like changing
        permissions (only the schema version is updated, no data is moved).
    groupby : str | tuple[str, ...], default ()
        分组列，给了就建复合索引：按分组列分组、组内按本字段排序，例如
        `level = property_field(0, groupby="zone")` 是"每个 zone 里按 level 排序"。
        索引名仍是本字段名；查询时要同时给出全部分组列的值，比如
        `range(level=(10, 20), zone=3)`、`get(name="abc", zone=3)`。`unique=True` 表示组内
        唯一，不同组可以同值。每组单独存成一个 zset，按组订阅只被本组的写入叫醒，不需要也
        用不上 `point_sub`（写了会警告并忽略），commit 不为它多发 PUBLISH。分组列只能是整数、
        str、bytes 字段，可以修改，索引会跟着搬到新组。开启后强制启用 `index`。组很小（一两行）
        而分组值又是长字符串时，每组一个 key 的内存开销最大，约为单个大索引的 1.5~3.7 倍；
        常见的整数分组列、每组几行以上时反而更省。

        Group-by columns: builds a composite index, ordered by this field within each
        group. Queries must give every group-by column, e.g.
        `range(level=(10, 20), zone=3)`; `unique=True` means unique within a group.
        Each group is stored as its own zset, so group subscriptions are only woken by
        writes to their group without `point_sub` (ignored with a warning) and commits
        publish nothing for it. Group-by columns must be integer, str or bytes fields.
    commit_seq : bool, default False
        提交序号列：号在提交时由提交脚本发，所有检查都通过之后才发，例如
        `seq: np.int64 = property_field(0, commit_seq=True, groupby="owner")` 是"每个 owner
        各自从 1 连续编号"，不写 `groupby` 就是整张表一个序列。保证：

        - 提交成功才发号：冲突、重试、失败的事务都不消耗号；
        - 组内连续、按提交顺序，不重号、不回退；
        - 在同一个节点上读到 k 号时，1..k-1 号（没被删的）一定也读得到。

        例外是主库故障切换、从备份恢复、易失表维护之后号可能被复用，消费方的写法见文档。
        这一列由提交脚本写：insert 时必须是 0，update 不能改它；有号的行也不能改分组列。
        事务里 insert 之后、提交之前它一直是 0，按这个索引查不到这些行。dtype 只能是
        `np.int64`，default 必须是 0；不能同时 `unique`（组内唯一由发号保证）；`point_sub`
        用不上，写了警告并忽略；一个组件最多一个。开启后强制启用 `index`。

        Commit sequence: numbers are assigned by the commit script after every check
        passes, consecutive within each group (`groupby`) in commit order, starting
        at 1. Aborted, conflicting or retried transactions consume no numbers.
        Reading k on one node means 1..k-1 (unless deleted) are visible there too.
        Numbers may be reused after a failover, a backup restore or a volatile
        table flush. The column is written by the commit script only: it must be 0
        on insert, cannot be updated, and rows that have a number cannot change
        group. Inside the transaction it stays 0 and uncommitted rows do not appear
        on this index. Must be `np.int64` with default 0, cannot be `unique`, at
        most one per component; `point_sub` is ignored with a warning.
    client_query : str | None, default None
        客户端订阅时能怎么按这个索引查（服务端代码不受限）：

        - `"point"`：点查，即 `get`，或者省略 `right` / `left == right` 的 `range`；
        - `"range"`：点查和区间查询都行，单次行数受 `MAX_RANGE_LIMIT` 限制；
        - `"caller"`：只能点查自己，值必须等于登录的用户 id（`ctx.caller`）。

        不写时按默认：所有组件的 `id`，以及判定为相等（`eq`）的 RLS 组件（OWNER 一定是）的
        判定列和 unique 索引能点查，其中 OWNER 的 `owner` 默认是 `"caller"`；其余索引客户端都
        不能查，`id` 也不能做区间查询。声明会覆盖默认值。不允许的查询回 None、连接不断开，
        服务端打警告。字段必须已经建了索引（不会顺带建），不能是 hidden 的，`"caller"` 只能
        用在整数字段上。它只是订阅入口的访问规则，不进 schema，改动不用跑 `hetu upgrade`。
        RLS 组件上给别的索引开 `"range"` 也允许，但那样的查询是先查后筛：别人的行照样占
        limit 的名额。要按别的字段排自己的行，用按判定列分组的复合索引。

        How clients may query this index in subscriptions (server code is not
        restricted): `"point"` allows point queries, `"range"` point and range
        queries (rows capped by `MAX_RANGE_LIMIT`), `"caller"` point queries whose
        value equals the logged-in user id. By default only `id`, plus the judgment
        column and unique indexes of RLS components with an `eq` check, allow point
        queries (`owner` of OWNER components defaults to `"caller"`); other indexes
        are closed and `id` never allows range queries. A declaration overrides the
        default. Disallowed queries get None, the connection stays open and the
        server logs a warning. The field must already be indexed and cannot be
        hidden; `"caller"` needs an integer field. Not part of the schema: changing
        it needs no `hetu upgrade`.

    Returns
    -------
    Any
        内部 `Property` 对象。返回类型标注为 `Any` 是为了减少类型检查器对
        `class attribute default value` 的误报，运行时仍会被当作 `Property`
        处理。

    Notes
    -----
    `property_field(...)` 只负责声明字段元数据，真正的合法性校验会在
    `@define_component` 执行时完成，包括：

    - 字段名是否合法：不能是 Python / C# 关键字，也不能和 numpy 行数据
      （`np.record` / `np.recarray`）的属性同名，如 `size`、`item`、`shape`，
      否则 `row.size` 读到的是 numpy 的属性而不是字段值；
    - `default` 与 `dtype` 是否兼容；
    - `dtype` 是否可用于 NumPy structured array；
    - `unique/index/point_sub/hidden/groupby/commit_seq/client_query` 组合是否合法。
    """
    groupby = (groupby,) if isinstance(groupby, str) else tuple(groupby)
    # client_query 不参与推导：它只是访问规则，跟着它建索引的话改它就会改掉索引、要迁移
    if index is None:
        index = unique or point_sub or bool(groupby) or commit_seq
    return Property(
        default=default,
        unique=unique,
        index=index,
        dtype=dtype,
        point_sub=point_sub,
        hidden=hidden,
        groupby=groupby,
        commit_seq=commit_seq,
        client_query=client_query,
    )


class BaseComponent:
    """所有组件的基类"""

    # -------------------------------定义部分-------------------------------
    properties_: ClassVar[list[tuple[str, Property]]] = []  # Ordered属性列表
    name_: str
    namespace_: str
    permission_: Permission = Permission.USER
    rls_compare_: tuple[Callable[[Any, Any], bool], str, str] | None = None
    volatile_: bool = False  # 易失标记，此标记的Component每次维护会清空数据
    readonly_: bool = False  # 只读标记，暂无作用
    backend_: str  # 自定义该Component由哪个后端(数据库)负责储存和查询
    # 通知按声明发送：只有声明了的组件/索引，commit 才发表频道/值频道（PUBLISH 很贵，
    # 见 benchmark/redis_publish_cost_result.md）
    table_sub_: bool = False  # 允许整表订阅，commit 发表频道
    point_subs_: frozenset[str] = frozenset()  # 支持高效点订阅的索引，commit 发值频道
    # 不发给客户端的字段：内部版本号 _version，加上声明了 hidden 的属性
    hidden_fields_: tuple[str, ...] = ("_version",)
    # 客户端订阅能怎么按各索引查（索引名 → "point" / "range" / "caller"），不在里面的索引客户端
    # 不能查。不进 schema：define_component 按默认值和 client_query 声明算好，duplicate 从主组件
    # 拷过去；按 schema 重建的组件类（迁移、headless）只有 id 能点查，它们不服务客户端订阅
    client_queries_: Mapping[str, str] = MappingProxyType({"id": "point"})
    # ------------------------------内部变量-------------------------------
    dtypes: np.dtype  # np structured dtype
    """组件的numpy格式的dtype信息"""
    default_row_: np.recarray  # 默认空数据行
    prop_idx_map_: dict[str, int]  # 属性名->第几个属性（矩阵下标）的映射
    dtype_map_: dict[str, np.dtype]  # 属性名->dtype的映射
    bytes_fields_: frozenset[str]  # bytes（S 类型）属性名，后端要原样读写字节
    native_schema_: Any  # C++ 内核里的组件定义，见 rows.schema_of
    uniques_: set[str]  # 唯一索引的属性名集合
    indexes_: dict[str, bool]  # 索引名->是否是字符串类型 的映射
    # 索引名 -> 分组列（按声明顺序），每个索引都有，单列索引是 ()
    index_groups_: dict[str, tuple[str, ...]]
    # 列名 -> 用到这一列的索引名（它自己的单列索引、以它为分组列的复合索引）
    column_indexes_: dict[str, tuple[str, ...]]
    # 提交序号列（property_field(commit_seq=True)）的字段名，没有是 None。它的分组列就是
    # index_groups_[commit_seq_]
    commit_seq_: str | None = None
    json_: str  # Component定义的json字符串
    instances_: ClassVar[dict[str, dict[str, type[BaseComponent]]]] = {}  # 所有副本实例
    master_: type[BaseComponent] | None = None  # 该Component的主实例

    @staticmethod
    def make_json(
        properties,
        namespace,
        name,
        permission,
        volatile,
        readonly,
        backend,
        rls_compare,
        table_sub=False,
    ):
        return json.dumps(
            {
                "namespace": str(namespace),
                "name": str(name),
                "permission": permission.name,
                "rls_compare": rls_compare,
                "volatile": bool(volatile),
                "readonly": bool(readonly),
                "backend": str(backend),
                "table_sub": bool(table_sub),
                "properties": {
                    name: {
                        "default": (
                            prop.default.decode("utf8")
                            if type(prop.default) is bytes
                            else prop.default
                        ),
                        "unique": bool(prop.unique),
                        "index": bool(prop.index),
                        "dtype": np.dtype(prop.dtype).str,
                        "point_sub": bool(prop.point_sub),
                        # 只在开启时写：没用 hidden 的组件 schema 版本不变，不用为它迁移
                        **({"hidden": True} if prop.hidden else {}),
                        # 同上；统一写成列表，"zone" 与 ("zone",) 得到同一个 schema 版本
                        **({"groupby": list(prop.groupby)} if prop.groupby else {}),
                        # 同上
                        **({"commit_seq": True} if prop.commit_seq else {}),
                    }
                    for name, prop in properties.items()
                },
            }
        )

    @classmethod
    def load_json(cls, json_str: str, suffix: str = "") -> type[BaseComponent]:
        data = json.loads(json_str)
        if suffix:
            data["name"] += ":" + suffix
        # 如果是直接调用的BaseComponent.load_json，则创建一个新的类
        if cls is BaseComponent:
            comp: type[BaseComponent] = type(data["name"], (BaseComponent,), {})
        else:
            comp = cls
        comp.namespace_ = str(data["namespace"])
        comp.name_ = str(data["name"])
        comp.permission_ = Permission[data["permission"]]
        comp.volatile_ = bool(data["volatile"])
        comp.readonly_ = bool(data["readonly"])
        comp.backend_ = str(data["backend"])
        # 旧 meta（迁移路径会读）没有这个键，按未声明处理；属性的 point_sub、hidden 同理由
        # Property 默认值兜底
        comp.table_sub_ = bool(data.get("table_sub", False))
        comp.properties_ = [
            (name, Property(**prop)) for name, prop in data["properties"].items()
        ]
        comp.properties_ = sorted(comp.properties_, key=lambda x: x[0])
        for _name, prop in comp.properties_:
            prop.groupby = tuple(prop.groupby)  # json 里是列表
        comp.json_ = json.dumps(data)  # 重新序列化，保持一致
        comp.instances_ = {}
        # dump rls
        if rls := data["rls_compare"]:
            rls = (getattr(operator, rls[0]), *rls[1:])
        comp.rls_compare_ = rls
        # 成员变量初始化
        # 从properties生成np structured dtype，align为True更慢，arm服务器会好些
        comp.dtypes = row_dtype(
            comp.name_,
            np.dtype(
                [(name, prop.dtype) for name, prop in comp.properties_], align=False
            ),
        )
        comp.default_row_ = np.array(
            [tuple([prop.default for name, prop in comp.properties_])],
            dtype=comp.dtypes,
        ).view(RowArray)
        comp.uniques_ = {name for name, prop in comp.properties_ if prop.unique}
        comp.indexes_ = {
            name: np.dtype(prop.dtype).type in (np.str_, np.bytes_)
            for name, prop in comp.properties_
            if prop.unique or prop.index
        }
        comp.index_groups_ = {
            name: prop.groupby
            for name, prop in comp.properties_
            if prop.unique or prop.index
        }
        column_indexes: dict[str, list[str]] = {}
        for name, groups in comp.index_groups_.items():
            for col in (*groups, name):
                column_indexes.setdefault(col, []).append(name)
        comp.column_indexes_ = {
            col: tuple(names) for col, names in column_indexes.items()
        }
        comp.point_subs_ = frozenset(
            name for name, prop in comp.properties_ if prop.point_sub
        )
        comp.commit_seq_ = next(
            (name for name, prop in comp.properties_ if prop.commit_seq), None
        )
        comp.hidden_fields_ = (
            "_version",
            *(name for name, prop in comp.properties_ if prop.hidden),
        )

        comp.prop_idx_map_ = {}
        comp.dtype_map_ = {}
        for name, prop in comp.properties_:
            comp.prop_idx_map_[name] = len(comp.prop_idx_map_)
            comp.dtype_map_[name] = np.dtype(prop.dtype)
        comp.bytes_fields_ = frozenset(
            name for name, dtype in comp.dtype_map_.items() if dtype.kind == "S"
        )
        comp.native_schema_ = None  # 见 rows.schema_of，用到时按上面的定义重建

        return comp

    @classmethod
    def new_row(cls, id_=None) -> np.record:
        """返回空数据行，id请设置为None，会自动生成规范雪花uuid，用于insert"""
        row = cast(np.record, cls.default_row_[0].copy())
        if id_ is not None:
            row.id = id_
        else:
            row.id = SNOWFLAKE_ID.next_id()
        return row

    @classmethod
    def new_rows(cls, size) -> np.recarray:
        """返回多行空数据行，用于批量insert"""
        rows = (
            cls.default_row_.copy() if size == 1 else cls.default_row_.repeat(size, 0)
        )
        for i in range(size):
            rows[i].id = SNOWFLAKE_ID.next_id()
        return cast(np.recarray, rows)

    @classmethod
    def str_max_len(cls, prop_name: str) -> int:
        """返回字符串属性可存储的最大字符数（由该列 dtype 的列宽推导）。

        用途：把可配置的长度上限钳到实际列宽，避免在调用方硬编码列宽，例如
        ``min(user_cfg, MyComp.str_max_len("name"))``。仅适用于字符串(U)/
        字节(S)属性；其它 dtype 抛 ValueError。
        """
        dt = cls.dtype_map_[prop_name]
        if dt.kind not in ("U", "S"):
            raise ValueError(
                _("{cname}.{pname}不是字符串属性（dtype={d}）").format(
                    cname=cls.name_, pname=prop_name, d=dt.str
                )
            )
        # U(unicode)每字符4字节、S(bytes)每字符1字节：除以单字符宽度得字符数
        return dt.itemsize // np.dtype(dt.kind + "1").itemsize

    @classmethod
    def dict_to_struct(cls, data: dict) -> np.record:
        """从dict转换为c-struct like的类型，成为可直接传给数据库的行数据"""
        # 存储的行包含全部字段：整行一次构造，省掉复制默认行再逐字段赋值
        values = tuple(data[name] for name, _prop in cls.properties_)
        return np.array([values], dtype=cls.dtypes).view(RowArray)[0]

    @classmethod
    def struct_to_dict(cls, data: np.record) -> dict[str, Any]:
        """从c-struct like的行数据转换为typed dict"""
        # 也会直接在 BaseComponent 上调（不管是哪个组件的行），它没有 dtypes
        dtypes = getattr(cls, "dtypes", None)
        if core is not None and data.dtype == dtypes and not data.dtype.hasobject:
            return schema_of(cls).to_dict(data)
        assert data.dtype.names
        return dict(zip(data.dtype.names, data.item()))

    @classmethod
    def duplicate(cls, namespace: str, suffix: str) -> type[BaseComponent]:
        """
        复制一个新的副本组件。拥有相同的定义，但使用suffix结尾的新的名字。

        注意：只能在 define_system 时，传递成员变量时使用，如：
        ```
        @hetu.define_system(namespace="Loot", components=(Order.duplicate("Loot", "Copy"),))
        ```
        """
        if namespace == cls.namespace_ and not suffix:
            return cls

        instances = cls.instances_.setdefault(namespace, {})
        if suffix in instances:
            return instances[suffix]

        new_cls = BaseComponent.load_json(cls.json_, suffix)
        # client_query 不在 schema 里，load_json 拿不到，从主组件拷
        new_cls.client_queries_ = cls.client_queries_
        instances[suffix] = new_cls
        new_cls.master_ = cls
        return new_cls

    @classmethod
    def get_duplicates(cls, namespace: str) -> dict[str, type[BaseComponent]]:
        """获取此Component在指定namespace下的所有副本实例"""
        return cls.instances_.get(namespace, {})

    @classmethod
    def is_rls(cls) -> bool:
        """判断此Component是否是RLS权限"""
        return cls.permission_ in (Permission.OWNER, Permission.RLS)


class ComponentDefines(metaclass=Singleton):
    """
    储存所有定义了的Component
    """

    def __init__(self):
        self._components: dict[str, dict[str, type[BaseComponent]]] = {}

    def clear_(self):
        cores = self._components.get("core", {})
        self._components.clear()
        # 不清除core组件，因为这些都是系统组件
        self._components["core"] = cores

    def get_all(self, namespace: str | None = None) -> list[type[BaseComponent]]:
        """返回所有Component类，但一般不使用此方法，而是用SystemClusters().get_clusters()获取用到的表"""
        if namespace:
            return list(self._components.get(namespace, {}).values())
        else:
            return [
                comp for comps in self._components.values() for comp in comps.values()
            ]

    def get_component(self, namespace: str, component_name: str) -> type[BaseComponent]:
        return self._components[namespace][component_name]

    def add_component(
        self, namespace: str, component_cls: type[BaseComponent], force: bool = False
    ):
        comp_map = self._components.setdefault(namespace, {})
        if not force:
            assert component_cls.name_ not in comp_map, _("Component重复定义")
        comp_map[component_cls.name_] = component_cls


@overload
def define_component(
    cls: type[BaseComponent],
    /,
    *,
    namespace: str = "default",
    force: bool = False,
    permission: Permission = Permission.USER,
    volatile: bool = False,
    # readonly: bool = False,
    backend: str = "default",
    rls_compare: tuple[str, str, str] | None = None,
    table_sub: bool = False,
) -> type[BaseComponent]: ...
@overload
def define_component(
    cls: None = None,
    /,
    *,
    namespace: str = "default",
    force: bool = False,
    permission: Permission = Permission.USER,
    volatile: bool = False,
    # readonly: bool = False,
    backend: str = "default",
    rls_compare: tuple[str, str, str] | None = None,
    table_sub: bool = False,
) -> Callable[[type[BaseComponent]], type[BaseComponent]]: ...
def define_component(
    _cls=None,
    /,
    *,
    namespace: str = "default",
    force: bool = False,
    permission=Permission.USER,
    volatile=False,
    # readonly=False,
    backend: str = "default",
    rls_compare: tuple[str, str, str] | None = None,
    table_sub: bool = False,
) -> Callable[[type[BaseComponent]], type[BaseComponent]] | type[BaseComponent]:
    """
    定义Component组件的schema模型

    Examples
    --------
    >>> import hetu
    >>> import numpy as np
    >>> @hetu.define_component(namespace="ssw")
    ... class Position(hetu.BaseComponent):
    ...     x: np.float32 = hetu.property_field(default=0)
    ...     y: np.float32 = hetu.property_field(default=0)
    ...     owner: np.int64 = hetu.property_field(default=0, unique=True)
    ...     name: str = hetu.property_field(default="12345678", dtype="U8")

    Parameters
    ----------
    namespace: str
        你的项目名，主要为了区分不同项目的同名Component。
        不同于System，Component的Namespace可以随意填写，只要被System引用了都会加载。
        如果为"core"，则此Component即使没被任何System引用，也会被加载。
    volatile: bool
        是否是易失表，设为True时，每次维护你的数据会被清除，请小心。
    backend: str
        指定Component后端，对应配置文件中BACKENDS的字典key。默认为default，对应BACKENDS配置中第一个
    permission: Permission
        设置读取权限，只对hetu client sdk连接起作用，服务器端代码不受限制。

        - everybody: 任何客户端连接都可以读，适合读一些服务器状态类的数据，如在线人数
        - user: 只有已登录的客户端都连接可以读
        - admin: 只有管理员连接可以读。admin是后台管理工具用的root级权限，不要给游戏客户端的连接
        - owner: 只能读取到owner属性值==登录的用户id（`ctx.caller`）的行，未登录的客户端无法读取。
                 此权限等同rls权限，且`rls_compare=('eq', 'owner', 'caller')`
        - rls: 行级权限，需要配合`rls_compare`参数使用，定义具体的行级权限逻辑
        - gm: **不可用** GM只用于System/Endpoint的调用权限，GM读数据和普通玩家一样

    rls_compare: tuple[str, str, str] | None
        当permission设置为RLS(行级权限)时，定义行级安全的比较函数和属性名。

        - rls_compare[0]: operator比较方法字符串，如"lt", "gt"等。参考python operator标准运算符函数模块
        - rls_compare[1]: 组件属性名字符串
        - rls_compare[2]: Context属性名字符串，或Context.user_data的key名

        只有operator比较后返回True时允许读取此行。如果属性不存在，按nan处理（无法和任何值比较）。
    table_sub: bool
        是否允许整表订阅（客户端 `WatchTable` / `subscribe_table`）。开启后该组件的每次
        commit 都要多发一条表频道 PUBLISH（一个事务一张表一条），所以只给"行多、行小、很少变"
        的冷表开，如所有玩家的名字；未开启的组件，整表订阅会被拒绝。

        Allow whole-table subscriptions. Every commit touching this component then sends
        one table-channel PUBLISH, so enable it only for cold tables; whole-table
        subscriptions on other components are rejected.
    force: bool
        强制覆盖同名Component，单元测试用。
    _cls: class
        当所有参数使用默认值时，可以直接无参数使用，如::

            @define_component
            class Position(BaseComponent):
                ...

    Notes
    -----
    `property_field(default, unique, index, dtype, point_sub, hidden, groupby, commit_seq, client_query)` 是Component的属性定义，可定义默认值和数据类型。
        - `index` 表示此属性开启索引；
        - `unique` 表示属性值必须唯一，启动此项默认会同时打开index；
        - `point_sub` 表示此索引支持高效点订阅，启动此项默认会同时打开index；
        - `hidden` 表示此属性对客户端隐藏：订阅推送不带它，客户端也不能按它查询；
        - `groupby` 表示建复合索引：按分组列分组、组内按此属性排序，启动此项默认会同时打开index；
        - `commit_seq` 表示提交序号列：提交成功时由提交脚本按组从 1 连续发号，用户不能写，
          事务里 insert 之后、提交之前是 0，按这个索引查不到这些行，启动此项默认会同时打开index；
        - `client_query` 表示客户端订阅能怎么按此索引查（`"point"` / `"range"` / `"caller"`）。
          默认只有 id，以及判定为相等的 RLS 组件的判定列和 unique 索引能点查，其余索引客户端
          不能查。

    .. warning:: ⚠️ 警告：索引会降低全表性能，请控制数量。其中unique索引降低的更多。

    属性值的类型由type hint决定（如 `: np.float32`），请使用长度明确的np类型。
    字符串类型格式为"<U8"，U是Unicode，8表示长度，<表示little-endian。
    不想看到"<U8"在IDE里标红语法错误的话，可用 `name: str = property_field(dtype='<U8')` 方式。

    每个Component表都有个默认的主键`id: np.int64 = property_field(default=雪花uuid, unique=True)`，
    是一个uuid，无法修改。
    """

    def _normalize_prop(cname: str, fname: str, anno_type, prop: Property):
        # 如果未设置dtype，则用type hint
        if prop.dtype == "":
            prop.dtype = anno_type
        # 判断名称合法性
        if keyword.iskeyword(fname) or fname in ["bool", "int", "float", "str"]:
            raise ValueError(
                _("{cname}.{fname}属性定义出错，属性名不能是Python关键字。").format(
                    cname=cname, fname=fname
                )
            )
        if csharp_keyword.iskeyword(fname):
            raise ValueError(
                _("{cname}.{fname}属性定义出错，属性名不能是C#关键字。").format(
                    cname=cname, fname=fname
                )
            )
        # 只在定义时检查：迁移要用 load_json 加载旧 schema，旧表里撞名的列得能读出来
        if fname in NUMPY_ROW_ATTRS:
            raise ValueError(
                _(
                    "{cname}.{fname}属性定义出错，属性名不能和numpy行数据的属性同名，"
                    "否则row.{fname}读到的是numpy的属性而不是字段值，请换个名字。"
                ).format(cname=cname, fname=fname)
            )
        # 判断类型，以及长度合法性
        if np.dtype(prop.dtype).hasobject:
            raise ValueError(
                _(
                    "{cname}.{fname}属性的类型是Python对象（{dtype}），存进数据库会变成"
                    "文本，读回来就不是原来的类型了。请用数字或字符串类型；枚举请写明"
                    "数字类型，如 property_field(..., dtype=np.int8)。"
                ).format(cname=cname, fname=fname, dtype=prop.dtype)
            )
        assert np.dtype(prop.dtype).itemsize > 0, _(
            "{cname}.{fname}属性的dtype不能为0长度。str类型请用'<U8'方式定义"
        ).format(cname=cname, fname=fname)
        assert np.dtype(prop.dtype).type is not np.void, _(
            "{cname}.{fname}属性的dtype不支持void类型"
        ).format(cname=cname, fname=fname)
        # bool类型在一些后端数据库中不支持，强制转换为int8
        # 用numpy kind判断，可覆盖所有bool拼写（bool/np.bool_/"?"/"bool"/"|b1"/"<b1"...）
        if np.dtype(prop.dtype).kind == "b":
            prop.dtype = np.int8
        # 开启unique时，强制index为True
        if prop.unique:
            if not prop.index:
                logger.warning(
                    _(
                        "⚠️ [🛠️Define] {cname}.{fname}属性设置为unique时，"
                        "index不能设置为False。"
                    ).format(cname=cname, fname=fname)
                )
            prop.index = True
        # 复合索引用不上 point_sub：每组一个 zset，按组订阅订这一组 key 的 keyspace 通知，本来就
        # 只被本组的写入叫醒，commit 也不发值频道。写了就警告并当作没写
        if prop.groupby and prop.point_sub:
            logger.warning(
                _(
                    "⚠️ [🛠️Define] {cname}.{fname}属性设置了groupby（复合索引），"
                    "point_sub用不上已忽略：按组订阅本来就只被本组的写入叫醒。"
                ).format(cname=cname, fname=fname)
            )
            prop.point_sub = False
        # 提交序号列：值频道要在 Python 里按值命名，号要到提交脚本里才有，发不出来；带 groupby
        # 的上面已经忽略过了。要排在下面 hidden + point_sub 的报错之前，hidden 的提交序号列
        # 写了 point_sub 也是警告并忽略
        if prop.commit_seq:
            if prop.point_sub:
                logger.warning(
                    _(
                        "⚠️ [🛠️Define] {cname}.{fname}属性设置了commit_seq，"
                        "point_sub用不上已忽略：号要到提交时才有，发不出值频道。"
                    ).format(cname=cname, fname=fname)
                )
                prop.point_sub = False
            if not prop.index:
                logger.warning(
                    _(
                        "⚠️ [🛠️Define] {cname}.{fname}属性设置了commit_seq时，"
                        "index不能设置为False。"
                    ).format(cname=cname, fname=fname)
                )
                prop.index = True
        # 开启point_sub时，同样强制index为True（值频道是索引的"某个值"）
        if prop.point_sub and not prop.index:
            logger.warning(
                _(
                    "⚠️ [🛠️Define] {cname}.{fname}属性设置为point_sub时，"
                    "index不能设置为False。"
                ).format(cname=cname, fname=fname)
            )
            prop.index = True
        # 开启groupby时，同样强制index为True（复合索引）
        if prop.groupby and not prop.index:
            logger.warning(
                _(
                    "⚠️ [🛠️Define] {cname}.{fname}属性设置了groupby时，"
                    "index不能设置为False。"
                ).format(cname=cname, fname=fname)
            )
            prop.index = True
        # 客户端不能按 hidden 字段订阅，它的值频道不会有人订，point_sub 只会让 commit 白发通知
        if prop.hidden and prop.point_sub:
            raise ValueError(
                _(
                    "{cname}.{fname}属性定义出错，hidden属性不能同时设置point_sub："
                    "客户端不能按hidden属性订阅。"
                ).format(cname=cname, fname=fname)
            )
        # 判断default值必须设置
        assert prop.default is not None, _(
            "{cname}.{fname}默认值不能为None。所有属性都要有默认值，"
            "因为数据接口统一用c like struct实现，强类型struct不接受NULL/None值。"
        ).format(cname=cname, fname=fname)
        # 判断default值和dtype匹配，包括长度能安全转换
        can_cast = np.can_cast(np.min_scalar_type(prop.default), prop.dtype)
        non_numeric = (str, bytes)
        if not can_cast and type(prop.default) not in non_numeric:
            # min_scalar_type(1)会判断为uint8, prop.dtype为int8时判断会失败,所以要转为负数再判断一次
            default_value = -prop.default if prop.default != 0 else -1
            can_cast = np.can_cast(np.min_scalar_type(default_value), prop.dtype)
        assert can_cast, _(
            "{cname}.{fname}的default值："
            "{default_type}({default_value})"
            "和属性dtype({dtype})不匹配"
        ).format(
            cname=cname,
            fname=fname,
            default_type=type(prop.default).__name__,
            default_value=prop.default,
            dtype=prop.dtype,
        )

    def _rls_define_check(cname, properties):
        if permission == Permission.OWNER:
            assert rls_compare is None, _(
                "{cname}权限为OWNER时，不能设置rls_compare参数"
            ).format(cname=cname)
            assert "owner" in properties, _(
                "{cname}权限为OWNER时，必须有owner属性"
            ).format(cname=cname)
            # 取消, owner有很多地方需要不是唯一，比如每行一个道具的情况
            # if not properties['owner'].unique:
            #     logger.warning(f"⚠️ [🛠️Define] {cls.__name__}.owner属性不是unique唯一，"
            #                    f"你确定正确么？")
            assert np.issubdtype(properties["owner"].dtype, np.number), _(
                "{cname}的owner属性必需是numeric数字(int, np.int64, ...)类型"
            ).format(cname=cname)

        # 检查RLS定义
        if permission == Permission.RLS:
            assert rls_compare is not None, _(
                "{cname}权限为RLS时，必须通过rls_compare参数定义行级权限逻辑"
            ).format(cname=cname)
            assert all(type(e) is str for e in rls_compare), _(
                "{cname}.rls_compare参数必须全部是字符串类型"
            ).format(cname=cname)
            assert len(rls_compare) == 3, _(
                "{cname}.rls_compare参数必须只有3个元素)"
            ).format(cname=cname)

            assert hasattr(operator, rls_compare[0]), _(
                "{cname}权限为RLS: {rls_compare}，但operator模块没有{method}方法"
            ).format(cname=cname, rls_compare=rls_compare, method=rls_compare[0])

            assert rls_compare[1] in properties, _(
                "{cname}权限为RLS: {rls_compare}，但表没有定义{prop}属性"
            ).format(cname=cname, rls_compare=rls_compare, prop=rls_compare[1])

    def _groupby_define_check(cname: str, properties: dict[str, Property]):
        """
        复合索引（groupby）的定义检查。要在所有字段都经过 _normalize_prop 之后做：分组列的
        dtype 看的是规范化之后的（bool 已转成 int8）。类型按 dtype.kind 判断，不用
        issubdtype(np.integer)：timedelta64 也会被它当成整数，而索引编码处理不了它
        """
        for fname, prop in properties.items():
            if not prop.groupby:
                continue
            seen: set[str] = set()
            for col in prop.groupby:
                if not isinstance(col, str) or col in ("id", "_version"):
                    raise ValueError(
                        _(
                            "{cname}.{fname}的groupby定义出错，分组列必须是本组件的字段名，"
                            "不能是id、_version：{col!r}"
                        ).format(cname=cname, fname=fname, col=col)
                    )
                if col == fname:
                    raise ValueError(
                        _("{cname}.{fname}的groupby定义出错，不能按自己分组").format(
                            cname=cname, fname=fname
                        )
                    )
                if col not in properties:
                    raise ValueError(
                        _(
                            "{cname}.{fname}的groupby定义出错，组件没有字段`{col}`"
                        ).format(cname=cname, fname=fname, col=col)
                    )
                if col in seen:
                    raise ValueError(
                        _(
                            "{cname}.{fname}的groupby定义出错，分组列`{col}`重复了"
                        ).format(cname=cname, fname=fname, col=col)
                    )
                seen.add(col)
                kind = np.dtype(properties[col].dtype).kind
                if kind not in "iuUS":
                    raise ValueError(
                        _(
                            "{cname}.{fname}的groupby定义出错，分组列`{col}`只能是整数、"
                            "str、bytes类型，不能是{dtype}：浮点按等值分组没有意义，"
                            "NaN、-0.0 的相等也说不清"
                        ).format(
                            cname=cname,
                            fname=fname,
                            col=col,
                            dtype=np.dtype(properties[col].dtype),
                        )
                    )
            if np.dtype(prop.dtype).kind not in "iufUS":
                raise ValueError(
                    _("{cname}.{fname}属性定义出错，{dtype}类型不能建索引").format(
                        cname=cname, fname=fname, dtype=np.dtype(prop.dtype)
                    )
                )

    def _commit_seq_define_check(cname: str, properties: dict[str, Property]):
        """
        提交序号列（commit_seq）的定义检查，在所有字段都经过 _normalize_prop 之后做。default
        规范成 int 0：写成 0.0、False 时 json 也写 0，同一个定义只有一个 schema 版本
        """
        fields = [name for name, prop in properties.items() if prop.commit_seq]
        if len(fields) > 1:
            raise ValueError(
                _("{cname}定义出错，最多只能有一个commit_seq字段：{fields}").format(
                    cname=cname, fields=", ".join(fields)
                )
            )
        for fname in fields:
            prop = properties[fname]
            dtype = np.dtype(prop.dtype)
            # 提交脚本里的数是 Lua 的 double，2^53 以内精确；窄整数会在类型上限溢出
            if dtype.kind != "i" or dtype.itemsize != 8:
                raise ValueError(
                    _(
                        "{cname}.{fname}属性定义出错，commit_seq的类型只能是np.int64，"
                        "不能是{dtype}"
                    ).format(cname=cname, fname=fname, dtype=dtype)
                )
            # 0 表示"还没发号"，号从 1 开始
            default = prop.default
            if not isinstance(default, (int, float, np.number)) or default != 0:
                raise ValueError(
                    _(
                        "{cname}.{fname}属性定义出错，commit_seq的default必须是0："
                        "0表示还没发号，号从1开始"
                    ).format(cname=cname, fname=fname)
                )
            prop.default = 0
            # 未分配的行都是 0：登记成 unique 的话本地检查会让同组的第二次 insert 撞车
            if prop.unique:
                raise ValueError(
                    _(
                        "{cname}.{fname}属性定义出错，commit_seq不能同时设置unique："
                        "组内唯一由发号保证"
                    ).format(cname=cname, fname=fname)
                )
            # insert 时别的索引按 Python 手里的行（号还是 0）算 member，拿它当分组列的复合
            # 索引会把行放进号为 0 的那一组
            for other, other_prop in properties.items():
                if fname in other_prop.groupby:
                    raise ValueError(
                        _(
                            "{cname}.{other}的groupby定义出错，commit_seq字段`{fname}`"
                            "不能当分组列：它的号要到提交时才有"
                        ).format(cname=cname, other=other, fname=fname)
                    )
            # 按发出来的号判定可见性没有意义。只看真正生效的判定列：别的权限带了 rls_compare
            # 也不起作用；rls_compare 格式不对的，留给后面的 _rls_define_check 给出提示
            rls_col = None
            if permission == Permission.OWNER:
                rls_col = "owner"
            elif (
                permission == Permission.RLS
                and isinstance(rls_compare, (tuple, list))
                and len(rls_compare) == 3
            ):
                rls_col = rls_compare[1]
            if fname == rls_col:
                raise ValueError(
                    _(
                        "{cname}.{fname}属性定义出错，commit_seq字段不能用作行级权限的"
                        "判定列"
                    ).format(cname=cname, fname=fname)
                )

    def _hidden_index(properties: dict[str, Property], fname: str) -> bool:
        """这个索引客户端按它查会被拒（_hidden_query）：字段本身或它的分组列是 hidden 的"""
        prop = properties[fname]
        return prop.hidden or any(properties[col].hidden for col in prop.groupby)

    def _client_query_define_check(cname: str, properties: dict[str, Property]):
        """
        client_query 声明的检查，在所有字段都经过 _normalize_prop、_groupby_define_check 之后做：
        index 已按 unique / point_sub / groupby / commit_seq 补齐，分组列都已核过。用 raise 而不是
        断言，-O 下也要拦住
        """
        for fname, prop in properties.items():
            query = prop.client_query
            if query is None:
                continue
            if query not in CLIENT_QUERIES:
                raise ValueError(
                    _(
                        '{cname}.{fname}属性定义出错，client_query只能是"point"、"range"、'
                        '"caller"，不能是{query}'
                    ).format(cname=cname, fname=fname, query=repr(query))
                )
            # 不顺带建索引：client_query 只是访问规则，跟着它建索引的话改它就会改掉索引、要迁移
            if not prop.index:
                raise ValueError(
                    _(
                        "{cname}.{fname}属性定义出错，设置了client_query的字段要有索引，"
                        "请同时设置index=True（client_query不会顺带建索引）"
                    ).format(cname=cname, fname=fname)
                )
            if _hidden_index(properties, fname):
                raise ValueError(
                    _(
                        "{cname}.{fname}属性定义出错，hidden属性（或分组列里有hidden属性的"
                        "复合索引）不能设置client_query：客户端不能按hidden属性订阅"
                    ).format(cname=cname, fname=fname)
                )
            if query == "caller" and np.dtype(prop.dtype).kind not in "iu":
                raise ValueError(
                    _(
                        '{cname}.{fname}属性定义出错，client_query="caller"只能用在整数'
                        "字段上：它要和登录的用户id（ctx.caller）比较"
                    ).format(cname=cname, fname=fname)
                )

    def _client_queries(properties: dict[str, Property]) -> dict[str, str]:
        """
        客户端订阅能怎么按各索引查（client_queries_）：先填默认值，再用 client_query 声明覆盖。
        默认只有 id，以及判定为相等（eq）的 RLS 组件的判定列和 unique 索引能点查：判定列定死成
        一个值时结果要么全看得见、要么全看不见，unique 点查最多一行，都不会混进看不见的行。
        OWNER 的 owner 默认只能查自己：查别人的本来只能拿到空。判定不是相等的 RLS 组件看得见的
        行分布在很多个判定值上，挨个点查就能列出来，只默认开 id。hidden 的索引不默认开放（按它查
        会先被 _hidden_query 拒绝）。要在 OWNER 的 rls_compare 补上之后调
        """
        queries = {"id": "point"}
        if (
            permission in (Permission.OWNER, Permission.RLS)
            and rls_compare is not None
            and rls_compare[0] == "eq"
        ):
            for fname, prop in properties.items():
                if prop.unique and not _hidden_index(properties, fname):
                    queries[fname] = "point"
            col = rls_compare[1]
            judge = properties.get(col)  # 缺列由 _rls_define_check 报错，-O 下它是断言
            if judge is not None and judge.index and not _hidden_index(properties, col):
                queries[col] = "caller" if permission == Permission.OWNER else "point"
        for fname, prop in properties.items():
            if prop.client_query is not None:
                queries[fname] = prop.client_query
        return queries

    def warp(cls):
        # class名合法性检测
        if csharp_keyword.iskeyword(cls.__name__):
            raise ValueError(
                _("组件名({name})是C#关键字，请refactor。").format(name=cls.__name__)
            )
        # 获取class的property成员列表
        cls_annotations = inspect.get_annotations(cls)
        properties = {}
        # 从class读取并删除该成员
        for _name, anno_type in cls_annotations.items():
            prop = getattr(cls, _name, None)
            if isinstance(prop, Property):
                _normalize_prop(cls.__name__, _name, anno_type, prop)
                properties[_name] = prop
            else:
                raise TypeError(
                    _("{cls_name}.{name}不是Property类型").format(
                        cls_name=cls.__name__, name=_name
                    )
                )
            delattr(cls, _name)
        # Property类型强制要求定义type hint
        for name, value in cls.__dict__.items():
            if isinstance(value, Property) and name not in properties:
                raise ValueError(
                    _(
                        "{cls_name}.{name}属性未定义type hint。请使用以下形式，"
                        "{name}: type = property_field(...)"
                    ).format(cls_name=cls.__name__, name=name)
                )

        assert properties, _("{cls_name}至少要有1个Property成员").format(
            cls_name=cls.__name__
        )
        _groupby_define_check(cls.__name__, properties)
        _commit_seq_define_check(cls.__name__, properties)
        _client_query_define_check(cls.__name__, properties)

        # 添加保留键，如果冲突，报错
        assert "id" not in properties, _(
            "{cls_name}.id是保留的内置主键，外部不能重定义"
        ).format(cls_name=cls.__name__)
        assert "_version" not in properties, _(
            "{cls_name}._version是保留的内置主键，外部不能重定义"
        ).format(cls_name=cls.__name__)
        # 必备索引，调用new_row时会用雪花算法生成uuid，该属性无法修改。加unique索引防止意外
        properties["id"] = Property(0, True, True, np.int64)
        # 增加version属性，该属性只读（只能lua修改）
        properties["_version"] = Property(0, False, False, np.int32)

        # 检查class必须继承于BaseComponent
        assert issubclass(cls, BaseComponent), _(
            "{cls_name}必须继承于BaseComponent"
        ).format(cls_name=cls.__name__)

        # GM 只是调用权限，没有读取规则：放过的话，订阅判表权限时会落到"已登录就能读"。
        # 用 raise 而不是断言，-O 下也要拦住
        if permission == Permission.GM:
            raise ValueError(
                _(
                    "{cls_name}权限定义出错，Component不能用GM权限："
                    "GM只用于System/Endpoint的调用权限"
                ).format(cls_name=cls.__name__)
            )

        # 检查RLS权限各种定义符合要求
        _rls_define_check(cls.__name__, properties)
        nonlocal rls_compare
        if permission == Permission.OWNER:
            # 修改闭包外的变量rls_compare
            rls_compare = ("eq", "owner", "caller")
        # 要从这里的 properties 读声明：load_json 按 schema 重建的 Property 上没有 client_query
        client_queries = _client_queries(properties)

        # 生成json格式，并通过json加载到class中
        json_str = BaseComponent.make_json(
            properties,
            namespace,
            cls.__name__,
            permission,
            volatile,
            False,
            backend,
            rls_compare,
            table_sub,
        )
        cls.load_json(json_str)
        cls.client_queries_ = MappingProxyType(client_queries)

        # 把class加入到总集中
        ComponentDefines().add_component(namespace, cls, force)
        return cls

    if _cls is None:
        return warp
    else:
        return warp(_cls)
