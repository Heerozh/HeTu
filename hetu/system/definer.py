"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

import copy
import functools
import inspect
from dataclasses import dataclass, field
from inspect import signature
from types import FunctionType
from typing import TYPE_CHECKING, Any

from ..common import Singleton
from ..common.permission import Permission
from ..endpoint.definer import ENDPOINT_NAME_MAX_LEN, EndpointDefine
from ..endpoint.guard import collect_guards, mark_defined
from ..i18n import _
from .lock import SystemLock

if TYPE_CHECKING:
    from ..data import BaseComponent


# 定义一个空System，占位用
def func_alias(ctx):
    pass


# core pin 占位 System 的名字前缀（见 SystemClusters.build_clusters），列出 System 时要排除
CORE_PIN_PREFIX = "__core_pin_system_"


@dataclass
class SystemDefine(EndpointDefine):
    components: set[type[BaseComponent]]  # 引用的Components
    full_components: set[type[BaseComponent]]  # 完整的引用，包括继承自父System的
    depends: set[str]
    full_depends: set[str]
    max_retry: int
    cluster_id: int
    on_start: bool = field(default=False, kw_only=True)  # 是否每次开服执行一次


class SystemClusters(metaclass=Singleton):
    """
    储存所有System，并分类成共置簇。可以通过它查询System的定义信息，和所属簇id。簇id每次服务器
    启动时按簇大小排序分配，每个namespace下的簇id从0重新分配。
    System之间components有交集的，表示这些System互相之间可能有事务冲突，形成一个共置簇，
    簇和簇之间无交集，绝不会有事务冲突。

    此类只负责储存定义，调度器通过此类查询System信息。
    """

    @dataclass
    class Cluster:
        id: int
        components: set[type[BaseComponent]]
        namespace: str
        systems: set[str]

    @property
    def main_namespace(self):
        return self._main_namespace

    def __init__(self):
        # ==== @define_system(namespace=xxx) 定义的所有System ====
        # 所有system定义表，按namespace分类
        self._system_map: dict[str, dict[str, SystemDefine]] = {}
        # 所有Component所属的cluster id表，只包含被system引用过的Component
        self._component_map: dict[str, dict[type[BaseComponent], int]] = {}
        # 所有namespace下的clusters信息列表
        self._clusters: dict[str, list[SystemClusters.Cluster]] = {}
        # @define_system(namespace="global") 定义的所有System
        self._global_system_map: dict[str, SystemDefine] = {}
        # 方便快速访问主namespace的System定义
        self._main_namespace: str = ""
        self._main_system_map: dict[str, SystemDefine] = {}

    def _clear(self):
        self._clusters = {}
        self._component_map = {}
        self._system_map = {}

    def switch_main(self, main_namespace: str) -> None:
        """把主 namespace 快速访问表重指到另一个**已构建**的 namespace。

        多 app 共享测试进程时（各包 conftest 在收集期已 import 注册），首个
        build_clusters 会把所有 namespace 的簇一次建齐，但 main 快速表只指向
        首建者；后续 Sandbox 复用已建簇时用本方法重指即可——定义/簇本就按
        namespace 隔离共存，无需清表重建（清表重建对多模块包不可靠：reload
        不会重执行已缓存子模块里的装饰器）。"""
        assert main_namespace in self._clusters, _(
            "namespace={main_namespace} 的簇尚未构建，不能 switch_main"
        ).format(main_namespace=main_namespace)
        self._main_namespace = main_namespace
        self._main_system_map = self._system_map[main_namespace]

    def get_system(
        self, system_name: str, namespace: str | None = None
    ) -> SystemDefine | None:
        if namespace:
            return self._system_map[namespace].get(system_name, None)
        else:
            return self._main_system_map.get(system_name, None)

    def systems_of(self, namespace: str | None = None) -> dict[str, SystemDefine]:
        """某个 namespace（默认主 namespace）的全部 System 定义，含迁入的 global System 与
        core pin 占位 System（名字形如 ``__core_pin_system_*``）。返回副本。"""
        return dict(self._system_map.get(namespace or self._main_namespace, {}))

    def get_systems(self, cluster: Cluster) -> dict[str, SystemDefine]:
        return {
            name: self.get_system(cluster.namespace, name) for name in cluster.systems
        }  # type: ignore

    def get_startup_systems(self, namespace: str | None = None) -> list[str]:
        """返回所有标记了 on_start=True 的 System 名字（按定义顺序）。

        Return names of all systems marked with ``on_start=True`` (in definition order).
        """
        ns_map = self._system_map.get(namespace or self._main_namespace, {})
        return [name for name, sdef in ns_map.items() if sdef.on_start]

    def get_component_cluster_id(
        self, namespace: str, comp: type[BaseComponent]
    ) -> int | None:
        return self.get_components(namespace).get(comp, None)

    def get_components(
        self, namespace: str | None = None
    ) -> dict[type[BaseComponent], int]:
        """返回所有被System引用过的Component及其所属簇id"""
        if not namespace:
            return self._component_map.get(self._main_namespace, {})
        return self._component_map.get(namespace, {})

    def get_clusters(self, namespace: str):
        return self._clusters.get(namespace, None)

    def get_cluster(self, namespace: str, cluster_id: int):
        return self._clusters[namespace][cluster_id]

    def build_clusters(self, main_namespace: str):
        assert self._clusters == {}, _("簇已经生成过了")
        assert main_namespace in self._system_map, _(
            "没有找到namespace={main_namespace}的System定义, APP中的Namespace有：{namespaces}"
        ).format(
            main_namespace=main_namespace,
            namespaces=list(self._system_map.keys()),
        )
        # global 的定义下面要并进每个 namespace，先确认没有同名的
        self._check_global_conflicts()
        self._main_namespace = main_namespace

        # 首先添加个空的system定义，引用namespace为core的所有component
        from ..data.component import ComponentDefines

        core_comps = ComponentDefines().get_all("core")
        for comp in core_comps:
            func_alias.__name__ = f"{CORE_PIN_PREFIX}{comp.__name__}__"
            SystemClusters().add(
                "global",
                func=func_alias,
                components=(comp,),
                force=True,
                permission=None,
                depends=(),
                max_retry=0,
            )

        # 按Component交集生成簇，只有启动时运行，不用考虑性能
        def merge_cluster(clusters_: list[SystemClusters.Cluster]):
            """合并2个冲突的簇"""
            for x in range(len(clusters_)):
                for y in range(x + 1, len(clusters_)):
                    same_namespace = clusters_[x].namespace == clusters_[y].namespace
                    have_intersection = clusters_[x].components.intersection(
                        clusters_[y].components
                    )
                    if same_namespace and have_intersection:
                        clusters_[x].components.update(clusters_[y].components)
                        clusters_[x].systems.update(clusters_[y].systems)
                        del clusters_[y]
                        return True
            return False

        def inherit_components(namespace_, depends, req: set, inh: set, suffix=""):
            # suffix 是上层副本依赖传下来的后缀：依赖自己写了后缀的用自己的，没写的沿用
            # 上层的，这样副本依赖的整张依赖图都换成同后缀的副本
            for dep_sys in depends:
                base_name, sys_suffix = (
                    dep_sys.split(":") if ":" in dep_sys else (dep_sys, "")
                )
                if base_name not in self._system_map[namespace_]:
                    raise RuntimeError(
                        _(
                            "{sys_name} 的 `depends` 引用的System {base_name} 不存在"
                        ).format(sys_name=sys_name, base_name=base_name)
                    )
                base_def = self._system_map[namespace_][base_name]
                sys_suffix = sys_suffix or suffix
                for _comp in base_def.components:
                    # 被依赖System的call lock锁表不继承：uuid去重只用被直接调用的System
                    # 自己的锁表，作为依赖执行时不读写它；继承进来还会和自己的锁表在
                    # ctx.repo里撞SystemLock这个键
                    if _comp.master_ is SystemLock:
                        continue
                    # components里显式duplicate的副本保留自己的后缀
                    if sys_suffix and _comp.master_ is None:
                        _comp = _comp.duplicate(namespace_, sys_suffix)
                    req.add(_comp)
                inh.update(base_def.depends)
                inherit_components(namespace_, base_def.depends, req, inh, sys_suffix)

        for namespace in self._system_map:
            # 把global的System迁移到当前namespace（同名的已在 _check_global_conflicts 报错）
            self._system_map[namespace].update(copy.deepcopy(self._global_system_map))

            clusters = []
            # 首先把所有系统变成独立的簇/并生成完整的请求表
            for sys_name, sys_def in self._system_map[namespace].items():
                sys_def.full_components = set(sys_def.components)
                sys_def.full_depends = set(sys_def.depends)
                inherit_components(
                    namespace,
                    sys_def.depends,
                    sys_def.full_components,
                    sys_def.full_depends,
                )
                # 检查所有System引用的Component和继承的也是同一个backend
                backend_names = [comp.backend_ for comp in sys_def.full_components]
                if len(set(backend_names)) > 1:
                    refs = [
                        f"{comp.name_}:{comp.backend_}"
                        for comp in sys_def.full_components
                    ]
                    raise AssertionError(
                        _(
                            "System {sys_name} 引用的Component必须都是同一种backend，"
                            "现在有：{refs}"
                        ).format(sys_name=sys_name, refs=refs)
                    )
                # ctx.repo按主Component取表（见SystemCaller.call_），同一个Component的
                # 两张表（主表和副本，或两个副本）同时出现时，ctx.repo里只会剩下一张
                tables_by_master: dict[type[BaseComponent], list[str]] = {}
                for comp in sys_def.full_components:
                    master = comp.master_ or comp
                    tables_by_master.setdefault(master, []).append(comp.name_)
                conflicts = [
                    sorted(names)
                    for names in tables_by_master.values()
                    if len(names) > 1
                ]
                if conflicts:
                    raise AssertionError(
                        _(
                            "System {sys_name} 引用了同一个Component的多张表：{tables}，"
                            "ctx.repo里只能对应其中一张。一般是依赖图里同一个System以"
                            "不同的副本后缀（或有、无后缀）各被引用了一次"
                        ).format(sys_name=sys_name, tables=conflicts)
                    )
                # 添加到clusters
                clusters.append(
                    SystemClusters.Cluster(
                        -1, sys_def.full_components.copy(), namespace, {sys_name}
                    )
                )

            self._clusters[namespace] = clusters

            # 然后反复调用merge_cluster直到不再缩小
            while merge_cluster(clusters):
                pass

            # 按最核心的组件名字来排序，让大簇id尽量不变
            def cluster_sort_key(_cluster: SystemClusters.Cluster):
                if not _cluster.components:
                    return f"00_{next(iter(_cluster.systems))}"
                _sys_map = self._system_map[_cluster.namespace]
                # 统计簇内组件被引用的频率
                counts = {_comp: 0 for _comp in _cluster.components}
                for _sys_name in _cluster.systems:
                    for _comp in _sys_map[_sys_name].full_components:
                        if _comp in counts:
                            counts[_comp] += 1
                # 找到被引用最多的组件（核心组件）
                hub_comp = max(counts.keys(), key=lambda c: (counts[c], c.__name__))
                return hub_comp.__name__

            # 按这个组中最hub的Component作为名字来排序，对于大簇来说理论更稳定。小簇还是会id抖动
            # 按System数排序也较稳定，只是数量接近时，簇之间id会抖动，可能导致大簇迁移比较慢
            clusters.sort(key=cluster_sort_key)
            for i in range(len(clusters)):
                clusters[i].id = i

            # 把簇的id重新分配个系统定义
            for cluster in clusters:
                sys_map = self._system_map[cluster.namespace]
                for sys_name in cluster.systems:
                    sys_map[sys_name].cluster_id = cluster.id
                for comp in cluster.components:
                    if cluster.namespace not in self._component_map:
                        self._component_map[cluster.namespace] = {}
                    assert comp not in self._component_map[cluster.namespace]
                    self._component_map[cluster.namespace][comp] = cluster.id

        self._main_system_map = self._system_map[main_namespace]

    def _check_global_conflicts(self) -> None:
        """global 的 System / Endpoint 会并进每个 namespace（System 在 build_clusters 里合并，
        Endpoint 查找时回退到 global），和 namespace 自己的同名时报错，不让一边悄悄盖掉另一边。
        System 比 System；Endpoint 比 Endpoint，带 permission 的 System 会生成同名的 Endpoint，
        也算在内。所有 namespace 都查，不只是主 namespace。"""
        from ..endpoint.definer import EndpointDefines

        endpoints = EndpointDefines()

        def client_names(sys_map: dict[str, SystemDefine], namespace: str) -> set[str]:
            # 客户端能调用的名字：Endpoint，加上带 permission 的 System 生成的 Endpoint
            return endpoints.names_of(namespace) | {
                name
                for name, sys_def in sys_map.items()
                if sys_def.permission is not None
            }

        global_systems = set(self._global_system_map)
        global_names = client_names(self._global_system_map, "global")
        problems = []
        for namespace in sorted(
            (set(self._system_map) | endpoints.namespaces()) - {"global"}
        ):
            sys_map = self._system_map.get(namespace, {})
            same_systems = set(sys_map) & global_systems
            # System 同名已经报了，它们生成的 Endpoint 不再重复报
            same_endpoints = (
                client_names(sys_map, namespace) & global_names
            ) - same_systems
            if same_systems:
                problems.append(
                    _("{namespace} 的 System {names}").format(
                        namespace=namespace, names=sorted(same_systems)
                    )
                )
            if same_endpoints:
                problems.append(
                    _("{namespace} 的 Endpoint {names}").format(
                        namespace=namespace, names=sorted(same_endpoints)
                    )
                )
        if problems:
            raise AssertionError(
                _(
                    "这些定义和 global 的同名：{problems}。global 的 System 和 Endpoint "
                    "会并进每个 namespace，不能和 namespace 自己的重名（带 permission 的 "
                    "System 会生成同名的 Endpoint，也算在内），请改名"
                ).format(problems="；".join(problems))
            )

    def build_endpoints(self):
        """把System定义复制到EndpointDefines中，作为Endpoint使用"""
        from ..endpoint.definer import EndpointDefines
        from .enpoint import create_system_endpoint

        for namespace, sys_map in self._system_map.items():
            for sys_name, sys_def in sys_map.items():
                if sys_def.permission is None:
                    continue
                func = create_system_endpoint(sys_name)
                EndpointDefines().add(
                    namespace,
                    func,
                    force=True,
                    permission=sys_def.permission,
                    arg_count=sys_def.arg_count,
                    defaults_count=sys_def.defaults_count,
                    guards=sys_def.guards,
                )

    def add(
        self,
        namespace,
        func,
        components,
        force,
        permission,
        depends,
        max_retry,
        guards=None,
        on_start=False,
    ):
        sub_map = self._system_map.setdefault(namespace, {})

        if not force:
            assert func.__name__ not in sub_map, _("System重复定义：") + func.__name__
        if components is None:
            components = set()

        # 获取函数参数个数，存下来，要求客户端调用严格匹配
        arg_count = func.__code__.co_argcount
        defaults_count = len(func.__defaults__) if func.__defaults__ else 0

        sub_map[func.__name__] = SystemDefine(
            func=func,
            components=components,
            depends=depends,
            max_retry=max_retry,
            arg_count=arg_count,
            defaults_count=defaults_count,
            cluster_id=-1,
            permission=permission,
            full_components=set(),
            full_depends=set(),
            guards=list(guards) if guards else [],
            on_start=on_start,
        )

        if namespace == "global":
            self._global_system_map[func.__name__] = sub_map[func.__name__]


def define_system(
    components: tuple[type[BaseComponent], ...] | None = None,
    namespace: str = "default",
    force: bool = False,
    permission: Permission | None = None,
    retry: int = 9999,
    depends: tuple[str | FunctionType, ...] = (),
    call_lock=False,
    on_start=False,
):
    """
    定义System，System类似数据库的储存过程，主要用于数据CRUD。
    如果permission不为None，则会自动创建一个Endpoint，让客户端可以直接调用System，
    并自动判断permission是否符合。

    如果需要更多的控制，可以自己写@endpoint()调用System。

    Examples
    --------
    >>> import hetu
    >>> # 定义Component
    >>> @hetu.define_component
    ... class Stock(hetu.BaseComponent):
    ...     owner: int = hetu.property_field(0)
    ...     value: int = hetu.property_field(0)
    >>> @hetu.define_component
    ... class Order(hetu.BaseComponent):
    ...     owner: int = hetu.property_field(0)
    ...     paid: bool = hetu.property_field(False)
    ...     qty: int = hetu.property_field(0)
    >>>
    >>> # 定义System
    >>> @hetu.define_system(namespace="example", components=(Stock, Order), permission=hetu.Permission.USER)
    ... async def pay(ctx: hetu.SystemContext, order_id, paid):
    ...     async with ctx.repo[Order].upsert(id=order_id) as order:
    ...        order.paid = paid
    ...     async with ctx.repo[Order].upsert(owner=order.owner) as stock:
    ...        stock.value += order.qty
    ...     # ctx.commit()  # 可以省略，也可以提前提交
    ...     return hetu.ResponseToClient(['anything', 'blah blah'])

    Parameters
    ----------
    namespace: str
        是你的项目名，服务器启动时，一个网络地址只能绑定一个namespace下的System们。
        定义为"global"的System永远会被绑定并启用，用于在项目间通用。它不能和namespace自己的
        System同名，带permission的也不能和namespace的Endpoint同名，否则启动时报错。
    components: list of BaseComponent class
        引用Component，引用的Component可以在`ctx`中进行相关的事务操作，保证数据一致性。
        所有引用的Components会加入共置簇(Colocation Cluster)中，指放在同一个物理数据库中，
        具体见Notes。
    force: bool
        遇到重复定义是否强制覆盖前一个, 单元测试用
    permission: Permission or None
        设置客户端的调用权限，只做些初级检查，具体权限需要自己逻辑中判断。
        设为None时表示客户端SDK不可调用，设置任意权限会创建一个供客户端调用的Endpoint，
        然后由此Endpoint调用本System。
        - everybody: 任何客户端连接都可以调用执行。（不安全）
        - user: 只有已登录客户端连接可以调用
        - owner: **不可用** OWNER权限这里不可使用，需要自行做安全检查
        - gm: 只有已登录的GM（`ctx.is_gm()`，group以"gm"开头）或管理员连接可以调用
        - admin: 只有管理员连接可以调用。admin是后台管理工具用的root级权限，游戏客户端的管理功能请用gm
        - rls: **不可用** RLS权限这里不可使用，需要自行做安全检查
    retry: int
        如果System遇到事务冲突，会重新执行直到成功，首次执行之外最多重试这么多次，超过后抛
        RuntimeError。设为0关闭重试：只执行一次，遇到冲突就失败
    depends: tuple of (str | FunctionType)
        定义要事务依赖的其他System，调用时会在同一个事务会话中执行。
        可传入System函数本身，或字符串，如("system1", system2)。
        可通过`ctx.depend["system1"](ctx, ...)`或直接`system2(ctx, ...)`方式调用定义的函数。
        如果希望使用System副本，可以使用字符串式定义，加':副本名后缀'。具体见Notes。
        注意: 所有depends，将被合并进同一个共置簇中。
    call_lock: bool
        是否对此System启用调用锁，启用后在调用时可以通过传入调用UUID来防止System重复执行。
        如果此System需要给未来调用使用，则此项必须为True。

        客户端直接调用的System不需要此功能，主要用于未来调用的幂等性，
        或者你需要嵌套执行System，保证其中一个只执行一次等特殊情况，

        调用锁不随`depends`继承：通过`depends`调用本System只是同一个事务里的普通函数调用，
        不做uuid去重。要用uuid去重（包括作为未来调用目标）的System必须自己开启此项。
    on_start: bool
        标记此System为"启动钩子"：每次hetu start启动、开始收连接前，引擎会对每个instance
        执行一次。

        "每次hetu start只执行一次"由SystemLock实现：同次开服的所有worker共享同一boot uuid，去重到只
        成功提交一次（并发由乐观锁收敛）；下次hetu start换新uuid，故会再次执行。会自动启用
        `call_lock`（去重所需），无需手动设置。

        注意：事务可能因竞态/多worker重试，System应自身幂等；外部I/O
        （写文件、调外部存储等）可能执行多次，需自行把握(可通过提前提交事务判断事务是否成功)。

        启动System因为跑在收连接之前，卡住就等于服务器起不来，所以有超时保护：它和连后端、
        建表共用配置文件的 `STARTUP_TIMEOUT` 总预算（默认60秒），超时会报出卡在哪个System
        并中止开服（退出码非0）。需要跑更久的话调大该配置（0为不限制）。

    Notes
    -----
    **System函数：** ::

        async def pay(ctx: SystemContext, order_id, paid)

    async:
        System必须是异步函数。
    ctx: SystemContext
        System上下文，具体见下述SystemContext部分
    其他参数:
        为hetu client SDK调用时传入的参数。
    System返回值:
        如果调用方是父System（通过`depends`调用），则返回值会原样传给调用方；

        如果调用方是hetu client SDK：
            - 返回值是 hetu.ResponseToClient(data)时，则把data发送给调用方sdk。
            - 其他返回值丢弃

    **SystemContext部分：**
        ctx.caller: int
            调用者id，由你在登录System中调用 `elevate` 函数赋值，`None` 或 0 表示未登录用户
        ctx.race_count: int
            当前因为事务冲突的重试次数，0表示首次执行。
        ctx.repo[Component Class]: SessionRepository
            获取Component事务访问仓库，如 `ctx.repo[Position]`，只能获取定义时在 `components`
            中引用的实例。可以进行数据库操作，并自动包装为事务在System结束后执行。
            具体参考 :py:func:`hetu.data.backend.SessionRepository` 的文档。
        ctx.depend['SystemName']: func
            获取定义时在 `depends` 中传入的System函数。
        await ctx.session_commit():
            提前显式提交当前System事务，如果遇到事务冲突，则此行下面的代码不会执行。
            返回这次提交里提交序号列（commit_seq）发出的号：`{组件类: {行 id: 号}}`。
            注意：调用完 `session_commit`，`ctx` 将不再能够获取 `repo`/`depend` 实列
        ctx.session_discard():
            提前显式放弃当前System事务，放弃所有写入操作。
            注意：调用完 `session_discard`，`ctx` 将不再能够获取 `repo`/`depend` 实列

    **Component 共置簇**

    System之间引用的Components有交集的，表示这些System之间可能有事务冲突，这些
    Components将加入同一个共置簇，共置簇中的Components数据会放在同一个物理数据库节点中。

    大量System都引用的Component称为Hub Component，会导致簇过大，从而数据库无法通过
    Cluster分区提升性能，影响未来的扩展性。正常建议通过拆分Component属性来降低簇聚集。

    **System副本依赖：**
    代码示例：
    >>> @hetu.define_system(namespace="global", components=(Order, ), )
    ... async def remove(ctx: hetu.SystemContext, order_id):
    ...     order_ = await ctx.repo[Order].get(id=order_id)
    ...     if order_:
    ...         ctx.repo[Order].delete(id=order_.id)
    >>>
    >>> @hetu.define_system(namespace="example", depends=('remove:ItemOrder', ))
    ... async def remove_item_order(ctx: hetu.SystemContext, order_id, stock_id):
    ...     return await ctx.depend['remove:ItemOrder'](ctx, order_id)

    `depends=('remove:ItemOrder', )`等同创建一个新的`remove` System，但是使用
    `components=(Order.duplicate(namespace, suffix='ItemOrder'), )` 参数。
    `remove`自己的`depends`也一并换成同后缀的副本，即整张依赖图都复制；依赖图里自己写了
    后缀的依赖，以及`components`里显式`duplicate`的副本，保留自己的后缀。
    同一个System不能在依赖图里以不同后缀（或有、无后缀）各出现一次，比如同时依赖`remove`
    和`remove:ItemOrder`：`ctx.repo[Order]`只能对应一张表，启动时会报错。

    正常调用`remove`(不使用System副本)的话，数据是操作名为 `Order` 的表。
    在这个例子中，`remove_item_order` 调用的 `remove` 函数会操作名为
    `Order:ItemOrder`的表，从而实现同一套System逻辑在不同数据集上的操作。

    这么做的意义是垂直分片，不同数据集不会事务冲突，可以拆分成不同的Cluster，从而放到不同的数据库节点上，
    提升性能和扩展性。

    比如create_future_call这个内置System，它引用了FutureCalls队列组件，如果不使用副本继承，那么
    所有用到未来调用的System都将在同一个数据库节点上运行，形成一个大簇，影响扩展性。
    因此通过副本依赖此方法，可以拆解出一部分System到不同的数据库节点上运行。
    不用担心，未来调用的后台任务在检查调用队列时，会循环检查所有FutureCalls副本组件队列。

    See Also
    --------
    hetu.system.SystemContext : SystemContext类定义
    hetu.endpoint.endpoint : endpoint装饰器定义Endpoint
    """
    from .context import SystemContext

    def warp(func):
        # warp只是在系统里记录下有这么个东西，实际不改变function

        # 严格要求第一个参数命名
        func_args = signature(func).parameters
        func_arg_names = list(func_args.keys())[:1]
        assert func_arg_names == ["ctx"], _(
            "System参数名定义错误，第一个参数必须为：ctx。你的：{arg_names}"
        ).format(arg_names=func_arg_names)

        if permission:
            assert permission not in (permission.OWNER, permission.RLS), _(
                "System的权限不支持OWNER/RLS"
            )

        # on_start 是服务端启动种子逻辑，强制权限为 None 或 ADMIN，防止误设为客户端可调用
        # 权限而生成 Endpoint，导致种子逻辑被外部触发
        if on_start:
            assert permission is None or permission == Permission.ADMIN, _(
                "on_start=True 的 System 权限只能为 None 或 ADMIN，"
                "否则会生成可被客户端调用的 Endpoint，启动种子逻辑有被外部触发的风险"
            )

        assert len(func.__name__) <= ENDPOINT_NAME_MAX_LEN, _(
            "System函数名过长，最大长度为{max_len}个字符"
        ).format(max_len=ENDPOINT_NAME_MAX_LEN)

        assert inspect.iscoroutinefunction(func), _(
            "System {name} 必须是异步函数(`async def ...`)"
        ).format(name=func.__name__)

        if components is not None and len(components) > 0:
            # 检查components是否都是同一个backend
            backend_names = [comp.backend_ for comp in components]
            assert len(set(backend_names)) <= 1, _(
                "System {name} 引用的Component必须都是同一种backend"
            ).format(name=func.__name__)

        _components = components

        # 把call lock的表添加到components中
        # on_start=True 依赖 uuid 去重实现"每次开服一次"，所以强制启用 call_lock
        if call_lock or on_start:
            lock_table = SystemLock.duplicate(namespace, func.__name__)
            if components is not None and len(components) > 0:
                lock_table.backend_ = components[0].backend_
                _components = list(components) + [lock_table]
            else:
                _components = [lock_table]

        depend_names = [
            dep if isinstance(dep, str) else dep.__name__ for dep in depends
        ]

        guards = collect_guards(func)
        if permission is None and guards:
            raise TypeError(
                _(
                    "@rate_limit/@guard 不能用于 permission=None 的 System {name}："
                    "该 System 不生成 endpoint，guard 永远不会执行（继承调用也会绕过）。"
                    "请设置 permission，或把 guard 挂到直接被客户端调用的外层 System 上。"
                ).format(name=func.__name__)
            )

        SystemClusters().add(
            namespace,
            func,
            _components,
            force,
            permission,
            depend_names,
            retry,
            guards=guards,
            on_start=on_start,
        )

        # 返回包装的func，因为不允许直接调用，需要检查。
        @functools.wraps(func)  # 传入原函数meta信息
        def warp_direct_system_call(*_args, **__kwargs) -> Any:
            # 检查ctx
            ctx = _args[0]
            assert isinstance(ctx, SystemContext), _(
                "第一个参数必须是SystemContext实例"
            )
            # 检查当前ctx[]
            try:
                assert ctx.depend[func.__name__] == func, _(
                    "错误，ctx[{name}] 返回值不是本函数"
                ).format(name=func.__name__)
            except KeyError:
                raise RuntimeError(
                    _("要调用其他System必须在define_system时通过depends参数定义")
                )
            return func(*_args, **__kwargs)

        mark_defined(warp_direct_system_call)
        return warp_direct_system_call

    return warp
