"""
供客户端SDK远程调用的函数接口
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

import inspect
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from inspect import signature
from types import FunctionType
from typing import Any

from ..common import Permission, Singleton
from ..i18n import _
from .guard import collect_guards, mark_defined

ENDPOINT_NAME_MAX_LEN = 32

AsyncHandler = Callable[..., Awaitable[Any]]


@dataclass
class EndpointDefine:
    func: AsyncHandler
    permission: Permission
    arg_count: int  # 全部参数个数（含默认参数）
    defaults_count: int  # 默认参数个数
    guards: list = field(default_factory=list, kw_only=True)  # 调用前守卫链


# (函数, 最少几个参数, 最多几个参数, 要不要登录)，参数个数不算 ctx。见 EndpointDefines.direct_calls
type DirectEndpoint = tuple[AsyncHandler, int, int, bool]


class EndpointDefines(metaclass=Singleton):
    """
    储存所有Endpoint定义的信息。Endpoint是供客户端SDK远程调用的函数接口。
    c# sdk: Hetu.call("func", arg)

    此类只负责储存定义，调度器通过此类查询Endpoints信息。
    """

    def __init__(self) -> None:
        # 所有endpoint定义表，按namespace分类
        self._endpoint_map: dict[str, dict[str, EndpointDefine]] = {}
        # @endpoint(namespace="global") 定义的所有endpoint，每个namespace都能调用（查找时回退
        # 到这里）。和 SystemClusters 的 _global_system_map 一样，_clear() 不清它
        self._global_endpoint_map: dict[str, EndpointDefine] = {}
        # 方便快速访问主namespace的endpoint定义
        self._main_namespace: str = ""
        # direct_calls 给出去的表，按 namespace。连接一直拿着它，定义变了就地更新
        self._direct: dict[str, dict[str, DirectEndpoint]] = {}

    def _clear(self):
        self._endpoint_map = {}
        self._refresh_direct()

    def get_endpoint(self, namespace: str, endpoint_name: str) -> EndpointDefine | None:
        """namespace 下的 Endpoint，namespace 自己没有就找 global 的。

        Look up an endpoint in ``namespace``, falling back to the global ones.
        """
        ep = self._endpoint_map.get(namespace, {}).get(endpoint_name)
        if ep is None:
            ep = self._global_endpoint_map.get(endpoint_name)
        return ep

    def get_endpoints(self, namespace: str) -> dict[str, EndpointDefine]:
        """namespace 能调用的全部 Endpoint，含 global 的。返回副本。

        All endpoints callable in ``namespace``, global ones included (a copy).
        """
        return {**self._global_endpoint_map, **self._endpoint_map.get(namespace, {})}

    def direct_calls(self, namespace: str) -> dict[str, DirectEndpoint]:
        """
        namespace 能调用的 Endpoint 里，C++ 内核可以直接调的（native/src/rpc.cpp）：没有守卫、权限是 EVERYBODY 或
        USER。其余的由 `EndpointExecutor` 照完整的规则处理。每个 namespace 一张，各连接共用，之后的定义会反映进去。

        The endpoints of ``namespace`` that the native core may call by itself. The
        table is shared and kept up to date.
        """
        table = self._direct.get(namespace)
        if table is None:
            table = self._direct[namespace] = {}
            self._refresh_direct()
        return table

    def _refresh_direct(self) -> None:
        for namespace, table in self._direct.items():
            table.clear()
            for name, ep in self.get_endpoints(namespace).items():
                if ep.guards or ep.permission not in (
                    Permission.EVERYBODY,
                    Permission.USER,
                ):
                    continue
                most = ep.arg_count - 1  # 不算 ctx
                needs_login = ep.permission is Permission.USER
                table[name] = (ep.func, most - ep.defaults_count, most, needs_login)

    def namespaces(self) -> set[str]:
        """登记过 Endpoint 的 namespace，含 "global"

        Namespaces that have endpoints registered, "global" included.
        """
        return set(self._endpoint_map)

    def names_of(self, namespace: str) -> set[str]:
        """namespace 自己登记的 Endpoint 名，不含 global 的；namespace 为 "global" 时是 global
        的全部 Endpoint。

        Names of the endpoints ``namespace`` registered itself, without the global ones.
        """
        if namespace == "global":
            return set(self._global_endpoint_map)
        return set(self._endpoint_map.get(namespace, {}))

    def add(
        self,
        namespace,
        func: AsyncHandler,
        force,
        permission,
        arg_count=None,
        defaults_count=None,
        guards=None,
    ):
        sub_map = self._endpoint_map.setdefault(namespace, {})

        if not force:
            assert func.__name__ not in sub_map, _("Endpoint重复定义：") + func.__name__

        # 获取函数参数个数，存下来，要求客户端调用严格匹配
        assert isinstance(func, FunctionType)
        if not arg_count:
            arg_count = func.__code__.co_argcount
        if not defaults_count:
            defaults_count = len(func.__defaults__) if func.__defaults__ else 0

        sub_map[func.__name__] = EndpointDefine(
            func=func,
            permission=permission,
            arg_count=arg_count,
            defaults_count=defaults_count,
            guards=list(guards) if guards else [],
        )

        if namespace == "global":
            self._global_endpoint_map[func.__name__] = sub_map[func.__name__]
        self._refresh_direct()


def define_endpoint(
    namespace: str = "global",
    force: bool = False,
    permission: Permission = Permission.USER,
):
    """
    把一个函数包装成可供客户端远程调用的接口。

    大部分情况不需要调用此包装器，你可以把逻辑代码直接写在System中。
    System在定义时，如果设置了permission，则会自动生成对应的Endpoint。
    如果你需要执行多次System，或不牵涉数据库操作的逻辑，可以使用Endpoint。

    Warnings
    --------
    如果在Endpoint中调用多次System，注意多次调用之间的事务是中断的。

    Examples
    --------
    >>> import hetu
    >>>
    >>> @hetu.define_endpoint(namespace="example", permission=hetu.Permission.EVERYBODY)
    ... async def pay(ctx: hetu.EndpointContext, order_id, paid):
    ...     await ctx.systems.call("SystemName", order_id, paid)
    ...     return hetu.ResponseToClient(['anything', 'blah blah'])

    Parameters
    ----------
    namespace: str
        是你的项目名，服务器启动时，一个网络地址只能绑定一个namespace下的Endpoint们。
        定义为"global"（默认值）的Endpoint永远会被绑定并启用，在每个namespace都能调用，
        用于在项目间通用。它不能和namespace自己的Endpoint（含带permission的System生成的）
        同名，否则启动时报错。
    force: bool
        遇到重复定义是否强制覆盖前一个, 单元测试用
    permission: Permission
        设置客户端的调用权限，只做些初级检查，具体权限需要自己逻辑中判断。
        - everybody: 任何客户端连接都可以调用执行。（不安全）
        - user: 只有已登录客户端连接可以调用
        - owner: **不可用** OWNER权限这里不可使用，需要自行做安全检查
        - gm: 只有已登录的GM（`ctx.is_gm()`，group以"gm"开头）或管理员连接可以调用
        - admin: 只有管理员连接可以调用。admin是后台管理工具用的root级权限，游戏客户端的管理功能请用gm
        - rls: **不可用** RLS权限这里不可使用，需要自行做安全检查

    Notes
    -----
    **Endpoint函数要求：** ::

        async def pay(ctx: hetu.EndpointContext, order_id, paid)

    async:
        Endpoint必须是异步函数。
    ctx: hetu.EndpointContext
        上下文，具体见下述Context部分
    其他参数:
        为hetu client SDK调用时传入的参数。
    Endpoint返回值:
        如果调用方是hetu client SDK：
            - 返回值是 hetu.system.ResponseToClient(data)时，则把data发送给调用方sdk。
            - 其他返回值丢弃

    **Context部分：**
        连接/用户身份上下文，常用的有：

        ctx.caller: int
            调用者id，由你在登录System中调用 `elevate` 函数赋值，`None` 或 0 表示未登录用户

        具体参见 Context 类定义。

    See Also
    --------
    hetu.system.define_system : define_system装饰器定义System
    hetu.endpoint.Context : Context类定义
    """

    def warp(func: AsyncHandler):
        # warp只是在系统里记录下有这么个东西，实际不改变function

        # 严格要求第一个参数命名
        func_args = signature(func).parameters
        func_arg_names = list(func_args.keys())[:1]
        assert func_arg_names == ["ctx"], _(
            "Endpoint参数名定义错误，第一个参数必须为：ctx。你的：{func_arg_names}"
        ).format(func_arg_names=func_arg_names)

        # OWNER/RLS 是Component行级读取权限，Endpoint无法据此做有意义的检查；必须拒绝，
        # 否则会在执行网关(executor.execute_check)里 fall-through 成『任何人可调用』。
        if permission:
            assert permission not in (permission.OWNER, permission.RLS), _(
                "Endpoint的权限不支持OWNER/RLS"
            )

        assert len(func.__name__) <= ENDPOINT_NAME_MAX_LEN, _(
            "Endpoint函数名过长，最大长度为{max_len}个字符"
        ).format(max_len=ENDPOINT_NAME_MAX_LEN)

        assert inspect.iscoroutinefunction(func), _(
            "Endpoint {name} 必须是异步函数(`async def ...`)"
        ).format(name=func.__name__)

        guards = collect_guards(func)
        EndpointDefines().add(namespace, func, force, permission, guards=guards)

        mark_defined(func)
        return func

    return warp
