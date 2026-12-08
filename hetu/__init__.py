"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

from importlib.metadata import PackageNotFoundError, version

from . import common, data, endpoint, headless, system, webext

# 常用核心对象导出到顶层命名空间
Permission = common.Permission
define_endpoint = endpoint.define_endpoint
define_system = system.define_system
define_component = data.define_component
define_route = webext.define_route
on_server_setup = webext.on_server_setup
elevate = endpoint.elevate
poke = endpoint.poke
ResponseToClient = endpoint.ResponseToClient
EndpointContext = endpoint.Context
guard = endpoint.guard
rate_limit = endpoint.rate_limit
ClientReject = endpoint.ClientReject
SystemContext = system.SystemContext
BaseComponent = data.BaseComponent
property_field = data.property_field


try:
    # 按发行包名取（pyproject.toml 的 name），import 名 hetu 取不到
    __version__ = version("hetudb")
except PackageNotFoundError:
    __version__ = "hetu is not installed in a proper way"


__all__ = [  # noqa: RUF022 按用途分组
    "data",
    "system",
    "common",
    "endpoint",
    "webext",
    "headless",
    "Permission",
    # ===
    "define_endpoint",
    "define_component",
    "define_system",
    "define_route",
    "on_server_setup",
    # ===
    "elevate",
    "poke",
    "ResponseToClient",
    "guard",
    "rate_limit",
    "ClientReject",
    # ===
    "EndpointContext",
    "SystemContext",
    # ===
    "BaseComponent",
    "property_field",
]
