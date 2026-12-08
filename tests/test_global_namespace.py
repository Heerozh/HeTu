#  """
#  @author: Heerozh (Zhang Jianhao)
#  @copyright: Copyright 2024, Heerozh. All rights reserved.
#  @license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
#  @email: heeroz@gmail.com
#  """

import pytest

import hetu
from hetu.cli.call import list_systems_and_endpoints
from hetu.endpoint.definer import EndpointDefines
from hetu.system import SystemClusters


@pytest.fixture
def fresh_registry(new_component_env, new_clusters_env):
    """清空各 namespace 的定义。global 表 _clear() 不清（内置的 global System 靠它活过
    重载），这里往里加的定义用完要拿掉，不然会并进后面测试的 namespace"""
    EndpointDefines()._clear()
    global_systems = dict(SystemClusters()._global_system_map)
    global_endpoints = dict(EndpointDefines()._global_endpoint_map)
    yield
    SystemClusters()._global_system_map.clear()
    SystemClusters()._global_system_map.update(global_systems)
    EndpointDefines()._global_endpoint_map.clear()
    EndpointDefines()._global_endpoint_map.update(global_endpoints)


def system(namespace, name, permission=None):
    """在 namespace 里定义一个名为 name 的空 System"""

    async def func(ctx):
        pass

    func.__name__ = func.__qualname__ = name
    return hetu.define_system(namespace=namespace, permission=permission)(func)


def endpoint(namespace, name):
    """在 namespace 里定义一个名为 name 的空 Endpoint，返回函数本身"""

    async def func(ctx):
        pass

    func.__name__ = func.__qualname__ = name
    return hetu.define_endpoint(
        namespace=namespace, permission=hetu.Permission.EVERYBODY
    )(func)


def test_global_endpoint_in_every_namespace(fresh_registry):
    """global 的 Endpoint（define_endpoint 不写 namespace 时就是 global）在每个 namespace 都能
    调用。以前只登记、查找只看连接所在的 namespace，客户端调用一律当作不存在的 Endpoint"""

    @hetu.define_system(namespace="gns_a")
    async def gns_sys_a(ctx):
        pass

    @hetu.define_system(namespace="gns_b")
    async def gns_sys_b(ctx):
        pass

    @hetu.define_endpoint(namespace="global", permission=hetu.Permission.EVERYBODY)
    async def gns_global_ep(ctx):
        pass

    @hetu.define_endpoint(permission=hetu.Permission.EVERYBODY)
    async def gns_default_ep(ctx):
        pass

    @hetu.define_endpoint(namespace="gns_a", permission=hetu.Permission.EVERYBODY)
    async def gns_own_ep(ctx):
        pass

    SystemClusters().build_clusters("gns_a")
    SystemClusters().build_endpoints()

    endpoints = EndpointDefines()
    # 一个 Endpoint 都没登记过的 namespace 也能调到 global 的
    for namespace in ("gns_a", "gns_b", "gns_none"):
        for func in (gns_global_ep, gns_default_ep):
            ep = endpoints.get_endpoint(namespace, func.__name__)
            assert ep is not None and ep.func is func, (namespace, func.__name__)
        assert {"gns_global_ep", "gns_default_ep"} <= set(
            endpoints.get_endpoints(namespace)
        )

    # namespace 自己的 Endpoint 还是只在自己的 namespace 里
    own = endpoints.get_endpoint("gns_a", "gns_own_ep")
    assert own is not None and own.func is gns_own_ep
    assert endpoints.get_endpoint("gns_b", "gns_own_ep") is None
    assert "gns_own_ep" not in endpoints.get_endpoints("gns_b")

    # hetu call --list 列出的也含 global 的
    listed = {e["name"] for e in list_systems_and_endpoints("gns_b")["endpoints"]}
    assert {"gns_global_ep", "gns_default_ep"} <= listed
    assert "gns_own_ep" not in listed


def test_global_system_same_name_raises(fresh_registry):
    """global 的 System 和 namespace 自己的 System 同名时启动报错。以前合并时 global 的悄悄
    盖掉 namespace 的，客户端调到的是 global 那个。主 namespace 之外的也查"""
    system("gns_a", "gns_sys_a")
    system("gns_b", "gns_dup", permission=hetu.Permission.EVERYBODY)
    system("global", "gns_dup", permission=hetu.Permission.EVERYBODY)

    with pytest.raises(AssertionError, match=r"gns_b 的 System \['gns_dup'\]") as exc:
        SystemClusters().build_clusters("gns_a")
    # System 同名已经报了，它们生成的同名 Endpoint 不再重复报
    assert "Endpoint ['gns_dup']" not in str(exc.value)
    # 在合并之前就报错，没有建出一半的簇
    assert SystemClusters().get_clusters("gns_a") is None


@pytest.mark.parametrize(
    ("own", "glb"),
    [
        ("endpoint", "endpoint"),
        # namespace 带 permission 的 System 生成的 Endpoint 撞 global 的 Endpoint
        ("system", "endpoint"),
        # global 带 permission 的 System 生成的 Endpoint 撞 namespace 的 Endpoint
        ("endpoint", "system"),
    ],
)
def test_global_endpoint_same_name_raises(fresh_registry, own, glb):
    """global 和 namespace 有同名的 Endpoint 时启动报错，带 permission 的 System 生成的
    Endpoint 也算。不报的话 namespace 的那个会悄悄盖掉 global 的"""
    system("gns_a", "gns_sys_a")
    for kind, namespace in ((own, "gns_a"), (glb, "global")):
        if kind == "endpoint":
            endpoint(namespace, "gns_dup")
        else:
            system(namespace, "gns_dup", permission=hetu.Permission.EVERYBODY)

    with pytest.raises(AssertionError, match=r"gns_a 的 Endpoint \['gns_dup'\]"):
        SystemClusters().build_clusters("gns_a")


def test_global_same_name_one_side_not_callable_allowed(fresh_registry):
    """System 比 System、Endpoint 比 Endpoint：同名的两个只有一个是客户端能调用的，不算同名"""
    system("gns_a", "gns_sys_a")
    # global 的 Endpoint 和 namespace 不带 permission 的 System 同名
    global_ep = endpoint("global", "gns_x")
    system("gns_a", "gns_x")
    # global 不带 permission 的 System 和 namespace 的 Endpoint 同名
    system("global", "gns_y")
    own_ep = endpoint("gns_a", "gns_y")

    SystemClusters().build_clusters("gns_a")
    SystemClusters().build_endpoints()

    for name, func in (("gns_x", global_ep), ("gns_y", own_ep)):
        ep = EndpointDefines().get_endpoint("gns_a", name)
        assert ep is not None and ep.func is func, name
    # gns_x 是 namespace 自己的 System，gns_y 是并进来的 global System
    systems = SystemClusters().systems_of("gns_a")
    assert {"gns_x", "gns_y"} <= set(systems)
