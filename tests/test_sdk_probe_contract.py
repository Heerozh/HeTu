"""
C# SDK 的探活（HeTuSessionClient.CheckAlive，设计稿
docs/superpowers/specs/2026-11-29-sdk-multi-session-design.md §6.2）依赖的服务端行为：客户端订阅
核心表 Connection（ADMIN 权限）的 id 0 行，服务端回 ["sub", None, None]，连接不断开、不留下订阅。

- 非 admin 连接：订阅在读库之前就被权限检查挡下（SubscriptionBroker.begin_subscribe_get 先调
  _has_table_permission），不读库、不写 master，按合法请求处理，不会 4002；
- admin 连接（后台工具）：会订 id 0 这一行、读一次副本，读不到就自己退订，同样回 None。

debug 与 release 都一样。改 Connection 的名字、权限，或者改订阅的权限处理之前，先看 SDK 的
HeTuClientBase.TrySendProbe：这个请求变成非法请求（4002）的话，比服务器新的客户端一探活就被断开、
会话直接进终态。

后端用 SQLite，不需要 Docker。
"""

import pytest
from fixtures.server_harness import ServerHarness

from hetu.endpoint.definer import EndpointDefines
from hetu.safelogging.default import DEFAULT_LOGGING_CONFIG
from hetu.system import SystemClusters

NAMESPACE = "sdk_probe_test"
INSTANCE = "sdk_probe_1"

# SystemClusters 要求 namespace 下至少有一个 System 才能建簇，放个空的；become_admin 让这条连接
# 变成 admin（group 以 "admin" 开头）。app 文件每个用例 exec 一遍，定义都带 force=True
APP = """
import hetu
import numpy as np


@hetu.define_component(
    namespace="{ns}", force=True, permission=hetu.Permission.EVERYBODY
)
class Score(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0, index=True)


@hetu.define_system(
    namespace="{ns}", components=(Score,), force=True,
    permission=hetu.Permission.EVERYBODY,
)
async def noop(ctx):
    pass


@hetu.define_endpoint(
    namespace="{ns}", force=True, permission=hetu.Permission.EVERYBODY
)
async def become_admin(ctx):
    ctx.group = "admin"
"""

# 与 HeTuClientBase.TrySendProbe 发的完全一样
PROBE = ["sub", "Connection", "get", "id", 0]
NULL_SUB = ["sub", None, None]


@pytest.fixture(autouse=True)
def clean_registry():
    """app 文件里的簇、Endpoint 定义是进程级的，用例前后都清掉，免得漏到别的测试文件"""
    SystemClusters()._clear()
    EndpointDefines()._clear()
    yield
    SystemClusters()._clear()
    EndpointDefines()._clear()


@pytest.mark.timeout(30)
@pytest.mark.parametrize("debug", [False, True], ids=["release", "debug"])
def test_probe_on_connection_table_replies_null_and_keeps_connection(tmp_path, debug):
    app_file = tmp_path / "app.py"
    app_file.write_text(APP.format(ns=NAMESPACE), "utf-8")
    server = ServerHarness(
        {
            "APP_FILE": str(app_file),
            "NAMESPACE": NAMESPACE,
            "INSTANCES": [INSTANCE],
            "LISTEN": "127.0.0.1:0",
            # 测试客户端固定用这三层
            "PACKET_LAYERS": [{"type": "jsonb"}, {"type": "zlib"}, {"type": "crypto"}],
            "BACKENDS": {
                "main": {
                    "type": "sqlite",
                    "master": f"sqlite:///{tmp_path / 'sdk_probe.db'}",
                }
            },
            "LOGGING": DEFAULT_LOGGING_CONFIG,
            "DEBUG": debug,
            "WORKER_NUM": 1,
        }
    )
    replies: dict[str, list] = {}

    async def routine(connect):
        guest = await connect()
        await guest.send(PROBE)
        replies["guest"] = await guest.recv()
        # 连接还在、也没留下订阅：再发一次照样回 None
        await guest.send(PROBE)
        replies["guest_again"] = await guest.recv()
        await guest.send(["rpc", "noop"])
        replies["guest_rpc"] = await guest.recv()

        admin = await connect()
        await admin.send(["rpc", "become_admin"])
        replies["become_admin"] = await admin.recv()
        await admin.send(PROBE)
        replies["admin"] = await admin.recv()
        await admin.send(PROBE)
        replies["admin_again"] = await admin.recv()
        await admin.send(["rpc", "noop"])
        replies["admin_rpc"] = await admin.recv()

    server.websocket(f"/hetu/{INSTANCE}", routine)

    assert replies["guest"] == NULL_SUB
    assert replies["guest_again"] == NULL_SUB
    assert replies["guest_rpc"] == ["rsp", "ok"]
    assert replies["become_admin"] == ["rsp", "ok"]
    assert replies["admin"] == NULL_SUB
    assert replies["admin_again"] == NULL_SUB
    assert replies["admin_rpc"] == ["rsp", "ok"]
