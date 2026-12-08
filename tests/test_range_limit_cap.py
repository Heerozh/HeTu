"""
客户端 range 订阅的 limit 上限 MAX_RANGE_LIMIT（设计稿
docs/superpowers/specs/2026-11-29-range-limit-cap-design.md）：配置的校验、hetu start 开服前检查、
起服后接到每个连接的订阅上。以前 limit 只校验是整数，负数就是不限行数，客户端一条
range(Player, "owner", 0, +inf, limit=-1) 就能订下整张表。

broker 层的越界与边界见 test_backend_sub_hub.py。后端用 SQLite，不需要 Docker。
"""

import sys

import pytest
from fixtures.server_harness import ServerHarness
from websockets.exceptions import ConnectionClosedError

from hetu.__main__ import main
from hetu.endpoint import connection
from hetu.endpoint.definer import EndpointDefines
from hetu.safelogging.default import DEFAULT_LOGGING_CONFIG
from hetu.server.config import DEFAULTS, max_range_limit
from hetu.system import SystemClusters

NAMESPACE = "range_limit_test"
INSTANCE = "range_limit_1"

# SystemClusters 要求 namespace 下至少有一个 System 才能建簇，放个空的。app 文件每个用例 exec 一遍，
# 定义都带 force=True
APP = """
import hetu
import numpy as np


@hetu.define_component(
    namespace="{ns}", force=True, permission=hetu.Permission.EVERYBODY
)
class Score(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0, index=True, client_query="range")


@hetu.define_system(namespace="{ns}", components=(Score,), force=True)
async def noop(ctx):
    pass
"""


@pytest.fixture(autouse=True)
def clean_registry():
    """app 文件里的簇、Endpoint 定义是进程级的，用例前后都清掉，免得漏到别的测试文件"""
    SystemClusters()._clear()
    EndpointDefines()._clear()
    yield
    SystemClusters()._clear()
    EndpointDefines()._clear()


def test_default_is_200():
    assert DEFAULTS["MAX_RANGE_LIMIT"] == 200
    assert max_range_limit(DEFAULTS) == 200
    assert max_range_limit({}) == 200
    assert max_range_limit({"MAX_RANGE_LIMIT": 1}) == 1


@pytest.mark.parametrize("value", [0, -1, "200", 1.5, True, None])
def test_must_be_positive_int(value):
    with pytest.raises(ValueError, match="MAX_RANGE_LIMIT"):
        max_range_limit({"MAX_RANGE_LIMIT": value})


def test_start_rejects_invalid_value_before_startup(tmp_path, monkeypatch, capsys):
    """配置文件里的 MAX_RANGE_LIMIT 不是正整数：hetu start 读完配置就打出说明、以 2 退出，不开服"""
    monkeypatch.chdir(tmp_path)
    config = tmp_path / "config.yml"
    # app.py 不存在：只测开服之前的步骤
    config.write_text(
        f"""
APP_FILE: app.py
NAMESPACE: pytest
INSTANCES: [cli_start]
LISTEN: 127.0.0.1:0
WORKER_NUM: 1
MAX_RANGE_LIMIT: 0
PACKET_LAYERS:
  - type: jsonb
BACKENDS:
  main:
    type: sqlite
    master: sqlite:///{tmp_path / "cli_start.db"}
""",
        encoding="utf-8",
    )
    monkeypatch.setattr(sys, "argv", ["hetu", "start", "--config", str(config)])
    with pytest.raises(SystemExit) as exc_info:
        main()
    assert exc_info.value.code == 2
    assert "MAX_RANGE_LIMIT" in capsys.readouterr().out


@pytest.mark.timeout(20)
def test_configured_cap_applies_to_client_subscriptions(tmp_path):
    """
    起服后每个连接的 range 订阅按配置的 MAX_RANGE_LIMIT 判：等于上限的照常订上；超过上限、负数
    （以前是不限行数）按非法操作以 4002 断开
    """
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
                    "master": f"sqlite:///{tmp_path / 'range_limit.db'}",
                }
            },
            "LOGGING": DEFAULT_LOGGING_CONFIG,
            "DEBUG": False,
            "WORKER_NUM": 1,
            "MAX_RANGE_LIMIT": 3,
        }
    )
    replies = []
    closes = {}

    async def routine(connect):
        client = await connect()
        await client.send(["sub", "Score", "range", "owner", 0, 10, 3])
        replies.append(await client.recv())
        for limit in (4, -1):
            bad = await connect()
            with pytest.raises(ConnectionClosedError) as exc_info:
                await bad.send(["sub", "Score", "range", "owner", 0, 10, limit])
                await bad.recv()
            rcvd = exc_info.value.rcvd
            closes[limit] = None if rcvd is None else rcvd.code

    server.websocket(f"/hetu/{INSTANCE}", routine)
    assert len(replies) == 1
    kind, sub_id, rows = replies[0]
    assert kind == "sub" and sub_id is not None and rows == []
    assert closes == {4: connection.CLOSE_REJECTED, -1: connection.CLOSE_REJECTED}
