"""
同一 IP 的匿名连接数上限（MAX_ANONYMOUS_CONNECTION_BY_IP，设计稿
docs/superpowers/specs/2026-11-29-lazy-connection-row-design.md §3.5）：在 worker 内存里按 IP 计还没登录的连接，
到了上限新连接在升级 WebSocket 之前就收到 429。以前按 Connection 表里同一地址、owner 为 0 的行数，每个连接都要
写 master。

这里测限制器本身和配置。起服后的 429 见 test_short_connection_limit.py，登录时释放名额见 test_ws_serve.py。
"""

import logging

import pytest

from hetu.server.admission import AnonymousConnectionLimiter
from hetu.server.config import max_anonymous_connections
from hetu.server.runtime import WorkerRuntime

IP = "203.0.113.7"
KEY = "MAX_ANONYMOUS_CONNECTION_BY_IP"


def make(limit=2, **kwargs):
    """造一个用假时钟（t=1000 起）的限制器，默认每个 IP 2 个名额"""
    clock = [1000.0]
    return AnonymousConnectionLimiter(limit, clock=lambda: clock[0], **kwargs), clock


def _warnings(caplog) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == "HeTu.root" and r.levelno == logging.WARNING
    ]


def test_rejects_at_limit_and_admits_after_release():
    limiter, _clock = make()
    first = limiter.acquire(IP)
    second = limiter.acquire(IP)
    assert first is not None and second is not None
    assert limiter.acquire(IP) is None
    assert limiter.count(IP) == 2
    first.release()
    assert limiter.count(IP) == 1
    assert limiter.acquire(IP) is not None


def test_release_counts_once():
    """名额的 release() 可以重复调用（登录时还一次、处理函数结束时再还一次），只减一次"""
    limiter, _clock = make()
    first = limiter.acquire(IP)
    second = limiter.acquire(IP)
    assert first is not None and second is not None
    first.release()
    first.release()
    assert limiter.count(IP) == 1
    second.release()
    assert limiter.count(IP) == 0
    assert len(limiter) == 0  # 归零的 IP 从表里删掉，表的大小不超过连接数


def test_admit_releases_on_exit():
    """上下文管理器：进入时占名额（到了上限给 None），不管怎么退出都释放"""
    limiter, _clock = make(limit=1)
    with limiter.admit(IP) as slot:
        assert slot is not None
        assert limiter.count(IP) == 1
        with limiter.admit(IP) as rejected:
            assert rejected is None
        assert limiter.count(IP) == 1
    assert limiter.count(IP) == 0
    with pytest.raises(RuntimeError), limiter.admit(IP):
        raise RuntimeError("boom")
    assert limiter.count(IP) == 0


def test_other_ips_are_not_affected():
    limiter, _clock = make(limit=1)
    assert limiter.acquire(IP) is not None
    assert limiter.acquire(IP) is None
    assert limiter.acquire("198.51.100.9") is not None


@pytest.mark.parametrize(
    "ip", ["127.0.0.1", "localhost", "::1", "[::1]", "::ffff:127.0.0.1"]
)
def test_local_addresses_are_not_limited(ip):
    """服务器自己的连接（future call 之类）、本机调试不限，同短连接限制"""
    limiter, _clock = make(limit=1)
    slots = [limiter.acquire(ip) for _ in range(5)]
    assert all(slot is not None for slot in slots)
    assert len(limiter) == 0
    for slot in slots:
        assert slot is not None
        slot.release()  # 什么都不做的名额，照样能还


def test_zero_means_unlimited():
    limiter, _clock = make(limit=0)
    assert all(limiter.acquire(IP) is not None for _ in range(100))
    assert len(limiter) == 0


def test_ipv6_is_counted_per_64():
    limiter, _clock = make(limit=1)
    assert limiter.acquire("2001:db8:1:2::1") is not None
    assert limiter.acquire("2001:db8:1:2::ffff") is None  # 同一个 /64
    assert limiter.acquire("[2001:db8:1:2::5]") is None  # 代理头里带方括号的
    assert limiter.acquire("2001:db8:1:3::1") is not None  # 别的 /64


def test_ipv4_mapped_counts_as_ipv4():
    limiter, _clock = make(limit=1)
    assert limiter.acquire(IP) is not None
    assert limiter.acquire(f"::ffff:{IP}") is None


def test_warns_at_most_every_10_minutes_per_ip(caplog):
    """到了上限记警告，同一个 IP 每 10 分钟最多一条；计数归零再占满也不重复警告"""
    caplog.set_level(logging.WARNING, logger="HeTu.root")
    limiter, clock = make(limit=1)
    slot = limiter.acquire(IP)
    assert slot is not None
    for _ in range(3):
        assert limiter.acquire(IP) is None
    assert len(_warnings(caplog)) == 1
    assert IP in _warnings(caplog)[0]

    slot.release()  # 归零，计数表里删掉了这个 IP
    slot = limiter.acquire(IP)
    assert limiter.acquire(IP) is None
    assert len(_warnings(caplog)) == 1

    clock[0] += 601
    assert limiter.acquire(IP) is None
    assert len(_warnings(caplog)) == 2


def test_warning_table_is_bounded(caplog):
    """上次警告的时刻最多记 max_warned 个 IP，满了删最早记的：被删掉的 IP 下次超限时会再警告一次"""
    caplog.set_level(logging.WARNING, logger="HeTu.root")
    limiter, _clock = make(limit=1, max_warned=2)
    ips = ["198.51.100.1", "198.51.100.2", "198.51.100.3"]
    for ip in ips:
        assert limiter.acquire(ip) is not None
        assert limiter.acquire(ip) is None
    assert len(_warnings(caplog)) == 3
    assert limiter.acquire(ips[2]) is None  # 还记着，不警告
    assert len(_warnings(caplog)) == 3
    assert limiter.acquire(ips[0]) is None  # 最早记的被删了，再警告一次
    assert len(_warnings(caplog)) == 4


@pytest.mark.parametrize(
    ("config", "expected"),
    [({}, 0), ({KEY: None}, 0), ({KEY: 0}, 0), ({KEY: 10}, 10)],
)
def test_max_anonymous_connections(config, expected):
    """不写、写成 null 都按 0（不限），同以前"""
    assert max_anonymous_connections(config) == expected


@pytest.mark.parametrize("value", [-1, True, 1.5, "10"])
def test_max_anonymous_connections_must_be_non_negative_int(value):
    with pytest.raises(ValueError, match=KEY):
        max_anonymous_connections({KEY: value})


def test_runtime_rejects_invalid_value():
    """不经 hetu start 起服（测试 harness、直接用 AiohttpServer）也在建 runtime 时就报错"""
    with pytest.raises(ValueError, match=KEY):
        WorkerRuntime({KEY: -1}, on_lease_lost=lambda: None)


def test_runtime_builds_the_limiter_from_config():
    runtime = WorkerRuntime({KEY: 3}, on_lease_lost=lambda: None)
    assert runtime.anonymous_connections.limit == 3
