"""
收发频率上限的令牌桶（设计稿 docs/superpowers/specs/2026-11-29-flood-limits-design.md §3）：`TokenBuckets`
本身、档位配置的校验、hetu start 开服前的检查。以前的分档是从周期开头累计的，安静 51 秒后能一口气连发 300
条（登录后 3000 条）。

连接上的接线见 test_endpoint_connection.py（ConnectionFloodChecker、PushBudget）与 test_websocket.py（端到端）。
不需要 Docker。
"""

import random
import sys

import pytest

from hetu.__main__ import main
from hetu.common.token_bucket import TokenBuckets
from hetu.server.config import rate_limits
from hetu.server.runtime import WorkerRuntime

# 配置模板里 CLIENT_SEND_LIMITS 的默认值
TEMPLATE_LIMITS = [[10, 1], [27, 5], [100, 50], [300, 300]]


def burst(buckets: TokenBuckets, limits, now: float, n_max: int = 100_000) -> int:
    """在 now 这一刻一条一条扣，返回第一次透支之前扣成功了几条"""
    for i in range(n_max):
        if buckets.take(limits, 1, now) is not None:
            return i
    return n_max


def test_full_bucket_allows_n_then_overdraws():
    assert burst(TokenBuckets(), [[10, 1]], 0.0) == 10


def test_refills_n_over_t_per_second():
    b = TokenBuckets()
    limits = [[10, 1]]
    for _ in range(10):
        assert b.take(limits, 1, 0.0) is None
    # 每秒补回 10 个：过 0.1 秒补回 1 个
    assert b.take(limits, 1, 0.1) is None
    assert b.take(limits, 1, 0.1) == 0


def test_never_holds_more_than_n():
    b = TokenBuckets()
    b.take([[10, 1]], 0, 0.0)
    # 安静很久也最多攒 10 个
    assert burst(b, [[10, 1]], 1000.0) == 10


def test_try_take_takes_all_or_nothing():
    """够就扣，返回真；有一档不够就一个都不扣，返回假。其余同 take：用一串随机的时刻、个数和它比"""
    limits = [[3, 1], [5, 10]]
    a, b = TokenBuckets(), TokenBuckets()
    rng = random.Random(0)
    now = 0.0
    refused = 0
    for _ in range(2000):
        now += rng.choice((0, 0.05, 0.3, 2.0))
        count = rng.choice((1, 1, 2))
        if a.wait(limits, count, now) == 0:
            assert a.try_take(limits, count, now) is True
            assert b.take(limits, count, now) is None
        else:
            before = a.available(limits, now)
            assert a.try_take(limits, count, now) is False
            assert a.available(limits, now) == before
            refused += 1
        assert a.available(limits, now) == b.available(limits, now)
    assert 200 < refused < 1800
    assert a.try_take([], 100, now)  # 没有档就是不限


def test_overdraft_is_kept():
    """透支了也照扣：欠下的要先补回来"""
    b = TokenBuckets()
    limits = [[10, 1]]
    assert b.take(limits, 15, 0.0) == 0  # 欠 5 个
    assert b.take(limits, 1, 0.5) == 0  # 补回 5 个刚还清，这一个又欠下
    assert b.take(limits, 1, 0.75) is None  # 补回 2.5 个：还清后剩 1.5 个


def test_rate_paced_sends_are_not_tripped_by_float_error():
    """按补回速率卡点发（每 0.1 秒一条，0.1 不能精确表示）不会因为浮点误差被判超限"""
    b = TokenBuckets()
    limits = [[10, 1]]
    for _ in range(10):
        b.take(limits, 1, 0.0)
    for k in range(1, 2000):
        assert b.take(limits, 1, k * 0.1) is None, k


def test_any_tier_overdrawn_is_reported():
    """几档一起用时每一档都要满足，返回第一个透支的档的下标"""
    b = TokenBuckets()
    limits = [[10, 1], [15, 5]]
    for _ in range(10):
        assert b.take(limits, 1, 0.0) is None  # 第一档用完，第二档剩 5 个
    # 1 秒后第一档补满 10 个，第二档只补回 3 个（每秒 3 个）
    for _ in range(8):
        assert b.take(limits, 1, 1.0) is None
    assert b.take(limits, 1, 1.0) == 1


def test_burst_after_quiet_period_is_capped_by_smallest_n():
    """设计稿 §1.1：以前安静 51 秒后能连发 300 条（登录后 3000），现在任何时候最多连发第一档的 n 条"""
    b = TokenBuckets()
    b.take(TEMPLATE_LIMITS, 0, 0.0)  # 连上的时刻
    assert burst(b, TEMPLATE_LIMITS, 51.0) == 10

    login = [[n * 10, t] for n, t in TEMPLATE_LIMITS]
    b = TokenBuckets()
    b.take(login, 0, 0.0)
    assert burst(b, login, 51.0) == 100


def test_long_run_rate_is_the_slowest_refill():
    """模板四档的长期速率是每秒 1 条：按这个速率一直发不超限；每秒 2 条时第四档先透支"""
    b = TokenBuckets()
    for i in range(1000):
        assert b.take(TEMPLATE_LIMITS, 1, float(i)) is None

    b = TokenBuckets()
    over = None
    for i in range(1000):
        over = b.take(TEMPLATE_LIMITS, 1, i / 2)
        if over is not None:
            break
    # 第四档 300 个、每条净亏半个，发到第 600 条左右透支；第三档每秒补 2 个，刚好跟得上
    assert over == 3
    assert 595 <= i <= 605


def test_changed_limits_keep_what_was_used():
    """换档（登录后每档 ×10）时已经用掉的量照记"""
    b = TokenBuckets()
    for _ in range(3):
        b.take([[10, 1]], 1, 0.0)
    assert burst(b, [[100, 1]], 0.0) == 97


def test_shrunk_limits_overdraw_at_once():
    """新容量比已用量还小：直接透支"""
    b = TokenBuckets()
    for _ in range(8):
        b.take([[10, 1]], 1, 0.0)
    assert b.take([[5, 1]], 1, 0.0) == 0


def test_added_tier_starts_full_and_removed_tier_is_dropped():
    b = TokenBuckets()
    for _ in range(10):
        b.take([[10, 1]], 1, 0.0)
    # 换成两档：第一档的用量照记（用完了），新加的第二档是满的
    assert b.take([[10, 1], [50, 10]], 1, 0.0) == 0

    b = TokenBuckets()
    for _ in range(10):
        b.take([[10, 1], [10, 100]], 1, 0.0)
    # 去掉第二档之后只看第一档：1 秒补满 10 个
    assert burst(b, [[10, 1]], 1.0) == 10


def test_limits_changed_in_place_are_noticed():
    """System 里就地改了 ctx.client_limits 里的数，也按新档位算"""
    b = TokenBuckets()
    limits = [[10, 1]]
    for _ in range(10):
        b.take(limits, 1, 0.0)
    limits[0][0] = 100
    assert burst(b, limits, 0.0) == 90


@pytest.mark.parametrize(
    "bad",
    [
        [10, 0],  # 以前 t 为 0 的档就是不生效；令牌桶下会除零
        [10, -1],
        [10, float("inf")],
        [0, 1],
        [-5, 1],
        [10, float("nan")],
        [10],
        [10, 1, 2],
        ["10", 1],
        [True, 1],
        None,
        "x",
    ],
)
def test_malformed_tier_is_ignored(bad, caplog):
    """System 里把档位改错了：这一档不生效、记一条错误，别的档照常，也不抛异常"""
    b = TokenBuckets()
    limits = [[10, 1], bad]
    assert burst(b, limits, 0.0) == 10
    # 照常按第一档补回：0.5 秒补回 5 个，先还上第一次连发时透支的那 1 个
    assert burst(b, limits, 0.5) == 4
    errors = [r for r in caplog.records if r.levelname == "ERROR"]
    assert len(errors) == 1  # 档位没变就不再记


def test_limits_that_are_not_a_list_are_ignored(caplog):
    b = TokenBuckets()
    assert b.take(5, 1000, 0.0) is None
    assert b.wait(5, 1000, 0.0) == 0
    assert len([r for r in caplog.records if r.levelname == "ERROR"]) == 1


def test_fixed_tier_starts_full():
    """档位从不生效改成合法的：从满的开始"""
    b = TokenBuckets()
    for _ in range(5):
        b.take([[10, 0]], 1, 0.0)
    assert burst(b, [[10, 1]], 0.0) == 10


def test_wait_until_enough_tokens():
    b = TokenBuckets()
    limits = [[30, 600]]  # 每 20 秒补回 1 个
    assert b.wait(limits, 1, 0.0) == 0
    b.take(limits, 30, 0.0)
    assert b.wait(limits, 1, 0.0) == pytest.approx(20)
    assert b.wait(limits, 1, 15.0) == pytest.approx(5)
    assert b.wait(limits, 1, 20.0) == pytest.approx(0, abs=1e-9)
    # wait 只看不扣
    assert b.wait(limits, 1, 20.0) == pytest.approx(0, abs=1e-9)


def test_full_after_refilled():
    b = TokenBuckets()
    limits = [[30, 600]]
    assert b.full(0.0)  # 新建的：没有欠着的量
    b.take(limits, 1, 0.0)
    assert not b.full(0.0)
    assert not b.full(19.0)
    assert b.full(20.0)


# ============ 推送额度用的只读查询（设计稿 2026-12-10-push-throttle §3.2） ============


def test_available_is_whole_tokens_of_the_emptiest_tier():
    """现在能扣几个：各档令牌数的最小值，向下取整；只看不扣"""
    b = TokenBuckets()
    limits = [[10, 1], [15, 5]]
    assert b.available(limits, 0.0) == 10
    b.take(limits, 3, 0.0)
    assert b.available(limits, 0.0) == 7
    # 0.05 秒后第一档补回半个（7.5），第二档补回 0.15 个（12.15）
    assert b.available(limits, 0.05) == 7
    assert b.available(limits, 0.05) == 7  # 只看不扣
    # 第一档补满 10 个之后，第二档（每秒补 3 个）成了最少的那档
    b.take(limits, 7, 0.05)
    assert b.available(limits, 1.05) == 8


def test_available_without_tiers_is_unlimited(caplog):
    """没有档（不限），或者档都不生效：能扣多少都行"""
    assert TokenBuckets().available([], 0.0) == float("inf")
    assert TokenBuckets().available([[10, 0]], 0.0) == float("inf")
    assert TokenBuckets().available(5, 0.0) == float("inf")
    b = TokenBuckets()
    b.take([[10, 1], [10, 0]], 4, 0.0)  # 不生效的那档不拖累生效的
    assert b.available([[10, 1], [10, 0]], 0.0) == 6


def test_available_when_overdrawn_is_zero():
    b = TokenBuckets()
    b.take([[10, 1]], 15, 0.0)  # 欠 5 个
    assert b.available([[10, 1]], 0.0) == 0
    assert b.available([[10, 1]], 0.55) == 0  # 补回 5.5 个：还清后剩 0.5 个
    assert b.available([[10, 1]], 0.6) == 1


def test_available_follows_changed_limits():
    """登录后每档 ×10：已经用掉的量照记"""
    b = TokenBuckets()
    b.take([[10, 1]], 4, 0.0)
    assert b.available([[10, 1]], 0.0) == 6
    assert b.available([[100, 1]], 0.0) == 96


def test_wait_available():
    b = TokenBuckets()
    limits = [[10, 2]]  # 每秒补回 5 个
    assert b.wait_available(limits, 0.0) == 0
    b.take(limits, 10, 0.0)
    assert b.wait_available(limits, 0.0) == pytest.approx(0.2)
    assert b.wait_available(limits, 0.1) == pytest.approx(0.1)
    # 欠着的要先补回来
    b.take(limits, 2, 0.1)  # 0.1 秒时有 0.5 个，扣 2 个欠 1.5 个
    assert b.wait_available(limits, 0.1) == pytest.approx(0.5)
    assert b.wait_available(limits, 0.6) == pytest.approx(0, abs=1e-9)


def test_waiting_as_told_always_finds_a_token():
    """
    等 wait_available 说的那么久，available 就一定有 1 个：发送循环按它定时醒来，浮点误差不能让它白醒一圈。
    补回速率不能精确表示（每秒 3 个）也一样
    """
    b = TokenBuckets()
    limits = [[10, 1], [30, 10]]
    now = 0.0
    b.take(limits, 10, now)
    for _ in range(2000):
        now += b.wait_available(limits, now)
        assert b.available(limits, now) >= 1
        b.take(limits, 1, now)
    # 长期速率是最慢那档的每秒 3 个：第二档开头的 30 个里还剩 20 个先用掉
    assert now == pytest.approx((2000 - 20) / 3, rel=1e-6)


def test_tier_smaller_than_one_allows_one_when_full():
    """
    容量不到 1 的档（[0.5, 1]）：按"令牌够 1 个才能扣"永远凑不够，规定满着时算能扣 1 个。扣完透支，要等它再满，长期速率
    仍是 n/t（每秒 0.5 个）
    """
    b = TokenBuckets()
    limits = [[0.5, 1]]
    assert b.available(limits, 0.0) == 1
    assert b.wait_available(limits, 0.0) == 0
    b.take(limits, 1, 0.0)
    assert b.available(limits, 0.0) == 0
    assert b.wait_available(limits, 0.0) == pytest.approx(2)
    assert b.available(limits, 1.9) == 0
    assert b.available(limits, 2.0) == 1


# ============ 档位配置的校验 ============


@pytest.mark.parametrize(
    "value", [[], None, [[10, 1]], [[10, 1], [27, 5.5]], [(1, 0.5)], ([1, 1],)]
)
def test_rate_limits_accepts(value):
    expected = [[n, t] for n, t in (value or [])]
    assert rate_limits({"CLIENT_SEND_LIMITS": value}, "CLIENT_SEND_LIMITS") == expected


def test_rate_limits_missing_means_unlimited():
    assert rate_limits({}, "CLIENT_SEND_LIMITS") == []
    assert rate_limits({}, "SERVER_SEND_LIMITS") == []


@pytest.mark.parametrize(
    "value",
    [
        5,
        "10,1",
        [10, 1],  # 少了一层列表
        [[10]],
        [[10, 1, 2]],
        [[0, 1]],
        [[-1, 1]],
        [[1.5, 1]],
        [[True, 1]],
        [[10, 0]],  # 令牌桶要算 n/t，t 为 0 会除零（以前这一档只是永远不生效）
        [[10, -1]],
        [[10, float("inf")]],
        [[10, float("nan")]],
        [[10, "1"]],
        [[10, None]],
    ],
)
def test_rate_limits_rejects(value):
    with pytest.raises(ValueError, match="CLIENT_SEND_LIMITS"):
        rate_limits({"CLIENT_SEND_LIMITS": value}, "CLIENT_SEND_LIMITS")


@pytest.mark.parametrize("key", ["CLIENT_SEND_LIMITS", "SERVER_SEND_LIMITS"])
def test_runtime_rejects_invalid_limits(key):
    """
    不经 hetu start 起服（测试 harness、直接用 AiohttpServer）也在建 runtime 时就报错，不会开了服之后每条连接都
    抛异常
    """
    with pytest.raises(ValueError, match=key):
        WorkerRuntime({key: [[10, 0]]}, on_lease_lost=lambda: None)


@pytest.mark.parametrize("key", ["CLIENT_SEND_LIMITS", "SERVER_SEND_LIMITS"])
def test_start_rejects_invalid_limits_before_startup(
    key, tmp_path, monkeypatch, capsys
):
    """配置文件里的收发上限格式不对：hetu start 读完配置就打出说明、以 2 退出，不开服"""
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
{key}:
  - [ 10, 0 ]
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
    assert key in capsys.readouterr().out
