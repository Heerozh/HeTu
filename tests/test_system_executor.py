import logging
import time
from typing import cast

import pytest

import hetu
from hetu.common.snowflake_id import SnowflakeID
from hetu.data.backend import RowFormat
from hetu.endpoint.executor import EndpointExecutor

SnowflakeID().init(1, 0)


async def test_call_not_exist(mod_test_app, mod_executor):
    # 测试不存在的endpoint call
    ok, _ = await mod_executor.execute("not_exist_system", "any_value")
    assert not ok

    # 测试不存在的system call
    with pytest.raises(ValueError, match="不存在"):
        await mod_executor.context.systems.call("not_exist_system", "any_value")


async def test_call_args_error(mod_test_app, mod_executor, caplog):
    # 同一进程里有用例按 DEFAULT_LOGGING_CONFIG 起过服的话（harness 不传 LOGGING 也是它），HeTu.replay
    # 的级别是 ERROR，replay 那份 INFO 被滤掉。只调级别：它这时不往上传，pytest 会把捕获 handler 直接
    # 挂在它上面，再打开往上传的话每条会收到两份
    caplog.set_level(logging.INFO, logger="HeTu.replay")

    # 测试参数少一个
    ok, _ = await mod_executor.execute("login")
    assert not ok

    # 测试参数多一个
    ok, _ = await mod_executor.execute("login", 1234, True, "extra_arg")
    assert not ok

    assert len(caplog.records) == 4  # 因为执行器会记录2份日志(加一份replay)
    assert "1-2" in caplog.records[0].msg
    assert "1-2" in caplog.records[2].msg


async def test_call_no_permission(mod_test_app, mod_executor):
    # 测试无权限call
    ok, _ = await mod_executor.execute("add_rls_comp_value", 9)
    assert not ok


async def test_call_none_permission(mod_test_app, mod_executor):
    # 测试无endpoint的system，即使admin也不能调用
    mod_executor.context.group = "admin"
    ok, _ = await mod_executor.execute("uncallable", 9)
    assert not ok


async def test_system_with_rls(mod_test_app, executor):
    # 测试登录
    ok, _ = await executor.execute("login", 1234)
    assert ok

    # 测试有权限call
    ok, _ = await executor.execute("add_rls_comp_value", 9)
    assert ok

    # 去数据库读取内容看是否正确
    ok, _ = await executor.execute("test_rls_comp_value", 100 + 9)
    assert ok

    # 故意传不正确的值
    ok, _ = await executor.execute("test_rls_comp_value", 100 + 10)
    assert not ok


@pytest.mark.timeout(20)
async def test_unique_violate_bug(mod_test_app, executor, caplog):
    # BUG: upsert时，unique违反不应该当成RaceCondition，因为这样会导致无限重试卡死
    # 只有upsert的where参数相关的Unique违反才能当成RaceCondition重试

    # 登录用户1234
    ok, _ = await executor.execute("login", 1234)
    assert ok

    ok, _ = await executor.execute("create_row", 20, 99, "zz")
    assert ok

    # unique违反 应该失败，而不是无限RaceCondition重试
    ok, _ = await executor.execute("create_row", 21, 99, "zz")
    assert not ok

    assert "RaceCondition" not in caplog.text
    assert "UniqueViolation" in caplog.text


@pytest.mark.timeout(20)
async def test_unique_violate_bug2(mod_test_app, executor, caplog):
    # BUG: upsert时，unique违反不应该当成RaceCondition，因为这样会导致无限重试卡死
    # 这里是用连续upsert 2次

    # 登录用户1234
    ok, _ = await executor.execute("login", 1234)
    assert ok

    ok, _ = await executor.execute("create_row_2_upsert", 99, "zz")
    assert ok

    ok, _ = await executor.execute("create_row_2_upsert", 18, "zz")
    assert not ok

    assert "RaceCondition" not in caplog.text
    assert "UniqueViolation" in caplog.text


async def test_slow_log(mod_test_app, executor, caplog):
    # 测试慢日志输出
    import hetu.common.slowlog
    from hetu.system.caller import SLOW_LOG

    hetu.common.slowlog.SLOW_LOG_TIME_THRESHOLD = 0.1
    SLOW_LOG.log_interval = 0  # 每次都打印

    # 登录用户1234
    ok, _ = await executor.execute("login", 1234)
    assert ok

    # 添加3行数据
    ok, _ = await executor.execute("create_row", executor.context.caller, 10, "b")
    assert ok
    ok, _ = await executor.execute("create_row", 3, 0, "a")  # b-d query不符合
    assert ok
    ok, _ = await executor.execute("create_row", 4, 19, "c")
    assert ok
    ok, _ = await executor.execute("create_row", 5, 20, "d")
    assert ok
    ok, _ = await executor.execute("create_row", 6, 21, "e")  # 0-20和b-d query都不符合
    assert ok

    caplog.clear()  # 上面也会记录，at_level只是切换记录等级
    with caplog.at_level(logging.INFO, logger="HeTu"):
        ok, _ = await executor.execute("composer_system")
        assert ok

    # 检查日志输出
    print(caplog.text)
    assert len(caplog.records) == 4
    assert "[User_b]" in caplog.text
    assert "[User_c]" in caplog.text
    assert "[User_d]" in caplog.text
    assert "慢日志" in caplog.text


async def test_get_race_condition(
    mod_test_app, tbl_mgr, executor: EndpointExecutor, new_ctx
):
    # 测试race
    from hetu.system.caller import SystemCaller
    from hetu.system.context import SystemContext

    direct_caller = SystemCaller("pytest", tbl_mgr, new_ctx())

    import asyncio

    # 必须差距大才能保证某个task先get
    await asyncio.gather(
        executor.execute("race_upsert", 0.4), direct_caller.call("race_upsert", 0.1)
    )

    assert cast(SystemContext, executor.context).race_count == 1
    assert direct_caller.context.race_count == 0


async def test_range_race_condition(mod_test_app, tbl_mgr, executor, new_ctx):
    from hetu.system.caller import SystemCaller
    from hetu.system.context import SystemContext

    # 测试race
    direct_caller = SystemCaller("pytest", tbl_mgr, new_ctx())

    # 登录用户1234
    ok, _ = await executor.execute("login", 1234)
    assert ok
    # 先添加一行
    ok, _ = await executor.execute("create_row", 3, 0, "a")
    assert ok

    import asyncio

    # 必须差距大才能保证某个task先range
    await asyncio.gather(
        executor.execute("race_range", 0.4), direct_caller.call("race_range", 0.1)
    )

    assert cast(SystemContext, executor.context).race_count == 1
    assert direct_caller.context.race_count == 0


async def test_execute_system_copy(mod_test_app, tbl_mgr, executor):
    ok, _ = await executor.execute("login", 1001)
    assert ok
    # 使用copy的system，应该对应的储存空间也是copy的
    ok, _ = await executor.execute("add_rls_comp_value_copy", 9)
    assert ok
    ok, _ = await executor.execute("add_rls_comp_value", 1)
    assert ok

    # 去数据库读取内容看是否正确
    ok, _ = await executor.execute("test_rls_comp_value", 100 + 1)
    assert ok
    ok, _ = await executor.execute("test_rls_comp_value_copy", 100 + 9)
    assert ok

    # 直接通过Comp读取
    RLSComp = hetu.data.ComponentDefines().get_component("pytest", "RLSComp")
    RLSCompCopy = RLSComp.duplicate("pytest", "copy1")
    copied_tbl = tbl_mgr.get_table(RLSCompCopy)
    async with copied_tbl.session() as session:
        repo = session.using(RLSCompCopy)
        row = await repo.get(owner=1001)
        assert row.value == 100 + 9


async def test_execute_system_call_lock(mod_test_app, executor: EndpointExecutor):
    ok, _ = await executor.execute("login", 1101)
    assert ok
    ok, _ = await executor.execute("add_rls_comp_value", 1)
    assert ok
    ok, _ = await executor.execute("add_rls_comp_value", 1)
    assert ok

    # 测试带uuid的call应该只执行1次
    systems = executor.context.systems
    await systems.call("add_rls_comp_value", 2, uuid="uuid1")
    await systems.call("add_rls_comp_value", 3, uuid="uuid1")

    # 去数据库读取内容看是否正确
    ok, _ = await executor.execute("test_rls_comp_value", 100 + 4)
    assert ok


async def test_call_lock_uuid_length(mod_test_app, executor: EndpointExecutor):
    """
    uuid 存在定宽的 SystemLock.uuid 里，放不下的存进去会被截断，之后拿原值查不到这把锁，同一个
    uuid 会再执行一遍。所以超过列宽的在入口就报 ValueError、不执行 System；`str(uuid4())`
    （36 个字符）和正好放满的照常去重
    """
    import uuid as uuidlib

    from hetu.system.lock import SystemLock

    ok, _ = await executor.execute("login", 1102)
    assert ok
    systems = executor.context.systems
    max_len = SystemLock.str_max_len("uuid")
    for i, uuid in enumerate((str(uuidlib.uuid4()), "u" * max_len)):
        assert await systems.call("add_rls_comp_value", 1, uuid=uuid) == 100 + i + 1
        assert await systems.call("add_rls_comp_value", 1, uuid=uuid) is None
    with pytest.raises(ValueError, match="uuid"):
        await systems.call("add_rls_comp_value", 10, uuid="u" * (max_len + 1))
    ok, _ = await executor.execute("test_rls_comp_value", 100 + 2)
    assert ok


async def test_clean_expired_call_locks(monkeypatch, mod_test_app, tbl_mgr, executor):
    time_time = time.time

    # 测试lock数据过期清理是否正常

    await executor.execute("login", 1020)
    systems = executor.context.systems
    await systems.call("add_rls_comp_value", 2, uuid="test_uuid")
    from hetu.system.lock import SystemLock

    # call lock每次会按system名复制一份ExecutionLock表
    ExecutionLock_for_system = SystemLock.duplicate("pytest", "add_rls_comp_value")
    lock_tbl = tbl_mgr.get_table(ExecutionLock_for_system)
    assert lock_tbl

    from hetu.system.lock import clean_expired_call_locks

    # 未清理
    await clean_expired_call_locks(tbl_mgr)
    rows = await lock_tbl.servant_range(
        "called", left=0, right=time_time(), limit=1, row_format=RowFormat.RAW
    )
    assert len(rows) == 1

    # 清理
    import datetime

    monkeypatch.setattr(
        time, "time", lambda: time_time() + datetime.timedelta(days=8).total_seconds()
    )
    await clean_expired_call_locks(tbl_mgr)
    rows = await lock_tbl.servant_range(
        "called", left=0, right=0xFFFFFFFF, limit=1, row_format=RowFormat.RAW
    )
    assert len(rows) == 0


def _stuck_on(monkeypatch, row_ids) -> None:
    """让每次提交都抛 InconsistentRangeRead（id 依次取自 row_ids），create_row 执行到
    row_ids 用完为止"""
    from hetu.data.backend import InconsistentRangeRead
    from hetu.data.backend.session import Session
    from hetu.system import SystemClusters

    ids = iter(row_ids)

    async def commit(self):
        raise InconsistentRangeRead("IndexComp1", "owner", next(ids))

    monkeypatch.setattr(Session, "commit", commit)
    system = SystemClusters().get_system("create_row")
    assert system
    monkeypatch.setattr(system, "max_retry", len(row_ids) - 1)


@pytest.mark.parametrize("backend_name", ["sqlite"], indirect=True)
async def test_stuck_index_row_logs_error(
    mod_test_app, tbl_mgr, new_ctx, monkeypatch, caplog
):
    """同一行连续多次 InconsistentRangeRead：多半是索引里残留了与行数据不一致的项（数据
    错误），重试不会自愈。打一条 error 告诉运维怎么修，一次调用只打一次"""
    import random

    from hetu.system.caller import SystemCaller

    row_id = random.randrange(1, 2**62)  # 每次跑换一个 id，不受同一行日志限频的影响
    _stuck_on(monkeypatch, [row_id] * 8)
    caller = SystemCaller("pytest", tbl_mgr, new_ctx())
    with caplog.at_level(logging.ERROR, logger="HeTu"), pytest.raises(RuntimeError):
        await caller.call("create_row", 1, 2, "a")

    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert len(errors) == 1, errors
    assert "IndexComp1.owner" in errors[0] and str(row_id) in errors[0]
    assert "hetu upgrade" in errors[0]


@pytest.mark.parametrize("backend_name", ["sqlite"], indirect=True)
async def test_race_on_different_rows_no_stuck_log(
    mod_test_app, tbl_mgr, new_ctx, monkeypatch, caplog
):
    """每次对不上的是不同的行：正常的竞态，不打 error"""
    import random

    from hetu.system.caller import SystemCaller

    base = random.randrange(1, 2**62)
    _stuck_on(monkeypatch, [base + i for i in range(8)])
    caller = SystemCaller("pytest", tbl_mgr, new_ctx())
    with caplog.at_level(logging.ERROR, logger="HeTu"), pytest.raises(RuntimeError):
        await caller.call("create_row", 1, 2, "a")

    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


def _raced_system(monkeypatch, races: int, max_retry: int | None = None):
    """把 create_row 换成前 races 次撞竞态、之后返回 "done" 的函数；返回已执行次数的列表"""
    from hetu.data.backend import RaceCondition
    from hetu.system import SystemClusters

    system = SystemClusters().get_system("create_row")
    assert system
    attempts = []

    async def race_then_done(_ctx, *_args):
        attempts.append(1)
        if len(attempts) <= races:
            raise RaceCondition("Range changed Fleet.owner（模拟）")
        return "done"

    monkeypatch.setattr(system, "func", race_then_done)
    if max_retry is not None:
        monkeypatch.setattr(system, "max_retry", max_retry)
    return attempts


@pytest.mark.parametrize("backend_name", ["sqlite"], indirect=True)
@pytest.mark.parametrize("max_retry", [0, 2])
async def test_retry_counts_retries_after_first_run(
    mod_test_app, tbl_mgr, new_ctx, monkeypatch, max_retry
):
    """retry=N 是首次执行之外最多再重试 N 次。retry=0 关闭重试：System 照常执行一次，
    而不是一次都不执行就报超过重试次数"""
    from hetu.system.caller import SystemCaller

    caller = SystemCaller("pytest", tbl_mgr, new_ctx())

    attempts = _raced_system(monkeypatch, max_retry, max_retry)
    assert await caller.call("create_row") == "done"
    assert len(attempts) == max_retry + 1

    attempts = _raced_system(monkeypatch, max_retry + 1, max_retry)
    with pytest.raises(RuntimeError):
        await caller.call("create_row")
    assert len(attempts) == max_retry + 1


@pytest.mark.parametrize("backend_name", ["sqlite"], indirect=True)
async def test_retry_budget(mod_test_app, tbl_mgr, new_ctx, monkeypatch):
    """call_ 的 retry_budget：超过这么多秒后再撞竞态就放弃，抛 RetryBudgetExceeded，不再
    重试到 max_retry。预算没用完时照常重试；max_retry 先到则还是普通的 RuntimeError"""
    from hetu.data.backend import RaceCondition
    from hetu.system import SystemClusters
    from hetu.system.caller import RetryBudgetExceeded, SystemCaller

    caller = SystemCaller("pytest", tbl_mgr, new_ctx())
    system = SystemClusters().get_system("create_row")
    assert system

    attempts = _raced_system(monkeypatch, 3)
    with pytest.raises(RetryBudgetExceeded) as exc_info:
        await caller.call_(system, retry_budget=0)
    assert len(attempts) == 1
    assert exc_info.value.race_count == 1
    assert isinstance(exc_info.value.__cause__, RaceCondition)

    attempts = _raced_system(monkeypatch, 2)
    assert await caller.call_(system, retry_budget=60) == "done"
    assert len(attempts) == 3

    attempts = _raced_system(monkeypatch, 3, max_retry=1)
    with pytest.raises(RuntimeError) as exc_info:
        await caller.call_(system, retry_budget=60)
    assert len(attempts) == 2
    assert not isinstance(exc_info.value, RetryBudgetExceeded)


async def test_stats_count_system_calls(
    mod_test_app, tbl_mgr, executor: EndpointExecutor, new_ctx
):
    """周期统计按一次调用记（冲突重试算在同一次里），冲突数与失败分开数"""
    import asyncio

    from hetu.common.stats import STATS
    from hetu.system.caller import SystemCaller

    direct_caller = SystemCaller("pytest", tbl_mgr, new_ctx())
    STATS.drain()
    await asyncio.gather(
        executor.execute("race_upsert", 0.4), direct_caller.call("race_upsert", 0.1)
    )
    calls, seconds, longest, races, fails = STATS.sys["race_upsert"]
    assert (calls, races, fails) == (2, 1, 0)
    assert longest >= 0.4 and seconds >= longest + 0.1

    ok, _ = await executor.execute("login", 1235)
    assert ok
    ok, _ = await executor.execute("crashing_system")
    assert not ok
    assert STATS.sys["crashing_system"][0] == 1
    assert STATS.sys["crashing_system"][4] == 1
