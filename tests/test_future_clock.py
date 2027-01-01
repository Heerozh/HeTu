"""未来调用换钟（`set_future_clock`）与快进用的两个函数（`drain_future_calls`、
`next_one_shot_call`）。测试服快进时间靠它们，设计见
docs/superpowers/specs/2027-01-01-future-call-clock-design.md。"""

import asyncio
import contextlib
import time
from types import SimpleNamespace

import pytest

from hetu.common.snowflake_id import SnowflakeID
from hetu.system import future

SnowflakeID().init(1, 0)

# 离墙钟很远：哪里还在用墙钟一眼看得出来
FAR = 3_000_000_000.0


@pytest.fixture
def clock():
    """换上一个手拨的钟；用完还原成墙钟"""
    state = SimpleNamespace(t=FAR, paused=False)
    future.set_future_clock(lambda: state.t, paused=lambda: state.paused)
    yield state
    future.set_future_clock()


@pytest.fixture
def fc_tbl(test_app, tbl_mgr):
    return tbl_mgr.get_table(future.FutureCalls.duplicate("pytest", "copy1"))


async def _insert(tbl, ctx, at, *, value=1, timeout=10, recurring=False):
    """插一条 at 时刻的 add_rls_comp_value(value)，返回插入的行"""
    async with tbl.session() as session:
        row = future._build_future_row(
            ctx,
            at,
            "add_rls_comp_value",
            (value,),
            timeout=timeout,
            recurring=recurring,
        )
        await session.using(tbl.comp_cls).insert(row)
    await tbl.backend.wait_for_synced()
    return row


async def _row(tbl, row_id):
    async with tbl.session() as session:
        return await session.using(tbl.comp_cls).get(id=row_id)


async def _value(tbl_mgr, test_app) -> int:
    """未来调用以 caller=0 执行 add_rls_comp_value：累加在 owner=0 那行（默认 100）"""
    tbl = tbl_mgr.get_table(test_app.RLSComp)
    async with tbl.session() as session:
        row = await session.using(test_app.RLSComp).get(owner=0)
    return 100 if row is None else int(row.value)


async def _run_task(tbl_mgr, seconds: float) -> None:
    """跑后台循环 future_call_task 这么久"""
    runtime = SimpleNamespace(
        table_managers={"server1": tbl_mgr}, config={"NAMESPACE": "pytest"}
    )
    task = asyncio.create_task(future.future_call_task(runtime))
    await asyncio.sleep(seconds)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


async def test_due_and_lease_follow_the_clock(clock, test_app, fc_tbl, new_ctx):
    """相对时刻、到期判断、取出时写的租约都按换上的钟；created 仍是墙钟"""
    before = time.time()
    row = await _insert(fc_tbl, new_ctx(), -60)
    assert float(row.scheduled) == FAR + 60
    assert before <= float(row.created) <= time.time()

    clock.t = FAR + 59
    assert await future.pop_upcoming_call(fc_tbl) is None
    clock.t = FAR + 60
    call = await future.pop_upcoming_call(fc_tbl)
    assert call is not None and call.id == row.id
    assert float(call.scheduled) == FAR + 70 and float(call.last_run) == FAR + 60


async def test_gave_up_call_comes_back_on_the_clock(clock, test_app, fc_tbl, new_ctx):
    """一直撞事务、放弃这一轮的调用：重投时刻也按换上的钟"""
    await _insert(fc_tbl, new_ctx(), FAR, timeout=60)
    call = await future.pop_upcoming_call(fc_tbl)
    assert call is not None and float(call.scheduled) == FAR + 60
    clock.t = FAR + 2
    await future._retry_call_soon(call, fc_tbl)
    row = await _row(fc_tbl, call.id)
    assert row is not None
    assert float(row.scheduled) == FAR + 2 + future.RETRY_COOLDOWN


async def test_target_system_sees_the_clock(clock, test_app, tbl_mgr, executor):
    """目标 System 里读到的 ctx.timestamp 是换上的钟"""
    ok, _fid = await executor.execute("record_ctx_timestamp_future")
    assert ok
    test_app.CTX_TIMESTAMPS.clear()
    clock.t = FAR + 5
    assert await future.drain_future_calls(executor.context.systems) == 1
    assert test_app.CTX_TIMESTAMPS == [FAR + 5]


async def test_drain_runs_everything_due(clock, test_app, tbl_mgr, fc_tbl, executor):
    """drain 执行完所有表里到期的（不看 paused），没到期的留着；循环调用一次拨钟只跑一遍"""
    systems = executor.context.systems
    main = tbl_mgr.get_table(future.FutureCalls)
    ctx = executor.context
    for i in range(3):
        await _insert(fc_tbl, ctx, FAR + i)
    await _insert(main, ctx, FAR + 1)
    loop = await _insert(fc_tbl, ctx, FAR + 2, timeout=5, recurring=True)
    later = await _insert(fc_tbl, ctx, FAR + 500)

    clock.paused = True
    clock.t = FAR + 100
    assert await future.drain_future_calls(systems) == 5
    assert await _value(tbl_mgr, test_app) == 105
    assert await future.drain_future_calls(systems) == 0
    row = await _row(fc_tbl, loop.id)
    assert row is not None and float(row.scheduled) == FAR + 105
    assert await _row(fc_tbl, later.id) is not None

    clock.t = FAR + 500
    await fc_tbl.backend.wait_for_synced()
    assert await future.drain_future_calls(systems) == 2


async def test_drain_leaves_the_callers_context_alone(
    clock, test_app, fc_tbl, executor
):
    """drain 另建执行器：调用方（正在跑的 Endpoint）的 ctx 不被改成内部服务身份"""
    ctx = executor.context
    ctx.timestamp = 123.0
    systems = ctx.systems
    await _insert(fc_tbl, ctx, FAR)
    assert await future.drain_future_calls(systems) == 1
    assert ctx.timestamp == 123.0 and ctx.systems is systems


async def test_next_one_shot_skips_recurring(
    clock, test_app, tbl_mgr, fc_tbl, executor
):
    """只报一次性的、horizon 之内的；各表里取最早的"""
    systems = executor.context.systems
    ctx = executor.context
    assert await future.next_one_shot_call(systems, FAR + 1000) is None
    await _insert(fc_tbl, ctx, FAR + 1, recurring=True)
    await _insert(fc_tbl, ctx, FAR + 300)
    await _insert(tbl_mgr.get_table(future.FutureCalls), ctx, FAR + 200)
    assert await future.next_one_shot_call(systems, FAR + 199) is None
    assert await future.next_one_shot_call(systems, FAR + 250) == FAR + 200
    assert await future.next_one_shot_call(systems, FAR + 1000) == FAR + 200


@pytest.mark.timeout(30)
async def test_background_task_stops_while_paused(
    clock, test_app, tbl_mgr, fc_tbl, new_ctx
):
    """paused 为真时后台循环一条都不取；放开之后照常执行"""
    await _insert(fc_tbl, new_ctx(), FAR)
    clock.paused = True
    await _run_task(tbl_mgr, 1.5)
    assert await _value(tbl_mgr, test_app) == 100
    clock.paused = False
    await _run_task(tbl_mgr, 2.0)
    assert await _value(tbl_mgr, test_app) == 101


async def test_pause_takes_effect_between_calls(
    clock, test_app, tbl_mgr, fc_tbl, executor
):
    """正在连着执行一张表的积压时暂停：手上这条跑完就停，不把剩下的也取走"""
    for i in range(3):
        await _insert(fc_tbl, executor.context, FAR + i)
    clock.t = FAR + 10
    asked = []

    def paused() -> bool:  # 开头问一次、每取一条之前问一次：放行第一条
        asked.append(1)
        return len(asked) > 2

    callers = {"server1": executor.context.systems}
    assert await future.run_due_calls([fc_tbl], callers, paused) == future.PAUSED_POLL
    assert await _value_any(tbl_mgr, test_app) == 101


async def _value_any(tbl_mgr, test_app) -> int:
    """这条用例用连接自己的执行器跑，owner 不一定是 0：整张表只有一行，直接取"""
    tbl = tbl_mgr.get_table(test_app.RLSComp)
    async with tbl.session() as session:
        rows = await session.using(test_app.RLSComp).range("owner", -9, 1 << 40)
    return 100 if not len(rows) else int(rows[0].value)


async def test_reset_restores_the_wall_clock():
    future.set_future_clock(lambda: 1.0)
    assert future.future_now() == 1.0
    future.set_future_clock()
    assert abs(future.future_now() - time.time()) < 1.0
