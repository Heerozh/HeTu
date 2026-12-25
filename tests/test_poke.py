"""
hetu.poke（写信号行）、连接一侧的执行器（PokeRunner）与 on_poke 调用（call_poke_system）的单元测试。
端到端（连接收到通知、跑 on_poke）见 test_poke_ws.py。设计稿 docs/superpowers/specs/2026-12-08-connection-poke-design.md
"""

import asyncio
import importlib
import logging
import sys

import pytest
from fixtures.repo_impl import shadow_client, use_client_reads, wrap_session_client

import hetu
from hetu.common.snowflake_id import SnowflakeID
from hetu.data.backend import RaceCondition
from hetu.data.backend.session import Session
from hetu.endpoint import connection
from hetu.endpoint.executor import EndpointExecutor
from hetu.endpoint.poke import UserPoke
from hetu.server.poke import PokeRunner, call_poke_system

# hetu.endpoint 包上的 poke 是导出的函数（同 guard），模块要从 sys.modules 拿
poke_module = importlib.import_module("hetu.endpoint.poke")

SnowflakeID().init(1, 0)


def _load_poke_app():
    """清空各注册表，加载 tests/app_poke.py、建簇（同 fixtures/testapp.py 的 _load_test_app）"""
    hetu.data.ComponentDefines().clear_()
    hetu.endpoint.definer.EndpointDefines()._clear()
    hetu.system.SystemClusters()._clear()
    if "app_poke" in sys.modules:
        app = importlib.reload(sys.modules["app_poke"])
    else:
        import app_poke as app
    hetu.system.SystemClusters().build_clusters("pytest")
    hetu.system.SystemClusters().build_endpoints()
    return app


@pytest.fixture
def poke_app():
    # 每个用例重新加载：本模块还有用 tests/app.py（没有 on_poke）的用例，模块级缓存会被它换掉
    return _load_poke_app()


async def _poke_counts(tbl_mgr, *user_ids) -> dict[int, int]:
    """读 master 上这些用户的信号行：{用户 id: 计数}，没有行的不在里面"""
    table = tbl_mgr.get_table(UserPoke)
    session = table.session()
    session.only_master = True
    counts = {}
    async with session:
        repo = session.using(UserPoke)
        for user_id in user_ids:
            row = await repo.get(id=user_id)
            if row is not None:
                counts[user_id] = int(row.count)
    return counts


async def test_poke_writes_one_row_per_user(poke_app, tbl_mgr, new_ctx):
    """每个用户一行，每戳一次加一；重复的 id 只算一次，0 跳过"""
    ctx = new_ctx()
    await hetu.poke(ctx, 7, 8, 7, 0)
    assert await _poke_counts(tbl_mgr, 0, 7, 8) == {7: 1, 8: 1}

    await hetu.poke(ctx, 7)
    assert await _poke_counts(tbl_mgr, 7, 8) == {7: 2, 8: 1}


async def test_poke_nobody_writes_nothing(poke_app, tbl_mgr, new_ctx):
    ctx = new_ctx()
    await hetu.poke(ctx)
    await hetu.poke(ctx, 0, 0)
    assert await _poke_counts(tbl_mgr, 0) == {}


async def test_poke_inside_transaction_raises(poke_app, tbl_mgr, new_ctx):
    """在事务里戳抛 RuntimeError：System 回滚，信号行不写"""
    ctx = new_ctx()
    with pytest.raises(RuntimeError, match="session_commit"):
        await ctx.systems.call("poke_in_transaction", 9)
    assert await _poke_counts(tbl_mgr, 9) == {}


async def test_poke_after_session_commit(poke_app, tbl_mgr, new_ctx):
    ctx = new_ctx()
    await ctx.systems.call("set_member", 9, 5)
    assert await _poke_counts(tbl_mgr, 9) == {9: 1}


async def test_poke_from_endpoint_after_a_system_call(poke_app, tbl_mgr, new_ctx):
    """Endpoint 里调完 System，ctx.repo 还留着那次的 repo，但事务已经结束：不能误判成在事务里"""
    ctx = new_ctx()
    executor = EndpointExecutor("pytest", tbl_mgr, ctx)
    await executor.initialize("")
    try:
        ok, res = await executor.execute("call_then_poke", 9)
        assert ok, res
        assert ctx.repo, "前提：调完 System 之后 ctx.repo 没有清空"
    finally:
        await executor.terminate()
    assert await _poke_counts(tbl_mgr, 9) == {9: 1}


async def test_poke_without_on_poke_does_nothing(test_app, tbl_mgr, new_ctx):
    """应用没定义 on_poke：没有连接订着，不写"""
    ctx = new_ctx()
    await hetu.poke(ctx, 9)
    assert await _poke_counts(tbl_mgr, 9) == {}


async def test_poke_from_a_future_call(poke_app, tbl_mgr, new_ctx):
    """
    未来调用里戳：未来调用的 ctx 以前没有 systems（一直是 None），poke 一定抛 AttributeError，数据提交了、戳却丢了。
    跑真实的 future_call_task
    """
    import contextlib
    from types import SimpleNamespace

    from hetu.system import future

    ctx = new_ctx()
    await ctx.systems.call("schedule_kick", 9, 3)
    runtime = SimpleNamespace(
        table_managers={"server1": tbl_mgr}, config={"NAMESPACE": "pytest"}
    )
    task = asyncio.create_task(future.future_call_task(runtime))
    try:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 10
        while await _poke_counts(tbl_mgr, 9) != {9: 1}:
            assert loop.time() < deadline, "未来调用里的戳没写出来"
            await asyncio.sleep(0.05)
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


@pytest.mark.parametrize("where", ["body", "commit"])
async def test_poke_gives_up_on_conflicts_with_a_warning(
    monkeypatch, where, poke_app, tbl_mgr, new_ctx
):
    """
    写信号行一直冲突（循环体里、提交时都试）：放弃这次戳、记一条警告，不往外抛——调用方的数据已经提交，不能让它因此
    失败。尤其不能漏出 RaceCondition：SystemCaller 会当成这个 System 的冲突，把已经提交的 System 整个重跑一遍
    """

    attempts: list[int] = []

    async def always_race(*args):
        attempts.append(1)
        raise RaceCondition("forced by test")

    ctx = new_ctx()
    handler = _Records(logging.WARNING)
    hetu_logger = logging.getLogger("HeTu.root")
    hetu_logger.addHandler(handler)
    try:
        with monkeypatch.context() as m:
            m.setattr(poke_module, "POKE_ATTEMPTS", 2)
            if where == "body":
                # 循环体里只有 upsert 那一次读
                use_client_reads(m)
                wrap_session_client(
                    m, lambda client: shadow_client(client, hgetall_many_=always_race)
                )
            else:
                m.setattr(Session, "commit", always_race)
            await hetu.poke(ctx, 9)
    finally:
        hetu_logger.removeHandler(handler)

    assert any(
        r.levelno == logging.WARNING and "[9]" in r.getMessage()
        for r in handler.records
    ), [r.getMessage() for r in handler.records]
    assert len(attempts) == 2  # 试满了 POKE_ATTEMPTS 次才放弃
    assert await _poke_counts(tbl_mgr, 9) == {}


# ============================ 执行器（PokeRunner） ============================

BUDGET = 0.05


@pytest.fixture
def short_budget(monkeypatch):
    """复制延迟预算调小（同 test_ws_serve 的做法：patch replication_budget，别改 UPDATE_FREQUENCY）"""
    monkeypatch.setattr(connection, "replication_budget", lambda: BUDGET)


async def test_runner_merges_a_burst(short_budget):
    """同一时刻连着来的几次戳合并成一次，在一个预算之后才跑"""
    loop = asyncio.get_running_loop()
    runs: list[float] = []

    async def run():
        runs.append(loop.time())

    runner = PokeRunner(run)
    poked_at = loop.time()
    for _ in range(5):
        runner.poked()
    await asyncio.sleep(BUDGET * 4)
    assert len(runs) == 1
    assert runs[0] >= poked_at + BUDGET - 0.005
    runner.close()


async def test_runner_runs_a_budget_after_the_latest_poke(short_budget):
    """隔开的几次戳：每次跑都在它之前最近一次戳的一个预算之后，最后一次戳之后至少跑一次"""
    loop = asyncio.get_running_loop()
    pokes: list[float] = []
    runs: list[float] = []

    async def run():
        runs.append(loop.time())

    runner = PokeRunner(run)
    for _ in range(4):
        pokes.append(loop.time())
        runner.poked()
        await asyncio.sleep(BUDGET / 3)
    await asyncio.sleep(BUDGET * 4)
    assert 1 <= len(runs) <= len(pokes)
    for ran in runs:
        latest = max(p for p in pokes if p <= ran)
        assert ran >= latest + BUDGET - 0.005
    assert runs[-1] >= pokes[-1] + BUDGET - 0.005
    runner.close()


async def test_runner_runs_again_for_a_poke_during_the_run(short_budget):
    """跑的期间来的戳：跑完之后再跑一次"""
    started = asyncio.Event()
    release = asyncio.Event()
    runs = 0

    async def run():
        nonlocal runs
        runs += 1
        started.set()
        if runs == 1:
            await release.wait()

    runner = PokeRunner(run)
    runner.poked()
    await asyncio.wait_for(started.wait(), 5)
    runner.poked()
    release.set()
    await asyncio.sleep(BUDGET * 4)
    assert runs == 2
    runner.close()


async def test_runner_close_cancels_and_ignores_later_pokes(short_budget):
    started = asyncio.Event()
    runs = 0

    async def run():
        nonlocal runs
        runs += 1
        started.set()
        await asyncio.sleep(10)

    runner = PokeRunner(run)
    runner.poked()
    await asyncio.wait_for(started.wait(), 5)
    task = runner.close()
    assert task is not None
    await asyncio.wait([task])
    assert task.cancelled()

    runner.poked()
    await asyncio.sleep(BUDGET * 3)
    assert runs == 1
    assert runner.close() is None


async def test_runner_close_while_waiting_never_runs(short_budget):
    runs = 0

    async def run():
        nonlocal runs
        runs += 1

    runner = PokeRunner(run)
    runner.poked()
    task = runner.close()
    assert task is not None
    await asyncio.wait([task])
    await asyncio.sleep(BUDGET * 3)
    assert runs == 0


async def test_runner_survives_a_failing_run(short_budget):
    """run 抛出的异常记日志，之后的戳照常跑"""
    runs = 0

    async def run():
        nonlocal runs
        runs += 1
        raise RuntimeError("boom for test")

    runner = PokeRunner(run)
    runner.poked()
    await asyncio.sleep(BUDGET * 3)
    runner.poked()
    await asyncio.sleep(BUDGET * 3)
    assert runs == 2
    runner.close()


# ============================ 跑 on_poke（call_poke_system） ============================


class _Records(logging.Handler):
    """直接挂在 HeTu.root 上收日志：起服类测试会把它的 propagate 关掉，caplog 收不到"""

    def __init__(self, level=logging.ERROR):
        super().__init__(level)
        self.records: list[logging.LogRecord] = []

    def emit(self, record):
        self.records.append(record)


async def _set_member(tbl_mgr, new_ctx, user_id, legion, mode=0):
    """改归属（不戳），等副本同步：on_poke 读的是副本"""
    await new_ctx().systems.call("set_member", user_id, legion, mode, 0.0, False)
    member = tbl_mgr.get_table(sys.modules["app_poke"].PokeMember)
    await member.backend.wait_for_synced()


async def _record(tbl_mgr, user_id):
    """读 master 上 on_poke 记的那一笔，没有为 None"""
    table = tbl_mgr.get_table(sys.modules["app_poke"].PokeRecord)
    session = table.session()
    session.only_master = True
    async with session:
        return await session.using(table.comp_cls).get(owner=user_id)


def _connection_ctx(new_ctx, user_id):
    ctx = new_ctx()
    ctx.caller = user_id
    ctx.connection_id = 4242
    ctx.user_data = {"tag": "conn-a", "legion": 5}
    return ctx


async def test_call_poke_system_runs_as_the_connection(poke_app, tbl_mgr, new_ctx):
    """以连接的身份跑；user_data 是同一个 dict，就地改立即可见；连接 ctx 上在跑的 RPC 的 repo 不受影响"""
    await _set_member(tbl_mgr, new_ctx, 7, 9)
    ctx = _connection_ctx(new_ctx, 7)
    user_data = ctx.user_data
    in_flight = {"rpc": object()}
    ctx.repo = in_flight  # type: ignore[assignment]  # 假装连接上正有一个 RPC 的事务开着

    await call_poke_system("pytest", tbl_mgr, ctx)

    assert ctx.user_data is user_data
    assert user_data["legion"] == 9
    assert ctx.repo is in_flight
    rec = await _record(tbl_mgr, 7)
    assert rec is not None
    assert (int(rec.count), int(rec.connection_id), str(rec.tag)) == (1, 4242, "conn-a")


async def test_call_poke_system_writes_back_replaced_state(poke_app, tbl_mgr, new_ctx):
    """on_poke 把 user_data 整个换掉、改了 group：写回连接的 ctx"""
    await _set_member(tbl_mgr, new_ctx, 7, 9, mode=3)
    ctx = _connection_ctx(new_ctx, 7)
    old = ctx.user_data

    await call_poke_system("pytest", tbl_mgr, ctx)

    assert ctx.user_data is not old
    assert ctx.user_data == {"tag": "conn-a", "legion": 9, "replaced": True}
    assert ctx.group == "poked"


async def test_call_poke_system_logs_errors(poke_app, tbl_mgr, new_ctx):
    """on_poke 抛错只记日志，不往外抛"""
    await _set_member(tbl_mgr, new_ctx, 7, 9, mode=1)
    ctx = _connection_ctx(new_ctx, 7)
    handler = _Records()
    hetu_logger = logging.getLogger("HeTu.root")
    hetu_logger.addHandler(handler)
    try:
        await call_poke_system("pytest", tbl_mgr, ctx)
    finally:
        hetu_logger.removeHandler(handler)

    assert any("on_poke" in r.getMessage() for r in handler.records)
    assert ctx.user_data["legion"] == 5
    assert await _record(tbl_mgr, 7) is None
