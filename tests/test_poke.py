"""
hetu.poke（写信号行）的单元测试。端到端（连接收到通知、跑 on_poke）见 test_poke_ws.py。
设计稿 docs/superpowers/specs/2026-12-08-connection-poke-design.md
"""

import importlib
import sys

import pytest

import hetu
from hetu.common.snowflake_id import SnowflakeID
from hetu.data.backend import RaceCondition
from hetu.data.backend.repo import UpsertContext
from hetu.endpoint.executor import EndpointExecutor
from hetu.endpoint.poke import UserPoke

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


async def test_poke_conflicts_raise_runtime_error(
    monkeypatch, poke_app, tbl_mgr, new_ctx
):
    """
    冲突重试用尽一律抛 RuntimeError，不能是 RaceCondition：戳是在 System 提交之后调用的，RaceCondition 漏到
    SystemCaller 会把已经提交的 System 整个重跑一遍
    """
    monkeypatch.setattr(poke_module, "POKE_ATTEMPTS", 2)

    async def always_race(self):
        raise RaceCondition("forced by test")

    monkeypatch.setattr(UpsertContext, "__aenter__", always_race)
    ctx = new_ctx()
    with pytest.raises(RuntimeError) as exc_info:
        await hetu.poke(ctx, 9)
    assert not isinstance(exc_info.value, RaceCondition)
    assert isinstance(exc_info.value.__cause__, RaceCondition)
