import asyncio
import time

import pytest
from fixtures.repo_impl import shadow_client, use_client_reads, wrap_session_client

from hetu.common.snowflake_id import SnowflakeID
from hetu.data.backend.redis_model import RedisModelClient
from hetu.endpoint import connection
from hetu.endpoint.executor import EndpointExecutor

SnowflakeID().init(1, 0)


async def test_connect_kick(mod_test_app, tbl_mgr, new_ctx):
    # 先登录2个连接
    executor1 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor1.initialize("")
    await executor1.execute("login", 1)

    executor2 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor2.initialize("")
    await executor2.execute("login", 2)

    ok, _ = await executor1.execute("add_rls_comp_value", 1)
    assert ok
    ok, _ = await executor2.execute("add_rls_comp_value", 10)
    assert ok

    # 测试重复登录踢出已登录用户
    executor1_replaced = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor1_replaced.initialize("")
    await executor1_replaced.execute("login", 1)

    # 测试运行第一个连接的system，然后看是否失败
    assert not executor1.kicked
    ok, _ = await executor1.execute("test_rls_comp_value", 101)
    assert not ok
    # 失败原因是被顶号：websocket 层据此带 close 码断开
    assert executor1.kicked
    # 这个的值应该是之前executor1的
    ok, _ = await executor1_replaced.execute("test_rls_comp_value", 101)
    assert ok
    assert not executor1_replaced.kicked

    # 结束连接
    await executor1.terminate()
    await executor2.terminate()
    await executor1_replaced.terminate()


async def test_connect_not_kick(mod_test_app, tbl_mgr, new_ctx):
    # 初始化第一个连接
    executor1 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor1.initialize("")
    await executor1.execute("login", 1)
    ok, _ = await executor1.execute("add_rls_comp_value", 2)
    assert ok
    ok, _ = await executor1.execute("test_rls_comp_value", 102)
    assert ok

    # 不强制踢出是否生效
    executor1_not_replace = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor1_not_replace.initialize("")
    # 默认为0, 要设为高值防止下面依旧强制踢出。注意目前t是按连接方ctx的imeout值来判断的，此值
    connection.ENDPOINT_CALL_IDLE_TIMEOUT = 2
    ok, app_login_rsp = await executor1_not_replace.execute("login", 1, False)
    assert app_login_rsp and type(app_login_rsp.message) is dict
    assert app_login_rsp.message["id"] == 0  # app中定义的返回值
    ok, _ = await executor1.execute("test_rls_comp_value", 102)
    assert ok

    # 结束连接
    await executor1.terminate()
    await executor1_not_replace.terminate()


async def test_connect_kick_timeout(monkeypatch, mod_test_app, tbl_mgr, new_ctx):
    time_time = time.time

    # 初始化第一个连接
    executor1 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor1.initialize("")
    await executor1.execute("login", 1)
    ok, _ = await executor1.execute("add_rls_comp_value", 3)
    assert ok
    ok, _ = await executor1.execute("test_rls_comp_value", 103)
    assert ok

    # 测试last active超时是否踢出用户
    # 不强制踢出，但是timeout应该生效
    executor1_timeout_replaced = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    monkeypatch.setattr(
        time, "time", lambda: time_time() + connection.ENDPOINT_CALL_IDLE_TIMEOUT
    )
    await executor1_timeout_replaced.initialize("")
    ok, app_login_rsp = await executor1_timeout_replaced.execute("login", 1, False)
    assert app_login_rsp and type(app_login_rsp.message) is dict
    assert app_login_rsp.message["id"] == 1  # app中定义的返回值

    # 上一次kick的连接应该失效
    ok, _ = await executor1.execute("test_rls_comp_value", 103)
    assert not ok

    # 新的应该有效
    ok, _ = await executor1_timeout_replaced.execute("add_rls_comp_value", -2)
    assert ok
    ok, _ = await executor1_timeout_replaced.execute("test_rls_comp_value", 101)
    assert ok

    # 结束连接
    await executor1.terminate()
    await executor1_timeout_replaced.terminate()


def _patch_reads(stack, backend, conn_id: int):
    """把 backend 所有 servant / master 的 get 包上计数，只数读 Connection 表 conn_id 那行的
    次数（事务内别的读也走同一批 client，不能混进来），返回 (servant_reads, master_reads)"""
    from unittest.mock import patch

    def count(mocks):
        return sum(
            1
            for m in mocks
            for c in m.call_args_list
            if c.args[0].comp_cls is connection.Connection and int(c.args[1]) == conn_id
        )

    servant_mocks = [
        stack.enter_context(patch.object(c, "get", wraps=c.get))
        for c in backend._servants
    ]
    master_mock = stack.enter_context(
        patch.object(backend.master, "get", wraps=backend.master.get)
    )
    return (lambda: count(servant_mocks), lambda: count([master_mock]))


async def test_alive_checker_default_checks_every_call(mod_test_app, tbl_mgr, new_ctx):
    """没接通知的裸 executor：登录用户每次调用都读一次 Connection 行（原行为，回归护栏）"""
    from contextlib import ExitStack

    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("")
    await executor.execute("login", 1)
    backend = executor.alive_checker.conn_tbl.backend
    with ExitStack() as stack:
        servant_reads, _ = _patch_reads(stack, backend, executor.context.connection_id)
        for i in range(3):
            ok, _ = await executor.execute("add_rls_comp_value", i)
            assert ok
        assert servant_reads() == 3
    await executor.terminate()


async def test_alive_checker_notify_mode(monkeypatch, mod_test_app, tbl_mgr, new_ctx):
    """通知模式：只在脏标记（收到本连接 Connection 行变更通知）时才读；被顶号后仍能检出"""
    from contextlib import ExitStack

    monkeypatch.setattr(connection, "CONNECTION_ALIVE_RECHECK_INTERVAL", 3600)
    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("")
    on_change = executor.alive_checker.enable_notify_mode()
    await executor.execute("login", 1)
    backend = executor.alive_checker.conn_tbl.backend
    with ExitStack() as stack:
        servant_reads, _ = _patch_reads(stack, backend, executor.context.connection_id)
        for i in range(3):
            ok, _ = await executor.execute("add_rls_comp_value", i)
            assert ok
        assert servant_reads() == 1  # 只有登录后首个调用核了一次
        on_change()
        ok, _ = await executor.execute("add_rls_comp_value", 9)
        assert ok
        assert servant_reads() == 2

        # 被另一个连接顶号 → 通知置脏 → 下次调用检出
        executor2 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
        await executor2.initialize("")
        await executor2.execute("login", 1)
        await backend.wait_for_synced()
        on_change()
        ok, _ = await executor.execute("add_rls_comp_value", 10)
        assert not ok
        assert servant_reads() == 3
    await executor2.terminate()
    await executor.terminate()


async def test_alive_checker_fallback_interval(
    monkeypatch, mod_test_app, tbl_mgr, new_ctx
):
    """通知模式的兜底间隔：0 = 每次都读；超过间隔未读则读一次"""
    from contextlib import ExitStack

    time_time = time.time
    monkeypatch.setattr(connection, "CONNECTION_ALIVE_RECHECK_INTERVAL", 0)
    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("")
    executor.alive_checker.enable_notify_mode()
    await executor.execute("login", 1)
    backend = executor.alive_checker.conn_tbl.backend
    with ExitStack() as stack:
        servant_reads, _ = _patch_reads(stack, backend, executor.context.connection_id)
        for i in range(3):
            await executor.execute("add_rls_comp_value", i)
        assert servant_reads() == 3

        monkeypatch.setattr(connection, "CONNECTION_ALIVE_RECHECK_INTERVAL", 3600)
        await executor.execute("add_rls_comp_value", 4)
        assert servant_reads() == 3  # 间隔内不读
        monkeypatch.setattr(time, "time", lambda: time_time() + 4000)
        await executor.execute("add_rls_comp_value", 5)
        assert servant_reads() == 4  # 超过间隔读一次
    await executor.terminate()


async def test_on_elevated_hook_fires_once_per_login(mod_test_app, tbl_mgr, new_ctx):
    """execute() 里登录成功（caller 0 → user_id）时在返回前 await 一次 on_elevated；
    其他调用、重复登录（elevate 拒绝）都不触发"""
    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("")
    elevated: list[int] = []

    async def on_elevated(user_id: int):
        elevated.append(user_id)

    executor.on_elevated = on_elevated
    ok, _ = await executor.execute("add_rls_comp_value", 1)  # 未登录也能调的 endpoint
    assert elevated == []
    ok, _ = await executor.execute("login", 7)
    assert ok
    assert elevated == [7]
    ok, _ = await executor.execute("add_rls_comp_value", 2)
    assert ok
    ok, _ = await executor.execute("login", 8)  # 已提权，elevate 返回 False
    assert elevated == [7]
    await executor.terminate()


async def test_owner_value_channel_ignores_own_heartbeat(
    mod_test_app, tbl_mgr, new_ctx
):
    """websocket 层订的是 Connection 表 owner==本用户 的索引值频道：本连接自己的心跳
    （direct_set last_active）会通知行频道但碰不到它；被别的连接顶号时它一定收到通知"""
    from hetu.data.backend.redis import RedisBackendClient
    from hetu.data.sub import SubscriptionBroker

    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("")
    ok, _ = await executor.execute("login", 1)
    assert ok
    ctx = executor.context
    conn_tbl = executor.alive_checker.conn_tbl
    backend = conn_tbl.backend
    broker = SubscriptionBroker(backend)
    owner_hits: list[int] = []
    row_hits: list[int] = []
    await broker.watch_channel(
        backend.servant.index_value_channel(conn_tbl, "owner", 1),
        lambda: owner_hits.append(1),
    )
    await broker.watch_channel(
        backend.servant.row_channel(conn_tbl, ctx.connection_id),
        lambda: row_hits.append(1),
    )

    async def wait_hits(hits: list[int], count: int):
        async with asyncio.timeout(3):
            while len(hits) < count:
                await asyncio.sleep(0.02)

    # 每次调用都强制写一次心跳
    for i in range(3):
        executor.alive_checker.last_active_cache = 0
        ok, _ = await executor.execute("add_rls_comp_value", i)
        assert ok
    if isinstance(backend.master, RedisBackendClient):
        # Redis 上心跳（direct_set）的 HSET 顺带触发行频道的 keyspace 通知（契约不保证，
        # SQLite 不发）：它不能把 owner 值频道也叫醒
        await wait_hits(row_hits, 3)
    await asyncio.sleep(0.3)
    assert owner_hits == [], "心跳不该触发 owner 索引值频道"

    # 被顶号：owner 从 1 改成 0
    executor2 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor2.initialize("")
    ok, _ = await executor2.execute("login", 1)
    assert ok
    await wait_hits(owner_hits, 1)
    assert await executor.alive_checker.kicked(ctx) is True

    await broker.close()
    await executor2.terminate()
    await executor.terminate()


async def test_alive_checker_kicked_reads_replica(mod_test_app, tbl_mgr, new_ctx):
    """kicked()：读一次副本判断是否被顶号，不读 master（代理部署下发给 master 的读也可能落到副本，靠不住），
    不开 Session、不写 last_active"""
    from contextlib import ExitStack
    from unittest.mock import patch

    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("")
    ctx = executor.context
    checker = executor.alive_checker
    backend = checker.conn_tbl.backend

    # 未登录：直接 False，不读库
    with ExitStack() as stack:
        servant_reads, master_reads = _patch_reads(stack, backend, ctx.connection_id)
        assert await checker.kicked(ctx) is False
        assert servant_reads() == 0 and master_reads() == 0

    await executor.execute("login", 1)

    def guarded():
        # kicked() 本身不开 Session、不写 last_active，只读副本
        return (
            patch.object(backend, "session", wraps=backend.session),
            patch.object(checker.conn_tbl.backend.master, "direct_set"),
        )

    with ExitStack() as stack:
        m_session, m_direct = (stack.enter_context(p) for p in guarded())
        servant_reads, master_reads = _patch_reads(stack, backend, ctx.connection_id)
        assert await checker.kicked(ctx) is False
        assert servant_reads() == 1 and master_reads() == 0
        m_session.assert_not_called()
        m_direct.assert_not_called()

    executor2 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor2.initialize("")
    await executor2.execute("login", 1)  # 顶号（这里会开事务，放在守卫之外）
    await backend.wait_for_synced()  # 让副本读到顶号的标记

    with ExitStack() as stack:
        m_session, m_direct = (stack.enter_context(p) for p in guarded())
        servant_reads, master_reads = _patch_reads(stack, backend, ctx.connection_id)
        assert await checker.kicked(ctx) is True
        assert servant_reads() == 1 and master_reads() == 0
        m_session.assert_not_called()
        m_direct.assert_not_called()
    await executor2.terminate()
    await executor.terminate()


def _lag_connection_reads(monkeypatch, conn_id: int, misses: int) -> list[int]:
    """
    模拟副本滞后：事务里取 Connection 表 conn_id 那一行时，前 misses 次读不到（副本还没同步到），之后照常读。
    返回的列表每取一次记一个。只管事务里的读，调用前的顶号核查（servant_get）照常
    """
    use_client_reads(monkeypatch)
    state = {"misses": misses}
    reads: list[int] = []

    def lagging(client: RedisModelClient) -> RedisModelClient:
        fetch = client.hgetall_many_

        async def hgetall_many_(ref, row_ids):
            if ref.comp_cls is connection.Connection and list(row_ids) == [conn_id]:
                reads.append(1)
                if state["misses"] > 0:
                    state["misses"] -= 1
                    return [{}]
            return await fetch(ref, row_ids)

        return shadow_client(client, hgetall_many_=hgetall_many_)

    wrap_session_client(monkeypatch, lagging)
    return reads


async def test_del_connection_retries_until_row_visible(
    monkeypatch, mod_test_app, tbl_mgr, new_ctx
):
    """拆连接删行：副本上还读不到这一行（刚插入、还没同步到）时按复制延迟预算退避重试，读到了就删掉
    （设计稿 2026-11-29-lazy-connection-row §3.4）"""
    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("")
    ok, _ = await executor.execute("login", 91)  # 登录时才插入本连接的行
    assert ok
    conn_id = executor.context.connection_id
    table = tbl_mgr.get_table(connection.Connection)
    assert table is not None
    await table.backend.wait_for_synced()  # 桩之外的读要读得到
    monkeypatch.setattr(connection, "replication_budget", lambda: 0.001)
    reads = _lag_connection_reads(monkeypatch, conn_id, misses=2)
    await connection.del_connection(tbl_mgr, conn_id)
    assert len(reads) == 3
    assert await table.backend.master.get(table, conn_id) is None


async def test_del_connection_gives_up_after_retry_window(
    monkeypatch, caplog, mod_test_app, tbl_mgr
):
    """哪里都读不到这一行：重试窗口过了就算了，不抛异常；这一行应该在（expected）时记一条警告，说明漏了"""
    import logging

    caplog.set_level(logging.WARNING, logger="HeTu.root")
    missing_id = 9_999_000_001
    monkeypatch.setattr(connection, "replication_budget", lambda: 0.001)
    reads = _lag_connection_reads(monkeypatch, missing_id, misses=0)
    await connection.del_connection(tbl_mgr, missing_id)
    assert len(reads) == 5
    assert any(str(missing_id) in r.getMessage() for r in caplog.records)

    caplog.clear()
    await connection.del_connection(tbl_mgr, missing_id, expected=False)
    assert len(reads) == 10
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


async def test_del_connection_gives_up_when_every_commit_races(
    monkeypatch, mod_test_app, tbl_mgr, new_ctx
):
    """删行的每次提交都冲突（重试器最后一次把 RaceCondition 包成 RuntimeError）：过了窗口就算了，不往外抛"""
    from hetu.data.backend import RaceCondition
    from hetu.data.backend.session import Session

    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("")
    assert (await executor.execute("login", 92))[0]
    conn_id = executor.context.connection_id
    table = tbl_mgr.get_table(connection.Connection)
    assert table is not None
    await table.backend.wait_for_synced()
    monkeypatch.setattr(connection, "replication_budget", lambda: 0.001)

    async def always_race(self):
        raise RaceCondition("lost the race")

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(Session, "commit", always_race)
        await connection.del_connection(tbl_mgr, conn_id)  # 不抛异常
    assert await table.backend.master.get(table, conn_id) is not None
    await connection.del_connection(tbl_mgr, conn_id)
    assert await table.backend.master.get(table, conn_id) is None


async def test_first_login_does_not_read_own_row_by_id(
    monkeypatch, mod_test_app, tbl_mgr, new_ctx
):
    """第一次登录不多读：只有之前某次登录可能已经提交（行的状态不是"没有"）时，才先按 id 读一次本连接的行"""
    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("")
    conn_id = executor.context.connection_id
    reads = _lag_connection_reads(monkeypatch, conn_id, misses=0)
    assert (await executor.execute("login", 93))[0]
    assert reads == []
    table = executor.alive_checker.conn_tbl
    async with table.session() as session:  # 对照：事务里按 id 读一次，数得到
        await session.using(connection.Connection).get(id=conn_id)
    assert reads == [1]
    monkeypatch.undo()
    await executor.terminate()


def test_context_internal_fields_stay_out_of_the_constructor():
    """ctx 上引擎内部用的字段不进构造参数（docs/api 由构造签名生成），新建时都是初始值"""
    import dataclasses

    from hetu.endpoint.context import Context

    # 不用 inspect.signature：它要对注解求值，而 SystemCaller 只在类型检查时才导入
    init_of = {f.name: f.init for f in dataclasses.fields(Context)}
    for name in ("connected_at_", "connection_row_", "stale_row_versions_"):
        assert init_of[name] is False
    ctx = Context(
        caller=0,
        connection_id=0,
        address="",
        group="",
        user_data={},
        timestamp=0,
        request=None,
        systems=None,  # type: ignore[arg-type]
    )
    assert ctx.connected_at_ == 0.0
    assert ctx.connection_row_ is connection.ConnectionRow.NONE
    assert ctx.stale_row_versions_ == set()


async def test_confirmed_kick_is_remembered(mod_test_app, tbl_mgr, new_ctx):
    """看到过一次被顶号就记下来：之后的核查（kicked()、调用前的 is_illegal）都按被顶号处理，不再读。
    经代理的下一次读可能落到更旧的副本，又读到 owner 是自己（设计稿 2026-11-29-lazy-connection-row §3.3）"""
    from contextlib import ExitStack

    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("")
    ctx = executor.context
    checker = executor.alive_checker
    await executor.execute("login", 1)
    executor2 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor2.initialize("")
    await executor2.execute("login", 1)  # 顶号
    assert await checker.kicked(ctx) is True

    with ExitStack() as stack:
        servant_reads, master_reads = _patch_reads(
            stack, checker.conn_tbl.backend, ctx.connection_id
        )
        assert await checker.kicked(ctx) is True
        assert await checker.is_illegal(ctx, "test") is True
        assert servant_reads() == 0 and master_reads() == 0
    await executor2.terminate()
    await executor.terminate()


# ==== Connection 行推迟到登录时插入（设计稿 2026-11-29-lazy-connection-row §3.1–3.4）====

# ctx.repo 每次读之前取一次内核的连接池，有的话在上面直接收发，没有的经过后面三个
_REPO_READ_METHODS = ("read_pool_", "zrange_bylex_", "hgetall_many_", "zlexcount_")
_READ_METHODS = ("get", "get_many", "range", "range_index_", *_REPO_READ_METHODS)
_IO_METHODS = (*_READ_METHODS, "commit", "direct_set", "is_synced")


def _mock_io(stack, clients, names=_IO_METHODS) -> list:
    """把这些 client 上读写库的方法都包上计数（照常调原来的），返回 mock 列表"""
    from unittest.mock import patch

    mocks = []
    for client in clients:
        for name in names:
            if hasattr(client, name):
                original = getattr(client, name)
                mocks.append(
                    stack.enter_context(patch.object(client, name, wraps=original))
                )
    return mocks


def _all_clients(backend) -> list:
    return [backend.master, *backend._servants]


async def _row(table, conn_id: int):
    """测试里直接读 master 上的行（测试代码不受"不读 master"的约束）"""
    from hetu.data.backend.base import RowFormat

    return await table.backend.master.get(table, conn_id, RowFormat.STRUCT)


async def test_initialize_and_anonymous_calls_touch_no_backend(
    mod_test_app, tbl_mgr, new_ctx
):
    """建连不碰库：initialize 只分配 id、记下地址和连接建立的时刻；匿名连接的调用、拆连接也不读写库"""
    from contextlib import ExitStack

    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    table = executor.alive_checker.conn_tbl
    with ExitStack() as stack:
        mocks = _mock_io(stack, _all_clients(table.backend))
        await executor.initialize("203.0.113.9")
        ok, _ = await executor.execute("report_ctx_timestamp")
        assert ok
        await executor.terminate()
        assert sum(m.call_count for m in mocks) == 0
        async with table.session() as session:  # 对照：事务里读一次，数得到
            await session.using(connection.Connection).get(id=1)
        assert sum(m.call_count for m in mocks) > 0
    ctx = executor.context
    assert ctx.connection_id != 0
    assert ctx.address == "203.0.113.9"
    assert ctx.connected_at_ > 0
    assert ctx.connection_row_ is connection.ConnectionRow.NONE


async def test_elevate_inserts_connection_row(
    monkeypatch, mod_test_app, tbl_mgr, new_ctx
):
    """登录时才插入本连接的行：owner 是用户，address，created 是连接建立的时刻，last_active 是登录时刻；登录后
    第一次调用不写心跳（插入时就写好了），拆连接删掉这一行"""
    from unittest.mock import patch

    # 心跳每 IDLE/5 秒最多写一次；模块级的占位默认是 0（每次调用都到点），这里按服务器的默认值设
    monkeypatch.setattr(connection, "ENDPOINT_CALL_IDLE_TIMEOUT", 120)
    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("203.0.113.10")
    ctx = executor.context
    table = executor.alive_checker.conn_tbl
    assert await _row(table, ctx.connection_id) is None  # 匿名连接没有行
    before_login = time.time()
    ok, rsp = await executor.execute("login", 31)
    assert ok and rsp.message["id"] == 31  # type: ignore[union-attr]
    row = await _row(table, ctx.connection_id)
    assert row is not None
    assert row.owner == 31
    assert row.address == "203.0.113.10"
    assert row.created == pytest.approx(ctx.connected_at_, abs=1e-3)
    assert row.created <= before_login <= row.last_active
    assert ctx.connection_row_ is connection.ConnectionRow.LOGGED_IN

    master = table.backend.master
    with patch.object(master, "direct_set", wraps=master.direct_set) as direct_set:
        ok, _ = await executor.execute("report_ctx_timestamp")
        assert ok
        direct_set.assert_not_called()
    await executor.terminate()
    assert await _row(table, ctx.connection_id) is None


async def test_kick_marks_old_row_instead_of_deleting(mod_test_app, tbl_mgr, new_ctx):
    """顶号给旧连接那行打标记（owner 改成 0），不删：旧连接读到 owner 不是自己才算被顶号，读不到算副本还没
    同步到，删了它就再也判不出来。新连接那行 owner 是用户"""
    executor1 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor1.initialize("")
    await executor1.execute("login", 41)
    executor2 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor2.initialize("")
    ok, rsp = await executor2.execute("login", 41)
    assert ok and rsp.message["id"] == 41  # type: ignore[union-attr]
    table = executor1.alive_checker.conn_tbl
    old = await _row(table, executor1.context.connection_id)
    new = await _row(table, executor2.context.connection_id)
    assert old is not None and old.owner == 0
    assert new is not None and new.owner == 41
    await table.backend.wait_for_synced()
    assert await executor1.alive_checker.kicked(executor1.context) is True
    await executor2.terminate()
    await executor1.terminate()
    assert await _row(table, executor1.context.connection_id) is None


async def test_kick_judgement_trusts_only_what_it_sees(mod_test_app, tbl_mgr, new_ctx):
    """判被顶号只信正面证据：读到本行、owner 不是自己（被打了标记）才算；读不到（副本还没同步到刚插入的行）
    算没被顶号，刚登录的人不会被误判。kicked() 和调用前的 is_illegal 一样判"""
    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("")
    await executor.execute("login", 51)
    ctx = executor.context
    checker = executor.alive_checker
    real = checker.conn_tbl
    seen: dict[str, object] = {"row": None}

    class StubReads:
        """副本读给定的行，别的照常"""

        def __getattr__(self, name):
            return getattr(real, name)

        async def servant_get(self, row_id, row_format=None):
            return seen["row"]

    checker.conn_tbl = StubReads()  # type: ignore[assignment]
    try:
        assert await checker.kicked(ctx) is False
        assert await checker.is_illegal(ctx, "test") is False
        assert checker.row_seen is False

        own = connection.Connection.new_row(ctx.connection_id)
        own.owner = 51
        seen["row"] = own
        assert await checker.kicked(ctx) is False
        assert checker.row_seen is True

        marked = connection.Connection.new_row(ctx.connection_id)
        marked.owner = 0
        seen["row"] = marked
        assert await checker.kicked(ctx) is True
        assert checker.kicked_seen is True
    finally:
        checker.conn_tbl = real
    await executor.terminate()


async def test_bad_login_args_leave_nothing_to_clean(mod_test_app, tbl_mgr, new_ctx):
    """参数类型错的登录在读的时候就抛了、没写：行的状态还是"没有"，拆连接不碰库。否则匿名客户端发一个参数
    错的登录，就能让拆连接去读库"""
    from contextlib import ExitStack

    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("")
    ok, _ = await executor.execute("login", {"x": 1})
    assert not ok
    assert executor.context.connection_row_ is connection.ConnectionRow.NONE
    backend = executor.alive_checker.conn_tbl.backend
    with ExitStack() as stack:
        mocks = _mock_io(stack, _all_clients(backend))
        await executor.terminate()
        assert sum(m.call_count for m in mocks) == 0


async def test_rejected_login_rereads_after_budget(
    monkeypatch, mod_test_app, tbl_mgr, new_ctx
):
    """
    kick_logged_in=False 时读到一条还没闲置的旧连接：隔一个复制延迟预算再读一遍才拒。真有人登录着的照样被拒；
    落后的副本上读到的若是上一个会话断开时刚删掉的行（这里在等预算的时候删掉它来模拟），第二遍读不到就照常登录
    """
    monkeypatch.setattr(connection, "ENDPOINT_CALL_IDLE_TIMEOUT", 120)
    executor1 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor1.initialize("")
    await executor1.execute("login", 61)
    backend = executor1.alive_checker.conn_tbl.backend
    waits: list[float] = []

    async def recording_wait(multiple: float = 1) -> None:
        waits.append(multiple)

    monkeypatch.setattr(connection, "wait_replication_budget", recording_wait)
    executor2 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor2.initialize("")
    ok, rsp = await executor2.execute("login", 61, False)
    assert ok and rsp.message["id"] == 0  # type: ignore[union-attr]
    assert waits == [1]
    assert executor2.context.connection_row_ is connection.ConnectionRow.NONE

    async def old_session_ends(multiple: float = 1) -> None:
        waits.append(multiple)
        await executor1.terminate()
        await backend.wait_for_synced()

    monkeypatch.setattr(connection, "wait_replication_budget", old_session_ends)
    executor3 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor3.initialize("")
    ok, rsp = await executor3.execute("login", 61, False)
    assert ok and rsp.message["id"] == 61  # type: ignore[union-attr]
    assert waits == [1, 1]
    await executor2.terminate()
    await executor3.terminate()


def _lose_first_commit_reply(monkeypatch) -> None:
    """下一次提交照常执行，但调用方收到的是异常（回复丢了），ctx.caller 还是 0"""
    from hetu.data.backend.session import Session

    commit = Session.commit
    state = {"lose": True}

    async def lose_reply_once(self):
        result = await commit(self)
        if state["lose"]:
            state["lose"] = False
            raise ConnectionError("reply lost")
        return result

    monkeypatch.setattr(Session, "commit", lose_reply_once)


async def test_login_again_after_lost_commit_reply(
    monkeypatch, mod_test_app, tbl_mgr, new_ctx
):
    """
    登录的提交已经执行、回复丢了，连接没断（DEBUG 下 Endpoint 抛异常不断连接、用户代码吞了异常）：再登录一次
    照常成功，不会给自己打上被顶号的标记（同一事务里先删再插同一个 id 会断言失败，每次登录都失败）
    """
    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("")
    table = executor.alive_checker.conn_tbl
    _lose_first_commit_reply(monkeypatch)
    ok, _ = await executor.execute("login", 71)
    assert not ok and executor.context.caller == 0
    assert executor.context.connection_row_ is connection.ConnectionRow.MAYBE
    await table.backend.wait_for_synced()
    ok, rsp = await executor.execute("login", 71)
    assert ok and rsp.message["id"] == 71  # type: ignore[union-attr]
    row = await _row(table, executor.context.connection_id)
    assert row is not None and row.owner == 71
    await executor.terminate()
    assert await _row(table, executor.context.connection_id) is None


async def test_login_again_when_replicas_disagree(
    monkeypatch, mod_test_app, tbl_mgr, new_ctx
):
    """
    之前那次登录已经提交（回复丢了）。再登录时按 id 读本行的那次落到还没同步到的副本、读不到，按 owner 读的那次
    落到同步了的副本，读到的"已登录的旧连接"就是自己：当作已经登录成功。不特殊处理的话会给自己打上被顶号的标记、
    再插同一个 id（repo.insert 断言失败）
    """
    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("")
    table = executor.alive_checker.conn_tbl
    _lose_first_commit_reply(monkeypatch)
    ok, _ = await executor.execute("login", 73)
    assert not ok
    await table.backend.wait_for_synced()
    reads = _lag_connection_reads(monkeypatch, executor.context.connection_id, misses=1)
    ok, rsp = await executor.execute("login", 73)
    assert ok and rsp.message["id"] == 73  # type: ignore[union-attr]
    assert len(reads) > 1  # 第一次没读到，之后读到了
    row = await _row(table, executor.context.connection_id)
    assert row is not None and row.owner == 73
    await executor.terminate()


async def test_login_again_after_lost_reply_and_kick(
    monkeypatch, mod_test_app, tbl_mgr, new_ctx
):
    """
    之前那次登录的提交已经执行（回复丢了），之后别处又以同一用户登录、给本行打了标记：再登录一次也成功，把本行
    改回自己、给对方打上标记，不报主键冲突（再插同一个 id 会 UNIQUE 冲突，之后每次登录都失败）
    """
    executor1 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor1.initialize("")
    table = executor1.alive_checker.conn_tbl
    _lose_first_commit_reply(monkeypatch)
    ok, _ = await executor1.execute("login", 72)
    assert not ok
    executor2 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor2.initialize("")
    ok, rsp = await executor2.execute("login", 72)
    assert ok and rsp.message["id"] == 72  # type: ignore[union-attr]
    await table.backend.wait_for_synced()

    ok, rsp = await executor1.execute("login", 72)
    assert ok and rsp.message["id"] == 72  # type: ignore[union-attr]
    mine = await _row(table, executor1.context.connection_id)
    theirs = await _row(table, executor2.context.connection_id)
    assert mine is not None and mine.owner == 72
    assert theirs is not None and theirs.owner == 0
    await executor2.terminate()
    await executor1.terminate()


async def test_relogin_with_stale_owner_index_does_not_skip_the_kick(
    monkeypatch, mod_test_app, tbl_mgr, new_ctx, client_reads
):
    """
    之前那次登录已经提交（回复丢了），之后被别处登录打了标记。再登录时按 id 读本行落到同步了的副本（owner=0），按
    owner 读落到更旧的副本（索引里 owner 等于用户的还是本行），取到的是缓存里那份 owner=0 的本行。不能把它当成
    "已登录的旧连接就是自己"直接返回成功：那样对方没被顶，本连接之后反被判成被顶号。要重读，照常顶掉对方、改回自己
    """
    from hetu.data.backend.base import member_row_id_

    executor1 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor1.initialize("")
    table = executor1.alive_checker.conn_tbl
    _lose_first_commit_reply(monkeypatch)
    ok, _ = await executor1.execute("login", 174)
    assert not ok
    await table.backend.wait_for_synced()

    # 记下此刻（别处登录之前）按 owner 读索引的结果，之后当成落后的副本重放一次
    owner_index = RedisModelClient.index_key(table, "owner")
    stale: list[bytes] = []

    def recording(client: RedisModelClient) -> RedisModelClient:
        async def zrange_bylex_(idx_key, *args):
            members = await client.zrange_bylex_(idx_key, *args)
            if idx_key == owner_index:
                stale.extend(members)
            return members

        return shadow_client(client, zrange_bylex_=zrange_bylex_)

    with pytest.MonkeyPatch.context() as mp:
        wrap_session_client(mp, recording)
        async with table.session() as session:
            assert await session.using(connection.Connection).get(owner=174)
    assert [member_row_id_(m) for m in stale] == [executor1.context.connection_id]

    executor2 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor2.initialize("")
    assert (await executor2.execute("login", 174))[0]  # 给 executor1 的行打标记
    await table.backend.wait_for_synced()

    replayed: list[int] = []

    def stale_once(client: RedisModelClient) -> RedisModelClient:
        async def zrange_bylex_(idx_key, *args):
            if idx_key == owner_index and not replayed:
                replayed.append(1)
                return list(stale)
            return await client.zrange_bylex_(idx_key, *args)

        return shadow_client(client, zrange_bylex_=zrange_bylex_)

    with pytest.MonkeyPatch.context() as mp:
        wrap_session_client(mp, stale_once)
        ok, rsp = await executor1.execute("login", 174)
    assert ok and rsp.message["id"] == 174  # type: ignore[union-attr]
    assert replayed  # 确实读到过那份旧的
    mine = await _row(table, executor1.context.connection_id)
    theirs = await _row(table, executor2.context.connection_id)
    assert mine is not None and mine.owner == 174
    assert theirs is not None and theirs.owner == 0
    await executor2.terminate()
    await executor1.terminate()


async def test_relogin_as_self_refreshes_last_active(
    monkeypatch, mod_test_app, tbl_mgr, new_ctx
):
    """
    之前那次登录已经提交（回复丢了），隔了超过 ENDPOINT_CALL_IDLE_TIMEOUT 才重新登录：读到的"已登录的旧连接"就是
    自己，也要刷新 last_active，否则刚重新登录就会被 kick_logged_in=False 的登录当成闲置的踢掉
    """
    monkeypatch.setattr(connection, "ENDPOINT_CALL_IDLE_TIMEOUT", 120)
    executor1 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor1.initialize("")
    table = executor1.alive_checker.conn_tbl
    _lose_first_commit_reply(monkeypatch)
    ok, _ = await executor1.execute("login", 195)
    assert not ok
    await table.backend.wait_for_synced()
    time_time = time.time
    monkeypatch.setattr(time, "time", lambda: time_time() + 1000)  # 隔了很久才重新登录
    ok, rsp = await executor1.execute("login", 195)
    assert ok and rsp.message["id"] == 195  # type: ignore[union-attr]
    await table.backend.wait_for_synced()

    executor2 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor2.initialize("")
    ok, rsp = await executor2.execute("login", 195, False)
    assert ok and rsp.message["id"] == 0, "刚重新登录的连接被当成闲置的踢掉了"  # type: ignore[union-attr]
    await executor2.terminate()
    await executor1.terminate()


class _StaleReplica:
    """checker.conn_tbl 的替身：副本读给定的行（还没同步到最近一次写入的旧版本），别的照常"""

    def __init__(self, real, row):
        self._real = real
        self.row = row

    def __getattr__(self, name):
        return getattr(self._real, name)

    async def servant_get(self, row_id, row_format=None):
        return self.row


async def test_relogin_stale_replica_is_not_a_kick(
    monkeypatch, mod_test_app, tbl_mgr, new_ctx
):
    """
    之前那次登录的提交已经执行（回复丢了），之后被别处登录打了标记，再登录时把本行从 owner=0 改回自己。副本还没
    同步到这次改回：读到的旧版本 owner=0 不是被顶号的证据，不能误发 4001、也不能记成已确认的顶号。之后真被顶号
    （新的标记，版本不同）照样判得出来
    """
    executor1 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor1.initialize("")
    table = executor1.alive_checker.conn_tbl
    _lose_first_commit_reply(monkeypatch)
    ok, _ = await executor1.execute("login", 172)
    assert not ok
    executor2 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor2.initialize("")
    assert (await executor2.execute("login", 172))[0]  # 给 executor1 的行打标记
    await table.backend.wait_for_synced()
    marked = await _row(table, executor1.context.connection_id)
    assert marked is not None and marked.owner == 0
    ok, rsp = await executor1.execute("login", 172)  # 改回自己
    assert ok and rsp.message["id"] == 172  # type: ignore[union-attr]

    checker = executor1.alive_checker
    checker.conn_tbl = _StaleReplica(table, marked)  # type: ignore[assignment]
    try:
        ok, _ = await executor1.execute("report_ctx_timestamp")
        assert ok and not executor1.kicked
        assert await checker.kicked(executor1.context) is False
        assert checker.kicked_seen is False
    finally:
        checker.conn_tbl = table

    executor3 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor3.initialize("")
    assert (await executor3.execute("login", 172))[0]  # 真被顶号
    await table.backend.wait_for_synced()
    assert await checker.kicked(executor1.context) is True
    for executor in (executor3, executor2, executor1):
        await executor.terminate()


async def test_relogin_as_other_user_stale_replica_is_not_a_kick(
    monkeypatch, mod_test_app, tbl_mgr, new_ctx
):
    """登录 A 的提交已经执行（回复丢了），同一条连接改登录 B：本行 owner 从 A 改成 B。副本上还是 A 的旧版本不算被顶号"""
    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("")
    table = executor.alive_checker.conn_tbl
    _lose_first_commit_reply(monkeypatch)
    ok, _ = await executor.execute("login", 181)
    assert not ok
    await table.backend.wait_for_synced()
    as_a = await _row(table, executor.context.connection_id)
    assert as_a is not None and as_a.owner == 181
    ok, rsp = await executor.execute("login", 182)
    assert ok and rsp.message["id"] == 182  # type: ignore[union-attr]

    checker = executor.alive_checker
    checker.conn_tbl = _StaleReplica(table, as_a)  # type: ignore[assignment]
    try:
        ok, _ = await executor.execute("report_ctx_timestamp")
        assert ok and not executor.kicked
    finally:
        checker.conn_tbl = table
    await executor.terminate()


async def test_terminate_warns_only_when_row_must_exist(
    monkeypatch, caplog, mod_test_app, tbl_mgr, new_ctx
):
    """拆连接删不掉行：登录成功过的记警告（这一行漏了），只是"可能已落库"（登录的提交途中被取消）的不记"""
    import logging

    caplog.set_level(logging.WARNING, logger="HeTu.root")
    monkeypatch.setattr(connection, "replication_budget", lambda: 0.001)
    executor1 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor1.initialize("")
    await executor1.execute("login", 81)
    conn_id = executor1.context.connection_id
    executor2 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor2.initialize("")
    executor2.context.connection_row_ = connection.ConnectionRow.MAYBE

    # 被顶号的连接跑断线 System 之前 ctx.caller 会被置回 0：告不告警按行的状态，不按它
    executor1.context.caller = 0
    with pytest.MonkeyPatch.context() as mp:
        _lag_connection_reads(mp, conn_id, misses=1000)
        await executor1.terminate()
        assert any(str(conn_id) in r.getMessage() for r in caplog.records)
        caplog.clear()
        reads = _lag_connection_reads(mp, executor2.context.connection_id, misses=1000)
        await executor2.terminate()
        assert reads  # 去删过，读不到
        assert not [r for r in caplog.records if r.levelno >= logging.WARNING]
    await connection.del_connection(tbl_mgr, conn_id)  # 桩撤掉之后把漏下的那行删掉


async def test_logged_in_connection_reads_no_master(
    monkeypatch, mod_test_app, tbl_mgr, new_ctx
):
    """
    连接记账不读 master：登录（elevate 事务里的读）、调用前的顶号核查、kicked()、被顶号、拆连接删行都读副本。事务
    读的加权随机换成只选副本（等于 master_weight: 0），master 上一次读都没有
    """
    import random
    from contextlib import ExitStack

    from hetu.data.backend import Backend

    monkeypatch.setattr(
        Backend,
        "master_or_servant",
        property(lambda self: random.choice(self._servants)),
    )
    executor1 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    backend = executor1.alive_checker.conn_tbl.backend
    with ExitStack() as stack:
        reads = _mock_io(stack, [backend.master], _READ_METHODS)
        by_repo = _mock_io(stack, backend._servants, _REPO_READ_METHODS)
        await executor1.initialize("")
        assert (await executor1.execute("login", 101))[0]
        assert (await executor1.execute("report_ctx_timestamp"))[0]
        executor2 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
        await executor2.initialize("")
        assert (await executor2.execute("login", 101))[0]  # 顶号
        await executor1.alive_checker.kicked(executor1.context)
        await executor2.terminate()
        await executor1.terminate()
        assert sum(m.call_count for m in by_repo) > 0  # 事务的读数得到
        assert sum(m.call_count for m in reads) == 0


async def test_anonymous_calls_write_no_heartbeat(mod_test_app, tbl_mgr, new_ctx):
    """匿名连接的调用不写心跳 last_active（master 上的 HSETEX）：只有已登录连接的 last_active 有人读
    （elevate 判断旧连接是否闲置）。登录之后照常写"""
    from unittest.mock import patch

    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("")
    master = executor.alive_checker.conn_tbl.backend.master
    with patch.object(master, "direct_set", wraps=master.direct_set) as direct_set:
        for _ in range(3):
            ok, _ = await executor.execute("report_ctx_timestamp")
            assert ok
        direct_set.assert_not_called()

        ok, rsp = await executor.execute("login", 1)
        assert ok and rsp.message["id"] == 1  # type: ignore[union-attr]
        executor.alive_checker.last_active_cache = 0  # 让下一次调用到点写心跳
        ok, _ = await executor.execute("report_ctx_timestamp")
        assert ok
        assert direct_set.call_count == 1
    await executor.terminate()


async def test_elevate_refreshes_last_active(
    monkeypatch, mod_test_app, tbl_mgr, new_ctx
):
    """登录时把 last_active 写成当时。匿名连接不写心跳，匿名停留得久的连接登录之后、第一次调用之前，
    last_active 不能还停在很早以前，否则会被 kick_logged_in=False 的登录当成闲置的踢掉"""
    monkeypatch.setattr(connection, "ENDPOINT_CALL_IDLE_TIMEOUT", 120)
    executor1 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor1.initialize("")
    # 匿名停留了很久：连接建立的时刻在很早以前。登录时插入的行 created 取它，last_active 不能也取它
    executor1.context.connected_at_ = 1.0
    ok, rsp = await executor1.execute("login", 1)
    assert ok and rsp.message["id"] == 1  # type: ignore[union-attr]

    executor2 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor2.initialize("")
    ok, rsp = await executor2.execute("login", 1, False)  # 不踢人
    assert ok and rsp.message["id"] == 0, "刚登录的连接被当成闲置的踢掉了"  # type: ignore[union-attr]
    await executor2.terminate()
    await executor1.terminate()


@pytest.mark.parametrize(
    ("address", "local"),
    [
        ("localhost", True),
        ("127.0.0.1", True),
        ("127.8.9.10", True),
        ("::1", True),
        ("[::1]", True),  # 代理头里取到的 IPv6 带方括号
        ("::ffff:127.0.0.1", True),
        ("[::ffff:127.0.0.1]", True),
        ("10.0.0.1", False),
        ("203.0.113.7", False),
        ("::ffff:10.0.0.1", False),
        ("[2001:db8::1]", False),
        ("unknown", False),
        ("_hidden", False),
        ("", False),
    ],
)
def test_is_local_address(address, local):
    """本机地址（localhost、回环地址，含 IPv6 与 IPv4 映射）不按 IP 限制"""
    assert connection.is_local_address(address) is local


def test_endpoint_reject_owner_rls():
    """发现5回归：define_endpoint 不允许 OWNER/RLS（与 define_system 一致），
    否则执行网关会 fall-through 成『任何人可调用』。"""
    from hetu.common import Permission
    from hetu.endpoint.definer import define_endpoint

    with pytest.raises(AssertionError, match="权限"):

        @define_endpoint(namespace="pytest", force=True, permission=Permission.OWNER)
        async def ep_owner(ctx):
            pass

    with pytest.raises(AssertionError, match="权限"):

        @define_endpoint(namespace="pytest", force=True, permission=Permission.RLS)
        async def ep_rls(ctx):
            pass


async def test_endpoint_permission_fail_closed(mod_test_app, tbl_mgr, new_ctx):
    """发现5回归：执行网关对未处理的权限级别(OWNER/RLS/未知)失败关闭。
    即使绕过 define_endpoint 定义期断言(模拟 -O 剥掉断言)注册了 OWNER 端点，
    匿名客户端也必须被拒绝。"""
    from hetu.common import Permission
    from hetu.endpoint.definer import EndpointDefines

    async def ep_owner_sneaky(ctx):
        pass

    async def ep_public(ctx):
        pass

    # 直接 add，绕过 define_endpoint 的定义期检查（等价于 -O 下断言被剥掉的情形）
    EndpointDefines().add("pytest", ep_owner_sneaky, True, Permission.OWNER)
    EndpointDefines().add("pytest", ep_public, True, Permission.EVERYBODY)

    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())  # 匿名 caller=0
    # OWNER 端点：网关失败关闭，拒绝匿名（实则拒绝所有）调用
    assert executor.execute_check("ep_owner_sneaky", ()) is None
    # 对照：EVERYBODY 端点匿名可正常通过网关
    assert executor.execute_check("ep_public", ()) is not None


async def test_endpoint_admin_permission(mod_test_app, tbl_mgr, new_ctx, caplog):
    """ADMIN 端点只放行 admin 组：匿名、已登录的普通用户都被网关拒绝"""
    from hetu.common import Permission
    from hetu.endpoint.definer import EndpointDefines

    async def ep_admin_only(ctx):
        pass

    EndpointDefines().add("pytest", ep_admin_only, True, Permission.ADMIN)

    anonymous = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    assert anonymous.execute_check("ep_admin_only", ()) is None
    assert "ep_admin_only无调用权限" in caplog.text

    user_ctx = new_ctx()
    user_ctx.caller = 10
    assert (
        EndpointExecutor("pytest", tbl_mgr, user_ctx).execute_check("ep_admin_only", ())
        is None
    )

    admin_ctx = new_ctx()
    admin_ctx.group = "admin"
    assert (
        EndpointExecutor("pytest", tbl_mgr, admin_ctx).execute_check(
            "ep_admin_only", ()
        )
        is not None
    )


async def test_endpoint_gm_permission(mod_test_app, tbl_mgr, new_ctx, caplog):
    """GM 端点放行已登录的 gm 组（含 gm_xxx 子组）和 admin 组；没登录的 gm 组、普通玩家都被
    网关拒绝。GM 不是 admin，调不了 ADMIN 端点"""
    from hetu.common import Permission
    from hetu.endpoint.definer import EndpointDefines

    async def ep_gm_only(ctx):
        pass

    async def ep_admin_only(ctx):
        pass

    EndpointDefines().add("pytest", ep_gm_only, True, Permission.GM)
    EndpointDefines().add("pytest", ep_admin_only, True, Permission.ADMIN)

    def check(endpoint, caller=0, group=""):
        ctx = new_ctx()
        ctx.caller = caller
        ctx.group = group
        return EndpointExecutor("pytest", tbl_mgr, ctx).execute_check(endpoint, ())

    assert check("ep_gm_only", group="gm") is None
    assert "ep_gm_only无调用权限" in caplog.text
    assert check("ep_gm_only", caller=10) is None

    assert check("ep_gm_only", caller=10, group="gm") is not None
    assert check("ep_gm_only", caller=10, group="gm_cs") is not None
    assert check("ep_gm_only", group="admin") is not None

    assert check("ep_admin_only", caller=10, group="gm") is None


async def test_global_endpoint_callable(mod_test_app, tbl_mgr, new_ctx):
    """global 的 Endpoint（define_endpoint 不写 namespace 时就是 global）连到哪个 namespace 都能
    调用。以前查找只看连接所在的 namespace，调用被当作不存在的 Endpoint、连接被断开"""
    from hetu.common import Permission
    from hetu.endpoint.definer import EndpointDefines, define_endpoint
    from hetu.endpoint.response import ResponseToClient

    @define_endpoint(permission=Permission.EVERYBODY, force=True)
    async def ep_global_echo(ctx, value):
        return ResponseToClient([value])

    try:
        executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
        await executor.initialize("")
        try:
            ok, rtn = await executor.execute("ep_global_echo", 7)
        finally:
            await executor.terminate()
        assert ok and isinstance(rtn, ResponseToClient) and rtn.message == [7]
    finally:
        # global 表 _clear() 不清，用完拿掉，免得并进后面测试的 namespace
        EndpointDefines()._global_endpoint_map.pop("ep_global_echo", None)


# ============ 接收频率上限（CLIENT_SEND_LIMITS） ============
# 每档 [n, t] 是一个令牌桶：最多连发 n 条、每秒补回 n/t 条，算法本身见 test_flood_limits.py。这里测接线：档位
# 现读 ctx 上的、超限记警告。发送那一侧（SERVER_SEND_LIMITS）不断开，是推送额度，见下面的 PushBudget


def _flood_checker(client_limits=()):
    """造一个用假时钟（t=1000 起）的 FloodChecker 和配了档位的 ctx；返回改时钟的函数"""
    from fixtures.contexts import make_ctx

    clock = [1000.0]
    ctx = make_ctx()
    ctx.configure([list(tier) for tier in client_limits], [], 0, 0)

    def set_time(t):
        clock[0] = t

    return connection.ConnectionFloodChecker(clock=lambda: clock[0]), ctx, set_time


def _recv_until_flood(checker, ctx, n_max=100_000) -> int:
    """一条一条收，返回判为超限之前收了几条"""
    for i in range(n_max):
        checker.received()
        if checker.recv_limit_reached(ctx, "test"):
            return i
    return n_max


TEMPLATE_LIMITS = [[10, 1], [27, 5], [100, 50], [300, 300]]


def test_admit_counts_a_message_only_once():
    """
    C++ 内核直通时用的 admit 和逐条记的是同一套桶：先问 admit，不放行的再走 recv_limit_reached，和全都走后者在同一条
    上判超限，一条都不会记两遍。没配上限就都放行
    """
    direct, ctx, set_time = _flood_checker(client_limits=TEMPLATE_LIMITS)
    plain, plain_ctx, set_plain_time = _flood_checker(client_limits=TEMPLATE_LIMITS)

    def tripped() -> bool:
        if direct.admit(ctx):
            return False
        direct.received()
        return direct.recv_limit_reached(ctx, "test")

    received = 0
    for i in range(200):
        set_time(1000 + i * 0.15)
        set_plain_time(1000 + i * 0.15)
        plain.received()
        want = plain.recv_limit_reached(plain_ctx, "test")
        assert tripped() is want
        received = i
        if want:
            break
    assert 20 < received < 199
    unlimited, ctx, _ = _flood_checker()
    assert all(unlimited.admit(ctx) for _ in range(1000))


def test_recv_limit_reached_in_any_tier():
    """任何一档透支就判为超限：每秒收 10 条，第一档每秒都补满，第二档每秒只补回 6 个，净亏 4 个，第 7 秒透支"""
    checker, ctx, set_time = _flood_checker(client_limits=[[10, 1], [30, 5]])
    for sec in range(6):
        set_time(1000 + sec)
        checker.received(10)
        assert checker.recv_limit_reached(ctx, "test") is False
    set_time(1006)
    checker.received(10)
    assert checker.recv_limit_reached(ctx, "test") is True


def test_recv_limit_reached_logs_flood(caplog):
    checker, ctx, _set_time = _flood_checker(client_limits=[[10, 1]])
    assert _recv_until_flood(checker, ctx) == 10
    assert "可能是flood攻击" in caplog.text


def test_quiet_connection_cannot_burst_past_first_tier():
    """
    设计稿 §1.1：以前的分档从周期开头累计，安静 51 秒后能一口气连发 300 条。现在任何时候最多连发第一档的
    n 条
    """
    checker, ctx, set_time = _flood_checker(client_limits=TEMPLATE_LIMITS)
    checker.received(0)
    assert checker.recv_limit_reached(ctx, "test") is False  # 连上的时刻
    set_time(1051)
    assert _recv_until_flood(checker, ctx) == 10


def test_long_run_rate_under_slowest_refill_is_fine():
    """模板四档下每秒 1 条：一直这样发不超限"""
    checker, ctx, set_time = _flood_checker(client_limits=TEMPLATE_LIMITS)
    for sec in range(1000):
        set_time(1000 + sec)
        checker.received()
        assert checker.recv_limit_reached(ctx, "test") is False


def test_scaled_limits_after_login_keep_what_was_used():
    """elevate 把每档的 n 乘 10：登录前用掉的照记"""
    checker, ctx, _set_time = _flood_checker(client_limits=[[10, 1]])
    for _ in range(4):
        checker.received()
        assert checker.recv_limit_reached(ctx, "test") is False
    ctx.client_limits = [[n * 10, t] for n, t in ctx.client_limits]
    assert _recv_until_flood(checker, ctx) == 96


def test_malformed_limits_set_by_a_system_do_not_raise():
    """
    System 里把 ctx.client_limits 改错了（t 为 0、三个数）：这几档不生效，不抛异常。以前 t 为 0 的档就是不生效；
    令牌桶下会除零，每条消息都以 1011 断开、SDK 重连再登录又改一遍，循环
    """
    checker, ctx, _set_time = _flood_checker(client_limits=[[10, 1]])
    ctx.client_limits = [[10, 0], [5, 1, 2]]
    for _ in range(100):
        checker.received()
        assert checker.recv_limit_reached(ctx, "test") is False


def test_limits_disabled_without_tiers():
    """没配 CLIENT_SEND_LIMITS 时不限"""
    checker, ctx, _set_time = _flood_checker()
    checker.received(1_000_000)
    assert checker.recv_limit_reached(ctx, "test") is False


# ============ 推送额度（SERVER_SEND_LIMITS，设计稿 2026-12-10-push-throttle §3.3） ============
# 额度不够时推送只是等着（发送循环），不断开：这里测额度本身的接线，等的行为见 test_websocket.py / test_ws_serve.py


def _push_budget(server_limits=(), *, clock=None, warnings=None):
    """
    造一个用假时钟（t=1000 起）的 PushBudget 和配了档位的 ctx；返回改时钟的函数。积压告警的 worker 级限频默认用
    自己的一份（同一个假时钟），几个额度要共用时传进来
    """
    from fixtures.contexts import make_ctx

    clock = [1000.0] if clock is None else clock
    ctx = make_ctx()
    ctx.configure([], [list(tier) for tier in server_limits], 0, 0)

    def now() -> float:
        return clock[0]

    def set_time(t):
        clock[0] = t

    if warnings is None:
        warnings = connection.BacklogWarnings(clock=now)
    return connection.PushBudget(ctx, clock=now, warnings=warnings), ctx, set_time


def test_push_budget_reads_server_limits():
    """推送额度按 ctx.server_limits 现读：每帧推送扣一个，用光了算出还要等多久"""
    budget, _ctx, set_time = _push_budget([[10, 1], [30, 5]])
    assert budget.allowance() == 10
    budget.spend(10)
    assert budget.allowance() == 0
    assert budget.wait() == pytest.approx(0.1)
    # 1 秒后第一档补满 10 个，第二档补回 6 个、还剩 26 个
    set_time(1001)
    assert budget.allowance() == 10
    assert budget.wait() == 0


def test_push_budget_unlimited_without_tiers():
    """不写或 [] 为不限"""
    budget, _ctx, _set_time = _push_budget()
    assert budget.allowance() == float("inf")
    budget.spend(1_000_000)
    assert budget.allowance() == float("inf")
    assert budget.wait() == 0


def test_push_budget_without_tiers_logs_nothing(caplog):
    """
    System 把 ctx.server_limits 设成 None：按不限，不记"档位格式不对"的错误，同接收那一侧（以前发送那一侧也是这样）
    """
    budget, ctx, _set_time = _push_budget([[10, 1]])
    budget.spend(10)
    ctx.server_limits = None  # type: ignore[assignment]
    assert budget.allowance() == float("inf")
    assert budget.wait() == 0
    budget.spend(5)
    assert not [r for r in caplog.records if r.levelname == "ERROR"]


def test_push_budget_scaled_limits_after_login_keep_what_was_used():
    """elevate 把每档的 n 乘 10：登录前用掉的照记"""
    budget, ctx, _set_time = _push_budget([[10, 1]])
    budget.spend(4)
    ctx.server_limits = [[n * 10, t] for n, t in ctx.server_limits]
    assert budget.allowance() == 96


def test_push_budget_warns_about_long_backlog(caplog):
    """
    推送因额度积压 10 秒以上记警告（带连接身份，提到 SERVER_SEND_LIMITS 和等推送的调用），同一个连接 60 秒内只记
    一条
    """
    budget, ctx, set_time = _push_budget([[10, 1]])

    def warnings() -> list[str]:
        return [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]

    budget.backlogged(9.9, 3, 12)
    assert warnings() == []
    budget.backlogged(10.0, 3, 12)
    assert len(warnings()) == 1
    assert "SERVER_SEND_LIMITS" in warnings()[0]
    assert "rpcs" in warnings()[0]
    assert str(ctx) in warnings()[0]
    set_time(1059)
    budget.backlogged(30.0, 3, 12)
    assert len(warnings()) == 1
    set_time(1060)
    budget.backlogged(30.0, 3, 12)
    assert len(warnings()) == 2


def test_backlog_warnings_are_limited_per_worker(caplog):
    """
    配置偏低时可能有很多连接同时积压：整个 worker 每 60 秒最多记一条，期间别的连接只计数，下一条带上个数
    """
    clock = [1000.0]
    warnings = connection.BacklogWarnings(clock=lambda: clock[0])
    budgets = [
        _push_budget([[10, 1]], clock=clock, warnings=warnings)[0] for _ in range(3)
    ]

    def warned() -> list[str]:
        return [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]

    for budget in budgets:
        budget.backlogged(12.0, 1, 1)
    assert len(warned()) == 1
    assert "另有" not in warned()[0]
    clock[0] = 1059
    budgets[1].backlogged(20.0, 2, 5)  # 这个连接上一次报在 60 秒之内：不算
    clock[0] = 1060
    budgets[1].backlogged(20.0, 2, 5)
    assert len(warned()) == 2
    assert "另有 2 个连接" in warned()[1]
