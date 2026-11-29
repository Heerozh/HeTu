import asyncio
import time

import pytest

import hetu.endpoint.connection as connection
from hetu.common.snowflake_id import SnowflakeID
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


async def test_alive_checker_kicked_by_master_read(mod_test_app, tbl_mgr, new_ctx):
    """kicked()：从 master 读一次判断是否被顶号，不开 Session、不写 last_active"""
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
        # kicked() 本身不开 Session、不写 last_active，只读 master
        return (
            patch.object(backend, "session", wraps=backend.session),
            patch.object(checker.conn_tbl.backend.master, "direct_set"),
        )

    with ExitStack() as stack:
        m_session, m_direct = (stack.enter_context(p) for p in guarded())
        servant_reads, master_reads = _patch_reads(stack, backend, ctx.connection_id)
        assert await checker.kicked(ctx) is False
        assert master_reads() == 1 and servant_reads() == 0
        m_session.assert_not_called()
        m_direct.assert_not_called()

    executor2 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor2.initialize("")
    await executor2.execute("login", 1)  # 顶号（这里会开事务，放在守卫之外）

    with ExitStack() as stack:
        m_session, m_direct = (stack.enter_context(p) for p in guarded())
        servant_reads, master_reads = _patch_reads(stack, backend, ctx.connection_id)
        assert await checker.kicked(ctx) is True
        assert master_reads() == 1 and servant_reads() == 0
        m_session.assert_not_called()
        m_direct.assert_not_called()
    await executor2.terminate()
    await executor.terminate()


def _lag_connection_reads(monkeypatch, conn_id: int, misses: int) -> list[int]:
    """
    模拟副本滞后：事务里按 id 读 Connection 表 conn_id 那一行时，前 misses 次返回空（副本还没同步到），之后
    照常读。包的是 Session.master_or_servant 拿到的 client（事务读都经它），返回的列表每读一次记一个
    """
    from hetu.data.backend.session import Session

    original = Session.master_or_servant
    state = {"misses": misses}
    reads: list[int] = []

    class Lagging:
        def __init__(self, client):
            self._client = client

        def __getattr__(self, name):
            return getattr(self._client, name)

        async def get(self, ref, row_id, *args, **kwargs):
            if ref.comp_cls is connection.Connection and int(row_id) == conn_id:
                reads.append(1)
                if state["misses"] > 0:
                    state["misses"] -= 1
                    return None
            return await self._client.get(ref, row_id, *args, **kwargs)

    monkeypatch.setattr(
        Session,
        "master_or_servant",
        property(lambda self: Lagging(original.fget(self))),  # type: ignore[union-attr]
    )
    return reads


async def test_del_connection_retries_until_row_visible(
    monkeypatch, mod_test_app, tbl_mgr, new_ctx
):
    """拆连接删行：副本上还读不到这一行（刚插入、还没同步到）时按复制延迟预算退避重试，读到了就删掉
    （设计稿 2026-11-29-lazy-connection-row §3.4）"""
    executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor.initialize("")
    conn_id = executor.context.connection_id
    monkeypatch.setattr(connection, "replication_budget", lambda: 0.001)
    reads = _lag_connection_reads(monkeypatch, conn_id, misses=2)
    await connection.del_connection(tbl_mgr, conn_id)
    assert len(reads) == 3
    table = tbl_mgr.get_table(connection.Connection)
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
    # 匿名停留了很久：行的 last_active 还是很早以前（推迟到登录时插入之后，这时还没有行，写不进去）
    conn_tbl = executor1.alive_checker.conn_tbl
    await conn_tbl.direct_set(executor1.context.connection_id, last_active="1.0")
    ok, rsp = await executor1.execute("login", 1)
    assert ok and rsp.message["id"] == 1  # type: ignore[union-attr]

    executor2 = EndpointExecutor("pytest", tbl_mgr, new_ctx())
    await executor2.initialize("")
    ok, rsp = await executor2.execute("login", 1, False)  # 不踢人
    assert ok and rsp.message["id"] == 0, "刚登录的连接被当成闲置的踢掉了"  # type: ignore[union-attr]
    await executor2.terminate()
    await executor1.terminate()


async def test_flood_detect(mod_test_app, tbl_mgr, caplog, new_ctx):
    connection.MAX_ANONYMOUS_CONNECTION_BY_IP = 3

    executors = []
    with pytest.raises(RuntimeError, match="IP匿名连接数"):
        for i in range(5):
            loc_executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
            await loc_executor.initialize(f"233.111.111.111")
            executors.append(loc_executor)

    assert "IP匿名连接数" in caplog.text

    for loc_executor in executors:
        await loc_executor.terminate()


async def test_flood_detect_exact_limit_and_ipv6(
    mod_test_app, tbl_mgr, new_ctx, monkeypatch
):
    """
    同 IP 的匿名连接正好放行 MAX 条，已登录的不算，报的数也只数匿名的。IPv6 地址（39 个字符，
    代理头给的带方括号）要原样存下：列存进去会截断、查询值不截断，以前 <U32 放不下的地址计数
    永远是 0，不受限制。带方括号的开头的 [ 还会被 range 当成闭区间标记剥掉，同样查不到
    """
    from hetu.endpoint.connection import Connection

    monkeypatch.setattr(connection, "MAX_ANONYMOUS_CONNECTION_BY_IP", 3)
    table = tbl_mgr.get_table(Connection)
    assert table
    executors = []
    addresses = (
        "233.111.111.112",
        "2409:8a55:3c32:1a40:1c4f:6b2b:2fd5:8e0f",
        "[2409:8a55:3c32:1a40:1c4f:6b2b:2fd5:8e0f]",
    )
    for i, address in enumerate(addresses):
        logged_in = EndpointExecutor("pytest", tbl_mgr, new_ctx())
        await logged_in.initialize(address)
        executors.append(logged_in)
        ok, _ = await logged_in.execute("login", 2101 + i)
        assert ok
        await table.backend.wait_for_synced()  # 计数读的可能是副本
        for _ in range(3):
            guest = EndpointExecutor("pytest", tbl_mgr, new_ctx())
            await guest.initialize(address)
            executors.append(guest)
        with pytest.raises(RuntimeError, match=r"IP匿名连接数过多\(3\)"):
            await EndpointExecutor("pytest", tbl_mgr, new_ctx()).initialize(address)
        rows = await table.servant_range("address", "[" + address, limit=10)
        assert len(rows) == 4 and set(rows.address.tolist()) == {address}

    for executor in executors:
        await executor.terminate()


async def test_flood_detect_same_ip_concurrent_no_race(
    mod_test_app, tbl_mgr, monkeypatch
):
    """同 IP 匿名连接数检查只是粗略计数，不做区间校验：本连接数完同 IP 的连接、提交之前，
    另一个同 IP 连接先建好了，也不能判竞态（new_connection 不重试，判竞态就是连接失败）"""
    from unittest.mock import patch

    from hetu.endpoint.connection import Connection, del_connection, new_connection

    monkeypatch.setattr(connection, "MAX_ANONYMOUS_CONNECTION_BY_IP", 3)
    table = tbl_mgr.get_table(Connection)
    assert table
    master = table.backend.master
    orig_commit = master.commit
    others: list[int] = []

    async def commit_after_other(idmap):
        if not others:
            others.append(0)  # 占位，内层连接自己的提交不再嵌套
            others[0] = await new_connection(tbl_mgr, "233.1.2.3")
        return await orig_commit(idmap)

    with patch.object(master, "commit", new=commit_after_other):
        conn_id = await new_connection(tbl_mgr, "233.1.2.3")
    assert conn_id and others[0]

    await del_connection(tbl_mgr, conn_id)
    await del_connection(tbl_mgr, others[0])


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


async def test_future_call_bypass_flood_detect(mod_test_app, tbl_mgr, new_ctx):
    # 测试连接，包括flood检测等，特别是future不应该遇到flood检测
    # 不然服务器反复重启后会提示flood
    connection.MAX_ANONYMOUS_CONNECTION_BY_IP = 3

    executors = []
    # 以下代码应该成功调用没有报错
    for i in range(5):
        loc_executor = EndpointExecutor("pytest", tbl_mgr, new_ctx())
        # 使用localhost ip地址让连接flood检测不报错
        await loc_executor.initialize(f"localhost")
        executors.append(loc_executor)

    for loc_executor in executors:
        await loc_executor.terminate()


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


# ============ 收发频率上限（CLIENT_SEND_LIMITS / SERVER_SEND_LIMITS） ============
# 每档 [n, t] 是一个令牌桶：最多连发 n 条、每秒补回 n/t 条，算法本身见 test_flood_limits.py。这里测接线：档位
# 现读 ctx 上的、收发两边各算各的、超限记警告


def _flood_checker(client_limits=(), server_limits=()):
    """造一个用假时钟（t=1000 起）的 FloodChecker 和配了档位的 ctx；返回改时钟的函数"""
    from fixtures.contexts import make_ctx

    clock = [1000.0]
    ctx = make_ctx()
    ctx.configure(
        [list(tier) for tier in client_limits],
        [list(tier) for tier in server_limits],
        0,
        0,
    )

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


def test_send_limit_not_reached():
    """每个桶都还有令牌：不断开"""
    checker, ctx, set_time = _flood_checker(server_limits=[[10, 1], [30, 5]])
    checker.sent(10)
    assert checker.send_limit_reached(ctx, "test") is False
    # 1 秒后第一档补满 10 个，第二档补回 6 个、还剩 26 个
    set_time(1001)
    checker.sent(10)
    assert checker.send_limit_reached(ctx, "test") is False


def test_send_limit_reached_in_any_tier(caplog):
    """任何一档透支就判为订阅攻击，并记警告"""
    checker, ctx, set_time = _flood_checker(server_limits=[[10, 1], [30, 5]])
    checker.sent(11)
    assert checker.send_limit_reached(ctx, "Websocket.push") is True
    assert "可能是订阅攻击" in caplog.text and "Websocket.push" in caplog.text

    # 每秒发 10 条：第一档每秒都补满，第二档每秒只补回 6 个，净亏 4 个，第 7 秒透支
    checker, ctx, set_time = _flood_checker(server_limits=[[10, 1], [30, 5]])
    for sec in range(6):
        set_time(1000 + sec)
        checker.sent(10)
        assert checker.send_limit_reached(ctx, "test") is False
    set_time(1006)
    checker.sent(10)
    assert checker.send_limit_reached(ctx, "test") is True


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
    checker, ctx, set_time = _flood_checker(
        client_limits=TEMPLATE_LIMITS, server_limits=TEMPLATE_LIMITS
    )
    for sec in range(1000):
        set_time(1000 + sec)
        checker.received()
        checker.sent()
        assert checker.recv_limit_reached(ctx, "test") is False
        assert checker.send_limit_reached(ctx, "test") is False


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


def test_recv_and_send_are_counted_separately():
    checker, ctx, _set_time = _flood_checker(
        client_limits=[[10, 1]], server_limits=[[10, 1]]
    )
    checker.received(10)
    assert checker.recv_limit_reached(ctx, "test") is False
    checker.sent(10)
    assert checker.send_limit_reached(ctx, "test") is False
    checker.received()
    assert checker.recv_limit_reached(ctx, "test") is True


def test_limits_disabled_without_tiers():
    """没配 CLIENT_SEND_LIMITS / SERVER_SEND_LIMITS 时不限"""
    checker, ctx, _set_time = _flood_checker()
    checker.received(1_000_000)
    checker.sent(1_000_000)
    assert checker.recv_limit_reached(ctx, "test") is False
    assert checker.send_limit_reached(ctx, "test") is False
