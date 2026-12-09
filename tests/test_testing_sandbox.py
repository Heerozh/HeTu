"""hetu.testing.Sandbox 自测（dogfood）。

用现成的 tests/app.py（namespace="pytest"）验证 Sandbox 与既有 fixture 等价：
进程内 SQLite 临时文件跑 System、读回组件行。
"""

import asyncio

import app
import msgspec
import pytest

import hetu
from hetu.testing import CallRejected, ConnectionClosed, Sandbox, sandbox_fixture

# sandbox_fixture 工厂：每个测试产出一个建好表的 Sandbox
sandbox = sandbox_fixture("pytest", app)


@pytest.fixture(autouse=True)
def _restore_app_clusters(test_app):
    """每个 sandbox 测试前重建干净的 app.py "pytest" 注册表，保证顺序无关。

    Sandbox 默认走 build-once 路径（reload_app=False），仅靠
    `get_clusters("pytest") is None` 判断是否需要构建，无法察觉同名 namespace 已被
    换成另一套 System。HeTu 自身测试套件共享进程级单件，前序测试（如
    test_system_startup 用 new_clusters_env 清空后以自己的 inline System 重建同名
    "pytest"）会留下被污染的构建，于是 Sandbox 复用它，导致
    `add_rls_comp_value` 等找不到。复用 test_app（清空+reload app+build "pytest"）在
    每个 sandbox 测试前恢复正确环境。
    """
    return None


async def test_sandbox_call_and_get(tmp_path):
    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        # add_rls_comp_value 返回普通值 row.value（未包 ResponseToClient），
        # 在 wire 上被无视为 "ok"
        ret = await sb.call_system("add_rls_comp_value", 9, caller=1234)
        assert ret == "ok"

        # raw=True 拿到 System 原始返回值（numpy 标量），便于断言内部计算结果
        ret_raw = await sb.call_system("add_rls_comp_value", 1, caller=1234, raw=True)
        assert ret_raw == 110

        # 用字符串名读回组件行
        row = await sb.must_get("RLSComp", owner=1234)
        assert row.value == 110


async def test_sandbox_range(tmp_path):
    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        # create_row(owner, v1=value, v2=name后缀)；IndexComp1.value 是索引字段
        await sb.call_system("create_row", 10, 1.0, "a", caller=10)
        await sb.call_system("create_row", 11, 2.0, "b", caller=11)
        await sb.call_system("create_row", 12, 3.0, "c", caller=12)

        # 闭区间 [1.0, 2.0] 应命中 owner 10、11 两行
        rows = await sb.range("IndexComp1", "value", 1.0, 2.0)
        assert len(rows) == 2
        assert set(rows.owner.tolist()) == {10, 11}


async def test_sandbox_flush(tmp_path):
    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        await sb.call_system("add_rls_comp_value", 5, caller=777)
        assert (await sb.must_get("RLSComp", owner=777)).value == 105

        await sb.flush()
        # flush 后所有组件表数据被清空
        assert await sb.get("RLSComp", owner=777) is None


async def test_sandbox_response_to_client_roundtrip(tmp_path):
    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        # on_disconnect(permission=None) 给 DisconnectRecord.count +1
        await sb.call_system("on_disconnect", caller=2001)
        # get_disconnect_count 返回 ResponseToClient(int)，默认走 framing+msgpack
        # 往返，返回客户端实际收到的裸 message
        resp = await sb.call_system("get_disconnect_count", 2001, caller=0)
        assert resp == 1

        # raw=True 仍拿到原始 ResponseToClient 对象
        resp_raw = await sb.call_system(
            "get_disconnect_count", 2001, caller=0, raw=True
        )
        assert isinstance(resp_raw, hetu.ResponseToClient)
        assert resp_raw.message == 1


async def test_sandbox_call_rejects_unserializable_payload(tmp_path):
    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        await sb.call_system("add_rls_comp_value", 5, caller=42)
        # get_rls_value_unsafe 直接返回 numpy 组件字段，msgpack 编不了，默认路径应在
        # call 处抛 TypeError（与生产 wire 一致），而不是悄悄通过
        with pytest.raises(TypeError):
            await sb.call_system("get_rls_value_unsafe", caller=42)
        # raw=True 跳过序列化校验，仍能拿到裸 ResponseToClient
        resp = await sb.call_system("get_rls_value_unsafe", caller=42, raw=True)
        assert isinstance(resp, hetu.ResponseToClient)


async def test_sandbox_call_roundtrips_payload_shape(tmp_path):
    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        # tuple 经 msgpack 往返变成 list（与 client 实际收到的一致）
        assert await sb.call_system("echo_response", (1, 2, 3), caller=0) == [1, 2, 3]
        # dict payload 原样往返
        assert await sb.call_system(
            "echo_response", {"ok": True, "v": 7}, caller=0
        ) == {
            "ok": True,
            "v": 7,
        }
        # raw=True 保留原始 tuple，不做往返
        resp = await sb.call_system("echo_response", (1, 2, 3), caller=0, raw=True)
        assert resp.message == (1, 2, 3)


async def test_sandbox_fixture_factory(sandbox):
    # 直接使用工厂产出的 fixture（已建好表）
    await sandbox.call_system("add_rls_comp_value", 3, caller=555)
    assert (await sandbox.get("RLSComp", owner=555)).value == 103


def test_sandbox_used_from_another_event_loop(tmp_path):
    """sandbox_fixture 用更大的 scope 时，fixture 与测试常常不在同一个事件循环里（pytest-asyncio
    默认 fixture 的 loop 跟 fixture 的 scope、测试一个一个 loop）：建在前一个 loop 里的 Sandbox
    要能在后一个 loop 里照常调用"""
    fixture_loop, test_loop = asyncio.new_event_loop(), asyncio.new_event_loop()
    try:
        sb = fixture_loop.run_until_complete(
            Sandbox.create("pytest", app, db_path=str(tmp_path / "t.sqlite3"))
        )
        try:
            test_loop.run_until_complete(
                sb.call_system("add_rls_comp_value", 3, caller=555)
            )
            row = test_loop.run_until_complete(sb.get("RLSComp", owner=555))
            assert row is not None and row.value == 103
        finally:
            test_loop.run_until_complete(sb.aclose())
    finally:
        fixture_loop.close()
        test_loop.close()


def test_sandbox_codec_parity_with_server_pipeline():
    # 守卫：Sandbox 的序列化 codec 必须与 server pipeline 的 jsonb 层零漂移。
    # 若哪天 jsonb.py 改了 codec 配置（如加 enc_hook），本测试会失败提醒同步。
    from hetu.server.pipeline.jsonb import JSONBinaryLayer

    layer = JSONBinaryLayer()
    sandbox_encoder = msgspec.msgpack.Encoder()
    for frame in (["rsp", "ok"], ["rsp", {"a": 1, "b": [1, 2, 3]}], ["rsp", 109]):
        assert sandbox_encoder.encode(frame) == layer.encode(None, frame)


async def test_sandbox_insert_and_get(tmp_path):
    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        # 只给关心的字段，其余走组件默认；返回自动生成的雪花 id
        rid = await sb.insert(app.RLSComp, owner=1001, value=42)
        assert rid > 0
        row = await sb.must_get("RLSComp", owner=1001)
        assert row.value == 42
        assert int(row.id) == rid

        # 未指定的字段保留组件默认值（RLSComp.value 默认 100）
        await sb.insert(app.RLSComp, owner=1002)
        assert (await sb.must_get("RLSComp", owner=1002)).value == 100


async def test_sandbox_insert_explicit_id_and_bad_field(tmp_path):
    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        # 指定 id，返回值即该 id，可按 owner 读回核对
        rid = await sb.insert(app.RLSComp, owner=1003, value=7, id=12345)
        assert rid == 12345
        assert int((await sb.must_get("RLSComp", owner=1003)).id) == 12345

        # 未知字段报错
        with pytest.raises(ValueError):
            await sb.insert(app.RLSComp, owner=1004, nope=1)
        # _version 由引擎管理，不能设置
        with pytest.raises(ValueError):
            await sb.insert(app.RLSComp, owner=1005, _version=3)


async def test_sandbox_upsert_insert_then_update(tmp_path):
    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        # 不存在 → 插入（锚点 owner 自动落到新行），退出 with 自动 commit
        async with sb.upsert(app.RLSComp, owner=2001) as row:
            row.value = 55
        seeded = await sb.must_get("RLSComp", owner=2001)
        assert seeded.value == 55
        assert seeded.owner == 2001

        # 已存在 → 更新同一行
        async with sb.upsert(app.RLSComp, owner=2001) as row:
            row.value = 99
        assert (await sb.must_get("RLSComp", owner=2001)).value == 99


async def test_sandbox_range_kwarg_matches_positional(tmp_path):
    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        await sb.insert(app.IndexComp1, owner=10, value=1.0)
        await sb.insert(app.IndexComp1, owner=11, value=2.0)
        await sb.insert(app.IndexComp1, owner=12, value=3.0)

        # 位置参数形式（现状）与 kwarg 区间形式（对齐 repo.range）等价
        pos = await sb.range("IndexComp1", "value", 1.0, 2.0)
        kw = await sb.range("IndexComp1", value=(1.0, 2.0))
        assert set(pos.owner.tolist()) == set(kw.owner.tolist()) == {10, 11}


async def test_sandbox_count(tmp_path):
    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        await sb.insert(app.IndexComp1, owner=10, value=1.0)
        await sb.insert(app.IndexComp1, owner=11, value=2.0)
        await sb.insert(app.IndexComp1, owner=12, value=3.0)

        # 位置参数与 kwarg 区间两种写法，同 range；组件可传类或名字
        assert await sb.count("IndexComp1", "value", 1.0, 2.0) == 2
        assert await sb.count(app.IndexComp1, value=(1.0, 2.0)) == 2
        # 开区间：value > 1.0
        assert await sb.count("IndexComp1", value=("(1.0", float("inf"))) == 2
        # 点查（_right 省略）
        assert await sb.count("IndexComp1", "owner", 12) == 1
        assert await sb.count("IndexComp1", "owner", 13) == 0
        # 只收关键字的 phantom_check 照样透传
        assert await sb.count("IndexComp1", value=(1.0, 2.0), phantom_check=False) == 2


async def test_sandbox_call_reaches_plain_endpoint(tmp_path):
    # call 走 endpoint 正常路径：能调到纯 @define_endpoint（login），这是 call_system
    # 调不到的（login 不是 System）。login 是 EVERYBODY endpoint，内部 elevate(user_id)
    # 后返回 ResponseToClient({"id": caller})，应原样（经 msgpack 往返）返回。
    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        assert await sb.call("login", 1234) == {"id": 1234}


async def test_sandbox_call_user_endpoint_as_caller(tmp_path):
    # call(caller=1234) 先建连接 + elevate 模拟已登录，再走 USER 权限的 system-endpoint，
    # 且 alive_checker 能在 SQLite 上查到 conn.owner==caller 放行。
    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        # add_rls_comp_value 返回普通 int（非 ResponseToClient）→ wire 上是 "ok"
        assert await sb.call("add_rls_comp_value", 9, caller=1234) == "ok"
        # 系统确实以 caller=1234 执行了：RLSComp.value 默认 100 + 9 = 109
        assert (await sb.must_get("RLSComp", owner=1234)).value == 109


async def test_sandbox_call_soft_reject_raises(tmp_path):
    # guarded_add 带 @guard：value<0 时 guard raise ClientReject("NEGATIVE")，走 endpoint
    # 路径应转成 rej 帧 → call 抛 CallRejected，code 与客户端收到的一致。
    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        with pytest.raises(CallRejected) as exc_info:
            await sb.call("guarded_add", -5, caller=1234)
        assert exc_info.value.code == "NEGATIVE"
        # 软拒绝不落库：RLSComp 未被创建/修改
        assert await sb.get("RLSComp", owner=1234) is None


async def test_sandbox_call_denied_raises_connection_closed(tmp_path):
    # 匿名连接（caller=0）调 USER 权限 endpoint → 服务器判非法、会关连接 → call 抛
    # ConnectionClosed（对应客户端实际被断开）。
    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        with pytest.raises(ConnectionClosed):
            await sb.call("add_rls_comp_value", 9)  # 无 caller → 匿名，USER 不放行


async def test_sandbox_call_as_group(tmp_path):
    # call(group=...) 模拟 GM / admin 连接：连接组按给的值走权限检查，endpoint 里的 ctx 也看得到；
    # 不给 group 是普通连接，GM 端点不放行
    from hetu.common import Permission
    from hetu.endpoint.definer import EndpointDefines

    async def ep_gm_only(ctx):
        return hetu.ResponseToClient({"gm": ctx.is_gm(), "group": ctx.group})

    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        EndpointDefines().add("pytest", ep_gm_only, True, Permission.GM)
        with pytest.raises(ConnectionClosed):
            await sb.call("ep_gm_only", caller=1234)
        assert await sb.call("ep_gm_only", caller=1234, group="gm") == {
            "gm": True,
            "group": "gm",
        }
        # GM 要已登录；admin 不用
        with pytest.raises(ConnectionClosed):
            await sb.call("ep_gm_only", group="gm")
        assert (await sb.call("ep_gm_only", group="admin"))["group"] == "admin"


async def test_sandbox_call_unknown_endpoint_raises_connection_closed(tmp_path):
    # permission=None 的 System（on_disconnect）不会生成 endpoint → 走 call 时 endpoint
    # 不存在 → 同样判非法、关连接。这与权限不符是 execute_check 里的不同分支。
    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        with pytest.raises(ConnectionClosed):
            await sb.call("on_disconnect", caller=2001)


async def test_sandbox_reload_app(tmp_path):
    # reload_app=True：清空注册表 + importlib.reload(app) + 重建，从任意状态都能跑
    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create(
        "pytest", app, db_path=str(db), reload_app=True
    ) as sb:
        await sb.call_system("add_rls_comp_value", 7, caller=99)
        assert (await sb.must_get("RLSComp", owner=99)).value == 107


async def test_sandbox_second_namespace_repoints_main(tmp_path):
    """多游戏包共享测试进程的回归（uv workspace 全仓 pytest 实况）：

    各包 conftest 在**收集期**就 import 各自 app → 两个 namespace 的原始定义共存注册；
    首个 Sandbox 构建时 build_clusters 会把**所有** namespace 的簇一次建齐，于是第二个
    namespace 的 Sandbox.create 命中"已构建"跳过支——但 main 快速表仍指向首建者，
    call_system 的单参 get_system 查 main 表 → ValueError: 不存在的System。
    修复 = 跳过支里检测 main 不符时 SystemClusters().switch_main(namespace) 仅重指
    （定义/簇按 namespace 隔离共存，无需清表重建）。"""
    import importlib

    from hetu.data.component import ComponentDefines
    from hetu.endpoint.definer import EndpointDefines
    from hetu.system import SystemClusters

    # 干净起点：与 Sandbox 脏恢复同款重置（单文件 app 的 reload 可靠）
    ComponentDefines().clear_()
    EndpointDefines()._clear()
    SystemClusters()._clear()
    importlib.reload(app)

    # 模拟"另一个游戏包在收集期已注册"：第二 namespace 的定义在首建**之前**注册
    import numpy as np

    @hetu.define_component(
        namespace="mm2", force=True, permission=hetu.Permission.OWNER
    )
    class MM2Comp(hetu.BaseComponent):
        owner: np.int64 = hetu.property_field(0, unique=True)
        value: np.int32 = hetu.property_field(0)

    @hetu.define_system(
        namespace="mm2", components=(MM2Comp,), permission=hetu.Permission.USER
    )
    async def mm2_set(ctx: hetu.SystemContext, value):
        async with ctx.repo[MM2Comp].upsert(owner=ctx.caller) as row:
            row.value = value

    # 先建 A（"pytest"）——build_clusters 顺带把 mm2 的簇也建了，main 指向 pytest
    sb1 = await Sandbox.create("pytest", app, db_path=str(tmp_path / "a.sqlite3"))
    await sb1.aclose()
    assert SystemClusters().get_clusters("mm2") is not None  # 顺带构建的前提成立

    # 再建 B（"mm2"）：修复前此处 call_system 抛 ValueError: 不存在的System
    async with await Sandbox.create(
        "mm2", app, db_path=str(tmp_path / "b.sqlite3")
    ) as sb2:
        await sb2.call_system("mm2_set", 42, caller=7)
        assert (await sb2.must_get("MM2Comp", owner=7)).value == 42

    # 回切 A 也要正常（双向重指，模拟包间交错）
    async with await Sandbox.create(
        "pytest", app, db_path=str(tmp_path / "c.sqlite3")
    ) as sb3:
        assert await sb3.call_system("add_rls_comp_value", 1, caller=5, raw=True) == 101


async def test_sandbox_is_a_headless_client(tmp_path):
    """Sandbox 基于 hetu.headless.HeadlessClient：sb.client 暴露多表事务 / Table，
    与 Sandbox 自己的 insert/get 看到同一份数据；Sandbox 允许自动发号。"""
    from hetu.headless import HeadlessClient

    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        assert isinstance(sb.client, HeadlessClient)
        assert sb.client.instance == sb.instance_name
        assert sb.client.backend is sb.backend

        # 同簇多表事务（HeadlessCommand / HeadlessSim 被 push_headless_command 同时引用）
        async with sb.client.session(app.HeadlessCommand, app.HeadlessSim) as s:
            cmd = app.HeadlessCommand.new_row()  # Sandbox 已初始化雪花，可自动发号
            cmd.system_id, cmd.seq, cmd.created_at = 1, 1, 1.0
            await s[app.HeadlessCommand].insert(cmd)
            async with s[app.HeadlessSim].upsert(system_id=1) as sim:  # 允许发号新建
                sim.owner_host = "sandbox"
        assert (await sb.must_get(app.HeadlessSim, system_id=1)).owner_host == "sandbox"
        assert len(await sb.range(app.HeadlessCommand, "created_at", 0.0, 2.0)) == 1

        # 跨簇仍然报错；Table 与 tbl_mgr 的一致
        with pytest.raises(ValueError):
            sb.client.session(app.HeadlessCommand, app.PublicNames)
        tbl = sb.client.table(app.HeadlessSim)
        server_tbl = sb.tbl_mgr.get_table(app.HeadlessSim)
        assert server_tbl is not None
        assert tbl.cluster_id == server_tbl.cluster_id


async def test_sandbox_call_as_caller_inserts_and_deletes_connection_row(
    monkeypatch, tmp_path
):
    """
    Sandbox.call(caller=…) 和生产路径一样：登录（elevate）时插入本连接的 Connection 行、owner 是 caller，调用完删掉；
    caller=0 的匿名调用不落行，也不删（设计稿 2026-11-29-lazy-connection-row §3.1）
    """
    from hetu.data.backend.base import RowFormat
    from hetu.endpoint import connection
    from hetu.endpoint import executor as executor_module

    db = tmp_path / "t.sqlite3"
    async with await Sandbox.create("pytest", app, db_path=str(db)) as sb:
        owners_before_delete: list[int | None] = []
        del_connection = executor_module.del_connection

        async def spying_del(tbl_mgr, connection_id, **kwargs):
            table = tbl_mgr.get_table(connection.Connection)
            row = await table.backend.master.get(table, connection_id, RowFormat.STRUCT)
            owners_before_delete.append(None if row is None else int(row.owner))
            await del_connection(tbl_mgr, connection_id, **kwargs)

        monkeypatch.setattr(executor_module, "del_connection", spying_del)
        table = sb.tbl_mgr.get_table(connection.Connection)
        assert table is not None

        await sb.call("report_ctx_timestamp", caller=1234)
        assert owners_before_delete == [1234]
        assert len(await table.servant_range("id", 0, float("inf"), limit=10)) == 0

        await sb.call("report_ctx_timestamp")
        assert owners_before_delete == [1234]
        assert len(await table.servant_range("id", 0, float("inf"), limit=10)) == 0
