#  """
#  @author: Heerozh (Zhang Jianhao)
#  @copyright: Copyright 2024, Heerozh. All rights reserved.
#  @license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
#  @email: heeroz@gmail.com
#  """

import logging
import asyncio

import numpy as np

import hetu


logger = logging.getLogger("HeTu.root")


# ============================


# 首先定于game_short_name的namespace，让CONFIG_TEMPLATE.yml能启动
@hetu.define_endpoint(namespace="game_short_name")
async def do_nothing(ctx: hetu.EndpointContext, sleep):
    pass


# ============================


@hetu.define_endpoint(namespace="pytest", permission=hetu.Permission.EVERYBODY)
async def login(ctx: hetu.SystemContext, user_id, kick_logged_in=True):
    ok, reason = await hetu.elevate(ctx, user_id, kick_logged_in)
    return hetu.ResponseToClient({"id": ctx.caller})


# ============================


@hetu.define_component(namespace="pytest", force=True, permission=hetu.Permission.OWNER)
class RLSComp(hetu.BaseComponent):
    # 客户端测试（含 SDK）要在 OWNER 表上做区间查询、只拿到自己的行，开放 range
    owner: np.int64 = hetu.property_field(0, unique=True, client_query="range")
    value: np.int32 = hetu.property_field(100)


@hetu.define_system(
    namespace="pytest",
    components=(RLSComp,),
    permission=hetu.Permission.USER,
    call_lock=True,
)
async def add_rls_comp_value(ctx: hetu.SystemContext, value):
    async with ctx.repo[RLSComp].upsert(owner=ctx.caller) as row:
        row.value += value
    return row.value


@hetu.define_system(
    namespace="pytest", components=(RLSComp,), permission=hetu.Permission.USER
)
async def test_rls_comp_value(ctx: hetu.SystemContext, value):
    row = await ctx.repo[RLSComp].get(owner=ctx.caller)
    assert row
    print("test_rls_comp_value", row, value)
    assert row.value == value


@hetu.define_system(
    namespace="pytest", components=(RLSComp,), permission=hetu.Permission.USER
)
async def crashing_system(ctx: hetu.SystemContext):
    # 测试用：故意抛普通异常，触发 executor.execute_ 的 except 路径
    # （区别于 ClientReject 软拒绝），用于验证 debug 模式 err 帧透传真实原因。
    raise RuntimeError("boom for test")


@hetu.define_system(
    namespace="pytest",
    permission=hetu.Permission.EVERYBODY,
    depends=("create_future_call:copy1",),
)
async def add_rls_comp_value_future(ctx: hetu.SystemContext, value, recurring):
    return await ctx.depend["create_future_call:copy1"](
        ctx, -1, "add_rls_comp_value", value, timeout=10, recurring=recurring
    )


@hetu.define_system(
    namespace="pytest",
    permission=hetu.Permission.EVERYBODY,
    depends=("ensure_future_call:copy1",),
)
async def ensure_rls_comp_value_future(ctx: hetu.SystemContext, key, value, recurring):
    return await ctx.depend["ensure_future_call:copy1"](
        ctx, key, -1, "add_rls_comp_value", value, timeout=10, recurring=recurring
    )


@hetu.define_system(
    namespace="pytest",
    permission=hetu.Permission.EVERYBODY,
    depends=("cancel_future_call:copy1",),
)
async def cancel_rls_comp_value_future(ctx: hetu.SystemContext, key):
    return await ctx.depend["cancel_future_call:copy1"](ctx, key)


# --------- ctx.timestamp 测试用（endpoint / system / 未来调用 三条路径）---------

# 测试用：记录每次System执行时看到的ctx.timestamp。未来调用是后台执行、返回值拿不到，
# 所以用模块变量把System内部看到的值带出来（app.py每个test都会reload，不会跨test污染）
CTX_TIMESTAMPS: list[float] = []


@hetu.define_endpoint(namespace="pytest", permission=hetu.Permission.EVERYBODY)
async def report_ctx_timestamp(ctx: hetu.EndpointContext):
    """测试用：纯Endpoint，返回自己看到的ctx.timestamp"""
    return float(ctx.timestamp)


@hetu.define_system(
    namespace="pytest",
    components=(RLSComp,),
    permission=hetu.Permission.EVERYBODY,
    call_lock=True,
)
async def record_ctx_timestamp(ctx: hetu.SystemContext):
    """测试用：记录并返回System内看到的ctx.timestamp（可被客户端调用，也可作未来调用目标）"""
    CTX_TIMESTAMPS.append(float(ctx.timestamp))
    return float(ctx.timestamp)


@hetu.define_system(
    namespace="pytest",
    permission=hetu.Permission.EVERYBODY,
    depends=("create_future_call:copy1",),
)
async def record_ctx_timestamp_future(ctx: hetu.SystemContext):
    """测试用：创建一个1秒后执行record_ctx_timestamp的未来调用"""
    return await ctx.depend["create_future_call:copy1"](
        ctx, -1, "record_ctx_timestamp", timeout=10, recurring=False
    )


# ---------------------------------


@hetu.define_system(
    namespace="pytest",
    permission=hetu.Permission.USER,
    depends=("add_rls_comp_value:copy1",),
)
async def add_rls_comp_value_copy(ctx: hetu.SystemContext, value):
    return await ctx.depend["add_rls_comp_value:copy1"](ctx, value)


@hetu.define_system(
    namespace="pytest",
    permission=hetu.Permission.USER,
    depends=("test_rls_comp_value:copy1",),
)
async def test_rls_comp_value_copy(ctx: hetu.SystemContext, value):
    return await ctx.depend["test_rls_comp_value:copy1"](ctx, value)


# --------- Sandbox 序列化层测试用 System ---------


@hetu.define_system(
    namespace="pytest", components=(RLSComp,), permission=hetu.Permission.EVERYBODY
)
async def echo_response(ctx: hetu.SystemContext, payload):
    """测试用：把 payload 原样包进 ResponseToClient，用于验证序列化层往返。"""
    return hetu.ResponseToClient(payload)


@hetu.define_system(
    namespace="pytest", components=(RLSComp,), permission=hetu.Permission.USER
)
async def get_rls_value_unsafe(ctx: hetu.SystemContext):
    """测试用：故意直接返回 numpy 组件字段（未 int() 转换），模拟会在 wire 上崩的写法。"""
    row = await ctx.repo[RLSComp].get(owner=ctx.caller)
    return hetu.ResponseToClient(row.value)


# ============================


@hetu.define_component(namespace="pytest", force=True)
class IndexComp1(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0, unique=True, client_query="range")
    value: float = hetu.property_field(0, index=True, client_query="range")


@hetu.define_component(namespace="pytest", force=True)
class IndexComp2(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0, unique=True)
    name: str = hetu.property_field("", unique=True, dtype="U8")


# --------- 整表订阅测试用：公开的"所有玩家名字"表 ---------


@hetu.define_component(
    namespace="pytest", force=True, permission=hetu.Permission.EVERYBODY, table_sub=True
)
class PublicNames(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0, unique=True, client_query="range")
    name: str = hetu.property_field("", dtype="U16")


@hetu.define_component(
    namespace="pytest", force=True, permission=hetu.Permission.EVERYBODY, table_sub=True
)
class PublicConfig(hetu.BaseComponent):
    key: str = hetu.property_field("", unique=True, dtype="U16")
    value: np.int32 = hetu.property_field(0)


@hetu.define_system(
    namespace="pytest",
    components=(PublicNames, PublicConfig),
    permission=hetu.Permission.EVERYBODY,
)
async def set_public_name(ctx: hetu.SystemContext, owner, name):
    """测试用：改名。name为空则删除该行"""
    if name == "":
        row = await ctx.repo[PublicNames].get(owner=owner)
        if row is not None:
            ctx.repo[PublicNames].delete(row.id)
        return
    async with ctx.repo[PublicNames].upsert(owner=owner) as row:
        row.name = name


# --------- headless（无服务器进程表直读写）测试用 ---------


@hetu.define_component(namespace="pytest", force=True)
class HeadlessCommand(hetu.BaseComponent):
    """游戏服务器写、headless 进程轮询读的命令队列"""

    system_id: np.int64 = hetu.property_field(0, index=True)
    seq: np.int64 = hetu.property_field(0)
    created_at: np.float64 = hetu.property_field(0, index=True)
    payload: str = hetu.property_field("", dtype="U32")


# core namespace：不被任何 app System 引用也会建簇 / 建表，镜像生产里 headless 三张表的定义方式
@hetu.define_component(namespace="core", force=True)
class HeadlessSim(hetu.BaseComponent):
    """headless 进程与服务器双向读写的租约 / 状态行"""

    system_id: np.int64 = hetu.property_field(0, unique=True)
    epoch: np.int64 = hetu.property_field(0)
    owner_host: str = hetu.property_field("", dtype="U64")


@hetu.define_system(
    namespace="pytest",
    permission=hetu.Permission.ADMIN,
    components=(HeadlessCommand, HeadlessSim),  # 同时引用 → 两表同簇
)
async def push_headless_command(
    ctx: hetu.SystemContext, system_id, seq, created_at, payload=""
):
    """服务器侧写一条命令，返回行 id"""
    row = HeadlessCommand.new_row()
    row.system_id = system_id
    row.seq = seq
    row.created_at = created_at
    row.payload = payload
    await ctx.repo[HeadlessCommand].insert(row)
    return int(row.id)


@hetu.define_system(
    namespace="pytest", permission=hetu.Permission.ADMIN, components=(HeadlessSim,)
)
async def bump_headless_sim(ctx: hetu.SystemContext, system_id, host=""):
    """服务器侧预建 / 更新租约行（epoch + 1），返回行 id"""
    async with ctx.repo[HeadlessSim].upsert(system_id=system_id) as row:
        row.epoch += 1
        if host:
            row.owner_host = host
    return int(row.id)


@hetu.define_system(
    namespace="pytest",
    permission=hetu.Permission.USER,
    components=(IndexComp1, IndexComp2),
)
async def create_row(ctx: hetu.SystemContext, owner, v1, v2):
    row1 = IndexComp1.new_row()
    row1.value = v1
    row1.owner = owner
    await ctx.repo[IndexComp1].insert(row1)

    async with ctx.repo[IndexComp2].upsert(owner=owner) as row2:
        row2.name = f"User_{v2}"


@hetu.define_system(
    namespace="pytest",
    permission=hetu.Permission.USER,
    components=(IndexComp1,),
)
async def client_index_upsert_test(ctx: hetu.SystemContext, owner, v1):
    async with ctx.repo[IndexComp1].upsert(owner=owner) as row:
        row.value = v1


# 测试bug用
@hetu.define_system(
    namespace="pytest",
    permission=hetu.Permission.USER,
    components=(IndexComp2,),
)
async def create_row_2_upsert(ctx, owner, v2):
    # 连续upsert 2次同样的数据，因为内容相同，第二次不应该违反unique
    async with ctx.repo[IndexComp2].upsert(owner=owner) as row:
        row.name = f"User_{v2}"
    async with ctx.repo[IndexComp2].upsert(owner=owner) as row:
        row.name = f"User_{v2}"


@hetu.define_system(
    namespace="pytest",
    components=(RLSComp, IndexComp1, IndexComp2),
    permission=hetu.Permission.USER,
    depends=(add_rls_comp_value,),
)
async def composer_system(ctx: hetu.SystemContext):
    rls_comp_value = await add_rls_comp_value(ctx, 10)

    await asyncio.sleep(0.1)

    self_comp1 = await ctx.repo[IndexComp1].get(owner=ctx.caller)
    self_comp2 = await ctx.repo[IndexComp2].get(owner=ctx.caller)
    assert self_comp1 and self_comp2

    targets1 = await ctx.repo[IndexComp1].range(
        "value", self_comp1.value - 10, self_comp1.value + 10
    )
    targets2 = await ctx.repo[IndexComp2].range("name", self_comp2.name, "[User_d")
    targets_id = set(targets1.owner) & set(targets2.owner)

    for target_id in targets_id:
        target = await ctx.repo[IndexComp2].get(owner=target_id)
        assert target
        logger.info(f"[{target.name}]")


# ============================


@hetu.define_system(
    namespace="pytest",
    permission=hetu.Permission.EVERYBODY,
    components=(IndexComp1,),
)
async def race_upsert(ctx: hetu.SystemContext, sleep):
    async with ctx.repo[IndexComp1].upsert(owner=3) as row:
        print(ctx, "race_upsert get", row)
        await asyncio.sleep(sleep)
        row.value = sleep


@hetu.define_system(
    namespace="pytest",
    permission=hetu.Permission.EVERYBODY,
    components=(IndexComp1,),
)
async def race_range(ctx: hetu.SystemContext, sleep):
    _rows = await ctx.repo[IndexComp1].range(owner=(3, 3))
    await asyncio.sleep(sleep)
    _rows[0].value = sleep
    await ctx.repo[IndexComp1].update(_rows[0])


@hetu.define_system(
    namespace="pytest",
    components=(IndexComp1,),
)
async def uncallable(ctx: hetu.SystemContext, sleep):
    assert False


# ============================


@hetu.define_component(namespace="pytest", force=True, permission=hetu.Permission.ADMIN)
class DisconnectRecord(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0, unique=True)
    count: np.int32 = hetu.property_field(0)


@hetu.define_system(
    namespace="pytest",
    components=(DisconnectRecord,),
    permission=None,
)
async def on_disconnect(ctx: hetu.SystemContext):
    if not ctx.caller:
        return
    async with ctx.repo[DisconnectRecord].upsert(owner=ctx.caller) as row:
        row.count += 1


@hetu.define_system(
    namespace="pytest",
    components=(DisconnectRecord,),
    permission=hetu.Permission.EVERYBODY,
)
async def get_disconnect_count(ctx: hetu.SystemContext, owner):
    row = await ctx.repo[DisconnectRecord].get(owner=owner)
    return hetu.ResponseToClient(int(row.count) if row is not None else 0)


@hetu.define_system(
    namespace="pytest", components=(RLSComp,), permission=hetu.Permission.USER
)
@hetu.rate_limit(times=1, per=100)
async def rate_limited_add(ctx: hetu.SystemContext, value):
    async with ctx.repo[RLSComp].upsert(owner=ctx.caller) as row:
        row.value += value
    return row.value


async def _reject_when_negative(ctx, value):
    if value < 0:
        raise hetu.ClientReject("NEGATIVE")


@hetu.define_system(
    namespace="pytest", components=(RLSComp,), permission=hetu.Permission.USER
)
@hetu.guard(_reject_when_negative)
async def guarded_add(ctx: hetu.SystemContext, value):
    async with ctx.repo[RLSComp].upsert(owner=ctx.caller) as row:
        row.value += value
    return row.value


# ============================
# 自定义HTTP端点：和HeTu数据无关的普通web请求（见 hetu/webext.py）


@hetu.define_route("/webext-test/{name}")
async def webext_test_download(request):
    # 在处理函数里才 import：好些测试会加载这个 app 文件，它们的进程不该因此加载 aiohttp
    from aiohttp import web

    return web.Response(text=f"downloaded {request.match_info['name']}")
