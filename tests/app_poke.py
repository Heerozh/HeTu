"""
hetu.poke / on_poke 的测试应用（tests/test_poke.py、tests/test_poke_ws.py 用）。

单独一个文件，不放进 tests/app.py：那个文件很多测试共用，定义了 on_poke 的话，那些测试里登录过的连接都会多订一个频道、
登录后多跑一次 on_poke。
"""

import asyncio
import time

import numpy as np

import hetu


@hetu.define_component(namespace="pytest", force=True, permission=hetu.Permission.ADMIN)
class PokeMember(hetu.BaseComponent):
    """用户的归属（军团号），以及 on_poke 在测试里的行为"""

    owner: np.int64 = hetu.property_field(0, unique=True)
    legion: np.int64 = hetu.property_field(0)
    # on_poke 的行为：0 正常；1 抛错；2 在事务里先等 hold 秒再记；3 把 user_data 整个换掉、改 group
    mode: np.int32 = hetu.property_field(0)
    hold: np.double = hetu.property_field(0)


@hetu.define_component(namespace="pytest", force=True, permission=hetu.Permission.ADMIN)
class PokeRecord(hetu.BaseComponent):
    """on_poke 每跑一次记一笔：跑在哪条连接、以谁的身份、看到的 user_data"""

    owner: np.int64 = hetu.property_field(0, unique=True)
    count: np.int32 = hetu.property_field(0)
    connection_id: np.int64 = hetu.property_field(0)
    tag: str = hetu.property_field("", dtype="U16")
    legion: np.int64 = hetu.property_field(0)
    ran_at: np.double = hetu.property_field(0)


@hetu.define_component(namespace="pytest", force=True, permission=hetu.Permission.ADMIN)
class PokeDisconnect(hetu.BaseComponent):
    """on_disconnect 跑的时刻"""

    owner: np.int64 = hetu.property_field(0, unique=True)
    at: np.double = hetu.property_field(0)


@hetu.define_component(namespace="pytest", force=True)
class PokeScratch(hetu.BaseComponent):
    """RPC 自己用的表：和 on_poke 交错时各用各的 repo"""

    owner: np.int64 = hetu.property_field(0, unique=True)
    value: np.int32 = hetu.property_field(0)


# 按 user_data 里的军团号判可见：军团频道的消息
@hetu.define_component(
    namespace="pytest",
    force=True,
    permission=hetu.Permission.RLS,
    rls_compare=("eq", "legion", "legion"),
)
class LegionMsg(hetu.BaseComponent):
    legion: np.int64 = hetu.property_field(0, index=True)
    text: str = hetu.property_field("", dtype="U16")


@hetu.define_system(
    namespace="pytest", components=(PokeMember,), permission=hetu.Permission.EVERYBODY
)
async def login(ctx: hetu.SystemContext, user_id, tag=""):
    """登录，按库里的归属写 user_data，tag 用来认出是哪条连接"""
    await hetu.elevate(ctx, int(user_id))
    member = await ctx.repo[PokeMember].get(owner=ctx.caller)
    ctx.user_data["legion"] = int(member.legion) if member is not None else 0
    ctx.user_data["tag"] = tag
    return hetu.ResponseToClient({"id": ctx.caller, "conn": ctx.connection_id})


@hetu.define_system(
    namespace="pytest", components=(PokeMember, PokeRecord), permission=None
)
async def on_poke(ctx: hetu.SystemContext):
    """按库里的现状刷新 user_data 里的军团号，并记一笔"""
    member = await ctx.repo[PokeMember].get(owner=ctx.caller)
    legion = int(member.legion) if member is not None else 0
    mode = int(member.mode) if member is not None else 0
    if mode == 1:
        raise RuntimeError("on_poke boom for test")
    if mode == 2:
        assert member is not None
        # 打个标记再等：user_data 和连接共用一个 dict，测试经 peek 看到它就知道 on_poke 已经在事务里等着了
        ctx.user_data["holding"] = True
        await asyncio.sleep(float(member.hold))
    if mode == 3:
        ctx.user_data = {**ctx.user_data, "legion": legion, "replaced": True}
        ctx.group = "poked"
    else:
        ctx.user_data["legion"] = legion
    async with ctx.repo[PokeRecord].upsert(owner=ctx.caller) as rec:
        rec.count += 1
        rec.connection_id = ctx.connection_id
        rec.tag = ctx.user_data.get("tag", "")
        rec.legion = legion
        rec.ran_at = time.time()


@hetu.define_system(namespace="pytest", components=(PokeDisconnect,), permission=None)
async def on_disconnect(ctx: hetu.SystemContext):
    if not ctx.caller:
        return
    async with ctx.repo[PokeDisconnect].upsert(owner=ctx.caller) as row:
        row.at = time.time()


@hetu.define_system(
    namespace="pytest", components=(PokeMember,), permission=hetu.Permission.EVERYBODY
)
async def set_member(
    ctx: hetu.SystemContext, user_id, legion, mode=0, hold=0.0, poke=True
):
    """改用户的归属（踢出军团之类），提交之后戳他"""
    async with ctx.repo[PokeMember].upsert(owner=int(user_id)) as row:
        row.legion = legion
        row.mode = mode
        row.hold = hold
    if poke:
        await ctx.session_commit()
        await hetu.poke(ctx, int(user_id))


@hetu.define_system(
    namespace="pytest", components=(PokeMember,), permission=hetu.Permission.EVERYBODY
)
async def poke_in_transaction(ctx: hetu.SystemContext, user_id):
    """在事务里戳：抛 RuntimeError，整个 System 回滚"""
    async with ctx.repo[PokeMember].upsert(owner=int(user_id)) as row:
        row.legion += 1
    await hetu.poke(ctx, int(user_id))


@hetu.define_endpoint(namespace="pytest", permission=hetu.Permission.EVERYBODY)
async def call_then_poke(ctx: hetu.EndpointContext, user_id):
    """Endpoint 里先调一个 System（之后 ctx.repo 还留着那次的），再戳"""
    await ctx.systems.call("set_member", int(user_id), 0, 0, 0.0, False)
    await hetu.poke(ctx, int(user_id))


@hetu.define_endpoint(namespace="pytest", permission=hetu.Permission.EVERYBODY)
async def peek(ctx: hetu.EndpointContext, key):
    """读这条连接 user_data 里的一个值"""
    return hetu.ResponseToClient({"value": ctx.user_data.get(key)})


@hetu.define_system(
    namespace="pytest", components=(PokeMember,), permission=None, call_lock=True
)
async def kick_later(ctx: hetu.SystemContext, user_id, legion):
    """未来调用的目标：改归属，提交之后戳他"""
    async with ctx.repo[PokeMember].upsert(owner=int(user_id)) as row:
        row.legion = legion
    await ctx.session_commit()
    await hetu.poke(ctx, int(user_id))


@hetu.define_system(
    namespace="pytest",
    permission=hetu.Permission.EVERYBODY,
    depends=("create_future_call:poke",),
)
async def schedule_kick(ctx: hetu.SystemContext, user_id, legion):
    """建一条马上到期的未来调用 kick_later"""
    return await ctx.depend["create_future_call:poke"](
        ctx, -1, "kick_later", user_id, legion, timeout=10, recurring=False
    )


@hetu.define_system(
    namespace="pytest", components=(LegionMsg,), permission=hetu.Permission.EVERYBODY
)
async def post_msg(ctx: hetu.SystemContext, legion, text):
    row = LegionMsg.new_row()
    row.legion = legion
    row.text = text
    await ctx.repo[LegionMsg].insert(row)


@hetu.define_system(
    namespace="pytest", components=(PokeRecord,), permission=hetu.Permission.EVERYBODY
)
async def get_poke_record(ctx: hetu.SystemContext, user_id):
    """on_poke 的记录，没跑过时 count 为 0"""
    rec = await ctx.repo[PokeRecord].get(owner=int(user_id))
    if rec is None:
        rec = PokeRecord.new_row()
    return hetu.ResponseToClient(
        {
            "count": int(rec.count),
            "conn": int(rec.connection_id),
            "tag": str(rec.tag),
            "legion": int(rec.legion),
            "ran_at": float(rec.ran_at),
        }
    )


@hetu.define_system(
    namespace="pytest",
    components=(PokeDisconnect,),
    permission=hetu.Permission.EVERYBODY,
)
async def get_disconnect_at(ctx: hetu.SystemContext, user_id):
    row = await ctx.repo[PokeDisconnect].get(owner=int(user_id))
    return hetu.ResponseToClient({"at": float(row.at) if row is not None else None})


@hetu.define_system(
    namespace="pytest", components=(PokeScratch,), permission=hetu.Permission.USER
)
async def touch(ctx: hetu.SystemContext, value):
    """用 ctx.repo 写自己的表，返回这条连接 user_data 里的军团号"""
    async with ctx.repo[PokeScratch].upsert(owner=ctx.caller) as row:
        row.value = value
    return hetu.ResponseToClient(
        {"value": int(row.value), "legion": ctx.user_data.get("legion")}
    )
