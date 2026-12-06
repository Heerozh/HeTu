"""
client_sdk_cost.py 用的服务端应用：Tick 表按 zone 分组。每条连接登录后订一个 zone；bump 一次改一个 zone 的全部行，
订这个 zone 的每条连接收一帧推送。
"""

import numpy as np

import hetu

NAMESPACE = "client_sdk_bench"


@hetu.define_component(namespace=NAMESPACE, permission=hetu.Permission.EVERYBODY)
class Tick(hetu.BaseComponent):
    # point_sub：订 zone == v 的连接只被这个 zone 的变化叫醒
    zone: np.int32 = hetu.property_field(0, point_sub=True, client_query="point")
    value: np.int64 = hetu.property_field(0)


@hetu.define_endpoint(namespace=NAMESPACE, permission=hetu.Permission.EVERYBODY)
async def login(ctx: hetu.EndpointContext, user_id):
    await hetu.elevate(ctx, user_id, True)
    # 压测：去掉收发限额。写入方一秒几百次调用、订阅方一秒几十帧推送，按默认限额都会被 4002 断开
    ctx.client_limits = []
    ctx.server_limits = []
    return hetu.ResponseToClient({"id": ctx.caller})


@hetu.define_system(
    namespace=NAMESPACE, components=(Tick,), permission=hetu.Permission.USER
)
async def seed(ctx: hetu.SystemContext, zone, per_zone):
    for _ in range(per_zone):
        row = Tick.new_row()
        row.zone = zone
        await ctx.repo[Tick].insert(row)


@hetu.define_system(
    namespace=NAMESPACE, components=(Tick,), permission=hetu.Permission.USER
)
async def bump(ctx: hetu.SystemContext, zone, per_zone):
    for row in await ctx.repo[Tick].range(zone=(zone, zone), limit=per_zone):
        row.value += 1
        await ctx.repo[Tick].update(row)
