---
title: "高级功能"
description: "用于垂直分片的`System`副本、定时FutureCall、生命周期钩子、原始`Endpoints`、自定义管道层、范围查询的NumPy模式，以及项目进入实战阶段后你会用到的其他引擎内部机制。"
type: docs
weight: 38
prev: python-client
next: operations
---

当你使用 Unity SDK 构建并交付了几个 `System` 之后，本页列出的特性就是你接下来会用到的东西。它们都不是入门必需的，但每一个都能解决项目离开原型阶段后出现的实际难题：

- **[`System` 副本](#system-副本通过标签后缀实现垂直分片)** —— 针对多个独立的表复用同一个 `System` 主体，这样中心 `Component` 就不会把所有依赖的 `System` 拉入同一个集群。
- **[未来调用](#未来调用定时和循环system调用)** —— 持久化的定时和循环服务器端任务。
- **[`call_lock`](#call_lock与幂等system执行)** —— 使 `System` 在重试时具备幂等性。
- **[生命周期钩子](#the-on_disconnect-hook)** —— `on_disconnect` 在套接字关闭时运行；[`on_poke`](#on_poke-钩子) 让别人改了用户的身份之后，他的连接刷新自己的 `user_data`。
- **[原始 `Endpoints`](#原始endpoints多system或非数据库rpc)** —— 无事务的 RPC 处理器，用于非数据库工作或独立调用多个 `System`。
- **[每连接状态](#每连接状态user_data-group-和-limits)** —— `ctx.user_data`、通过 `ctx.group` 授予管理员 / GM 权限，以及速率限制覆盖。
- **[提前 `session_commit` / `session_discard`](#提前-session_commit--session_discard)** —— 在 `System` 主体返回之前提交（或放弃）事务。
- **[查不到就插入](#查不到就插入两种写法)** —— `range` 的区间校验（防幻读），以及热路径上更省的 unique 锚定 + `upsert` 写法。
- **[用于范围查询的 NumPy 模式](#用于范围查询的-numpy-模式)** —— 广播、布尔掩码、聚合，以及将两个查询在内存中合并而非循环。
- **[多后端](#多后端per-component)** —— 通过 `backend=` 将选定的 `Components` 固定到单独的数据库。
- **[易失性组件](#易失性组件)** —— `volatile=True` 用于在模式维护时应被清除的状态。
- **[`core` 命名空间](#core-命名空间始终加载的组件)** —— 即使没有 `System` 引用也会加载的 `Components`。
- **[自定义管道层](#自定义消息管道层)** —— 使用你自己的压缩/加密/分帧扩展线路协议。
- **[重放与慢日志](#可操作性可见性重放与慢日志)** —— 重现 bug 和查找热点 `System`。
- **[SnowflakeID](#snowflakeid-与工作器-id)** —— 行 ID 生成器及其背后的工作器 ID 租约。

## `System` 副本（通过 `:tag` 后缀实现垂直分片）

当多个 `System` 都引用同一个 `Component` 时，集群构建器会将它们合并到一个**同址集群**中——这是为事务隔离性付出的代价。直到某个 `Component`（队列、计数器、排行榜）将数十个不相关的 `System` 拉入一个无法水平分片的大集群，这才成为一个问题。

解决方法是 **`System` 副本**：保留一个 `System` 定义，但通过向 `depends=` 追加 `:tag` 后缀使其针对*单独的*表进行实例化：

```python
@hetu.define_system(namespace="Loot", components=(Order,))
async def remove(ctx, order_id):
    if order := await ctx.repo[Order].get(id=order_id):
        ctx.repo[Order].delete(order.id)


@hetu.define_system(
    namespace="Loot",
    depends=("remove:ItemOrder",),
    permission=hetu.Permission.USER,
)
async def remove_item_order(ctx, order_id):
    return await ctx.depend["remove:ItemOrder"](ctx, order_id)
```

这个后缀实际做了什么：

- `Order` `Component` 会被复制到名为 `Order:ItemOrder` 的兄弟表中。它拥有相同的模式、索引和权限——它是一个真实的、独立的物理表。
- 也会注册一份 `remove` `System` 主体的副本，并绑定到新表。`ctx.depend["remove:ItemOrder"]` 调用的是*那个*副本。
- 集群计算针对副本进行：`:ItemOrder` 集群与原始 `Order` 集群没有重叠，因此它们永远不会共享一个分片，也永远不会互相读写。
- 所有继承仍然有效。如果 `remove` 本身也依赖其他 `System`，则整个依赖图都会在相同后缀下被复制。依赖图里自己写了后缀的依赖（如 `depends=("audit:Log",)`），以及 `components=` 里显式 `duplicate` 出来的副本，保留它们自己的后缀。
- 同一个 `System` 不能在依赖图里以不同后缀（或有、无后缀）各出现一次，比如同时依赖 `remove` 和 `remove:ItemOrder`：`ctx.repo[Order]` 只能对应一张表，启动时会报错。

当一个 `Component` 成为瓶颈（比如 `FutureCalls` 队列或全局 `Inventory`），并且你希望某些调用方在单独的物理副本上操作时，就可以使用此功能。**不要**将其用作通用的“命名空间”机制：每个副本都是一个真实的表，需要存储和隔离，而你可能实际上希望它们协同工作。

内置的 `create_future_call` `System` 就是典型例子；下面的[未来调用](#未来调用定时和循环system调用)部分使用了 `:scheduler` 后缀，以将未来调用队列排除在应用程序主集群之外。

## 未来调用（定时和循环 `System` 调用）

`create_future_call` 是一个内置的 `System`（位于 `global` 命名空间），它安排另一个 `System` 在**未来**某个时间运行，可选**重复**运行。这个调度在服务器重启后仍然有效，因为它是作为 `Component`（`hetu.system.future.FutureCalls`）存储的，而不是内存队列。

基本骨架：

```python
@hetu.define_system(
    namespace="MyGame",
    permission=None,  # 不可由客户端调用
    components=(SomeComponent,),
    call_lock=True,  # 未来调用必需（见下文）
)
async def reward_daily_bonus(ctx: hetu.SystemContext, user_id: int):
    async with ctx.repo[SomeComponent].upsert(owner=user_id) as row:
        row.bonus += 100


@hetu.define_system(
    namespace="MyGame",
    permission=hetu.Permission.USER,
    depends=("create_future_call:scheduler",),
)
async def schedule_my_bonus(ctx: hetu.SystemContext, delay_seconds: float):
    uuid = await ctx.depend["create_future_call:scheduler"](
        ctx,
        -delay_seconds,
        "reward_daily_bonus",
        ctx.caller,
        timeout=10,
        recurring=False,
    )
    return hetu.ResponseToClient({"future_call_id": int(uuid)})
```

关于 API 你需要知道的事情：

- **`at`** 为正数时是 POSIX 时间戳；**负数或零**表示“从现在起多少秒”。`at=-10` 表示十秒后运行。
- **`*args`** 必须可被 `repr()` 序列化，并且 `eval()` 后能恢复为等同的值——调度器将参数存储为字符串。坚持使用基本类型（`int`、`float`、`str`、`bool`、简单元组）。总长度必须 ≤ 1024 字符。
- **`timeout`（秒，默认 60，非零时最小 5）** 是重试时间窗口。如果调用在 `timeout` 内未提交，调度器会再次运行它。`timeout=0` 表示“发射后不管”——不重试，你需要接受进程在调用中途崩溃会丢失任务。一次性调用（非 `recurring`）的 `timeout` 不能超过 call lock 保留期（配置 `CALL_LOCK_RETENTION`，默认 30 分钟）的一半，否则 `create_future_call` 抛 `ValueError`：重投时锁必须还在，才能认出已经执行过。
- **`recurring=True`** 将条目变为周期性作业。每次运行会在 `timeout` 秒后重新调度自身。要求 `timeout > 0`。
- **目标 `System` 必须声明 `call_lock=True`**——当 `timeout>0` 且不是 `recurring` 时。调度器使用调用的行 ID 作为 UUID 来去重重试；没有 `call_lock`，引擎会拒绝注册未来调用。
- **触发粒度约为 1 秒。** 每个工作器运行一个 `future_call_task` 后台协程：每轮扫一遍所有未来调用表（主表和各个副本），执行已到期的，都没到期就睡到最早的下一条、最多 1 秒，所以新建的调用最迟约 1 秒后被发现；不要将其用于亚秒级精度。调用只会晚、不会早于 `at` 执行：目标 `System` 里读到的 `ctx.timestamp` 不小于 `at`，在里面校验“到点没有”（如读条结束）是安全的。
- **事务持续冲突的调用不会占住调度。** 每个工作器逐条执行未来调用。目标 `System` 遇到 `RaceCondition` 时原地重试约 2 秒，还冲突就放弃这一轮、继续执行下一条，并打一条限频的警告说明冲突原因；这条最迟约 5 秒后重投（`timeout` 更短的按 `timeout`），所以一次性调用仍然保证成功。一直冲突的调用就一直跑不成，要缩小它读写的范围，比如不依赖区间的 `range` 传 `phantom_check=False`。`timeout=0` 的调用放弃就丢了，所以没有这个限制：它会重试到 `System` 的 `retry=` 上限，这期间占着这个工作器的循环，后面到期的调用都要等。
- **执行 `ctx` 没有用户身份。** 调度器作为内部流量运行——`ctx.caller` 是 `0`，`ctx.address` 是 `localhost`。如果工作需要用户 ID，请在 `args` 中显式传递。
- **目标 `System` 里能用 `ctx.systems`**：`ctx.systems.call(...)` 嵌套调用别的 `System`，`hetu.poke` 戳人。嵌套的那次调用不受上面约 2 秒的限制，按它自己的 `retry=` 重试，冲突多时会更久地占住这个工作器的循环。
- **权限警告。** 如果目标 `System` 的 `permission=USER`（或任何非 `ADMIN`/`None` 的值），`create_future_call` 会发出警告，因为同一个 `System` 现在也可能由客户端直接调用。最佳实践是未来调用目标使用 `permission=None`。

### 为什么 `create_future_call` 要使用 `:scheduler` 后缀

注意 `depends=("create_future_call:scheduler",)`——这是一个 [`System` 副本](#system-副本通过标签后缀实现垂直分片)。由于 `create_future_call` 可能被你的应用程序中的许多 `System` 引用，直接依赖它会把*所有*它们都拉入一个以 `FutureCalls` 为中心的集群。`:scheduler` 后缀为这个调用方提供了自己独立的队列副本，与同样使用未来调用的其他代码路径隔离。为每个逻辑组选择一个稳定的后缀（例如 `:scheduler`、`:rewards`）——每个不同的后缀都是一个真实的、独立的队列表。

既然表是分离的，`FutureCalls` 工作线程如何知道这些表呢？这是因为这些表会在一个重复列表中注册自己，而 `FutureCalls` 会逐一处理它们。

### 取消未来调用

未来调用行存在于 `FutureCalls`（或其 `:tag` 副本）中。通过 ID 删除即可取消。在模块加载时解析副本，然后将其绑定到取消 `System` 的 `components=`：

```python
from hetu.system.future import FutureCalls

# 与生产者使用的后缀相同：depends=("create_future_call:scheduler",)
_FCQueue = FutureCalls.duplicate("MyGame", "scheduler")


@hetu.define_system(
    namespace="MyGame",
    permission=hetu.Permission.USER,
    components=(_FCQueue,),
)
async def cancel_future(ctx, future_id):
    if row := await ctx.repo[_FCQueue].get(id=future_id):
        ctx.repo[_FCQueue].delete(row.id)
```

### 换一个钟：测试服快进时间

未来调用默认按墙钟到期。想在测试服里快进（“点一下过 2 小时”），游戏自己的时间要走一个能拨的钟，未来调用也要跟着它。在 app 文件里调用 `set_future_clock`，每个工作器加载时都会执行到：

```python
from hetu.system.future import set_future_clock

# my_clock.now() = 墙钟 + 偏移；偏移存在各进程都读得到、重启也不会丢的地方
set_future_clock(my_clock.now, paused=my_clock.held)
```

- **跟着它走的**：相对的 `at`（负数或零）、到期判断、重试窗口、目标 `System` 里的 `ctx.timestamp`、周期统计的 `due`。call lock 与行上的 `created` 仍是墙钟。
- **这个钟要满足**：各工作器读到的一致；只往前走；重启之后接得上。退回去的话，排好的调用都成了“将来”，循环调用会停住。
- **`paused`** 返回 `True` 时，本进程的后台任务不取新的调用，已经取出来的照常跑完。

快进的那一段逻辑（通常是一个只有管理员能调的 `Endpoint`）按这个次序来：

```python
from hetu.system.future import drain_future_calls, next_one_shot_call


@hetu.define_endpoint(namespace="MyGame", permission=hetu.Permission.ADMIN)
async def fast_forward(ctx: hetu.EndpointContext, seconds: float):
    my_clock.hold()  # ① 各工作器先停手，由这里来跑
    try:
        end = my_clock.now() + seconds
        while (now := my_clock.now()) < end:
            # ② 走到下一条一次性调用的时刻；循环调用隔几秒就到期一次，不必为它们停
            due = await next_one_shot_call(ctx.systems, end)
            my_clock.move_to(max(now, due or end))
            # ③ 到期的都跑完，才能再拨钟
            await drain_future_calls(ctx.systems)
    finally:
        my_clock.release()
```

第 ③ 步跑完之前不要再拨钟：取出一条调用时写下的重试时刻是“现在 + `timeout`”，钟一跳它就像是超时了，会被再取一遍。

## `call_lock` 与幂等 `System` 执行

`call_lock=True` 使 `System` 参与 HeTu 的 UUID 键控去重。这是未来调用在至少一次传输语义上实现恰好一次执行的方式，你也可以直接使用它，当一个 `System` 必须在每个逻辑操作中最多执行一次时。

```python
@hetu.define_system(
    namespace="Shop",
    components=(Wallet,),
    permission=None,
    call_lock=True,
)
async def settle(ctx, user_id, amount):
    async with ctx.repo[Wallet].upsert(owner=user_id) as w:
        w.balance += amount


# 调用者传递一个稳定的 UUID。重新运行是空操作。
await ctx.systems.call("settle", user_id, amount, uuid=order_id_str)
```

机制：

- 启用 `call_lock=True` 会自动向 `System` 的集群附加一个重复的 `SystemLock` `Component`（使用与 `System` 副本相同的后缀技巧——每个上锁的 `System` 对应一个锁表）。
- 锁表不随 `depends=` 继承：父 `System` 通过 `ctx.depend[...]` 调用上锁的 `System` 时，不读写它的锁表。只有用 `uuid=` 直接调用的那个 `System` 会用自己的锁表去重，所以要 uuid 去重（包括作为未来调用目标）的 `System` 必须自己声明 `call_lock=True`。
- 调用时，引擎会读取给定 `uuid` 的 `SystemLock`。如果存在行，则跳过 `System` 主体并返回 `None`。
- 提交时，引擎会在同一事务中将 `uuid` 行与你的数据一起写入。如果事务中止（`RaceCondition`），锁行也会随之中止——重试仍被允许，但仅限到成功一次为止。
- 锁行保留 `CALL_LOCK_RETENTION` 秒（配置项，默认 30 分钟），之后由各工作器定期清理，**uuid 去重只在保留期内有效**：需要更长去重窗口的（比如支付回调可能隔几小时重发），请自己在业务数据里记下已处理的单号。`on_start` `System` 的锁不受此限（"每次开服只跑一次"靠它），只在工作器启动时清除超过 7 天的。如果你想更早释放槽位，请使用 `SystemCaller.remove_call_lock(name, uuid)`。`SystemLock` 是易失表，`hetu upgrade` 会清空它。

`uuid=` 是 `ctx.systems.call(...)` 的关键字参数，最长 64 个字符（`str(uuid.uuid4())` 是 36 个），超过会报 `ValueError`。`ctx.depend[...](...)` 只是在同一事务里调用函数，不接受 `uuid=`，也不做去重。

## `on_disconnect` 钩子

定义一个名为 `on_disconnect` 的 `System`，当 websocket 关闭时引擎会运行它：

```python
@hetu.define_system(
    namespace="MyGame",
    components=(OnlineUser,),
    permission=None,  # 不可由客户端调用
)
async def on_disconnect(ctx: hetu.SystemContext):
    if not ctx.caller:
        return
    if row := await ctx.repo[OnlineUser].get(owner=ctx.caller):
        row.online = False
        await ctx.repo[OnlineUser].update(row)
```

注意：

- **`permission=None`** 以保证安全。任何其他值也会生成一个同名的客户端可调用 `Endpoint`，恶意客户端可以随意触发你的“断开连接”行为。引擎本身在套接字关闭调用此钩子时会忽略权限。
- **`ctx.caller`** 是用户 ID（如果连接已提升）或 `0`（如果它在登录前已断开连接）。请相应地进行防护。
- **被顶号的连接以 `ctx.caller == 0` 运行钩子。** 同一账号在别的连接登录（`elevate(..., kick_logged_in=True)`）时，旧连接会被断开，它的 `on_disconnect` 按匿名连接运行：账号已经在新连接上，新连接的登录逻辑可能已经跑过（比如把用户标成在线），旧连接不能再把它标成离线。极少数情况下，旧连接恰好在账号于别处登录的同一时刻自己断开，而服务器读的副本还没同步到这次顶号（落后超过复制延迟预算，见[运维](operations.md)），它的钩子仍可能以用户身份运行；如果这对你很重要，就在登录时把 `ctx.connection_id` 记进用户行，钩子里比对一致后再改。
- 钩子在正常事务中运行，因此失败会在 `RaceCondition` 时重试。不要在此处阻塞外部服务——连接已经不存在了。
- 触发 `on_disconnect` 是尽力而为的：如果工作器进程被杀死（`SIGKILL`、机器断电），钩子会被跳过。对于保证清理，请将此钩子与周期性 Future Call 配对，清理你自己的数据（比如长时间没有活动、却还标着在线的玩家）。不要按 `last_active` 删 `Connection` 行：没有调用的连接不会刷新它，而行被删掉的连接再也判不出被顶号。

## `on_poke` 钩子

`ctx.user_data` 只能在这条连接自己的调用里改。别人改了他的身份（被踢出军团、被开除势力）时，他连接上的还是旧值：RLS 订阅每次推送都按 `ctx.user_data` 现判可见性，客户端不主动刷新（比如改版客户端）的话，就会一直收到旧组之后写入的行，直到重连。

这时在改身份的 `System` 里提交之后调用 `await hetu.poke(ctx, *user_ids)`：这些用户在本实例当前在线的每条连接（不管在哪个工作器）都会以自己的身份（`ctx.caller`、`ctx.user_data`、`ctx.group` 都是那条连接的）跑一次名为 `on_poke` 的 `System`，在里面按库里的现状刷新 `user_data`：

```python
@hetu.define_system(
    namespace="MyGame",
    components=(Member,),
    permission=hetu.Permission.USER,
)
async def kick_member(ctx: hetu.SystemContext, user_id: int):
    row = await ctx.repo[Member].get(owner=user_id)
    ...  # 检查 ctx.caller 是不是军团长
    row.legion = 0
    await ctx.repo[Member].update(row)
    await ctx.session_commit()  # 先提交
    await hetu.poke(ctx, user_id)  # 再戳


@hetu.define_system(
    namespace="MyGame",
    components=(Member,),
    permission=None,  # 不可由客户端调用
)
async def on_poke(ctx: hetu.SystemContext):
    row = await ctx.repo[Member].get(owner=ctx.caller)
    ctx.user_data["legion"] = int(row.legion) if row else 0
```

注意：

- **在事务外调用 `hetu.poke`**：先 `await ctx.session_commit()`，在事务里调用会抛 `RuntimeError`。所以事务回滚、冲突重试时走不到它，不会戳。`Endpoint`、未来调用、`hetu call` 里也都能戳。
- **`on_poke` 没有参数**：按库里的现状刷新。没定义 `on_poke` 时 `hetu.poke` 什么都不做；用户不在线时什么都不发生；`0` 跳过。
- **大约一个复制延迟预算之后才跑**（默认 0.1 秒，和订阅推送同一量级）：`on_poke` 读的是副本，要等它同步到戳之前提交的数据。连着戳几次可能合并成一次，但最后一次戳之后至少跑一次。
- **戳是尽力而为的，有小概率丢失**：副本落后超过预算时，`on_poke` 可能读到旧值，这次戳等于没生效；提交之后、戳之前工作器进程崩溃，或者写信号行一直冲突（副本落后太多，重试约 1.5 秒仍失败，只记一条警告），这次戳也就丢了。下一次戳、或者用户重新登录时会纠正。要求严格的判断请在 `System` 里读库。
- **登录之后也会跑一次**（`elevate` 之后，同样约一个预算之后）：订阅生效之前来的戳收不到通知，这一次兜住它。所以把 `on_poke` 写成幂等的"按现状刷新"，别在里面做只该发生一次的事。
- **不给客户端发任何帧**，不占推送额度；返回值被丢弃。`on_poke` 抛错只记日志，不断开连接。已确认被顶号的连接不跑；断开连接时还在跑的 `on_poke` 会先被取消，然后才跑 `on_disconnect`。
- **`on_poke` 有自己的 `ctx`**，和这条连接上的调用可以同时进行，互不等待：`ctx.caller`、`ctx.group`、`ctx.connection_id` 照抄连接的，`ctx.user_data` 就是连接的那个 `dict`。就地改它（`ctx.user_data["legion"] = ...`）立即生效，之后推送的行就按新值判 RLS；改 `ctx.group` 要等 `on_poke` 跑完才写回连接。**`user_data` 一律就地改，不要整个换掉**，`on_poke` 里不要，这条连接的别的调用里也不要：两边同时进行，整个换掉的话，另一边对旧 `dict` 的修改会丢。
- **凡是改变归属的地方都戳一下当事人，包括他自己的那次调用**（比如加入军团之后戳自己）：`on_poke` 可能和这条连接上的调用交错改 `user_data`，最后一次戳之后它至少再跑一次，结果才是对的。
- **已经推给客户端的行不会撤回**：可见性变了之后不再写入的旧行，客户端手里那份还在，需要的话让客户端自己清。
- **`permission=None`**，理由同 `on_disconnect`。
- `Sandbox.call` 每次都是新连接，收不到戳；单测 `on_poke` 用 `call_system("on_poke", caller=..., user_data=...)`。
- 戳的信号存在 `core` 命名空间的易失表 `UserPoke` 里（每个被戳过的用户一行），`hetu upgrade` 时清空。

## 原始 `Endpoints`（多 `System` 或非数据库 RPC）

大多数 RPC 处理器应该是 `Systems`。仅在以下情况之一为真时才使用 `@define_endpoint`：

- 处理器所做的操作**不**涉及任何 `Component`（验证、扇出到外部服务、返回派生数据）。
- 处理器必须调用**多个** `Systems`，并且你明确希望每个 `System` 独立提交——不希望或不可能在它们之间实现原子性（不同的后端、长时间运行的步骤）。

```python
@hetu.define_endpoint(namespace="MyGame", permission=hetu.Permission.USER)
async def buy_and_log(ctx: hetu.EndpointContext, item_id: int):
    # 第一个 System 自行提交。
    res = await ctx.systems.call("buy_item", item_id)
    # 第二个 System 打开一个新事务。
    await ctx.systems.call("log_purchase", item_id)
    return hetu.ResponseToClient(res)
```

与 `Systems` 的关键对比：

- **无自动事务。** 没有 `ctx.repo`，没有 `ctx.depend`。使用 `ctx.systems.call("name", *args)` 调用一个 `System`（每次调用都会打开自己的 Session 并独立提交）。
- **无自动重试。** 在 `System` 内部引发的 `RaceCondition` 仅在该调用内部重试。
- **相同的权限门控。** `permission=USER` 需要 `elevate`，`permission=ADMIN` 需要 `ctx.is_admin()`，等等。
- **相同的 `Context`。** `ctx.caller`、`ctx.user_data` 和速率限制字段的工作方式与 `Systems` 中相同。

## 每连接状态：`user_data`、`group` 和限制

每个连接都有一个 `Context`（`Systems` 使用 `SystemContext`，`Endpoints` 使用普通 `Context`），其生命周期与 websocket 相同。它有多个字段供应用程序代码使用：

```python
async def my_system(ctx: hetu.SystemContext, ...):
    ctx.user_data["last_seen_zone"] = zone_id  # 任意状态
    if ctx.is_admin():
        ...  # ctx.group 以 "admin" 开头
    ctx.client_limits = [[100, 1], [500, 60]]  # 放宽速率限制
    ctx.max_index_sub *= 4  # 允许更多并发范围
```

每个字段的用途：

- **`ctx.user_data: dict[str, Any]`** —— 每个连接的任意状态。用于缓存用户的主要 `OnlineUser` 行、当前区域等。*不*持久化；套接字关闭时消失。它也是 `rls_compare` 第三个元组元素的默认来源（当 `ctx` 本身未找到命名属性时）；两处都找不到时，该组件的行对这个连接一律不可见。别人改了用户的身份（比如把他踢出军团）时，用 `hetu.poke` 让他的连接刷新，见 [`on_poke` 钩子](#on_poke-钩子)。
- **`ctx.group: str`** —— 连接的组标签。默认是 `"guest"`；引擎将以 `"admin"` 开头的任何值视为管理员（跳过 RLS 行过滤器，并允许 `Permission.ADMIN` 门控的调用）。从受信任的登录 `System` 设置 `ctx.group = "admin"` 是在 HeTu 中授予管理员权限的方式——没有单独基于令牌的管理员端点。admin 是 root 级权限，只给后台管理工具的连接，不要给游戏客户端的连接（GM 账号也不行），游戏里的管理权限一律用 GM。以 `"gm"` 开头的值视为 GM：已登录的 GM 连接能调用 `Permission.GM` 门控的 `System`/`Endpoint`，除此之外和普通玩家一样（订阅照样按 RLS 过滤，订不了 `ADMIN` `组件`）。GM 账号在登录 `System` 里 `elevate` 之后设 `ctx.group = "gm"`。
- **`ctx.client_limits` / `ctx.server_limits`** —— 收、发消息的频率上限，`[n, t]` 的列表，每一项是一个令牌桶：一口气最多连发 n 条，之后每秒补回 n/t 条。`client_limits` 管客户端发来的消息，任何一项不够了，引擎就以 `4002` 断开连接；`server_limits` 管推送订阅变更的速度（每帧推送算一条，回复和 rpcs 的 sync 帧不算），不够了推送就留在待发区里继续合并，等补回来再发，只是降频、不断开。`elevate()` 会把每一项的 n 乘以 10（连发上限和补回速度都乘 10），因此登录后的用户获得匿名连接所没有的余量。如果需要为机器人账户等自定义预算，可以在自己的逻辑中改本连接的设置（每个连接各有一份，改了不影响别的连接）：连接中途换掉档位时，已经用掉、还没补回来的量照记；格式不对的项（比如 t 为 0）不生效，服务器记一条错误。
- **`ctx.max_row_sub` / `ctx.max_index_sub` / `ctx.max_table_sub`** —— 活动 `Get`、`Range` 和 `Table`（整表）订阅数量的上限。`elevate()` 会将其乘以 50 倍。根据需要收紧或放宽。整表订阅的单表行数上限是全局配置 `MAX_TABLE_SUBSCRIPTION_ROWS`，不在 `ctx` 上。`Range` 订阅单次的行数上限也是全局配置：`MAX_RANGE_LIMIT`（默认 200，`limit` 超过它或小于 1 按非法操作断开连接），所以每个连接 `Range` 订阅的行数最多是 `max_index_sub × MAX_RANGE_LIMIT`。
- **`ctx.race_count`** —— 当前事务的重试次数。用于退避非幂等副作用：`if ctx.race_count == 0: send_email(...)` 仅在第一次尝试时发送电子邮件。

`ctx.timestamp` 在每次 `System`/`Endpoint` 调用开始时设置为 `time()`，因此可以安全地用作“现在”，无需重新读取时钟。

## 提前 `session_commit` / `session_discard`

`System` 通常在其主体返回时提交。`ctx` 上有两个可等待方法可以让你提前提交（或中止），从而允许仅在提交成功完成后才执行长时间运行或非幂等的操作。

```python
async def long_running(ctx: hetu.SystemContext, ...):
    async with ctx.repo[Order].upsert(id=order_id) as o:
        o.status = "processing"
    await ctx.session_commit()  # <-- 写入现在已持久化

    # ↓ 下方的慢工作；即使工作器死亡，"processing" 也已持久化。
    result = await call_external_payment_provider(...)
    ...
```

两个重要的注意事项：

- **在此调用之后，`ctx.repo` 和 `ctx.depend` 无法使用。** 主体后续的所有操作都运行在事务*外部*。无法“重新打开”会话。
- **`session_commit` 之后的操作不会在 `RaceCondition` 时重试。** 只有提交前的主体部分参与 HeTu 的乐观重试。如果提交后的工作失败，你需要自行恢复。

`session_commit()` 返回这次提交里提交序号列（`commit_seq`）发出的号，见本页「binlog 式同步」。

`session_discard()` 格式相同，但会丢弃所有内容。当 `System` 提前确定正确的答案是“什么也不做”并且希望完全跳过提交时，使用它。

## 查不到就插入：两种写法

"每个玩家每种道具一行，没有就插入、有就加数量"是最常见的写法。HeTu 里有两种写对的方式。

### 朴素写法：`range` 读完再决定

```python
import hetu
import numpy as np


@hetu.define_component(namespace="game", permission=hetu.Permission.OWNER)
class Item(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0, index=True)
    template: np.int32 = hetu.property_field(0)
    qty: np.int32 = hetu.property_field(0)


@hetu.define_system(
    namespace="game", components=(Item,), permission=hetu.Permission.USER
)
async def add_item(ctx: hetu.SystemContext, tpl: int, n: int):
    items = await ctx.repo[Item].range(owner=(ctx.caller, ctx.caller), limit=-1)
    hit = items[items.template == tpl]
    if len(hit) == 0:
        row = Item.new_row()
        row.owner, row.template, row.qty = ctx.caller, tpl, n
        await ctx.repo[Item].insert(row)
    else:
        row = hit[0]
        row.qty += n
        await ctx.repo[Item].update(row)
```

这样写是安全的：`range` 读过的区间会在提交时校验。别的事务在这期间给同一个玩家插了一行，或者这次
`range` 读到的是还没同步的副本，提交都会判竞态；`System` 重试时读到那一行，改走 `update`。

用 `get` 判断也一样：非 unique 列的 `get` 读空后再插入，提交时同样会校验。`get` 命中时只保证返回的
这一行没被改过，之后再插入的同值行不算冲突。

几个注意点：

- **读全。** 截断读（返回了 `limit` 行）只保护看到的前 `limit` 行，没读到的行会被当成不存在。
  判断"有没有"时用 `limit=-1`。本事务删掉、改走的行不在结果里，也不占 `limit` 的名额，返回行数小于
  `limit` 就是读全了。
- **成本随行数增长。** 读到的每一行都要在 master 上做一次版本校验，道具多的玩家每加一次道具，都要为
  整个背包付费。
- **`range` 的字符串边界开头的 `(` / `[` 是开 / 闭区间标记。** 拿玩家给的字符串（比如名字
  "[GM]Bob"）做 `range` 时，要在前面再加一个 `[`，否则查的是另一个值。只查一个值就用 `get` /
  `upsert`，它们按字面比较。

### 热路径：组内唯一 + `upsert`

给组合键建一个组内唯一的复合索引（`unique=True, groupby=...`），`upsert` 同时给出本字段和分组列来锚定
它，事务只碰一行：

```python
@hetu.define_component(namespace="game", permission=hetu.Permission.OWNER)
class Item(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0, index=True)
    # 每个玩家的每种道具只有一行：按 owner 分组、组内唯一
    template: np.int32 = hetu.property_field(0, unique=True, groupby="owner")
    qty: np.int32 = hetu.property_field(0)


@hetu.define_system(
    namespace="game", components=(Item,), permission=hetu.Permission.USER
)
async def add_item(ctx: hetu.SystemContext, tpl: int, n: int):
    async with ctx.repo[Item].upsert(template=tpl, owner=ctx.caller) as item:
        item.qty += n  # 新建的行已经写好了 template 和 owner
```

两个事务同时走到插入分支时，后提交的那个撞上组内 unique，判竞态；重试时 `upsert` 查到对方的行，改走更新。
代价是多一个复合索引；给已有组件加这个索引要跑 `hetu upgrade` 重建索引，已有数据里有组内重复会报错。
以前的写法是拼一个字符串 `f"{owner}:{template}"` 当 unique 键，现在不需要了：复合索引不用多存一列，
道具换主人时也不用同步改键。

同一个事务里在行之间挪 unique 值（换槽位后补位、借一个中间值互换两行）可以正常提交：提交时只要被占的
值这次会从原来的行上移走，就不算冲突。

### 关掉区间校验

读写频繁的区间、且逻辑不依赖"区间里没有别的行"时，比如读最新 N 条消息再插一条，每条新消息都会让并发的
事务判竞态、白白重试。这种 `range` 传 `phantom_check=False`：返回的行照样参与版本校验，只是不管区间里
新增的行。`replay.log` 里的 `[RaceCondition]` 行带着冲突原因（如 `Range changed Item.owner`），可以据此
找出冲突多的区间。

## 只数不读：`count`

`ctx.repo[Comp].count(...)` 返回索引区间里有几行，不读行本身。区间的写法和 `range` 完全一样：
`字段=(下界, 上界)` 或 `count("字段", 下界, 上界)`，默认闭区间；字符串边界以 `(` 开头是开区间，
`np.inf` / `-np.inf` 表示这一端不限，复合索引要给出全部分组列。在 Redis 上它是一次 `ZLEXCOUNT`，
O(log N)，区间里有多少行都一样便宜；`len(await repo.range(..., limit=-1))` 则要把每一行都读出来。

典型用途是排行榜：我的排名 = 分数比我高的人数 + 1。

```python
import asyncio

import hetu
import numpy as np

FACTIONS = (1, 2, 3)


@hetu.define_component(namespace="game", permission=hetu.Permission.EVERYBODY)
class Player(hetu.BaseComponent):
    faction: np.int32 = hetu.property_field(0)
    # 每个阵营里按分数排序
    score: np.int64 = hetu.property_field(0, groupby="faction")


@hetu.define_system(
    namespace="game", components=(Player,), permission=hetu.Permission.USER
)
async def my_rank(ctx: hetu.SystemContext, player_id: int):
    repo = ctx.repo[Player]
    me = await repo.get(id=player_id)
    higher = (f"({me.score}", np.inf)  # 分数 > 我的："(" 让下界变成开区间
    in_faction = await repo.count(score=higher, faction=me.faction)
    # 全服：各阵营分别数，再加起来
    counts = await asyncio.gather(
        *(repo.count(score=higher, faction=f) for f in FACTIONS)
    )
    return hetu.ResponseToClient(
        {"faction_rank": in_faction + 1, "rank": sum(counts) + 1}
    )
```

需要注意：

- **同分同名次。** 区间按值给，和我同分的人不算在内，大家名次相同（1、2、2、4）。用
  `range(..., desc=True)` 取前 N 名时，同分的按 `id` 倒序排（新建的在前），所以同分时"我的排名"和我在
  前 N 名列表里的位置可能不一样。想让先达到的人排在前面，把时间编进分数（一列 `int64`）。
- **一个字段只有一个索引。** 索引以字段名命名，按阵营分组的分数就没有全服的索引，复合索引也不能跨组扫描：
  全服名次要把每一组的 `count` 加起来，前提是知道有哪些组。组很多，或者热路径上要算全服名次时，另加一列
  分数建普通索引，代价是每次改分数多写一个索引。
- **提交时校验什么。** 和 `range` 一样，结果算上本事务自己的 insert、update、delete（本事务 insert 进
  `commit_seq` 索引的行还没有号，数不到）。`phantom_check` 开着（默认）时，提交时校验区间里的**行数**
  没变，变了就判 `RaceCondition`；是哪些行不管，一行出、一行进不算冲突。
- **只读的 `System` 什么都不校验。** 它不提交：每次读都落在碰上的那个副本、读的是那一刻的数据。几组分开数
  不是同一时刻的（这期间有玩家换阵营，可能被算两次或者漏掉）；我自己那一行和 count 也可能来自不同副本：我
  的分数刚涨，count 读的副本已经是新分数，我那一行却读自还是旧分数的副本，就会把自己算进"比我高"里，名次
  至少低一位。拿来显示没问题；要按名次做事（比如发奖励），在会写数据的 `System` 里数，让提交去校验。
- **"比我高"是读写频繁的区间。** 有人越过我的分数它就变。会写数据的 `System` 只是显示或记录名次时，传
  `phantom_check=False`，免得白白重试。这时提交不校验数目：数出来的是读到的副本那一刻的数，
  可能是旧的；如果这个 `System` 删改过区间里的行，副本落后时还可能没算上这些改动（不会小于 0）。
- **浮点分数和 NaN。** NaN 在索引里排在最小的那些正数之间（约 1.1e-308 处），`count(score=("(0", np.inf))`
  会把 NaN 的行算进去。浮点分数里不要写进 NaN。

## binlog 式同步：提交序号列

写入方往一张日志表里追加行，消费方记下"消费到了第几号"、按号往后读。号要是在提交之前发（事务外的计数器、
或者事务里先读改写一行计数器），要么多进程下 2 号先提交、1 号后提交，消费方只能停下来等；要么拿了号的事务
冲突重试、失败，号永远空着；读改写计数器行还会让同一组的写入全部撞车重试。用提交序号列，号在提交时才发：

```python
@hetu.define_component(namespace="ssw", permission=hetu.Permission.OWNER)
class ChangeLog(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0)
    # 每个 owner 各自从 1 连续编号；不写 groupby 就是整张表一个序列。client_query 让客户端能按它
    # 订阅区间（客户端消费，见下文），只在服务端消费的话不用写
    seq: np.int64 = hetu.property_field(
        0, commit_seq=True, groupby="owner", client_query="range"
    )
    kind: np.int16 = hetu.property_field(0)
```

写入方照常 insert，`seq` 留 0，不用管号。号在提交时才发，事务里看不到。要知道自己的行拿到了几号（比如回给客户端），
就在 System 里提前提交：`ctx.session_commit()` 返回这次发出的号，`{组件类: {行 id: 号}}`：

```python
@hetu.define_system(
    namespace="ssw", components=(ChangeLog,), permission=hetu.Permission.USER
)
async def submit(ctx: hetu.SystemContext, kind: int):
    row = ChangeLog.new_row()
    row.owner, row.kind = ctx.caller, kind
    await ctx.repo[ChangeLog].insert(row)
    seqs = await ctx.session_commit()  # 撞 RaceCondition 时整个 System 重跑，失败的那次不占号
    return hetu.ResponseToClient({"seq": seqs[ChangeLog][row.id]})
```

- 键同 `ctx.repo`：System 引用的是副本组件时也是主组件类。只含这次 insert 的、带提交序号列的组件的行，没有这样的行时
  是空 dict。
- 号只在返回值里：提交之后，手里那个行对象的 `seq` 仍是 0。
- System 返回之后的自动提交不返回号，要拿号就提前提交（提交之后的代码不在事务里、不参与重试，见「提前
  `session_commit`」）。
- headless 等直接用 session 的写入方，显式调用 `await session.commit()`，返回值的形状相同，键是取 repo 时给的组件类
  （`session.using(...)` / `s[...]`）。headless 按组件名声明的组件，键是 `client.table("ChangeLog").comp_cls`，不是
  字符串。
- `hetu call --dry-run` 不提交、不发号，返回值里本该拿号的行都是 0（提交序号列里 0 就是"没有号"）。

消费方在服务端这样写（一个游标只给一个消费方用）：

```python
@hetu.define_component(namespace="ssw")
class LogCursor(hetu.BaseComponent):  # 消费方自己的游标：每个 owner 消费到了第几号
    owner: np.int64 = hetu.property_field(0, unique=True)
    last: np.int64 = hetu.property_field(0)


@hetu.define_system(namespace="ssw", components=(ChangeLog, LogCursor))
async def consume(ctx: hetu.SystemContext, owner: int):
    async with ctx.repo[LogCursor].upsert(owner=owner) as cursor:
        log = ctx.repo[ChangeLog]
        rows = await log.range(
            seq=(cursor.last + 1, np.inf), owner=owner, limit=100, phantom_check=False
        )
        expected = cursor.last + 1
        for row in rows:
            if expected < row.seq:  # 中间缺了号：一次闭区间读确认整段
                for missing in await log.range(
                    seq=(expected, row.seq - 1), owner=owner, limit=-1
                ):
                    handle(missing)  # 这次读漏了它：取行落到了进度不同的副本
            handle(row)
            expected = row.seq + 1
        cursor.last = expected - 1
```

- **`phantom_check=False`**：没读满 `limit` 时，读到的区间一直开到 `inf`，从读到提交之间同组每来一条新日志，
  消费方都要判竞态重试。消费方不依赖"区间里没有别的行"，可以关掉；读到的行照样有版本校验。一个游标对应一个
  逻辑上的消费方，同一个消费方可以有多个实例共用这个游标：游标行的版本校验保证它们不会同时推进它、重复处理。
- **缺号时先确认再跳过**：正常情况下号是连续的。缺号有两种：读写分离代理按命令分流、原生 cluster 下有多个副本
  时，一次读的取行可能落到复制进度不同的副本上，漏掉中间的行（临时的）；中间的行被删了（永久的，极少数情况下
  Redis 上提交脚本写到一半出运行时错误也会留下这种缺号）。缺号时用一次闭区间 `range` 把这一段读一遍：读到的
  补上处理；这次读开着区间校验（默认），提交时会在 master 上确认这一段确实没有行。区间的上界比一个已经提交的号
  小，新写入的行进不来，不会因为别的写入白白判竞态；号又是按提交顺序发的，这一段以后也不会再有行，可以跳过。
  副本落后导致读空、而 master 上其实有，提交时判竞态重试。每段缺口只读一次，代价不随缺口长度增长：头部裁掉一大
  段之后，新消费方从 0 开始也只多读一次。不要直接越过缺号：`phantom_check=False` 时读不到的行会被静默跳过。
- **代价**：读进事务的每一行，提交时都要在 master 上做一次版本校验，每消费一行 master 多约 1µs。能在客户端用
  订阅消费的，优先客户端消费，不占 master。
- **`handle` 里的外部副作用**（发奖励、调别的服务）会随事务重试重复执行，要自己做成幂等。
- **裁剪**：只删所有消费方都已经越过的头部。删中间的行会留下洞：服务端消费方能按上面的写法确认后跳过，客户端
  消费方会停在洞前面。库外消费方游标所在的那一行也要留着，见下一小节的注意。
- **易失表**：每次维护后号从 1 重来，消费方的游标要跟着清。
- **库外消费方**（游标存在库外，比如用 headless 读命令表、把日志同步到外部系统）：不在事务里，用
  `servant_seq_read`，写法见下一小节。
- **客户端消费**：订阅 `WatchRange("seq", cursor + 1, inf, limit, group: …)`，`seq` 要声明 `client_query="range"`，
  见[Unity 客户端 SDK](unity-client.md)。

### 库外消费方：`servant_seq_read`

游标存在库外的消费方（比如用 headless 读命令表、游标存在自己快照文件里的进程，见本页「非服务器进程读写表」）不在
事务里，拿不到上面那种提交时的确认。`Table` 上有三个给它用的非事务读，都走副本、不读 master：

- `servant_seq_head(group=...)` / `servant_seq_head_many(groups)`：这一组最近发出的号，也就是发到了第几号，没发过号
  是 0；批量版一次往返，逐组返回，计数器被写坏了的组是 None（见下文）。它只用来发现有新号、监控积压、报警：它和读行
  不在同一个快照里，**不能**拿来把游标推过没见到行的号。
- `servant_seq_read(after, limit, group=..., after_id=...)`：读游标之后的行，返回 `(rows, blocked)`。先用一条命令
  读这一组的索引，再取行。号按提交顺序发，一个节点上读到了 n 号，比它小、却没读到的号就是已经不在了，跳过；缺口只按
  读索引的那一条命令确认。取行不一定和它落在同一个节点上，索引里有、取行时却读不到的行**不跳过**，停在它前面，它记为
  `blocked`，下次再读。`after_id` 是游标那一行的雪花 id，给了就核对：游标那一号换了一行（号被复用）、游标那一行没了
  而后面有号、组里有重号，都抛 `CommitSeqDiverged`。

```python
import time

from hetu.data.backend import CommitSeqDiverged

tbl = client.table(ChangeLog)
cursors = load_snapshot()             # {owner: (seq, row_id)}，和消费方自己的状态存在同一个快照里
stopped: set[int] = set()             # 序列对不上、已经停下的组
behind_since: dict[int, float] = {}   # 计数器开始小于游标的时刻


async def poll(owner: int) -> None:
    seq, row_id = cursors.get(owner, (0, None))
    rows, blocked = await tbl.servant_seq_read(
        seq, limit=1000, group={"owner": owner}, after_id=row_id
    )
    for row in rows:
        handle(row)  # 中间没出现的号都已确认不存在
    if len(rows):
        cursors[owner] = (int(rows[-1].seq), int(rows[-1].id))
    watch_blocked(owner, blocked)  # 同一个 (号, id) 挡了很久才报警，见下文


async def poll_all(owners: list[int]) -> None:
    heads = await tbl.servant_seq_head_many([{"owner": o} for o in owners])
    now = time.monotonic()
    for owner, head in zip(owners, heads):
        if owner in stopped:
            continue
        seq = cursors.get(owner, (0, None))[0]
        if head is not None and head < seq:  # 这个副本落后、在全量同步、换簇了，或者数据回退了
            if now - behind_since.setdefault(owner, now) > 30:
                await alarm_behind(owner, head, seq)  # 报警前先 client.check_schema()，见"换簇"
            continue
        behind_since.pop(owner, None)
        if head is None:  # 计数器被写坏了：报警，照常读，读行不靠计数器（见下文）
            await alarm_counter(owner)
        elif head == seq:
            continue  # 没有新号
        try:
            await poll(owner)
        except CommitSeqDiverged as exc:
            stopped.add(owner)  # 只停这一组，别的组照常消费
            await alarm_diverged(owner, exc)
```

**注意：裁剪只删号严格小于所有消费方落盘游标的行，删之前先核对。**

- `servant_seq_read` 遇到"这一号没有行、后面有更大的号"，就认定这一号已经不在了，直接跳过，不报错。它分不清是处理
  过了才删的，还是还没处理就被删了。
- 消费方从快照文件恢复。如果裁剪按消费方运行时的进度来删，而快照比这个进度旧：崩溃重启后，快照到运行时进度之间
  的命令已经被删了，会被当成缺口跳过，消费方的状态就悄悄对不上了。所以裁剪的依据必须是**已经落盘的**游标。
- 裁剪方（服务端的 System 或运维脚本）读不到消费方本地的快照：消费方每次快照落盘成功之后，把快照里的
  `(号, 行 id)` 写回库里的一张游标表（headless session 里 upsert，一次快照一次提交），裁剪方按这张表取最小值。
- 只删号**严格小于**最小游标的行，留下每个消费方的游标那一行。它不会被正常删掉，所以它没了一定是异常，
  `servant_seq_read` 会抛 `CommitSeqDiverged`。
- 删之前先核对：最小游标那一号还是游标表里记的那一行（System 里用 `range(seq=(s, s), ...)`，headless 里用
  `servant_range(..., row_format=RowFormat.ID_LIST)`），对不上就不删、报警。数据回退之后，复用了号的新行都不大于旧的
  游标，不核对就删的话，这些从没被消费过的行会被裁掉，回退也发现不了。
- 给了 `after_id` 时不能"消费完就删"，至少留下最后处理的那一行；要消费完就删，就不能传 `after_id`，也就发现不了
  号被复用。游戏逻辑里不要删还没消费的命令，要撤销就另写一条"撤销"命令。

| 情况 | 说明 | 处理 |
|---|---|---|
| 游标那一号还是那一行 | 正常 | 接着往后读（`servant_seq_read` 自动处理） |
| 游标那一号换了一行、组里有重号、游标那一行没了而后面有号 | 序列对不上了：数据回退（故障切换丢了最后几次提交、AOF / RDB 重启、整库恢复、易失表清空），或者计数器落后于数据（手工删了计数器、内存淘汰、只导入了行） | 抛 `CommitSeqDiverged`，`reason` 说明是哪一种：停下这一组，报警 |
| 什么都没读到 | 没有新命令；或者这个副本落后；或者数据回退到了游标之前、号还没被复用 | 等。计数器持续小于游标才报警（见下） |

- **计数器持续小于游标**：一个时间窗（比如 30 秒，要大于副本延迟）里每次读到的计数器都小于游标才报警。报警要写明
  可能的原因：副本严重落后或在全量同步、换簇了、数据回退了。
- **被挡住**：`blocked` 不为 None 只说明这一轮被它挡住了，取行落到落后的副本、读完索引后行被删都会这样，下一轮
  通常就好了。同一个 `(号, id)` 挡了很久才报警：`servant_get` 一直读不到这一行，是索引残留（比如维护脚本只删了行），
  停服跑 `hetu upgrade` 重建索引；读得到，多半是有只读节点断了复制、还在回答读请求（读写分离代理、原生 cluster 都会
  把读发给它），要修好这个副本，或者把它摘掉。在那之前消费方会一直停在这一行前面，不会跳过它。
- **追上没有**：看 `rows` 为空且 `blocked` 为 None，不看游标是否等于计数器。最新的几行在消费之前就被删了的话，游标
  会停在最后见到的那一行，直到更新的一行出现；这期间计数器减游标大于 0，但没有可消费的东西。
- **快照**：游标（号和雪花 id）要和消费方自己的状态存在同一个快照里。崩溃后从快照恢复，会重放快照之后的命令：
  `handle` 要么幂等，要么状态和游标一起恢复。
- **换簇**：计数器和数据跟着换簇搬走，没重连的消费方会读到计数器全是 0、什么都读不到。报警前先
  `client.check_schema()`，遇到 `ClusterChanged` 就重连，游标照常用。
- **组很多时**：每组每轮算一次 key（约 3µs），10 万组每轮约 0.3 秒 CPU，副本上每轮也要查 10 万个 key。组多就
  降低轮询频率，或者只轮询活跃的组；组的清单要消费方自己维护（比如从游戏逻辑的房间表来）。`limit` 越大，一次读
  占住副本的时间越长，一般几百到几千行。
- **计数器被写坏**（值不是非负整数，一般是手工改坏的）：`servant_seq_head_many` 里这一组是 None，别的组照常返回；
  `servant_seq_head` 抛 RuntimeError，带上 key 和值。这一组的提交会失败，读行不受影响，所以示例里报警之后照常读
  这一组。组里还有行时，`hetu upgrade` 重建索引会把它校准到组里最大的号；组里没有行时（比如行消费完就删了）
  upgrade 不动它，要手工改成不小于所有消费方游标的值（比如游标表里最大的那个），不能直接删：删了会从 1 重新发号，
  号被复用。Redis 上它被写成了别的类型时读成 0（这时提交本身也会报 WRONGTYPE）。
- **提交中途出错留下的行**：Redis 上提交脚本写到一半出运行时错误，可能留下"有行、没有索引项"的行，按缺口跳过。之后
  重建索引会把它放回原来的号上，已经越过它的消费方不会再处理它。
- **服务端消费方**的游标和日志在同一个事务里，会一起回退，不用这样核对。

## 用于范围查询的 NumPy 模式

`await ctx.repo[Comp].range(...)` 返回一个 NumPy **recarray**——一个类型化的 C 结构体数组，而不是 Python 列表。如果你从未使用过 NumPy，跳过以下特性，退回到 `for row in rows:` 是*正确的*，但会浪费 HeTu 的 NumPy 存储所设计实现的吞吐量优势。对于一个 1000 行的 recarray，通过向量化表达式运行的代价大约相当于一个 5 行的 Python `for` 循环。

你需要 `import numpy as np` 来使用辅助函数（`np.sqrt`、`np.percentile`、`np.argsort`、`np.intersect1d`、`np.isin` …）；列方法如 `.sum()` / `.mean()` 无需导入即可使用。

### 列访问与广播

`rows.field` 是该列值的一维数组。运算符**逐元素**应用，标量会广播到整个列：

```python
rows = await ctx.repo[Player].range("level", 1, 100, limit=1000)

# 每个行到原点的距离，在 C 中向量化。
d2 = rows.x**2 + rows.y**2

# 将所有行移动 (dx, dy)
shifted_x = rows.x + dx
shifted_y = rows.y + dy
```

对于两个等长的 recarray，运算符按元素对齐：

```python
dx = players.x - targets.x
dy = players.y - targets.y
distances = np.sqrt(dx * dx + dy * dy)
```

对于 1k 行查询，Python 等价写法（`for row in rows: d = row.x ** 2 + row.y ** 2`）会慢 10–100 倍，因为内部工作被解释执行而非 SIMD 向量化。

### 布尔掩码：无需重新查询的复合过滤

对列的比较会返回一个布尔数组；用该掩码索引 recarray 会返回匹配的行：

```python
hot = rows[rows.hp < 30]
mine = rows[rows.owner == ctx.caller]
```

使用 `&`、`|`、`~` 组合掩码。**括号是必须的**——`&` 的运算符优先级低于 `<`/`==`，因此不加括号会引发错误：

```python
critical = rows[(rows.hp < 30) & (rows.shield == 0)]
```

条件是"某一组里按某字段取区间"（某个 zone 里 10～20 级、某个玩家最新的 N 条）时，直接声明复合索引（`property_field(groupby=...)`，见[概念](concepts.md)），数据库只读这一组。其他组合条件，推荐的模式是：使用一个索引列从数据库拉取一个小窗口，然后在内存中用 NumPy 进行细化。要求后端评估复合谓词会更慢，因为数据库解释查询而 NumPy 使用 SIMD。

```python
# 使用真实索引拉取一个小窗口，然后在内存中过滤。
items = await ctx.repo[Item].range(level=(10, 20), limit=200)
cheap_strong = items[(items.price < 100) & (items.attack > 50)]
```

### 聚合与统计

每个列都有内置的统计方法：

```python
total_damage = rows.damage.sum()
average_hp = rows.hp.mean()
max_score = rows.score.max()
hp_p95 = np.percentile(rows.hp, 95)
hp_std = rows.hp.std()
n_alive = (rows.hp > 0).sum()  # 通过布尔掩码计数
```

`(boolean_array).sum()` 统计 `True` 的数量——这是经典的“计数符合条件”的模式。使用它代替 `len([r for r in rows if r.hp > 0])`。

对于分组计数，`np.unique(arr, return_counts=True)` 是 `collections.Counter` 的一行等效写法：

```python
kinds, counts = np.unique(rows.kind, return_counts=True)
# kinds  = array(['chat', 'system'], dtype='<U16')
# counts = array([842, 18])
```

`len(rows)` 和 `rows.shape[0]` 都能获得行数。

### Top-N，argmin，argsort

对非索引列排序在内存中进行是可以接受的。`argsort` 返回排序后的*索引*——用这些索引来索引 recarray 以选择前 N 个，无需排序两次：

```python
# 按分数降序排名前三。
top3 = rows[np.argsort(rows.score)[-3:][::-1]]

# 离目标点最近的单行。
dx = rows.x - target_x
dy = rows.y - target_y
nearest = rows[np.argmin(dx * dx + dy * dy)]
```

在一维列上使用 `argmax`/`argmin` 会返回极值点的索引；用该索引索引 recarray 就可以得到整行。

### “连接”两个范围查询

一个常见的模式：分别查询两个索引 `Components`，然后通过 `owner`（或任何共享键）在进程内合并：

```python
positions = await ctx.repo[Position].range("zone", zone_id, zone_id, limit=500)
hps = await ctx.repo[HP].range("zone", zone_id, zone_id, limit=500)

# 两个结果集中都存在的所有者
both = np.intersect1d(positions.owner, hps.owner)
matched_positions = positions[np.isin(positions.owner, both)]
```

`np.intersect1d` 和 `np.isin` 是 `set` 交集和 `in` 成员检查的 SIMD 友好替代；它们都保持在 NumPy 域内，因此结果保持 recarray 类型，你可以继续在其上链接更多掩码。

### 何时 Python 循环才是正确答案

两种退回到 `for` 循环也没问题（或不可避免）的情况：

- **逐行数据库写入。** `ctx.repo[Comp].update(row)` 和 `upsert(...)` 是异步的，一次操作一行。显式遍历：`for r in rows: await ctx.repo[Comp].update(r)`。
- **真正异构的逐行工作。** 每行分支到不同的表或不同的外部服务无法向量化；循环比扭曲的 NumPy 更清晰。

对于其他所有情况——过滤、算术、统计、排序、连接——都保持在 NumPy 中。

## 每 `Component` 多后端

每个 `@define_component` 都接受 `backend="<name>"`，其中名称匹配配置中 `BACKENDS:` 块的一个键。不同的 `Components` 可以位于不同的物理数据库上：

```python
@hetu.define_component(namespace="Game", backend="hot")
class Position(hetu.BaseComponent): ...


@hetu.define_component(namespace="Game", backend="cold")
class GameLog(hetu.BaseComponent): ...
```

硬约束：**一个 `System` 引用的每个 `Component` 必须共享同一个后端**。集群构建器在启动时会拒绝混合后端的集群。因此实际上，“多后端”是指“不同组的关联 `Components` 位于不同的数据库上”。目前仅支持 Redis；其用途在现阶段有限，它是为未来扩展而设计的。

后端名称默认为 `"default"`。如果不存在名为 `"default"` 的键，则 `config.yaml` 的 `BACKENDS:` 中列出的第一个后端也会被视为默认后端。

## 易失性组件

`@define_component(volatile=True, ...)` 将一个 `Component` 标记为**易失性**：其行应在模式维护期间被清除，并且它们可以用于 `direct_set` 低级写入（引擎使用它进行快速非事务性更新，例如内置 `Connection` `Component` 上的 `last_active`）。

在以下情况使用易失性：

- `Component` 表示瞬态运行时状态——连接、会话、租约、临时排行榜——你在全新服务器启动时也会重建它们。
- 你存储的行的真实数据源在其他地方（外部服务、另一个 `Component`），而易失性副本只是缓存。

不要对玩家数据、货币或任何你在部署之间关心的数据使用易失性——`hetu upgrade` 被允许清除这些表。

## `core` 命名空间：无需 `System` 引用即可加载

通常，一个 `Component` 只有在至少一个 `System` 通过 `components=(...)` 引用它时，才会注册到 `ComponentTableManager`（即它会获得一个可以进行查询的真实后端表）。如果你 `@define_component` 了某个东西但从未将其连接到 `System` 中，引擎会将其视为死代码并跳过。

`namespace="core"` 是唯一的例外：在启动时，集群构建器通过合成一个引用它的空全局 `System` 自动固定每个核心 `Component`。然后无论用户代码做什么，该 `Component` 都会出现在每个命名空间的表管理器中。

为什么引擎需要这样：HeTu 自己的基础设施表——`Connection`（每个已登录连接的记录，登录时插入）和 `WorkerLease`（SnowflakeID 工作器 ID 池）——是通过 `tbl_mgr.get_table(Connection)` 从引擎内部直接访问的。它们从未被用户定义的 `Systems` 引用。如果没有 `core`，这些表就不会被创建，引擎也就无法跟踪连接或分配工作器 ID。

对于应用程序代码，这主要是一个实现细节。合法的用户端使用场景很窄：你想让某个 `Component` 存在于数据库中，但只能通过直接后端调用（`direct_set`/`direct_get`）进行读写。如果某个常规 `System` 会触及它，那就给它一个普通的命名空间——它会被自动加载。

## 自定义消息管道层

线路协议是一个 `MessageProcessLayer` 对象栈：每一层为外发数据编码并解码传入数据。`hetu/CONFIG_TEMPLATE.yml` 中的默认栈是 `jsonb → zlib → crypto`。你可以通过子类化来替换或添加层：

```python
# myproto.py
from hetu.server.pipeline import MessageProcessLayer


class FramingLayer(MessageProcessLayer, alias="framing"):
    def is_handshake_required(self) -> bool:
        return False

    def encode(self, layer_ctx, message):
        return b"\x01" + message  # 此处的 message 是 bytes

    def decode(self, layer_ctx, message):
        assert message[:1] == b"\x01"
        return message[1:]
```

在 `config.yml` 中：

```yaml
PACKET_LAYERS:
  - type: jsonb
  - type: zlib
    level: 1
  - type: framing       # ← 你的层，由 `alias` 标识
  - type: crypto
    auth_key: ...
```

需要记住的三条规则：

- 子类会在其 `alias`（在类头中声明）下自动注册。`MessageProcessLayerFactory.create(type=...)` 通过别名解析它。
- **顺序很重要，并且必须与客户端匹配。** 编码在外发时从上到下运行；解码在传入时从下到上运行。如果客户端以不同的顺序运行这些层，它将无法与你的服务器通信。
- 是否需要握手指定（`is_handshake_required()`）决定它是否在 websocket 打开期间有机会协商参数。大多数层（压缩、分帧）返回 `False`。默认的 `crypto` 层返回 `True` 以执行 ECDH 密钥交换。

Unity SDK 附带了匹配的默认值。如果你添加了自定义层，你需要一个匹配的客户端实现——线路上没有自动发现机制。
客户端在连接之前配置：默认连接用 `HeTuClient.Instance.SetupPipeline(...)`；`new HeTuSessionClient(name)` 出来的
会话自带一条连接，用 `session.SetupPipeline(...)`（只能在会话不在运行时调用）。层对不上时服务器会以 4002 断开握手。

## 自定义 HTTP 端点

HeTu 内置的 web 服务器是 aiohttp，客户端 SDK 的 websocket 入口只是它上面的一条路由。你可以用 `@hetu.define_route` 在旁边挂上自己的普通 HTTP 路由——文件下载、后台页面、健康检查等：

```python
import hetu
from aiohttp import web


@hetu.define_route("/hello/{name}")
async def hello(request: web.Request) -> web.StreamResponse:
    return web.Response(text=f"hello {request.match_info['name']}")
```

被装饰的函数就是 aiohttp 的 handler：唯一的参数是 `web.Request`，返回 `web.Response`、`web.json_response(...)`、`web.FileResponse` 之类。路径参数写成 `{name}`（可以带正则，如 `{id:\d+}`），在函数里从 `request.match_info` 取。装饰器必须在引擎加载你的 app 文件时执行，也就是写在模块顶层，和 `@define_system` 一样。

- `methods` 指定接受哪些 HTTP 方法，默认只有 `GET`，比如 `@hetu.define_route("/upload", methods=["POST"])`。用别的方法请求这个路径会得到 405。
- 其余关键字参数原样透传给 aiohttp 的 `UrlDispatcher.add_route`（如 `name`）。
- 请求体的上限是配置项 `REQUEST_MAX_SIZE`（默认 100MB），超过返回 413。
- **不要拿路径参数拼文件路径**：`match_info` 里的值已经 URL 解码过，`/download/..%2Fconfig.yml` 拿到的
  就是 `../config.yml`，照拼就会读到目录外的文件。提供文件下载请用下面 `on_server_setup` 里的
  `add_static`，它会规范化路径、不出目录。

它们就只是普通的 web 端点：不经过 HeTu 的 `Permission` 权限体系，拿不到 `SystemContext`，也没有数据库访问——鉴权、限流、输入校验都需要你自己写。需要客户端 SDK 调用的游戏逻辑，请用 `define_system` / `define_endpoint`。

单条路由表达不了的场景——静态文件目录、中间件、子应用、开服 / 关服时要做的事——用 `@hetu.on_server_setup`，它把 aiohttp 的 `web.Application` 交给你：

```python
@hetu.on_server_setup
def setup(app: web.Application):
    app.router.add_static("/download", "/data/files")
```

需要记住的三件事：

- `/hetu/...` 是 websocket 入口的保留路径，`define_route` 会拒绝它。`/` 则**不是**保留路径：你注册了它（`define_route` 或在 setup 回调里注册都行），你的页面就会顶掉 HeTu 的默认欢迎页。
- setup 回调在每个 worker 进程里、每次开服建 app 时执行一次，此时后端还没连接、也还没开始监听；多进程时管理进程不执行它。它在 `define_route` 的路由挂好之后执行，出错就中止开服。需要每个 worker 初始化、清理的东西（比如一个连接池），在回调里挂到 `app.on_startup` / `app.on_cleanup` 上。
- 你的路由和 websocket 游戏流量共用同一个事件循环，且每个 worker 都会提供服务。处理函数应保持无状态；生产环境中大文件或慢速下载建议交给前置的 Caddy/CDN，而不是穿过游戏 worker。

## 可操作性可见性：重放与慢日志

HeTu 暴露了三个容易被忽略的专用日志记录器：

- **`HeTu.replay`** —— 每个连接事件（握手、RPC 调用、非法请求、websocket 关闭）都会以 `INFO` 级别发送到此日志记录器。默认配置将其写入循环的 `replay.log`。逐行重放该日志可以重现服务器看到的精确顺序——对于诊断“我无法重现”的 bug 非常宝贵。将级别设置为 `ERROR` 可完全禁用（引擎会快速路径处理字符串格式化开销）。
- **`HeTu.root` 慢日志** —— 引擎会测量每个 `System` 调用的挂钟时间和 `RaceCondition` 重试次数。当单个调用超过约 1 秒或 5 次重试时，它会记录一条警告，其中包含该工作器上最慢/争用最激烈的 `Systems` 的前 20 个表。每个工作器随机选择一个 60–600 秒的抑制间隔，以避免所有副本同时打印相同的警告。
- **`HeTu.stats` 周期统计** —— 配置 `STATS_INTERVAL`（秒，缺省 0 = 关）大于 0 时，每个工作器每隔这么久打一行 `📊 [Stats] ` + 紧凑 JSON。窗口量是距上一行的增量：`cpu`（本进程用掉的 CPU 秒）、`lag`（事件循环延迟 `[平均, 最大]` 毫秒）、`hub`（订阅处理的 tick 数与挂钟秒数）、`push` / `reply`（发出的推送 / 其余帧的 `[帧, 字节]`，字节是压缩加密之后的）、`throttle`（因推送额度 `SERVER_SEND_LIMITS` 被延后发出的推送 `[帧, 延后秒数之和, 最长延后秒]`，延后 = 取走发出的时刻 − 开始等的时刻）、`outbox`（单个连接的待发区被取走时攒着的行数，取窗口里的最大值，客户端网络拥塞时攒下的也算）、`pool`（Redis 连接池满了排队的 `[次, 秒, 最长秒, 超时]`）、`sys`（每个 `System` 的 `[次, 秒, 最长秒, 冲突, 失败]`，客户端调用、嵌套调用、未来调用都算，重试算在同一次里）、`future`（本工作器取出的未来调用 `[条, 晚的秒数之和, 最晚秒]`，晚 = 取出时刻 − 到期时刻）。瞬时量：`t`（打这一行的 epoch 秒）、`conn`（连接数）、`subs`（`[订阅对象, 成员]`，共享的订阅算一个对象）、`due`（已到期 1 秒以上、还没被取走的未来调用条数；各工作器读的是同一张表，汇总时取最大）。可以交给日志平台按工作器画曲线，或在压测时按行解析；要单独调级别、写到别的文件，就配 `HeTu.stats` 这个日志记录器。

两者都在 `config.yml` 的 `LOGGING:` 部分（标准 `dictConfig`）中配置。你会在 `hetu/CONFIG_TEMPLATE.yml` 中通过处理器名称看到它们。

## SnowflakeID 与工作器 ID

HeTu 中的每个行 ID（`row.id`）都是一个 64 位 Snowflake：

```
1 符号位 | 41 时间戳(毫秒) | 10 工作器 ID | 12 序列号
```

你实际关心的数字：

- 每个工作器每毫秒 4096 个 ID。
- 整个集群最多 1024 个工作器（租约池）。
- 从纪元（`2025-12-18` UTC+8）起有 69 年的余量。

工作器 ID 由 `WorkerKeeper` 自动租用：Redis 后端的租约存为 Redis 键，每 5 秒续租一次，如果进程在未释放租约的情况下死亡，该槽位会在租约过期（60 秒）后被回收。SQLite 后端（仅用于开发）直接使用进程在本机的序号。

同一个容器重启、或者多进程时管理进程以同一序号重启了 worker，会接回原来的 ID，免得几百个 worker 一起非正常重启时，新旧两份把 1024 个 ID 用光（正常关服会释放租约，没有这个问题）。接回之前要确认旧租约已经至少 20 秒没人续约，所以非正常退出后马上重启的，开服最多多等 20 秒。

为了区分同一台宿主机上主机名相同的容器（比如 host 网络），每个容器第一次启动时会在 `/var/tmp/hetu-node-token` 存一个随机 token：

- 镜像里不要带这个文件。从跑过 HeTu 的容器 commit 镜像、或者构建镜像时跑过 `hetu start` / `call` / `shell`，都会把它带进去。几个容器拿到同一个 token 不会撞号，但接不回原来的 ID、开服要多等，日志里会报 ERROR。
- 重启时如果是新建容器（k8s 在同一个 pod 里重启容器就是这样，很多编排器重启任务时也是），或者 `/var/tmp` 是 tmpfs，token 会变，接不回原来的 ID。k8s 上需要的话，把 `/var/tmp` 挂成 pod 级的 `emptyDir`，只挂给 pod 里的一个 HeTu 容器。

启动时，引擎会从 `WorkerLease` `Component`（一个 `core`/易失性表）恢复*上次持久化的时间戳*，如果系统时钟回退，会等待一个短暂的宽限期——这是 HeTu 在主机重启后 NTP 调整时防止重复 ID 的防御机制。

对于你的代码，实际影响很短：

- `id` 是为你生成的；切勿自己赋值。
- `BaseComponent.new_row()` 在底层调用 `SnowflakeID().next_id()`。如果你批量插入，首选 `new_rows(N)` 以便所有 ID 来自同一个单调突发。
- 时钟回滚保护意味着**时钟严重错误的服务器将拒绝发出 ID 并停止工作**。运行 NTP。如果你必须修复回滚，请重新启动受影响的工作器——管理者会自动重新播种时间戳。
- 发号前要求最近 15 秒内确认过租约（每 5 秒续一次）。续约连续失败、或者一个 `System` 用同步计算把事件循环堵住超过约 10 秒，之后发号会报 `WorkerLeaseExpired`，直到下一次续约成功。耗时的同步计算请放到线程池或进程池里。

## 非服务器进程读写表（`hetu.headless`）

有些进程需要和 HeTu 服务器共用同一个后端，却**不是** HeTu 应用：比如独立的战斗模拟进程——它不起 Web 服务器、不定义 `System`、不收客户端连接，只想读一张命令表、写一张回报表、和服务器双向维护一张租约表。`hetu.headless` 就是给这类**可信内部进程**用的表直读写客户端。

```python
import hetu.headless

client = await hetu.headless.connect(
    backend_config,                      # config.yml 里 BACKENDS[x] 那个 dict，Redis 与 SQLite 都支持
    instance="my-region",                # INSTANCES 里的实例名，表按实例隔离
    components=[BattleCommand, "BattleReport", BattleSim],  # 组件类或组件名，可混用
)
```

它的原则只有一条：**写入走与 `System` 完全相同的 `Session.commit()` 提交路径**。表级 PUBLISH、keyspace 通知、乐观锁版本检查、unique 校验都在那一层，所以客户端的 `WatchRow` / `WatchRange` / 整表订阅，以及服务器自己的订阅和 FutureCall，都分不出一行是 `System` 写的还是 headless 进程写的。为此它**不做**的事同样明确：不 import aiohttp、不需要 app 文件、不建簇、不建表、不迁移、不发雪花 id、**不做权限 / RLS 检查**——把它当成一条可信的内部数据库连接，只给你自己的进程用。

### 认表：cluster_id 与 schema 来自服务器 meta

服务器建表时会把组件的 schema 和 `cluster_id` 写进表 meta。`connect()` 只读 meta，不本地重算簇：

- 表不存在 → `TableNotFound`。建表 / 迁移权归服务器，先 `hetu start` 一次再连。
- 传**组件类**：本地定义与 meta 比对**数据布局**——`namespace`、列名、dtype、unique、index、groupby、commit_seq——不一致抛 `SchemaMismatch`，异常消息逐条列出差异（方向为“服务器 -> 本地”）；meta 里有本版本不认识的列属性（更新版本的 HeTu 加的）也算不一致，headless 客户端要和服务器一起升级。`permission` / `rls_compare` / `volatile` 这类与 headless 无关的字段差异被忽略，`default` 差异只告警。
- 传**组件名**：直接用 meta 里的 schema 生成类，进程里零共享代码；需要类时取 `client.table("BattleReport").comp_cls`，`new_row(id_=...)` 照常用。

### 读：`Table.servant_*`

`client.table(comp)` 返回的就是引擎的 `Table`，非事务读沿用它的 `servant_get` / `servant_range`，外加批量的 `servant_get_many(ids)`，以及给提交序号列用的 `servant_seq_head` / `servant_seq_head_many` / `servant_seq_read`。轮询命令队列的写法：

```python
cmd_tbl = client.table(BattleCommand)
rows = await cmd_tbl.servant_range("created_at", watermark - 2.0, float("inf"), limit=4096)
for row in rows:
    if row.seq > cursor[row.system_id]:   # 按每系 seq 去重
        ...
```

注意 `right` 不能省略——省略等于“精确等于 `left`”，不是 `>=`。`float("inf")` 在所有后端都可用。`servant_*` 走只读副本，本就允许落后，配合水位线回看与 seq 去重即可；批量重读某些行时用 `servant_get_many`。不要用 `Table.direct_set`：它绕过事务，不保证通知一致。

要连号、不漏的命令表，给它加提交序号列（`commit_seq`），用 `servant_seq_read` 消费，见本页「binlog 式同步」的库外消费方一节。不要拿 `servant_range` 结果里的缺号当缺口跳过：它先查索引、再逐行取，取行落到落后的副本时读不到的行会被静默跳过。

### 写：`client.session(*comps)`

```python
async with client.session(BattleReport, BattleSim) as s:
    await s[BattleReport].insert(BattleReport.new_row(id_=-report_key(r)))
    async with s[BattleSim].upsert(system_id=7) as sim:
        sim.epoch += 1
# 退出即 commit；RaceCondition 会抛出

async for attempt in client.session(BattleSim).retry(5):   # 或让它自动重试
    async with attempt as s:
        ...
```

`s[Comp]` 就是引擎的 `SessionRepository`（`insert` / `update` / `upsert` / `delete` / `get` / `range`），没有第二套 API。几条规则：

- **同簇**：一个事务里的组件必须属于同一个簇，否则 `ValueError`，绝不静默拆成两个事务。簇由服务器侧 `System` 的引用关系决定：想让几张表能在一个事务里写，就让服务器有一个 `System` 同时引用它们；不被任何 `System` 引用的表要定义成 `namespace="core"`（见上一节）。
- **不发号**：headless 进程没有 worker id 租约，`connect()` 也不初始化 `SnowflakeID`。所以 `insert` 的行必须 `new_row(id_=...)` 显式给出非零 id（`id == 0` 直接报错）；`upsert` 只有锚定 `id=<显式值>` 时允许新建，锚定其它 unique 字段未命中会抛 `LookupError`——那种行由服务器 `System` 预建，headless 只更新。约定用**负数 id**：雪花 id 恒正，负数区专供 keyed 行（与 `ensure_future_call` 一致），例如 `id=-report_key`。
- **幂等重发**：回报表用确定性 id 时，进程崩溃重启后重发同一批，写成 `upsert(id=-key)`——命中就走 update，字段没变连写都不写；`insert` 则会撞 `UniqueViolation` 让整批失败。
- 事务内的读取默认只走 master（`only_master=True`）：headless 写量小，读副本省不了什么，却会把复制延迟变成 `RaceCondition` 空转。

### 迁移与 `check_schema()`

服务器 `hetu upgrade` 迁簇会把旧簇前缀下的**全部**键改名，包括 headless 之前写的行；但没重启的 headless 进程会继续写到旧前缀，成为服务器看不见的孤儿数据。运维规则是**迁簇 / 改 schema 后必须重启 headless 进程**；代码里再加一道保险：

```python
async def lease_loop():
    while True:
        await client.check_schema()  # TableNotFound / ClusterChanged / SchemaMismatch → 退出进程交给 supervisor 重启
        async with client.session(BattleSim) as s:
            async with s[BattleSim].upsert(system_id=sid) as row:
                row.owner_host, row.lease_until = me, now + 30
        await asyncio.sleep(10)
```

`check_schema()` 只报错不自动换 `cluster_id`——你手里拿着的 `Table` 是不可变的，静默换掉会让在飞的事务和缓存的表对象不一致。

### 线程与 event loop

headless 可以在非主线程的 event loop 上创建与使用，不依赖 Web 服务器；典型部署是 sim 线程跑同步 numpy 循环、HeTu 跑在旁边一个线程的 loop 上。唯一的约束：**`connect` / 使用 / `close` 必须在同一个 loop 上**（Redis 异步连接绑定 loop），一个 loop 一个 client。`await client.close()` 只关连接，无租约、无消息队列，进程被 kill 不留任何跨进程状态。

## 接下来去哪儿

- **[运维](operations.md)** —— 生产部署、Redis 拓扑、`hetu` CLI 以及 `config.yml` 的其余部分。
- **[API 参考](api/)** —— 本页引用的所有公共符号。
