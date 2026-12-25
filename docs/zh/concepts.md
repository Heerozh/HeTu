---
title: "概念"
description: "HeTu 的 ECS 模型、订阅系统、权限和事务保证。"
type: docs
weight: 30
prev: tutorial/chat-room
next: unity-client
---

本页解释 HeTu 背后的思维模型，帮助您自行推理性能、事务和安全，而非猜测。

## ECS 简介

HeTu 以自身的形式使用实体-组件-系统模式，而非某些 Web 框架中已获得的数据映射器含义。
**`实体`** 是隐式的——每一行携带一个 int64 的 `id`，这就是实体。**`组件`** 是类型化的表（每种逻辑类型的数据一张表）。
**`系统`** 是在事务内操作这些表的异步函数。没有继承、没有按行方法、也没有中央“世界”对象。状态存储在 Redis（开发时可用 SQLite）中；系统是无状态的。

## 组件

`组件` 是由 NumPy 结构化数组支持的类型化表。您使用 `@define_component` 声明它，并为每列添加一个 `property_field()`：

```python
@hetu.define_component(namespace="Chat", permission=hetu.Permission.EVERYBODY)
class ChatMessage(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0, index=True)
    text: str = hetu.property_field("", dtype="U256")
```

几个让新用户惊讶的不变规则：

- **字符串是固定宽度的。** `dtype="U256"` 是一个 256 字符的 UTF-32 列；更长的值在赋值时就被悄悄截断了，这是使用类 NumPy C 结构存储的代价。查询值却不会截断，所以之后拿原值查不到这一行（`get` 返回 None、`range` 为空）；`upsert` 要新建行时锚定值放不下会直接报 `ValueError`。客户端传来的字符串（名字、单号之类）存进去或拿来查询之前，先用 `MyComp.str_max_len("name")` 检查长度，超长的拒绝掉。
- **列的类型只能是数字、字符串、bytes。** 写成 `list`、`dict` 或别的 Python 类，定义组件时就报错。枚举要写明数字类型：`kind: ItemKind = hetu.property_field(ItemKind.SWORD, dtype=np.int8)`；读出来是整数，枚举继承 `IntEnum` 就能直接比较。
- **bytes 列也是固定宽度的，结尾的 `\x00` 存不住。** `dtype="S16"` 是 16 字节的列，更长的值同样会被截断（存 UTF-8 文本时可能切在多字节字符中间，读出来解码失败，文本请用 str 列），不足 16 字节的用 `\x00` 补齐，所以值结尾的 `\x00` 会被当成补齐丢掉（中间的不受影响）：`b"ab\x00"` 读回是 `b"ab"`，和 `b"ab"` 是同一个值，查询、unique 都按这个算。str 列结尾的 `"\x00"` 也一样。可能以 `\x00` 结尾的二进制（小端打包的整数、msgpack、哈希、uuid 的 bytes）不要原样存：定长的读出来用 `.ljust(16, b"\x00")` 补回原长，变长的转成 hex 或 base64 再存，数值直接用整数列。
- **没有空值。** 每一列都有默认值；您无法判断某个值是“已设置”还是“仍为默认值”。如果您需要可选数据，请将其拆分为单独的组件，并通过 `owner` 进行连接。
- **字段名不能和 NumPy 行属性同名。** 单行数据是 `np.record`，多行是 `np.recarray`，读属性时 NumPy 自己的属性优先：字段若叫 `size`，`row.size` 读到的是 NumPy 的 `size`，而不是字段值。所以 `size`、`item`、`shape`、`data`、`round`、`sort` 这类名字（以及 Python / C# 关键字）在定义时就会报错，请换成 `bag_size`、`item_id` 这样更具体的名字。
- **SQLite 只用于开发。** SQLite 后端在本地库文件上模拟 Redis 的行为（索引排序、提交校验、订阅通知都与 Redis 一致），免装服务、方便调试，但不考虑性能；生产请用 Redis。
- **一种索引类型，两种风格。** 索引始终是有序集合，支持 `range()` 查询和订阅（客户端订阅能怎么按它查要另外开放，见[客户端能怎么查](#客户端能怎么查)）。`unique=True` 是相同的排序索引，外加提交时的唯一性检查，同时隐式开启 `index=True`。`point_sub=True` 声明这个索引支持高效点订阅（见[订阅](#订阅)），同样隐式开启 `index=True`。同一个值下的多行按 `id` 从小到大排；雪花 id 随生成时间递增（不同服务器之间有时钟误差），所以 `range("owner", 5, desc=True, limit=N)` 取的就是这个值下最新插入的 N 行。
- **复合索引：按组有序。** 在字段上加 `groupby="zone"`，得到"按 zone 分组、组内按本字段排序"的索引，索引名仍是本字段名：`level = property_field(0, groupby="zone")`。查询要同时用等值给出全部分组列，如 `range(level=(10, 20), zone=3)`、`get(name="abc", zone=3)`，只读这一组的行，提交时的防幻读校验也只看这一组。配上 `unique=True` 就是组内唯一，不同组可以同值。分组列只能是整数、str、bytes 字段，可以修改，索引会跟着搬到新组；不支持只给部分分组列，也不支持在分组列上给区间或跨组扫描；跨组的数（比如玩家的全服名次）把各组的 `count()` 加起来，见[只数不读](advanced.md#只数不读count)。字符串分组列要给足列宽：写入时超长的值会被截断，前 N 个字符相同的落进同一组；查询、`upsert` 给的分组值超过列宽会报 `ValueError`，不会查到别的组。分组列能用整数 id 就用整数。每组单独存成一个 zset：每组有几行以上时比一个大索引更省内存，分组值是长字符串、每组又只有一两行时最多会多用到 1.5~3.7 倍。旧版 HeTu 读不了用了 `groupby` 的组件的 schema，升级时新旧版本不要混跑同一个库。
- **提交序号列：提交时才发号。** `seq: np.int64 = property_field(0, commit_seq=True, groupby="owner")` 声明一个由提交脚本发号的列：所有检查都通过之后才发号，每组（不写 `groupby` 就是整张表）从 1 起连续编号、按提交顺序，冲突、重试、失败的事务都不消耗号；号只增不减，删了行也不回收。在同一个节点上读到 k 号时，1..k-1 号（没被删的）一定也读得到，适合做 binlog 式的同步，消费方的写法见[高级功能](advanced.md)的「binlog 式同步」。
    - 这一列由提交脚本写：insert 时必须是 0，update 不能改它，已经有号的行也不能改分组列。只能是 `np.int64`、default 必须是 0，不能同时 `unique`（组内唯一由发号保证），一个组件最多一个，也不能拿它当别的索引的分组列。
    - 事务里 insert 之后、提交之前它一直是 0，按这一列查不到这些行（按 id、按别的索引能查到）；提交之后读回来、订阅推送的才是真正的号。库里的 0（以及负数）表示没有号，比如给已有数据的表新加这一列时，历史行都是 0。
    - 号可能被复用：主库故障切换丢了最后几次提交、主库崩溃后用 AOF / RDB 重启、整库从备份恢复，数据和号都会回退；易失表每次维护清空，号从 1 重来；只导入了行、或者手工删了计数器，要跑一次 `hetu upgrade` 校准。
    - 新旧版本不能混跑。旧版的服务器、`LocalApp`、按组件名连接的 headless 客户端读到带 `commit_seq` 的 schema 会报错、拒绝启动；但**传组件类连接的旧版 headless 客户端不会报错**，它会照旧写入没有号（0）的行，消费方永远看不到这些行。所以要先升级 headless 客户端，再打开 `commit_seq`。
- **`namespace=` 只是一个标签。** 任何字符串都可以。运行中的服务器在启动时绑定到恰好一个命名空间（`--namespace`），并且只加载该命名空间的 `系统` 和 `端点`；如果这些 `系统` 引用了其他命名空间的 `组件`，则这些组件也会随之加载。要托管多个命名空间，请启动多台服务器。
    - 例外是 `namespace="global"`：它的 `系统` 和 `端点` 会加载进每个命名空间，用于在项目间通用。`define_endpoint` 不写 `namespace` 时默认就是 `global`（`define_system` 的默认值是 `default`）。global 的定义不能和命名空间自己的同名（`系统` 比 `系统`；`端点` 比 `端点`，带 `permission` 的 `系统` 会生成同名的 `端点`，也算在内），同名时启动报错。

## 系统

`系统` 是用 `@define_system` 装饰的异步函数。它通过 `components=(...)` 声明它接触的 `组件`，并在事务内运行：

```python
@hetu.define_system(
    namespace="Chat", components=(ChatMessage,), permission=hetu.Permission.USER
)
async def user_chat(ctx: hetu.SystemContext, text: str):
    row = ChatMessage.new_row()
    row.owner = ctx.caller
    row.text = text
    await ctx.repo[ChatMessage].insert(row)
```

`ctx` 参数携带事务（`ctx.repo[Component]`）、调用者 ID（`ctx.caller`）、每个连接的状态（`ctx.user_data`）以及用于调用其他 `系统` 的句柄（`ctx.depend["other_system"]`）。

### 系统集群——隔离单元

`components=` 声明不仅仅是一个提示；引擎根据重叠情况将 `系统` 分组为**放置在一起的集群**。两个 `系统` 的 `components=` 集合共享至少一个 `组件` 时，它们位于同一个集群中。不同集群中的 `系统` 从不冲突，并行运行；同一集群中的 `系统` 竞争同一组行。

```mermaid
---
title: 集群示例
---
graph TD;
    subgraph "集群 1"
        System_A --> Component1;
        System_B --> Component1;
    end
    subgraph "集群 2"
        System_D --> Component3;
        System_D --> Component2;
        System_C --> Component2;
    end
```

实际影响：准确声明 `components=`；包含额外的 `组件` 可能会降低系统性能。

### 使用 `depends` 调用另一个 `系统`

一个 `系统` 可以调用其他 `系统`，并使它们在**同一事务内**运行。在 `depends=` 中预先声明调用，然后通过 `ctx.depend[...]` 调用它：

```python
@hetu.define_system(namespace="Shop", components=(Stock,))
async def add_stock(ctx, owner, qty):
    async with ctx.repo[Stock].upsert(owner=owner) as s:
        s.value += qty


@hetu.define_system(
    namespace="Shop",
    components=(Order,),
    depends=(add_stock,),
    permission=hetu.Permission.USER,
)
async def pay(ctx, order_id):
    async with ctx.repo[Order].upsert(id=order_id) as o:
        o.paid = True
        await ctx.depend["add_stock"](ctx, o.owner, o.qty)
    return hetu.ResponseToClient("ok")
```

它带来的好处和代价：

- **一个会话，一次提交。** 子 `系统` 通过同一个 `ctx.repo[...]` 进行读写，因此要么全部提交，要么 `RaceCondition` 从父系统的顶层重试整个调用。事务里的读（`get`、`range`）看得到本事务前面已经写入、还没提交的行，所以父子 `系统` 各自写了“查不到就发放”，同一次调用里也只会发一份。
- **组件继承。** 父系统透明地获得子系统声明的组件访问权限——您无需在父系统的 `components=` 中重复它们。
- **返回值传递。** 子系统返回的任何值就是 `await ctx.depend[...]()` 返回的值。`ResponseToClient` 仅在最外层的 `系统`（客户端通过 RPC 调用的那个）中才有意义。
- **集群合并。** 所有通过 `depends` 链接的 `系统` 最终会位于同一个放置集群中，就好像它们的 `components=` 进行过并集操作一样。这是共享事务的代价；请相应规划您的依赖图。
- **必须声明。** 调用不在 `depends=` 中的 `系统` 会在运行时引发错误——没有隐式的跨 `系统` 调用。

这是组合事务逻辑的正确工具。对于“我只想重用一些代码”的情况，这是错误的工具——为此，编写一个接受 `ctx` 的普通异步辅助函数并直接调用它。

### `RaceCondition` 和自动重试

HeTu 使用乐观并发。每个会话维护一个它所读取或写入的行的 `IdentityMap`。提交时，引擎会针对 Redis 检查每个行的版本、每次 `range` 读过的区间（区间里新增了行也算变化），以及按 id 读空（`get(id=)`、`get_by_id`）的行仍然不存在。如果底层有任何变化，提交会因 `RaceCondition` 而中止，引擎会自动从顶层**重新运行 `系统`**，最多重试 `retry=` 次（默认 9999）。

两个含义：

- 您的 `系统` 主体必须是**安全可重入的**。除非该请求是幂等的，否则不要在 `系统` 内部发送 HTTP 请求。
- 运行时间较长的 `系统` 更容易失去竞争。保持它们简短；将慢速工作推送到一个不持有事务的单独 `端点` 中。

## 端点（高级）

`端点` 是底层的 RPC 原语；`系统` 是具有事务主体的 `端点`。仅当以下情况时才需要编写原始的 `端点`：

- 您希望从单个客户端 RPC 调用多个 `系统`，且每个 `系统` 独立提交。
- 您希望执行完全不涉及 `组件` 的工作（验证、扇出到外部服务）。

```python
@hetu.define_endpoint(namespace="Chat", permission=hetu.Permission.USER)
async def whoami(ctx: hetu.EndpointContext):
    return hetu.ResponseToClient({"id": ctx.caller})
```

**注意：** 通过 `端点` 调用的 `系统` **不共享**事务。每个系统独立提交。如果您需要跨多个 `组件` 的原子性，请声明一个将所有这些组件列在其 `components=` 中的单一 `系统`。

## 订阅

客户端通过三个操作向服务器请求实时行数据：

- **`select(Component, key=value)`** — 单行，通过唯一键查找。
- **`range(Component, index, low, high, limit)`** — 索引上的排序切片，每次更改都会刷新。
- **`table(Component)`** — 整张表，一次拿到你有权限看到的全部行，之后按行收增量。

在后台，`SubscriptionBroker` 监视 Redis 的发布/订阅以获取行更改，根据客户端的权限级别过滤它们，并通过 WebSocket 推送增量。推送按 `1/UPDATE_FREQUENCY`（默认 100ms）合批，一次变更通常在 100～200ms 内到达客户端。

订阅受与 `系统` 相同的权限系统检查，因此客户端无法订阅其无权查看的数据。客户端能按哪些索引、用哪种方式
查，由组件上的 `client_query` 声明决定，默认只能按 `id` 点查（见[客户端能怎么查](#客户端能怎么查)）。

**订阅是尽力而为的最终一致。** 正常负载下约 99% 的情况，客户端收到的都是最新数据；Redis 压力过大
（副本复制延迟超过约 100ms）时，客户端可能残留旧数据，直到该行下次变更。原因是通知只说"这行变了"、
不带内容，服务端收到后去随机副本重读，而发通知的节点和被读的副本可能不是同一个：服务端在每条通知
之后（以及订阅生效、断线重连之后）都至少隔一个合批间隔再读一次，副本的复制延迟在这个间隔以内，
读到的就一定是最新值。需要强一致的判断（扣钱、发奖、校验）请放在 `System` 里读——写事务有乐观锁
兜底——不要依赖客户端手里的订阅数据。

**调用一返回就要用订阅数据的，用等推送的调用。** `System` 调用的回复在提交后立即发出，比它引起的推送
早约一个合批间隔。客户端发 `rpcs`（SDK 的 `CallSystemAwaitPush`）时，服务端照常回复，同时在本 worker
的订阅器里放一个栅栏：在它之前收到的变更通知都处理完、推送都发出之后，再发一帧 `["sync", id]`，SDK
收到它才算调用完成。不读 master、不多读副本，代价是完成时间晚约一个合批间隔。

**推送有发送额度。** 每个连接收推送的速度受 `SERVER_SEND_LIMITS` 限制（每帧推送用掉一个令牌，见运维文档）。额度
不够时推送留在服务端继续合并，各订阅轮流发，连接不会断开，只是推送变慢：一次提交改了几个订阅时，客户端可能隔一段
时间才陆续看到它们；等推送的调用也要等积压的推送发完才完成。

**同一查询在 worker 内共享。** 不按行级权限过滤的订阅——组件权限是 `EVERYBODY`、`USER`，或者调用者
是 admin——在同一个 worker 里按查询共享：订了同一查询的连接共用一个订阅，每次变更服务端只读一次、
比对一次，后订的连接直接拿到现成的结果，不读库。所以全服聊天（几千人都订"最近 N 条"）、公告、
排行榜这类公共查询，订阅的读与比对与人数无关，剩下的主要是给每个连接编码、发送推送。`OWNER` /
`RLS` 组件的订阅按连接各自过滤、不共享，成本随人数增长。

`range` 被叫醒的范围取决于查询形状：**点查询**（省略 `high`，或 `low == high`，如
`owner=我`、`zone=z`）在索引声明了 `point_sub=True` 时只订"索引 = 这个值"的频道，只有这个值上
有行进出（插入、删除、某行的该字段变成或不再是这个值）才会通知；**区间查询**、以及没声明
`point_sub` 的索引上的点查询，订整个索引的频道，该索引上任何值的行增删或变更都会唤醒它在服务端
重跑一次比对（点查询落到这里时服务器会打一次警告；`id` 不能声明 `point_sub`，按 id 订单行请用
`select`）。所以像"每个玩家订自己的背包"这种热索引，
请给它声明 `point_sub=True` 并写成点查询，别人捡道具不会打扰到你：

```python
@hetu.define_component(namespace="Game", permission=hetu.Permission.OWNER)
class Item(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0, point_sub=True)
    qty: np.int32 = hetu.property_field(1)
```

`point_sub` 的代价：每次有行"进入"某个值（插入，或该字段改成这个值），提交事务时要多发一条
通知（一次 Redis PUBLISH，会复制到所有副本）；行离开这个值不用发，由订阅者订着的那一行自己发现。
所以只给真正会被点查询订阅的索引声明。

复合索引（`groupby`）上的 `range` 都在一组里，要带上分组值（客户端 SDK 的 `group` 参数）。复合索引
每组单独存成一个 zset，订阅订的就是这一组的通知：这一组有行进出，或者组里有行的本字段变了，才会叫醒
它，别的组的写入不会。这些通知由各副本应用写入时自己产生，提交时不用多发 PUBLISH，所以复合索引不需要
`point_sub`（写了会警告并忽略），像"按赛季排名的分数"这种本字段改得很频繁的复合索引也可以放心订阅。

### 何时用整表订阅

`select` 和 `range` 在服务端为**每一行**各订阅一个 Redis 频道，结果集有多少行就是多少个频道，行多了
既慢又占用连接配额。客户端的一次 `range` 最多订 `MAX_RANGE_LIMIT` 行（默认 200），`limit` 超过它或
小于 1 会被当作非法操作、断开连接。整表订阅走的是另一条路：提交事务时，引擎对被改动的表额外发一条带
`row_id` 列表的表级通知，整表订阅只订这一个频道，不管表有多少行都只算一个订阅。

公共（不按 RLS 过滤）的 `select` / `range` 在 worker 内共享，这些行频道是整个 worker 订一次，不是
每个连接一次；不超过 `MAX_RANGE_LIMIT` 行的公共表，给某个索引开放 `client_query="range"` 后用 `range` 订全表
通常就够了。整表订阅主要留给更大
的表，以及按 RLS 过滤、每个连接各看各的整表。

这条表级通知每次提交都要付出一次 Redis PUBLISH（会复制到所有副本），所以只给在组件上声明了
`table_sub=True` 的表发；没声明的组件，整表订阅会被拒绝：

```python
@hetu.define_component(
    namespace="Game", permission=hetu.Permission.EVERYBODY, table_sub=True
)
class PlayerName(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0, unique=True)
    name: str = hetu.property_field("", dtype="U16")
```

代价是订阅者会收到该表**所有**写入的通知（服务端按 RLS 过滤后再推给客户端），
所以它只适合"行多、行小、很少变"的表——所有玩家的名字、公会列表、公开配置。
高频写入的表（位置、血量）请继续用 `range`。服务端用 `MAX_TABLE_SUBSCRIPTION_ROWS`
（默认 10 万行）兜底，超过的表拒绝整表订阅；每连接的数量上限是 `MAX_TABLE_SUBSCRIPTION`。

整表订阅对 RLS 权限的得失都会做出反应（`range` 只对查询范围内的行如此）：失去权限的行推删除，
重新获得权限的行推添加。

## 权限

每个 `组件` 和每个 `系统` 都带有一个 `permission=` 级别，其中 `OWNER` / `RLS` 只能用于 `组件`，`GM` 只能用于 `系统`：

| 级别        | 含义                                                                                                                                                                                                   |
|-------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `EVERYBODY` | 任何 WebSocket 连接，包括在 `elevate` 之前。适用于聊天历史、大厅列表等任何公开内容。                                                                                                                     |
| `USER`      | 连接必须先调用 `elevate(ctx, user_id)`（由服务器调用）。标准的“已登录”门槛。                                                                                                                             |
| `OWNER`     | 与 `USER` 相同，外加订阅时的自动行过滤 `row.owner == ctx.caller`。用于个人库存、私信等。                                                                                                                |
| `RLS`       | 原始 RLS 过滤。在 `组件` 上声明 `rls_compare=(operator, component_field, context_field)` 以使用非 `owner` 过滤器（例如，“其 `guild_id` 与调用者的 `guild_id` 匹配的行”）。                          |
| `GM`        | 只能用于 `系统`：已登录且 `ctx.group` 以 `"gm"` 开头的连接（以及管理员连接）能调用。GM 读数据和普通玩家一样：订阅照样按 RLS 过滤，也订不了 `ADMIN` `组件`。                                             |
| `ADMIN`     | 只有管理员连接（`ctx.group` 以 `"admin"` 开头）能调用该 `系统`、订阅该 `组件`。只供服务器内部调用的 `系统` 请用 `permission=None`。                                                                     |

`ADMIN` 是给后台管理工具（运维面板、数据修复脚本这类）用的 root 级权限：订阅不受 RLS 限制，能订到 `Connection` 这类引擎内部表和应用标成 `ADMIN` 的敏感数据。不要把 admin 组给游戏客户端的连接，GM 账号也不行：这样的账号一旦泄露，就能看到所有玩家的数据、调用所有 `ADMIN` 的 `系统`。游戏里的管理功能（GM 指令、客服工具等）一律用 `GM`。

`OWNER` 和 `RLS` 只在订阅（`select` / `range` / 整表订阅）时生效：服务端逐行按调用者判断（管理员连接不过滤），看不到的行不推给客户端。`系统` 里通过 `ctx.repo` 的读写**不做**行级权限检查——一个 `permission=USER` 的 `系统` 能读到、也能改动 `OWNER` `组件` 里任何人的行，它通过 `ResponseToClient` 返回给客户端的数据也不会被过滤。`系统` 的权限只决定谁能调用它。这是有意为之：交易、公会结算这类逻辑本来就要读写别人的行。

所以 `系统` 在把数据返回给客户端、或按客户端传来的参数改动别人的行之前，要自己校验调用者有没有这个权限。比如拉取频道历史消息的 `系统`，要先确认 `ctx.caller` 是该频道的成员，再读取消息返回。

要对客户端藏起某一列（服务端内部状态、隐藏身份这类），在该字段上声明 `hidden=True`：

```python
@hetu.define_component(namespace="Game", permission=hetu.Permission.EVERYBODY)
class Player(hetu.BaseComponent):
    name: str = hetu.property_field("", dtype="U32")
    role: str = hetu.property_field("", dtype="U16", index=True, hidden=True)
```

订阅（`select` / `range` / 整表订阅）推给客户端的行都不带 `hidden` 的列，管理员连接也一样；只改了 `hidden` 列的写入客户端看不出变化，不推送。客户端也不能按 `hidden` 的列订阅：就算不推它的值，按 `role` 等于 `"werewolf"` 做 `range` 这样的查询条件本身就能把它试探出来，所以它也不能声明 `point_sub`。复合索引的分组列是 `hidden` 时同理：客户端不能按组订阅这个索引。和行级权限一样，`hidden` 只管订阅：`系统` 里照常读写，`ResponseToClient` 返回的数据不过滤；`hetu build` 生成的客户端类不含这一列。改动 `hidden` 和改权限一样要跑 `hetu upgrade`（只更新 schema 版本，不搬数据）。

### 客户端能怎么查

客户端订阅（`select` / `range`）只能按开放了的索引查，默认几乎全关：

- **默认能点查的**：所有组件的 `id`；判定为相等的 RLS 组件（`OWNER` 一定是）的判定列和 `unique` 索引，其中 `OWNER` 的 `owner` 默认只能查自己。判定不是相等的 RLS 组件（比如 `rls_compare=("le", ...)`）只默认开放 `id`：它看得见的行分布在很多个判定值上，挨个点查就能列出来。
- **其余索引默认关闭**，在 `property_field` 上用 `client_query` 开放：
    - `"point"`：点查，即 `select`，或者省略 `high` / `low == high` 的 `range`；
    - `"range"`：点查和区间查询都行，单次最多 `MAX_RANGE_LIMIT` 行；
    - `"caller"`：只能点查自己，值必须等于登录的用户 id（`ctx.caller`）。

```python
@hetu.define_component(namespace="Game", permission=hetu.Permission.EVERYBODY)
class Room(hetu.BaseComponent):
    # 房间码：拿到码才能查到这个房间
    code: str = hetu.property_field("", dtype="U32", unique=True, client_query="point")
    # 排行榜
    score: np.int32 = hetu.property_field(0, index=True, client_query="range")
    # 找自己开的房间，不能按别人的 owner 查
    owner: np.int64 = hetu.property_field(0, index=True, client_query="caller")
    # 不写：客户端不能按它查
    zone: np.int32 = hetu.property_field(0, index=True)
```

默认关闭是为了防枚举：公开表上，区间查询不用猜值，从最小值查到最大值、一页页往后翻就能把整张表列出来；值能猜的点查（自增的账号 id、小整数的格子号）挨个查也能扒完，限速只能拖慢。所以只开放真正需要的查法。要做"拿到码才能查到"，就只开点查，并且让值是随机 token（在 `系统` 里用 `secrets.token_hex(16)` 这类方法生成）。

- **`id` 不能做区间查询**：那就是"列出整张表"。按时间取最新 N 条，请给一个带索引的时间戳字段（比如 `created_at_ms`）开放 `"range"`，按它 `desc` 查。id 是雪花号（毫秒时间戳 + worker 号 + 序号），能猜，不是秘密；真正的秘密不要放在公开表里。
- **不允许的查询**：客户端拿到 null，和没有表权限一样（`WatchRange` 即使 `force=true` 也是 null，不是空订阅），连接不断开；服务端打一条警告，写明组件、索引、这次的查法、应该加什么声明。客户端开发时请留意服务端日志。
- **默认开放的查法关不掉**：声明会覆盖默认值，但只能换成别的方式；要更严就用 `"caller"`。
- **默认开放的点查有时间侧信道**：查到了行但看不见时，服务端要多走一轮订阅初始化（订频道、读行、再退订），回复比没查到慢，多试几次就能看出某个值有没有行，比如某个邮箱注册过没有。`OWNER` 的 `owner` 默认只能查自己，没有这个问题；敏感的 `unique` 列（邮箱、手机号）请标 `hidden`，或者拆到 `ADMIN` 组件里。
- **整表订阅不受 `client_query` 限制**：声明了 `table_sub=True` 的组件，客户端照样能整表订阅、拿到全部看得见的行。
- **RLS 组件上给别的索引开 `"range"` 也允许**，但这样的查询是先查后筛：`limit` 按筛之前的行数算，别人的行照样占名额，可能一行都拿不到；订阅期间别人插一行，就可能把你自己的行挤出窗口，客户端收到"这行被删了"；还能拿自己的行当参照，试出别人行的索引值。要按别的字段排自己的行，用按判定列分组的复合索引，比如 `slot = property_field(0, groupby="owner", client_query="range")`，查询时分组值给自己。
- `client_query` 只是订阅入口的访问规则，不进 schema，改它不用跑 `hetu upgrade`。字段要已经建了索引（不会顺带建），不能是 `hidden` 的，`"caller"` 只能用在整数字段上。管理员连接不受限制；`系统` 里的读写不受影响。

## 事务

每次 `系统` 调用都会打开一个 `会话`。一个会话持有一个 `IdentityMap`（接触到的行集），通过每个 `组件` 的 `SessionRepository` 路由读写，并在最后原子性地提交所有写入。如果两个会话在某一行上冲突，则第二个提交的会话会引发 `RaceCondition`，引擎会重试。

不需要 `BEGIN` / `COMMIT`——`系统` 就是事务边界。如果您需要共享事务的多个步骤，请将它们放在一个 `系统` 中，或使用 [`depends`](#使用-depends-调用另一个系统)。如果您需要提前提交，请使用 [session_commit](advanced.md#早期-session_commit--session_discard)。

## 下一步

- **[运维](operations.md)** — 生产部署、Redis 拓扑、负载均衡。
- **[API 参考](api/)** — 每个公共符号的生成参考。
