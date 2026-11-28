# 客户端查询白名单（client_query）— 设计稿

- 日期：2026-11-29
- 状态：草稿，待用户审，未实现。名字沿用 `client_query`，三种方式 `"point"` / `"range"` / `"caller"`
  （`"caller"` 是用户 2026-11-29 定要加的）。
- 基线：dev `26563add`（已含 PR #249 的 `MAX_RANGE_LIMIT`）
- 承接：`2026-11-29-range-limit-cap-design.md` §7.2（客户端查询白名单）、§7.4（RLS 表的查询限定）
- 影响范围：`hetu/data/component.py`（`Property`、`property_field`、定义检查、`duplicate`）、`hetu/data/sub.py`
  （`SubscriptionBroker.begin_subscribe_get` / `begin_subscribe_range`）、测试（`tests/app.py` 等补声明）、客户端
  SDK（一条告警、XML 文档、测试）、文档（zh / en、`hetu/skills/building-on-hetu/SKILL.md`）。
- **不改**：线协议（被拒照旧回 None）；整表订阅（`table_sub` 本来就要显式声明）；服务端读接口（`repo`、`servant`、
  `hetu get` / `hetu range`）；schema 与 `json_`（改 `client_query` 不用跑 `hetu upgrade`）；admin 连接（不受限）。

## 1. 背景

PR #249 限住了单次订阅的规模（limit 不超过 `MAX_RANGE_LIMIT`），但限不住"最终拿全"，也管不了 RLS 表上的问题。

### 1.1 公开表：建了索引就能被枚举

EVERYBODY / USER 表上，客户端可以按任何索引、用任何方式查：

- **区间查询不用猜值**：从最小值查到最大值、一页页往后翻，任何索引都能把整张表列出来，id 也一样
  （`range(Player, "id", 上一页最大 id + 1, +inf, limit=200)`）。
- **点查要看值能不能猜**：owner 往往是账号自增 id、格子号是小整数，挨个查就能扒完；随机 token 查多少次都落空。

限速只能拖慢，而且按连接算，多账号、多 IP 会线性叠加（range-limit-cap §7.1）。要防枚举，只能不让客户端用这些
方式查。

### 1.2 RLS 表：先查后筛

OWNER / RLS 表的范围订阅先按 limit 读，再按行判定筛掉看不见的行（`IndexSubscription.initialize_`、`_rerange`，
`hetu/data/sub.py:354`、`:435`）。limit 按筛之前的行数算，于是有三个问题：

1. **结果取决于别人的数据**：`range(Item, "price", 0, 100)` 读到的前 limit 行可能全是别人的，一行也拿不到。订阅
   期间别人插一行，就可能把你自己的行挤出前 limit 行，`_rerange` 把它算作离开，客户端收到的是"这行被删了"
   （`sub.py:478`）。按非 unique 索引的 `get` 也一样：落到的第一行是别人的就回 None，哪怕你自己也有一行。
2. **探针**：拿自己的一行当参照，`range(Item, "price", a, 我那行的 price, limit=1)` 返回自己那行，说明 a 到我这行
   之间没有别人的行；返回空，说明有。对 a 二分，就能试出别人那些行的索引值。不允许按 hidden 字段查询也是这个
   道理（`_hidden_query`，`sub.py:2201`）。
3. **放大**：服务端要读别人的行，订阅生效后的补读还会把区间里看不见的行也订上行频道（`sub.py:467`）。

`unity-client.md` 讲 commit_seq 消费时已经要求"组里的每一行都要对这个客户端可见"（`docs/zh/unity-client.md:236`），
这次把它变成服务端强制的规则。

## 2. 目标与非目标

目标：

- 公开表（EVERYBODY / USER）的客户端查询默认全关，按"索引 + 查询方式"在 `property_field` 上开放。
- OWNER 和判定为"相等"的 RLS 表不用声明：自动只放行锚定在判定列上的查询，以及最多一行的查询。锚定是指查询条件
  把判定列定死成一个当前连接看得见的值（比如 owner = 自己，§4.2）；最多一行是指按 id 或 unique 索引点查（§4.3）。
- 判定不是"相等"的 RLS 表：锚定查询和最多一行的查询自动放行，其余同公开表，按声明开放（例子见 §4.2 末尾）。
- id 点查始终开放，id 区间查询不开放。
- 不需要迁移：`client_query` 不进 schema。

非目标（理由见 §9）：id 区间查询的开关；把 lt / le / gt / ge 判定锚定成区间；告诉客户端被拒的原因（要改协议）；
`hetu build` 生成的类标出可查的索引；公开表上"分组列等于 caller"的锚定。

## 3. 声明

### 3.1 `property_field(client_query=...)`

| 值 | 客户端能怎么按这个索引查 |
|---|---|
| `None`（默认） | 不能查 |
| `"point"` | 只能点查：`get`，或者省略 `right` / `left == right` 的 `range` |
| `"range"` | 点查、区间都行，行数受 `MAX_RANGE_LIMIT` 限制 |
| `"caller"` | 只能点查，而且值必须等于 `ctx.caller`（要先登录） |

点查还是区间，沿用 `point_sub` 现在的判定 `BackendClient.point_query_value_`（`hetu/data/backend/base.py:812`）：
str / bytes 值以 `(` 开头算开区间、不算点查，`[` 前缀剥掉；整数索引的边界要是 dtype 范围内的整数；转换失败、NaN
都不算点查。`get` 的值按字面比较，先过 `literal_bound_`（`base.py:655`）再判断，所以 `get` 总是点查。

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

复合索引（`groupby`）上声明的方式管的是本字段：分组值本来就只能给定值。
`level = property_field(0, groupby="zone", client_query="range")` 允许 `range(level=(10, 20), zone=3)`，每个 zone
都能查；分组值能猜的话，一组组挨个查同样能列出整张表，这由开发者自己决定。

开放了 `"point"` / `"caller"` 的索引如果要用 `range` 做点查订阅，一般也该声明 `point_sub`：不声明时点查订阅退化成
订整个索引的频道，服务端已经有告警（`warn_point_sub_fallback_`，`sub.py:45`）。`WatchRow`（`get`）解析出行以后按
id 订行频道，用不上 `point_sub`。

### 3.2 定义时检查

`define_component` 遇到下面几种情况抛 ValueError（用 raise 不用断言，`-O` 下也要拦住）：

- 值不是上面四种之一。
- 字段没有索引：`index`、`unique`、`groupby`、`point_sub`、`commit_seq` 都没开。`client_query` 不顺带建索引：它只是
  访问规则，如果跟着它建索引，改一下 `client_query` 就会连带改掉索引、要跑 `hetu upgrade`。
- 字段是 `hidden`，或者复合索引的分组列里有 `hidden` 列：按它查本来就会被拒（`_hidden_query`）。
- `"caller"` 用在非整数字段上：`ctx.caller` 是整数。
- 组件权限是 OWNER、判定为 `eq` 的 RLS、ADMIN。前两种自动锚定（§4.2），能放行的查询都已放行，别的查询结果本来
  就不对；ADMIN 只有 admin 能读，而 admin 不受限。写了多半是误会，报错说明原因。

`id` 是保留字段，不能声明，规则见 §4.1。

### 3.3 不进 schema

`client_query` 不写进 `make_json`。它不影响存储和提交，只影响订阅入口的判断，改它不用跑 `hetu upgrade`。（`hidden`
写进了 schema，它会影响提交时发不发表频道；`client_query` 不影响提交。）

- `Property` 加字段 `client_query: str | None = None`。
- `BaseComponent` 加类属性 `client_queries_: Mapping[str, str]`（索引名 → 方式，默认空）。`define_component` 在
  `cls.load_json(json_str)`（`component.py:1001`）之后从 properties 收集好写上。
- `duplicate()`（`component.py:438`）用 `load_json` 建副本，拿不到 `Property` 上的声明，从主组件拷过去。
- 从 meta 读出来的组件类（迁移、headless）没有声明，等于全关。它们不服务客户端订阅，不受影响。

## 4. 规则

### 4.1 总表

admin 连接全部放行。其余连接：

| 组件权限 | id 点查 | 锚定查询（§4.2） | unique 索引点查（§4.3） | 其他查询 |
|---|---|---|---|---|
| EVERYBODY / USER | 放行 | — | 按声明 | 按声明 |
| OWNER、判定为 `eq` 的 RLS | 放行 | 放行 | 放行 | 拒绝 |
| 判定不是 `eq` 的 RLS | 放行 | 放行 | 放行 | 按声明 |
| ADMIN | 表权限检查已拒绝 | — | — | — |

- **id 点查始终放行**：SDK 断线重连时按行 id 恢复 `WatchRow`（`ClientSDK/unity/CLAUDE.md`「Subscriptions」），
  客户端顺着引用找行也靠它。id 是雪花号：毫秒时间戳 + worker 号 + 每毫秒从 0 起的序号（`snowflake_id.py:219`），
  能猜，但要逐个试，试中的还不一定是这张表的行，在限速下扒不动整张表。所以 id 不是秘密，真正的秘密不能放在公开
  表里。
- **id 区间查询一律拒绝**：它就是"列出整张表"。要列整张小表，给某个索引开 `"range"`，或者用整表订阅。

### 4.2 锚定（RLS 表）

组件的行级判定是 `rls_compare_ = (运算, 判定列, ctx 属性)`，OWNER 是 `(eq, "owner", "caller")`。一次查询**锚定**
在判定列上，是指它把判定列定死成一个值，而这个值通过当前连接的判定。有两种形状：

- (a) 按判定列本身的索引点查，值通过判定。例如 OWNER 表上 `WatchRange(Item, "owner", me, me, force=True)`、
  `WatchRow("owner", me)`。判定列上建的是复合索引（`owner = property_field(0, groupby="zone")`）时同样适用，分组值
  随意。
- (b) 按分组列包含判定列的复合索引查，分组值里判定列的值通过判定，组内怎么查都行。例如
  `price = property_field(0, groupby="owner")` 上 `range(Item, "price", 0, 100, group={"owner": me})`。

行级判定只看判定列这一列（`Context.rls_check`，`hetu/endpoint/context.py:132`）。查询把这一列定死、判定又通过，
结果里的每一行就都看得见，§1.2 的三个问题都不会发生。判断时把 `{判定列: 规范化后的值}` 当成一行去调
`ctx.rls_check`，和推送时过滤用的是同一个函数：类型转换、ctx 里缺值按不可见，口径完全一致。这对任何运算都成立，
不只 `eq`；`eq` 的区别只在于锚定以外的查询结果都不对，所以不允许再开放（§3.2）。

被拒的例子（OWNER 表）：`range(Item, "owner", 0, 300)`（判定列上的区间）、`range(Item, "price", 0, 100)`（别的
单列索引）、`WatchRow("owner", 别人的 id)`（值通不过判定）、`range(Item, "id", 0, inf)`（id 区间）。

判定不是"相等"时的例子：任务表按等级解锁，行的 `min_level` 不超过玩家等级才看得见（等级由登录 System 写进
`ctx.user_data["level"]`）：

```python
@hetu.define_component(
    namespace="Game",
    permission=hetu.Permission.RLS,
    rls_compare=("le", "min_level", "level"),  # 行.min_level <= ctx 的 level 才看得见
)
class Quest(hetu.BaseComponent):
    min_level: np.int32 = hetu.property_field(0, index=True)  # 判定列
    code: str = hetu.property_field("", dtype="U16", unique=True)  # 任务编号
    reward: np.int32 = hetu.property_field(0, index=True)
    priority: np.int32 = hetu.property_field(0, groupby="min_level")
```

玩家等级 30 时：

| 查询 | 结果 | 原因 |
|---|---|---|
| `range(Quest, "min_level", 20)` | 自动放行 | 锚定：min_level 定死成 20，20 ≤ 30，结果每行都看得见 |
| `range(Quest, "priority", 0, 9, group={"min_level": 20})` | 自动放行 | 锚定：分组值把 min_level 定死成 20 |
| `WatchRow("code", "Q-001")`、`WatchRow("id", 123)` | 自动放行 | 最多一行（§4.3） |
| `range(Quest, "min_level", 40)` | 看声明 | 定死的值 40 > 30，不算锚定 |
| `range(Quest, "min_level", 0, 30)` | 看声明 | 区间，没把判定列定死成一个值 |
| `range(Quest, "reward", 0, 100)` | 看声明 | 别的索引上的多行查询 |

"看声明"和公开表一样：这个索引声明了 `client_query` 才放行，放行后照现在的先查后筛执行。`range(Quest,
"min_level", 0, 30)` 其实没问题（min_level 都不超过 30，全看得见），但服务端认不出来（§9 不做区间锚定），要由开发者
给 `min_level` 声明 `client_query="range"`。声明之后 `range(Quest, "min_level", 0, 100)` 也会放行，31 到 100 的行
照样占 limit 名额、能当探针，这是开发者开放时接受的。"相等"型判定下不锚定的多行查询一定会读到别人的行，没有这种
"其实没问题"的情况，所以不允许声明（§3.2）。

### 4.3 unique 索引点查（RLS 表）

unique 索引（包括复合索引的组内唯一）上的点查最多一行：看不见就回 None，和按 id 查一样，没有截断，也不会被别人
的行挤掉，所以 RLS 表上直接放行。公开表上不自动放行、要声明：unique 值能猜的话，照样能枚举。

### 4.4 公开表

查 `client_queries_.get(索引名)`：没声明就拒绝；`"point"` 只放行点查；`"range"` 都放行；`"caller"` 只放行
`ctx.caller` 不为 0、值又等于 `ctx.caller` 的点查。匿名连接（caller 为 0）的 `"caller"` 查询一律拒绝。

### 4.5 判断放在哪、被拒时怎么回

`SubscriptionBroker` 加一个判断方法，两个入口都调：

- `begin_subscribe_range`（`sub.py:2611`）：表权限 → `_hidden_query` → `check_range_` → limit 上限 → **这里** →
  查重复订阅、登记。放在参数校验之后，因为判断要用规范化后的值；非法参数照旧抛 ValueError、以 4002 断开。
- `begin_subscribe_get`（`sub.py:2363`）：表权限 → `_hidden_query` → 按 id 查的直接放行 → 先用 `check_range_`
  校验（传 `literal_bound_` 之后的值，规则和现在 `servant.range` 读之前做的校验一样）→ **这里** → `servant.range`
  定位行。被拒的不读库。

被拒的处理和 `_hidden_query` 一样：回 None（`get` 回 `(None, None)`，`range` 回 `(None, [])`），服务端打 warning，
写明组件、索引、这次的查询方式和 caller，并提示怎么改：公开表提示在 `property_field` 上加 `client_query=...`；
eq 型 RLS 表提示只能锚定在判定列上查，按别的字段查要用 `groupby="判定列"` 的复合索引。

不断开连接：断开用的是 4002，而 SDK 收到 4002 不重连。如果服务器先升级，带着被拒查询的老客户端会整批掉线，
而且再也连不上。

伪代码：

```python
def _query_allowed(self, table_ref, ctx, index_name, left, right, group) -> bool:
    if ctx.is_admin():
        return True
    comp_cls = table_ref.comp_cls
    point = BackendClient.point_query_value_(
        comp_cls.dtype_map_[index_name], left, right
    )
    if index_name == "id":
        return point is not None
    if comp_cls.is_rls():
        if point is not None and index_name in comp_cls.uniques_:
            return True  # §4.3
        if self._anchored(comp_cls, ctx, index_name, point, group):
            return True  # §4.2
        if comp_cls.rls_compare_[0] is operator.eq:
            return False
    match comp_cls.client_queries_.get(index_name):
        case "range":
            return True
        case "point":
            return point is not None
        case "caller":
            return point is not None and bool(ctx.caller) and int(point) == ctx.caller
    return False
```

`_anchored`：判定列就是 `index_name` 时看 (a)：`point` 不是 None，且 `ctx.rls_check(comp_cls, {判定列: point})`
为真；判定列在 `index_groups_[index_name]` 里时看 (b)：用 `resolve_group_`（`base.py:510`）规范化分组值，取出
判定列的那个值，同样调 `rls_check`。

### 4.6 共享订阅、重复订阅、断线恢复

- 判断在登记之前做，每个连接各自判断（`"caller"` 和锚定都看 ctx）。共享订阅的逻辑不变：能加入同一个共享订阅的
  连接，都各自通过了判断。
- 重复订阅也先判断。
- SDK 重连恢复：`WatchRow` 按 id 恢复，始终放行；`WatchRange` 按原查询恢复，会重新判断。如果重连后登录成了别的
  账号（`"caller"`、锚定的值对不上），恢复会失败，和失去表权限时一样。

## 5. 服务端改动

- `component.py`：`Property.client_query`；`property_field` 加参数和中英文档；§3.2 的定义检查；`client_queries_`
  的收集；`duplicate()` 拷贝声明。
- `sub.py`：`_query_allowed` / `_anchored` 和 warning；两个入口按 §4.5 接入；`subscribe_get` / `subscribe_range` 的
  docstring 写明规则（中英）。

性能：每次订阅多一次字典查找；RLS 表最多再加一次 `resolve_group_` 和一次 `rls_check`，都是微秒级，不读库。

## 6. 客户端 SDK

线协议不变，SDK 不需要知道这些规则。

- `force=true` 的 `WatchRange` 只有被拒时才会拿到 null（表权限、hidden、这次的白名单；查不到数据也会回 sub_id，
  初始化期间被退订这种边角情况除外）。SDK 收到时通过 `Logger.Instance` 打一条 warning：订阅被服务端拒绝，原因见
  服务端日志。`WatchRow` 拿到 null 分不清是没有这行还是被拒，不打。
- `WatchRow` / `WatchRange` 的 XML 文档补一句：按非 id 索引查要服务端开放（`client_query`；RLS 表要锚定在判定列
  上），否则返回 null。
- 测试：`HeTuClientTest.cs:193` 的 `WatchRange("RLSComp", "owner", 0, 300, 100)` 是 OWNER 表上的区间查询，会被拒。
  改成断言被拒，另用锚定的 `owner, 123, 123` 测"只取到自己的数据"。这个文件只能在 Unity 里跑。

## 7. 文档

zh 改完手工同步 en，放在同一个提交里（不跑 translate 脚本）。

- `concepts.md`「权限」：加一小节"客户端能怎么查"，包括 §4.1 的表、三种方式、锚定的例子、id 的说明、被拒时回 null。
- `concepts.md`「订阅」：`docs/zh/concepts.md:205` "不超过 `MAX_RANGE_LIMIT` 行的公共表，用 `range` 订全表通常就
  够了"，补上要先给某个索引开 `client_query="range"`。
- `unity-client.md`：`WatchRow` / `WatchRange` 的表格旁写明查询要服务端开放；`:236` commit_seq 消费那一条改成引用
  锚定规则。
- `hetu/skills/building-on-hetu/SKILL.md`：`property_field` 签名表加 `client_query`，Hidden columns 那条旁边加一条。
- 发版说明（GitHub Release）：破坏性改动，见 §11。

## 8. 测试计划

服务端（`HETU_TEST_BACKENDS=redis`，或者不用 Docker 的 `sqlite`）：

- 定义检查：§3.2 的每种报错；`client_query` 不改 `json_`（schema 版本不变）；`duplicate()` 的副本带着声明。
- broker（`tests/test_backend_sub.py` 一带）：
  - 公开表：没声明就拒绝；`"point"` 放行点查、拒绝区间；`"range"` 都放行；`"caller"` 放行值等于 caller 的点查，
    拒绝别的值和匿名连接；`(` 开头的字符串、超出 dtype 范围的整数按区间处理。
  - id：点查放行（公开表、RLS 表都是），区间拒绝。
  - RLS：(a)、(b) 两种锚定放行；判定列上的区间、别的索引、值通不过判定的都拒绝；unique 点查放行；非 eq 的 RLS 表
    锚定放行、其余按声明；ctx 里缺判定值时拒绝。
  - admin 连接都放行。
  - 被拒时不登记、不读库（仿 `test_malformed_range_limit_fails_in_first_half` 的检查方式，
    `tests/test_backend_sub_hub.py:998`）；`get` 的非法参数照旧抛 ValueError。
  - §1.2 第 1 点的场景（OWNER 表区间订阅里，自己的行被别人新插的行挤掉）：现在订阅时就被拒。
- websocket（`tests/test_websocket.py`）：被拒时回 `["sub", None, ...]`，连接不断，之后的消息照常处理。
- 现有测试补声明：`tests/app.py` 的 `IndexComp1.owner` / `.value`、`PublicNames.owner` 开 `"range"`；
  `tests/test_range_limit_cap.py` 的 `Score`；`tests/test_websocket.py:156` 对 `RLSComp` 的区间 `1..999` 改成锚定；
  其余用非 admin ctx 订阅的测试组件逐个补。

SDK：

- EditMode（`dotnet test`，不需要 Unity）：`force=true` 收到 null 时打 warning，`force=false` 时不打。
- PlayMode：§6 的 `HeTuClientTest.cs` 改动，在 Unity 里跑。headless 集成测试（`AwaitPushIntegrationTests`）用的是
  `IndexComp1.value` 的区间和 `RLSComp` 的锚定点查，`tests/app.py` 补完声明就行。

## 9. 不在本次范围的事，以及理由

- **id 区间查询的开关**：给某个索引开 `"range"` 一样能列整张表，有需求再加组件级开关。
- **把 lt / le / gt / ge 判定锚定成区间**：比如判定是 `("le", "min_level", "level")` 时，查询上界不超过 ctx 里的值，
  结果就都看得见。这要推断运算的单调性，先不做；这类表可以用 `client_query` 显式开放。
- **告诉客户端被拒的原因**：要改回复格式，SDK 也要跟着改。现在被拒和无权限一样回 None，原因在服务端日志里。
- **`hetu build` 生成的客户端类标出可查的索引**：方便，但不必要。
- **公开表上"分组列等于 caller"的锚定**：`"caller"` 只管本字段。公开表如果要"只能查自己那一组"，就把判定写成
  RLS，这时就是 §4.2 的 (b)。
- **System 返回给客户端的数据**：`ResponseToClient` 不过滤，由 System 自己校验（`concepts.md`「权限」已经写明）。

## 10. 分步与提交计划

1. 服务端：声明与定义检查、broker 的判断、测试（含现有测试补声明）。
2. SDK：`force=true` 收到 null 时的 warning、XML 文档、测试改写。
3. 文档：zh / en、`SKILL.md`。

PR 指向 dev。

## 11. 风险

- **破坏性大**：客户端按非 id 索引的查询都要服务端声明，否则拿到 null；OWNER / eq 型 RLS 表上的非锚定查询会被拒。
  主要线索是服务端 warning（每次被拒都打，带 caller）。升级前可以先 grep 客户端代码里的 `WatchRow` / `WatchRange`，
  对照 §4.1 补声明。
- **老客户端连新服务器**：被拒的查询拿到 null，连接不断，功能缺一块，但不会整批掉线。
- **RLS 表上自动放行的查询比现在少**：按别的字段查自己的行，要改成按判定列分组的复合索引，这要跑 `hetu upgrade`
  建索引。
