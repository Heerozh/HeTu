# 客户端查询白名单（client_query）— 设计稿

- 日期：2026-11-29
- 状态：已与用户确认简化方案（2026-11-29），未实现。规则只有两条：少数索引默认开放点查，其余靠
  `property_field(client_query=...)` 开放；运行时只做一次查表判断，放行之后全走现有系统。非法查询服务端打警告，
  不通知客户端。
- 基线：dev `26563add`（已含 PR #249 的 `MAX_RANGE_LIMIT`）
- 承接：`2026-11-29-range-limit-cap-design.md` §7.2（客户端查询白名单）、§7.4（RLS 表的查询限定）
- 影响范围：`hetu/data/component.py`（`Property`、`property_field`、定义检查、`duplicate`）、`hetu/data/sub.py`
  （`SubscriptionBroker.begin_subscribe_get` / `begin_subscribe_range`）、测试（`tests/app.py` 等补声明）、文档
  （zh / en、`hetu/skills/building-on-hetu/SKILL.md`）。
- **不改**：线协议（被拒照旧回 None）；客户端 SDK 的代码；整表订阅（`table_sub` 本来就要显式声明）；服务端读接口
  （`repo`、`servant`、`hetu get` / `hetu range`）；schema 与 `json_`（改 `client_query` 不用跑 `hetu upgrade`）；
  RLS 的过滤逻辑；admin 连接（不受限）。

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
`hetu/data/sub.py:354`、`:435`）。limit 按筛之前的行数算，查出来的行里如果混着别人的行，就有三个问题：

1. **结果取决于别人的数据**：`range(Item, "price", 0, 100)` 读到的前 limit 行可能全是别人的，一行也拿不到。订阅
   期间别人插一行，就可能把你自己的行挤出前 limit 行，`_rerange` 把它算作离开，客户端收到的是"这行被删了"
   （`sub.py:478`）。
2. **探针**：拿自己的一行当参照，`range(Item, "price", a, 我那行的 price, limit=1)` 返回自己那行，说明 a 到我这行
   之间没有别人的行；返回空，说明有。对 a 二分，就能试出别人那些行的索引值。不允许按 hidden 字段查询也是这个
   道理（`_hidden_query`，`sub.py:2201`）。
3. **放大**：服务端要读别人的行，订阅生效后的补读还会把区间里看不见的行也订上行频道（`sub.py:467`）。

行级判定只看判定列这一列（`Context.rls_check`，`hetu/endpoint/context.py:132`）。所以只要查询把判定列定死成一个值，
或者结果最多一行，查出来的行就要么全看得见、要么全看不见，不会混着别人的行，上面三个问题都不会出现。值看不见
时，现有的 RLS 过滤会把行全筛掉，客户端拿到空结果，什么也泄露不了，代价只是白读最多 `MAX_RANGE_LIMIT` 行。
§2.1 的默认开放就是按这个挑的。

## 2. 规则

### 2.1 默认开放点查的索引

不用声明，客户端就能点查：

- **`id`**（所有表）。SDK 断线重连时按行 id 恢复 `WatchRow`（`ClientSDK/unity/CLAUDE.md`「Subscriptions」），
  客户端顺着引用找行也靠它。
- **RLS 表（OWNER / RLS）的判定列**：OWNER 是 `owner`，RLS 是 `rls_compare` 的第二项；这一列要建了索引。点查把
  判定列定死成一个值（§1.2）。
- **RLS 表的 unique 索引**（包括复合索引的组内唯一）：点查最多一行。

其余索引默认关闭，包括公开表上的所有非 id 索引。id 区间查询始终关闭：它就是"列出整张表"，要列整张小表，给某个
索引开 `"range"`，或者用整表订阅。

id 是雪花号：毫秒时间戳 + worker 号 + 每毫秒从 0 起的序号（`hetu/common/snowflake_id.py:219`），能猜，但要逐个试，
试中的还不一定是这张表的行，在限速下扒不动整张表。所以 id 不是秘密，真正的秘密不能放在公开表里。

### 2.2 `property_field(client_query=...)`

| 值 | 客户端能怎么按这个索引查 |
|---|---|
| `"point"` | 点查：`get`，或者省略 `right` / `left == right` 的 `range` |
| `"range"` | 点查和区间都行，行数受 `MAX_RANGE_LIMIT` 限制 |
| `"caller"` | 只能点查自己：值必须等于 `ctx.caller`，匿名连接（caller 为 0）一律不行 |

- 声明覆盖默认值：OWNER 表的 `owner` 声明 `"caller"` 就只能查自己，声明 `"range"` 就放开区间。默认开放的索引不能
  关掉，要更严就用 `"caller"`。`id` 是保留字段，不能声明。
- 点查还是区间，沿用 `point_sub` 现在的判定 `BackendClient.point_query_value_`（`hetu/data/backend/base.py:812`）：
  str / bytes 值以 `(` 开头算开区间、不算点查，`[` 前缀剥掉；整数索引的边界要是 dtype 范围内的整数；转换失败、
  NaN 都不算点查。`get` 的值按字面比较，先过 `literal_bound_`（`base.py:655`）再判断，所以 `get` 总是点查。
- 复合索引（`groupby`）上声明的方式管本字段，分组值本来就只能给定值。分组值能猜的话，一组组挨个查同样能列出
  整张表，这由开发者自己决定。
- 开放了 `"point"` / `"caller"` 的索引如果要用 `range` 做点查订阅，一般也该声明 `point_sub`：不声明时点查订阅
  退化成订整个索引的频道，服务端已经有告警（`warn_point_sub_fallback_`，`sub.py:45`）。

例子：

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


@hetu.define_component(namespace="Game", permission=hetu.Permission.OWNER)
class Item(hetu.BaseComponent):
    # 判定列：默认开点查
    owner: np.int64 = hetu.property_field(0, index=True)
    # unique：默认开点查
    serial: str = hetu.property_field("", dtype="U32", unique=True)
    # 背包格子：按 owner 分组，开放区间
    slot: np.int32 = hetu.property_field(0, groupby="owner", client_query="range")
    # 不写：客户端不能按它查
    price: np.int32 = hetu.property_field(0, index=True)
```

`Item` 上，`range(Item, "owner", me)`（SDK 里是 `WatchRange<Item>("owner", me, me, 100)`）、
`get(Item, "serial", "X")`、`range(Item, "slot", 0, 50, group={"owner": me})` 都能查；`range(Item, "price", 0, 100)`、
`range(Item, "owner", 0, 999)` 是非法查询。

RLS 表上给别的索引开 `"range"`（比如上面给 `price` 开）也允许，开放之后就是 §1.2 的先查后筛：别人的行占 limit
名额、能当探针。这由开发者决定，文档里写明；要按别的字段排自己的行，用按判定列分组的复合索引（上面的 `slot`）。

### 2.3 定义时检查

`define_component` 遇到下面几种情况抛 ValueError（用 raise 不用断言，`-O` 下也要拦住）：

- 值不是 `"point"` / `"range"` / `"caller"`。
- 字段没有索引：`index`、`unique`、`groupby`、`point_sub`、`commit_seq` 都没开。`client_query` 不顺带建索引：它只是
  访问规则，如果跟着它建索引，改一下 `client_query` 就会连带改掉索引、要跑 `hetu upgrade`。
- 字段是 `hidden`，或者复合索引的分组列里有 `hidden` 列：按它查本来就会被拒（`_hidden_query`）。
- `"caller"` 用在非整数字段上：`ctx.caller` 是整数。

不按组件权限限制声明：ADMIN 表上的声明不起作用（只有 admin 能读，admin 不受限），RLS 表上开放什么由开发者决定
（§2.2 末尾）。

### 2.4 不进 schema

`client_query` 不写进 `make_json`。它不影响存储和提交，只影响订阅入口的判断，改它不用跑 `hetu upgrade`。（`hidden`
写进了 schema，它会影响提交时发不发表频道；`client_query` 不影响提交。）

- `Property` 加字段 `client_query: str | None = None`。
- `BaseComponent` 加类属性 `client_queries_: Mapping[str, str]`（索引名 → 方式）。`define_component` 在
  `cls.load_json(json_str)`（`component.py:1001`）之后算好写上：先填 §2.1 的默认值（`id` 和 RLS 表的判定列、unique
  索引为 `"point"`），再用声明覆盖。
- `duplicate()`（`component.py:438`）用 `load_json` 建副本，拿不到 `Property` 上的声明，从主组件拷过去。
- 从 meta 读出来的组件类（迁移、headless）没有声明，等于全关。它们不服务客户端订阅，不受影响。

## 3. 运行时

### 3.1 判断

`SubscriptionBroker` 加一个判断方法，只查 `client_queries_`：

```python
def _query_allowed(self, table_ref, ctx, index_name, left, right) -> bool:
    if ctx.is_admin():
        return True
    comp_cls = table_ref.comp_cls
    point = BackendClient.point_query_value_(
        comp_cls.dtype_map_[index_name], left, right
    )
    match comp_cls.client_queries_.get(index_name):
        case "range":
            return True
        case "point":
            return point is not None
        case "caller":
            return point is not None and bool(ctx.caller) and int(point) == ctx.caller
    return False
```

放行之后全走现有系统：RLS 过滤、共享订阅、推送都不变。两个入口在哪调：

- `begin_subscribe_range`（`sub.py:2611`）：表权限 → `_hidden_query` → `check_range_` → limit 上限 → **这里** →
  查重复订阅、登记。放在参数校验之后：判断要用规范化后的值，非法参数照旧抛 ValueError、以 4002 断开。
- `begin_subscribe_get`（`sub.py:2363`）：表权限 → `_hidden_query` → 按 id 查的直接放行 → 先用 `check_range_`
  校验（传 `literal_bound_` 之后的值，规则和现在 `servant.range` 读之前做的校验一样）→ **这里** → `servant.range`
  定位行。

性能：每次订阅多一次字典查找和一次 `point_query_value_`（只做类型转换），不读库。

### 3.2 非法查询

- **回 None，不断开**：和按 hidden 字段查被拒一样，`get` 回 `(None, None)`，`range` 回 `(None, [])`，不登记、不读库。
  不用 4002：SDK 收到 4002 不重连，如果服务器先升级，带着非法查询的老客户端会整批掉线，而且再也连不上。
- **不通知客户端**：线协议、SDK 都不改，客户端拿到的和"没有数据 / 没权限"一样。
- **服务端打 warning，让开发者知道错在哪**：写明组件、索引、这次是点查还是区间、这个索引现在允许什么（没开放 /
  只能点查 / 只能查自己）、caller，以及怎么改：在 `property_field` 上加 `client_query="point"` 或 `"range"`。
  每次被拒都打，和 `_hidden_query` 一样，消息频率由 flood 限制兜底。

### 3.3 共享订阅、重复订阅、断线恢复

- 判断在登记之前做，每个连接各自判断（`"caller"` 看 ctx）。共享订阅的逻辑不变：能加入同一个共享订阅的连接，都
  各自通过了判断。
- 重复订阅也先判断。
- SDK 重连恢复：`WatchRow` 按 id 恢复，始终放行；`WatchRange` 按原查询恢复，会重新判断。重连后登录成了别的账号时，
  `"caller"` 的查询恢复会失败，和失去表权限时一样。

## 4. 改动清单

- `component.py`：`Property.client_query`；`property_field` 加参数和中英文档；§2.3 的定义检查；`client_queries_`
  的计算（默认值 + 声明）；`duplicate()` 拷贝。
- `sub.py`：`_query_allowed` 和 warning；两个入口按 §3.1 接入；`subscribe_get` / `subscribe_range` 的 docstring
  写明规则（中英）。
- 客户端 SDK：不改代码。

## 5. 文档

zh 改完手工同步 en，放在同一个提交里（不跑 translate 脚本）。

- `concepts.md`「权限」：加一小节"客户端能怎么查"：§2.1 的默认开放、三种方式、例子、id 的说明、非法查询回 null 并
  在服务端打警告，以及 RLS 表上给别的索引开 `"range"` 的后果（§2.2 末尾）。
- `concepts.md`「订阅」：`docs/zh/concepts.md:205` "不超过 `MAX_RANGE_LIMIT` 行的公共表，用 `range` 订全表通常就
  够了"，补上要先给某个索引开 `client_query="range"`。
- `unity-client.md`：`WatchRow` / `WatchRange` 的表格旁写明，按非默认开放的索引查要服务端声明 `client_query`，
  否则返回 null，原因看服务端日志；`:236` commit_seq 消费那一条补上：`seq` 要声明 `client_query="range"`。
- `hetu/skills/building-on-hetu/SKILL.md`：`property_field` 签名表加 `client_query`，Hidden columns 那条旁边加一条。
- 发版说明（GitHub Release）：破坏性改动，见 §8。

## 6. 测试计划

服务端（`HETU_TEST_BACKENDS=redis`，或者不用 Docker 的 `sqlite`）：

- 定义检查：§2.3 的每种报错；`client_queries_` 的默认值（`id`；RLS 表的判定列、unique 索引；公开表只有 `id`）和
  声明覆盖；`client_query` 不改 `json_`（schema 版本不变）；`duplicate()` 的副本带着同样的 `client_queries_`。
- broker（`tests/test_backend_sub.py` 一带）：
  - 公开表：没声明就拒绝；`"point"` 放行点查、拒绝区间；`"range"` 都放行；`"caller"` 放行值等于 caller 的点查，
    拒绝别的值和匿名连接；`(` 开头的字符串、超出 dtype 范围的整数按区间处理。
  - id：点查放行，区间拒绝（公开表、RLS 表都是）。
  - RLS 表：判定列点查放行，值是别人的照样放行、由 RLS 筛成空；判定列区间默认拒绝，声明 `"range"` 后放行；unique
    点查默认放行；按判定列分组的复合索引默认拒绝，声明后放行。
  - admin 连接都放行。
  - 被拒时不登记、不读库（仿 `test_malformed_range_limit_fails_in_first_half` 的检查方式，
    `tests/test_backend_sub_hub.py:998`），打出 warning；`get` 的非法参数照旧抛 ValueError。
- websocket（`tests/test_websocket.py`）：被拒时回 `["sub", None, ...]`，连接不断，之后的消息照常处理。
- 现有测试补声明（`tests/app.py`）：`RLSComp.owner` 开 `"range"`（`tests/test_websocket.py:156` 和 SDK 的
  `HeTuClientTest.cs:193` 都在测 OWNER 表上的区间查询只拿到自己的行，声明之后照旧成立，Unity 里的测试不用改）；
  `IndexComp1.owner` / `.value`、`PublicNames.owner` 开 `"range"`；`tests/test_range_limit_cap.py` 的 `Score`；其余用
  非 admin ctx 订阅的测试组件逐个补。headless 集成测试（`AwaitPushIntegrationTests`）用到的也都在 `tests/app.py` 里。

## 7. 不做的事，以及理由

- **按值判断**：比如判定列上点查别人的值时当场拒绝。查出来的行全看不见，由现有 RLS 筛成空，什么也不泄露，代价是
  白读最多 `MAX_RANGE_LIMIT` 行；要当场拒绝就声明 `"caller"`。
- **按组件权限限制声明**：比如不让 OWNER 表给 `price` 开 `"range"`。保持规则简单，开放的后果写在文档里（§2.2 末尾）。
- **按判定列分组的复合索引默认开放**：要声明，和别的索引一样。
- **id 区间查询的开关**：给某个索引开 `"range"` 一样能列整张表，有需求再加组件级开关。
- **告诉客户端被拒的原因**：要改回复格式，SDK 也要跟着改；开发者看服务端 warning 就知道错在哪。
- **`hetu build` 生成的客户端类标出可查的索引**：方便，但不必要。
- **System 返回给客户端的数据**：`ResponseToClient` 不过滤，由 System 自己校验（`concepts.md`「权限」已经写明）。

## 8. 分步与提交计划

1. 服务端：声明与定义检查、`client_queries_` 的默认值、broker 的判断和 warning、测试（含现有测试补声明）。
2. 文档：zh / en、`SKILL.md`。

PR 指向 dev。

## 9. 风险

- **破坏性大**：客户端按非默认开放的索引查，都要服务端声明 `client_query`，否则拿到 null。主要线索是服务端 warning
  （每次被拒都打，带 caller）。升级前可以先 grep 客户端代码里的 `WatchRow` / `WatchRange`，对照 §2.1 补声明。
- **老客户端连新服务器**：被拒的查询拿到 null，连接不断，功能缺一块，但不会整批掉线。
- **RLS 表上开放了别的索引的 `"range"`**：先查后筛的老问题由开发者承担，文档写明。
