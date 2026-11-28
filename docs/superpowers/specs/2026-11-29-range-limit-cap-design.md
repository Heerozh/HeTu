# 客户端 range 订阅的 limit 上限 — 设计稿

- 日期：2026-11-29
- 状态：已与用户确认，先做 limit 上限，默认 200；点查次数不单独限制（§7.1）。三步都已实现（§9），待推送、
  开 PR。`UnityClient.cs`、`SessionClient.cs` 只改了注释，没在 Unity 里编译过。
- 基线：dev `b2e9f6ff`
- 影响范围：`hetu/data/sub.py`（`SubscriptionBroker`）、`hetu/server/config.py`、`hetu/server/websocket.py`、
  `hetu/cli/start.py`、`hetu/CONFIG_TEMPLATE.yml`、客户端 SDK（`ClientSDK/unity/.../HeTu/` 的共享代码，headless
  一并覆盖）、文档（zh / en）、测试。
- **不改**：服务端读接口的 limit 语义（`repo.range`、`servant.range`、`Table.servant_range` 等，负数照旧表示不限
  行数）；`BackendClient.check_range_`；线协议格式；`get` 订阅与整表订阅；订阅个数的计数规则。

## 1. 背景

客户端发的范围订阅 `["sub", comp, "range", index, left, right, limit, ...]`，limit 现在只校验是不是整数
（`BackendClient.check_range_`，`hetu/data/backend/base.py:1167`）。负数表示不限行数，很大的正数也照收。于是
`range(Player, "owner", 0, +inf, limit=-1)` 一条请求就能订下整张表：

1. **流量放大**：几十字节的请求换回整张表。EVERYBODY 表连没登录的连接也能发。
2. **worker 内存**：结果里每一行都有一个 `RowSubscription`（`IndexSubscription.row_subs`），共享订阅的快照还存着
   每一行的数据。换一个 `left` 就是另一个查询、不共享；登录后每个连接能开 50 个索引订阅
   （`MAX_INDEX_SUBSCRIPTION` 为 1，`elevate` 乘 50），也就是同时挂 50 份整表。
3. **读压力**：区间查询订的是整个索引的频道，这个索引上每来一次写入，`_rerange` 都把整个区间的 id 重读一遍
   （`hetu/data/sub.py:435`）。
4. **绕过整表订阅的限制**：整表订阅要求组件声明 `table_sub`，还受 `MAX_TABLE_SUBSCRIPTION_ROWS` 限制
   （`sub.py:2855`）。range 这两样都不用，而且订的频道更多（N+1 个，整表订阅只订 1 个）。
5. **RLS 表更重**：先读再按权限筛，limit 按筛之前的行数算。返回的只有自己的行，服务端读的却是整个区间；订阅生效
   后的补读还会把区间里看不见的行也订上行频道（`sub.py:466`）。

另外，`CONFIG_TEMPLATE.yml` 里 `MAX_ROW_SUBSCRIPTION` 的注释说 range "按返回的行数计入"，但代码从来没这么算：
`SubscriptionBroker.count()` 只数订阅本身，一个范围订阅算一个索引订阅。

## 2. 目标与非目标

目标：

- 客户端范围订阅的 limit 必须在 `1..MAX_RANGE_LIMIT` 之间（默认 200），越界按非法操作处理。
- 每个连接订阅的行数有明确的上界：`MAX_INDEX_SUBSCRIPTION × MAX_RANGE_LIMIT`。
- 改正 `MAX_ROW_SUBSCRIPTION` 的注释。

非目标（理由见 §7）：点查次数的限制；客户端查询白名单；flood 计数重连就清零的问题；RLS 表的查询限定；把 range
的行数计入 `MAX_ROW_SUBSCRIPTION`。

## 3. 配置

`hetu/CONFIG_TEMPLATE.yml` 在 `MAX_TABLE_SUBSCRIPTION_ROWS` 后面加：

```yaml
# 客户端 range 订阅（HeTuClientSDK.WatchRange）单次最多订多少行：limit 必须在 1 到它之间，否则视为非法操作、
# 断开连接（4002）。每个连接订阅的行数上限 = MAX_INDEX_SUBSCRIPTION × 它。服务端代码里的 repo.range 不受限制
# （limit=-1 照旧表示不限行数）
MAX_RANGE_LIMIT: 200
```

同时改 `MAX_ROW_SUBSCRIPTION` 的注释：`get` 每次算 1 行；range 订阅不计入行数，算 1 个索引订阅，行数由
`MAX_RANGE_LIMIT` 限制。

`hetu/server/config.py`：

- `DEFAULTS` 加 `"MAX_RANGE_LIMIT": 200`。
- 照 `listen_backlog` 的样子加 `max_range_limit(config) -> int`：不是正整数时抛 ValueError（bool 不算整数）。
- `hetu start` 开服前和 `listen_backlog` 一起检查（`hetu/cli/start.py:227`），配错了打印原因、退出码 2。

这一项不放到 ctx 上，登录后也不放大。它和 `MAX_TABLE_SUBSCRIPTION_ROWS` 一样，是单次查询的规模上限，不是订阅
个数。要放大订阅总量，调 `MAX_INDEX_SUBSCRIPTION`，或者在 System 里改 `ctx.max_index_sub`。admin 也不例外：后台
要读大区间，用 `hetu range` / `hetu shell`，它们走服务端接口，不受这个限制。

## 4. 服务端

### 4.1 在哪检查

`SubscriptionBroker.__init__` 加参数 `max_range_limit: int = 200`，和 `max_table_rows` 并列。
`begin_subscribe_range` 在 `servant.check_range_(...)`（类型检查）之后、查重复订阅之前检查：

```python
if not 1 <= limit <= self._max_range_limit:
    raise ValueError(
        _(
            "range 订阅的 limit 要在 1 到 {max_limit}（MAX_RANGE_LIMIT）之间，"
            "收到：{limit}"
        ).format(max_limit=self._max_range_limit, limit=limit)
    )
```

- **只拦客户端入口**。`subscribe_range` 也经过 `begin_subscribe_range`，一起受限。服务端读接口不动：事务里判断
  "有没有"要用 `limit=-1` 读全，文档就是这么教的。`check_range_` 是各读接口共用的，也不动。
- **在前半段当场报错**：不登记、不读库，和 `test_malformed_range_limit_fails_in_first_half` 测的一样。receiver
  把 ValueError 当成非法封包，用 4002 断开连接（`hetu/server/receiver.py:392`）。SDK 收到 4000-4999 不会重连。
- **拒绝，不截断**：截断的话，客户端以为拿到了前 limit 行，实际少了；SDK 还会按 limit 拼订阅键查重。越界说明
  客户端代码写错了，应该在开发期就暴露出来。
- **权限检查仍在前面**（`_has_table_permission`、`_hidden_query`）：没权限的照旧回 None，不看 limit。

### 4.2 接线

`hetu/server/websocket.py:204` 建 broker 时传 `max_range_limit=max_range_limit(runtime.config)`。

### 4.3 文档字符串

`subscribe_range` / `begin_subscribe_range` 的 docstring 写明 limit 的范围和越界的结果（中英）。

## 5. 客户端 SDK

limit 越界在服务端是 4002：断开，而且不重连。所以 SDK 在入口先拦下 `limit < 1`。服务端的上限 SDK 不知道，由
服务端判断。

- `HeTuClientBase` 加 `internal static void CheckLimit(int limit)`：`limit < 1` 时抛
  `ArgumentOutOfRangeException`。三个 WatchRange 入口一进来就调，和 `CopyGroup` 在同一处：
  - `HeTuClientBase.WatchRangeSync`（`ClientBase.cs:943`，Unity 的 `HeTuClient.WatchRange` 也经过它）
  - `HeadlessHeTuClient.WatchRange`（`ClientSDK/csharp/HeTu.Client/HeadlessHeTuClient.cs`）
  - `HeTuSessionClientBase.WatchRange`（`SessionClientBase.cs:504`）
- `limit` 参数的 XML 文档补上：取值是 1 到服务端的 `MAX_RANGE_LIMIT`（默认 200），超过上限服务端会断开连接
  （4002）。`UnityClient.cs`、`SessionClient.cs` 里的同名参数只改注释。
- PostStation 窗口已经拒绝 `limit <= 0`，不用动。

## 6. 文档

zh 改完手工同步 en，放在同一个提交里（不跑 translate 脚本）。

- `advanced.md`「每连接状态」里 `ctx.max_row_sub` 那一条：补上 `MAX_RANGE_LIMIT`（全局配置，不在 ctx 上）。
- `unity-client.md`：
  - WatchRange 表格那一行写上 limit 的上限。
  - "`WatchRange` 为结果集里的每一行各订阅一个频道，几千行就是几千个频道" 改成按上限的说法：单个订阅最多
    `MAX_RANGE_LIMIT` 行。
- 发版说明（GitHub Release）：limit 大于 200 或小于 1 的现有客户端订阅会被断开。要么改客户端，要么调大
  `MAX_RANGE_LIMIT`。

## 7. 不在本次范围的事，以及理由

### 7.1 点查次数

点查和别的消息一样受 `CLIENT_SEND_LIMITS` 约束。这是每个连接一个的固定窗口：没登录平均约 1 条/秒，登录后约
10 条/秒，超了就断开。一次点查的开销和一次 RPC 是同一量级：

- 按非 id 索引查：一次 limit=1 的 ZRANGE（`sub.py:2393`），查到了再订行频道、读一行；
- 按 id 查：先订再读，查不到就退订。

所以在资源上，点查已经有上界：1 万次点查，单个登录连接至少要 17 分钟。

防枚举不能靠限速。限速只能拖慢，而且是按连接算的：多账号、多 IP 会线性叠加，重连还会清零（§7.3）。按账号设
配额也一样，账号可以随便注册。值能猜到又允许点查，本身就等于数据可以被枚举，这要靠 §7.2 的白名单解决：值能
猜到的索引不开放点查；开放点查的索引用随机 token 当值，查多少次都几乎落空（查不到回 None，不推任何数据）。

### 7.2 客户端查询白名单

另写一份设计稿。要点：默认全关，按"索引 + 查询方式（点查 / 区间）"开放；id 点查始终开放，因为 SDK 断线重连
时按行 id 恢复 WatchRow；id 区间查询默认关闭。

### 7.3 flood 计数重连清零（既有问题）

`ConnectionFloodChecker` 每个连接一个（`websocket.py:267`）。新连接重新计数，第一秒就有 10 条额度（登录后
100 条），断开重连又能再来一轮，比一直挂着一个连接快好几倍。而每次建连、断连都各写一次 master：插入和删除
Connection 行（`hetu/endpoint/connection.py:120`、`:144`）。这个问题对所有消息类型都一样，不只是查询；修法也
不在订阅里，应该按 IP 限制建连速率，在反向代理上做最省事，也不用写 master。另立题目。

### 7.4 RLS 表的查询限定

并到 §7.2 的白名单那份里做：判定条件是"相等"的 RLS 表，只能在判定列上开放，或者在分组列包含判定列的复合
索引上开放。

### 7.5 range 的行数计入 MAX_ROW_SUBSCRIPTION

有了上限，每个连接的行数上界已经是 `MAX_INDEX_SUBSCRIPTION × MAX_RANGE_LIMIT`。行会在 tick 里进出范围，按行
计数要动态维护，不值得。只改注释。

## 8. 测试计划

服务端（`HETU_TEST_BACKENDS=redis`，或者不用 Docker 的 `sqlite`）：

- broker 层（`tests/test_backend_sub_hub.py`，仿 `test_malformed_range_limit_fails_in_first_half`）：
  - limit 为 0、-1、上限+1、2⁶³ 时抛 ValueError，不登记、不读库；
  - limit 等于 1、等于上限时正常订上；
  - 构造时传的 `max_range_limit` 生效。
- 配置与接线（`tests/test_range_limit_cap.py`，仿 `tests/test_listen_backlog.py`，SQLite 后端、不用 Docker）：
  - `max_range_limit` 对 0、-1、True、"200"、1.5、None 抛 ValueError，缺省是 200；
  - `hetu start` 配错时退出码 2；
  - 起服时配 `MAX_RANGE_LIMIT: 3`：limit 等于 3 的订阅正常回复，4 和 -1 都以 4002 断开。用非默认值，才能
    确认连接上用的是配置的值，而不是 broker 构造参数的默认值。
- 服务端读接口不受影响：已有的 `repo.range(limit=-1)` 测试照常通过，不新增。
- 现有测试里客户端订阅的 limit 最大是 100（`tests/test_headless_ws.py:158`），在上限以内，不受影响。

SDK（EditMode 测试，`dotnet test`，不需要 Unity）：

- 三个入口的 limit 为 0、-1 时抛 `ArgumentOutOfRangeException`，不发帧。
- `UnityClient.cs` / `SessionClient.cs` 只改了注释，这两个文件只能在 Unity 里编译，还没编译过，合并前在 Unity
  里编译一次确认。

## 9. 分步与提交计划

1. 服务端：配置（`config.py`、`CONFIG_TEMPLATE.yml` 的两处注释）、`hetu start` 的检查、broker 的检查与接线、
   测试。
2. SDK：入口检查、XML 文档、测试。
3. 文档：zh / en。

PR 指向 dev。

## 10. 风险

- **破坏性**：现有客户端里 limit 大于 200 的范围订阅会被断开（4002，SDK 不重连）。仓库自己的测试和 SDK 测试
  里最大都是 100。用户项目需要更大的话，调大 `MAX_RANGE_LIMIT`。
- commit_seq 的客户端消费（`WatchRange("seq", cursor + 1, inf, limit, group)`）：limit 同样不能超过上限。文档
  示例里没写具体数字，不受影响。
