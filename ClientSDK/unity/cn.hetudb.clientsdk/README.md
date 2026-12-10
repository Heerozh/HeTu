# 河图 Unity Client SDK

HeTu（河图）是一个面向实时应用的轻量化后端引擎。它将游戏服务器能力与数据库模型结合，适用于
MMO、多人联机、实时模拟与 AI Agent 持久化场景。

- 官网：<https://hetudb.cn>
- 服务器仓库：<https://github.com/Heerozh/hetu>

## 功能概览

- WebSocket 长连接与握手流程
- 可插拔消息管道（默认：MessagePack + Zlib + Crypto）
- System RPC 调用
- 单行订阅（WatchRow）、范围订阅（WatchRange）与整表订阅（WatchTable）
- 可选逻辑会话层（自动重连、重新 bootstrap、自动恢复订阅）
- 与 Unity 生命周期友好的异步 API
- 可选 R3 响应式订阅支持

## 安装

1. 将本包添加到 Unity Package Manager（UPM）。
2. 菜单打开 `HeTu/Setup Wizard...`。
3. 按向导顺序安装依赖：
    - NuGet 依赖（MessagePack、BouncyCastle 等）
    - UPM 依赖（Unity 版本相关）
    - 可选依赖（R3）

> 若首次导入后自动弹出向导，这是预期行为。

## 快速开始

```csharp
using HeTu;
using UnityEngine;

public class NetBootstrap : MonoBehaviour
{
  private async void Start()
  {
    await HeTuClient.Instance.Connect("ws://127.0.0.1:2466/hetu/pytest");
    HeTuClient.Instance.CallSystem("login", 123, true).Forget();

    // 如果关心断线，订阅 OnClosed（参数为空表示正常断开）
    HeTuClient.Instance.OnClosed += err =>
      Debug.Log($"disconnect: {err ?? "normal"}");
  }

  private void OnDestroy()
  {
    HeTuClient.Instance.Close();
  }
}
```

## 核心 API

### 推荐入口：逻辑会话

- `HeTuSessionClient.Instance` —— 默认会话，用 `HeTuClient.Instance` 那条连接。需要第二条连接（比如社交服）时
  `new HeTuSessionClient("lobby")`，它自带一条连接，连接、登录、重连、关闭都只管自己这条。
    - 管理持续存在的逻辑会话，而不是只管理一条当前 WebSocket。
    - 每个会话的 `MaxReconnectAttempts`（重连上限）、`QueueCallsWhileOffline`（离线时调用排队还是当场抛
      `HeTuNotReadyException`）可以分别设、运行中改；回前台、打开功能时调 `CheckAlive()`，连接死了就立刻重连。
    - 断线后会重新建立连接、先执行 `bootstrap`，再恢复仍然存活的订阅。
    - `WatchRow` / `WatchRange` 返回的就是普通 `RowSubscription` /
      `IndexSubscription` 句柄；同一 canonical `sub_id` 的多次订阅共用一个服务端订阅，
      但每次调用拿到自己的句柄，各自 `Dispose` 互不影响，最后一个 `Dispose` 才退订。
    - 未发送的 `CallSystem` 会等待 session ready 后按顺序再发；会话进 Faulted、首次连接超时时还在排队的报
      `HeTuNotReadyException`（`InnerException` 是原因）。已经发出但未收到响应就断线的调用会抛出
      `CallOutcomeUnknownException`，不会自动重试副作用请求。

```csharp
await HeTuSessionClient.Instance.Connect(
    "ws://127.0.0.1:2466/hetu/pytest",
    bootstrap: async client =>
    {
        await client.CallSystem("login", userToken);
    });

using var hp = await HeTuSessionClient.Instance
    .WatchRow<HP>("owner", userId);
// 服务端要给 Player.room_id 声明 client_query="point"
using var players = await HeTuSessionClient.Instance
    .WatchRange<Player>("room_id", roomId, roomId, 100);
```

第二条连接（比如社交服），日志 tag 是 `[HeTuClient:lobby]`：

```csharp
var lobby = new HeTuSessionClient("lobby");   // 挂在跨场景的对象上，登出时 Dispose()
await lobby.Connect(lobbyUrl, lobbyAuthKey,
    bootstrap: async client => await client.CallSystem("login", userToken));

// 不拦游戏的连接：不限次重连；离线时调用当场抛 HeTuNotReadyException，不排队
lobby.MaxReconnectAttempts = 0;
lobby.QueueCallsWhileOffline = false;

// 回前台、打开社交面板时：连接死了就立刻重连，不等退避
_ = lobby.CheckAlive();
```

多条连接、探活、Faulted 之后的恢复等完整说明见文档站的 Unity 客户端一章。

`HeTuSessionClient` 的内部逻辑由 awaitable-free 的 session core 驱动；Unity 包装层只负责把它桥接成
Unity 6000+ 的 `Awaitable` 或 Unity 2022.3 的 `UniTask`，因此在 WebGL 上不会依赖 `.NET Task`。
当前会话仍在运行时再次 `Connect` 会抛 `InvalidOperationException`，需要先 `Close()` 才能换 URL
重新建立会话。

`Connect` 的可选参数（带默认值）：

| 参数                     | 默认            | 说明                                            |
|------------------------|---------------|-----------------------------------------------|
| `reconnectDelay`       | `1s`          | 重连退避起点。                                       |
| `maxReconnectDelay`    | `30s`         | 退避上限；指数翻倍封顶在这里。                              |
| `maxReconnectAttempts` | `null`        | 给了就写进 `MaxReconnectAttempts` 属性（初始 `20`，跨 `Connect` 保留、运行中可改、改了不清零连续失败计数）。**仅作用于 Ready 之后的重连**——首次 Ready 之前任何失败直接进 Faulted（不重试）。断线那次也算一次失败：上限 N = 断线后最多再重连 N − 1 次。`≤ 0` = 不限次。 |
| `connectTimeout`       | `30s`         | 首次到 Ready 的整体超时（兜底 transport 挂着不响应的场景）。超时自动 Close 并抛 `TimeoutException`（`InnerException` 带最近一次 Faulted 事件的异常）。Ready 之后每一轮重连的连接 + bootstrap 也受它限制：到点计一次失败、照常退避重连。`TimeSpan.Zero` 关闭。 |
| `requestTimeout`       | `30s`         | 单次请求（`CallSystem` / `WatchRow` / `WatchRange`）发出后多久没有任何回应就按断线重连；重连时每个恢复订阅的请求也受它限制。`TimeSpan.Zero` 关闭。 |
| `reconnectJitter`      | `0.5`         | 重连等待的随机抖动：每次实际等待在 [1 − 本值, 1] × 当前退避延迟里随机取，打散同时掉线（服务器重启、网关摘掉节点）的客户端一起重连的波峰。`0` 关闭。 |

`Faulted` 事件每次连接失败（socket 断开、bootstrap 异常、restore 异常）都会触发一次，
携带本次失败的异常，而且是在 SDK 决定重连还是进终态**之前**触发——回调里 `State` 还是失败前的状态。
**终态的信号是 `StateChanged(Faulted)`**：首次 Ready 之前任何失败、Ready 之后重连次数用尽、
bootstrap 被永久拒绝、被顶号 / 请求被拒都进 `Faulted` 状态。进了之后订阅句柄全部 `Dispose`，
调用抛 `HeTuNotReadyException`；要恢复就重新 `Connect`、重建订阅，由应用层负责。

被顶号（账号在别处登录，服务端 close 码 `4001`）时不重连，直接进 `Faulted`，异常为
`HeTuKickedException`——重连会重跑登录把对方顶掉、两边互踢。在 `Faulted` 事件里判断它，
提示玩家"账号已在别处登录"。

请求被拒（客户端越界，比如调了服务器上还没有的 System，服务端 close 码 `4002`）等其它
4000-4999 段的终态码同样不重连，直接进 `Faulted`，异常为 `HeTuConnectionRejectedException`
（`Code` 是 close 码）——重连后再调一样会被断开。可提示玩家"版本不匹配，请更新"，原因看服务器日志。

### 连接

- `Connect(url)`：建立单条物理连接并等待握手完成。
- `Close()`：主动断开并取消所有挂起请求。
- `OnConnected`：握手完成后触发。
- `OnClosed`：连接断开时触发，参数为空表示正常断开。
- `LastCloseCode`：最近一次断开的 close 码，`OnClosed` 里可读；等于 `HeTuCloseCode.Kicked`
  （4001）表示被顶号（账号在别处登录），请提示玩家且不要自动重连；等于 `HeTuCloseCode.Rejected`
  （4002）表示请求被拒（客户端越界，常见于客户端比服务器新）。`HeTuCloseCode.IsTerminal(code)`
  为真（4000-4999 段）时都不要自动重连；`HeTuCloseCode.InternalError`（1011，服务端出错）和
  `Abnormal`（1006，断网）可以重连。

### RPC

- `CallSystem(systemName, params object[] args)`
    - 发送系统调用。
    - 可通过 `SystemLocalCallbacks[systemName]` 注册本地前置逻辑。
- `CallSystemAwaitPush(systemName, params object[] args)`
    - 同 `CallSystem`，但要等这次调用引起的订阅推送都到了才返回，返回时订阅对象已是新值；约多等
      一个推送间隔（~100ms）。适合"按钮置灰、请求完成后按订阅数据恢复"，高频调用（如移动）用
      `CallSystem`。
    - 已收到服务端回复、还在等推送时断线，按成功返回。

### 数据订阅

- `WatchRow<T>(index, value, componentName = null, group = null)`：先按条件找到第一行，再持续观察该行本身。
  若该行后续不再满足原条件，订阅不会切换到新的匹配行；首次解析成功后，Session 重连也会按该行
  的 `id` 恢复，而不会重新执行最初的 first 查询。按主键时可直接使用 `WatchRow("id", rowId)`。
- `WatchRange<T>(index, left, right, limit, desc = false, force = true, componentName = null, group = null)`
  ：持续观察索引范围。
- `WatchTable<T>(componentName = null)` — 整表订阅，服务端只占一个订阅，适合"行多、行小、很少变"的表；
  服务端组件要声明 `table_sub=True`，否则返回 null。
- 按非 `id` 的索引查（`WatchRow` / `WatchRange`），要服务端用 `property_field(client_query=...)` 开放，否则
  返回 null（`force = true` 也是），原因只在服务端日志里。`OWNER` 组件的 `owner`（只能查自己）、判定为相等的
  RLS 组件的判定列和 unique 索引默认能点查；`id` 只能点查，取最新 N 条请按带索引的时间戳字段查。
- 复合索引（服务端 `property_field(groupby=...)`）按组订阅：用最后一个参数 `group`
  （`IReadOnlyDictionary<string, object>`）给出全部分组列的值。例如 `level` 按 `zone` 分组时，订阅
  zone=3 里 level 在 [10, 20] 的行：
  `WatchRange<Item>("level", 10, 20, 100, group: new Dictionary<string, object> { ["zone"] = 3 })`。
    - 值只能是整数、bool、刚好是整数的浮点、string、byte[]。不合法、或在 `id` 上带 group 时当场抛
      `ArgumentException`，请求不会发出去——服务端会以 4002 断开连接，会话随之进入终态。
    - 整数分组列也收数字字符串（如 `"3"`），和单列索引的查询值一样。
    - 分组列名写错、值和列类型不符（如整数列给了不是数字的字符串、字符串列给了数字）这类客户端看不出的
      错误，由服务端以 4002 断开。
    - 字典会被拷贝，之后再改不影响这次订阅；Session 重连恢复带着订阅时的 group（`WatchRow`
      解析出行之后照旧按行 `id` 恢复）。
    - 需要支持复合索引的服务器，见下方"变更说明"。
- `RowSubscription` / `IndexSubscription` 在 Session 断线期间会把 `IsStale` 置为 `true`，
  恢复完成后触发 `OnResynced`。订阅失效（会话 Close / Faulted；恢复时服务端不再给这个订阅，比如行被删了、
  force=false 的范围空了，这时先逐行推删除）或自己 `Dispose` 之后 `IsDisposed` 为 `true`。
- `HeTuSessionClient` 的 `WatchRow` / `WatchRange` / `WatchTable` 最后一个参数是 `CancellationToken`：
  结果到达之前取消，await 以 `OperationCanceledException` 结束、这次订阅撤回，晚到的句柄不会交给已经关掉的界面。
- 非泛型重载返回 `DictComponent`，适合动态字段访问。

### 生命周期管理

- 订阅对象实现 `IDisposable`，**必须**调用 `Dispose()` 反订阅。
- 在 Unity 中推荐 `subscription.AddTo(gameObject)` 绑定生命周期自动释放。

## 数据类型建议

- 推荐使用服务器生成的强类型组件（`IBaseComponent`）。
- 动态场景可使用 `DictComponent`。
- `JsonObject` 提供延迟反序列化：
    - `To<T>()`
    - `ToList<T>()`
    - `ToDict<TKey, TValue>()`

## 测试

测试位于 `Tests/HeTu/HeTuClientTest.cs`，运行前请先启动 HeTu 服务端测试入口（文件注释中有提示）。

## 版本与兼容

- Unity：`2022.3+`
- Unity 6000+ 使用 `Awaitable`
- Unity 2022.3 使用 `UniTask`（按向导安装）
- IL2CPP + 托管剥离：不用自己写 `link.xml`，打玩家包时 SDK 自动追加一份，整个保留 MessagePack 程序集

### 变更说明

- **0.3.0**：`WatchRow` / `WatchRange` 新增可选参数 `group`，按组订阅复合索引（`groupby`）。
  `HeTuClient`、`HeTuSessionClient`、`HeadlessHeTuClient` 和 `HeTuClientBase` 的 `*Sync` 方法都有。
    - **最低服务器版本**：带 group 的订阅需要支持复合索引的服务器，即 v2025.11.1 之后的版本。
      v2025.11.1 及更早的服务器不认识 group，会以 4002 断开连接。
    - 不带 group 时发出的报文和以前完全一样，照旧可以连旧服务器。
