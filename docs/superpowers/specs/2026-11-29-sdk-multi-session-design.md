# Unity SDK 多会话：一个进程里开多条逻辑连接 — 设计稿

- 日期：2026-11-29
- 状态：已实现（实现记录见 §19）；Unity 2022.3 / WebGL 还没测
- 分支：`feat/sdk-multi-session`（从 origin/dev `b4c41217` 拉）
- 影响范围：
  - C# SDK 运行时：`HeTu/SessionClient.cs`、`HeTu/SessionClientBase.cs`、`HeTu/ClientBase.cs`、
    `HeTu/UnityClient.cs`、`HeTu/Logger.cs`、`HeTu/Pipeline.cs`、`HeTu/Response.cs`、`HeTu/Subscription.cs`、
    `HeTu/InspectorTrace.cs`；
  - SDK 测试；
  - 服务端：只加一条契约测试和一行注释（§6.2）；
  - 文档：`docs/zh/unity-client.md`、`docs/en/unity-client.md`、`docs/zh|en/advanced.md`、SDK 的 `README.md`、
    `ClientSDK/unity/CLAUDE.md`。
  - 下文 SDK 路径都相对 `ClientSDK/unity/cn.hetudb.clientsdk/`。
- **不改**：wire 协议、pipeline 各层；`HeTuClient.Instance` / `HeTuSessionClient.Instance` 的现有用法；Editor
  窗口（Inspector、驿栈）；Headless 客户端的行为（只是跟着共享源码重新编译）。

## 1. 背景

### 1.1 需求

游戏需要第二条连接（社交服）：它断了不能拦游戏，只在玩家打开社交功能时显示 Loading，连上为止。

提需求的项目是这样用的（只作例子，SDK 不内置"主连接 / 副连接"的概念）：先连大厅服，这是主连接，断线要拦
游戏；进对局后连游戏服，主连接切到它，大厅连接不再拦游戏、只给社交功能用。同一条大厅连接在大厅里重连 20 次
就放弃（弹窗回登录），进局后改成不限次。

### 1.2 现状

- `HeTuClient` 没写构造函数，编译器给的是 public 的；运行时唯一的全局状态是 `Logger.Instance`，不冲突。
  UnityWebSocket 两套实现都按实例管理 socket（非 WebGL 是列表，WebGL 按 instanceId 查表）。开多条物理连接
  没有障碍。
- 卡住的是 `HeTuSessionClient`：构造函数私有，`Connect` 和 `SetBootstrap` 写死了 `HeTuClient.Instance`
  （`HeTu/SessionClient.cs:224`、`:449`）。
- 与本需求有关的现有行为：
  1. 重连上限只能在 `Connect` 时传，存在内核的只读字段里（`HeTu/SessionClientBase.cs:178`）。
  2. 会话没 Ready 时的调用一律排队。从没 `Connect` 过时门面的 `_core` 是 null，调用直接 NRE
     （`HeTu/SessionClient.cs:298`）；`Close` / `Faulted` 之后同步抛 `ObjectDisposedException`
     （`ThrowIfClosed`，`HeTu/SessionClientBase.cs:1168`）。
  3. 没有"现在就重连"的入口，退避等待最长 30 秒。
  4. 回前台时连接常常是半开的：TCP 两端各记各的状态，关闭信号（FIN / RST）在 NAT 映射过期、换网时被丢掉，
     客户端 socket 还是 Open、会话还是 Ready，要等某个请求超时（requestTimeout，默认 30 秒）才发现。社交连接
     平时没有流量，可能一直半开到玩家打开面板。
  5. `Ready` 之后的重连尝试没有时限：`connectTimeout` 在曾经 Ready 之后就不管了（`HeTu/SessionClientBase.cs:399`），
     bootstrap 和恢复订阅也不受 requestTimeout 管。一次尝试卡在握手、登录或恢复订阅上就一直卡着。
  6. 日志都走全局的 `Logger.Instance`，tag 写死（`HeTu/Logger.cs:31`），两条连接的日志分不开。
  7. 失败处理里有几处会在状态切换做到一半时同步回调用户代码（§8.4），新增的功能会把这些时序问题放大。

## 2. 已定事项

2026-11-29 与需求方对齐：

1. 社交服和游戏服是两套服务器（不同 instance），不存在两条连接互相顶号。
2. 首次连接失败的行为不改（`HasBeenReady == false` 时进 `Faulted`；`connectTimeout` 到了就 `Close` 并抛
   `TimeoutException`），由应用层重试，文档写清楚（§11）。
3. Editor 窗口不做多连接，只看 `.Instance`，把它当作主连接（§4.5）。
4. 日志必须能分出是哪条连接（§12）。
5. 社交服的 authkey 与主服不同。`Connect(url, authKey)` 本来就按连接各存一份（每个 `HeTuClient` 有自己的
   `CryptoLayer`），不新增 API。
6. `Faulted` 之后的恢复交给应用层，SDK 提供信号和约定（§9）。
7. 其余按本稿。

审查后相对第一版改了的决定（§18 有原因）：

- 探活不再要求应用定义 ping Endpoint，改为零配置（§6.2）。
- `HeTuNotReadyException` 在调用时同步抛出（第一版写的是经 awaitable 报）（§8.1）。
- 立即重连不计入重连上限，每个退避周期最多一次（§6.5）。
- 计时器在应用后台时停止计时（§13）。

## 3. 目标与非目标

目标：

- 一个进程里可以有多个互相独立的会话，各自一条物理连接，各自的 authkey、pipeline 和 bootstrap。
- 每个会话的重连上限、离线时调用的处理方式可以在运行时改。
- 应用可以在回前台、打开某个功能时让会话尽快确认连接还活着，死了就立刻重连（含半开），不需要服务端配合。
- 日志能分出连接。
- `Instance` 的用法不变；行为变化列在 §14。

非目标：

- SDK 里的"主 / 副连接"角色、拦游戏的 UI。
- 首次连接自动重试（§11）。
- 把订阅带过 `Faulted`（§9.1）。
- Editor 窗口的多连接支持。
- 取消排队中的 `CallSystem`，以及给调用队列设上限（后果见 §8.6）。
- Headless 客户端的会话层（现在没有）。

## 4. 多会话

### 4.1 公开 API

以 Unity 6 的签名为例，2022.3 的 UniTask 版本一一对应（同现有约定）：

```csharp
public sealed class HeTuSessionClient : IDisposable
{
    public static HeTuSessionClient Instance { get; }   // 不变：底层是 HeTuClient.Instance
    public HeTuSessionClient(string name);              // 新：自带一条 new HeTuClient(name)
    public string Name { get; }                         // 新：Instance 为 null

    // 两个运行时策略：属性，跨 Connect 保留（§5、§8.2）
    public int MaxReconnectAttempts { get; set; }       // 新：默认 20，≤ 0 = 不限
    public bool QueueCallsWhileOffline { get; set; }    // 新：默认 true
    public int ConsecutiveFailures { get; }             // 新：只读，Ready 之后的连续失败次数

    public Awaitable Connect(string url, string authKey = null,
        Func<HeTuClient, Awaitable> bootstrap = null,
        TimeSpan? reconnectDelay = null, TimeSpan? maxReconnectDelay = null,
        int? maxReconnectAttempts = null,               // 改：int = 20 → int? = null（§5）
        TimeSpan? connectTimeout = null, TimeSpan? requestTimeout = null,
        double? reconnectJitter = null);
    public CancellationToken BootstrapCancellation { get; }  // 新：当前这一轮 bootstrap 的取消令牌（§9.3）

    public Awaitable<CheckAliveResult> CheckAlive(TimeSpan? timeout = null);  // 新（§6）
    public static readonly TimeSpan DefaultCheckAliveTimeout;                 // 新：5 秒

    // 改：WatchRow / WatchRange / WatchTable 末尾加 CancellationToken cancellationToken = default（§10）

    public void SetupPipeline(List<MessageProcessLayer> layers);  // 新：转发；会话在运行时调用抛异常（§4.4）
    public event Action<string, string> OnCallRejected;                        // 新：转发
    public Dictionary<string, Action<object[]>> SystemLocalCallbacks { get; }  // 新：转发
    public void ConfigureInspector(bool enabled);                              // 新：转发
    public void AddInspectorDispatcher(IInspectorTraceDispatcher dispatcher);  // 新：转发
    public void RemoveInspectorDispatcher(IInspectorTraceDispatcher dispatcher); // 新：转发
}

public enum CheckAliveResult { Alive, Connecting, NotRunning }  // 新（§6.1）

public sealed class HeTuNotReadyException : InvalidOperationException  // 新（§8.1）
{
    public HeTuSessionState State { get; }
}

public sealed class HeTuClient : HeTuClientBase
{
    public HeTuClient();                                // 改：写成显式的无参构造函数
    public HeTuClient(string name);                     // 新（§12）
}

public abstract class HeTuClientBase { public string Name { get; } }       // 新
public abstract class BaseSubscription { public bool IsDisposed { get; } } // 改：getter 公开（§9.4）
public sealed class InspectorTraceEvent { public string Connection { get; set; } } // 新（§12）
```

`HeTuClient` 保留显式的无参构造函数、另加 `(string name)` 重载，而不是写成 `HeTuClient(string name = null)`：
带默认值的构造函数满足不了 `where T : new()` 约束。

### 4.2 构造与归属

- `new HeTuSessionClient(name)` 在构造时建一个 `new HeTuClient(name)`，整个生命期都用它：每次 `Connect` 都在
  它上面建 transport，`bootstrap` / `SetBootstrap` 收到的也是它。
- `name` 必填、非空（否则 `ArgumentException`）。它只是个标签，用在日志 tag 和 Inspector 事件上，不查重。
- `Instance` 不变：底层仍是 `HeTuClient.Instance`，`Name` 为 null。直接在 `HeTuClient.Instance` 上挂事件、
  做配置的现有代码照旧有效。

### 4.3 Close、Dispose 与生命周期

- `Close()`：同今天（取消调用、释放订阅、关 socket），之后可以再 `Connect`。
- `Dispose()`：
  - `Instance`：同今天，等价于 `Close`，单件还能接着用。
  - new 出来的：先 `Close`，再 `Dispose` 自己的 `HeTuClient`（`Pipeline.Dispose`）。之后 `Connect` 抛
    `ObjectDisposedException`，`CallSystem` / `Watch*` 抛 `HeTuNotReadyException`（§8.1），`CheckAlive` 返回
    `NotRunning`，`SetBootstrap` 和属性的 setter 抛 `ObjectDisposedException`。`Connect` 正在进行时 `Dispose`，
    那次 await 以 `OperationCanceledException` 结束（同今天的 `Close`）。
- new 出来的会话在 `Application.exitCancellationToken` 触发时（退出 Play 模式、应用退出）自动 `Dispose`。
  `Instance` 不这样做：它跨 Play 复用，见 `IsConnectionAlive`。
- 文档要写：
  - 除了上面的自动 `Dispose`，new 出来的会话没有任何东西会替你关。把它挂在跨场景的对象上，登出时 `Dispose`；
    设成不限次重连的会话忘了关，会一直在后台重连。
  - Editor 关了 Domain Reload 时，`Instance` 上的属性（§5、§8.2）会带进下一次 Play。

### 4.4 转发，而不是公开 HeTuClient

`OnCallRejected`、`SystemLocalCallbacks`、Inspector 的三个方法、`SetupPipeline` 都挂在 `HeTuClient` 实例上，
new 出来的会话也要能用。做法是门面转发，不公开它的 `HeTuClient`：用户直接调 `Client.Close()` 时，`CloseCore`
先把 `_socket` 置空，旧 socket 的关闭事件会被过滤掉（`HeTu/UnityClient.cs:97`），会话收不到断线。bootstrap
里拿得到这个 client，文档提醒只用它调登录之类的请求。

- `OnCallRejected`：自定义 add / remove，直接转到会话所用 client 的同名事件（`Instance` 转到
  `HeTuClient.Instance`）。不在构造时订阅，所以 `Instance` 的门面不会因此提前创建 `HeTuClient.Instance`。
- `SystemLocalCallbacks`：只读属性，每次都去取 client 的那个字段，不缓存（它是可以整个替换的公开字段，
  `HeTu/ClientBase.cs:192`）。文档要写：在会话里，本地回调在调用真正派发时才触发，排队中的调用要等重连后。
- `ConfigureInspector` / `AddInspectorDispatcher` / `RemoveInspectorDispatcher`：直接转发。
- `SetupPipeline`：直接转发，只能在会话不在运行时调用（从没 `Connect` 过、`Close` 或 `Faulted` 之后），否则抛
  `InvalidOperationException`。自定义 pipeline 层是文档化的功能（`docs/zh/advanced.md` 的自定义管道层一节），
  层对不上时服务端会以 4002 断开握手，所以 new 出来的会话必须能配。

### 4.5 Editor 窗口

不改，只看 `HeTuClient.Instance`。文档提醒：`Instance` 只能是其中一条连接，主连接会切换的项目（如 §1.1），
总有一个阶段 Editor 窗口看不到主连接的流量。另一条连接可以用 §4.4 转发的 Inspector 方法挂一个
`LoggerInspectorTraceDispatcher`，在控制台里看收发（日志带连接名，见 §12）。

## 5. 运行时策略与重连上限

规则：两个运行时策略 `MaxReconnectAttempts`、`QueueCallsWhileOffline` 是门面属性，跨 `Connect` 保留，会话在
运行时改动立即作用到当前内核；`Connect` 的其余参数（延迟、超时、抖动、bootstrap）每次 `Connect` 各自生效，
不传就是默认值。`SetBootstrap` 装上的 bootstrap 只属于当前这次 `Connect`，下一次 `Connect` 要重新传。

`MaxReconnectAttempts`：

- 默认 `DefaultMaxReconnectAttempts`（20），≤ 0 = 不限（与今天相同：负数也是不限）。
- `Connect` 的 `maxReconnectAttempts` 从 `int = 20` 改成 `int? = null`：null 沿用属性当前的值，非 null 写进属性。
  写入发生在"会话已经在运行中"的检查之后，检查失败时属性不变。原因是 `int = 20` 分不出"没传"和"传了 20"，
  局内设成 0 之后，任何一次不带这个参数的 `Connect` 都会把它改回 20。对按位置或按名字传 int 的调用方，这个
  改动是源码兼容的。
- 计数不变：`Ready` 之后连续失败的次数，`Ready` 时清零（`BecomeReady`），断线那一次也算一次
  （`HeTu/SessionClientBase.cs:943-948`）。所以上限 N 实际是"断线后最多再重连 N − 1 次"，文档按这个说法写。
  由 `CheckAlive` 触发的立即重连不计数（§6.5）。
- 改上限不清零计数；计数已经 ≥ 新上限时，下一次失败就进 `Faulted`。例：对局里大厅连接断了 10 分钟（计数 25），
  回大厅改回 20，下一次失败就直接弹窗。应用可以看 `ConsecutiveFailures` 决定怎么改。写进文档。
- 只管 `Ready` 之后的重连（不变）。`Faulted` 之后再改，对已经关掉的内核没有作用，作用于下一次 `Connect`。

## 6. 尽快确认、恢复连接：`CheckAlive`

### 6.1 按状态的行为

"在线"指 `State == Ready`、transport 还在、并且不在失败处理途中（§8.4 的 `_inFailure`）。

| 会话状态 | 行为 | 返回 |
|---|---|---|
| 在线 | 探活（§6.2-§6.4）；判定已死就走现有的连接丢失流程 | 收到回复 `Alive`；判死 `Connecting` |
| `Reconnecting` | 立即开始一轮重连（即原方案的 RetryNow），每个退避周期最多一次（§6.5） | `Connecting` |
| `Connecting` / `Bootstrapping` / `RestoringSubscriptions` / 失败处理途中 | 不做事：这一轮正在进行，受 §7 的时限约束 | `Connecting` |
| `Stopped` / `Faulted` / 从没 `Connect` 过 / 已 Dispose | 不做事 | `NotRunning` |

- 探活进行中会话离开了"在线"：断线时等待方立即得到 `Connecting`，`Close` / `Faulted` 时得到 `NotRunning`，
  不会挂起。
- 正在进行的一轮卡在 `Connecting`（换网之后常见）时，`CheckAlive` 不打断它，要等 `connectTimeout` 到点（§7）。

### 6.2 探活请求：订阅一张自己没权限的表

探活发 `["sub", "Connection", "get", "id", 0]`，不需要应用和服务端做任何配置：

- `Connection` 是每台河图服务器都有的核心组件（`hetu/endpoint/connection.py:60`，每个连接建立时都要用它），
  权限是 ADMIN。
- 非 admin 连接：订阅在读库之前就被权限检查挡下（`hetu/data/sub.py` 的 `begin_subscribe_get`，先调
  `_has_table_permission`），服务端回 `["sub", None, None]`。不读库、不写 master、不登记订阅，按合法请求处理，
  不会 4002。
- admin 连接（后台工具）：会订 id 0 这一行，做一次副本读，读不到就自己退订（`_finish_get`），同样回
  `["sub", None, None]`。
- 客户端走 `HeTuClientBase` 的订阅请求路径（计入在途订阅数，挂起的 unsub 照旧处理），但不建订阅核心。回复里的
  sub_id 万一不是 null（不该发生），立刻 unsub。
- 服务端只加两样东西：一条契约测试，验证非 admin 和 admin 连接发这个请求都回 `["sub", None, None]`、连接不断、
  不留订阅，debug 与 release 模式都测；`Connection` 定义旁边加一行注释，说明 SDK 的探活依赖它。
- 探活会出现在 Inspector 里（一次对 `Connection` 的 `get`），文档写明。

### 6.3 判定

- **活着**：只认探活自己的回复。别的帧不算：非 WebGL 平台在后台线程收帧、主线程逐帧派发
  （`UnityWebSocket/Scripts/Runtime/Implementation/NoWebGL/WebSocket.cs` 的接收任务和 `Update`），回前台时，
  断线之前收到、积压着的旧帧会在探活开始之后才派发；iOS 回前台时还会从内核缓冲里读出旧帧。把这些旧帧算作
  证据，半开连接就会被判成活着。
- **已死**：一整个 `timeout`（默认 5 秒）窗口里一帧都没收到。窗口里收到了别的帧，就再给一个窗口，总时长不超过
  requestTimeout（为 0 时按 30 秒算）。实现上不需要时钟：窗口到点时比较 `ReceivedFrames`（§6.6）有没有变。
  - 回前台时积压的旧帧都在开头的一两帧里派发完，所以最坏大约 2 × `timeout` 判死。
  - 服务端在发积压推送、或者探活排在一个回复很大的订阅后面时，帧一直在到，不会误判；服务端接收协程已经停了、
    发送协程还在推的半死连接，会在总时长上限时判死。
- **残留的误判，写进文档**：服务端对同一连接的请求是逐条 await 处理的（`hetu/server/receiver.py:304`、`:342`）。
  探活前面排着一个执行超过 `timeout` 的 RPC，这期间这条连接什么也不发，会被误判为已死：在途调用报
  `CallOutcomeUnknownException`，还要重跑一次登录。有这类慢 RPC 的应用调 `CheckAlive` 时传更大的 `timeout`。

### 6.4 频率

- 同一时刻最多一个探活在途；两次探活的发出至少间隔 2 秒（按 §13 的计时）。
- 每个 `CheckAlive` 拿到的结果，都来自这次调用之后才发出的探活：探活在途或在间隔之内到来的调用，合并到下一次
  探活，不复用之前的结果。所以回前台时不会拿到后台之前的结论。
- 合并的调用各自拿一个 awaitable（Awaitable / UniTask 只能 await 一次，内部逐个完成）。合并时 `timeout` 取各个
  调用方里最大的那个。
- 这样每条连接最多每 2 秒一个探活，在服务端的收包频率上限之内：未登录连接默认 `[10, 1]`、`[27, 5]`、
  `[100, 50]`、`[300, 300]`（`hetu/CONFIG_TEMPLATE.yml:91-97`），登录后 ×10（`hetu/endpoint/connection.py:206`）。
  超限会被 4002 断开、会话直接 `Faulted`，所以不能每帧发。

### 6.5 Reconnecting 时的立即重连

- 不在调用方的栈上跑：取消退避计时器，经调度器以 0 延迟重排 `RunSessionLifecycle`。在用户的 `StateChanged`
  回调里调用也安全。
- 每个退避周期最多一次：立即重连之后、下一次由计时器发起的重连开始之前，再调用只返回 `Connecting`。
- 不计入 `MaxReconnectAttempts`，失败时也不翻倍退避：退避序列只由计时器发起的重连推进。理由：上限表达的是
  "自动重试多久"，用户手动多试的几次不该缩短它。应用离线时每帧都调，也只是每个周期多试一次。
- 同一时刻最多一轮重连在进行：给每一轮一个代次号，`RunSessionLifecycle` 发现已有一轮在进行就直接返回。
  `ScheduleReconnect` 改为先挂计时器、再 `SetState(Reconnecting)`（今天是先切状态、后赋值，
  `HeTu/SessionClientBase.cs:1045-1054`，回调里看到的状态和字段对不上）。

### 6.6 `ReceivedFrames`

`HeTuClientBase` 对收到的每一帧（含握手回复）计数：在 `ConnectSync` 的 `onMessage` 回调开头递增一个 `long`
（`HeTu/ClientBase.cs:324`），internal。只增不减，重连时不用清零。

`IHeTuSessionTransport` 加 `long ReceivedFrames { get; }` 和发探活的方法（返回是否已发出，见 §8.3）。
`UnityHeTuSessionTransport` 直接转发；三个测试替身（`SessionClientBaseTest.FakeTransport`、
`SessionClientFacadeTest.FakeTransport`、`CompositeIndexGroupTest.ClientTransport`）跟着加。

### 6.7 判死

- 发探活之前先看 `_transport.IsConnected`（读的是 socket 的真实状态，`HeTu/SessionClient.cs:560`）。为 false、
  或者 transport 报告没发出去（§8.3），直接判死。
- 判死后先把会话标成失败处理中（`_inFailure`，此后的调用按离线处理），再经调度器在下一拍走
  `OnTransportUnresponsive`（`HeTu/SessionClientBase.cs:919`），与请求超时同一条路：订阅挂起、重连后恢复，在途
  的用户调用报 `CallOutcomeUnknownException`。不在调用方的栈上处理失败：用户在 `Faulted` 事件里调 `CheckAlive`，
  否则会重入失败处理、重复计数。
- 超时之后才到的回复：连接已经拆了，它的回调已被取消，忽略。

### 6.8 考虑过、没选的方案

- 应用在服务端定义一个空的 ping Endpoint（第一版的方案）：
  - 要应用自己配置，漏了就出事：调到不存在的 Endpoint，release 模式下会被 4002 断开、会话直接 `Faulted`；debug
    模式回 `err`，开发期看不出来。
  - 旧服务器上照着写也调不到：没给 namespace 时 Endpoint 落在 `global`，而 PR #250 之前服务端的 global Endpoint
    只登记、不绑定（只查连接所在的 namespace，登记的 `_global_endpoint_map` 没有任何地方读）。PR #250（2026-11-29
    合并进 dev）已修：global 的 Endpoint 在每个 namespace 都能调用（§18）。
  - 名字可能和游戏自己的 Endpoint 撞上（游戏里常见的 `ping` 是地图标记）；PR #250 之后 global 与 namespace 同名
    启动报错，服务器直接起不来。
  - 每次都会写一次 `last_active`（master 写，按 `ENDPOINT_CALL_IDLE_TIMEOUT / 5` 节流），订阅探活没有这个开销。
- 服务端内置一个 global 的探活 Endpoint（PR #250 之后可行）：连旧服务器时和新增协议命令一样调不到、release 下
  4002；每次也写 `last_active`。订阅探活对所有版本的服务器都成立。
- WebSocket 的 ping 帧：.NET `ClientWebSocket` 只能发 Text、Binary、Close 三种消息；浏览器的 WebSocket 没有
  ping 接口；UnityWebSocket 两边都没暴露。
- `motd`：回复用 `conn.send` 发裸文本帧，不经过 pipeline（`hetu/server/receiver.py:369`），开了加密的客户端
  解不开。
- 新增一个协议命令：比服务器新的客户端（发版过程中最常见）发它会被 4002 断开，探活反倒把会话弄死。
- 后台待满 N 秒就强制重连：连接没断也要重连、重跑一次登录。
- 单独的 `RetryNow()`：并进了 `CheckAlive` 的 `Reconnecting` 分支。打开面板时调 `CheckAlive`，对局里过隧道、
  换网络造成的半开 5~10 秒就能发现，不用等 30 秒。

### 6.9 应用怎么用（写进文档）

- 回前台时（`OnApplicationPause(false)` / `OnApplicationFocus(true)`）对每个会话调一次；打开依赖某个会话的
  功能时，对那个会话调一次。
- SDK 不自己挂应用的生命周期：要不要探活、什么时候探活，由应用决定。

## 7. Ready 之后每一轮重连的时限（行为变化）

- `Connecting` + `Bootstrapping`：受 `connectTimeout` 限制，与首次连接是同一个值，`TimeSpan.Zero` 表示关闭。
  这个计时器只在 `HasBeenReady` 之后的轮次里挂。首次连接不变：它是整个 `Connect` 的预算，到了就 `Close` 并抛
  `TimeoutException`（同一个时长的两个计时器同时挂的话，先到点的会让首次连接进 `Faulted`，和 §2.2 矛盾）。
- `RestoringSubscriptions`：每个恢复请求受 `requestTimeout` 限制，不设总时限。恢复请求是一个接一个发的
  （`RestoreAllSubscriptions` 把它们串成一条链，`HeTu/SessionClientBase.cs:699`），订阅多、延迟高时，总时长本来
  就可能超过 30 秒；按总时长算会反复超时、反复重连。现成的 `ScheduleRequestTimeout` 只在 Ready 时生效
  （`OnTransportUnresponsive` 的守卫），不能直接拿来用，要用专门的计时器把恢复这一步失败掉。
- 派发恢复请求之前先看 `_transport.IsConnected`，为 false 就让这一步失败。今天恢复请求收到 canceled 会被直接
  吞掉（`HeTu/Subscription.cs:747-748`），没有这一条又关了 requestTimeout 的话，恢复链会永远卡住。
- 计时器的归属和清理：
  - 每个计时器捕获自己这一轮的代次和要失败的那个具体 Promise（不用 `_activeStepPromise`），到点先核对代次，
    不是本轮就什么也不做。
  - 每轮时限在 `HandleSessionFailure`、`Close`、`EnterFaulted` 和进入 `RestoringSubscriptions` 时 Dispose；每个
    恢复请求的计时器在 `RestoreOne` 结束时 Dispose。
- 超时的故障是 `TimeoutException`，按临时失败处理（§9.2）：计一次失败，照常退避。所以以前会永远卡住的会话，
  现在会在用完重连上限之后进 `Faulted`。
- `requestTimeout` 设为 0 时，恢复请求没有时限，文档写明这会关掉本节的保护。
- 已知的边角情况：非 WebGL 的 UnityWebSocket 在连接过程中调 `CloseAsync` 什么也不做，它只在 Open 时生效
  （`UnityWebSocket/Scripts/Runtime/Implementation/NoWebGL/WebSocket.cs:99`），所以放弃掉的那个 socket 之后
  可能还会连上。它的事件会被 `HeTuClient` 过滤掉（已经不是当前 socket），也不会发握手，服务端 10 秒的握手
  超时之后会断开它（`hetu/server/websocket.py:38`）。接受。

## 8. 调用

### 8.1 没发出去：`HeTuNotReadyException`（行为变化）

- 在调用时同步抛出（`CallSystem` / `CallSystemAwaitPush` / `Watch*` 还没返回 awaitable 就抛），与今天的
  `ObjectDisposedException`、group 不合法时的 `ArgumentException` 一样。这样 `_ = CallSystem(...)` 这种不 await
  的写法在 Unity 6 和 2022.3 上都能看到错误；放进 awaitable 的话，Unity 6 里被丢弃的 Awaitable 出错会不会打
  日志没有确认，而 UniTask 的 `Forget` 会打，两个版本表现不一。
- 什么时候抛：
  - 会话不在运行：从没 `Connect` 过（今天是 NRE）、`Close` 之后、`Faulted` 之后（今天是同步
    `ObjectDisposedException`）、new 出来的会话 `Dispose` 之后。对调用和订阅都成立，与 `QueueCallsWhileOffline`
    无关。
  - `QueueCallsWhileOffline` 为 false 且会话离线时的调用（§8.2）。
- 已经排进队列、之后才确定发不出去的调用（§8.2 的两种情况），经 awaitable 报 `HeTuNotReadyException`。
- `HeTuNotReadyException` 继承 `InvalidOperationException`，带 `State`：报错时会话的状态，失败处理途中报
  `Reconnecting`。`catch (InvalidOperationException)` 照样接得住；`catch (ObjectDisposedException)` 接不住了，
  列进行为变化。`State` 分不出从没连过、`Close` 和 `Dispose`，三者都是 `Stopped`。

### 8.2 `QueueCallsWhileOffline`

- "离线"指 `Connecting`、`Reconnecting`，以及失败处理途中（§8.4）。`Bootstrapping`、`RestoringSubscriptions`
  时连接已经通了、马上 Ready，不算离线。
- true（默认，今天的行为）：调用排队，Ready 后按顺序发出。排队的调用跨越失败一直留着，直到 Ready、`Close` 或
  `Faulted`。
- false：
  - 离线时 `CallSystem` / `CallSystemAwaitPush` 当场抛 `HeTuNotReadyException`，保证没有发出去。
  - `Bootstrapping`、`RestoringSubscriptions` 时照样排队，Ready 时发出；如果这一轮失败了，这些调用经 awaitable
    报 `HeTuNotReadyException`（它们没发出去）。这样 `OnResynced` 回调（在 `RestoringSubscriptions` 期间触发）
    里发的调用不会被拒。
- setter：先改标志，再处理队列。从 true 改成 false 时，如果会话此刻离线，队列里的调用经 awaitable 报
  `HeTuNotReadyException`；如果会话在 `Bootstrapping` / `RestoringSubscriptions` / `Ready`（包括在
  `StateChanged(Ready)` 回调里改），队列留着照常发出。从 false 改成 true 不影响任何东西。
- 订阅不受这个开关影响，始终排队，即"Loading 到连上为止"。

### 8.3 派发时没发出去（修复）

今天会话是 Ready、底层却已经发不出去时，有两种表现：

- client 缓存的状态已经不是 Connected：`CallSystemSync` 里的 `EnsureConnected` 当场以 `CallOutcome.Canceled`
  回调（`HeTu/ClientBase.cs:446`），会话报 `OperationCanceledException`，也不触发重连。
- client 缓存的状态还是 Connected，但 socket 已经不是 Open（关闭事件还没派发，典型的是 Editor 关了 Domain Reload
  后停 Play、移动端回前台的那一帧）：UnityWebSocket 的 `SendAsync` 在非 Open 时静默丢帧
  （`UnityWebSocket/Scripts/Runtime/Implementation/NoWebGL/WebSocket.cs:105`），一定没发出去的调用要等 30 秒才报
  `CallOutcomeUnknownException`，界面会按 §8.5 错误地提示"可能已生效"。

改为：

- 调用、订阅、探活、恢复请求派发之前，先看 `_transport.IsConnected`（socket 的真实状态）。
- `IHeTuSessionTransport.CallSystem` 改为返回 bool：`EnsureConnected` 失败时返回 false、不回调。会话据此判断
  "没发出去"，不靠回调是不是同步回来的来推断（`CallSystemSync` 在请求发出、登记之后还会同步执行
  `SystemLocalCallbacks`，`HeTu/ClientBase.cs:527-528`，用户在本地回调里关掉 client 时，同步回来的 Canceled
  其实是发出去了的）。
- 没发出去时：先处理这个调用，再进入失败处理（§6.7 的做法：先标 `_inFailure`，下一拍走
  `OnTransportUnresponsive`）。`QueueCallsWhileOffline` 为 true 时放回队首，为 false 时抛
  `HeTuNotReadyException`（在 `CallSystem` 里同步抛；在派发队列时经 awaitable 报）。先后不能反：先走失败处理的话，
  用户在 `Faulted` 回调里 `Close()` 会清空队列，之后才放进去的调用就没人结算了。
- `_pendingCalls` 今天是 `Queue<T>`（`HeTu/SessionClientBase.cs:171`），改成能插到队首的结构。
- 参数没法序列化时 `SendRequest` 在编码阶段就抛出（`HeTu/ClientBase.cs:523-524`），而 `DispatchCall` 今天已经
  把调用登记进 `_inFlightCalls`、挂好了超时（`HeTu/SessionClientBase.cs:795-797`），30 秒后会误杀健康的连接。
  改为发送成功之后再登记和挂超时；编码失败时只让这一个调用以该异常失败，不影响别的调用和连接状态。
- 异步回来的 Canceled（调用已经发出，有人直接调了 `HeTuClient.Close()`）：今天报 `OperationCanceledException`、
  不重连。改报 `CallOutcomeUnknownException`，并走 `OnTransportUnresponsive`，和订阅一致。

### 8.4 失败处理期间的回调时机（修复）

今天 `MarkConnectionLost` 先对在途调用的快照逐个同步回调 `CallOutcomeUnknownException`，然后
`_inFlightCalls.Clear()`，最后才清理 transport（`HeTu/SessionClientBase.cs:1008-1030`）。用户在
`catch (CallOutcomeUnknownException)` 里再发调用时，会话看着还是 Ready、transport 还在，于是这个调用真的发进了
快死的 socket、挂上了超时，紧接着被 `Clear` 掉：之后的取消回调被拦下，await 永远不返回；它的计时器从没撤掉，
30 秒后如果会话已经重连 Ready，就把这条健康的连接拆掉。这只在会话自己关连接、而 client 还是 Connected 时发生，
正好是请求超时和探活判死这两种情形。

改为：

- 新增 `_inFailure`，覆盖整个 `HandleSessionFailure`（不只是 `MarkConnectionLost`）。它为 true 时，会话按离线处理：
  调用排队或抛 NotReady（§8.2），订阅排队不派发，`CheckAlive` 返回 `Connecting`，`OnTransportUnresponsive` 直接
  返回。
- `MarkConnectionLost` 先清理 transport，再结算在途调用；`CallOutcomeUnknownException` 的回调与今天的
  `CompleteAnswered` 一样，收集起来，等状态切到 `Reconnecting` / `Faulted` 之后再调。
- `BecomeReady` 在发完排队的调用和订阅之后，再检查一次会话还是 Ready、transport 还在，才触发 `Ready` 事件
  （`HeTu/SessionClientBase.cs:779-784`）。否则派发途中触发了失败处理时，`await Connect()` 会在会话已经不是 Ready
  时正常返回。订阅今天就有这个问题。

### 8.5 保证是单向的（写进文档）

- 报 `HeTuNotReadyException` 的调用一定没有发出去。
- 反过来不成立：
  - 发进一个已死 socket（§8.3 检查不出来的情况，比如对端早就没了但本地还是 Open）的调用，报的是
    `CallOutcomeUnknownException`，界面要提示"可能已生效"。
  - `Close()` 时已经发出的在途调用报 `OperationCanceledException`（今天的行为，不改），同样可能已经生效。

### 8.6 排队的调用不能取消（写进文档）

`QueueCallsWhileOffline` 为 true 时，调用会一直排到重连为止。对不限次重连的会话，这意味着：

- 用户已经放弃的调用（比如面板早就关了）可能在几分钟、几小时后才执行；
- 周期性的调用会无上限地积压，重连时一次性发出，可能撞上服务端的收包频率上限，被 4002 断开、会话 `Faulted`。

文档建议：不拦游戏、不限次重连的会话把 `QueueCallsWhileOffline` 设成 false。

## 9. Faulted 与应用层恢复

### 9.1 来源与处理（写进文档）

| 来源 | 例子 | 应用通常怎么做 |
|---|---|---|
| 被顶号（4001，`HeTuKickedException`） | 同一账号在别的设备登录 | 提示玩家，不重连 |
| 其它终态码（4000-4999，`HeTuConnectionRejectedException`） | 客户端比服务器新 | 提示更新 |
| `Ready` 之后 bootstrap 抛出永久性异常（§9.2） | 票据过期、登录被拒 | 换新凭据后重新 `Connect` |
| 重连次数用尽 | 20 次的上限用完 | 主连接弹窗；副连接过一阵再 `Connect` |
| 首次连接失败 | 服务器不可达 | 应用层重试（§11） |

- 进 `Faulted` 后内核关闭（`_closed = true`），所有订阅句柄被 Dispose：R3 链收到 OnCompleted，普通事件什么也
  收不到。之后的调用和订阅抛 `HeTuNotReadyException`（§8.1）。恢复方式是应用重新 `Connect`（会建一个新内核），
  再重建订阅。
- **终态的信号是 `StateChanged(Faulted)`，不是 `Faulted` 事件。** `Faulted` 事件每次失败都触发，而且在 SDK 决定
  "重连还是终态"之前触发（`HeTu/SessionClientBase.cs:861`），所以在它的回调里 `State` 还是失败前的状态，在里面调
  `Connect()` 会抛"已经在运行中"。现有的 XML 注释（`HeTu/SessionClient.cs:86-89`）和文档（"在回调里看
  `session.State` 就能分清"）在这一点上都不对，一并改正。应用层的恢复写在 `StateChanged(Faulted)` 里，在那里调
  `Connect()` 是允许的。
- 不把订阅带过 `Faulted`：重新登录的可能是另一个账号，旧订阅的条件（比如 owner = 旧 id）就不对了。

### 9.2 bootstrap 抛出的异常怎么分类（行为变化）

今天：`Ready` 之后，bootstrap 在 socket 还活着时抛出任何不是 `OperationCanceledException` 的异常，都被当成
"永久拒绝"，直接进 `Faulted`（`HeTu/SessionClientBase.cs:883`）。

改为：以下几种按临时失败处理，照常退避重连；其余仍是永久拒绝。按具体类型判断。

- `OperationCanceledException` 及其子类
- `TimeoutException`（包括 §7 的超时）
- `HeTuNotReadyException`
- `CallOutcomeUnknownException`
- `HeTuCallRejectedException` 且 `Code == "RATE_LIMITED"`（内置的 `@rate_limit` 守卫，`hetu/endpoint/guard.py`）

原因：bootstrap 可能依赖另一个会话（比如先从主连接拿票据），那边的连接问题是暂时的，不该把这个会话永久弄死；
限流本身就是暂时的。

文档约定：bootstrap 想让 SDK 重试，就抛 `OperationCanceledException`；其它异常（包括
`HeTuCallFailedException`、别的 `HeTuCallRejectedException` 和应用自己的异常）都当永久拒绝。登录 System 返回
"服务器忙"这类临时失败时，要转成 `OperationCanceledException` 再抛。

还要写明 debug 与 release 的差别：登录 System 在服务端抛异常时，debug 模式回 `err` 帧，客户端抛
`HeTuCallFailedException`，按永久拒绝处理；release 模式以 1011 断开，transport 自己关了，按断线重连
（`hetu/server/receiver.py:85-92`）。所以开发期和线上的表现不一样。

### 9.3 bootstrap 的取消：`BootstrapCancellation`

- 问题：一轮重连被放弃（§7 超时、断线、`Close`、`Faulted`）时，这一轮的 bootstrap 不会停：桥接层只是 await 用户
  的委托（`HeTu/SessionClient.cs:465-489`）。每一轮拿到的又是同一个 `HeTuClient`，旧 bootstrap 醒来后发的请求会
  落到当前这条连接上。
  - 例：主连接断了几分钟，社交会话每约 30 秒超时一轮，每轮都留下一个在等主连接排队调用（拿票据）的 bootstrap。
    主连接恢复时它们一起醒来，在社交会话当前的连接上重复登录，和这一轮的 bootstrap 抢，可能用上过期的票据。
  - 只在本连接上 await 的请求不受影响：连接一拆，它们就以取消结束。
- 做法：门面的 `BootstrapCancellation` 返回当前这一轮 bootstrap 的取消令牌，这一轮被放弃时取消。bootstrap 开头
  取一次（bootstrap 在这一轮开始时同步调用，开头取到的一定是本轮的），跨会话等待之后先检查它。不用给 `Connect`
  加带令牌的 bootstrap 重载：两个委托类型的重载在传 `bootstrap: null` 时有歧义。
- 文档写清这个竞态，示例里用上这个令牌。

### 9.4 句柄失效的信号

- `BaseSubscription.IsDisposed` 的 getter 改为 public（今天是 internal，`HeTu/Subscription.cs:110`）。`IsStale`
  在 Dispose 之后恒为 false（`HeTu/Subscription.cs:108`），所以今天只拿着句柄的代码，看不出它已经随会话失效了。
- 恢复时发现行已经删了、或服务端回了 null 的订阅核心，今天只注销、不关闭（`HeTu/SessionClientBase.cs:729-730`，
  `HeTu/Subscription.cs:756-760`）：它的句柄 `IsStale` 一直是 true，`Close` 和 `Faulted` 也不会 Dispose 它们。改为
  在推完删除 / 空数据之后关闭这个核心，句柄随之 Dispose（行为变化）。

## 10. 取消订阅的等待：`CancellationToken`

- 门面的 `WatchRow` / `WatchRange` / `WatchTable` 加最后一个可选参数 `CancellationToken cancellationToken = default`。
- 调用时已经取消：直接以取消结束，什么都不排队。
- 完成前取消：awaitable 以取消结束，并从内核里撤回这个等待方：
  - 内核的订阅等待（`PendingWatch`）支持移除等待方；还没派发、等待方也都撤回了的，直接移除，不发请求。
  - 已经派发的，回复到达时如果一个等待方都不剩，就关闭这个核心、退掉服务端订阅，不登记一个没有句柄的核心
    （今天 `Complete` 会登记它，`HeTu/SessionClientBase.cs:1157`、`:1368-1379`）。
  - 撤回很必要：非 id 的 `WatchRow` 没有查重键，离线时反复开关面板 N 次，重连后会一口气发出 N 个 sub 和 N 个
    unsub；`WatchTable` 的初始快照最多 10 万行。
- 注册回调时用 `useSynchronizationContext: true`，保证回调回到主线程：在非 WebGL 平台上，
  `CancellationTokenSource.CancelAfter` 之类会在线程池线程上触发，在那里完成 `AwaitableCompletionSource`，会让
  用户代码在主线程之外继续执行。这个参数会把回调 Post 到下一帧，所以完成路径还要再检查一次：句柄到达时令牌已经
  取消，就当场 Dispose 句柄并以取消结束，不交给已经销毁的界面。完成之后释放这次注册。
- WebGL 上 `CancelAfter` 依赖的计时器可能不触发（未确认），文档建议用主线程上取消的令牌。
- 典型用法：传 `MonoBehaviour.destroyCancellationToken`（Unity 2022.2 起就有），面板销毁后晚到的句柄会被自动释放。
- 裸 `HeTuClient` 的 `Watch*` 不变（它们按连接取消）。

## 11. 首次连接（只改文档）

行为不变。文档写清两种结果：

- 连接或 bootstrap 失败：会话进 `Faulted`，`HasBeenReady == false`，`await Connect` 抛出原始异常；
- `connectTimeout` 到了：会话被 `Close`（`Stopped`），`await Connect` 抛 `TimeoutException`。

应用自己重试时要退避加抖动（同 SDK 的重连），否则服务器恢复的那一刻，所有客户端会一起连上来。文档里"用同样的
URL / 凭据重试也没用，所以 SDK 不会去试"那句改成：SDK 不重试，要不要重试由应用决定。

## 12. 日志：每条连接一个作用域

### 12.1 输出

```
[HeTuClient] 正在连接到：wss://game...          ← Instance，与今天相同
[HeTuClient:lobby] 正在连接到：wss://lobby...   ← new HeTuSessionClient("lobby")
```

### 12.2 设计

- `Logger.Instance.SetLogger` 仍然是唯一的配置入口。新增内部的日志作用域 `LogScope`：按名字拼 tag，交给
  `Logger.Instance` 当前的输出函数。输出函数在每次输出时才取，所以先建作用域、后调 `SetLogger` 也会生效。
  名字为 null 时，tag 与今天相同。
- 谁持有作用域：
  - `HeTuClientBase`：新增受保护的构造参数 `name`，持有自己的作用域，并公开只读的 `Name`。`HeTuClient` 的两个
    构造函数见 §4.1。`HeadlessHeTuClient` 不传名字，tag 不变。
  - `MessagePipeline`、`ResponseManager`、`InspectorTraceCollector`：今天是 `HeTuClientBase` 的字段初始化器
    （`HeTu/ClientBase.cs:167-170`），改为在构造函数里创建，并把作用域传进去。`LogScope` 是 internal 的，所以带
    作用域的构造函数写成 internal 重载，现有的 public 无参构造函数保留（测试里直接 new 它们，比如
    `Tests/Editor/CallSystemAwaitPushTest.cs:259`、`Tests/HeTu/InspectorTraceTest.cs:52`）。
  - 订阅核心：用 `_parentClient` 的作用域，没有时用默认作用域。
  - `HeTuSessionClientBase`：构造时传入作用域。静态的 `SafeInvokeUserCallback` 改成实例方法；`PendingWatch` 里
    调它的地方（`HeTu/SessionClientBase.cs:1378`、`:1386`）改为经 owner 调用。
  - 门面：bootstrap 出错时直接调的 `Debug.LogError`（`HeTu/SessionClient.cs:486`、`:512`）改为走会话的作用域。
  - `InspectorTraceEvent` 新增 `Connection`（即 client 的 `Name`），由收集器填写，`Clone()`
    （`HeTu/InspectorTrace.cs:118-135`）要复制它；`LoggerInspectorTraceDispatcher` 打印时带上它。
  - `Future.cs` 里 3 处 "continuation threw" 拿不到连接上下文，保留默认 tag；它们带着异常栈。
- 接 Unity 控制台：从 `HeTuClient.Instance` 的懒加载工厂（`HeTu/UnityClient.cs:25-29`）挪到 `HeTuClient` 的
  静态构造函数里，并且只在 `!Logger.Instance.IsSetup` 时才接。这样 `new HeTuClient(...)` 也会接上控制台；用户
  先调过 `SetLogger` 的，不会被覆盖（今天第一次访问 `Instance` 时会覆盖，列进行为变化）。接线逻辑写成一个
  internal 方法，由静态构造函数调用，测试可以直接调它（静态构造函数在一个 domain 里只跑一次，没法直接测）。
- 不用"当前连接"这种全局环境变量的做法：async 续体在作用域之外才执行，日志会记到错的连接上。
- 调用点 26 处 `Logger` 加 2 处 `Debug.LogError`，`Future.cs` 的 3 处保留，其余都是机械替换。

## 13. 计时（实现的第一步先验证现状）

会话调度器 `UnityHeTuSessionScheduler` 今天每个计时器各跑一个异步等待：Unity 6 用 `Awaitable.WaitForSecondsAsync`，
2022.3 用 `UniTask.Delay(delay)`。重连退避、请求超时、§7 的时限、探活的窗口都靠它。

定下来的语义：

- 不受 `Time.timeScale` 影响：暂停菜单把 timeScale 设成 0 时，重连和超时不能停住。
- 应用在后台时停止计时，回前台后接着计。这样后台待了很久再回来，不会在第一帧里让所有到期的请求超时一起触发、
  绕过 §6.3 对旧帧的处理，把健康的连接判死。回前台的探测交给应用调 `CheckAlive`（§6.9）。

实现：

- 两个 Unity 版本共用一个实现：一个共享的逐帧驱动，加一个按截止时间排序的最小堆。每帧累加
  `min(Time.unscaledDeltaTime, 1 秒)`：后台时主循环不跑、不累加；回前台第一帧的长间隔、偶尔的卡顿最多算 1 秒。
  每个 `CallSystem` / `Watch*` 都挂一个超时，高频调用时同时存在的计时器可能上千个，不能每个计时器各跑一个逐帧
  循环。
- 逐帧驱动在 `Application.exitCancellationToken` 触发时停下，需要时再启动（Editor 关了 Domain Reload 时，静态的
  驱动会跨 Play 留下）。
- `Application.runInBackground` 为 true 的平台（多数 PC 联网游戏），后台时主循环照跑，计时也照走，与今天一致。
- 第一步先写 PlayMode 测试确认今天的行为（timeScale = 0 时调度 0.2 秒，等 0.5 秒真实时间，看回调有没有触发；
  Unity 文档没写 `WaitForSecondsAsync` 按不按缩放时间，`UniTask.Delay` 的 `ignoreTimeScale` 默认是 false），
  结果写进本节，行为变化写进 §14。

验证结果（2026-11-29，ssw_re_client，Unity 6000.7.0b11，临时 PlayMode 用例，跑完已删）：timeScale = 0 时
`Awaitable.WaitForSecondsAsync(0.2)` 过了 0.5 秒真实时间没有触发，timeScale 恢复后 1 秒内触发 — 按缩放时间走。
2022.3 的 `UniTask.Delay(delay)` 按它的默认值（`ignoreTimeScale = false`）同样按缩放时间走（没在 2022.3 上实测）。
所以今天 timeScale 不是 1 时，会话的所有计时（重连退避、请求超时、首次连接的 `connectTimeout`）跟着缩放：暂停菜单
设成 0 就全部停住，快进时提前到点、慢动作时推后。新实现一律按真实帧时间走。

后台没有实测：缩放时间在主循环停下时不走，回前台第一帧的 `Time.deltaTime` 又被 `Time.maximumDeltaTime`（默认
1/3 秒）截住，推断今天后台时也不计时，和新实现一致。

## 14. 行为变化汇总

仓库里没有 CHANGELOG 文件（`package.json` 的 `changelogUrl` 指向网站），以下写进网站的发布说明：

1. 会话不在运行时，调用和订阅同步抛 `HeTuNotReadyException`（今天：NRE，或同步抛 `ObjectDisposedException`）（§8.1）。
2. Ready 时派发就发不出去的调用：放回队列或报 NotReady，并触发重连（今天：报 `OperationCanceledException` 不重连，
   或者静默丢掉、30 秒后报 Unknown）；异步回来的 Canceled 报 Unknown 并重连（今天：OCE）（§8.3）。
3. 断线清理时在途调用的 Unknown 回调推迟到状态切换之后；在这个回调里发的调用会排队（今天：发进快死的 socket、
   永远不返回）（§8.4）。
4. `Ready` 事件和 `await Connect()` 只在发完队列之后会话仍是 Ready 时才完成（§8.4）。
5. Ready 之后每一轮重连受 `connectTimeout` 限制，每个恢复请求受 `requestTimeout` 限制（今天：都没有限制，会永远卡住；
   现在会在用完重连上限之后进 `Faulted`）（§7）。
6. bootstrap 的临时异常集合扩大（§9.2）。
7. `Connect` 的 `maxReconnectAttempts` 改成 `int?`，不传就沿用属性的值，不再回到 20。`Instance` 的用户 Connect 过
   一次 0 之后一直是 0；Editor 关了 Domain Reload 时还会跨 Play 保留（§5）。
8. 恢复时发现行已删除的订阅核心会被关闭，句柄 Dispose（今天：一直 stale）；范围 / 整表订阅恢复时服务端回 None 同样
   关闭，先把现有的行逐个推成删除、清空 `Rows`（§9.4、§19）。
9. 参数没法序列化的调用只让它自己失败（经回调报，不再在调用处同步抛出），不再留下 30 秒后误杀连接的计时器；会话
   发出调用之后执行的 `SystemLocalCallbacks` 抛异常只记日志、不往外抛（§8.3、§19）。
10. 接 Unity 控制台时不再覆盖用户先设好的 logger；`LoggerInspectorTraceDispatcher` 的输出多了连接名（§12）。
11. `BaseSubscription.IsDisposed` 公开（§9.4）。
12. 计时不受 timeScale 影响：今天按缩放时间走（§13 实测），暂停菜单把 timeScale 设成 0 时重连退避、请求超时、
    `connectTimeout` 全部停住，快进 / 慢动作时跟着变快变慢；现在一律按真实帧时间。后台时停止计时，推断和今天一致（§13）。
13. new 出来的会话在退出 Play / 应用退出时自动 Dispose（§4.3）。
14. Inspector 里会出现探活请求（§6.2）。
15. 签名变了的 `Connect`、`Watch*` 和构造函数二进制不兼容。SDK 是 UPM 源码包，用户工程会重新编译，源码层面兼容；
    `HeTuClient` 保留显式的无参构造函数（§4.1）。
16. 排着队、没发出去的调用在会话进 `Faulted`（两种 `QueueCallsWhileOffline` 模式）、首次连接超时时报
    `HeTuNotReadyException`，`InnerException` 是原因（今天：进 Faulted 时报那次失败本身的异常，比如登录的
    `HeTuCallFailedException`；首次连接超时报取消）；用户自己 `Close` 仍报取消（§19）。
17. `StateChanged(Ready)` 回调里发的调用排在排队的调用后面（今天：插到它们前面）（§19）。
18. 订阅派发时当场抛异常（参数没法序列化等）只让这个订阅失败、经回调报（今天：调用处同步抛出，订阅留成在途，
    30 秒后拆掉连接、之后每次 Ready 又抛，会话来回重连）（§19）。
19. `Instance` 在退出 Play / 应用退出时自动 `Close`（今天：不处理）（§19）。
20. 在 `HeTuClient` 的关闭事件里（`OnClosed` 处理、会话的 `StateChanged(Faulted)` 回调里）同步 `Connect` 可以连上
    （今天：抛"Connect前请先Close Socket"，放过去的话新连接也会被当场拆掉）（§19）。

没有 wire 协议变化。SDK 按惯例随服务端版本一起发布（`ClientSDK/unity/CLAUDE.md` 要求升 `package.json` 版本时
有对应的服务端 tag）。

## 15. 文档

`docs/zh/unity-client.md`、`docs/en/unity-client.md`（同一个提交里两边都改，不跑翻译脚本）：

- 开头对两个入口的说明（"用法完全一样""整个客户端是一个单例、没有单独的客户端构建器对象"）：`HeTuSessionClient`
  也可以 new。
- bootstrap 示例的注释（"'client' 就是 HeTuClient.Instance"）。
- "逻辑会话"一节：
  - 单例的说法；新增"多条连接"小节，以 §1.1 的流程为例；
  - `Connect` 的签名；`Connect` 可能的结果补上"Dispose 之后抛 `ObjectDisposedException`"；
  - 默认值：`connectTimeout` 现在每一轮都管；`MaxReconnectAttempts` 属性、计数口径（N 次上限 = 断线后最多再重连
    N − 1 次）、计数不清零；§5 的配置规则；
  - "首次连接永远只试 1 次……重试没有意义"改成 §11 的说法。
- 状态机表：`Stopped` 行（new 出来的会话 `Dispose` 之后不能再用）、`Ready` 行（门面没有 `Ready` 事件）、
  `Reconnecting` 行（`CheckAlive` 会打断退避）、`Faulted` 行；§9.1 的表；终态信号是 `StateChanged(Faulted)`；
  bootstrap 的异常约定和 `BootstrapCancellation`。
- `CallSystem` 的语义：`QueueCallsWhileOffline`、`HeTuNotReadyException`、单向的保证、排队调用不能取消的后果
  （§8.6）。
- 4002 的原因清单：服务端缺 ping Endpoint 不再是原因（探活不用 Endpoint），但仍要提醒收包频率上限。
- `SystemLocalCallbacks`：除了 `Instance` 的用法，补上会话的转发和派发时才触发的语义。
- 订阅的存续：`IsDisposed`、`CancellationToken`。
- 关闭：new 出来的会话的 Dispose、自动 Dispose 和生命周期；Domain Reload 关闭时的注意事项。
- 新增"探活"一节：§6 的行为、判定、误判和用法。
- Editor 窗口只看 Instance（§4.5）；版本说明一节补上 `CheckAlive`。

其它：

- `docs/zh/advanced.md`、`docs/en/advanced.md` 的自定义管道层一节：new 出来的会话用门面的 `SetupPipeline`。
- SDK `README.md`："单件，一个进程一个"那句和多会话示例。
- `ClientSDK/unity/CLAUDE.md`：分层设计里对 `HeTuClient` 单例和 `HeTuSessionClient` 的描述（含旧接口名
  `IHeTuSessionConnection` / `UnityHeTuSessionConnection`）；"Things to watch out for" 最后一条。
- XML 注释：`HeTu/SessionClient.cs` 的类注释、各默认值常量的说明（`connectTimeout` 现在每轮都管、
  `requestTimeout` 现在也管恢复请求）、`Faulted` 事件、`Dispose`；新增和修改的公开 API 都写中英双语注释。

## 16. 测试（先写 RED）

先补测试替身：

- 现有的 FakeScheduler / ManualScheduler 忽略延迟、按先进先出执行（`Tests/Editor/SessionClientBaseTest.cs:2734-2751`、
  `Tests/Editor/CompositeIndexGroupTest.cs:757-775`），没法测不同时长的计时器的先后。换成虚拟时钟的调度器：
  按截止时间触发，测试推进时间。
- FakeTransport：加帧计数、探活、`CallSystem` 返回是否已发出；挂住的调用能以 Canceled 释放；静默丢帧
  （已有 `SimulateSilentDrop`）。

EditMode（`Tests/Editor/`，也可以用 `ClientSDK/unity/CLAUDE.md` 里的外部 dotnet 工程跑）：

- `SessionClientBaseTest`：
  - 失败处理的时序：在 `StateChanged(Reconnecting)`、`Faulted` 事件里调 `CheckAlive`，不起第二轮、不重复计数；在
    `CallOutcomeUnknownException` 回调里再发调用，它排进队列、重连后发出、没有残留的计时器；派发途中触发失败时
    `Ready` 事件不触发。
  - `MaxReconnectAttempts`：运行中改大、改小、改成 0、负数；计数不清零；`Faulted` 之后改不影响什么；Connect 传
    null 沿用、在"已经在运行中"时不写属性；`ConsecutiveFailures`。
  - `QueueCallsWhileOffline`：为 false 时离线调用同步抛 NotReady；`Bootstrapping` / `RestoringSubscriptions` 期间
    排队，这一轮失败时以 NotReady 结束；`OnResynced` 里的调用能发出；setter 在离线、在线、`StateChanged(Ready)`
    里各改一次；订阅照旧排队。
  - 不在运行时（从没 Connect、`Close`、`Faulted` 之后）调用和订阅同步抛 NotReady；`State` 的各个取值。
  - §8.3：`IsConnected` 为 false 时不派发；transport 报没发出 → 放回队首（true）或 NotReady（false）+ 进入重连；
    异步 Canceled → Unknown + 重连；参数没法序列化 → 只有这一个调用失败、没有残留的计时器。
  - `CheckAlive`：收到自己的回复 → `Alive`；只收到别的帧 → 延长窗口，到总时长上限判死；一个窗口一帧都没收到 →
    判死、进入 `Reconnecting`、订阅能恢复；旧帧只在开头到达 → 约 2 × timeout 判死；`Reconnecting` 时立即重连、
    同一个退避周期内再调忽略、失败不计数也不翻倍；其它状态的返回值且没有副作用；探活途中断线 / `Close` /
    `Faulted` 时等待方立即结束；两次探活至少间隔 2 秒、间隔内的调用合并到下一次、各自拿到独立的 awaitable；
    超时后迟到的回复没有副作用；探活回复带了非 null 的 sub_id 时发 unsub。
  - §7：重连卡在 `Connecting` / `Bootstrapping` 直到 connectTimeout → 计一次失败、退避；恢复请求卡住直到
    requestTimeout → 同上；计时器到点时已经换了一轮 → 什么也不做；首次连接的行为不变。
  - §9.2：bootstrap 抛出各类异常时的分类；§9.3：一轮被放弃时 `BootstrapCancellation` 被取消，下一轮拿到新的。
  - §10：等待方撤回（没派发的直接移除；已派发、回复时没有等待方 → 关闭核心、发 unsub）。
- `ConnectionSemanticsTest`：`ReceivedFrames` 计数（含握手帧）。
- `LoggerTest`：作用域的 tag；先建作用域、后调 `SetLogger` 也生效；名字为 null 时与今天相同；接控制台的
  internal 方法在 `IsSetup` 时不覆盖。
- `SubscriptionHandleTest`：`Faulted`、`Close` 之后 `IsDisposed` 为 true；恢复时行已删除 → 核心关闭、句柄 Dispose。
- `InspectorTraceTest`：`Connection` 字段，含 `Clone()`。

PlayMode，以及只能在 Unity 里编译的（`Tests/HeTu/`）：

- `SessionClientFacadeTest`：new 出来的会话自带 client、名字校验；`Dispose` 释放 client，之后 `Connect` 抛
  `ObjectDisposedException`、属性 setter / `SetBootstrap` 抛异常、`CheckAlive` 返回 `NotRunning`；`Connect` 进行中
  `Dispose`；从没 `Connect` 时 NotReady；`Connect(maxReconnectAttempts: null)`；`CancellationToken` 的几种情况
  （含在后台线程取消时续体回到主线程、完成后注册已释放）；转发的事件和方法；会话在运行时 `SetupPipeline` 抛异常。
- 计时（§13）：timeScale = 0 时照常触发；逐帧累加的上限。
- 集成测试（`HeTuClientTest`，要起测试服）：两个会话同时连测试服，各自登录、订阅、断开，互不影响。两个会话要用
  不同的 user_id（`tests/app.py` 的 login 默认顶号），并且不能破坏 `TestRowSubscribe` 必须先于登录运行的顺序要求。
  对真服务器调 `CheckAlive`。
- 手动用例：Editor 关闭 Domain Reload 时进出 Play 两次，new 出来的会话被自动 Dispose、`Instance` 上的属性保留。

服务端（pytest）：§6.2 的契约测试。

编译与平台：

- Headless：`dotnet test ClientSDK/csharp/HeTu.Client.Tests`，共享源码的改动要能编译、原有用例照过。
- Unity 6：通过 ssw_re_client（Unity MCP）编译、跑 EditMode 与 PlayMode。
- Unity 2022.3 + UniTask：今天的测试计划里所有 `#else` 分支都没编译过（ssw_re_client 是 6000.7），要找一个 2022.3
  工程（或加 CI job）编译并跑测试。
- WebGL：至少构建一次。

## 17. 实现顺序

每一步先 RED 再 GREEN，单独提交：

1. 测试替身：虚拟时钟调度器、FakeTransport 的补充。
2. §13：验证今天的计时行为；共享逐帧驱动 + 最小堆。
3. 日志作用域（§12）。
4. 内核的失败处理时序：`_inFailure`、同一时刻最多一轮重连、`ScheduleReconnect` 的先后、§8.4 的回调推迟、
   `BecomeReady` 的再检查、§8.3 的序列化失败。
5. 内核：两个运行时策略、`HeTuNotReadyException`、§8.3 的派发前检查与"没发出去"。
6. 内核：§7 的时限、§9.2 的分类、§9.3 的取消令牌。
7. 内核：`ReceivedFrames`、探活、`CheckAlive`。
8. 内核：§10 的等待方撤回；§9.4 恢复时关闭失效的核心。
9. 门面：公开构造函数与 client 的归属、Dispose 与自动 Dispose、转发、`SetupPipeline`、`int?`、`CancellationToken`、
   同步抛 NotReady。
10. 服务端的契约测试和注释（§6.2）。
11. 文档（§15）。

## 18. 审查记录（2026-11-29，两路独立审查）

一路对照代码看状态机能不能成立，一路看 API、兼容性、通用性、测试和文档。两路共报阻塞 4 条（有重叠）、应修 20 条、
小问题 20 余条，引用的行号经复核都对得上。处理结果：

采纳并改了设计：

- 探活改为订阅 `Connection`（§6.2）。原因：第一版要应用定义 ping Endpoint，照文档写的示例（没给 namespace）落在
  `global`，而 global Endpoint 客户端调不到，release 下第一次探活就 4002 进 `Faulted`；debug 下回 `err` 还被算作活着，
  开发期发现不了。订阅探活不用配置，对现有所有服务器都成立。（2026-11-29 补记：global Endpoint 调不到已由 PR #250
  修掉；订阅探活不用配置、连旧服务器也成立，保留不变，见 §6.8。）
- 立即重连不在调用方的栈上跑、同一时刻最多一轮、`ScheduleReconnect` 先挂计时器再切状态（§6.5）。原因：在
  `StateChanged(Reconnecting)` 里调用会并行起两轮重连。
- `_inFailure` 覆盖整个失败处理，判死经调度器下一拍处理（§6.7、§8.4）。原因：在 `Faulted` 事件里调 `CheckAlive`
  会重入失败处理、重复计数，无条件调用时会无限递归。
- §8.4 的回调推迟（既有缺陷，探活判死会让它变成常见路径）。
- 判活只认探活自己的回复，窗口按"一帧都没收到"滑动（§6.3）。原因：回前台时积压的旧帧会把半开连接判成活着。
- Ready 时探活限频、结果总是来自调用之后发出的探活（§6.4）。原因：每帧调用会撞上收包频率上限、4002 进 `Faulted`。
- 立即重连每个退避周期最多一次、不计数（§6.5）。原因：第一版按 1 秒冷却计数，离线时每帧调用约 20 秒就用完 20 次。
- 计时器的代次与清理（§7）；每轮时限只在首次 Ready 之后挂。
- 派发前看 `IsConnected`、transport 返回是否已发出（§8.3）。原因：缓存状态是 Connected 而 socket 已不是 Open 时
  会静默丢帧；按"同步回来的 Canceled"推断会误判。
- `QueueCallsWhileOffline` 的"离线"不含 `Bootstrapping` / `RestoringSubscriptions`（§8.2）。原因：`OnResynced`
  回调里的调用会被拒。
- `HeTuNotReadyException` 改为同步抛出（§8.1）。原因：不 await 的写法在两个 Unity 版本上的可观察性不一致。
- bootstrap 的取消令牌（§9.3）。原因：被放弃那一轮的 bootstrap 醒来后会在当前连接上重复登录。
- 终态信号是 `StateChanged(Faulted)`（§9.1），并改正现有注释和文档。
- `RATE_LIMITED` 的拒绝按临时失败（§9.2）。
- 订阅等待方在内核里撤回（§10）；完成路径再检查令牌。
- 恢复时关闭失效的核心（§9.4）。
- 计时语义定为不受 timeScale 影响、后台时停止计时；两个版本共用逐帧驱动 + 最小堆（§13）。原因：第一版的改法
  是墙钟，与"后台时停"的结论矛盾，两个版本也不一致，每个计时器各跑一个逐帧循环开销太大。
- 转发 `SetupPipeline`（§4.4）。原因：自定义管道层是文档化的功能，不能配的话 new 出来的会话握手就被 4002 断开。
- `HeTuClient` 保留显式无参构造函数（§4.1）；负数的重连上限仍是不限（§5）；new 出来的会话退出时自动 Dispose
  （§4.3）；`ConsecutiveFailures`、`CheckAliveResult`、`DefaultCheckAliveTimeout`（§4.1）。
- 补齐行为变化（§14）、文档清单（§15）、测试清单与平台覆盖（§16）。

没采纳的：

- "比探活更早发出、仍在途的请求，把判死期限延到它们各自的 requestTimeout"：回前台时，后台之前发出的请求都还在途，
  这样探活就失去了意义。改为在文档里写明慢 RPC 的误判，让应用传更大的 `timeout`（§6.3）。
- "探活的基线推迟一帧再取"：只认探活自己的回复之后不需要。
- 给 bootstrap 加带令牌的 `Connect` 重载：两个委托类型的重载在传 `bootstrap: null` 时有歧义，改为属性（§9.3）。
- 门面的 `WaitForReady`、`HeTuNotReadyException` 区分从没连过 / Close / Dispose：超出本次范围。
- 给排队的 `CallSystem` 加取消、给队列设上限：保留为非目标，在文档里写明后果和建议（§8.6）。
- 移动 `Faulted` 事件的触发时机：改为在文档里讲清终态信号，避免再改一处时序。
- 改名（`QueueCallsWhileOffline` 与 `HeTuNotReadyException` 用词不一致）：沿用需求方的命名。

顺带发现、不在本稿范围内的既有问题：

- 服务端 `@define_endpoint(namespace="global")` 定义的 Endpoint 客户端调不到：`_global_endpoint_map` 只写不读，System 的
  global 会并进各个 namespace，Endpoint 没有这一步（`define_endpoint` 不写 namespace 时默认就是 `global`）。已由
  PR #250 修复（2026-11-29 合并进 dev）：查找时回退到 global，global 的 Endpoint 在每个 namespace 都能调用；建簇前
  检查所有 namespace，global 与 namespace 同名（System 比 System；Endpoint 比 Endpoint，带 permission 的 System
  生成的 Endpoint 也算）启动报错。探活设计不受影响（§6.8）。

## 19. 实现记录（2026-11-29）

分支 `feat/sdk-multi-session`，按 §17 的顺序分步提交：新功能是一个带测试的 `feat` 提交，修既有缺陷是
`test(red)` + `fix` 两个提交。验证：dotnet 跑 EditMode 用例（外部工程，最后 331 条）、`HeTu.Client.Tests`
（headless，36 条）、ssw_re_client（Unity 6000.7）编译，服务端 `tests/test_sdk_probe_contract.py`。PR #250
合并之后，在 origin/dev（`26563add`）上和 `tests/test_global_namespace.py` 放在同一进程里重跑，都过（新加的
同名启动检查不影响契约测试的定义）。

和设计稿不完全一样、或者设计稿没写到的地方：

- §6.5：在 `StateChanged(Reconnecting)` 回调里（此时还在失败处理途中）调 `CheckAlive` 也会立即重连：
  它只是经调度器 0 延迟重排，不重入失败处理，所以不要求"不在失败处理途中"。
- §6.3：`requestTimeout` 为 0 时，探活的总时长上限按 30 秒算。
- §8.3：订阅在 Ready 时派发就被底层当场回绝（今天的 `OnTransportUnresponsive` 路径）不变，仍当场走失败处理；
  新加的"派发前看 `IsConnected`"走 `FailSoon`。
- §8.3：参数没法序列化的调用改为经回调报这个异常（以前会话层在调用处同步抛出）。会话发出调用之后执行的
  `SystemLocalCallbacks` 抛异常只记日志，不再往外抛（`HeTuClientBase.TrySendCallSystem`；裸 `HeTuClient` 的
  `CallSystem` 不变）。两条都补进 §14。
- §9.3：bootstrap 成功跑完就放掉令牌（不取消），之后的断线不会取消一个已经成功的 bootstrap 的令牌。
- §10：内核的 `WatchRow` / `WatchRange` / `WatchTable` 返回撤回句柄（`IDisposable`），门面的 `CancellationToken`
  用它；已经同步完成的返回空操作。
- §11：`Logger.SetLoggerIfUnset` 是 internal 方法，EditMode 测试直接测它；`HeTuClient` 的静态构造函数调用它。
- §4.1：`new HeTuSessionClient(null)` 在测试程序集里和 internal 的 `(HeTuSessionClientBase)` 构造函数有歧义，用户
  看不到 internal 构造函数，不受影响。

PlayMode（2026-11-29，ssw_re_client，Unity 6000.7.0b11）：整个 PlayMode 程序集 51 条全过，含 `SessionTimersTest`、
`SessionClientFacadeTest` 的新用例，以及连测试服（`tests/app.py`，SQLite）的 `HeTuClientTest`、`ReconnectRaceTest`。
§13 的现状另用一条临时用例测了（结果见 §13，跑完已删）。

还没验证的：

- Unity 2022.3 + UniTask 的 `#else` 分支、WebGL 构建：本机没有 2022.3 工程，以后一起测。
- 两个会话同时连真服务器的集成用例（§16）还没写。

### 实现审查（2026-11-29，PR #252，一路独立审查）

审查方报了代码缺陷 5 条、文档与代码不一致 3 条、测试缺口 6 条，复核后都成立（4 条跑了审查方的复现用例，1 条读代码
确认）。都按 `test(red)` + `fix` 分步修了：

1. 订阅派发时当场抛异常（参数没法序列化、同一 id 已用别的类型订过），订阅留成在途：30 秒后它的超时拆掉健康的连接，
   之后每次 Ready 重新派发又抛，每秒一轮 Ready / Reconnecting、到不了 Faulted；连上之前排进去的让首次连接到不了
   Ready。改为只让这一个订阅失败、经回调报，和 §8.3 对调用的处理一致。
2. `QueueCallsWhileOffline=false` 时这一轮以 Faulted 结束，排着队的调用报的是登录那次的异常，不是 §8.2 承诺的
   NotReady。按需求方的选择统一成：没发出去的调用由 SDK 这边结束时（Faulted、首次连接超时、这一轮失败后重连）
   一律报 `HeTuNotReadyException`、原因放 `InnerException`，两种模式都这样；用户 `Close` 仍报取消。
3. 范围 / 整表订阅恢复时服务端回 None：句柄被 Dispose 了却没推删除（行订阅会先推），和 §9.4 不符。改为先对空快照
   diff 再关闭。
4. 退出 Play 时逐帧驱动清掉全部计时器，`Instance` 的内核在关了 Domain Reload 时留到下一次 Play，标志复位不了
   （`CheckAlive` 不返回、卡在 Reconnecting）。改为 `Instance` 每次 Connect 在这一次 Play 的退出令牌上登记 Close
   （编辑器里反射确认 `Application` 进 Play 时会换新令牌：`Internal_InitializeExitCancellationToken`）。
5. 在 `StateChanged(Faulted)` 回调里同步 `Connect`：审查方读代码指出 `HeTuClient.HandleConnectionClosed` 排在会话
   的处理之后、会拆掉新连接；PlayMode 实测还先撞上一层——旧 socket 正在派发关闭事件、状态还是 Closing，Connect
   当场抛。两层都修了（`_closingSocket`），PR 之前就有，这个 PR 把这里定成了恢复入口。

文档与代码不一致：`StateChanged(Ready)` 回调里发的调用会插到排队的调用前面——按需求方的选择改了代码（在线但队列
非空时排到队尾）；`IsDisposed` / WatchTable 注释没覆盖回 None 的情况、`requestTimeout = 0` 时探活按 30 秒封顶
没写，改了文档。测试缺口跟着各条补了用例；后台线程取消令牌的那条审查方读下来没有死锁，只改正了一个用例里"晚一帧"
的注释（主线程上取消时回调当场执行）。

验证：EditMode 341 条、headless 36 条、PlayMode 52 条（连测试服）全过。
