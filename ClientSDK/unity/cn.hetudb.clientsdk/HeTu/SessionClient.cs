// <copyright>
// Copyright 2026, Heerozh. All rights reserved.
// </copyright>
// <summary>河图客户端SDK的Unity逻辑会话层</summary>


#if !UNITY_6000_0_OR_NEWER
using Cysharp.Threading.Tasks;
#endif
using System;
using System.Collections.Generic;
using System.Threading;
using Unity.Scripting.LifecycleManagement;
using UnityEngine;

namespace HeTu
{
    /// <summary>
    ///     自动管理重连、bootstrap 与订阅恢复的 Unity 逻辑会话层。
    ///     <see cref="Instance" /> 用 <see cref="HeTuClient.Instance" /> 那条连接；需要第二条
    ///     连接（比如社交服）就 <c>new HeTuSessionClient("lobby")</c>，它自带一条 HeTuClient，连接、
    ///     登录、重连、关闭都只管自己这条。各会话的重连上限、离线时调用的处理方式可以分别设、运行中改。
    ///     Logical session with auto-reconnect, bootstrap and subscription restore.
    ///     Instance uses HeTuClient.Instance; <c>new HeTuSessionClient(name)</c> owns a
    ///     separate connection.
    /// </summary>
    [NoAutoStaticsCleanup]
    public sealed class HeTuSessionClient : IDisposable
    {
#if UNITY_6000_0_OR_NEWER
        private static AwaitableCompletionSource<T> NewCompletionSource<T>() => new();
        private static Awaitable<T> AwaitFrom<T>(AwaitableCompletionSource<T> tcs) =>
            tcs.Awaitable;
#else
        private static UniTaskCompletionSource<T> NewCompletionSource<T>() => new();
        private static UniTask<T> AwaitFrom<T>(UniTaskCompletionSource<T> tcs) =>
            tcs.Task;
#endif

        /// <summary>
        ///     默认会话：用 <see cref="HeTuClient.Instance" /> 那条连接。Editor 的 Inspector、驿栈窗口
        ///     只看这条。The default session, on HeTuClient.Instance.
        /// </summary>
        public static HeTuSessionClient Instance { get; } = new();

        private HeTuSessionClientBase _core;

        // new 出来的会话自带的连接；Instance 为 null（用 HeTuClient.Instance）
        private readonly HeTuClient _ownedClient;
        private bool _disposed;
        private CancellationTokenRegistration _exitRegistration;

        // 测试用：代替 Application.exitCancellationToken（测试里没法真的退出 Play）
        internal CancellationToken? ExitTokenOverride { get; set; }

        // 两个运行时策略：属性，跨 Connect 保留，会话在运行时改动立即作用到当前内核
        private int _maxReconnectAttempts = DefaultMaxReconnectAttempts;
        private bool _queueCallsWhileOffline = true;

        private HeTuSessionClient()
        {
        }

        /// <summary>
        ///     新建一个会话，自带一条 <c>new HeTuClient(name)</c> 连接，和 <see cref="Instance" />、
        ///     别的会话互不影响。<paramref name="name" /> 只是个标签：日志 tag 是
        ///     <c>[HeTuClient:name]</c>，Inspector 事件带上它。
        ///     new 出来的会话没有任何东西会替你关：挂在跨场景的对象上，登出时 <see cref="Dispose" />；
        ///     退出 Play / 应用退出时会自动 Dispose。
        ///     Creates a session that owns its own connection. It is disposed
        ///     automatically when Play mode or the application exits.
        /// </summary>
        public HeTuSessionClient(string name)
        {
            if (string.IsNullOrEmpty(name))
                throw new ArgumentException(
                    "会话名不能为空。The session name must not be empty.", nameof(name));
            Name = name;
            _ownedClient = new HeTuClient(name);
            _exitRegistration = Application.exitCancellationToken.Register(Dispose);
        }

        internal HeTuSessionClient(HeTuSessionClientBase core)
        {
            _core = core;
            WireFacadeEvents(core);
        }

        // Instance 是静态的：关了 Domain Reload 时会留到下一次 Play，可退出 Play 时逐帧驱动会清掉它的
        // 全部计时器（探活间隔、退避、下一拍的失败处理），留下来的内核就卡住了。和 new 出来的会话自动
        // Dispose 一样，退出 Play / 应用退出时自动 Close。每次 Connect 都登记在这一次 Play 的令牌上
        // （每次进 Play 令牌都是新的），先撤掉上一次的登记
        private void CloseOnExit()
        {
            if (_ownedClient != null)
                return; // new 出来的：构造时已登记 Dispose
            _exitRegistration.Dispose();
            _exitRegistration = (ExitTokenOverride ?? Application.exitCancellationToken)
                .Register(Close);
        }

        // 这个会话用的连接：new 出来的是自带的那条，Instance 是 HeTuClient.Instance（用到时才建）
        private HeTuClient Client => _ownedClient ?? HeTuClient.Instance;

        /// <summary>
        ///     会话名（构造时给的标签）；<see cref="Instance" /> 为 null。
        ///     Session name; null for Instance.
        /// </summary>
        public string Name { get; }

        /// <summary>
        ///     Ready 之后连续失败多少次就进 Faulted；≤ 0 = 不限。默认
        ///     <see cref="DefaultMaxReconnectAttempts" />（20），跨 Connect 保留，随时可改、下一次失败时
        ///     按新值判断。改它不清零 <see cref="ConsecutiveFailures" />：计数已经 ≥ 新上限时，下一次失败就
        ///     进 Faulted。断线那一次也算一次，所以上限 N = 断线后最多再重连 N − 1 次。
        ///     Consecutive failures after Ready before giving up; ≤ 0 = unlimited.
        /// </summary>
        public int MaxReconnectAttempts
        {
            get => _maxReconnectAttempts;
            set
            {
                ThrowIfDisposed();
                _maxReconnectAttempts = value;
                if (_core != null)
                    _core.MaxReconnectAttempts = value;
            }
        }

        /// <summary>
        ///     离线（连接中 / 重连中）时调用是排队（true，默认）还是当场抛
        ///     <see cref="HeTuNotReadyException" />（false，保证没发出去）。Bootstrapping /
        ///     RestoringSubscriptions 时连接已经通了，照样排队；那一轮失败时这些调用报 NotReady。订阅不受
        ///     影响，始终排队（Loading 到连上为止）。不拦游戏、不限次重连的会话建议设成 false：排队的调用
        ///     撤不回来，可能几小时后才执行，积压的一次性发出还可能撞上服务端收包频率上限。跨 Connect 保留。
        ///     Whether calls made while offline are queued (true) or fail with
        ///     HeTuNotReadyException (false, guaranteed not sent).
        /// </summary>
        public bool QueueCallsWhileOffline
        {
            get => _queueCallsWhileOffline;
            set
            {
                ThrowIfDisposed();
                _queueCallsWhileOffline = value;
                if (_core != null)
                    _core.QueueCallsWhileOffline = value;
            }
        }

        /// <summary>
        ///     Ready 之后的连续失败次数（断线那一次也算），Ready 时清零。
        ///     Consecutive failures since the last Ready.
        /// </summary>
        public int ConsecutiveFailures => _core?.ConsecutiveFailures ?? 0;

        /// <summary>
        ///     当前这一轮 bootstrap 的取消令牌：这一轮被放弃（超时、断线、Close、Faulted）时取消。在
        ///     bootstrap 开头取一次（开头取到的一定是本轮的），跨会话等待之后先检查它：被放弃那一轮的
        ///     bootstrap 不会自己停下，醒来后发的请求会落到当前这条连接上。不在 bootstrap 里时是
        ///     <see cref="CancellationToken.None" />。
        ///     Cancellation token of the current bootstrap attempt.
        /// </summary>
        public CancellationToken BootstrapCancellation =>
            _core?.BootstrapCancellation ?? CancellationToken.None;

        /// <summary>
        ///     当前会话状态；尚未 Connect 时为
        ///     <see cref="HeTuSessionState.Stopped" />。
        /// </summary>
        public HeTuSessionState State =>
            _core?.State ?? HeTuSessionState.Stopped;

        /// <summary>
        ///     当前是否真的握着一条存活的物理连接（<see cref="State" /> == Ready 且
        ///     底层 WebSocket 仍 Open）。区别于 <see cref="State" />：关掉 Domain
        ///     Reload 后停 Play / 热重载时,断线事件可能没派发,<see cref="State" /> 会
        ///     stale 在 Ready,而本属性透过底层 socket 的真实状态判断,可靠地告诉你
        ///     "这条连接还能不能直接复用"——重进 Play 时用它决定复用还是重连。
        /// </summary>
        public bool IsConnectionAlive => _core?.IsConnectionAlive ?? false;

        /// <summary>
        ///     本会话是否曾经成功进入过 <see cref="HeTuSessionState.Ready" />。主要用来
        ///     区分 <see cref="State" /> == <see cref="HeTuSessionState.Faulted" /> 的
        ///     两种终态：<c>false</c> = 首次连接就失败（URL / 凭据错或服务器不可达，
        ///     SDK 不会重试同一份配置）；<c>true</c> = 曾经在线、之后断线且重连耗尽才
        ///     放弃。配合 <see cref="StateChanged" /> 绑 UI 时：
        ///     <c>Faulted &amp;&amp; !HasBeenReady</c> → "连不上服务器"，
        ///     <c>Faulted &amp;&amp; HasBeenReady</c> → "已掉线且无法恢复"。
        ///     被顶号、请求被拒（4000-4999 段的终态 close 码）也会直接进 Faulted（不重连），见
        ///     <see cref="HeTuKickedException" />、
        ///     <see cref="HeTuConnectionRejectedException" />。
        /// </summary>
        public bool HasBeenReady => _core?.HasBeenReady ?? false;

        /// <summary>
        ///     会话状态每次变化都触发一次；最常用于驱动 UI（断线 → 显示 syncing...
        ///     条幅 / Ready → 隐藏）。
        /// </summary>
        public event Action<HeTuSessionState> StateChanged;

        /// <summary>
        ///     每次"本次连接失败"触发一次：socket 关闭、bootstrap 异常、restore 异常
        ///     都会进来，携带本次失败的异常。它在 SDK 决定"重连还是终态"<b>之前</b>触发：回调里
        ///     <see cref="State" /> 还是失败前的状态，在里面调 <see cref="Connect" /> 会抛"已经在运行中"。
        ///     <b>终态的信号是 <see cref="StateChanged" />(<see cref="HeTuSessionState.Faulted" />)</b>，
        ///     应用层的恢复（重新 Connect、重建订阅）写在那里。
        ///     异常是 <see cref="HeTuKickedException" /> 时表示被顶号（账号在别处登录）：会话
        ///     不会重连、直接进 Faulted，请提示玩家。异常是
        ///     <see cref="HeTuConnectionRejectedException" /> 时表示请求被服务器拒绝（客户端越界，
        ///     常见于客户端比服务器新）：同样不重连、直接进 Faulted。
        ///     Raised for every failed attempt, before the session decides between
        ///     reconnecting and Faulted; use StateChanged(Faulted) as the terminal signal.
        ///     A <see cref="HeTuKickedException" /> means the account logged in
        ///     elsewhere; a <see cref="HeTuConnectionRejectedException" /> means the
        ///     server rejected the client (e.g. a client newer than the server). Either
        ///     way the session enters Faulted without reconnecting.
        /// </summary>
        public event Action<Exception> Faulted;

        /// <summary>
        ///     这个会话的连接上 System 调用被服务端守卫拒绝（如限流）时触发，参数为 (systemName, code)。
        ///     直接转到这条连接的 <see cref="HeTuClientBase.OnCallRejected" />。
        ///     Forwarded from this session's connection.
        /// </summary>
        public event Action<string, string> OnCallRejected
        {
            add => Client.OnCallRejected += value;
            remove => Client.OnCallRejected -= value;
        }

        /// <summary>
        ///     这条连接的 System 本地回调表（见 <see cref="HeTuClientBase.SystemLocalCallbacks" />）。
        ///     在会话里，本地回调在调用真正派发时才触发：排队中的调用要等重连后。
        ///     Local System callbacks of this session's connection; they run when a call
        ///     is actually dispatched.
        /// </summary>
        public Dictionary<string, Action<object[]>> SystemLocalCallbacks =>
            Client.SystemLocalCallbacks;

        /// <summary>
        ///     打开 / 关闭这条连接的 Inspector 拦截（见 <see cref="HeTuClientBase.ConfigureInspector" />）。
        ///     Editor 的 Inspector 窗口只看 <see cref="Instance" />；别的会话可以挂一个
        ///     <see cref="LoggerInspectorTraceDispatcher" />，在控制台看收发（日志带连接名）。
        /// </summary>
        public void ConfigureInspector(bool enabled) => Client.ConfigureInspector(enabled);

        /// <summary>给这条连接注册 Inspector 事件分发器。</summary>
        public void AddInspectorDispatcher(IInspectorTraceDispatcher dispatcher) =>
            Client.AddInspectorDispatcher(dispatcher);

        /// <summary>移除这条连接的 Inspector 事件分发器。</summary>
        public void RemoveInspectorDispatcher(IInspectorTraceDispatcher dispatcher) =>
            Client.RemoveInspectorDispatcher(dispatcher);

        /// <summary>
        ///     配置这条连接的消息处理管道（自定义管道层，要和服务器的配置一致，见
        ///     <see cref="HeTuClientBase.SetupPipeline" />）。只能在会话不在运行时调用（从没 Connect 过、
        ///     Close 或 Faulted 之后），否则抛 <see cref="InvalidOperationException" />。
        ///     Configures this connection's message pipeline; only while not running.
        /// </summary>
        public void SetupPipeline(List<MessageProcessLayer> layers)
        {
            ThrowIfDisposed();
            if (IsRunning)
                throw new InvalidOperationException(
                    "会话在运行中，不能改消息管道。请先 Close()。" +
                    "Cannot change the pipeline while the session is running.");
            Client.SetupPipeline(layers);
        }

        // 会话在运行：已 Connect、还没 Close / Faulted
        private bool IsRunning =>
            _core != null && _core.State != HeTuSessionState.Stopped &&
            _core.State != HeTuSessionState.Faulted;

        private void ThrowIfDisposed()
        {
            if (_disposed)
                throw new ObjectDisposedException(nameof(HeTuSessionClient));
        }

        // CallSystem / Watch* 要的内核：会话不在运行（从没 Connect、已 Dispose）时同步抛 NotReady，
        // 保证没发出去；Close / Faulted 之后由内核自己抛
        private HeTuSessionClientBase RequireCore()
        {
            if (_disposed || _core == null)
                throw new HeTuNotReadyException(HeTuSessionState.Stopped);
            return _core;
        }

        private void WireFacadeEvents(HeTuSessionClientBase core)
        {
            // 给每个 core 单独装 forwarder：旧 core 被替换后会随它一起 GC 掉，
            // 不需要显式取消订阅。
            core.StateChanged += state => StateChanged?.Invoke(state);
            core.Faulted += ex => Faulted?.Invoke(ex);
        }

        /// <summary>
        ///     首次连接超时默认值。游戏客户端用 30s 一般够覆盖正常握手 + bootstrap
        ///     的时间预算；想关掉超时就传 <see cref="TimeSpan.Zero" />。
        /// </summary>
        public static readonly TimeSpan DefaultConnectTimeout =
            TimeSpan.FromSeconds(30);

        /// <summary>
        ///     首次重连延迟默认值（指数退避起点）。
        /// </summary>
        public static readonly TimeSpan DefaultReconnectDelay =
            TimeSpan.FromSeconds(1);

        /// <summary>
        ///     重连延迟上限默认值。指数退避会从
        ///     <see cref="DefaultReconnectDelay" /> 翻倍直到这个值封顶。
        /// </summary>
        public static readonly TimeSpan DefaultMaxReconnectDelay =
            TimeSpan.FromSeconds(30);

        /// <summary>
        ///     重连等待的随机抖动默认值：每次实际等待在 [1 − 0.5, 1] × 当前退避延迟里
        ///     随机取（退避 1s 时等 0.5~1s，封顶 30s 时等 15~30s）。服务器重启、网关摘掉
        ///     节点之后，同时掉线的客户端不加抖动会按同一个节奏一波一波重连，每一波都是
        ///     一次建连风暴。
        /// </summary>
        public const double DefaultReconnectJitter = 0.5;

        /// <summary>
        ///     连续重试次数上限默认值。20 次按 1/2/4/8/16/30s 退避（每次再随机缩短最多一半）
        ///     大约覆盖 4~8 分钟，足以扛过常规热重启；想让玩家挂着等长维护就显式传
        ///     <c>0</c>（不限次）。
        /// </summary>
        public const int DefaultMaxReconnectAttempts = 20;

        /// <summary>
        ///     单次请求（<see cref="CallSystem" /> / <see cref="WatchRow{T}" /> /
        ///     <see cref="WatchRange{T}" />）的无响应超时默认值。发出去后这么久还没有
        ///     任何回应，就认定物理连接已经不通（socket 看着还 Open、ping/pong 也照常，
        ///     但对端已经没人消费我们的帧了），按断线走重连——排队中的调用与订阅会在
        ///     重连 Ready 后自动重投，而不是让调用方的 await 永久挂起。
        ///     传 <see cref="TimeSpan.Zero" /> 关闭该保护。
        /// </summary>
        public static readonly TimeSpan DefaultRequestTimeout =
            TimeSpan.FromSeconds(30);

        /// <summary>
        ///     <see cref="CheckAlive" /> 的窗口默认值：一整个窗口一帧都没收到就判定连接已死。
        ///     Default probe window of CheckAlive.
        /// </summary>
        public static readonly TimeSpan DefaultCheckAliveTimeout = TimeSpan.FromSeconds(5);

        /// <summary>
        ///     启动逻辑会话：连接 <paramref name="url" />、跑 <paramref name="bootstrap" />、
        ///     恢复所有存活订阅。await 返回时
        ///     <see cref="State" /> == <see cref="HeTuSessionState.Ready" />。
        /// </summary>
        /// <param name="url">河图服务端 URL，例如 <c>ws://127.0.0.1:2466/hetu/MyGame</c>。</param>
        /// <param name="authKey">可选预共享密钥（服务端启用 <c>--authkey</c> 时必填）。</param>
        /// <param name="bootstrap">每次握手成功后的初始化委托，典型用于登录。</param>
        /// <param name="reconnectDelay">
        ///     首次重连前等待时间（指数退避起点）。<c>null</c> 用
        ///     <see cref="DefaultReconnectDelay" />（1s）。
        /// </param>
        /// <param name="maxReconnectDelay">
        ///     退避上限。<c>null</c> 用 <see cref="DefaultMaxReconnectDelay" />（30s）。
        /// </param>
        /// <param name="maxReconnectAttempts">
        ///     **仅作用于"曾经 Ready 之后的重连"**。首次 Ready 之前的任何 close /
        ///     bootstrap 异常都直接进 <see cref="HeTuSessionState.Faulted" /> 终态
        ///     （SDK 不重试，要不要重试由应用决定）。Ready 之后再断线，会按本值循环重连，
        ///     连续失败到此数才转 Faulted。给了就写进 <see cref="MaxReconnectAttempts" />；
        ///     <c>null</c>（默认）沿用它当前的值（初始 <see cref="DefaultMaxReconnectAttempts" />，20）；
        ///     ≤ 0 = post-Ready 不限次重连。
        ///     Written to MaxReconnectAttempts when given; null keeps its current value.
        /// </param>
        /// <param name="requestTimeout">
        ///     单次请求的无响应超时，见 <see cref="DefaultRequestTimeout" />（30s）。重连时每个
        ///     恢复订阅的请求也受它限制。<c>null</c> 用默认值，<see cref="TimeSpan.Zero" /> 关闭。
        ///     No-response timeout per request, also applied to each subscription restore.
        /// </param>
        /// <param name="connectTimeout">
        ///     首次 Connect 的整体超时（从 Connecting 到 Ready）。超时会自动 Close
        ///     并把 await 抛 <see cref="TimeoutException" />（InnerException 携带
        ///     最近一次 Faulted 事件的异常）。Ready 之后的每一轮重连，连接 + bootstrap 也受它限制：
        ///     到点计一次失败、照常退避重连（恢复订阅不设总时限，每个请求受 requestTimeout 限制）。
        ///     <c>null</c> 用 <see cref="DefaultConnectTimeout" />（30s）；
        ///     <see cref="TimeSpan.Zero" /> 关闭，await 等到 Ready 或 Faulted 为止。
        ///     Timeout of the first Connect; after Ready it also bounds connecting and
        ///     bootstrapping of every reconnect attempt.
        /// </param>
        /// <param name="reconnectJitter">
        ///     重连等待的随机抖动，0~1：每次实际等待在 [1 − 本值, 1] × 当前退避延迟里随机取。
        ///     <c>null</c> 用 <see cref="DefaultReconnectJitter" />（0.5）；<c>0</c> 关闭，
        ///     按退避延迟准时重连。
        /// </param>
#if UNITY_6000_0_OR_NEWER
        public Awaitable Connect(
            string url,
            string authKey = null,
            Func<HeTuClient, Awaitable> bootstrap = null,
            TimeSpan? reconnectDelay = null,
            TimeSpan? maxReconnectDelay = null,
            int? maxReconnectAttempts = null,
            TimeSpan? connectTimeout = null,
            TimeSpan? requestTimeout = null,
            double? reconnectJitter = null)
#else
        public UniTask Connect(
            string url,
            string authKey = null,
            Func<HeTuClient, UniTask> bootstrap = null,
            TimeSpan? reconnectDelay = null,
            TimeSpan? maxReconnectDelay = null,
            int? maxReconnectAttempts = null,
            TimeSpan? connectTimeout = null,
            TimeSpan? requestTimeout = null,
            double? reconnectJitter = null)
#endif
        {
            ThrowIfDisposed();
            if (IsRunning)
                throw new InvalidOperationException(
                    "HeTuSessionClient 已经在运行中。请先 Close() 再调用 Connect。");
            // 检查过"已在运行中"之后才写进属性：检查失败时属性不变
            if (maxReconnectAttempts.HasValue)
                _maxReconnectAttempts = maxReconnectAttempts.Value;

            var client = Client;
            _core = new HeTuSessionClientBase(
                () => new UnityHeTuSessionTransport(client, url, authKey),
                new UnityHeTuSessionScheduler(),
                bootstrap == null
                    ? null
                    : _ => RunBootstrapAsync(client, bootstrap),
                reconnectDelay ?? DefaultReconnectDelay,
                maxReconnectDelay ?? DefaultMaxReconnectDelay,
                _maxReconnectAttempts,
                requestTimeout ?? DefaultRequestTimeout,
                reconnectJitter ?? DefaultReconnectJitter,
                log: client.Log,
                attemptTimeout: connectTimeout ?? DefaultConnectTimeout)
            {
                QueueCallsWhileOffline = _queueCallsWhileOffline
            };
            WireFacadeEvents(_core);

            return ConnectCore(connectTimeout ?? DefaultConnectTimeout);
        }

        // 测试通过内部 ctor 注入预构建的 core，无需 url 配置；走这两个重载触发 Start。
        // 无参 = 不开 timeout，便于 fake transport 显式控制时序；TimeSpan 重载
        // 让超时跑在测试可控的时长上。
#if UNITY_6000_0_OR_NEWER
        internal Awaitable Connect() => ConnectCore(TimeSpan.Zero);

        internal Awaitable Connect(TimeSpan connectTimeout) =>
            ConnectCore(connectTimeout);

        private Awaitable ConnectCore(TimeSpan connectTimeout)
#else
        internal UniTask Connect() => ConnectCore(TimeSpan.Zero);
        internal UniTask Connect(TimeSpan connectTimeout) =>
            ConnectCore(connectTimeout);

        private UniTask ConnectCore(TimeSpan connectTimeout)
#endif
        {
            CloseOnExit();
            _core.Start();
            return FutureToAwaitable(_core.WaitForReady(connectTimeout));
        }

        /// <summary>
        ///     调用 System。离线时按 <see cref="QueueCallsWhileOffline" /> 排队或当场抛
        ///     <see cref="HeTuNotReadyException" />；会话不在运行（从没 Connect、Close / Faulted 之后、已
        ///     Dispose）时也同步抛它——报这个异常的调用保证没发出去。排着队的调用在会话进 Faulted、首次
        ///     连接超时时同样经 await 报它，InnerException 是原因；Close 时报取消。发出去之后才断线的报
        ///     <see cref="CallOutcomeUnknownException" />（可能已经生效）。
        ///     Calls a System. Throws HeTuNotReadyException synchronously when the call
        ///     is guaranteed not to be sent.
        /// </summary>
#if UNITY_6000_0_OR_NEWER
        public Awaitable<JsonObject> CallSystem(string systemName,
            params object[] args)
#else
        public UniTask<JsonObject> CallSystem(string systemName,
            params object[] args)
#endif
            => CallSystemCore(systemName, args, false);

        /// <summary>
        ///     等推送的System调用（见 <c>HeTuClient.CallSystemAwaitPush</c>）：要等这次调用引起的
        ///     订阅推送都到了才返回，返回时订阅对象已是新值，适合"按钮置灰、请求完成后按订阅数据
        ///     恢复按钮"。比 <see cref="CallSystem" /> 约多等一个推送间隔（~100ms）。已收到服务端
        ///     回应、还在等推送时断线，按成功返回（提交确定发生了，重连后订阅会恢复）。
        ///     Like CallSystem, but returns only after the subscription updates caused by
        ///     this call have arrived. About one push interval (~100 ms) slower.
        /// </summary>
#if UNITY_6000_0_OR_NEWER
        public Awaitable<JsonObject> CallSystemAwaitPush(string systemName,
            params object[] args)
#else
        public UniTask<JsonObject> CallSystemAwaitPush(string systemName,
            params object[] args)
#endif
            => CallSystemCore(systemName, args, true);

#if UNITY_6000_0_OR_NEWER
        private Awaitable<JsonObject> CallSystemCore(string systemName,
            object[] args, bool awaitPush)
#else
        private UniTask<JsonObject> CallSystemCore(string systemName,
            object[] args, bool awaitPush)
#endif
        {
            var core = RequireCore();
            var tcs = NewCompletionSource<JsonObject>();
            core.CallSystem(
                systemName,
                args,
                response => tcs.TrySetResult(response),
                ex => tcs.TrySetException(ex),
                awaitPush);
            return AwaitFrom(tcs);
        }

        /// <summary>
        ///     尽快确认连接还活着、死了就立刻重连。回前台（<c>OnApplicationPause(false)</c> /
        ///     <c>OnApplicationFocus(true)</c>）时对每个会话调一次；打开依赖这个会话的功能时对它调一次。
        ///     <list type="bullet">
        ///         <item>在线：发探活（订阅一张没权限的核心表，不需要服务端配置）。收到它的回复 →
        ///             <see cref="CheckAliveResult.Alive" />；一整个 <paramref name="timeout" />（默认
        ///             <see cref="DefaultCheckAliveTimeout" />，5 秒）窗口一帧都没收到 → 判定已死，走断线流程
        ///             （订阅挂起、重连后恢复）→ <see cref="CheckAliveResult.Connecting" />。</item>
        ///         <item>等下一次重连时：立即重连（每个退避周期最多一次，不计入重连上限）→ Connecting。</item>
        ///         <item>正在连接 / 登录 / 恢复订阅：不做事 → Connecting。不在运行 → NotRunning。</item>
        ///     </list>
        ///     两次探活至少隔 2 秒，期间的调用合并成下一次；每个结果都来自调用之后才发出的探活。探活前面
        ///     排着一个执行超过 timeout 的慢 RPC 时会误判为已死（服务端逐条处理同一连接的请求），有这类
        ///     RPC 的应用传更大的 timeout。
        ///     Confirms the connection is alive, or reconnects at once. Call it when the
        ///     app returns to the foreground or a feature needing this session opens.
        /// </summary>
#if UNITY_6000_0_OR_NEWER
        public Awaitable<CheckAliveResult> CheckAlive(TimeSpan? timeout = null)
#else
        public UniTask<CheckAliveResult> CheckAlive(TimeSpan? timeout = null)
#endif
        {
            var tcs = NewCompletionSource<CheckAliveResult>();
            if (_disposed || _core == null)
            {
                tcs.TrySetResult(CheckAliveResult.NotRunning);
                return AwaitFrom(tcs);
            }

            _core.CheckAlive(timeout ?? DefaultCheckAliveTimeout,
                result => tcs.TrySetResult(result));
            return AwaitFrom(tcs);
        }

        /// <summary>
        ///     订阅一行（见 <c>HeTuClient.WatchRow</c>），断线重连后由会话层自动恢复。
        /// </summary>
        /// <remarks>
        ///     订阅推送是尽力而为的最终一致：正常负载下约 99% 的情况能收到最新数据；
        ///     服务端 Redis 压力过大（副本复制延迟超过约 100ms）时，可能残留旧数据，
        ///     直到该行下次变更。需要强一致的判断请放在服务端 System 里。
        ///     Best-effort and eventually consistent: about 99% of the time you get
        ///     the latest data; when the server's Redis is overloaded (replica lag
        ///     above ~100 ms), stale data may remain until the row changes again.
        ///     Make strongly consistent decisions in a server System.
        /// </remarks>
        /// <param name="group">
        ///     复合索引的分组值 {分组列: 值}（单列索引、id 不给），见
        ///     <c>HeTuClient.WatchRow</c>。不合法时当场抛 <see cref="ArgumentException" />。
        ///     解析出行之后，重连按行 id 恢复。
        ///     Group values of a composite (groupby) index; see HeTuClient.WatchRow.
        /// </param>
        /// <param name="cancellationToken">
        ///     结果到达前取消：await 以取消结束，订阅等待从会话里撤回（没派发的不发、在途的回复到了就退订），
        ///     不会把句柄交给已经关掉的界面。典型传 <c>MonoBehaviour.destroyCancellationToken</c>。
        ///     Cancels the wait; a late handle is disposed. Pass destroyCancellationToken.
        /// </param>
#if UNITY_6000_0_OR_NEWER
        public Awaitable<RowSubscription<T>> WatchRow<T>(
#else
        public UniTask<RowSubscription<T>> WatchRow<T>(
#endif
            string index, object value, string componentName = null,
            IReadOnlyDictionary<string, object> group = null,
            CancellationToken cancellationToken = default)
            where T : IBaseComponent
        {
            var core = RequireCore();
            var tcs = NewCompletionSource<RowSubscription<T>>();
            if (cancellationToken.IsCancellationRequested)
            {
                tcs.TrySetCanceled();
                return AwaitFrom(tcs);
            }

            var bridge = new WatchBridge<RowSubscription<T>>(tcs, cancellationToken);
            bridge.Attach(core.WatchRow<T>(
                index,
                value,
                componentName,
                bridge.Complete,
                bridge.Fail,
                group));
            return AwaitFrom(tcs);
        }

        /// <summary>
        ///     订阅索引范围（见 <c>HeTuClient.WatchRange</c>），断线重连后由会话层自动恢复。
        /// </summary>
        /// <remarks>
        ///     订阅推送是尽力而为的最终一致：正常负载下约 99% 的情况能收到最新数据；
        ///     服务端 Redis 压力过大（副本复制延迟超过约 100ms）时，可能残留旧数据，
        ///     直到该行下次变更。需要强一致的判断请放在服务端 System 里。
        ///     Best-effort and eventually consistent: about 99% of the time you get
        ///     the latest data; when the server's Redis is overloaded (replica lag
        ///     above ~100 ms), stale data may remain until the row changes again.
        ///     Make strongly consistent decisions in a server System.
        /// </remarks>
        /// <param name="limit">
        ///     返回条数上限，1 到服务端的 MAX_RANGE_LIMIT（默认 200）。小于 1 时当场抛
        ///     <see cref="ArgumentOutOfRangeException" />、不排队；超过上限服务端以 4002
        ///     断开，会话进入终态。
        /// </param>
        /// <param name="group">
        ///     复合索引的分组值 {分组列: 值}（单列索引不给），见 <c>HeTuClient.WatchRange</c>。
        ///     不合法时当场抛 <see cref="ArgumentException" />。重连恢复带着订阅时的 group。
        ///     Group values of a composite (groupby) index; see HeTuClient.WatchRange.
        /// </param>
        /// <param name="cancellationToken">
        ///     结果到达前取消：await 以取消结束，订阅等待从会话里撤回，见 <see cref="WatchRow{T}" />。
        /// </param>
#if UNITY_6000_0_OR_NEWER
        public Awaitable<IndexSubscription<T>> WatchRange<T>(
#else
        public UniTask<IndexSubscription<T>> WatchRange<T>(
#endif
            string index, object left, object right, int limit,
            bool desc = false, bool force = true, string componentName = null,
            IReadOnlyDictionary<string, object> group = null,
            CancellationToken cancellationToken = default)
            where T : IBaseComponent
        {
            var core = RequireCore();
            var tcs = NewCompletionSource<IndexSubscription<T>>();
            if (cancellationToken.IsCancellationRequested)
            {
                tcs.TrySetCanceled();
                return AwaitFrom(tcs);
            }

            var bridge = new WatchBridge<IndexSubscription<T>>(tcs, cancellationToken);
            bridge.Attach(core.WatchRange<T>(
                index,
                left,
                right,
                limit,
                componentName,
                bridge.Complete,
                bridge.Fail,
                desc,
                force,
                group));
            return AwaitFrom(tcs);
        }

        /// <summary>
        ///     订阅整张表（见 <c>HeTuClient.WatchTable</c>）。不管表有多少行，服务端只占一个
        ///     订阅、只订一个频道；初始返回你有权限看到的全部行，之后按行推增量。返回的
        ///     <see cref="IndexSubscription{T}" /> 用法与 <see cref="WatchRange{T}" /> 完全一样。
        ///     断线重连后由会话层自动重发 table 订阅并用新快照 diff，**订阅对象保持同一实例**，
        ///     调用方不需要写任何重连补偿。重连时服务端不再给这个订阅（行数超了上限、没了权限）的话，
        ///     先把现有的行逐个推成删除，再 Dispose 句柄（<c>IsDisposed</c> 为 true）。
        ///     适合"行多、行小、很少变"的表；高频写入的表请用 <see cref="WatchRange{T}" />——
        ///     整表订阅者会收到该表**所有**写入的通知。
        /// </summary>
        /// <remarks>
        ///     订阅推送是尽力而为的最终一致：正常负载下约 99% 的情况能收到最新数据；
        ///     服务端 Redis 压力过大（副本复制延迟超过约 100ms）时，可能残留旧数据，
        ///     直到该行下次变更。需要强一致的判断请放在服务端 System 里。
        ///     Best-effort and eventually consistent: about 99% of the time you get
        ///     the latest data; when the server's Redis is overloaded (replica lag
        ///     above ~100 ms), stale data may remain until the row changes again.
        ///     Make strongly consistent decisions in a server System.
        /// </remarks>
        /// <returns>整表订阅对象；服务端组件没声明 table_sub、无权限或行数超服务端 MAX_TABLE_SUBSCRIPTION_ROWS 时为 null。</returns>
        /// <param name="cancellationToken">
        ///     结果到达前取消：await 以取消结束，订阅等待从会话里撤回，见 <see cref="WatchRow{T}" />。
        /// </param>
#if UNITY_6000_0_OR_NEWER
        public Awaitable<IndexSubscription<T>> WatchTable<T>(
#else
        public UniTask<IndexSubscription<T>> WatchTable<T>(
#endif
            string componentName = null,
            CancellationToken cancellationToken = default)
            where T : IBaseComponent
        {
            var core = RequireCore();
            var tcs = NewCompletionSource<IndexSubscription<T>>();
            if (cancellationToken.IsCancellationRequested)
            {
                tcs.TrySetCanceled();
                return AwaitFrom(tcs);
            }

            var bridge = new WatchBridge<IndexSubscription<T>>(tcs, cancellationToken);
            bridge.Attach(core.WatchTable<T>(
                componentName,
                bridge.Complete,
                bridge.Fail));
            return AwaitFrom(tcs);
        }

        // Watch* 的取消：结果到达前令牌取消 → await 以取消结束，并从内核里撤回这个等待方（没派发的
        // 不发，在途的回复到了就退订）。注册回调时 useSynchronizationContext：令牌在别的线程上取消
        // （CancelAfter 等）时回调回到主线程；它会晚一帧，所以结果到达时还要再看一次令牌，已取消就
        // 当场 Dispose 句柄，不交给已经关掉的界面
        private sealed class WatchBridge<TSub> where TSub : BaseSubscription
        {
#if UNITY_6000_0_OR_NEWER
            private readonly AwaitableCompletionSource<TSub> _tcs;
#else
            private readonly UniTaskCompletionSource<TSub> _tcs;
#endif
            private readonly CancellationToken _token;
            private CancellationTokenRegistration _cancelRegistration;
            private IDisposable _waiter;
            private bool _done;

#if UNITY_6000_0_OR_NEWER
            public WatchBridge(AwaitableCompletionSource<TSub> tcs, CancellationToken token)
#else
            public WatchBridge(UniTaskCompletionSource<TSub> tcs, CancellationToken token)
#endif
            {
                _tcs = tcs;
                _token = token;
            }

            // 内核的撤回句柄（Watch* 的返回值）：拿到它之后才注册取消
            public void Attach(IDisposable waiter)
            {
                _waiter = waiter;
                if (_done || !_token.CanBeCanceled)
                    return;
                _cancelRegistration = _token.Register(OnCanceled, true);
            }

            public void Complete(TSub sub)
            {
                if (_done)
                {
                    sub?.Dispose();
                    return;
                }

                _done = true;
                _cancelRegistration.Dispose();
                if (_token.IsCancellationRequested || !_tcs.TrySetResult(sub))
                {
                    sub?.Dispose();
                    _tcs.TrySetCanceled();
                }
            }

            public void Fail(Exception ex)
            {
                if (_done)
                    return;
                _done = true;
                _cancelRegistration.Dispose();
                _tcs.TrySetException(ex);
            }

            private void OnCanceled()
            {
                if (_done)
                    return;
                _done = true;
                _waiter?.Dispose();
                _tcs.TrySetCanceled();
            }
        }

        /// <summary>
        ///     替换"下次重连"用的 bootstrap。典型场景:启动时
        ///     <see cref="Connect" /> 不传 bootstrap(匿名连接),用户成功登录后
        ///     再调用本方法装上"重连时自动重登"逻辑——SDK 在 Ready 之后断线会
        ///     自动重连,届时跑这里设置的委托。<paramref name="bootstrap" /> 传
        ///     <c>null</c> 表示清空(例如用户退登)。
        ///     <para>
        ///         必须先 <see cref="Connect" /> 过一次,否则抛
        ///         <see cref="InvalidOperationException" />。
        ///     </para>
        /// </summary>
#if UNITY_6000_0_OR_NEWER
        public void SetBootstrap(Func<HeTuClient, Awaitable> bootstrap)
#else
        public void SetBootstrap(Func<HeTuClient, UniTask> bootstrap)
#endif
        {
            ThrowIfDisposed();
            if (_core == null)
                throw new InvalidOperationException(
                    "HeTuSessionClient 尚未 Connect, 不能 SetBootstrap。");

            if (bootstrap == null)
            {
                _core.SetBootstrap(null);
                return;
            }

            var client = Client;
            _core.SetBootstrap(_ => RunBootstrapAsync(client, bootstrap));
        }

        /// <summary>
        ///     关闭当前会话，取消所有进行中的调用与订阅。Close 后再次调用 Connect
        ///     会建立全新的会话（<see cref="SetBootstrap" /> 装上的 bootstrap 不保留，要在 Connect 里重新传；
        ///     <see cref="MaxReconnectAttempts" />、<see cref="QueueCallsWhileOffline" /> 保留）。
        /// </summary>
        public void Close() => _core?.Close();

        /// <summary>
        ///     <see cref="Instance" />：等价于 <see cref="Close" />，单件还能接着用。
        ///     new 出来的会话：先 Close，再释放自己的连接，之后不能再用（Connect 抛
        ///     <see cref="ObjectDisposedException" />，调用和订阅抛 <see cref="HeTuNotReadyException" />，
        ///     CheckAlive 返回 NotRunning）。
        ///     Instance: same as Close. A session created with new also releases its own
        ///     connection and cannot be used afterwards.
        /// </summary>
        public void Dispose()
        {
            if (_ownedClient == null)
            {
                _exitRegistration.Dispose();
                _core?.Dispose();
                return;
            }

            if (_disposed)
                return;
            _disposed = true;
            _exitRegistration.Dispose();
            _core?.Dispose();
            _ownedClient.Dispose();
        }

#if UNITY_6000_0_OR_NEWER
        private static Future RunBootstrapAsync(
            HeTuClient client,
            Func<HeTuClient, Awaitable> bootstrap)
        {
            var p = new Promise();
            _ = BridgeBootstrap(client, bootstrap, p);
            return p.Future;
        }

        private static async Awaitable BridgeBootstrap(
            HeTuClient client,
            Func<HeTuClient, Awaitable> bootstrap,
            Promise p)
        {
            try
            {
                await bootstrap(client);
                p.TryComplete();
            }
            catch (Exception ex)
            {
                client.Log.Error("Bootstrap code throw a error, connection closed: " + ex);
                p.TryFail(ex);
            }
        }
#else
        private static Future RunBootstrapAsync(
            HeTuClient client,
            Func<HeTuClient, UniTask> bootstrap)
        {
            var p = new Promise();
            BridgeBootstrap(client, bootstrap, p).Forget();
            return p.Future;
        }

        private static async UniTaskVoid BridgeBootstrap(
            HeTuClient client,
            Func<HeTuClient, UniTask> bootstrap,
            Promise p)
        {
            try
            {
                await bootstrap(client);
                p.TryComplete();
            }
            catch (Exception ex)
            {
                client.Log.Error("Bootstrap code throw a error, connection closed: " + ex);
                p.TryFail(ex);
            }
        }
#endif

        // Future → awaitable 单点桥接：已完成的 Future 直接构造已结算的 TCS；
        // 未完成的 Future 用 Then/Catch 把结果搬运过去。把 Connect 那一堆 TCS+三个
        // event handler+timeout 的拼装收成"一行 await"。
#if UNITY_6000_0_OR_NEWER
        private static Awaitable FutureToAwaitable(Future f)
        {
            var tcs = new AwaitableCompletionSource();
            f.Then(() => tcs.TrySetResult())
                .Catch(ex => tcs.TrySetException(ex));
            return tcs.Awaitable;
        }
#else
        private static UniTask FutureToAwaitable(Future f)
        {
            var tcs = new UniTaskCompletionSource();
            f.Then(() => tcs.TrySetResult())
             .Catch(ex => tcs.TrySetException(ex));
            return tcs.Task;
        }
#endif
    }

    internal sealed class UnityHeTuSessionTransport : IHeTuSessionTransport
    {
        private readonly string _authKey;
        private readonly HeTuClient _client;
        private readonly string _url;

        public UnityHeTuSessionTransport(
            HeTuClient client,
            string url,
            string authKey)
        {
            _client = client;
            _url = url;
            _authKey = authKey;
            _client.OnConnected += HandleConnected;
            _client.OnClosed += HandleClosed;
        }

        // 用 IsConnectionAlive(底层 socket 真实 ReadyState)而非缓存的
        // IsConnected：后者在断线事件没派发时会 stale,会让会话误判连接还活着。
        public bool IsConnected => _client.IsConnectionAlive;

        public long ReceivedFrames => _client.ReceivedFrames;

        public bool Probe(Action<bool> onReplied) => _client.TrySendProbe(onReplied);

        public event Action Connected;
        public event Action<int, string> Closed;

        public void Connect()
        {
#if UNITY_6000_0_OR_NEWER
            _ = ConnectAsync();
#else
            ConnectAsync().Forget();
#endif
        }

        public void Close() => _client.Close();

        public bool CallSystem(string systemName, object[] args,
            Action<JsonObject, CallOutcome, string> onResponse,
            bool awaitPush = false,
            Action<JsonObject> onAnswered = null) =>
            _client.TrySendCallSystem(systemName, args, onResponse, awaitPush, onAnswered);

        public void WatchRow<T>(
            string index,
            object value,
            Action<ManagedRowCore<T>, bool, Exception> onResponse,
            string componentName = null,
            ManagedRowCore<T> reusable = null,
            System.Diagnostics.StackTrace creationTrace = null,
            IReadOnlyDictionary<string, object> group = null)
            where T : IBaseComponent =>
            _client.WatchRowCoreSync(index, value, onResponse, componentName, reusable,
                creationTrace, group);

        public void WatchRange<T>(
            string index,
            object left,
            object right,
            int limit,
            Action<ManagedIndexCore<T>, bool, Exception> onResponse,
            bool desc = false,
            bool force = true,
            string componentName = null,
            ManagedIndexCore<T> reusable = null,
            System.Diagnostics.StackTrace creationTrace = null,
            IReadOnlyDictionary<string, object> group = null)
            where T : IBaseComponent =>
            _client.WatchRangeCoreSync(index, left, right, limit, onResponse,
                desc, force, componentName, reusable, creationTrace, group);

        public void WatchTable<T>(
            Action<ManagedIndexCore<T>, bool, Exception> onResponse,
            string componentName = null,
            ManagedIndexCore<T> reusable = null,
            System.Diagnostics.StackTrace creationTrace = null)
            where T : IBaseComponent =>
            _client.WatchTableCoreSync(onResponse, componentName, reusable,
                creationTrace);

        public void Dispose()
        {
            _client.OnConnected -= HandleConnected;
            _client.OnClosed -= HandleClosed;
        }

        private void HandleConnected() => Connected?.Invoke();

        // LastCloseCode 在 OnClosed 触发前已设好
        private void HandleClosed(string reason) =>
            Closed?.Invoke(_client.LastCloseCode, reason);

#if UNITY_6000_0_OR_NEWER
        private async Awaitable ConnectAsync()
#else
        private async UniTask ConnectAsync()
#endif
        {
            try
            {
                await _client.Connect(_url, _authKey);
            }
            catch (Exception ex)
            {
                Closed?.Invoke(HeTuCloseCode.Abnormal, ex.Message);
            }
        }
    }

    internal sealed class UnityHeTuSessionScheduler : IHeTuSessionScheduler
    {
        public IDisposable Schedule(TimeSpan delay, Action action) =>
            UnitySessionTimers.Queue.Schedule(delay, action);
    }

    // 所有会话共用一个计时队列，由一个逐帧驱动推进：每帧推进 min(unscaledDeltaTime, 1 秒)，不受
    // timeScale 影响；应用在后台时主循环不跑、不计时。队列空了驱动就停，下次有计时器登记再启动。
    // 退出 Play（exitCancellationToken）时撤掉所有计时器：Editor 关了 Domain Reload 时这个静态
    // 队列会跨 Play 留下，上一次 Play 的计时器不能在下一次里触发
    [NoAutoStaticsCleanup]
    internal static class UnitySessionTimers
    {
        internal static readonly FrameTimerQueue Queue = new();
        private static bool s_running;

        static UnitySessionTimers() => Queue.Scheduled += EnsureRunning;

        private static void EnsureRunning()
        {
            if (s_running)
                return;
            s_running = true;
#if UNITY_6000_0_OR_NEWER
            _ = Drive();
#else
            Drive().Forget();
#endif
        }

#if UNITY_6000_0_OR_NEWER
        private static async Awaitable Drive()
#else
        private static async UniTaskVoid Drive()
#endif
        {
            var exit = Application.exitCancellationToken;
            try
            {
                while (Queue.HasEntries)
                {
#if UNITY_6000_0_OR_NEWER
                    await Awaitable.NextFrameAsync(exit);
#else
                    await UniTask.NextFrame(exit);
#endif
                    Queue.Advance(Time.unscaledDeltaTime);
                }
            }
            catch (OperationCanceledException)
            {
                Queue.Clear();
            }
            finally
            {
                s_running = false;
            }
        }
    }
}
