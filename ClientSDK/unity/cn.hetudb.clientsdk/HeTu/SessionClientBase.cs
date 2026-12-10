// <copyright>
// Copyright 2026, Heerozh. All rights reserved.
// </copyright>
// <summary>河图客户端SDK的通用逻辑会话层</summary>


using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using Unity.Scripting.LifecycleManagement;

namespace HeTu
{
    /// <summary>
    ///     逻辑会话状态。
    /// </summary>
    public enum HeTuSessionState
    {
        Stopped,
        Connecting,
        Bootstrapping,
        RestoringSubscriptions,
        Ready,
        Reconnecting,
        Faulted
    }

    /// <summary>
    ///     <c>CheckAlive</c> 的结果。Result of CheckAlive.
    /// </summary>
    public enum CheckAliveResult
    {
        /// <summary>探活收到了回复：连接还活着。The probe was answered.</summary>
        Alive,

        /// <summary>
        ///     会话正在（重新）连接：探活判定连接已死、已开始重连，或者本来就在连接 / 重连中。
        ///     The session is (re)connecting.
        /// </summary>
        Connecting,

        /// <summary>
        ///     会话不在运行：从没 Connect 过、Close / Faulted 之后、已 Dispose。
        ///     The session is not running.
        /// </summary>
        NotRunning
    }

    /// <summary>
    ///     调用已发送，但在收到响应前连接丢失，结果无法判定。
    /// </summary>
    public sealed class CallOutcomeUnknownException : Exception
    {
        public CallOutcomeUnknownException(string systemName) :
            base($"System call '{systemName}' was sent, but the connection closed before a response was received.")
        {
        }
    }

    /// <summary>
    ///     被顶号：同一账号在别处登录，服务端断开了本连接（close 码
    ///     <see cref="HeTuCloseCode.Kicked" />）。会话不会自动重连——重连会重新登录，把对方
    ///     顶掉——而是直接进入 <see cref="HeTuSessionState.Faulted" /> 终态；应用在
    ///     Faulted 事件或 Connect 的 await 里收到它时，提示玩家"账号已在别处登录"。
    ///     Kicked: the account logged in elsewhere. The session does not reconnect (that
    ///     would kick the other side) and enters Faulted; tell the player.
    /// </summary>
    public sealed class HeTuKickedException : Exception
    {
        public HeTuKickedException() :
            base("Kicked by server: this account has logged in elsewhere.")
        {
        }
    }

    /// <summary>
    ///     连接被服务器以终态 close 码断开（4000-4999 段，被顶号除外，见
    ///     <see cref="HeTuCloseCode.IsTerminal" />）。目前是
    ///     <see cref="HeTuCloseCode.Rejected" />：
    ///     客户端越界（调了服务器上不存在的 System、无权限、报文非法、超出频率上限等），常见于
    ///     客户端比服务器新。重连后再发同样的请求只会再被断开，所以会话不会自动重连，直接进入
    ///     <see cref="HeTuSessionState.Faulted" /> 终态；应用可提示玩家"版本不匹配，请更新"。
    ///     服务器不回具体原因，看服务器日志。
    ///     The server closed the connection with a terminal close code (4000-4999,
    ///     other than kicked), currently <see cref="HeTuCloseCode.Rejected" />: the
    ///     client broke the protocol, e.g. called a System the server does not have
    ///     yet. The session does not reconnect and enters Faulted.
    /// </summary>
    public sealed class HeTuConnectionRejectedException : Exception
    {
        public HeTuConnectionRejectedException(int code, string reason) :
            base($"Connection rejected by server (close code {code}: {reason ?? ""}). " +
                 "See the server log for the reason.")
        {
            Code = code;
            Reason = reason;
        }

        /// <summary>服务器发的 close 码。The close code sent by the server.</summary>
        public int Code { get; }

        /// <summary>服务器发的 close 原因（固定短语，不含细节）。The close reason.</summary>
        public string Reason { get; }
    }

    /// <summary>
    ///     请求没有发出去：会话不在运行（从没 Connect 过、Close / Faulted 之后、已 Dispose），或者
    ///     <c>QueueCallsWhileOffline</c> 为 false 时会话离线（连接中 / 重连中）。报这个异常的请求
    ///     <b>保证没有发出去</b>，界面可以放心提示"没发出去"。反过来不成立：发出去之后才断线的调用报
    ///     <see cref="CallOutcomeUnknownException" />。
    ///     排着队、还没发出去的调用在会话进 Faulted、首次连接超时、这一轮重连失败时也报它，
    ///     <see cref="Exception.InnerException" /> 是那次失败的原因；用户自己 Close 时报取消。
    ///     The request was not sent: the session is not running, or it is offline while
    ///     QueueCallsWhileOffline is false. A request that fails with this exception was
    ///     guaranteed not to be sent. Queued calls that never went out also fail with it when
    ///     the session faults, the first connect times out, or a reconnect attempt fails;
    ///     InnerException then carries the cause.
    /// </summary>
    public sealed class HeTuNotReadyException : InvalidOperationException
    {
        public HeTuNotReadyException(HeTuSessionState state) : this(state, null)
        {
        }

        public HeTuNotReadyException(HeTuSessionState state, Exception innerException) :
            base($"会话没有连上（{state}），请求没有发出去。" +
                 $"The session is not connected ({state}); the request was not sent.",
                innerException)
        {
            State = state;
        }

        /// <summary>
        ///     报错时会话的状态：从没 Connect 过、Close、Dispose 之后都是 Stopped。
        ///     Session state when the request was refused.
        /// </summary>
        public HeTuSessionState State { get; }
    }

    /// <summary>
    ///     内部信号：一次 watch 派发被底层取消（连接在飞行中断开，或派发那一刻
    ///     物理层已不可用）。不会外泄给调用方，只用来把"取消"和"失败"区分开。
    /// </summary>
    [NoAutoStaticsCleanup]
    internal sealed class WatchDispatchCanceledException : Exception
    {
        internal static readonly WatchDispatchCanceledException Instance = new();

        private WatchDispatchCanceledException() : base(
            "Watch dispatch was canceled by the transport.")
        {
        }
    }

    internal interface IHeTuSessionTransport : IDisposable
    {
        event Action Connected;

        // (close 码, 原因)，close 码见 HeTuCloseCode
        event Action<int, string> Closed;

        bool IsConnected { get; }

        // 收到的帧数，只增不减（见 HeTuClientBase.ReceivedFrames）
        long ReceivedFrames { get; }

        void Connect();
        void Close();

        // 发探活（见 HeTuClientBase.TrySendProbe）。false = 没发出去；onReplied(true) = 收到回复，
        // onReplied(false) = 连接断了、回调被取消
        bool Probe(Action<bool> onReplied);

        // awaitPush：等推送的调用（rpcs）；onAnswered：它收到 rsp、还在等 sync 时通知一次。
        // 见 HeTuClientBase.CallSystemSync。返回 false = 没发出去（底层已经不是 Connected），这时
        // 不回调；参数没法序列化时在编码阶段直接抛出（也没发出去）
        bool CallSystem(
            string systemName,
            object[] args,
            Action<JsonObject, CallOutcome, string> onResponse,
            bool awaitPush = false,
            Action<JsonObject> onAnswered = null);

        // 订阅按共享核心收发（见 HeTuClientBase.WatchRowCoreSync）：回调拿到的核心可能已有
        // 别的句柄，句柄由会话发给各调用方。reusable：重连恢复时把回复绑回原核心。
        // group：复合索引的分组值，会话入口已用 HeTuClientBase.CopyGroup 检查、拷贝过
        void WatchRow<T>(
            string index,
            object value,
            Action<ManagedRowCore<T>, bool, Exception> onResponse,
            string componentName = null,
            ManagedRowCore<T> reusable = null,
            StackTrace creationTrace = null,
            IReadOnlyDictionary<string, object> group = null)
            where T : IBaseComponent;

        void WatchRange<T>(
            string index,
            object left,
            object right,
            int limit,
            Action<ManagedIndexCore<T>, bool, Exception> onResponse,
            bool desc = false,
            bool force = true,
            string componentName = null,
            ManagedIndexCore<T> reusable = null,
            StackTrace creationTrace = null,
            IReadOnlyDictionary<string, object> group = null)
            where T : IBaseComponent;

        void WatchTable<T>(
            Action<ManagedIndexCore<T>, bool, Exception> onResponse,
            string componentName = null,
            ManagedIndexCore<T> reusable = null,
            StackTrace creationTrace = null)
            where T : IBaseComponent;
    }

    internal interface IHeTuSessionScheduler
    {
        IDisposable Schedule(TimeSpan delay, Action action);
    }

    internal delegate Future HeTuSessionBootstrap(IHeTuSessionTransport transport);

    /// <summary>
    ///     不依赖任何 awaitable 类型的逻辑会话核心。
    /// </summary>
    internal sealed class HeTuSessionClientBase : IDisposable
    {
        // 允许运行时换 bootstrap（典型场景：先匿名 Connect，登录后再装上重连用的
        // 登录逻辑）。RunBootstrap 每轮读一次 _bootstrap，所以 set 只影响下一轮。
        private HeTuSessionBootstrap _bootstrap;
        private readonly HashSet<PendingCall> _inFlightCalls = new();
        private readonly LinkedList<PendingCall> _pendingCalls = new();
        // FlushPendingCalls 正在发队列：期间新来的调用排到队尾，不重入
        private bool _flushingCalls;
        private readonly Dictionary<string, PendingWatch> _pendingWatchesByKey = new();
        private readonly List<PendingWatch> _pendingWatches = new();
        private readonly TimeSpan _reconnectDelay;
        private readonly TimeSpan _maxReconnectDelay;
        private readonly double _reconnectJitter;
        private readonly Func<double> _random;

        // 所属连接的日志作用域（用户回调抛异常时记日志用）
        private readonly LogScope _log;
        private int _maxReconnectAttempts;
        private bool _queueCallsWhileOffline = true;
        private readonly TimeSpan _requestTimeout;

        // Ready 之后每一轮 Connecting + Bootstrapping 的时限；Zero = 不限（纯逻辑单测的默认）
        private readonly TimeSpan _attemptTimeout;

        // 当前这一轮：代次号、是否正在进行、它的时限计时器、它的 bootstrap 取消令牌
        private int _attemptGeneration;
        private bool _attemptActive;
        private IDisposable _attemptTimer;
        private CancellationTokenSource _bootstrapCts;

        // CheckAlive 在 Reconnecting 时的立即重连：每个退避周期最多一次（由计时器发起的那一轮开始时
        // 清零）；这样发起的一轮失败了不计入重连上限、也不翻倍退避
        private bool _immediateRetryUsed;
        private bool _currentAttemptIsImmediate;

        // 探活：在途的一次、等着发的下一次（在途或间隔之内到来的调用合并进去），两次之间的间隔
        private ProbeRound _probe;
        private ProbeRound _nextProbe;
        private bool _probeCooldown;
        private IDisposable _probeCooldownTimer;

        // 两次探活之间至少隔这么久（按调度器的计时）：每帧都调也只是每 2 秒一个探活，在服务端的
        // 收包频率上限之内（超限会被 4002 断开、会话直接 Faulted）
        internal static readonly TimeSpan ProbeMinInterval = TimeSpan.FromSeconds(2);

        // 探活总时长上限：requestTimeout 为 0 时用它
        private static readonly TimeSpan ProbeFallbackCap = TimeSpan.FromSeconds(30);
        private readonly IHeTuSessionScheduler _scheduler;
        // sub_id → 共享核心。同一订阅的多个调用方各拿一个句柄，核心只有一份、只恢复一次
        private readonly Dictionary<string, ManagedSubscriptionCore> _subscriptions =
            new();
        private readonly Func<IHeTuSessionTransport> _transportFactory;

        private Promise _activeStepPromise;
        private bool _closed;
        private int _consecutiveFailures;
        private TimeSpan _currentReconnectDelay;
        private bool _handlingConnectionLoss;

        // 失败处理途中（HandleSessionFailure 从头到尾，以及 FailSoon 排到下一拍的那段）：会话按离线处理
        private bool _inFailure;

        // FailSoon 排到下一拍的那次失败处理；别的路径先处理了失败就清掉它，下一拍什么也不做
        private object _deferredFailure;
        private bool _hasBeenReady;
        private Exception _lastFault;
        private IDisposable _scheduledReconnect;
        private IHeTuSessionTransport _transport;
        private bool _transportClosedItself;

        public HeTuSessionClientBase(
            Func<IHeTuSessionTransport> transportFactory,
            IHeTuSessionScheduler scheduler,
            HeTuSessionBootstrap bootstrap = null,
            TimeSpan? reconnectDelay = null,
            TimeSpan? maxReconnectDelay = null,
            int maxReconnectAttempts = 0,
            TimeSpan? requestTimeout = null,
            double reconnectJitter = 0,
            Func<double> random = null,
            LogScope log = null,
            TimeSpan? attemptTimeout = null)
        {
            if (reconnectJitter < 0 || reconnectJitter > 1)
                throw new ArgumentOutOfRangeException(
                    nameof(reconnectJitter), reconnectJitter, "必须在 [0, 1] 之间");
            _log = log ?? LogScope.Default;
            _transportFactory = transportFactory;
            _scheduler = scheduler;
            _bootstrap = bootstrap;
            _reconnectDelay = reconnectDelay ?? TimeSpan.FromSeconds(1);
            // 未指定 max 时退化为固定延迟（不做指数退避），保持调用方旧行为。
            _maxReconnectDelay = maxReconnectDelay ?? _reconnectDelay;
            // 每次重连实际等待的时间在 [1 - jitter, 1] × 当前退避延迟里随机取：同时掉线的客户端
            // （服务器重启、网关摘掉节点）不加抖动的话会按同一个节奏一波一波重连，每一波都是一次
            // 建连风暴。0 = 不抖动（旧行为，也是纯逻辑单测的默认）；Unity 门面默认 0.5。
            // random 返回 [0, 1)，测试可以注入；默认每个实例一个随机种子
            _reconnectJitter = reconnectJitter;
            _random = random ?? new Random(Guid.NewGuid().GetHashCode()).NextDouble;
            // 0 = 无限重试（旧行为）；正数 = 连续失败到此数即进入 Faulted 终态。
            _maxReconnectAttempts = maxReconnectAttempts;
            // 单次请求（CallSystem / Watch）派发后多久没有任何回应就判定物理层不通。
            // Zero = 不启用（旧行为，也是纯逻辑单测的默认）；Unity 门面默认 30s。
            _requestTimeout = requestTimeout ?? TimeSpan.Zero;
            _attemptTimeout = attemptTimeout ?? TimeSpan.Zero;
            _currentReconnectDelay = _reconnectDelay;
            // 自订阅以追踪最近一次 Faulted 异常——WaitForReady / 后续重构都依赖
            // _lastFault 在 SetState(Faulted) 之前已被赋值。委托在构造时第一个挂上，
            // 所以一定排在用户后挂的 Faulted handler 前面，事件触发顺序对齐。
            Faulted += ex => _lastFault = ex;
        }

        public HeTuSessionState State { get; private set; } =
            HeTuSessionState.Stopped;

        /// <summary>
        ///     底层物理连接当前是否真的存活——区别于 <see cref="State" />：
        ///     <see cref="State" /> 只是逻辑会话最后一次已知状态，断线事件若没送达
        ///     （典型如 Editor 关掉 Domain Reload 后停 Play，OnClose 卡在未派发的事件
        ///     队列里），它会 stale 在 <see cref="HeTuSessionState.Ready" />。本属性
        ///     透过 transport 读底层 socket 的真实存活状态，可用来判断"现有连接是否
        ///     还能直接复用"——例如重进 Play / 热重载后决定复用还是重连。
        /// </summary>
        public bool IsConnectionAlive =>
            State == HeTuSessionState.Ready &&
            _transport != null && _transport.IsConnected;

        /// <summary>
        ///     本 core 是否曾经达到过 <see cref="HeTuSessionState.Ready" />；
        ///     用来区分 "首次连接没成功" 和 "进游戏后断线"——前者不重试，后者才重试。
        /// </summary>
        internal bool HasBeenReady => _hasBeenReady;

        /// <summary>
        ///     Ready 之后连续失败多少次就进 Faulted；≤ 0 = 不限。随时可改，下一次失败时按新值判断；
        ///     改它不清零 <see cref="ConsecutiveFailures" />。
        /// </summary>
        public int MaxReconnectAttempts
        {
            get => _maxReconnectAttempts;
            set => _maxReconnectAttempts = value;
        }

        /// <summary>Ready 之后的连续失败次数（断线那一次也算），Ready 时清零。</summary>
        public int ConsecutiveFailures => _consecutiveFailures;

        /// <summary>
        ///     当前这一轮 bootstrap 的取消令牌：这一轮被放弃（超时、断线、Close、Faulted）时取消。
        ///     bootstrap 开头取一次（它在这一轮开始时同步调用，开头取到的一定是本轮的），跨会话等待之后
        ///     先检查它：被放弃那一轮的 bootstrap 不会自己停下，醒来后发的请求会落到当前这条连接上。
        ///     不在 bootstrap 里时是 <see cref="CancellationToken.None" />。
        /// </summary>
        public CancellationToken BootstrapCancellation =>
            _bootstrapCts?.Token ?? CancellationToken.None;

        /// <summary>
        ///     离线（连接中 / 重连中 / 失败处理途中）时调用是排队（true，默认）还是当场抛
        ///     <see cref="HeTuNotReadyException" />（false）。Bootstrapping / RestoringSubscriptions
        ///     时连接已经通了、马上 Ready，照样排队；那一轮失败时，false 下这些调用报 NotReady。
        ///     改成 false 时如果正离线，队列里的调用当场报 NotReady。订阅不受影响，始终排队。
        /// </summary>
        public bool QueueCallsWhileOffline
        {
            get => _queueCallsWhileOffline;
            set
            {
                _queueCallsWhileOffline = value;
                if (!value && !_closed && IsOfflineForCalls)
                    FailQueuedCallsNotReady();
            }
        }

        // 离线：没有连接、或者正在拆。Bootstrapping / RestoringSubscriptions 不算（连接已通）；
        // 还没 Start 的 Stopped 也不算（Start 之后才连，照旧排队）
        private bool IsOfflineForCalls =>
            _inFailure || State is HeTuSessionState.Connecting or HeTuSessionState.Reconnecting;

        // 报给 HeTuNotReadyException 的状态：失败处理途中状态还没切过去，按 Reconnecting 报
        private HeTuSessionState ReportedState =>
            _inFailure && !_closed ? HeTuSessionState.Reconnecting : State;

        // 队列里的调用都没发出去：逐个报 NotReady，cause（这一轮失败的原因）放 InnerException
        private void FailQueuedCallsNotReady(Exception cause = null)
        {
            while (_pendingCalls.Count > 0)
                SafeInvokeUserCallback<Exception>(
                    TakeFirstPendingCall().OnFailed,
                    new HeTuNotReadyException(ReportedState, cause));
        }

        public event Action Ready;
        public event Action<HeTuSessionState> StateChanged;
        public event Action<Exception> Faulted;

        public void Start()
        {
            if (_closed || State != HeTuSessionState.Stopped)
                return;

            RunSessionLifecycle();
        }

        public void Close()
        {
            if (_closed)
                return;

            _closed = true;
            _scheduledReconnect?.Dispose();
            _scheduledReconnect = null;
            _attemptActive = false;
            DisposeAttemptTimer();

            // 显式声明为 Exception，避免 SafeInvokeUserCallback<T>(Action<T>, T)
            // 在 Action<Exception> + OperationCanceledException 组合下的类型推断歧义。
            Exception canceled = new OperationCanceledException("Session closed.");
            while (_pendingCalls.Count > 0)
                SafeInvokeUserCallback(
                    TakeFirstPendingCall().OnFailed, canceled);

            // 已收到回复、还在等推送的调用在进 Stopped 之后按成功完成（同 MarkConnectionLost）
            var answered = new List<PendingCall>();
            foreach (var pending in _inFlightCalls.ToArray())
            {
                pending.DisarmTimeout();
                if (pending.Answered)
                {
                    answered.Add(pending);
                    continue;
                }

                SafeInvokeUserCallback(pending.OnFailed, canceled);
            }

            _inFlightCalls.Clear();

            foreach (var pending in _pendingWatches.ToArray())
            {
                RemovePendingWatch(pending);
                pending.DisarmTimeout();
                pending.Fail(canceled);
            }

            foreach (var subscription in _subscriptions.Values.ToArray())
                SafeInvokeUserCallback(subscription.Close);

            _subscriptions.Clear();
            CleanupTransport(closeTransport: true);
            SetState(HeTuSessionState.Stopped);
            CancelBootstrap();
            StopProbes();
            CompleteAnswered(answered);
        }

        public void Dispose() => Close();

        /// <summary>
        ///     替换下一轮 <c>RunBootstrap</c> 使用的 bootstrap 委托。当前已经
        ///     在跑的 lifecycle 不会被打断,<see cref="StateChanged"/> 也不会被
        ///     触发——只影响 <em>下一次</em>(reconnect / 首次 Start)的 bootstrap
        ///     阶段。<paramref name="bootstrap"/> 传 <c>null</c> 等于清空,
        ///     下次重连将跳过 bootstrap 阶段。
        /// </summary>
        public void SetBootstrap(HeTuSessionBootstrap bootstrap)
        {
            _bootstrap = bootstrap;
        }

        /// <summary>
        ///     返回一个在 Session 进入 <see cref="HeTuSessionState.Ready" /> 后完成
        ///     的 Future。失败语义：
        ///     <list type="bullet">
        ///         <item>已被 <see cref="Close" /> → <see cref="ObjectDisposedException" />；</item>
        ///         <item>已进入 Faulted → 携带最近一次 Faulted 事件的异常；</item>
        ///         <item>等待过程中 Stopped → <see cref="OperationCanceledException" />；</item>
        ///         <item>等待过程中 Faulted → 同样携带 fault；</item>
        ///         <item>超时 → 主动 <see cref="Close" /> 并返回 <see cref="TimeoutException" />，
        ///             InnerException 携带最近一次 fault。</item>
        ///     </list>
        ///     timeout=<see cref="TimeSpan.Zero" /> 表示不开超时（一直等到 Ready
        ///     或显式 Close）。timeout 只在"首次 Ready 之前"有效：
        ///     <see cref="HasBeenReady" /> 之后 timer 命中会被忽略。
        /// </summary>
        public Future WaitForReady(TimeSpan timeout)
        {
            // Faulted 在内部会同时置 _closed=true，先判 Faulted 才能拿到真异常；
            // 否则 ObjectDisposed 会盖掉 fault。
            if (State == HeTuSessionState.Ready)
                return Future.Completed;
            if (State == HeTuSessionState.Faulted)
                return Future.Failed(_lastFault ?? new InvalidOperationException(
                    "Session faulted: reconnect attempts exhausted."));
            if (_closed)
                return Future.Failed(new ObjectDisposedException(
                    nameof(HeTuSessionClientBase)));

            var p = new Promise();
            Action onReady = null;
            Action<HeTuSessionState> onState = null;
            IDisposable timer = null;

            void Unwire()
            {
                if (onReady != null) Ready -= onReady;
                if (onState != null) StateChanged -= onState;
                timer?.Dispose();
            }

            onReady = () =>
            {
                Unwire();
                p.TryComplete();
            };
            onState = st =>
            {
                if (st == HeTuSessionState.Faulted)
                {
                    Unwire();
                    p.TryFail(_lastFault ?? new InvalidOperationException(
                        "Session faulted: reconnect attempts exhausted."));
                }
                else if (st == HeTuSessionState.Stopped)
                {
                    Unwire();
                    p.TryFail(new OperationCanceledException("Session closed."));
                }
            };

            Ready += onReady;
            StateChanged += onState;

            if (timeout > TimeSpan.Zero)
            {
                timer = _scheduler.Schedule(timeout, () =>
                {
                    // 曾经 Ready：connect 早就成功返回了，后续状态变化跟
                    // connectTimeout 无关——不能让一个 30s 的初始超时误关游戏中的会话。
                    if (HasBeenReady) return;
                    // 先把 onState 摘掉再 Close：否则 Close 触发的 Stopped 会被 onState
                    // 抢成 OperationCanceled，覆盖掉真正的 TimeoutException。
                    Unwire();
                    var msg = _lastFault != null
                        ? $"Connect timed out after {timeout.TotalSeconds:F0}s: "
                          + $"{_lastFault.Message}"
                        : $"Connect timed out after {timeout.TotalSeconds:F0}s.";
                    var timedOut = new TimeoutException(msg, _lastFault);
                    // 是 SDK 自己 Close 的，不是用户取消：排着队、没发出去的调用报 NotReady（原因是超时）
                    FailQueuedCallsNotReady(timedOut);
                    Close();
                    p.TryFail(timedOut);
                });
            }

            return p.Future;
        }

        /// <summary>
        ///     尽快确认连接还活着、死了就立刻重连。回前台、打开依赖这个会话的功能时调。
        ///     <list type="bullet">
        ///         <item>在线：发探活（订阅一张没权限的表，见 HeTuClientBase.TrySendProbe）。只认它自己的
        ///             回复：收到 → Alive。一整个 <paramref name="timeout" /> 窗口一帧都没收到 → 判定已死、
        ///             走断线流程（订阅挂起、重连后恢复）→ Connecting；窗口里收到了别的帧就再给一个窗口，
        ///             总时长不超过 requestTimeout。</item>
        ///         <item>Reconnecting：立即开始一轮重连（每个退避周期最多一次，不计入重连上限）→ Connecting。</item>
        ///         <item>正在连接 / 登录 / 恢复订阅、失败处理途中：不做事 → Connecting。</item>
        ///         <item>不在运行：→ NotRunning。</item>
        ///     </list>
        ///     每次的结果都来自这次调用之后才发出的探活；两次探活至少隔 2 秒，期间到来的调用合并成下一次，
        ///     合并时 timeout 取最大的。
        /// </summary>
        public void CheckAlive(TimeSpan timeout, Action<CheckAliveResult> onResult)
        {
            if (timeout <= TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(timeout), timeout,
                    "CheckAlive 的 timeout 必须大于 0");

            if (_closed || State == HeTuSessionState.Stopped)
            {
                SafeInvokeUserCallback(onResult, CheckAliveResult.NotRunning);
                return;
            }

            if (State == HeTuSessionState.Reconnecting && !_attemptActive)
            {
                TriggerImmediateRetry();
                SafeInvokeUserCallback(onResult, CheckAliveResult.Connecting);
                return;
            }

            if (!IsOnline)
            {
                SafeInvokeUserCallback(onResult, CheckAliveResult.Connecting);
                return;
            }

            (_nextProbe ??= new ProbeRound()).AddWaiter(onResult, timeout);
            TryStartProbe();
        }

        // Reconnecting 时立即重连：不在调用方的栈上跑（取消退避计时器，经调度器 0 延迟重排），
        // 在 StateChanged 回调里调也安全。每个退避周期最多一次
        private void TriggerImmediateRetry()
        {
            if (_immediateRetryUsed)
                return;
            _immediateRetryUsed = true;
            _scheduledReconnect?.Dispose();
            _scheduledReconnect = _scheduler.Schedule(TimeSpan.Zero,
                () => RunSessionLifecycle(immediate: true));
        }

        private void TryStartProbe()
        {
            if (_probe != null || _probeCooldown || _nextProbe == null)
                return;

            var round = _nextProbe;
            _nextProbe = null;
            if (!IsOnline)
            {
                FinishProbeWaiters(round,
                    _closed ? CheckAliveResult.NotRunning : CheckAliveResult.Connecting);
                return;
            }

            _probe = round;
            // socket 已不是 Open：不用等，直接判死
            if (!_transport.IsConnected)
            {
                ProbeDead(round);
                return;
            }

            round.Baseline = _transport.ReceivedFrames;
            bool sent;
            try
            {
                sent = _transport.Probe(replied => OnProbeReply(round, replied));
            }
            catch (Exception ex)
            {
                _log.Error($"sending the liveness probe threw: {ex}");
                sent = false;
            }

            if (!sent)
            {
                ProbeDead(round);
                return;
            }

            if (!round.Done)
                ArmProbeWindow(round);
        }

        private void ArmProbeWindow(ProbeRound round) =>
            round.Timer = _scheduler.Schedule(round.Timeout, () => OnProbeWindow(round));

        // 一个窗口到点：这期间收到过别的帧（积压的推送、排在前面的回复），连接是活的、探活回复只是
        // 晚到，再给一个窗口；一帧都没收到就判死。积压的旧帧（断线之前收到、回前台才派发）只在开头
        // 那一两帧里到，最多多给一个窗口
        private void OnProbeWindow(ProbeRound round)
        {
            if (round.Done || round != _probe)
                return;

            round.Elapsed += round.Timeout;
            var cap = _requestTimeout > TimeSpan.Zero ? _requestTimeout : ProbeFallbackCap;
            var frames = _transport?.ReceivedFrames ?? round.Baseline;
            if (frames != round.Baseline && round.Elapsed < cap)
            {
                round.Baseline = frames;
                ArmProbeWindow(round);
                return;
            }

            ProbeDead(round);
        }

        private void OnProbeReply(ProbeRound round, bool replied)
        {
            // 被取消（连接断了）：断线流程会结算等待方
            if (round.Done || !replied)
                return;
            FinishProbe(round, CheckAliveResult.Alive);
        }

        // 判定已死：先标成失败处理中、下一拍走断线流程（同请求超时），再结算等待方
        private void ProbeDead(ProbeRound round)
        {
            FailSoon(new TimeoutException(
                "No reply to the liveness probe; the connection is considered dead."));
            FinishProbe(round, CheckAliveResult.Connecting);
        }

        private void FinishProbe(ProbeRound round, CheckAliveResult result)
        {
            if (round.Done)
                return;
            if (_probe == round)
                _probe = null;
            // 间隔：下一次探活至少隔 ProbeMinInterval，期间到来的调用合并进 _nextProbe
            _probeCooldown = true;
            _probeCooldownTimer?.Dispose();
            _probeCooldownTimer = _scheduler.Schedule(ProbeMinInterval, () =>
            {
                _probeCooldown = false;
                _probeCooldownTimer = null;
                TryStartProbe();
            });
            FinishProbeWaiters(round, result);
        }

        private void FinishProbeWaiters(ProbeRound round, CheckAliveResult result)
        {
            round.Done = true;
            round.Timer?.Dispose();
            round.Timer = null;
            foreach (var waiter in round.Waiters)
                SafeInvokeUserCallback(waiter, result);
            round.Waiters.Clear();
        }

        // 会话结束（Close、Faulted）：探活等待方报 NotRunning，间隔计时器也撤掉
        private void StopProbes()
        {
            _probeCooldownTimer?.Dispose();
            _probeCooldownTimer = null;
            _probeCooldown = false;
            AbortProbes(CheckAliveResult.NotRunning);
        }

        // 会话离开在线（断线、Close、Faulted）：在途和等着发的探活都立即结算，不会挂起
        private void AbortProbes(CheckAliveResult result)
        {
            var probe = _probe;
            var next = _nextProbe;
            _probe = null;
            _nextProbe = null;
            if (probe is { Done: false })
                FinishProbeWaiters(probe, result);
            if (next != null)
                FinishProbeWaiters(next, result);
        }

        private sealed class ProbeRound
        {
            public List<Action<CheckAliveResult>> Waiters { get; } = new();
            public TimeSpan Timeout { get; private set; }
            public long Baseline { get; set; }
            public TimeSpan Elapsed { get; set; }
            public IDisposable Timer { get; set; }
            public bool Done { get; set; }

            public void AddWaiter(Action<CheckAliveResult> waiter, TimeSpan timeout)
            {
                Waiters.Add(waiter);
                if (timeout > Timeout)
                    Timeout = timeout;
            }
        }

        public void CallSystem(
            string systemName,
            object[] args,
            Action<JsonObject> onCompleted,
            Action<Exception> onFailed,
            bool awaitPush = false)
        {
            ThrowIfClosed();
            var pending = new PendingCall(systemName, args, onCompleted, onFailed,
                awaitPush);
            if (IsOnline && _pendingCalls.Count > 0)
            {
                // 还有排着队的调用（刚进 Ready、队列还没发完，比如在 StateChanged(Ready) 回调里调用）：
                // 排到队尾，不能插到它们前面。没在发的话当场按顺序发完
                _pendingCalls.AddLast(pending);
                FlushPendingCalls();
                return;
            }

            if (IsOnline)
            {
                if (DispatchCall(pending) != DispatchResult.NotSent)
                    return;

                // 会话是 Ready，底层却已经发不出去（关闭事件还没送到）：这个调用没发出去。
                // 先处理它，再在下一拍走断线流程
                if (!_queueCallsWhileOffline)
                {
                    FailSoon(TransportGoneFault());
                    throw new HeTuNotReadyException(ReportedState);
                }

                _pendingCalls.AddFirst(pending);
                FailSoon(TransportGoneFault());
                return;
            }

            if (!_queueCallsWhileOffline && IsOfflineForCalls)
                throw new HeTuNotReadyException(ReportedState);

            _pendingCalls.AddLast(pending);
        }

        // group：复合索引的分组值（见 HeTuClientBase.WatchRowSync）。一进来就检查、拷贝，排队的
        // 闭包和发出的请求都用这份，调用方事后改字典不影响。行订阅解析出行之后按 id 恢复，不带 group
        public IDisposable WatchRow<T>(
            string index,
            object value,
            string componentName,
            Action<RowSubscription<T>> onCompleted,
            Action<Exception> onFailed,
            IReadOnlyDictionary<string, object> group = null)
            where T : IBaseComponent
        {
            ThrowIfClosed();
            var groupCopy = HeTuClientBase.CopyGroup(index, group);
            componentName ??= typeof(T).Name;
            var creationTrace = HeTuClientBase.CaptureCreationTrace();
            var knownSubId = index == HeTuClientBase.IndexId
                ? HeTuClientBase.MakeSubId(
                    componentName, HeTuClientBase.IndexId, value, null, 1, false)
                : null;

            if (knownSubId != null &&
                TryGetSubscription<ManagedRowCore<T>>(knownSubId, out var existing))
            {
                onCompleted(existing.CreateHandle(creationTrace));
                return NoWaiterRegistration.Instance;
            }

            if (knownSubId != null &&
                _pendingWatchesByKey.TryGetValue(knownSubId, out var pending))
            {
                if (pending is PendingWatch<RowSubscription<T>> typed)
                {
                    return new WaiterRegistration(this, typed,
                        typed.AddWaiter(onCompleted, onFailed, creationTrace));
                }

                throw new InvalidCastException(
                    $"Subscription '{knownSubId}' already exists with type {pending.DataType}.");
            }

            var watch = new PendingWatch<RowSubscription<T>>(
                this,
                knownSubId,
                typeof(T),
                (tx, promise) => tx.WatchRow<T>(
                    index,
                    value,
                    (core, canceled, ex) =>
                    {
                        if (canceled)
                        {
                            promise.TryFail(WatchDispatchCanceledException.Instance);
                            return;
                        }

                        if (ex != null) promise.TryFail(ex);
                        else promise.TryComplete(core);
                    },
                    componentName,
                    creationTrace: creationTrace,
                    group: groupCopy),
                onCompleted,
                onFailed,
                creationTrace);
            var registration = new WaiterRegistration(this, watch, watch.FirstWaiter);
            AddPendingWatch(watch);
            DispatchPendingIfReady(watch);
            return registration;
        }

        // group：复合索引的分组值（见 HeTuClientBase.WatchRangeSync）。一进来就检查、拷贝，排队
        // 的闭包、查重键和重连恢复都用这份。带 group 的查重键和服务端 sub_id 永远对不上，下面按
        // sub_id 的快路径查不到，落到 transport，由客户端的别名表认出已有的订阅（不发请求）
        public IDisposable WatchRange<T>(
            string index,
            object left,
            object right,
            int limit,
            string componentName,
            Action<IndexSubscription<T>> onCompleted,
            Action<Exception> onFailed,
            bool desc = false,
            bool force = true,
            IReadOnlyDictionary<string, object> group = null)
            where T : IBaseComponent
        {
            ThrowIfClosed();
            HeTuClientBase.CheckLimit(limit);
            var groupCopy = HeTuClientBase.CopyGroup(index, group);
            componentName ??= typeof(T).Name;
            var creationTrace = HeTuClientBase.CaptureCreationTrace();
            var subId = HeTuClientBase.MakeSubId(
                componentName, index, left, right, limit, desc, groupCopy);

            if (TryGetSubscription<ManagedIndexCore<T>>(subId, out var existing))
            {
                onCompleted(existing.CreateHandle(creationTrace));
                return NoWaiterRegistration.Instance;
            }

            if (_pendingWatchesByKey.TryGetValue(subId, out var pending))
            {
                if (pending is PendingWatch<IndexSubscription<T>> typed)
                {
                    return new WaiterRegistration(this, typed,
                        typed.AddWaiter(onCompleted, onFailed, creationTrace));
                }

                throw new InvalidCastException(
                    $"Subscription '{subId}' already exists with type {pending.DataType}.");
            }

            var watch = new PendingWatch<IndexSubscription<T>>(
                this,
                subId,
                typeof(T),
                (tx, promise) => tx.WatchRange<T>(
                    index,
                    left,
                    right,
                    limit,
                    (core, canceled, ex) =>
                    {
                        if (canceled)
                        {
                            promise.TryFail(WatchDispatchCanceledException.Instance);
                            return;
                        }

                        if (ex != null) promise.TryFail(ex);
                        else promise.TryComplete(core);
                    },
                    desc,
                    force,
                    componentName,
                    creationTrace: creationTrace,
                    group: groupCopy),
                onCompleted,
                onFailed,
                creationTrace);
            var registration = new WaiterRegistration(this, watch, watch.FirstWaiter);
            AddPendingWatch(watch);
            DispatchPendingIfReady(watch);
            return registration;
        }

        /// <summary>
        ///     订阅整张表（见 HeTuClientBase.WatchTableSync）。断线重连后会自动重发 table
        ///     订阅并用新快照做 diff，订阅对象保持同一个实例。
        /// </summary>
        public IDisposable WatchTable<T>(
            string componentName,
            Action<IndexSubscription<T>> onCompleted,
            Action<Exception> onFailed)
            where T : IBaseComponent
        {
            ThrowIfClosed();
            componentName ??= typeof(T).Name;
            var creationTrace = HeTuClientBase.CaptureCreationTrace();
            var subId = HeTuClientBase.MakeTableSubId(componentName);

            if (TryGetSubscription<ManagedIndexCore<T>>(subId, out var existing))
            {
                onCompleted(existing.CreateHandle(creationTrace));
                return NoWaiterRegistration.Instance;
            }

            if (_pendingWatchesByKey.TryGetValue(subId, out var pending))
            {
                if (pending is PendingWatch<IndexSubscription<T>> typed)
                {
                    return new WaiterRegistration(this, typed,
                        typed.AddWaiter(onCompleted, onFailed, creationTrace));
                }

                throw new InvalidCastException(
                    $"Subscription '{subId}' already exists with type {pending.DataType}.");
            }

            var watch = new PendingWatch<IndexSubscription<T>>(
                this,
                subId,
                typeof(T),
                (tx, promise) => tx.WatchTable<T>(
                    (core, canceled, ex) =>
                    {
                        if (canceled)
                        {
                            promise.TryFail(WatchDispatchCanceledException.Instance);
                            return;
                        }

                        if (ex != null) promise.TryFail(ex);
                        else promise.TryComplete(core);
                    },
                    componentName,
                    creationTrace: creationTrace),
                onCompleted,
                onFailed,
                creationTrace);
            var registration = new WaiterRegistration(this, watch, watch.FirstWaiter);
            AddPendingWatch(watch);
            DispatchPendingIfReady(watch);
            return registration;
        }

        // ---------- 状态机：单条 Future 链 ----------
        // Start → ConnectTransport → RunBootstrap → RestoreAllSubscriptions → MarkReady
        //                                                                    ↘ Catch(HandleSessionFailure)
        // 每一步把自己的 Promise 注册为 _activeStepPromise；OnTransportClosed
        // 通过它把"在飞那一步"失败掉，让失败统一从 .Catch 一处出口走。
        // MarkReady 之后 _activeStepPromise 设回 null，断线走 HandleSessionFailure
        // 直连路径。
        // 同一时刻最多一轮：每一轮一个代次号，各轮的计时器到点先核对代次，不是本轮就什么也不做
        private void RunSessionLifecycle(bool immediate = false)
        {
            if (_closed || _attemptActive) return;
            _attemptActive = true;
            // CheckAlive 发起的立即重连不计入上限、失败也不翻倍退避；由计时器发起的一轮开始时，
            // 新的退避周期又允许一次立即重连
            _currentAttemptIsImmediate = immediate;
            if (!immediate)
                _immediateRetryUsed = false;
            var generation = ++_attemptGeneration;
            ArmAttemptTimer(generation);
            ConnectTransport()
                .Then(RunBootstrap)
                .Then(() => RestoreAllSubscriptions(generation))
                .Then(MarkReady)
                .Catch(HandleSessionFailure);
        }

        // Ready 过之后的每一轮：Connecting + Bootstrapping 受 _attemptTimeout 限制（门面传
        // connectTimeout）。首次连接由门面的 WaitForReady 管（到点 Close 并抛 TimeoutException），
        // 这里不挂：同一个时长的两个计时器，先到点的会让首次连接进 Faulted
        private void ArmAttemptTimer(int generation)
        {
            DisposeAttemptTimer();
            if (!_hasBeenReady || _attemptTimeout <= TimeSpan.Zero)
                return;
            _attemptTimer = _scheduler.Schedule(_attemptTimeout, () =>
            {
                if (generation != _attemptGeneration || !_attemptActive || _closed)
                    return;
                if (State is not (HeTuSessionState.Connecting
                    or HeTuSessionState.Bootstrapping))
                    return;
                // 超时按临时失败处理（见 IsTransientBootstrapFault）：计一次失败，照常退避
                _activeStepPromise?.TryFail(new TimeoutException(
                    "Reconnect attempt did not finish connecting and bootstrapping within " +
                    $"{_attemptTimeout.TotalSeconds:F0}s."));
            });
        }

        private void DisposeAttemptTimer()
        {
            _attemptTimer?.Dispose();
            _attemptTimer = null;
        }

        private Future ConnectTransport()
        {
            if (_closed) return Future.Failed(
                new ObjectDisposedException(nameof(HeTuSessionClientBase)));

            CleanupTransport(closeTransport: false);
            _transport = _transportFactory();
            _transportClosedItself = false;
            var p = new Promise();
            _activeStepPromise = p;
            _transport.Connected += () => p.TryComplete();
            _transport.Closed += OnTransportClosed;
            SetState(HeTuSessionState.Connecting);
            _transport.Connect();
            return p.Future;
        }

        private Future RunBootstrap()
        {
            if (_closed) return Future.Completed;
            SetState(HeTuSessionState.Bootstrapping);
            if (_bootstrap == null)
            {
                _activeStepPromise = null;
                return Future.Completed;
            }

            var p = new Promise();
            _activeStepPromise = p;
            // 每一轮一个新令牌：bootstrap 在这里同步开始，它开头取到的 BootstrapCancellation 一定是本轮的
            var cts = new CancellationTokenSource();
            _bootstrapCts = cts;
            Future bootstrapFuture;
            try
            {
                bootstrapFuture = _bootstrap(_transport);
            }
            catch (Exception ex)
            {
                p.TryFail(ex);
                return p.Future;
            }

            if (bootstrapFuture == null)
            {
                ReleaseBootstrapToken(cts);
                p.TryComplete();
                return p.Future;
            }

            bootstrapFuture
                .Then(() =>
                {
                    ReleaseBootstrapToken(cts);
                    p.TryComplete();
                })
                .Catch(ex => p.TryFail(ex));
            return p.Future;
        }

        private Future RestoreAllSubscriptions(int generation)
        {
            if (_closed) return Future.Completed;
            // 恢复订阅不设总时限（一个接一个发，订阅多、延迟高时总时长本来就可能超过 30 秒），每个
            // 恢复请求各自受 requestTimeout 限制，见 RestoreOne
            DisposeAttemptTimer();
            SetState(HeTuSessionState.RestoringSubscriptions);

            var p = new Promise();
            _activeStepPromise = p;
            // 若 transport.Restore 的回调同步触发，按订阅数线性涨栈在递归实现里会
            // StackOverflow。fold 成 Future 链后 continuation 在堆里而非栈里串联，
            // 栈深恒定。
            var subs = _subscriptions.Values.ToArray();
            var head = Future.Completed;
            foreach (var sub in subs)
                head = head.Then(() => RestoreOne(sub, generation));
            head
                .Then(() => p.TryComplete())
                .Catch(ex => p.TryFail(ex));
            return p.Future;
        }

        private Future RestoreOne(ManagedSubscriptionCore subscription, int generation)
        {
            if (_closed) return Future.Completed;
            if (subscription.IsClosed) return Future.Completed;
            // socket 已不是 Open：这一步直接失败。恢复请求收到 canceled 会被吞掉（见
            // ManagedRowCore.Restore），不先看的话关了 requestTimeout 时恢复链会永远卡住
            if (_transport == null || !_transport.IsConnected)
                return Future.Failed(TransportGoneFault());

            var p = new Promise();
            IDisposable timer = null;
            if (_requestTimeout > TimeSpan.Zero)
            {
                timer = _scheduler.Schedule(_requestTimeout, () =>
                {
                    if (generation != _attemptGeneration)
                        return;
                    p.TryFail(new TimeoutException(
                        $"No response for restoring {subscription.SubId} within " +
                        $"{_requestTimeout.TotalSeconds:F0}s."));
                });
            }

            ((IRestorableSubscription)subscription).Restore(
                _transport,
                isActive =>
                {
                    timer?.Dispose();
                    // 订阅已经不成立（行被删了、服务端回了 null）：删除已经照常推过，关闭核心，句柄
                    // 随之 Dispose（IsDisposed 为 true）。只注销不关闭的话，句柄会一直 stale，Close
                    // 和 Faulted 也不会 Dispose 它。核心还是 stale，关闭时不会去退服务端订阅
                    if (!isActive)
                        SafeInvokeUserCallback(subscription.Close);
                    p.TryComplete();
                },
                ex =>
                {
                    timer?.Dispose();
                    p.TryFail(ex);
                });
            return p.Future;
        }

        private Future MarkReady()
        {
            if (_closed) return Future.Completed;
            // 清掉 _activeStepPromise——之后再来的 Closed 事件就走 HandleSessionFailure
            // 直连路径，不再尝试失败一个已完成的 step。
            _activeStepPromise = null;
            _attemptActive = false;
            _currentAttemptIsImmediate = false;
            DisposeAttemptTimer();
            BecomeReady();
            return Future.Completed;
        }

        private void OnTransportClosed(int code, string reason)
        {
            if (_closed) return;

            _transportClosedItself = true;
            Exception fault;
            if (code == HeTuCloseCode.Kicked)
                fault = new HeTuKickedException();
            else if (HeTuCloseCode.IsTerminal(code))
                fault = new HeTuConnectionRejectedException(code, reason);
            else
                fault = new InvalidOperationException(
                    $"Connection closed: {reason ?? "(unknown)"}");

            // 链在飞：把当前 step 失败掉，由 .Catch(HandleSessionFailure) 统一处理。
            if (_activeStepPromise != null && _activeStepPromise.TryFail(fault))
                return;

            // 没有活动 step（已 Ready）：直走 HandleSessionFailure。
            HandleSessionFailure(fault);
        }

        private void BecomeReady()
        {
            _scheduledReconnect?.Dispose();
            _scheduledReconnect = null;
            // 成功 Ready 之后重置退避和失败计数器：下一次断线从初始延迟重新开始，
            // maxReconnectAttempts 也按 "本次会话期内连续失败" 重新计数。
            _currentReconnectDelay = _reconnectDelay;
            _consecutiveFailures = 0;
            _immediateRetryUsed = false;
            // 标记 "本 core 至少 Ready 过一次"——之后的 close / restore 失败才走 reconnect。
            _hasBeenReady = true;
            SetState(HeTuSessionState.Ready);
            // 先把排队请求派发完再触发 Ready，避免用户在 Ready 回调里新发的
            // CallSystem/WatchRow 抢在排队请求之前破坏 FIFO 顺序。
            FlushPendingCalls();
            DispatchPendingWatches();
            // 派发途中触发了失败处理（底层当场回绝，物理层其实已断）时会话已经不在线：不能再触发
            // Ready，否则 await Connect() 会在会话已经不是 Ready 时正常返回
            if (!IsOnline)
                return;
            SafeInvokeUserCallback(Ready);
        }

        private void FlushPendingCalls()
        {
            // 发送途中又进来（本地回调里发的调用）：排在队尾，由外层这一轮按顺序发
            if (_flushingCalls)
                return;
            _flushingCalls = true;
            try
            {
                FlushPendingCallsCore();
            }
            finally
            {
                _flushingCalls = false;
            }
        }

        private void FlushPendingCallsCore()
        {
            while (_pendingCalls.Count > 0 && IsOnline)
            {
                var pending = TakeFirstPendingCall();
                if (DispatchCall(pending) != DispatchResult.NotSent)
                    continue;

                // 没发出去：放回队首（不排队时报 NotReady，它确实没发出去），下一拍走断线流程。
                // 先处理调用再进失败处理：反过来的话，用户在 Faulted 回调里 Close() 清空队列之后
                // 才放回去的调用就没人结算了
                if (_queueCallsWhileOffline)
                    _pendingCalls.AddFirst(pending);
                else
                    SafeInvokeUserCallback<Exception>(pending.OnFailed,
                        new HeTuNotReadyException(HeTuSessionState.Reconnecting));
                FailSoon(TransportGoneFault());
                return;
            }
        }

        private PendingCall TakeFirstPendingCall()
        {
            var pending = _pendingCalls.First.Value;
            _pendingCalls.RemoveFirst();
            return pending;
        }

        private enum DispatchResult
        {
            // 发出去了（可能已经回调）
            Sent,

            // 没发出去：socket 已不是 Open，或底层已不是 Connected（调用方决定放回队列还是报 NotReady）
            NotSent,

            // 编码阶段就抛了，已经以该异常结算
            Failed
        }

        private DispatchResult DispatchCall(PendingCall pending)
        {
            // socket 已经不是 Open、关闭事件还没送到时，底层会静默丢帧：一定没发出去的调用要等
            // 30 秒才报"结果未知"。先看 socket 的真实状态
            if (!_transport.IsConnected)
                return DispatchResult.NotSent;

            _inFlightCalls.Add(pending);
            bool sent;
            try
            {
                sent = _transport.CallSystem(
                    pending.SystemName,
                    pending.Args,
                    (response, outcome, code) =>
                    {
                        if (!_inFlightCalls.Remove(pending))
                            return;
                        pending.DisarmTimeout();

                        switch (outcome)
                        {
                            case CallOutcome.Canceled:
                                // 没发出去的已经由返回值报告了：这里的取消是发出去之后底层被关
                                // （有人直接关了 client）。可能已经生效，报结果未知，并走断线流程
                                FailSoon(TransportGoneFault());
                                pending.OnFailed(
                                    new CallOutcomeUnknownException(pending.SystemName));
                                break;
                            case CallOutcome.Rejected:
                                pending.OnFailed(
                                    new HeTuCallRejectedException(pending.SystemName,
                                        code));
                                break;
                            case CallOutcome.Failed:
                                pending.OnFailed(
                                    new HeTuCallFailedException(pending.SystemName, code));
                                break;
                            default:
                                pending.OnCompleted(response);
                                break;
                        }
                    },
                    pending.AwaitPush,
                    pending.AwaitPush ? pending.MarkAnswered : null);
            }
            catch (Exception ex)
            {
                // 编码阶段就抛了（参数没法序列化等），什么都没发出去：只让这一个调用失败，不登记、
                // 不挂超时（挂了的话 30 秒后会把健康的连接当成不通拆掉）
                _inFlightCalls.Remove(pending);
                SafeInvokeUserCallback(pending.OnFailed, ex);
                return DispatchResult.Failed;
            }

            if (!sent)
            {
                _inFlightCalls.Remove(pending);
                return DispatchResult.NotSent;
            }

            // 发出去了、还没回（测试替身可能当场回调）才挂请求超时
            if (_inFlightCalls.Contains(pending))
                pending.ArmTimeout(ScheduleRequestTimeout("call " + pending.SystemName));
            return DispatchResult.Sent;
        }

        private void DispatchPendingWatches()
        {
            foreach (var pending in _pendingWatches.ToArray())
                DispatchPendingIfReady(pending);
        }

        private void DispatchPendingIfReady(PendingWatch pending)
        {
            if (!IsOnline || pending.IsInFlight)
                return;

            // 等待方都撤回了（比如在途时撤回、随后断线又被标成可重投）：不再派发
            if (pending.WaiterCount == 0)
            {
                RemovePendingWatch(pending);
                return;
            }

            // socket 已不是 Open：订阅留在队列里，下一拍走断线流程，重连后再派发
            if (!_transport.IsConnected)
            {
                FailSoon(TransportGoneFault());
                return;
            }

            pending.Dispatch(this, _transport);
        }

        private static Exception TransportGoneFault() =>
            new InvalidOperationException(
                "The connection is gone but its close event has not arrived yet.");

        // 判定连接已死，但不在调用方的栈上处理：调用方可能是用户代码（CallSystem、Faulted 回调
        // 里），当场处理会重入失败流程、重复计数。先把会话标成失败处理中（此后的调用按离线处理），
        // 下一拍再走断线流程；在那之前连接自己关了的话，那条路径会先处理，这里就什么也不做
        private void FailSoon(Exception fault)
        {
            if (_closed || _inFailure)
                return;

            _inFailure = true;
            var token = new object();
            _deferredFailure = token;
            _scheduler.Schedule(TimeSpan.Zero, () =>
            {
                if (_deferredFailure != token)
                    return;
                _deferredFailure = null;
                _inFailure = false;
                HandleSessionFailure(fault);
            });
        }

        // 会话在线：Ready、transport 还在、不在失败处理途中。只有在线时才派发调用和订阅；
        // 失败处理途中（_inFailure）到来的调用排队等重连，不发进正在被拆掉的连接
        private bool IsOnline =>
            !_closed && !_inFailure && State == HeTuSessionState.Ready &&
            _transport != null;

        // 统一失败入口。来源：(a) 链的 .Catch；(b) OnTransportClosed 在 Ready 后
        // 直走的路径。两者都已经把 fault 准备好。closeTransport 由
        // _transportClosedItself 决定——对端自己关了就不用再发 Close 帧，
        // 否则 bootstrap/restore 抛出时 socket 还活着，必须主动关掉。
        private void HandleSessionFailure(Exception fault)
        {
            if (_closed) return;

            // 整个失败处理期间都算离线：用户在 Faulted 回调、在途调用的结算回调里发的调用排队，
            // 订阅不派发，迟到的超时 / 回绝不再重入这里。FailSoon 排到下一拍的那次就不用了
            _deferredFailure = null;
            _inFailure = true;
            _attemptActive = false;
            // CheckAlive 发起的立即重连失败了：不计入重连上限、不翻倍退避
            var immediateAttempt = _currentAttemptIsImmediate;
            _currentAttemptIsImmediate = false;
            DisposeAttemptTimer();
            _activeStepPromise = null;
            var closeTransport = !_transportClosedItself;
            _transportClosedItself = false;
            var lost = MarkConnectionLost(closeTransport);
            try
            {
                SafeInvokeUserCallback(Faulted, fault);
                if (_closed) return;
                // 被顶号：账号在别处登录了。重连会重跑 bootstrap（登录）把对方顶掉，两边互踢，
                // 所以不重连，直接进 Faulted 终态，由应用提示玩家。请求被拒（客户端越界，比如调了
                // 服务器上还没有的 System）同理：重连后再调一样被断开，周期性掉线
                if (fault is HeTuKickedException or HeTuConnectionRejectedException)
                {
                    EnterFaulted(fault);
                    return;
                }
                // 首次 Ready 前的失败 = 凭据/配置/URL 错，重同样一份没意义。
                if (!_hasBeenReady)
                {
                    EnterFaulted(fault);
                    return;
                }
                // Ready 之后:bootstrap 阶段由应用层主动抛出(socket 仍存活,
                // closeTransport==true)的非取消异常 = 票据/登录被永久拒绝(如 STALE_TICKET),
                // 重连重跑同样的 bootstrap 只会得到同样结果 → 直接进 Faulted 终态,不浪费
                // maxReconnectAttempts 次无谓重试。真正的连接掉线(含 bootstrap 期间掉线,
                // 经 OnTransportClosed 置 _transportClosedItself=true)仍按退避重连;
                // OperationCanceledException(取消,如退出/切场景)不当作永久拒绝。
                if (State == HeTuSessionState.Bootstrapping
                    && closeTransport
                    && !IsTransientBootstrapFault(fault))
                {
                    EnterFaulted(fault);
                    return;
                }
                if (!immediateAttempt && ExhaustedRetries())
                {
                    EnterFaulted(fault);
                    return;
                }
                ScheduleReconnect(advanceBackoff: !immediateAttempt);
            }
            finally
            {
                _inFailure = false;
                // 不排队时，这一轮 Bootstrapping / RestoringSubscriptions 期间排进去的调用没发出去
                if (!_queueCallsWhileOffline && !_closed)
                    FailQueuedCallsNotReady(fault);
                // 在途调用的结算放在会话切到 Reconnecting / Faulted 之后：续体里接着发的调用
                // 排队等重连，而不是发进被拆到一半的连接（或被它当场回绝）
                DeliverConnectionLoss(lost);
                CancelBootstrap();
                AbortProbes(_closed ? CheckAliveResult.NotRunning : CheckAliveResult.Connecting);
            }
        }

        // bootstrap 在 socket 还活着时抛出的异常里，这些是暂时的：照常退避重连。bootstrap 可能
        // 依赖另一个会话（比如先从主连接拿票据），那边的连接问题是暂时的；内置 @rate_limit 守卫的
        // 限流也是暂时的。其余（应用自己的异常、服务端回的 err、别的 rej）当成票据或登录被永久拒绝，
        // 直接 Faulted。应用想让 SDK 重试就抛 OperationCanceledException
        private static bool IsTransientBootstrapFault(Exception fault) =>
            fault is OperationCanceledException or TimeoutException or HeTuNotReadyException
                or CallOutcomeUnknownException
            || fault is HeTuCallRejectedException { Code: "RATE_LIMITED" };

        // bootstrap 成功跑完：令牌不再属于"在进行的那一轮"，放掉、不取消（之后断线不该取消一个已经
        // 成功的 bootstrap 的令牌）
        private void ReleaseBootstrapToken(CancellationTokenSource cts)
        {
            if (_bootstrapCts == cts)
                _bootstrapCts = null;
        }

        // 这一轮被放弃了（失败、Close、Faulted）：取消它的 bootstrap 令牌。用户在令牌上注册的回调
        // 抛异常只记日志
        private void CancelBootstrap()
        {
            var cts = _bootstrapCts;
            _bootstrapCts = null;
            if (cts == null)
                return;
            try
            {
                cts.Cancel();
            }
            catch (Exception ex)
            {
                _log.Error($"BootstrapCancellation callback threw: {ex}");
            }
        }

        // 断线时在途调用的结算：没收到回复的报结果未知，已收到回复、还在等推送的按成功完成
        private void DeliverConnectionLoss(LostCalls lost)
        {
            foreach (var pending in lost.Unknown)
                SafeInvokeUserCallback<Exception>(
                    pending.OnFailed,
                    new CallOutcomeUnknownException(pending.SystemName));
            CompleteAnswered(lost.Answered);
        }

        private void CompleteAnswered(List<PendingCall> answered)
        {
            foreach (var pending in answered)
                SafeInvokeUserCallback(pending.OnCompleted, pending.AnsweredResponse);
        }

        // 物理层与会话状态失配：会话自认为 Ready，但底层要么当场回绝了派发
        // （canceled，典型是 Editor 关掉 Domain Reload 后停 Play，OnClose 没派发、
        // State stale 在 Ready，WatchRangeSync 的 EnsureConnected 当场回绝），要么
        // 收下了请求却永远不给回应（服务端那条连接的接收协程悄悄结束：TCP 仍
        // ESTABLISHED、协议层 ping/pong 照常、客户端 socket 还是 Open，发出去的帧
        // 却再没人消费）。两种情况都不会有任何事件把会话推向下一次 Ready —— 主动
        // 走一次断线失败流程去重连，pending 的调用/订阅会在重连 Ready 后自动重投；
        // 否则调用方的 await 永久挂起，而且两端一行错误日志都没有。
        private void OnTransportUnresponsive(Exception fault)
        {
            if (_handlingConnectionLoss || !IsOnline)
                return;

            HandleSessionFailure(fault);
        }

        // 请求级超时定时器；_requestTimeout 为 Zero 时返回 null（不启用）。
        private IDisposable ScheduleRequestTimeout(string what)
        {
            if (_requestTimeout <= TimeSpan.Zero)
                return null;

            return _scheduler.Schedule(
                _requestTimeout,
                () => OnTransportUnresponsive(new TimeoutException(
                    $"No response for {what} within " +
                    $"{_requestTimeout.TotalSeconds:F0}s; transport is unresponsive.")));
        }

        private bool ExhaustedRetries()
        {
            _consecutiveFailures++;
            return _maxReconnectAttempts > 0 &&
                   _consecutiveFailures >= _maxReconnectAttempts;
        }

        private void EnterFaulted(Exception fault)
        {
            if (_closed)
                return;

            _closed = true;
            _scheduledReconnect?.Dispose();
            _scheduledReconnect = null;
            _attemptActive = false;
            DisposeAttemptTimer();

            // 与 Close 一致地清理 pending 与现存订阅；只是终态用 Faulted 区分
            // "用户主动关闭" 与 "重试用尽自动退出"。排着队的调用没发出去：报 NotReady，原因放
            // InnerException（直接报 fault 的话，排队的 send_chat 会拿到登录那次的异常）
            while (_pendingCalls.Count > 0)
                SafeInvokeUserCallback<Exception>(TakeFirstPendingCall().OnFailed,
                    new HeTuNotReadyException(HeTuSessionState.Faulted, fault));

            // 已收到回复、还在等推送的调用在进 Faulted 之后按成功完成（同 MarkConnectionLost）
            var answered = new List<PendingCall>();
            foreach (var pending in _inFlightCalls.ToArray())
            {
                pending.DisarmTimeout();
                if (pending.Answered)
                {
                    answered.Add(pending);
                    continue;
                }

                SafeInvokeUserCallback<Exception>(
                    pending.OnFailed,
                    new CallOutcomeUnknownException(pending.SystemName));
            }

            _inFlightCalls.Clear();

            foreach (var pending in _pendingWatches.ToArray())
            {
                RemovePendingWatch(pending);
                pending.DisarmTimeout();
                pending.Fail(fault);
            }

            foreach (var subscription in _subscriptions.Values.ToArray())
                SafeInvokeUserCallback(subscription.Close);
            _subscriptions.Clear();

            CleanupTransport(closeTransport: true);
            SetState(HeTuSessionState.Faulted);
            CancelBootstrap();
            StopProbes();
            CompleteAnswered(answered);
        }

        // 拆掉连接、收起在途调用，不回调用户：在途调用的结算（结果未知 / 已收到回复的按成功）由
        // 调用方在会话状态切换之后经 DeliverConnectionLoss 交出。先回调再拆的话，用户在回调里
        // 接着发的调用会真的发进这条快死的连接，紧接着被清掉，await 永远不返回
        private LostCalls MarkConnectionLost(bool closeTransport)
        {
            // 关掉 transport 会让底层 ResponseQueue.CancelAll 把在飞的 watch 冲成
            // canceled、绕回 OnWatchDispatchCanceled，而此刻 State 还停在 Ready
            // （SetState(Reconnecting) 在后面才发生），得挡住它再递归进一次失败处理。
            _handlingConnectionLoss = true;
            var lost = new LostCalls();
            try
            {
                foreach (var pending in _inFlightCalls)
                {
                    pending.DisarmTimeout();
                    (pending.Answered ? lost.Answered : lost.Unknown).Add(pending);
                }

                _inFlightCalls.Clear();

                foreach (var subscription in _subscriptions.Values.ToArray())
                    ((IRestorableSubscription)subscription).Suspend();

                foreach (var pending in _pendingWatches)
                    pending.MarkRetryable();

                CleanupTransport(closeTransport: closeTransport);
            }
            finally
            {
                _handlingConnectionLoss = false;
            }

            return lost;
        }

        private sealed class LostCalls
        {
            public List<PendingCall> Answered { get; } = new();
            public List<PendingCall> Unknown { get; } = new();
        }

        // advanceBackoff：CheckAlive 发起的立即重连失败了时为 false，退避序列只由计时器发起的
        // 重连推进
        private void ScheduleReconnect(bool advanceBackoff = true)
        {
            if (_closed)
                return;

            // 先挂好计时器再切状态：用户在 StateChanged(Reconnecting) 回调里看到的状态和字段一致
            _scheduledReconnect?.Dispose();
            var delay = _currentReconnectDelay;
            // 抖动只缩短这一次实际等待的时间，不改退避序列：翻倍、封顶都按 delay 算，所以
            // 实际等待不会超过 _maxReconnectDelay
            var wait = _reconnectJitter > 0
                ? TimeSpan.FromMilliseconds(
                    delay.TotalMilliseconds * (1 - _reconnectJitter * _random()))
                : delay;
            _scheduledReconnect = _scheduler.Schedule(wait, () => RunSessionLifecycle());
            // 指数退避：下一次失败时使用翻倍的延迟，封顶在 _maxReconnectDelay。
            // BecomeReady 会把 _currentReconnectDelay 重置回 _reconnectDelay。
            if (advanceBackoff)
            {
                var nextMs = Math.Min(
                    delay.TotalMilliseconds * 2,
                    _maxReconnectDelay.TotalMilliseconds);
                _currentReconnectDelay = TimeSpan.FromMilliseconds(nextMs);
            }

            SetState(HeTuSessionState.Reconnecting);
        }

        private void CleanupTransport(bool closeTransport)
        {
            if (_transport == null)
                return;

            // Connected 用的是 lambda，无法 -=；ConnectTransport 一旦 promise 完成
            // 就不再有意义。Closed 用的是命名方法，必须显式取消订阅，否则旧 transport
            // 的 Closed 事件会触发新一轮 OnTransportClosed。
            _transport.Closed -= OnTransportClosed;
            if (closeTransport)
                _transport.Close();
            _transport.Dispose();
            _transport = null;
        }

        private bool TryGetSubscription<TCore>(
            string subId,
            out TCore subscription)
            where TCore : ManagedSubscriptionCore
        {
            subscription = null;
            if (!_subscriptions.TryGetValue(subId, out var existing))
                return false;

            if (existing is not TCore typed)
                throw new InvalidCastException(
                    $"Subscription '{subId}' already exists with type {existing.GetType()}.");

            subscription = typed;
            return true;
        }

        private ManagedSubscriptionCore RegisterSubscription(
            ManagedSubscriptionCore subscription)
        {
            if (_subscriptions.TryGetValue(subscription.SubId, out var existing))
            {
                if (existing.GetType() != subscription.GetType())
                    throw new InvalidCastException(
                        $"Subscription '{subscription.SubId}' already exists with type {existing.GetType()}.");
                return existing;
            }

            _subscriptions.Add(subscription.SubId, subscription);
            subscription.Closed += HandleSubscriptionClosed;
            return subscription;
        }

        private void UnregisterSubscription(ManagedSubscriptionCore subscription)
        {
            subscription.Closed -= HandleSubscriptionClosed;
            // 只删自己：同 sub_id 之后可能已登记了别的核心
            if (_subscriptions.TryGetValue(subscription.SubId, out var registered) &&
                registered == subscription)
                _subscriptions.Remove(subscription.SubId);
        }

        // 最后一个句柄 Dispose（或核心被关）后不再恢复
        private void HandleSubscriptionClosed(ManagedSubscriptionCore subscription) =>
            UnregisterSubscription(subscription);

        private void AddPendingWatch(PendingWatch watch)
        {
            _pendingWatches.Add(watch);
            if (watch.Key != null)
                _pendingWatchesByKey.Add(watch.Key, watch);
        }

        private void RemovePendingWatch(PendingWatch watch)
        {
            _pendingWatches.Remove(watch);
            if (watch.Key != null)
                _pendingWatchesByKey.Remove(watch.Key);
        }

        private void CompletePending(
            PendingWatch watch,
            ManagedSubscriptionCore subscription)
        {
            RemovePendingWatch(watch);
            // Close 后晚到的成功响应：session 已不再管理订阅，没人持有的核心必须立即
            // 关掉，否则它会成为孤儿（服务器还会持续推送）。已有别的句柄的不动。
            // 等待方在途中都撤回了（WaiterRegistration.Dispose）同理：不登记一个没有句柄的核心
            if (_closed || watch.WaiterCount == 0)
            {
                if (subscription is { HandleCount: 0 })
                    subscription.Close();
                return;
            }
            if (subscription == null)
            {
                watch.Complete(null);
                return;
            }

            watch.Complete(RegisterSubscription(subscription));
        }

        private void FailPending(PendingWatch watch, Exception exception)
        {
            RemovePendingWatch(watch);
            if (_closed)
                return;
            watch.Fail(exception);
        }

        // 会话不在运行（Close / Faulted 之后）：请求当场同步抛 HeTuNotReadyException，保证没发出去。
        // 同步抛而不是经回调报：不 await 的写法（_ = CallSystem(...)）也能在调用处看到错误
        private void ThrowIfClosed()
        {
            if (_closed)
                throw new HeTuNotReadyException(State);
        }

        private void SetState(HeTuSessionState state)
        {
            if (State == state)
                return;

            State = state;
            SafeInvokeUserCallback(StateChanged, state);
        }

        // 在内部清理流程里调用用户委托一定要走这个包装：用户回调（Unity 里典型的
        // MissingReferenceException）抛出后会打断循环，留下半清空的队列和未推进
        // 的状态，让 session 卡死。
        private void SafeInvokeUserCallback(Action action)
        {
            if (action == null)
                return;
            try
            {
                action();
            }
            catch (Exception ex)
            {
                _log.Error($"user callback threw: {ex}");
            }
        }

        private void SafeInvokeUserCallback<T>(Action<T> action, T arg)
        {
            if (action == null)
                return;
            try
            {
                action(arg);
            }
            catch (Exception ex)
            {
                _log.Error($"user callback threw: {ex}");
            }
        }

        private sealed class PendingCall
        {
            public PendingCall(
                string systemName,
                object[] args,
                Action<JsonObject> onCompleted,
                Action<Exception> onFailed,
                bool awaitPush)
            {
                SystemName = systemName;
                Args = args;
                OnCompleted = onCompleted;
                OnFailed = onFailed;
                AwaitPush = awaitPush;
            }

            public string SystemName { get; }
            public object[] Args { get; }
            public Action<JsonObject> OnCompleted { get; }
            public Action<Exception> OnFailed { get; }

            // 等推送的调用（rpcs）
            public bool AwaitPush { get; }

            // 等推送的调用已收到 rsp（还在等 sync）：断线、关闭时按成功完成，提交确定发生了
            public bool Answered { get; private set; }
            public JsonObject AnsweredResponse { get; private set; }

            public void MarkAnswered(JsonObject response)
            {
                Answered = true;
                AnsweredResponse = response;
            }

            // 同 PendingWatch：请求级超时定时器，结算时必须 Disarm。
            private IDisposable _timeout;

            public void ArmTimeout(IDisposable timeout) => _timeout = timeout;

            public void DisarmTimeout()
            {
                _timeout?.Dispose();
                _timeout = null;
            }
        }

        private abstract class PendingWatch
        {
            protected PendingWatch(HeTuSessionClientBase owner, string key, Type dataType)
            {
                Owner = owner;
                Key = key;
                DataType = dataType;
            }

            // 所属会话：回调用户时经它的 SafeInvokeUserCallback（日志带连接名）
            protected HeTuSessionClientBase Owner { get; }
            public string Key { get; }
            public Type DataType { get; }
            public bool IsInFlight { get; protected set; }

            // 请求级超时定时器：收到回应 / 连接丢失 / 关闭时都要 Disarm，
            // 否则迟到的定时器会把一条已经健康的连接误判成不通。
            private IDisposable _timeout;

            protected void ArmTimeout(IDisposable timeout) => _timeout = timeout;

            public void DisarmTimeout()
            {
                _timeout?.Dispose();
                _timeout = null;
            }

            public abstract void Dispatch(
                HeTuSessionClientBase owner,
                IHeTuSessionTransport transport);

            public abstract void Complete(ManagedSubscriptionCore subscription);
            public abstract void Fail(Exception exception);

            // 还在等结果的调用方数；全都撤回了（WaiterRegistration.Dispose）就不必再派发
            public abstract int WaiterCount { get; }

            // 撤回一个等待方：返回它这时还在不在（已经结算过的返回 false）
            public abstract bool RemoveWaiter(object waiter);

            public void MarkRetryable()
            {
                IsInFlight = false;
                DisarmTimeout();
            }
        }

        // Row/Range 唯一的差异是 transport.WatchRow vs transport.WatchRange 这一次
        // 调用。把它折成一个 dispatch lambda 注入进来，剩下的"deduplication / 在飞
        // 标志 / waiter 列表 / 完成时给每个 waiter 发自己的句柄"逻辑就完全共用。
        private sealed class PendingWatch<TSub> : PendingWatch
            where TSub : BaseSubscription
        {
            private readonly Action<IHeTuSessionTransport,
                Promise<ManagedSubscriptionCore>> _dispatch;

            private readonly List<Waiter> _waiters = new();

            public PendingWatch(
                HeTuSessionClientBase owner,
                string key,
                Type dataType,
                Action<IHeTuSessionTransport, Promise<ManagedSubscriptionCore>> dispatch,
                Action<TSub> firstOnCompleted,
                Action<Exception> firstOnFailed,
                StackTrace firstCreationTrace) :
                base(owner, key, dataType)
            {
                _dispatch = dispatch;
                var first = new Waiter(firstOnCompleted, firstOnFailed, firstCreationTrace);
                _waiters.Add(first);
                FirstWaiter = first;
            }

            // 构造时登记的第一个等待方（新建 PendingWatch 的那次调用）
            public object FirstWaiter { get; }

            public override int WaiterCount => _waiters.Count;

            public object AddWaiter(
                Action<TSub> onCompleted,
                Action<Exception> onFailed,
                StackTrace creationTrace)
            {
                var waiter = new Waiter(onCompleted, onFailed, creationTrace);
                _waiters.Add(waiter);
                return waiter;
            }

            public override bool RemoveWaiter(object waiter) =>
                waiter is Waiter w && _waiters.Remove(w);

            public override void Dispatch(
                HeTuSessionClientBase owner,
                IHeTuSessionTransport transport)
            {
                IsInFlight = true;
                ArmTimeout(owner.ScheduleRequestTimeout(
                    "watch " + (Key ?? DataType.Name)));
                var p = new Promise<ManagedSubscriptionCore>();
                try
                {
                    _dispatch(transport, p);
                }
                catch (Exception ex)
                {
                    // 当场抛出（参数没法序列化、同一 id 已用别的类型订过）= 什么都没发出去：只让这一个
                    // 订阅失败、经回调报，和调用一样（§8.3）。下面的 Catch 撤掉在途标记和超时；不撤的话
                    // 超时会拆掉健康的连接，之后每次 Ready 重新派发又抛
                    p.TryFail(ex);
                }

                p.Future
                    .Then(core =>
                    {
                        IsInFlight = false;
                        DisarmTimeout();
                        owner.CompletePending(this, core);
                    })
                    .Catch(ex =>
                    {
                        IsInFlight = false;
                        DisarmTimeout();
                        // 取消不是失败：这条 watch 继续留在 _pendingWatches 里，
                        // IsInFlight 已清掉，下一次 Ready 时 DispatchPendingWatches
                        // 会重投。（早先这里连 promise 都不结算，IsInFlight 永远停
                        // 在 true，watch 再也不会被派发 —— 调用方 await 永久挂起，
                        // 而且服务器上看不到任何订阅请求。）
                        if (ex is WatchDispatchCanceledException)
                        {
                            owner.OnTransportUnresponsive(
                                new InvalidOperationException(
                                    "Watch dispatch canceled while the session was " +
                                    "Ready: transport is out of sync with session " +
                                    "state."));
                            return;
                        }

                        owner.FailPending(this, ex);
                    });
            }

            public override void Complete(ManagedSubscriptionCore subscription)
            {
                var snapshot = _waiters.ToArray();
                _waiters.Clear();
                // 先把句柄全发好再回调：前一个 waiter 在回调里就 Dispose 时，核心不能因为
                // 句柄数暂时归零而退订
                var handles = snapshot
                    .Select(w => (TSub)subscription?.NewHandle(w.CreationTrace))
                    .ToArray();
                for (var i = 0; i < snapshot.Length; i++)
                    Owner.SafeInvokeUserCallback(snapshot[i].OnCompleted, handles[i]);
            }

            public override void Fail(Exception exception)
            {
                var snapshot = _waiters.ToArray();
                _waiters.Clear();
                foreach (var waiter in snapshot)
                    Owner.SafeInvokeUserCallback(waiter.OnFailed, exception);
            }

            // 引用类型：撤回时按实例找
            private sealed class Waiter
            {
                public Waiter(Action<TSub> onCompleted, Action<Exception> onFailed,
                    StackTrace creationTrace)
                {
                    OnCompleted = onCompleted;
                    OnFailed = onFailed;
                    CreationTrace = creationTrace;
                }

                public Action<TSub> OnCompleted { get; }
                public Action<Exception> OnFailed { get; }
                public StackTrace CreationTrace { get; }
            }
        }

        // Watch* 返回的撤回句柄：Dispose 撤回这个调用方的等待（结果到了也不再回调它）。等待方都撤回了
        // 的订阅：还没派发的直接移除、不发请求；已经派发的，回复到达时关闭核心、退掉服务端订阅
        private sealed class WaiterRegistration : IDisposable
        {
            private HeTuSessionClientBase _owner;
            private readonly PendingWatch _watch;
            private readonly object _waiter;

            public WaiterRegistration(HeTuSessionClientBase owner, PendingWatch watch,
                object waiter)
            {
                _owner = owner;
                _watch = watch;
                _waiter = waiter;
            }

            public void Dispose()
            {
                var owner = _owner;
                if (owner == null)
                    return;
                _owner = null;
                owner.WithdrawWaiter(_watch, _waiter);
            }
        }

        // 已经同步完成的 Watch*（订阅早就有了）：没有可撤回的
        [NoAutoStaticsCleanup]
        private sealed class NoWaiterRegistration : IDisposable
        {
            public static readonly NoWaiterRegistration Instance = new();

            public void Dispose()
            {
            }
        }

        private void WithdrawWaiter(PendingWatch watch, object waiter)
        {
            if (!watch.RemoveWaiter(waiter) || watch.WaiterCount > 0)
                return;
            // 等待方都撤回了：还没派发的直接移除；在途的等回复到达时由 CompletePending 关掉
            if (!watch.IsInFlight)
            {
                RemovePendingWatch(watch);
                watch.DisarmTimeout();
            }
        }
    }

    /// <summary>
    ///     会话计时器：按累加的"帧时间"计时的最小堆。Unity 门面每帧调一次
    ///     <see cref="Advance" />，传 <c>Time.unscaledDeltaTime</c>：不受 timeScale 影响；应用在后台时
    ///     主循环不跑、不累加；回前台第一帧的长间隔和偶尔的卡顿，每次最多算
    ///     <see cref="MaxStepSeconds" />。所有会话共用一个队列，不必每个计时器各跑一个逐帧循环。
    /// </summary>
    internal sealed class FrameTimerQueue : IHeTuSessionScheduler
    {
        internal const double MaxStepSeconds = 1.0;

        // 按 (Due, Seq) 排的二叉堆。Seq 让同一时刻到期的按登记顺序触发
        private readonly List<Entry> _heap = new();

        // Advance 途中登记的计时器先放这里，这次 Advance 结束才进堆：0 延迟的计时器在下一帧触发
        // （"下一拍"），也不会有计时器在同一帧里反复登记自己而死循环
        private readonly List<Entry> _deferred = new();
        private bool _advancing;
        private long _seq;

        /// <summary>累加的帧时间（秒）。</summary>
        public double Now { get; private set; }

        /// <summary>还没触发、也没撤掉的计时器数。</summary>
        public int PendingCount
        {
            get
            {
                var n = 0;
                foreach (var e in _heap)
                    if (!e.IsDisposed) n++;
                foreach (var e in _deferred)
                    if (!e.IsDisposed) n++;
                return n;
            }
        }

        /// <summary>堆里还有条目（含已撤掉、还没到期出堆的）：逐帧驱动据此决定还要不要跑。</summary>
        public bool HasEntries => _heap.Count > 0 || _deferred.Count > 0;

        /// <summary>每登记一个计时器触发一次：Unity 门面据此按需启动逐帧驱动。</summary>
        public event Action Scheduled;

        public IDisposable Schedule(TimeSpan delay, Action action)
        {
            var seconds = delay.TotalSeconds;
            if (double.IsNaN(seconds) || seconds < 0)
                seconds = 0;
            var entry = new Entry(Now + seconds, _seq++, action);
            if (_advancing)
                _deferred.Add(entry);
            else
                Push(entry);
            Scheduled?.Invoke();
            return entry;
        }

        /// <summary>
        ///     推进帧时间并按到期先后触发计时器。<paramref name="seconds" /> 小于 0 或不是数按 0，
        ///     大于 <see cref="MaxStepSeconds" /> 按它算。
        /// </summary>
        public void Advance(double seconds)
        {
            if (double.IsNaN(seconds) || seconds < 0)
                seconds = 0;
            Now += Math.Min(seconds, MaxStepSeconds);
            _advancing = true;
            try
            {
                while (_heap.Count > 0 && _heap[0].Due <= Now)
                {
                    var entry = Pop();
                    // 一个计时器抛异常不能挡住同一帧里别的计时器
                    try
                    {
                        entry.Run();
                    }
                    catch (Exception ex)
                    {
                        Logger.Instance.Error($"session timer threw: {ex}");
                    }
                }
            }
            finally
            {
                _advancing = false;
                foreach (var entry in _deferred)
                    Push(entry);
                _deferred.Clear();
            }
        }

        /// <summary>撤掉所有计时器（退出 Play 时调用）。</summary>
        public void Clear()
        {
            foreach (var e in _heap)
                e.Dispose();
            foreach (var e in _deferred)
                e.Dispose();
            _heap.Clear();
            _deferred.Clear();
        }

        private void Push(Entry entry)
        {
            _heap.Add(entry);
            var i = _heap.Count - 1;
            while (i > 0)
            {
                var parent = (i - 1) / 2;
                if (!Less(_heap[i], _heap[parent]))
                    break;
                (_heap[i], _heap[parent]) = (_heap[parent], _heap[i]);
                i = parent;
            }
        }

        private Entry Pop()
        {
            var top = _heap[0];
            var last = _heap.Count - 1;
            _heap[0] = _heap[last];
            _heap.RemoveAt(last);
            var i = 0;
            while (true)
            {
                var left = 2 * i + 1;
                if (left >= _heap.Count)
                    break;
                var right = left + 1;
                var smallest = right < _heap.Count && Less(_heap[right], _heap[left])
                    ? right
                    : left;
                if (!Less(_heap[smallest], _heap[i]))
                    break;
                (_heap[i], _heap[smallest]) = (_heap[smallest], _heap[i]);
                i = smallest;
            }

            return top;
        }

        private static bool Less(Entry a, Entry b) =>
            a.Due < b.Due || (a.Due == b.Due && a.Seq < b.Seq);

        private sealed class Entry : IDisposable
        {
            private Action _action;

            public Entry(double due, long seq, Action action)
            {
                Due = due;
                Seq = seq;
                _action = action;
            }

            public double Due { get; }
            public long Seq { get; }
            public bool IsDisposed => _action == null;

            public void Run()
            {
                var action = _action;
                _action = null;
                action?.Invoke();
            }

            public void Dispose() => _action = null;
        }
    }
}
