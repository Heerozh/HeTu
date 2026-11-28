// <copyright>
// Copyright 2026, Heerozh. All rights reserved.
// </copyright>
// <summary>河图客户端SDK的Unity逻辑会话层</summary>


#if !UNITY_6000_0_OR_NEWER
using Cysharp.Threading.Tasks;
#endif
using System;
using System.Collections.Generic;
using UnityEngine;

namespace HeTu
{
    /// <summary>
    ///     自动管理重连、bootstrap 与订阅恢复的 Unity 逻辑会话层。单件，通过
    ///     <see cref="Instance" /> 获取——底层共享 <see cref="HeTuClient.Instance" />
    ///     的物理连接，所以一个进程同时只能有一个会话。
    /// </summary>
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
        ///     单件实例。
        /// </summary>
        public static HeTuSessionClient Instance { get; } = new();

        private HeTuSessionClientBase _core;

        private HeTuSessionClient()
        {
        }

        internal HeTuSessionClient(HeTuSessionClientBase core)
        {
            _core = core;
            WireFacadeEvents(core);
        }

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
        ///     都会进来，携带本次失败的异常。是否已经是终态请同时观察
        ///     <see cref="State" /> == <see cref="HeTuSessionState.Faulted" />。
        ///     异常是 <see cref="HeTuKickedException" /> 时表示被顶号（账号在别处登录）：会话
        ///     不会重连、直接进 Faulted，请提示玩家。异常是
        ///     <see cref="HeTuConnectionRejectedException" /> 时表示请求被服务器拒绝（客户端越界，
        ///     常见于客户端比服务器新）：同样不重连、直接进 Faulted。
        ///     A <see cref="HeTuKickedException" /> means the account logged in
        ///     elsewhere; a <see cref="HeTuConnectionRejectedException" /> means the
        ///     server rejected the client (e.g. a client newer than the server). Either
        ///     way the session enters Faulted without reconnecting.
        /// </summary>
        public event Action<Exception> Faulted;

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
        ///     （重试同一份凭据 / URL 无意义）。Ready 之后再断线，会按本值循环重连，
        ///     连续失败到此数才转 Faulted。默认
        ///     <see cref="DefaultMaxReconnectAttempts" />（20）；
        ///     <c>0</c> = post-Ready 不限次重连。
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
            int maxReconnectAttempts = DefaultMaxReconnectAttempts,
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
            int maxReconnectAttempts = DefaultMaxReconnectAttempts,
            TimeSpan? connectTimeout = null,
            TimeSpan? requestTimeout = null,
            double? reconnectJitter = null)
#endif
        {
            if (_core != null
                && _core.State != HeTuSessionState.Stopped
                && _core.State != HeTuSessionState.Faulted)
                throw new InvalidOperationException(
                    "HeTuSessionClient 已经在运行中。请先 Close() 再调用 Connect。");

            var client = HeTuClient.Instance;
            _core = new HeTuSessionClientBase(
                () => new UnityHeTuSessionTransport(client, url, authKey),
                new UnityHeTuSessionScheduler(),
                bootstrap == null
                    ? null
                    : _ => RunBootstrapAsync(client, bootstrap),
                reconnectDelay ?? DefaultReconnectDelay,
                maxReconnectDelay ?? DefaultMaxReconnectDelay,
                maxReconnectAttempts,
                requestTimeout ?? DefaultRequestTimeout,
                reconnectJitter ?? DefaultReconnectJitter,
                log: client.Log,
                attemptTimeout: connectTimeout ?? DefaultConnectTimeout);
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
            _core.Start();
            return FutureToAwaitable(_core.WaitForReady(connectTimeout));
        }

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
            var tcs = NewCompletionSource<JsonObject>();
            _core.CallSystem(
                systemName,
                args,
                response => tcs.TrySetResult(response),
                ex => tcs.TrySetException(ex),
                awaitPush);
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
#if UNITY_6000_0_OR_NEWER
        public Awaitable<RowSubscription<T>> WatchRow<T>(
#else
        public UniTask<RowSubscription<T>> WatchRow<T>(
#endif
            string index, object value, string componentName = null,
            IReadOnlyDictionary<string, object> group = null)
            where T : IBaseComponent
        {
            var tcs = NewCompletionSource<RowSubscription<T>>();
            _core.WatchRow<T>(
                index,
                value,
                componentName,
                sub => tcs.TrySetResult(sub),
                ex => tcs.TrySetException(ex),
                group);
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
#if UNITY_6000_0_OR_NEWER
        public Awaitable<IndexSubscription<T>> WatchRange<T>(
#else
        public UniTask<IndexSubscription<T>> WatchRange<T>(
#endif
            string index, object left, object right, int limit,
            bool desc = false, bool force = true, string componentName = null,
            IReadOnlyDictionary<string, object> group = null)
            where T : IBaseComponent
        {
            var tcs = NewCompletionSource<IndexSubscription<T>>();
            _core.WatchRange<T>(
                index,
                left,
                right,
                limit,
                componentName,
                sub => tcs.TrySetResult(sub),
                ex => tcs.TrySetException(ex),
                desc,
                force,
                group);
            return AwaitFrom(tcs);
        }

        /// <summary>
        ///     订阅整张表（见 <c>HeTuClient.WatchTable</c>）。不管表有多少行，服务端只占一个
        ///     订阅、只订一个频道；初始返回你有权限看到的全部行，之后按行推增量。返回的
        ///     <see cref="IndexSubscription{T}" /> 用法与 <see cref="WatchRange{T}" /> 完全一样。
        ///     断线重连后由会话层自动重发 table 订阅并用新快照 diff，**订阅对象保持同一实例**，
        ///     调用方不需要写任何重连补偿。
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
#if UNITY_6000_0_OR_NEWER
        public Awaitable<IndexSubscription<T>> WatchTable<T>(
#else
        public UniTask<IndexSubscription<T>> WatchTable<T>(
#endif
            string componentName = null)
            where T : IBaseComponent
        {
            var tcs = NewCompletionSource<IndexSubscription<T>>();
            _core.WatchTable<T>(
                componentName,
                sub => tcs.TrySetResult(sub),
                ex => tcs.TrySetException(ex));
            return AwaitFrom(tcs);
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
            if (_core == null)
                throw new InvalidOperationException(
                    "HeTuSessionClient 尚未 Connect, 不能 SetBootstrap。");

            if (bootstrap == null)
            {
                _core.SetBootstrap(null);
                return;
            }

            var client = HeTuClient.Instance;
            _core.SetBootstrap(_ => RunBootstrapAsync(client, bootstrap));
        }

        /// <summary>
        ///     关闭当前会话，取消所有进行中的调用与订阅。Close 后再次调用 Connect
        ///     会建立全新的会话。
        /// </summary>
        public void Close() => _core?.Close();

        /// <summary>
        ///     等价于 <see cref="Close" />。单件实例本身不会被销毁。
        /// </summary>
        public void Dispose() => _core?.Dispose();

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
