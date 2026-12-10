// <copyright>
// Copyright 2024, Heerozh. All rights reserved.
// </copyright>
// <summary>河图客户端SDK的Unity库</summary>


#if !UNITY_6000_0_OR_NEWER
using Cysharp.Threading.Tasks;
#endif
using System;
using System.Collections.Generic;
using System.Threading;
using JetBrains.Annotations;
using Unity.Scripting.LifecycleManagement;
using UnityEngine;
using UnityWebSocket;


namespace HeTu
{
    /// <summary>
    ///     河图Unity专用Client类，把ClientBase封装成Unity友好的异步接口。
    /// </summary>
    [NoAutoStaticsCleanup]
    public sealed class HeTuClient : HeTuClientBase
    {
        private static readonly Lazy<HeTuClient> s_lazy = new(() => new HeTuClient());

        // 第一次用到这个类型时（Instance 或 new）把 SDK 日志接到 Unity 控制台；用户先调过
        // Logger.SetLogger 的不覆盖
        static HeTuClient() =>
            Logger.Instance.SetLoggerIfUnset(Debug.Log, Debug.LogError, Debug.Log);

        /// <summary>
        ///     新建一条独立的连接（不是 <see cref="Instance" />）。一般不直接用，而是用
        ///     <c>new HeTuSessionClient(name)</c>，它自带一条。
        ///     Creates a separate connection (not <see cref="Instance" />). Usually you
        ///     use <c>new HeTuSessionClient(name)</c>, which owns one.
        /// </summary>
        public HeTuClient()
        {
        }

        /// <summary>
        ///     新建一条带名字的连接：日志 tag 是 <c>[HeTuClient:name]</c>，Inspector 事件带上它。
        ///     Creates a named connection; logs are tagged <c>[HeTuClient:name]</c>.
        /// </summary>
        public HeTuClient(string name) : base(name)
        {
        }

#if UNITY_6000_0_OR_NEWER
        private static AwaitableCompletionSource<T> NewCompletionSource<T>() => new();
        private static Awaitable<T> AwaitFrom<T>(AwaitableCompletionSource<T> tcs) =>
            tcs.Awaitable;
#else
        private static UniTaskCompletionSource<T> NewCompletionSource<T>() => new();
        private static UniTask<T> AwaitFrom<T>(UniTaskCompletionSource<T> tcs) =>
            tcs.Task;
#endif

        private CancellationTokenSource _connectionCancelSource;
#if UNITY_6000_0_OR_NEWER
        private AwaitableCompletionSource<bool> _connectCompletion;
#else
        private UniTaskCompletionSource<bool> _connectCompletion;
#endif

        private IWebSocket _socket;

        // 正在派发自己关闭事件的那条 socket。OnClosed 上排在前面的处理（比如会话在 StateChanged(Faulted)
        // 回调里同步重连）可能当场 Connect：这条 socket 的状态这时还停在 Closing，Connect 要把它当成已关闭；
        // 新连接建起来之后，排在后面的 HandleConnectionClosed 也不能再把它拆掉
        private IWebSocket _closingSocket;

        /// <summary>
        ///     全局单例客户端实例。
        /// </summary>
        public static HeTuClient Instance => s_lazy.Value;

        /// <summary>
        ///     底层 WebSocket 是否仍处于 Open。区别于 <see cref="HeTuClientBase.IsConnected" />
        ///     （读缓存的握手状态,断线事件没派发时会 stale,典型如 Editor 关 Domain
        ///     Reload 后停 Play）,本属性直读底层 socket 的真实 <c>ReadyState</c>,
        ///     可靠反映连接是否还活着,可用来判断现有连接能否直接复用。
        /// </summary>
        public bool IsConnectionAlive =>
            _socket?.ReadyState == WebSocketState.Open;

        /// <summary>
        ///     对于全局连接(HeTuClient.Instance)，可以不做Dispose。
        /// </summary>
        public override void Dispose()
        {
            base.Dispose();
            _socket?.CloseAsync();
            _socket = null;
            _connectionCancelSource?.Cancel();
            _connectionCancelSource?.Dispose();
            _connectionCancelSource = null;
        }

        // 实际Websocket连接方法
        protected override void ConnectCore(string url, Action onConnected,
            Action<byte[]> onMessage, Action<int, string> onClose,
            Action<string> onError)
        {
            // 每条连接捕获自己的 socket 做"代次"标记:UnityWebSocket 事件非线程、隔帧
            // 才在主线程派发,Close 后立刻 Connect 时旧 socket 迟到的 OnClose/OnMessage
            // 会打到共享单例上误伤新连接(典型:新 Connect 被旧 close 取消)。故回调先校验。
            var socket = new WebSocket(url);
            _socket = socket;
            socket.OnOpen += (_, _) =>
            {
                if (socket == _socket) onConnected();
            };
            socket.OnMessage += (_, e) =>
            {
                if (socket == _socket) onMessage(e.RawData);
            };
            socket.OnClose += (_, e) =>
            {
                if (socket != _socket) return;
                _closingSocket = socket;
                try
                {
                    // 正常关闭原因给 null；其余（含服务端自定义的 4xxx，如被顶号 4001）给原因。
                    // 用 e.Code 而非 e.StatusCode：后者把枚举外的码（4xxx）都折成 Unknown
                    onClose(e.Code,
                        e.StatusCode == CloseStatusCode.Normal ? null : e.Reason);
                }
                finally
                {
                    if (_closingSocket == socket)
                        _closingSocket = null;
                }
            };
            socket.OnError += (_, e) =>
            {
                if (socket == _socket) onError(e.Message);
            };
            socket.ConnectAsync();
        }

        // 实际关闭ws连接的方法
        protected override void CloseCore()
        {
            _socket?.CloseAsync(); // 并不一定会激发onclose事件。
            // 如果场景没挂WebsocketManager，会导致close不掉socket的task
            // 这是正常的，如果运行test套件，确保不在editor mode里，而是在player mode里运行
            _socket = null;
            // 已收到回复、还在等推送的调用按成功完成：要在下面取消等待者之前，否则先被判成取消。
            // 与被取消的调用的续体在同一个位置运行（断线时在 OnClosed 里，排在用户的处理之后）
            FinishPushCallsOnClose();
            _connectionCancelSource?.Cancel();
            _connectionCancelSource?.Dispose();
            _connectionCancelSource = null;
            State = ConnectionState.Disconnected;
        }

        // 实际往ws发送数据的方法
        protected override void SendCore(byte[] data) => _socket.SendAsync(data);

        // -----------------------------------


        /// <summary>
        ///     连接到河图 url，并在握手完成后返回。url格式为"wss://host:port/hetu/<instance_name>"
        /// </summary>
#if UNITY_6000_0_OR_NEWER
        public async Awaitable Connect(string url, string authKey = null,
#else
        public async UniTask Connect(string url, string authKey = null,
#endif
            CancellationToken cancellationToken = default)
        {
            var state = _socket?.ReadyState ?? WebSocketState.Closed;
            // 在这条 socket 自己的关闭事件里重连（见 _closingSocket）：它已经关了，状态只是还没变成 Closed
            var reconnectingInsideClose = _socket != null && _socket == _closingSocket;
            if (state != WebSocketState.Closed && !reconnectingInsideClose)
                throw new InvalidOperationException(
                    $"Connect前请先Close Socket, socket state:{_socket?.ReadyState}");

            if (authKey != null)
                ConfigureCryptoAuthKey(authKey);

            // 关闭事件派发途中重连：旧连接的 CloseCore 还没跑，已收到回复、还在等推送的调用要在下面取消
            // 等待者之前按成功完成（同 CloseCore）
            if (reconnectingInsideClose)
                FinishPushCallsOnClose();
            _connectionCancelSource?.Cancel();
            _connectionCancelSource?.Dispose();
            _connectionCancelSource = new CancellationTokenSource();

            _connectCompletion = NewCompletionSource<bool>();

            Action onConnected = null;
            onConnected = () => _connectCompletion.TrySetResult(true);
            OnConnected += onConnected;
            // HandleConnectionClosed 是稳定实例方法,但事件 += 不去重。重订阅前先
            // -= 一次,保证单例 OnClosed 上恒为单个,避免跨重连无限累加(幂等订阅)。
            OnClosed -= HandleConnectionClosed;
            OnClosed += HandleConnectionClosed;

            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
                _connectionCancelSource.Token,
                Application.exitCancellationToken,
                cancellationToken
            );
            using var reg = linkedCts.Token.Register(() =>
            {
                _connectCompletion.TrySetCanceled();
                CloseCore();
            });

            ConnectSync(url);
            try
            {
                await AwaitFrom(_connectCompletion);
            }
            finally
            {
                OnConnected -= onConnected;
            }
        }

        // 物理 socket 自行关闭(服务端/网络/错误)时被 OnClosed 触发,跑一遍
        // CloseCore 清掉 _socket / cancel source / 状态。errMsg(关闭原因)目前无
        // 消费方,保留形参只为匹配 OnClosed 的 Action<string> 签名。
        private void HandleConnectionClosed(string errMsg)
        {
            // 关闭事件派发途中，排在前面的处理已经建了新连接（_socket 换了），或者已经 Close 过
            // （_socket 为 null）：旧连接已经收拾过，不能再把新连接拆掉
            if (_closingSocket != null && _socket != _closingSocket)
                return;
            CloseCore();
        }

        /// <summary>
        ///     执行System调用。
        ///     如果不await，用`CallSystem().Forget()`或直接`_ = CallSystem()`这种射后不管模式，
        ///     调用会立即返回，并且后台发送依然会按顺序进行。
        ///     如果await此方法，调用会等待服务器回应，默认返回"ok"，除非有使用ResponseToClient。
        ///     如果服务端执行失败（System 抛异常或非法调用），await 会抛
        ///     <see cref="HeTuCallFailedException" />；server debug 模式下其 Reason 带真实原因，
        ///     release 模式下服务端直接断开连接。因此返回值可安全地用 `resp?.ToDict()` 处理。
        ///     另可通过`HeTuClient.Instance.SystemLocalCallbacks["system_name"] = (args) => {}`
        ///     注册客户端对应逻辑，每次CallSystem调用时也都会先执行这些回调，这样一些本地逻辑可以放在客户端回调里。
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
        ///     等推送的System调用：同 <see cref="CallSystem" />，但要等这次调用引起的订阅推送都到了
        ///     才返回，返回时 WatchRow / WatchRange 拿到的订阅对象已是新值，适合"按钮置灰、请求完成
        ///     后按订阅数据恢复按钮"。比 CallSystem 约多等一个推送间隔（~100ms），高频调用（如移动）
        ///     请用 CallSystem。服务端负载过高时推送仍可能晚到，同订阅本身尽力而为的最终一致。
        ///     Like CallSystem, but returns only after the subscription updates caused by
        ///     this call have arrived, so watched rows are already up to date. About one
        ///     push interval (~100 ms) slower; use CallSystem for high-frequency calls.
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
        private async Awaitable<JsonObject> CallSystemCore(string systemName,
            object[] args, bool awaitPush)
#else
        private async UniTask<JsonObject> CallSystemCore(string systemName,
            object[] args, bool awaitPush)
#endif
        {
            if (_connectionCancelSource == null)
            {
                throw new InvalidOperationException(
                    "CallSystem前请先Connect Socket");
            }

            var tcs = NewCompletionSource<JsonObject>();

            CallSystemSync(systemName, args, (response, outcome, code) =>
            {
                switch (outcome)
                {
                    case CallOutcome.Canceled:
                        Log.Error("CallSystem过程中遇到取消信号");
                        tcs.TrySetCanceled();
                        break;
                    case CallOutcome.Rejected:
                        tcs.TrySetException(
                            new HeTuCallRejectedException(systemName, code));
                        break;
                    case CallOutcome.Failed:
                        tcs.TrySetException(
                            new HeTuCallFailedException(systemName, code));
                        break;
                    default:
                        tcs.TrySetResult(response);
                        break;
                }
            }, awaitPush);

            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
                _connectionCancelSource.Token,
                Application.exitCancellationToken
            );
            await using var reg = linkedCts.Token.Register(() =>
            {
                tcs.TrySetCanceled();
                CloseCore();
            });

            return await AwaitFrom(tcs);
        }

        /// <summary>
        ///     订阅组件的行数据。查找`index`属性值==`value`的第一行数据，然后按该行RowID订阅。
        ///     如果没有查询到行，会返回`null`。按RowID订阅的快速模式，不处理索引值的变化。
        ///     如果想要订阅不存在的行，请用`WatchRange`订阅索引。
        ///     `index`是复合索引（服务端`property_field(groupby=...)`）时，用`group`给出全部分组列
        ///     的值，例如`WatchRow&lt;Item&gt;("name", "abc",
        ///     group: new Dictionary&lt;string, object&gt; { ["zone"] = 3 })`；值不合法时抛
        ///     `ArgumentException`，见 <see cref="HeTuClientBase.WatchRowSync{T}" />。
        ///     需要支持复合索引的服务器。
        ///     For a composite (groupby) index pass all group column values in `group`.
        /// </summary>
        /// <returns>
        ///     返回`null`如果没查询到行，否则返回`RowSubscription`对象。
        ///     可通过`RowSubscription.Data`获取数据。
        ///     可以注册`RowSubscription.OnUpdate`和`OnDelete`事件处理数据更新。
        ///     但建议通过响应式`RowSubscription.ToObserveable()`来处理数据变化，更加方便。
        /// </returns>
        /// <remarks>
        ///     可使用`T`模板参数定义数据类型，不写就是默认`Dictionary{string, object}`类型。
        ///     使用`T`模板时，对象定义要和服务器定义一致，可使用服务器端工具自动生成c#定义。
        ///     使用默认的Dictionary更自由灵活，但类型需要自行转换。
        ///     订阅推送是尽力而为的最终一致：正常负载下约 99% 的情况能收到最新数据；
        ///     服务端 Redis 压力过大（副本复制延迟超过约 100ms）时，可能残留旧数据，
        ///     直到该行下次变更。需要强一致的判断请放在服务端 System 里。
        ///     Best-effort and eventually consistent: about 99% of the time you get
        ///     the latest data; when the server's Redis is overloaded (replica lag
        ///     above ~100 ms), stale data may remain until the row changes again.
        ///     Make strongly consistent decisions in a server System.
        /// </remarks>
        /// <code>
        /// // 使用示例
        /// // 假设HP组件有owner属性，表示属于哪个玩家，value属性表示hp值。
        /// var subscription = await HeTuClient.Instance.WatchRow("HP", "owner", user_id);
        /// Debug.log("My HP:" + int.Parse(subscription.Data["value"]));
        /// subscription.OnUpdate += (sender, rowID) => {
        ///     Debug.log("My New HP:" + int.Parse(sender.Data["value"]));
        /// }
        /// subscription.Dispose(); // 反订阅
        /// // --------或者--------
        /// <![CDATA[
        /// Class HP : IBaseComponent {  // Class名必须和服务器一致
        ///     public long id {get; set;}  // 就id这一项必须定义get set
        ///     public long owner;
        ///     public int value;
        /// }
        /// var subscription = await HeTuClient.Instance.WatchRow<HP>("owner", user_id);
        /// Debug.log("My HP:" + subscription.Data.value);
        /// subscription.Dispose(); // 反订阅
        /// // 或使用AddTo和gameObject生命周期绑定
        /// // subscription.AddTo(gameObject);
        /// ]]>
        /// </code>
        [MustDisposeResource]
#if UNITY_6000_0_OR_NEWER
        public async Awaitable<RowSubscription<T>> WatchRow<T>(
#else
        public async UniTask<RowSubscription<T>> WatchRow<T>(
#endif
            string index, object value, string componentName = null,
            IReadOnlyDictionary<string, object> group = null)
            where T : IBaseComponent
        {
            componentName ??= typeof(T).Name;
            if (_connectionCancelSource == null)
            {
                throw new InvalidOperationException(
                    "CallSystem前请先Connect Socket");
            }

            var tcs = NewCompletionSource<RowSubscription<T>>();
            WatchRowSync<T>(index, value, (rowSub, cancel, ex) =>
            {
                if (cancel)
                {
                    Log.Error("订阅数据过程中遇到取消信号");
                    tcs.TrySetCanceled();
                }
                else if (ex != null)
                    tcs.TrySetException(ex);
                else
                    tcs.TrySetResult(rowSub);
            }, componentName, group);

            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
                _connectionCancelSource.Token,
                Application.exitCancellationToken
            );
            await using var reg = linkedCts.Token.Register(() =>
            {
                tcs.TrySetCanceled();
                CloseCore();
            });

            return await AwaitFrom(tcs);
        }

        /// <summary>
        ///     同 WatchRow<T>，但使用默认字典类型。
        /// </summary>
        /// <param name="componentName">组件名。</param>
        /// <param name="index">索引字段名。</param>
        /// <param name="value">索引值。</param>
        /// <param name="group">复合索引的分组值 {分组列: 值}，单列索引不给，见 WatchRow&lt;T&gt;。</param>
        /// <returns>查询到时返回行订阅；未命中时返回 <see langword="null" />。</returns>
        [MustDisposeResource]
#if UNITY_6000_0_OR_NEWER
        public async Awaitable<RowSubscription<DictComponent>> WatchRow(
#else
        public async UniTask<RowSubscription<DictComponent>> WatchRow(
#endif
            string componentName, string index, object value,
            IReadOnlyDictionary<string, object> group = null)
        {
            return await WatchRow<DictComponent>(index, value, componentName, group);
        }

        /// <summary>
        ///     订阅组件的索引数据。`index`是开启了索引的属性名，`left`和`right`为索引范围，
        ///     `limit`为返回数量，`desc`为是否降序，`force`为未查询到数据时是否也强制订阅。
        ///     `limit`要在 1 到服务端的 MAX_RANGE_LIMIT（默认 200）之间：小于 1 抛
        ///     <see cref="ArgumentOutOfRangeException" />，超过上限服务端以 4002 断开连接。
        ///     `index`是复合索引（服务端`property_field(groupby=...)`）时，用`group`给出全部分组列
        ///     的值，例如 level 按 zone 分组时，订阅 zone=3 里 level 在 [10, 20] 的行：
        ///     `WatchRange&lt;Item&gt;("level", 10, 20, 100,
        ///     group: new Dictionary&lt;string, object&gt; { ["zone"] = 3 })`。值不合法时抛
        ///     `ArgumentException`，见
        ///     <see cref="HeTuClientBase.WatchRangeSync{T}" />；重连恢复也带着订阅时的 group。
        ///     需要支持复合索引的服务器。
        ///     For a composite (groupby) index pass all group column values in `group`.
        /// </summary>
        /// <returns>
        ///     返回`IndexSubscription`对象。
        ///     可通过`IndexSubscription.Rows`获取数据。
        ///     并可以注册`IndexSubscription.OnInsert`和`OnUpdate`，`OnDelete`数据事件。
        ///     但建议通过响应式`IndexSubscription.ToObservableDictionary()`来处理数据变化，更加方便。
        /// </returns>
        /// <remarks>
        ///     可使用`T`模板参数定义数据类型，不写就是默认`Dictionary{string, object}`类型。
        ///     使用`T`模板时，对象定义要和服务器定义一致，可使用服务器端工具自动生成c#定义。
        ///     使用默认的Dictionary更自由灵活，但类型需要自行转换。
        ///     如果目标组件权限为Owner，则只能查询到`owner`属性==自己的行。
        ///     订阅推送是尽力而为的最终一致：正常负载下约 99% 的情况能收到最新数据；
        ///     服务端 Redis 压力过大（副本复制延迟超过约 100ms）时，可能残留旧数据，
        ///     直到该行下次变更。需要强一致的判断请放在服务端 System 里。
        ///     Best-effort and eventually consistent: about 99% of the time you get
        ///     the latest data; when the server's Redis is overloaded (replica lag
        ///     above ~100 ms), stale data may remain until the row changes again.
        ///     Make strongly consistent decisions in a server System.
        /// </remarks>
        /// <code>
        /// //使用示例
        /// var subscription = await HeTuClient.Instance.Query("HP", "owner", 0, 9999, 10);
        /// foreach (var row in subscription.Rows)
        ///     Debug.log($"HP: {row.Key}:{row.Value["value"]}");
        /// subscription.OnUpdate += (sender, rowID) => {
        ///     Debug.log($"New HP: {rowID}:{sender.Rows[rowID]["value"]}");
        /// }
        /// subscription.OnDelete += (sender, rowID) => {
        ///     Debug.log($"Delete row: {rowID}，之前的数据：{sender.Rows[rowID]["value"]}");
        /// }
        /// subscription.Dispose(); // 反订阅
        /// </code>
        [MustDisposeResource]
#if UNITY_6000_0_OR_NEWER
        public async Awaitable<IndexSubscription<T>> WatchRange<T>(
#else
        public async UniTask<IndexSubscription<T>> WatchRange<T>(
#endif
            string index, object left, object right, int limit,
            bool desc = false, bool force = true, string componentName = null,
            IReadOnlyDictionary<string, object> group = null)
            where T : IBaseComponent
        {
            componentName ??= typeof(T).Name;
            if (_connectionCancelSource == null)
            {
                throw new InvalidOperationException(
                    "CallSystem前请先Connect Socket");
            }

            var tcs = NewCompletionSource<IndexSubscription<T>>();

            WatchRangeSync<T>(
                index, left, right, limit,
                (idxSub, cancel, ex) =>
                {
                    if (cancel)
                    {
                        Log.Error("订阅数据过程中遇到取消信号");
                        tcs.TrySetCanceled();
                    }
                    else if (ex != null)
                        tcs.TrySetException(ex);
                    else
                        tcs.TrySetResult(idxSub);
                }, desc, force, componentName, group
            );

            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
                _connectionCancelSource.Token,
                Application.exitCancellationToken
            );
            await using var reg = linkedCts.Token.Register(() =>
            {
                tcs.TrySetCanceled();
                CloseCore();
            });
            return await AwaitFrom(tcs);
        }

        /// <summary>
        ///     订阅索引范围数据（字典版本）。
        /// </summary>
        /// <param name="componentName">组件名。</param>
        /// <param name="index">索引字段名。</param>
        /// <param name="left">范围左边界。</param>
        /// <param name="right">范围右边界。</param>
        /// <param name="limit">
        ///     返回条数上限，1 到服务端的 MAX_RANGE_LIMIT（默认 200），见 WatchRange&lt;T&gt;。
        /// </param>
        /// <param name="desc">是否降序。</param>
        /// <param name="force">未命中时是否保持订阅。</param>
        /// <param name="group">复合索引的分组值 {分组列: 值}，单列索引不给，见 WatchRange&lt;T&gt;。</param>
        /// <returns>范围订阅对象。</returns>
        [MustDisposeResource]
#if UNITY_6000_0_OR_NEWER
        public async Awaitable<IndexSubscription<DictComponent>> WatchRange(
#else
        public async UniTask<IndexSubscription<DictComponent>> WatchRange(
#endif
            string componentName, string index, object left, object right, int limit,
            bool desc = false, bool force = true,
            IReadOnlyDictionary<string, object> group = null)
        {
            return await WatchRange<DictComponent>(index, left, right, limit, desc, force,
                componentName, group);
        }

        /// <summary>
        ///     订阅整张表。（Table）
        ///     与 WatchRange 语义独立：不管表有多少行，服务端只占一个订阅、只订一个频道，
        ///     初始返回你有权限看到的全部行，之后按行推送增量。返回的 IndexSubscription
        ///     用法与 WatchRange 完全一样（OnInsert/OnUpdate/OnDelete、ObserveAdd/ObserveRow）。
        ///     适合"行多、行小、很少变"的表，如所有玩家的名字；高频写入的表请用 WatchRange。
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
        /// <typeparam name="T">组件类型。</typeparam>
        /// <param name="componentName">组件名；为空时取 <typeparamref name="T" /> 类型名。</param>
        /// <returns>整表订阅对象；服务端组件没声明 table_sub、无权限或行数超过服务端 MAX_TABLE_SUBSCRIPTION_ROWS 时为 null。</returns>
        /// <code>
        /// var names = await HeTuClient.Instance.WatchTable&lt;PlayerNames&gt;();
        /// names.OnUpdate += (sub, rowID) => Debug.Log(sub.Rows[rowID].name);
        /// names.Dispose(); // 反订阅
        /// </code>
        [MustDisposeResource]
#if UNITY_6000_0_OR_NEWER
        public async Awaitable<IndexSubscription<T>> WatchTable<T>(
#else
        public async UniTask<IndexSubscription<T>> WatchTable<T>(
#endif
            string componentName = null)
            where T : IBaseComponent
        {
            componentName ??= typeof(T).Name;
            if (_connectionCancelSource == null)
            {
                throw new InvalidOperationException(
                    "CallSystem前请先Connect Socket");
            }

            var tcs = NewCompletionSource<IndexSubscription<T>>();

            WatchTableSync<T>(
                (tblSub, cancel, ex) =>
                {
                    if (cancel)
                    {
                        Log.Error("订阅数据过程中遇到取消信号");
                        tcs.TrySetCanceled();
                    }
                    else if (ex != null)
                        tcs.TrySetException(ex);
                    else
                        tcs.TrySetResult(tblSub);
                }, componentName
            );

            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
                _connectionCancelSource.Token,
                Application.exitCancellationToken
            );
            await using var reg = linkedCts.Token.Register(() =>
            {
                tcs.TrySetCanceled();
                CloseCore();
            });
            return await AwaitFrom(tcs);
        }

        /// <summary>
        ///     订阅整张表（字典版本）。
        /// </summary>
        /// <param name="componentName">组件名。</param>
        /// <returns>整表订阅对象。</returns>
        [MustDisposeResource]
#if UNITY_6000_0_OR_NEWER
        public async Awaitable<IndexSubscription<DictComponent>> WatchTable(
#else
        public async UniTask<IndexSubscription<DictComponent>> WatchTable(
#endif
            string componentName)
        {
            return await WatchTable<DictComponent>(componentName);
        }
    }
}
