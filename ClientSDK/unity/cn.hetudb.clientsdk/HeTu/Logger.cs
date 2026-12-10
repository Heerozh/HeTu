// <copyright>
// Copyright 2024, Heerozh. All rights reserved.
// </copyright>
// <summary>河图客户端SDK的Logger库</summary>.


using Unity.Scripting.LifecycleManagement;

namespace HeTu
{
    /// <summary>
    ///     SDK 日志入口。
    ///     默认不输出日志，需要在运行前通过 <see cref="SetLogger"/> 注入日志函数。
    ///     所有输出都会自动加上带色的 <c>[HeTuClient]</c> tag 前缀；有名字的连接（如
    ///     <c>new HeTuSessionClient("lobby")</c>）的日志是 <c>[HeTuClient:lobby]</c>。
    ///     SDK log entry point. Every line is tagged <c>[HeTuClient]</c>, or
    ///     <c>[HeTuClient:name]</c> for a named connection.
    /// </summary>
    [NoAutoStaticsCleanup]
    public class Logger
    {
        /// <summary>
        ///     日志函数签名。
        /// </summary>
        /// <param name="message">日志消息对象。</param>
        public delegate void LogFunction(object message);

        /// <summary>
        ///     全局单例。
        /// </summary>
        public static readonly Logger Instance = new();

        /// <summary>
        ///     SDK 日志统一的带色 tag 前缀。所有日志输出都会自动加上它，
        ///     调用方无需自己写 tag。
        /// </summary>
        internal const string Tag = "[<color=#19aaff>HeTuClient</color>]";

        private LogFunction _logDebug;
        private LogFunction _logError;
        private LogFunction _logInfo;

        /// <summary>
        ///     是否已配置日志函数。
        /// </summary>
        public bool IsSetup => _logError != null;

        /// <summary>
        ///     设置日志输出函数。可以直接传入Unity的Debug.Log和Debug.LogError
        /// </summary>
        /// <param name="info">信息日志输出。</param>
        /// <param name="err">错误日志输出。</param>
        /// <param name="dbg">调试日志输出，可选。</param>
        public void SetLogger(LogFunction info, LogFunction err, LogFunction dbg = null)
        {
            _logInfo = info;
            _logError = err;
            _logDebug = dbg;
        }

        // 还没设过日志函数时才设：Unity 的 HeTuClient 用它接上控制台，不覆盖用户先设好的 logger
        internal void SetLoggerIfUnset(LogFunction info, LogFunction err,
            LogFunction dbg = null)
        {
            if (!IsSetup)
                SetLogger(info, err, dbg);
        }

        /// <summary>
        ///     输出信息日志。会自动加上带色的 <c>[HeTuClient]</c> tag 前缀。
        /// </summary>
        public void Info(object message) => InfoTagged(Tag, message);

        /// <summary>
        ///     输出错误日志。会自动加上带色的 <c>[HeTuClient]</c> tag 前缀。
        /// </summary>
        public void Error(object message) => ErrorTagged(Tag, message);

        /// <summary>
        ///     输出调试日志。会自动加上带色的 <c>[HeTuClient]</c> tag 前缀。
        /// </summary>
        public void Debug(object message) => DebugTagged(Tag, message);

        // 输出函数在每次输出时才取：先建的日志作用域，在之后 SetLogger 时也跟着生效
        internal void InfoTagged(string tag, object message) =>
            _logInfo?.Invoke($"{tag} {message}");

        internal void ErrorTagged(string tag, object message) =>
            _logError?.Invoke($"{tag} {message}");

        internal void DebugTagged(string tag, object message) =>
            _logDebug?.Invoke($"{tag} {message}");
    }

    /// <summary>
    ///     一条连接的日志作用域：按连接名拼 tag，输出仍交给 <see cref="Logger.Instance" />（它的
    ///     <see cref="Logger.SetLogger" /> 是唯一的配置入口）。名字为 null 时 tag 与默认的相同。
    /// </summary>
    [NoAutoStaticsCleanup]
    internal sealed class LogScope
    {
        internal static readonly LogScope Default = new(null);

        private readonly string _tag;

        internal LogScope(string name)
        {
            Name = name;
            _tag = TagFor(name);
        }

        public string Name { get; }

        internal static string TagFor(string name) =>
            name == null ? Logger.Tag : $"[<color=#19aaff>HeTuClient</color>:{name}]";

        internal static LogScope For(string name) =>
            name == null ? Default : new LogScope(name);

        public void Info(object message) => Logger.Instance.InfoTagged(_tag, message);

        public void Error(object message) => Logger.Instance.ErrorTagged(_tag, message);

        public void Debug(object message) => Logger.Instance.DebugTagged(_tag, message);
    }
}
