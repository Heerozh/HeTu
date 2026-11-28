using HeTu;
using NUnit.Framework;

namespace Tests.HeTu
{
    [TestFixture]
    public class LoggerTest
    {
        [Test]
        public void Info_PrependsColoredHeTuClientTag()
        {
            object captured = null;
            Logger.Instance.SetLogger(m => captured = m, _ => { }, _ => { });

            Logger.Instance.Info("连接成功。");

            Assert.AreEqual("[<color=#19aaff>HeTuClient</color>] 连接成功。",
                captured);
        }

        [Test]
        public void Error_PrependsColoredHeTuClientTag()
        {
            object captured = null;
            Logger.Instance.SetLogger(_ => { }, m => captured = m, _ => { });

            Logger.Instance.Error("连接失败。");

            Assert.AreEqual("[<color=#19aaff>HeTuClient</color>] 连接失败。",
                captured);
        }

        [Test]
        public void Debug_PrependsColoredHeTuClientTag()
        {
            object captured = null;
            Logger.Instance.SetLogger(_ => { }, _ => { }, m => captured = m);

            Logger.Instance.Debug("调试信息。");

            Assert.AreEqual("[<color=#19aaff>HeTuClient</color>] 调试信息。",
                captured);
        }

        // 每条连接一个日志作用域：tag 带上连接名，输出仍交给 Logger.Instance
        [Test]
        public void NamedScope_TagsWithConnectionName()
        {
            object info = null, error = null, debug = null;
            Logger.Instance.SetLogger(m => info = m, m => error = m, m => debug = m);
            var scope = new LogScope("lobby");

            scope.Info("i");
            scope.Error("e");
            scope.Debug("d");

            Assert.AreEqual("[<color=#19aaff>HeTuClient</color>:lobby] i", info);
            Assert.AreEqual("[<color=#19aaff>HeTuClient</color>:lobby] e", error);
            Assert.AreEqual("[<color=#19aaff>HeTuClient</color>:lobby] d", debug);
        }

        [Test]
        public void NullNameScope_UsesDefaultTag()
        {
            object captured = null;
            Logger.Instance.SetLogger(m => captured = m, _ => { }, _ => { });

            LogScope.For(null).Info("x");

            Assert.AreEqual("[<color=#19aaff>HeTuClient</color>] x", captured);
            Assert.AreSame(LogScope.Default, LogScope.For(null));
        }

        [Test]
        public void Scope_CreatedBeforeSetLogger_UsesTheLaterLogger()
        {
            var scope = new LogScope("lobby");
            object captured = null;
            Logger.Instance.SetLogger(_ => { }, m => captured = m, _ => { });

            scope.Error("x");

            Assert.AreEqual("[<color=#19aaff>HeTuClient</color>:lobby] x", captured);
        }

        [Test]
        public void SetLoggerIfUnset_KeepsUserLogger()
        {
            object user = null, sdk = null;
            Logger.Instance.SetLogger(m => user = m, _ => { }, _ => { });

            Logger.Instance.SetLoggerIfUnset(m => sdk = m, _ => { }, _ => { });
            Logger.Instance.Info("x");

            Assert.NotNull(user);
            Assert.IsNull(sdk);
        }

        [Test]
        public void SetLoggerIfUnset_SetsWhenUnset()
        {
            Logger.Instance.SetLogger(null, null);
            object sdk = null;

            Logger.Instance.SetLoggerIfUnset(m => sdk = m, _ => { }, _ => { });
            Logger.Instance.Info("x");

            Assert.AreEqual("[<color=#19aaff>HeTuClient</color>] x", sdk);
        }

        [Test]
        public void NamedClient_LogsWithItsName()
        {
            object captured = null;
            Logger.Instance.SetLogger(m => captured = m, _ => { }, _ => { });
            using var client = new NamedClient("lobby");

            client.Close();

            Assert.AreEqual("lobby", client.Name);
            Assert.AreEqual("[<color=#19aaff>HeTuClient</color>:lobby] 主动调用了Close",
                captured);
        }

        [Test]
        public void UnnamedClient_KeepsDefaultTag()
        {
            object captured = null;
            Logger.Instance.SetLogger(m => captured = m, _ => { }, _ => { });
            using var client = new NamedClient(null);

            client.Close();

            Assert.IsNull(client.Name);
            Assert.AreEqual("[<color=#19aaff>HeTuClient</color>] 主动调用了Close", captured);
        }

        private sealed class NamedClient : HeTuClientBase
        {
            public NamedClient(string name) : base(name)
            {
            }

            protected override void ConnectCore(string url, System.Action onConnected,
                System.Action<byte[]> onMessage, System.Action<int, string> onClose,
                System.Action<string> onError)
            {
            }

            protected override void CloseCore()
            {
            }

            protected override void SendCore(byte[] data)
            {
            }
        }
    }
}
