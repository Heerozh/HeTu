using System;
using System.Collections.Generic;
using System.Linq;
using HeTu;
using NUnit.Framework;

namespace Tests.HeTu
{
    // HeTuClientBase 的探活请求（订阅一张没权限的核心表）和收到的帧计数
    [TestFixture]
    public sealed class ProbeTest
    {
        [Test]
        public void TrySendProbe_SubscribesConnectionIdZero_CompletesOnNullReply()
        {
            var client = ProbeClient.Connected();
            bool? replied = null;

            Assert.IsTrue(client.TrySendProbe(r => replied = r));
            var frame = client.Sent[^1];
            Assert.AreEqual("sub", frame[0]);
            Assert.AreEqual("Connection", frame[1]);
            Assert.AreEqual("get", frame[2]);
            Assert.AreEqual("id", frame[3]);
            Assert.AreEqual(0L, Convert.ToInt64(frame[4]));

            // 非 admin 连接：服务端在读库之前就被权限挡下，回 null
            client.Deliver(new object[] { "sub", null, null });

            Assert.AreEqual(true, replied);
            Assert.AreEqual(0, client.CountSent("unsub"));
        }

        [Test]
        public void TrySendProbe_UnexpectedSubscription_IsUnsubscribed()
        {
            var client = ProbeClient.Connected();
            bool? replied = null;
            client.TrySendProbe(r => replied = r);

            client.Deliver(new object[]
            {
                "sub", "Connection.id[0:None:1][:1]",
                new Dictionary<string, object> { ["id"] = 0L }
            });

            Assert.AreEqual(true, replied);
            Assert.AreEqual(1, client.CountSent("unsub"), "万一订上了要立刻退掉");
        }

        [Test]
        public void TrySendProbe_NotConnected_ReturnsFalseWithoutCallback()
        {
            var client = new ProbeClient();
            var called = false;

            Assert.IsFalse(client.TrySendProbe(_ => called = true));
            Assert.IsFalse(called);
            Assert.IsEmpty(client.Sent);
        }

        [Test]
        public void TrySendProbe_CanceledWhenClosed()
        {
            var client = ProbeClient.Connected();
            bool? replied = null;
            client.TrySendProbe(r => replied = r);

            client.Close();

            Assert.AreEqual(false, replied);
        }

        [Test]
        public void ReceivedFrames_CountsEveryFrameIncludingHandshake()
        {
            var client = new ProbeClient();
            Assert.AreEqual(0, client.ReceivedFrames);

            client.Open(); // 握手回复也算一帧
            Assert.AreEqual(1, client.ReceivedFrames);

            client.Deliver(new object[] { "updt", "Item.id[1:None:1][:1]", null });
            client.Deliver(new object[] { "rsp", "ok" });
            Assert.AreEqual(3, client.ReceivedFrames);
        }

        [Test]
        public void TrySendCallSystem_NotConnected_ReturnsFalseWithoutCallback()
        {
            var client = new ProbeClient();
            var called = false;

            Assert.IsFalse(client.TrySendCallSystem("login", Array.Empty<object>(),
                (_, _, _) => called = true));
            Assert.IsFalse(called);
        }

        [Test]
        public void TrySendCallSystem_LocalCallbackThrows_StillReportsSent()
        {
            // 发出之后才执行本地回调：它抛的异常只记日志，不能让会话把已发出的调用当成没发出去
            Logger.Instance.SetLogger(_ => { }, _ => { }, _ => { });
            var client = ProbeClient.Connected();
            client.SystemLocalCallbacks["login"] = _ => throw new InvalidOperationException();

            var sent = false;
            Assert.DoesNotThrow(() => sent = client.TrySendCallSystem("login",
                Array.Empty<object>(), (_, _, _) => { }));
            Assert.IsTrue(sent);
            Assert.AreEqual(1, client.CountSent("rpc"));
        }

        // 只有 JsonbLayer 的客户端，走真实的连接入口和握手；发出的帧包成 ["rsp", 帧] 再解码
        // （同 CompositeIndexGroupTest.FrameClient），收到的帧经 onMessage（会计数）交给客户端
        private sealed class ProbeClient : HeTuClientBase
        {
            private static readonly byte[] RspPrefix =
                { 0x92, 0xA3, (byte)'r', (byte)'s', (byte)'p' };

            private Action _onConnected;
            private Action<byte[]> _onMessage;

            public ProbeClient() =>
                SetupPipeline(new List<MessageProcessLayer> { new JsonbLayer() });

            public List<object[]> Sent { get; } = new();

            public static ProbeClient Connected()
            {
                var client = new ProbeClient();
                client.Open();
                return client;
            }

            public void Open()
            {
                ConnectSync("ws://test");
                _onConnected();
                _onMessage(Pipeline.Encode(Array.Empty<object>(), out _));
            }

            public void Deliver(object[] frame) =>
                _onMessage(Pipeline.Encode(frame, out _));

            public int CountSent(string command) =>
                Sent.Count(frame => (string)frame[0] == command);

            protected override void ConnectCore(string url, Action onConnected,
                Action<byte[]> onMessage, Action<int, string> onClose,
                Action<string> onError)
            {
                _onConnected = onConnected;
                _onMessage = onMessage;
            }

            protected override void CloseCore()
            {
            }

            protected override void SendCore(byte[] data)
            {
                var wrapped = RspPrefix.Concat(data).ToArray();
                var rsp = (object[])Pipeline.Decode(wrapped);
                if (((JsonObject)rsp[1]).ToUntyped() is object[] { Length: > 0 } frame)
                    Sent.Add(frame);
            }
        }
    }
}
