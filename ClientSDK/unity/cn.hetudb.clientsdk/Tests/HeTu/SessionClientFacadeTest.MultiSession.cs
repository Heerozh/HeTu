using System;
using System.Collections;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using HeTu;
using NUnit.Framework;
using UnityEngine.TestTools;

namespace Tests.HeTu
{
    // 门面：new 出来的会话、Dispose、开 Connect 前的 NotReady、属性作用到内核、CheckAlive、
    // Watch* 的取消令牌、转发的成员
    public sealed partial class SessionClientFacadeTest
    {
        [Test]
        public void NewSession_HasNameAndOwnsItsConnection()
        {
            using var session = new HeTuSessionClient("lobby");

            Assert.AreEqual("lobby", session.Name);
            Assert.IsNull(HeTuSessionClient.Instance.Name);
            Assert.AreEqual(HeTuSessionState.Stopped, session.State);
            Assert.AreNotSame(HeTuClient.Instance.SystemLocalCallbacks,
                session.SystemLocalCallbacks, "自带一条连接，不是 HeTuClient.Instance");
        }

        [UnityTest]
        public IEnumerator InstanceSession_ClosedWhenPlayModeExits() =>
            RunTask(InstanceSession_ClosedWhenPlayModeExitsAsync());

        private async Task InstanceSession_ClosedWhenPlayModeExitsAsync()
        {
            // Instance 是静态的，关了 Domain Reload 时会留到下一次 Play；而退出 Play 时逐帧驱动会清掉
            // 全部计时器（探活间隔、退避、下一拍的失败处理），留下来的内核就卡住了（CheckAlive 不返回、
            // 一直 Reconnecting）。和 new 出来的会话自动 Dispose 一样，退出 Play / 应用退出时要自动
            // Close。测试里用注入的令牌代替退出 Play
            var transport = new FakeTransport("c1");
            using var session = CreateSession(transport, new FakeScheduler());
            using var exit = new CancellationTokenSource();
            session.ExitTokenOverride = exit.Token;
            var connect = ToTask(session.Connect());
            transport.RaiseConnected();
            await connect;
            Assert.AreEqual(HeTuSessionState.Ready, session.State);

            exit.Cancel();

            Assert.AreEqual(HeTuSessionState.Stopped, session.State);
        }

        [Test]
        public void NewSession_RejectsEmptyName()
        {
            Assert.Throws<ArgumentException>(() => _ = new HeTuSessionClient(""));
            Assert.Throws<ArgumentException>(() => _ = new HeTuSessionClient((string)null));
        }

        [Test]
        public void BeforeConnect_CallAndWatch_ThrowNotReady()
        {
            using var session = new HeTuSessionClient("lobby");

            var call = Assert.Throws<HeTuNotReadyException>(() =>
                _ = session.CallSystem("chat"));
            Assert.AreEqual(HeTuSessionState.Stopped, call.State);
            Assert.Throws<HeTuNotReadyException>(() =>
                _ = session.WatchRow<TestComponent>("id", 1L));
            Assert.Throws<HeTuNotReadyException>(() =>
                _ = session.WatchRange<TestComponent>("id", 0, 9, 10));
            Assert.Throws<HeTuNotReadyException>(() =>
                _ = session.WatchTable<TestComponent>());
        }

        [UnityTest]
        public IEnumerator CheckAlive_BeforeConnect_IsNotRunning() =>
            RunTask(CheckAlive_BeforeConnect_IsNotRunningAsync());

        private async Task CheckAlive_BeforeConnect_IsNotRunningAsync()
        {
            using var session = new HeTuSessionClient("lobby");
            Assert.AreEqual(CheckAliveResult.NotRunning,
                await ToTask(session.CheckAlive()));
        }

        [Test]
        public void Dispose_MakesTheSessionUnusable()
        {
            var session = new HeTuSessionClient("lobby");
            session.Dispose();

            Assert.Throws<ObjectDisposedException>(() => _ = session.Connect("ws://x"));
            Assert.Throws<HeTuNotReadyException>(() => _ = session.CallSystem("chat"));
            Assert.Throws<ObjectDisposedException>(() => session.MaxReconnectAttempts = 0);
            Assert.Throws<ObjectDisposedException>(() =>
                session.QueueCallsWhileOffline = false);
            Assert.Throws<ObjectDisposedException>(() =>
                session.SetupPipeline(new List<MessageProcessLayer>()));
            Assert.DoesNotThrow(session.Dispose, "重复 Dispose 不抛");
        }

        [Test]
        public void InstanceDispose_IsStillClose_SessionStaysUsable()
        {
            // Instance 的 Dispose 与以前相同：等价于 Close，单件还能接着用
            var transport = new FakeTransport("c1");
            var session = CreateSession(transport, new FakeScheduler());
            session.Dispose();

            Assert.DoesNotThrow(() => session.MaxReconnectAttempts = 5);
        }

        [Test]
        public void Policies_AppliedToTheRunningCore()
        {
            var transport = new FakeTransport("c1");
            var core = new HeTuSessionClientBase(() => transport, new FakeScheduler(), null,
                TimeSpan.Zero);
            using var session = new HeTuSessionClient(core);

            session.MaxReconnectAttempts = 3;
            session.QueueCallsWhileOffline = false;

            Assert.AreEqual(3, core.MaxReconnectAttempts);
            Assert.IsFalse(core.QueueCallsWhileOffline);
            Assert.AreEqual(3, session.MaxReconnectAttempts);
        }

        [UnityTest]
        public IEnumerator CheckAlive_Online_Alive() => RunTask(CheckAlive_Online_AliveAsync());

        private async Task CheckAlive_Online_AliveAsync()
        {
            var transport = new FakeTransport("c1");
            using var session = CreateSession(transport, new FakeScheduler());
            var connect = ToTask(session.Connect());
            transport.RaiseConnected();
            await connect;

            var result = await ToTask(session.CheckAlive());

            Assert.AreEqual(CheckAliveResult.Alive, result);
            Assert.AreEqual(1, transport.ProbeCount);
        }

        [UnityTest]
        public IEnumerator WatchRow_AlreadyCanceledToken_CancelsWithoutSending() =>
            RunTask(WatchRow_AlreadyCanceledToken_CancelsWithoutSendingAsync());

        private async Task WatchRow_AlreadyCanceledToken_CancelsWithoutSendingAsync()
        {
            var transport = new FakeTransport("c1");
            transport.RowResults[("id", 1L)] = new TestComponent { ID = 1, Value = 1 };
            using var session = CreateSession(transport, new FakeScheduler());
            var connect = ToTask(session.Connect());
            transport.RaiseConnected();
            await connect;
            using var cts = new CancellationTokenSource();
            cts.Cancel();

            var watch = ToTask(session.WatchRow<TestComponent>("id", 1L,
                cancellationToken: cts.Token));

            Assert.CatchAsync<OperationCanceledException>(async () => await watch);
            Assert.IsEmpty(transport.WatchedGroups, "已取消的令牌：什么都不发");
        }

        [UnityTest]
        public IEnumerator WatchRow_CanceledBeforeReply_LateHandleIsDisposed() =>
            RunTask(WatchRow_CanceledBeforeReply_LateHandleIsDisposedAsync());

        private async Task WatchRow_CanceledBeforeReply_LateHandleIsDisposedAsync()
        {
            var transport = new FakeTransport("c1") { HoldWatches = true };
            transport.RowResults[("id", 1L)] = new TestComponent { ID = 1, Value = 1 };
            using var session = CreateSession(transport, new FakeScheduler());
            var connect = ToTask(session.Connect());
            transport.RaiseConnected();
            await connect;
            using var cts = new CancellationTokenSource();

            var watch = ToTask(session.WatchRow<TestComponent>("id", 1L,
                cancellationToken: cts.Token));
            cts.Cancel();
            // 在主线程上取消：同步上下文当场执行取消回调（别的线程上取消，比如 CancelAfter，才会晚一帧
            // 回到主线程）。多让两拍只是保险
            await Task.Yield();
            await Task.Yield();
            transport.ReleaseWatches();

            Assert.CatchAsync<OperationCanceledException>(async () => await watch);
            Assert.IsTrue(transport.LastIssuedRowCore.IsClosed,
                "晚到的结果没人要：核心关掉、退订，不交给已经关掉的界面");
        }

        [UnityTest]
        public IEnumerator WatchRow_TokenNotCanceled_DeliversHandle() =>
            RunTask(WatchRow_TokenNotCanceled_DeliversHandleAsync());

        private async Task WatchRow_TokenNotCanceled_DeliversHandleAsync()
        {
            var transport = new FakeTransport("c1");
            transport.RowResults[("id", 1L)] = new TestComponent { ID = 1, Value = 8 };
            using var session = CreateSession(transport, new FakeScheduler());
            var connect = ToTask(session.Connect());
            transport.RaiseConnected();
            await connect;
            using var cts = new CancellationTokenSource();

            using var sub = await ToTask(session.WatchRow<TestComponent>("id", 1L,
                cancellationToken: cts.Token));
            cts.Cancel(); // 结果已经到了：之后取消不影响句柄

            Assert.AreEqual(8, sub.Data.Value);
            Assert.IsFalse(sub.IsDisposed);
        }

        [Test]
        public void SetupPipeline_WhileRunning_Throws()
        {
            var transport = new FakeTransport("c1");
            var core = new HeTuSessionClientBase(() => transport, new FakeScheduler(), null,
                TimeSpan.Zero);
            using var session = new HeTuSessionClient(core);
            _ = session.Connect();

            Assert.Throws<InvalidOperationException>(() =>
                session.SetupPipeline(new List<MessageProcessLayer> { new JsonbLayer() }));
        }

        [Test]
        public void SetupPipeline_BeforeConnect_ConfiguresItsOwnConnection()
        {
            using var session = new HeTuSessionClient("lobby");

            Assert.DoesNotThrow(() =>
                session.SetupPipeline(new List<MessageProcessLayer> { new JsonbLayer() }));
        }

        [Test]
        public void OnCallRejected_ForwardsToItsOwnConnection()
        {
            using var session = new HeTuSessionClient("lobby");
            Action<string, string> handler = (_, _) => { };

            Assert.DoesNotThrow(() => session.OnCallRejected += handler);
            Assert.DoesNotThrow(() => session.OnCallRejected -= handler);
        }
    }
}
