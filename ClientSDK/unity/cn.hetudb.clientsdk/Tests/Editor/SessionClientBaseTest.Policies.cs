using System;
using System.Collections.Generic;
using System.Linq;
using HeTu;
using NUnit.Framework;

namespace Tests.HeTu
{
    // 两个运行时策略：重连上限可以随时改；离线时调用是排队还是当场报 HeTuNotReadyException。
    // 以及会话不在运行时，调用和订阅同步抛 HeTuNotReadyException
    public sealed partial class SessionClientBaseTest
    {
        // ---------- MaxReconnectAttempts / ConsecutiveFailures ----------

        [Test]
        public void MaxReconnectAttempts_CanBeRaisedAndAppliedWhileRunning()
        {
            var ts = Enumerable.Range(1, 5).Select(i => new FakeTransport($"c{i}")).ToArray();
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSessionWith(scheduler, ts, maxReconnectAttempts: 2);
            session.Start();
            ts[0].RaiseConnected();

            ts[0].RaiseClosed("network"); // 失败 1
            Assert.AreEqual(1, session.ConsecutiveFailures);
            session.MaxReconnectAttempts = 3; // 上限 2 的话下一次失败就终态

            scheduler.Advance(TimeSpan.FromSeconds(1));
            ts[1].RaiseClosed("network"); // 失败 2
            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);

            scheduler.Advance(TimeSpan.FromSeconds(1));
            ts[2].RaiseClosed("network"); // 失败 3 ≥ 3
            Assert.AreEqual(HeTuSessionState.Faulted, session.State);
        }

        [Test]
        public void MaxReconnectAttempts_LoweredBelowCount_NextFailureIsTerminal()
        {
            // 改上限不清零计数：对局里断了很久（计数已经很大），回大厅改回有限次，下一次失败就终态
            var ts = Enumerable.Range(1, 6).Select(i => new FakeTransport($"c{i}")).ToArray();
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSessionWith(scheduler, ts, maxReconnectAttempts: 0);
            session.Start();
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("network");
            for (var i = 1; i <= 3; i++)
            {
                scheduler.Advance(TimeSpan.FromSeconds(1));
                ts[i].RaiseClosed("network");
            }

            Assert.AreEqual(4, session.ConsecutiveFailures);
            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);

            session.MaxReconnectAttempts = 2;
            scheduler.Advance(TimeSpan.FromSeconds(1));
            ts[4].RaiseClosed("network");

            Assert.AreEqual(HeTuSessionState.Faulted, session.State);
        }

        [Test]
        public void ConsecutiveFailures_ResetsOnReady()
        {
            var ts = Enumerable.Range(1, 3).Select(i => new FakeTransport($"c{i}")).ToArray();
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSessionWith(scheduler, ts);
            session.Start();
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("network");
            scheduler.Advance(TimeSpan.FromSeconds(1));
            ts[1].RaiseClosed("network");
            Assert.AreEqual(2, session.ConsecutiveFailures);

            scheduler.Advance(TimeSpan.FromSeconds(1));
            ts[2].RaiseConnected();

            Assert.AreEqual(0, session.ConsecutiveFailures);
        }

        [Test]
        public void NegativeMaxReconnectAttempts_MeansUnlimited()
        {
            // 与以前相同：只有正数才是上限
            var ts = Enumerable.Range(1, 5).Select(i => new FakeTransport($"c{i}")).ToArray();
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSessionWith(scheduler, ts, maxReconnectAttempts: -1);
            session.Start();
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("network");
            for (var i = 1; i <= 3; i++)
            {
                scheduler.Advance(TimeSpan.FromSeconds(1));
                ts[i].RaiseClosed("network");
            }

            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
        }

        // ---------- QueueCallsWhileOffline ----------

        [Test]
        public void QueueCallsWhileOfflineFalse_ThrowsNotReadyWhileReconnecting()
        {
            var t1 = new FakeTransport("c1");
            var t2 = new FakeTransport("c2");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, t2);
            session.QueueCallsWhileOffline = false;
            session.Start();
            t1.RaiseConnected();
            t1.RaiseClosed("network");

            var ex = Assert.Throws<HeTuNotReadyException>(() =>
                session.CallSystem("chat", Array.Empty<object>(), _ => { }, _ => { }));
            Assert.AreEqual(HeTuSessionState.Reconnecting, ex.State);

            scheduler.Advance(TimeSpan.FromSeconds(1));
            t2.RaiseConnected();
            Assert.IsEmpty(t2.Calls, "报了 NotReady 的调用保证没发出去");
        }

        [Test]
        public void QueueCallsWhileOfflineFalse_ThrowsNotReadyWhileFirstConnecting()
        {
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1);
            session.QueueCallsWhileOffline = false;
            session.Start();

            Assert.Throws<HeTuNotReadyException>(() =>
                session.CallSystem("chat", Array.Empty<object>(), _ => { }, _ => { }));
        }

        [Test]
        public void QueueCallsWhileOfflineFalse_QueuesDuringBootstrap_AndSendsOnReady()
        {
            // Bootstrapping / RestoringSubscriptions 时连接已经通了、马上 Ready，不算离线
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var login = new Promise();
            var session = CreateVirtualSessionWith(scheduler, new[] { t1 },
                bootstrap: _ => login.Future);
            session.QueueCallsWhileOffline = false;
            session.Start();
            t1.RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Bootstrapping, session.State);

            var done = false;
            session.CallSystem("chat", Array.Empty<object>(), _ => done = true, _ => { });
            login.TryComplete();

            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            CollectionAssert.AreEqual(new[] { "chat" }, t1.Calls.Select(c => c.SystemName));
            Assert.IsTrue(done);
        }

        [Test]
        public void QueueCallsWhileOfflineFalse_QueuedDuringFailedAttempt_FailsNotReady()
        {
            // Ready 过之后某一轮在 bootstrap 期间断了：这一轮排进去的调用没发出去，报 NotReady
            var t1 = new FakeTransport("c1");
            var t2 = new FakeTransport("c2");
            var scheduler = new VirtualScheduler();
            var logins = new Queue<Promise>(new[] { new Promise(), new Promise() });
            var current = (Promise)null;
            var session = CreateVirtualSessionWith(scheduler, new[] { t1, t2 },
                bootstrap: _ =>
                {
                    current = logins.Dequeue();
                    return current.Future;
                });
            session.QueueCallsWhileOffline = false;
            session.Start();
            t1.RaiseConnected();
            current.TryComplete();
            t1.RaiseClosed("network");
            scheduler.Advance(TimeSpan.FromSeconds(1));
            t2.RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Bootstrapping, session.State);

            Exception failure = null;
            session.CallSystem("chat", Array.Empty<object>(), _ => { }, ex => failure = ex);
            t2.RaiseClosed("network");

            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
            Assert.IsInstanceOf<HeTuNotReadyException>(failure);
            Assert.IsEmpty(t2.Calls);
        }

        [Test]
        public void QueueCallsWhileOffline_SwitchedOffWhileOffline_FailsQueuedCalls()
        {
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, new FakeTransport("c2"));
            session.Start();
            t1.RaiseConnected();
            t1.RaiseClosed("network");
            Exception failure = null;
            session.CallSystem("chat", Array.Empty<object>(), _ => { }, ex => failure = ex);
            Assert.IsNull(failure, "默认排队");

            session.QueueCallsWhileOffline = false;

            Assert.IsInstanceOf<HeTuNotReadyException>(failure);
        }

        [Test]
        public void QueueCallsWhileOffline_SwitchedOffInReadyHandler_KeepsQueuedCalls()
        {
            // 在 StateChanged(Ready) 里改成 false：队列马上就发，不该报错
            var t1 = new FakeTransport("c1");
            var t2 = new FakeTransport("c2");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, t2);
            session.Start();
            t1.RaiseConnected();
            t1.RaiseClosed("network");
            Exception failure = null;
            session.CallSystem("chat", Array.Empty<object>(), _ => { }, ex => failure = ex);
            session.StateChanged += state =>
            {
                if (state == HeTuSessionState.Ready)
                    session.QueueCallsWhileOffline = false;
            };

            scheduler.Advance(TimeSpan.FromSeconds(1));
            t2.RaiseConnected();

            Assert.IsNull(failure);
            CollectionAssert.AreEqual(new[] { "chat" }, t2.Calls.Select(c => c.SystemName));
        }

        [Test]
        public void QueueCallsWhileOfflineFalse_WatchesStillQueue()
        {
            // 订阅不受这个开关影响：Loading 到连上为止
            var t1 = new FakeTransport("c1");
            var t2 = new FakeTransport("c2");
            t2.RowResults[("id", 1L)] = new TestComponent { ID = 1, Value = 7 };
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, t2);
            session.QueueCallsWhileOffline = false;
            session.Start();
            t1.RaiseConnected();
            t1.RaiseClosed("network");

            RowSubscription<TestComponent> sub = null;
            session.WatchRow<TestComponent>("id", 1L, null, s => sub = s, _ => { });
            Assert.IsNull(sub);

            scheduler.Advance(TimeSpan.FromSeconds(1));
            t2.RaiseConnected();

            Assert.NotNull(sub);
            Assert.AreEqual(7, sub.Data.Value);
            sub.Dispose();
        }

        // ---------- 会话不在运行 ----------

        [Test]
        public void AfterClose_CallAndWatch_ThrowNotReady()
        {
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1);
            session.Start();
            t1.RaiseConnected();
            session.Close();

            var call = Assert.Throws<HeTuNotReadyException>(() =>
                session.CallSystem("chat", Array.Empty<object>(), _ => { }, _ => { }));
            Assert.AreEqual(HeTuSessionState.Stopped, call.State);
            Assert.Throws<HeTuNotReadyException>(() =>
                session.WatchRow<TestComponent>("id", 1L, null, _ => { }, _ => { }));
            Assert.Throws<HeTuNotReadyException>(() =>
                session.WatchRange<TestComponent>("id", 0, 9, 10, null, _ => { }, _ => { }));
            Assert.Throws<HeTuNotReadyException>(() =>
                session.WatchTable<TestComponent>(null, _ => { }, _ => { }));
        }

        [Test]
        public void AfterFaulted_CallThrowsNotReadyWithFaultedState()
        {
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1);
            session.Start();
            t1.RaiseClosed("bad url"); // 首次 Ready 前 → Faulted

            var ex = Assert.Throws<HeTuNotReadyException>(() =>
                session.CallSystem("chat", Array.Empty<object>(), _ => { }, _ => { }));
            Assert.AreEqual(HeTuSessionState.Faulted, ex.State);
            Assert.IsInstanceOf<InvalidOperationException>(ex);
        }

        [Test]
        public void QueueCallsWhileOfflineFalse_QueuedDuringAttemptThatFaults_FailsNotReadyWithCause()
        {
            // 这一轮以 Faulted 结束（Ready 过之后 bootstrap 被永久拒绝，比如票据过期）：这一轮排进去
            // 的调用同样没发出去，报 NotReady、原因放 InnerException，不能报成登录那次的异常
            var t1 = new FakeTransport("c1");
            var t2 = new FakeTransport("c2");
            var scheduler = new VirtualScheduler();
            var logins = new Queue<Promise>(new[] { new Promise(), new Promise() });
            var current = (Promise)null;
            var session = CreateVirtualSessionWith(scheduler, new[] { t1, t2 },
                bootstrap: _ =>
                {
                    current = logins.Dequeue();
                    return current.Future;
                });
            session.QueueCallsWhileOffline = false;
            session.Start();
            t1.RaiseConnected();
            current.TryComplete();
            t1.RaiseClosed("network");
            scheduler.Advance(TimeSpan.FromSeconds(1));
            t2.RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Bootstrapping, session.State);

            Exception failure = null;
            session.CallSystem("chat", Array.Empty<object>(), _ => { }, ex => failure = ex);
            var rejected = new HeTuCallFailedException("login", "STALE_TICKET");
            current.TryFail(rejected);

            Assert.AreEqual(HeTuSessionState.Faulted, session.State);
            Assert.IsInstanceOf<HeTuNotReadyException>(failure);
            Assert.AreEqual(HeTuSessionState.Faulted, ((HeTuNotReadyException)failure).State);
            Assert.AreSame(rejected, failure.InnerException);
            Assert.IsEmpty(t2.Calls);
        }

        [Test]
        public void QueuedCall_SessionFaults_FailsNotReadyWithCause()
        {
            // 默认模式也一样：排着队、没发出去的调用在会话进 Faulted 时报 NotReady，原因放
            // InnerException（以前报的是那次失败本身的异常）
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1);
            session.Start();
            Exception failure = null;
            session.CallSystem("chat", Array.Empty<object>(), _ => { }, ex => failure = ex);
            t1.RaiseClosed("bad url"); // 首次 Ready 前 → Faulted

            Assert.AreEqual(HeTuSessionState.Faulted, session.State);
            Assert.IsInstanceOf<HeTuNotReadyException>(failure);
            Assert.AreEqual(HeTuSessionState.Faulted, ((HeTuNotReadyException)failure).State);
            Assert.IsNotNull(failure.InnerException);
            Assert.IsEmpty(t1.Calls);
        }

        [Test]
        public void QueuedCall_FirstConnectTimesOut_FailsNotReadyWithTimeout()
        {
            // 首次连接超时（SDK 自己 Close）：排着队的调用没发出去，报 NotReady，原因是那个超时
            var t1 = new FakeTransport("c1"); // 一直连不上
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1);
            session.Start();
            var connect = session.WaitForReady(TimeSpan.FromSeconds(5));
            Exception failure = null;
            session.CallSystem("chat", Array.Empty<object>(), _ => { }, ex => failure = ex);

            scheduler.Advance(TimeSpan.FromSeconds(5));

            Assert.IsTrue(connect.IsFailed);
            Assert.IsInstanceOf<HeTuNotReadyException>(failure);
            Assert.IsInstanceOf<TimeoutException>(failure.InnerException);
            Assert.IsEmpty(t1.Calls);
        }

        [Test]
        public void QueuedCall_UserCloses_FailsCanceled()
        {
            // 用户自己 Close：排着队的调用仍报取消
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1);
            session.Start();
            Exception failure = null;
            session.CallSystem("chat", Array.Empty<object>(), _ => { }, ex => failure = ex);

            session.Close();

            Assert.IsInstanceOf<OperationCanceledException>(failure);
            Assert.IsEmpty(t1.Calls);
        }

        private static HeTuSessionClientBase CreateVirtualSessionWith(
            VirtualScheduler scheduler,
            FakeTransport[] transports,
            HeTuSessionBootstrap bootstrap = null,
            int maxReconnectAttempts = 0)
        {
            var queue = new Queue<FakeTransport>(transports);
            return new HeTuSessionClientBase(
                () => queue.Dequeue(),
                scheduler,
                bootstrap,
                TimeSpan.FromSeconds(1),
                TimeSpan.FromSeconds(1),
                maxReconnectAttempts,
                TimeSpan.FromSeconds(30));
        }
    }
}
