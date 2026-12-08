using System;
using System.Collections.Generic;
using System.Linq;
using HeTu;
using NUnit.Framework;

namespace Tests.HeTu
{
    // Ready 之后每一轮重连的时限：连接 + 登录受 attemptTimeout（门面的 connectTimeout）限制，
    // 每个恢复请求受 requestTimeout 限制。以前一轮卡在握手、登录或恢复订阅上就一直卡着
    public sealed partial class SessionClientBaseTest
    {
        private static readonly TimeSpan AttemptTimeout = TimeSpan.FromSeconds(10);

        [Test]
        public void ReconnectStuckInConnecting_TimesOutAndRetries()
        {
            var ts = Enumerable.Range(1, 3).Select(i => new FakeTransport($"c{i}")).ToArray();
            var scheduler = new VirtualScheduler();
            var session = CreateLimitedSession(scheduler, ts);
            session.Start();
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("network");

            scheduler.Advance(TimeSpan.FromSeconds(1)); // 第二轮开始，卡在 Connecting
            Assert.AreEqual(HeTuSessionState.Connecting, session.State);
            scheduler.Advance(AttemptTimeout);

            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
            Assert.AreEqual(2, session.ConsecutiveFailures);
            Assert.IsFalse(ts[1].IsConnected, "超时的那一轮要关掉");
            scheduler.Advance(TimeSpan.FromSeconds(1));
            Assert.AreEqual(1, ts[2].ConnectCount, "超时之后照常退避重连");
        }

        [Test]
        public void ReconnectStuckInBootstrap_TimesOutAndRetries()
        {
            // 登录卡住（比如在等另一个会话）：超时是临时失败，照常重连，不能当成"永久拒绝"进 Faulted
            var ts = Enumerable.Range(1, 3).Select(i => new FakeTransport($"c{i}")).ToArray();
            var scheduler = new VirtualScheduler();
            var logins = 0;
            var session = CreateLimitedSession(scheduler, ts, _ =>
            {
                logins++;
                return logins == 2 ? new Promise().Future : Future.Completed;
            });
            session.Start();
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("network");
            scheduler.Advance(TimeSpan.FromSeconds(1));
            ts[1].RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Bootstrapping, session.State);

            scheduler.Advance(AttemptTimeout);

            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
            scheduler.Advance(TimeSpan.FromSeconds(1));
            ts[2].RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Ready, session.State);
        }

        [Test]
        public void FirstConnect_IsNotLimitedByAttemptTimeout()
        {
            // 首次连接的时限由门面的 WaitForReady 管（到点 Close、抛 TimeoutException），内核不挂
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateLimitedSession(scheduler, new[] { t1 });
            session.Start();

            scheduler.Advance(TimeSpan.FromSeconds(60));

            Assert.AreEqual(HeTuSessionState.Connecting, session.State);
        }

        [Test]
        public void RestoreStuck_TimesOutAndRetries()
        {
            // 恢复请求是一个接一个发的、不设总时限；每个请求受 requestTimeout 限制
            var t1 = new FakeTransport("c1");
            var t2 = new FakeTransport("c2") { HoldWatchCallbacks = true };
            var t3 = new FakeTransport("c3");
            var row = new TestComponent { ID = 1, Value = 1 };
            t1.RowResults[("id", 1L)] = row;
            t2.RowResults[("id", 1L)] = row;
            t3.RowResults[("id", 1L)] = row;
            var scheduler = new VirtualScheduler();
            var session = CreateLimitedSession(scheduler, new[] { t1, t2, t3 });
            session.Start();
            t1.RaiseConnected();
            RowSubscription<TestComponent> sub = null;
            session.WatchRow<TestComponent>("id", 1L, null, s => sub = s, _ => { });
            Assert.NotNull(sub);

            t1.RaiseClosed("network");
            scheduler.Advance(TimeSpan.FromSeconds(1));
            t2.RaiseConnected();
            Assert.AreEqual(HeTuSessionState.RestoringSubscriptions, session.State);

            scheduler.Advance(TimeSpan.FromSeconds(30));

            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
            scheduler.Advance(TimeSpan.FromSeconds(1));
            t3.RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            Assert.IsFalse(sub.IsStale);
            sub.Dispose();
        }

        [Test]
        public void PreviousAttemptTimer_DoesNotFailTheNextAttempt()
        {
            // 每一轮的计时器只管自己这一轮：第二轮很快就断了，它的计时器不能在第三轮里到点把第三轮
            // 失败掉；第三轮按自己的计时器到点
            var ts = Enumerable.Range(1, 4).Select(i => new FakeTransport($"c{i}")).ToArray();
            var scheduler = new VirtualScheduler();
            var session = CreateLimitedSession(scheduler, ts);
            session.Start();
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("network"); // t = 0

            scheduler.Advance(TimeSpan.FromSeconds(1)); // t = 1：第二轮，计时器到 11
            ts[1].RaiseClosed("network");
            scheduler.Advance(TimeSpan.FromSeconds(1)); // t = 2：第三轮，计时器到 12
            Assert.AreEqual(HeTuSessionState.Connecting, session.State);

            scheduler.Advance(TimeSpan.FromSeconds(9.5)); // t = 11.5
            Assert.AreEqual(HeTuSessionState.Connecting, session.State,
                "上一轮的计时器不能失败这一轮");
            Assert.AreEqual(2, session.ConsecutiveFailures);

            scheduler.Advance(TimeSpan.FromSeconds(1)); // t = 12.5
            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
            Assert.AreEqual(3, session.ConsecutiveFailures);
        }

        private static HeTuSessionClientBase CreateLimitedSession(
            VirtualScheduler scheduler,
            FakeTransport[] transports,
            HeTuSessionBootstrap bootstrap = null)
        {
            var queue = new Queue<FakeTransport>(transports);
            return new HeTuSessionClientBase(
                () => queue.Dequeue(),
                scheduler,
                bootstrap,
                TimeSpan.FromSeconds(1),
                TimeSpan.FromSeconds(1),
                0,
                TimeSpan.FromSeconds(30),
                attemptTimeout: AttemptTimeout);
        }
    }
}
