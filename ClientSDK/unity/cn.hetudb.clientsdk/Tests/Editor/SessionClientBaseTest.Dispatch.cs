using System;
using System.Linq;
using HeTu;
using NUnit.Framework;

namespace Tests.HeTu
{
    // 会话是 Ready、底层其实已经发不出去时的派发：没发出去的调用放回队列（或报 NotReady），
    // 并且走断线流程重连；发出去之后才被取消的报结果未知
    public sealed partial class SessionClientBaseTest
    {
        [Test]
        public void CallWhileSocketSilentlyDropped_IsNotSent_RequeuedAndReconnects()
        {
            // socket 已经不是 Open、关闭事件还没送到（关 Domain Reload 停 Play、移动端回前台那一帧）：
            // 底层会静默丢帧，调用要等 30 秒才报"结果未知"，界面提示"可能已生效"是错的
            var t1 = new FakeTransport("c1");
            var t2 = new FakeTransport("c2");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, t2);
            session.Start();
            t1.RaiseConnected();
            t1.SimulateSilentDrop();

            var done = false;
            Exception failure = null;
            session.CallSystem("A", Array.Empty<object>(), _ => done = true,
                ex => failure = ex);

            Assert.IsEmpty(t1.Calls, "socket 不是 Open 时不能派发");
            scheduler.RunDue();
            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
            scheduler.Advance(TimeSpan.FromSeconds(1));
            t2.RaiseConnected();
            CollectionAssert.AreEqual(new[] { "A" }, t2.Calls.Select(c => c.SystemName));
            Assert.IsTrue(done);
            Assert.IsNull(failure);
        }

        [Test]
        public void CallRejectedAtDispatch_IsRequeuedAndReconnects()
        {
            // client 缓存的状态已不是 Connected：调用当场被回绝、什么都没发。今天报
            // OperationCanceledException，也不触发重连
            var t1 = new FakeTransport("c1");
            var t2 = new FakeTransport("c2");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, t2);
            session.Start();
            t1.RaiseConnected();
            t1.CancelCallsAtDispatch = true;

            var done = false;
            Exception failure = null;
            session.CallSystem("A", Array.Empty<object>(), _ => done = true,
                ex => failure = ex);

            Assert.IsNull(failure, "没发出去的调用放回队列，不报失败");
            scheduler.RunDue();
            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
            scheduler.Advance(TimeSpan.FromSeconds(1));
            t2.RaiseConnected();
            CollectionAssert.AreEqual(new[] { "A" }, t2.Calls.Select(c => c.SystemName));
            Assert.IsTrue(done);
        }

        [Test]
        public void QueueOff_CallRejectedAtDispatch_ThrowsNotReadyAndReconnects()
        {
            var t1 = new FakeTransport("c1");
            var t2 = new FakeTransport("c2");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, t2);
            session.QueueCallsWhileOffline = false;
            session.Start();
            t1.RaiseConnected();
            t1.CancelCallsAtDispatch = true;

            Assert.Throws<HeTuNotReadyException>(() =>
                session.CallSystem("A", Array.Empty<object>(), _ => { }, _ => { }));

            scheduler.RunDue();
            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
            scheduler.Advance(TimeSpan.FromSeconds(1));
            t2.RaiseConnected();
            Assert.IsEmpty(t2.Calls, "报了 NotReady 的调用不会在重连后发出");
        }

        [Test]
        public void CallCanceledAfterSending_ReportsUnknownAndReconnects()
        {
            // 调用已经发出去，之后被底层取消（有人直接关了 client）：可能已经生效，报结果未知
            var t1 = new FakeTransport("c1") { HoldCallsOpen = true };
            var t2 = new FakeTransport("c2");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, t2);
            session.Start();
            t1.RaiseConnected();

            Exception failure = null;
            session.CallSystem("A", Array.Empty<object>(), _ => { }, ex => failure = ex);
            t1.ReleaseHeldCalls(CallOutcome.Canceled);
            scheduler.RunDue();

            Assert.IsInstanceOf<CallOutcomeUnknownException>(failure);
            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
        }

        [Test]
        public void WatchWhileSocketSilentlyDropped_IsNotDispatched_SentAfterReconnect()
        {
            var t1 = new FakeTransport("c1");
            var t2 = new FakeTransport("c2");
            t2.RowResults[("id", 1L)] = new TestComponent { ID = 1, Value = 3 };
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, t2);
            session.Start();
            t1.RaiseConnected();
            t1.SimulateSilentDrop();

            RowSubscription<TestComponent> sub = null;
            session.WatchRow<TestComponent>("id", 1L, null, s => sub = s, _ => { });

            Assert.IsEmpty(t1.WatchedRows, "socket 不是 Open 时不能派发订阅");
            scheduler.RunDue();
            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
            scheduler.Advance(TimeSpan.FromSeconds(1));
            t2.RaiseConnected();
            Assert.NotNull(sub);
            sub.Dispose();
        }

        [Test]
        public void CallFromReadyStateChanged_GoesAfterQueuedCalls()
        {
            // 进 Ready 时先切状态、再发排队的调用：StateChanged(Ready) 回调里发的调用不能插到排队的
            // 调用前面（离线时排了 buy_item，回调里发 refresh_inventory，要先 buy 后 refresh）
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1);
            session.StateChanged += s =>
            {
                if (s == HeTuSessionState.Ready)
                    session.CallSystem("from_ready_handler", Array.Empty<object>(), _ => { },
                        _ => { });
            };
            session.Start();
            session.CallSystem("queued_1", Array.Empty<object>(), _ => { }, _ => { });
            session.CallSystem("queued_2", Array.Empty<object>(), _ => { }, _ => { });
            t1.RaiseConnected();

            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            CollectionAssert.AreEqual(new[] { "queued_1", "queued_2", "from_ready_handler" },
                t1.Calls.Select(c => c.SystemName));
        }

        [Test]
        public void CallWhileReady_WithEmptyQueue_IsSentRightAway()
        {
            // 队列是空的：照旧当场发出
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1);
            session.Start();
            t1.RaiseConnected();

            session.CallSystem("now", Array.Empty<object>(), _ => { }, _ => { });

            CollectionAssert.AreEqual(new[] { "now" }, t1.Calls.Select(c => c.SystemName));
        }
    }
}
