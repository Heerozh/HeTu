using System;
using System.Linq;
using HeTu;
using NUnit.Framework;

namespace Tests.HeTu
{
    // 句柄失效的信号：会话失效、或者恢复时订阅已经不成立（行被删了）时，句柄要被 Dispose，
    // 只拿着句柄的代码能从 IsDisposed 看出来
    public sealed partial class SessionClientBaseTest
    {
        [Test]
        public void RestoreFindsRowDeleted_HandleIsDisposed_NotStaleForever()
        {
            // 以前恢复时发现行已经删了，核心只注销、不关闭：句柄 IsStale 一直是 true，Close 和
            // Faulted 也不会 Dispose 它
            var t1 = new FakeTransport("c1");
            var t2 = new FakeTransport("c2"); // 重连后这一行已经不在了
            t1.RowResults[("id", 1L)] = new TestComponent { ID = 1, Value = 1 };
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, t2);
            session.Start();
            t1.RaiseConnected();
            RowSubscription<TestComponent> sub = null;
            session.WatchRow<TestComponent>("id", 1L, null, s => sub = s, _ => { });
            var deleted = false;
            sub.OnDelete += _ => deleted = true;

            t1.RaiseClosed("network");
            scheduler.Advance(TimeSpan.FromSeconds(1));
            t2.RaiseConnected();

            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            Assert.IsTrue(deleted, "先照常推一次删除");
            Assert.IsTrue(sub.IsDisposed, "订阅已经不成立，句柄要被 Dispose");
            Assert.IsFalse(sub.IsStale);
        }

        [Test]
        public void Faulted_DisposesHandles_VisibleThroughIsDisposed()
        {
            var t1 = new FakeTransport("c1");
            t1.RowResults[("id", 1L)] = new TestComponent { ID = 1, Value = 1 };
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1);
            session.Start();
            t1.RaiseConnected();
            RowSubscription<TestComponent> sub = null;
            session.WatchRow<TestComponent>("id", 1L, null, s => sub = s, _ => { });
            Assert.IsFalse(sub.IsDisposed);

            t1.RaiseClosed("kicked", HeTuCloseCode.Kicked);

            Assert.AreEqual(HeTuSessionState.Faulted, session.State);
            Assert.IsTrue(sub.IsDisposed);
            Assert.IsFalse(sub.IsStale, "Dispose 之后 IsStale 恒为 false，只看它看不出失效");
        }

        // ---------- 撤回订阅的等待（门面的 CancellationToken 用它） ----------

        [Test]
        public void WaiterWithdrawnBeforeDispatch_NothingIsSent()
        {
            // 离线时打开面板又关掉：重连后不该再发这个订阅
            var t1 = new FakeTransport("c1");
            var t2 = new FakeTransport("c2");
            t2.RowResults[("owner", 9L)] = new TestComponent { ID = 1, Value = 1 };
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, t2);
            session.Start();
            t1.RaiseConnected();
            t1.RaiseClosed("network");

            var completed = false;
            var registration = session.WatchRow<TestComponent>("owner", 9L, null,
                _ => completed = true, _ => { });
            registration.Dispose();
            scheduler.Advance(TimeSpan.FromSeconds(1));
            t2.RaiseConnected();

            Assert.IsEmpty(t2.WatchedRows);
            Assert.IsFalse(completed);
        }

        [Test]
        public void OneOfTwoWaitersWithdrawn_TheOtherStillGetsAHandle()
        {
            var t1 = new FakeTransport("c1");
            var t2 = new FakeTransport("c2");
            t2.RowResults[("id", 1L)] = new TestComponent { ID = 1, Value = 4 };
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, t2);
            session.Start();
            t1.RaiseConnected();
            t1.RaiseClosed("network");

            var firstCompleted = false;
            RowSubscription<TestComponent> second = null;
            var first = session.WatchRow<TestComponent>("id", 1L, null,
                _ => firstCompleted = true, _ => { });
            session.WatchRow<TestComponent>("id", 1L, null, s => second = s, _ => { });
            first.Dispose();
            scheduler.Advance(TimeSpan.FromSeconds(1));
            t2.RaiseConnected();

            Assert.AreEqual(1, t2.WatchedRows.Count);
            Assert.IsFalse(firstCompleted);
            Assert.NotNull(second);
            Assert.AreEqual(4, second.Data.Value);
            second.Dispose();
        }

        [Test]
        public void WaiterWithdrawnWhileInFlight_CoreIsClosedWhenTheReplyArrives()
        {
            var t1 = new FakeTransport("c1") { HoldWatchCallbacks = true };
            t1.RowResults[("id", 1L)] = new TestComponent { ID = 1, Value = 1 };
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1);
            session.Start();
            t1.RaiseConnected();

            var completed = false;
            var registration = session.WatchRow<TestComponent>("id", 1L, null,
                _ => completed = true, _ => { });
            registration.Dispose();
            t1.ReleaseHeldWatches(false);

            Assert.IsFalse(completed);
            Assert.IsTrue(t1.LastIssuedSubscription.IsClosed, "没人要的核心立刻关掉、退订");
            t1.HoldWatchCallbacks = false;
            RowSubscription<TestComponent> again = null;
            session.WatchRow<TestComponent>("id", 1L, null, s => again = s, _ => { });
            Assert.AreEqual(2, t1.WatchedRows.Count, "会话没有登记那个没人要的核心");
            again.Dispose();
        }

        [Test]
        public void WaiterWithdrawnInFlight_ThenDisconnect_IsNotRedispatched()
        {
            var t1 = new FakeTransport("c1") { HoldWatchCallbacks = true };
            var t2 = new FakeTransport("c2");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, t2);
            session.Start();
            t1.RaiseConnected();

            var registration = session.WatchRow<TestComponent>("owner", 3L, null, _ => { },
                _ => { });
            registration.Dispose();
            t1.RaiseClosed("network");
            scheduler.Advance(TimeSpan.FromSeconds(1));
            t2.RaiseConnected();

            Assert.IsEmpty(t2.WatchedRows);
        }

        [Test]
        public void AlreadyCompletedWatch_RegistrationDisposeDoesNothing()
        {
            var t1 = new FakeTransport("c1");
            t1.RowResults[("id", 1L)] = new TestComponent { ID = 1, Value = 1 };
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1);
            session.Start();
            t1.RaiseConnected();

            RowSubscription<TestComponent> sub = null;
            var registration = session.WatchRow<TestComponent>("id", 1L, null,
                s => sub = s, _ => { });
            registration.Dispose(); // 结果已经到了：撤回不影响已发出的句柄

            Assert.NotNull(sub);
            Assert.IsFalse(sub.IsDisposed);
            sub.Dispose();
        }
    }
}
