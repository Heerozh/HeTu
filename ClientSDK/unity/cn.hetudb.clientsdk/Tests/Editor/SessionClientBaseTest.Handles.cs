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
    }
}
