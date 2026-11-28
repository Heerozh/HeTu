using System;
using System.Collections.Generic;
using System.Linq;
using HeTu;
using NUnit.Framework;

namespace Tests.HeTu
{
    // CheckAlive：在线时探活（只认它自己的回复；一个窗口一帧都没收到就判死）、Reconnecting 时立即
    // 重连（每个退避周期最多一次、不计入上限）、限频与合并、离开在线时等待方不挂起
    public sealed partial class SessionClientBaseTest
    {
        private static readonly TimeSpan ProbeTimeout = TimeSpan.FromSeconds(5);

        [Test]
        public void CheckAlive_Online_ReplyArrives_Alive()
        {
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1);
            session.Start();
            t1.RaiseConnected();

            var results = new List<CheckAliveResult>();
            session.CheckAlive(ProbeTimeout, results.Add);
            Assert.AreEqual(1, t1.ProbeCount);
            Assert.IsEmpty(results);

            t1.ReplyProbes();

            CollectionAssert.AreEqual(new[] { CheckAliveResult.Alive }, results);
            Assert.IsEmpty(t1.Calls, "探活不算用户的调用");
            Assert.AreEqual(HeTuSessionState.Ready, session.State);
        }

        [Test]
        public void CheckAlive_NothingArrivesForAWindow_DeadAndRestores()
        {
            var t1 = new FakeTransport("c1");
            var t2 = new FakeTransport("c2");
            var row = new TestComponent { ID = 1, Value = 5 };
            t1.RowResults[("id", 1L)] = row;
            t2.RowResults[("id", 1L)] = row;
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, t2);
            session.Start();
            t1.RaiseConnected();
            RowSubscription<TestComponent> sub = null;
            session.WatchRow<TestComponent>("id", 1L, null, s => sub = s, _ => { });

            var results = new List<CheckAliveResult>();
            session.CheckAlive(ProbeTimeout, results.Add);
            scheduler.Advance(TimeSpan.FromSeconds(4.9));
            Assert.IsEmpty(results);

            scheduler.Advance(TimeSpan.FromSeconds(0.2)); // 窗口到点，一帧都没收到

            CollectionAssert.AreEqual(new[] { CheckAliveResult.Connecting }, results);
            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
            Assert.IsTrue(sub.IsStale);
            scheduler.Advance(TimeSpan.FromSeconds(1));
            t2.RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            Assert.IsFalse(sub.IsStale, "判死之后走正常断线流程，订阅会恢复");
            sub.Dispose();
        }

        [Test]
        public void CheckAlive_StaleFramesOnlyAtStart_DeadAfterAboutTwoWindows()
        {
            // 回前台时，断线之前收到、积压着的旧帧在探活开始之后才派发：它们不能证明连接活着，最多
            // 多给一个窗口
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, new FakeTransport("c2"));
            session.Start();
            t1.RaiseConnected();

            var results = new List<CheckAliveResult>();
            session.CheckAlive(ProbeTimeout, results.Add);
            t1.SimulateFrames(3);

            scheduler.Advance(TimeSpan.FromSeconds(9.9));
            Assert.IsEmpty(results);
            scheduler.Advance(TimeSpan.FromSeconds(0.2));

            CollectionAssert.AreEqual(new[] { CheckAliveResult.Connecting }, results);
            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
        }

        [Test]
        public void CheckAlive_FramesKeepArrivingWithoutReply_DeadAtRequestTimeout()
        {
            // 发送协程还在推、接收协程已经停了的半死连接：一直有帧到，但探活永远不回
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, new FakeTransport("c2"));
            session.Start();
            t1.RaiseConnected();

            var results = new List<CheckAliveResult>();
            session.CheckAlive(ProbeTimeout, results.Add);
            for (var i = 0; i < 5; i++)
            {
                scheduler.Advance(TimeSpan.FromSeconds(4));
                t1.SimulateFrames();
                scheduler.Advance(TimeSpan.FromSeconds(1));
            }

            Assert.IsEmpty(results, "一直有帧到，25 秒时还没判死");
            scheduler.Advance(TimeSpan.FromSeconds(4));
            t1.SimulateFrames();
            scheduler.Advance(TimeSpan.FromSeconds(1)); // 30 秒 = requestTimeout

            CollectionAssert.AreEqual(new[] { CheckAliveResult.Connecting }, results);
        }

        [Test]
        public void CheckAlive_SocketNotOpen_DeadImmediately()
        {
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, new FakeTransport("c2"));
            session.Start();
            t1.RaiseConnected();
            t1.SimulateSilentDrop();

            var results = new List<CheckAliveResult>();
            session.CheckAlive(ProbeTimeout, results.Add);

            CollectionAssert.AreEqual(new[] { CheckAliveResult.Connecting }, results);
            Assert.AreEqual(0, t1.ProbeCount);
            scheduler.RunDue();
            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
        }

        [Test]
        public void CheckAlive_ProbeRejected_DeadImmediately()
        {
            var t1 = new FakeTransport("c1") { RejectProbes = true };
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, new FakeTransport("c2"));
            session.Start();
            t1.RaiseConnected();

            var results = new List<CheckAliveResult>();
            session.CheckAlive(ProbeTimeout, results.Add);

            CollectionAssert.AreEqual(new[] { CheckAliveResult.Connecting }, results);
            scheduler.RunDue();
            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
        }

        [Test]
        public void CheckAlive_CallsDuringProbe_MergeIntoTheNextProbe_AtLeast2sApart()
        {
            // 每个结果都来自这次调用之后才发出的探活；两次探活至少隔 2 秒（每帧都调也不会撞上服务端
            // 的收包频率上限）
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1);
            session.Start();
            t1.RaiseConnected();

            var first = new List<CheckAliveResult>();
            var second = new List<CheckAliveResult>();
            var third = new List<CheckAliveResult>();
            session.CheckAlive(ProbeTimeout, first.Add);
            session.CheckAlive(ProbeTimeout, second.Add); // 探活在途：合并到下一次
            t1.ReplyProbes();
            CollectionAssert.AreEqual(new[] { CheckAliveResult.Alive }, first);
            Assert.IsEmpty(second, "第二个调用要等它之后发出的探活");
            session.CheckAlive(ProbeTimeout, third.Add); // 间隔之内：也合并到下一次

            scheduler.Advance(TimeSpan.FromSeconds(1.9));
            Assert.AreEqual(1, t1.ProbeCount);
            scheduler.Advance(TimeSpan.FromSeconds(0.2));
            Assert.AreEqual(2, t1.ProbeCount);

            t1.ReplyProbes();
            CollectionAssert.AreEqual(new[] { CheckAliveResult.Alive }, second);
            CollectionAssert.AreEqual(new[] { CheckAliveResult.Alive }, third);
        }

        [Test]
        public void CheckAlive_SessionDisconnectsDuringProbe_WaitersGetConnecting()
        {
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, new FakeTransport("c2"));
            session.Start();
            t1.RaiseConnected();

            var results = new List<CheckAliveResult>();
            session.CheckAlive(ProbeTimeout, results.Add);
            t1.RaiseClosed("network");

            CollectionAssert.AreEqual(new[] { CheckAliveResult.Connecting }, results);
            scheduler.Advance(TimeSpan.FromSeconds(10));
            Assert.AreEqual(1, results.Count, "已结算的等待方不会再收到结果");
        }

        [Test]
        public void CheckAlive_CloseDuringProbe_WaitersGetNotRunning()
        {
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1);
            session.Start();
            t1.RaiseConnected();

            var results = new List<CheckAliveResult>();
            session.CheckAlive(ProbeTimeout, results.Add);
            session.Close();

            CollectionAssert.AreEqual(new[] { CheckAliveResult.NotRunning }, results);
        }

        [Test]
        public void CheckAlive_LateReplyAfterDead_HasNoEffect()
        {
            var t1 = new FakeTransport("c1");
            var t2 = new FakeTransport("c2");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, t2);
            session.Start();
            t1.RaiseConnected();

            var results = new List<CheckAliveResult>();
            session.CheckAlive(ProbeTimeout, results.Add);
            scheduler.Advance(ProbeTimeout);
            t1.ReplyProbes(); // 判死之后才到

            CollectionAssert.AreEqual(new[] { CheckAliveResult.Connecting }, results);
            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
        }

        [Test]
        public void CheckAlive_NotRunning()
        {
            var scheduler = new VirtualScheduler();
            var t1 = new FakeTransport("c1");
            var session = CreateVirtualSession(scheduler, t1);
            var results = new List<CheckAliveResult>();

            session.CheckAlive(ProbeTimeout, results.Add); // 还没 Start
            session.Start();
            t1.RaiseConnected();
            session.Close();
            session.CheckAlive(ProbeTimeout, results.Add);

            CollectionAssert.AreEqual(
                new[] { CheckAliveResult.NotRunning, CheckAliveResult.NotRunning }, results);
        }

        [Test]
        public void CheckAlive_WhileConnecting_DoesNothing()
        {
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1);
            session.Start();

            var results = new List<CheckAliveResult>();
            session.CheckAlive(ProbeTimeout, results.Add);
            scheduler.Advance(TimeSpan.FromSeconds(30));

            CollectionAssert.AreEqual(new[] { CheckAliveResult.Connecting }, results);
            Assert.AreEqual(0, t1.ProbeCount);
            Assert.AreEqual(1, t1.ConnectCount);
        }

        [Test]
        public void CheckAlive_RejectsNonPositiveTimeout()
        {
            var session = CreateVirtualSession(new VirtualScheduler(), new FakeTransport("c1"));
            Assert.Throws<ArgumentOutOfRangeException>(() =>
                session.CheckAlive(TimeSpan.Zero, _ => { }));
        }

        // ---------- Reconnecting：立即重连 ----------

        [Test]
        public void CheckAlive_Reconnecting_RetriesNow_OncePerBackoff_NotCounted()
        {
            var ts = Enumerable.Range(1, 4).Select(i => new FakeTransport($"c{i}")).ToArray();
            var scheduler = new VirtualScheduler();
            var session = CreateSlowBackoffSession(scheduler, ts);
            session.Start();
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("network"); // 失败 1，等 30 秒
            Assert.AreEqual(1, session.ConsecutiveFailures);

            var results = new List<CheckAliveResult>();
            session.CheckAlive(ProbeTimeout, results.Add);
            CollectionAssert.AreEqual(new[] { CheckAliveResult.Connecting }, results);
            Assert.AreEqual(0, ts[1].ConnectCount, "不在调用方的栈上起这一轮");
            scheduler.RunDue();
            Assert.AreEqual(1, ts[1].ConnectCount, "立即开始一轮");

            ts[1].RaiseClosed("still offline");
            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
            Assert.AreEqual(1, session.ConsecutiveFailures, "立即重连失败不计入上限");

            session.CheckAlive(ProbeTimeout, results.Add); // 同一个退避周期：不再立即重连
            scheduler.RunDue();
            Assert.AreEqual(0, ts[2].ConnectCount);

            scheduler.Advance(TimeSpan.FromSeconds(30)); // 计时器发起的一轮
            Assert.AreEqual(1, ts[2].ConnectCount);
            ts[2].RaiseClosed("still offline");
            Assert.AreEqual(2, session.ConsecutiveFailures);

            session.CheckAlive(ProbeTimeout, results.Add); // 新的退避周期：又可以立即重连一次
            scheduler.RunDue();
            Assert.AreEqual(1, ts[3].ConnectCount);
        }

        [Test]
        public void CheckAlive_InReconnectingStateChanged_StartsOnlyOneAttempt()
        {
            // 在 StateChanged(Reconnecting) 回调里调用：不能同时跑起两轮重连
            var ts = Enumerable.Range(1, 3).Select(i => new FakeTransport($"c{i}")).ToArray();
            var scheduler = new VirtualScheduler();
            var session = CreateSlowBackoffSession(scheduler, ts);
            session.StateChanged += state =>
            {
                if (state == HeTuSessionState.Reconnecting)
                    session.CheckAlive(ProbeTimeout, _ => { });
            };
            session.Start();
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("network");

            scheduler.RunDue();
            Assert.AreEqual(1, ts[1].ConnectCount);
            Assert.AreEqual(HeTuSessionState.Connecting, session.State);

            scheduler.Advance(TimeSpan.FromSeconds(31)); // 原来的退避计时器已经撤掉
            Assert.AreEqual(0, ts[2].ConnectCount, "这一轮还在进行时不能再起一轮");
        }

        [Test]
        public void CheckAlive_InFaultedEvent_DoesNotReenterFailureHandling()
        {
            // Faulted 事件在决定"重连还是终态"之前触发，这时状态还是 Ready：在里面调 CheckAlive
            // 不能重入失败处理、重复计数
            var t1 = new FakeTransport("c1");
            var t2 = new FakeTransport("c2");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, t2);
            var results = new List<CheckAliveResult>();
            session.Faulted += _ => session.CheckAlive(ProbeTimeout, results.Add);
            session.Start();
            t1.RaiseConnected();

            t1.RaiseClosed("network");
            scheduler.RunDue();

            Assert.AreEqual(1, session.ConsecutiveFailures);
            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
            CollectionAssert.AreEqual(new[] { CheckAliveResult.Connecting }, results);
            Assert.AreEqual(0, t1.ProbeCount);
        }

        // 退避固定 30 秒（不翻倍、不抖动），好区分"立即重连"和"计时器发起的重连"
        private static HeTuSessionClientBase CreateSlowBackoffSession(
            VirtualScheduler scheduler, FakeTransport[] transports)
        {
            var queue = new Queue<FakeTransport>(transports);
            return new HeTuSessionClientBase(
                () => queue.Dequeue(),
                scheduler,
                null,
                TimeSpan.FromSeconds(30),
                TimeSpan.FromSeconds(30),
                0,
                TimeSpan.FromSeconds(30));
        }
    }
}
