using System;
using System.Collections.Generic;
using System.Linq;
using HeTu;
using NUnit.Framework;

namespace Tests.HeTu
{
    // 失败处理的时序：断线清理期间回调用户、派发途中触发失败、计时器的归属
    public sealed partial class SessionClientBaseTest
    {
        [Test]
        public void CallIssuedInUnknownCallback_IsQueuedForTheNextConnection()
        {
            // 请求超时判定连接不通、会话自己关连接时，client 还是 Connected：在途调用 A 的
            // CallOutcomeUnknownException 回调里再发的调用 B 不能发进这条快死的连接（发进去就
            // 被清掉，await 永远不返回，它的计时器 30 秒后还会把重连好的连接拆掉）
            var t1 = new FakeTransport("c1") { HoldCallsOpen = true };
            var t2 = new FakeTransport("c2");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, t2);
            session.Start();
            t1.RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Ready, session.State);

            var bDone = false;
            Exception bFailure = null;
            session.CallSystem("A", Array.Empty<object>(), _ => { }, ex =>
            {
                if (ex is CallOutcomeUnknownException)
                    session.CallSystem("B", Array.Empty<object>(), _ => bDone = true,
                        e => bFailure = e);
            });

            scheduler.Advance(TimeSpan.FromSeconds(30)); // A 的请求超时
            CollectionAssert.AreEqual(new[] { "A" }, t1.Calls.Select(c => c.SystemName),
                "B 不能发进正在被拆掉的连接");
            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);

            scheduler.Advance(TimeSpan.FromSeconds(1)); // 退避 1 秒后重连
            t2.RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            CollectionAssert.AreEqual(new[] { "B" }, t2.Calls.Select(c => c.SystemName));
            Assert.IsTrue(bDone);
            Assert.IsNull(bFailure);

            scheduler.Advance(TimeSpan.FromSeconds(60));
            Assert.AreEqual(HeTuSessionState.Ready, session.State,
                "不能有残留的计时器把健康的连接拆掉");
            Assert.IsTrue(t2.IsConnected);
        }

        [Test]
        public void FailureDuringReadyFlush_DoesNotRaiseReady()
        {
            // 连上后派发排队的订阅时底层当场回绝（物理层其实已断），会话进入重连：这时不能再
            // 触发 Ready，否则 await Connect() 会在会话已经不是 Ready 时正常返回
            var t1 = new FakeTransport("c1") { CancelWatchDispatch = true };
            var t2 = new FakeTransport("c2");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, t2);
            var readyCount = 0;
            session.Ready += () => readyCount++;
            session.WatchRow<TestComponent>("id", 1L, null, _ => { }, _ => { });

            session.Start();
            t1.RaiseConnected();

            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
            Assert.AreEqual(0, readyCount);
        }

        [Test]
        public void UnserializableCall_FailsAloneWithoutGhostTimer()
        {
            // 参数没法序列化：编码时就抛，什么都没发出去。只让这一个调用失败；不能留下 30 秒
            // 后误杀连接的计时器
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1);
            session.Start();
            t1.RaiseConnected();

            var boom = new InvalidOperationException("cannot serialize");
            t1.ThrowOnCall = boom;
            Exception failure = null;
            Assert.DoesNotThrow(() =>
                session.CallSystem("bad", new object[] { new object() }, _ => { },
                    ex => failure = ex));
            Assert.AreSame(boom, failure);

            t1.ThrowOnCall = null;
            scheduler.Advance(TimeSpan.FromSeconds(60));
            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            Assert.IsTrue(t1.IsConnected);
        }

        [Test]
        public void UnserializableWatch_FailsAloneWithoutGhostInFlight()
        {
            // 订阅也一样：派发时当场抛（参数没法序列化、同一 id 已用别的类型订过）就是什么都没发出去，
            // 只让这一个订阅失败、经回调报。不能留成"在途"：30 秒后它的超时会拆掉健康的连接，之后每次
            // Ready 重新派发又抛，会话在 Ready 和 Reconnecting 之间来回转
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, new FakeTransport("c2"));
            session.Start();
            t1.RaiseConnected();

            var boom = new InvalidOperationException("cannot serialize");
            t1.ThrowOnWatch = boom;
            Exception failure = null;
            Assert.DoesNotThrow(() =>
                session.WatchRow<TestComponent>("owner", new object(), null, _ => { },
                    ex => failure = ex));
            Assert.AreSame(boom, failure);

            t1.ThrowOnWatch = null;
            scheduler.Advance(TimeSpan.FromSeconds(60));
            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            Assert.IsTrue(t1.IsConnected);
        }

        [Test]
        public void UnserializableQueuedWatch_FailsAlone_FirstConnectStillReady()
        {
            // 连上之前排进去的订阅，到 Ready 派发时才抛：只让它自己失败，首次连接照样 Ready、
            // Ready 事件照样触发（以前 await Connect() 永远不返回，会话每秒重连一次）
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, t1, new FakeTransport("c2"));
            var readyEvents = 0;
            session.Ready += () => readyEvents++;
            session.Start();

            Exception failure = null;
            session.WatchRange<TestComponent>("owner", new object(), new object(), 10, null,
                _ => { }, ex => failure = ex);
            var boom = new InvalidOperationException("cannot serialize");
            t1.ThrowOnWatch = boom;
            t1.RaiseConnected();

            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            Assert.AreEqual(1, readyEvents);
            Assert.AreSame(boom, failure);

            t1.ThrowOnWatch = null;
            scheduler.Advance(TimeSpan.FromSeconds(60));
            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            Assert.AreEqual(1, readyEvents);
        }

        // -------- helpers --------

        // 用虚拟时钟调度器建会话：退避 1 秒（不翻倍、不抖动）、请求超时 30 秒
        private static HeTuSessionClientBase CreateVirtualSession(
            VirtualScheduler scheduler,
            params FakeTransport[] transports)
        {
            var queue = new Queue<FakeTransport>(transports);
            return new HeTuSessionClientBase(
                () => queue.Dequeue(),
                scheduler,
                null,
                TimeSpan.FromSeconds(1),
                TimeSpan.FromSeconds(1),
                0,
                TimeSpan.FromSeconds(30));
        }

        // 虚拟时钟：Advance 按截止时间先后触发计时器（推进途中新登记、到期的也会触发）
        private sealed class VirtualScheduler : IHeTuSessionScheduler
        {
            private readonly List<Entry> _entries = new();
            private long _seq;

            public TimeSpan Now { get; private set; }

            public int PendingCount => _entries.Count(e => !e.IsDisposed);

            public IDisposable Schedule(TimeSpan delay, Action action)
            {
                if (delay < TimeSpan.Zero)
                    delay = TimeSpan.Zero;
                var entry = new Entry(Now + delay, _seq++, action);
                _entries.Add(entry);
                return entry;
            }

            // 只跑已经到期的（含 0 延迟的"下一拍"）
            public void RunDue() => Advance(TimeSpan.Zero);

            public void Advance(TimeSpan by)
            {
                var target = Now + by;
                while (true)
                {
                    var next = _entries
                        .Where(e => !e.IsDisposed && e.Due <= target)
                        .OrderBy(e => e.Due)
                        .ThenBy(e => e.Seq)
                        .FirstOrDefault();
                    if (next == null)
                        break;
                    _entries.Remove(next);
                    if (next.Due > Now)
                        Now = next.Due;
                    next.Run();
                }

                Now = target;
                _entries.RemoveAll(e => e.IsDisposed);
            }

            private sealed class Entry : IDisposable
            {
                private Action _action;

                public Entry(TimeSpan due, long seq, Action action)
                {
                    Due = due;
                    Seq = seq;
                    _action = action;
                }

                public TimeSpan Due { get; }
                public long Seq { get; }
                public bool IsDisposed => _action == null;

                public void Run()
                {
                    var action = _action;
                    _action = null;
                    action?.Invoke();
                }

                public void Dispose() => _action = null;
            }
        }
    }
}
