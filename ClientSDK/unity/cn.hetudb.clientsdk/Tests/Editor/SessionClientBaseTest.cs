using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Reflection;
using HeTu;
using NUnit.Framework;

namespace Tests.HeTu
{
    [TestFixture]
    public sealed partial class SessionClientBaseTest
    {
        // 测试里没 Dispose 的订阅在这里就回收：终结器的泄漏日志落在本测试里（先静默 logger），
        // 不会在之后别的测试（如 LoggerTest 接住日志断言时）冒出来
        [TearDown]
        public void CollectUndisposedSubscriptions()
        {
            Logger.Instance.SetLogger(_ => { }, _ => { }, _ => { });
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }

        [Test]
        public void Start_BootstrapsBeforeReady()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var operations = new List<string>();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                scheduler,
                _ =>
                {
                    operations.Add("bootstrap");
                    return Future.Completed;
                });

            session.Start();
            Assert.AreEqual(HeTuSessionState.Connecting, session.State);

            transport.RaiseConnected();

            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            CollectionAssert.AreEqual(
                new[] { "connect", "bootstrap" },
                transport.Operations.Concat(operations));
        }

        [Test]
        public void IsConnectionAlive_BeforeStart_IsFalse()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            using var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                scheduler);

            Assert.IsFalse(session.IsConnectionAlive,
                "尚未 Connect 时不该报告存活连接");
        }

        [Test]
        public void IsConnectionAlive_WhenReady_IsTrue()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            using var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                scheduler);

            session.Start();
            transport.RaiseConnected();

            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            Assert.IsTrue(session.IsConnectionAlive,
                "Ready 且底层连接存活时应报告存活");
        }

        [Test]
        public void IsConnectionAlive_WhenSocketSilentlyDropped_IsFalse()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            using var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                scheduler);

            session.Start();
            transport.RaiseConnected();
            // 复现关 Domain Reload 停 Play 的场景:底层 socket 死了但 Closed 没送达,
            // 逻辑状态仍 stale 在 Ready。
            transport.SimulateSilentDrop();

            Assert.AreEqual(HeTuSessionState.Ready, session.State,
                "前置:State 必须仍 stale 在 Ready,否则没复现到该 bug");
            Assert.IsFalse(session.IsConnectionAlive,
                "底层连接已死时 IsConnectionAlive 必须为 false,不能被 stale Ready 骗到");
        }

        [Test]
        public void CallBeforeReady_IsQueuedUntilSessionReady()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                scheduler);
            JsonObject response = null;

            session.Start();
            session.CallSystem("login", new object[] { 1 }, x => response = x,
                _ => Assert.Fail("call should not fail"));

            Assert.AreEqual(0, transport.Calls.Count);

            transport.RaiseConnected();

            Assert.AreEqual(1, transport.Calls.Count);
            Assert.IsNull(response);
        }

        // 等推送的调用（rpcs）：排队等 Ready 的、Ready 后直接派发的，都把标记交给 transport
        [Test]
        public void AwaitPushCall_IsForwardedToTransport()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                scheduler);
            var completed = new List<string>();

            session.Start();
            session.CallSystem("buy", new object[] { 1 }, _ => completed.Add("buy"),
                _ => Assert.Fail("call should not fail"), true);
            transport.RaiseConnected();
            session.CallSystem("move", new object[] { 2 }, _ => completed.Add("move"),
                _ => Assert.Fail("call should not fail"));
            session.CallSystem("sell", new object[] { 3 }, _ => completed.Add("sell"),
                _ => Assert.Fail("call should not fail"), true);

            Assert.AreEqual(3, transport.Calls.Count);
            Assert.IsTrue(transport.Calls[0].AwaitPush);
            Assert.IsFalse(transport.Calls[1].AwaitPush);
            Assert.IsTrue(transport.Calls[2].AwaitPush);
            Assert.That(completed, Is.EqualTo(new[] { "buy", "move", "sell" }));
        }

        [Test]
        public void SentCallThenDisconnect_FailsAsUnknownOutcome_WithoutRetry()
        {
            var first = new FakeTransport("c1")
            {
                HoldCallsOpen = true
            };
            var second = new FakeTransport("c2");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler);
            Exception failure = null;

            session.Start();
            first.RaiseConnected();
            session.CallSystem("mutate", new object[] { 1 }, _ => { },
                ex => failure = ex);

            first.RaiseClosed("network lost");
            scheduler.RunNext();
            second.RaiseConnected();

            Assert.IsInstanceOf<CallOutcomeUnknownException>(failure);
            Assert.AreEqual(1, first.Calls.Count);
            Assert.AreEqual(0, second.Calls.Count);
        }

        [Test]
        public void ServerFailedOutcome_FailsCallWithHeTuCallFailedException()
        {
            var transport = new FakeTransport("c1")
            {
                FailCallsWithReason = "RuntimeError: boom for test"
            };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                scheduler);
            Exception failure = null;

            session.Start();
            transport.RaiseConnected();
            session.CallSystem("crashing_system", Array.Empty<object>(), _ => { },
                ex => failure = ex);

            // 服务端执行失败（err 帧）→ 会话调用以类型化异常失败，带透传的真实原因
            Assert.IsInstanceOf<HeTuCallFailedException>(failure);
            Assert.AreEqual("RuntimeError: boom for test",
                ((HeTuCallFailedException)failure).Reason);
        }

        [Test]
        public void WatchRowBeforeReady_CompletesAfterInitialSnapshot()
        {
            var transport = new FakeTransport("c1");
            transport.RowResults[("id", 7L)] =
                new TestComponent { ID = 7, Value = 10 };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                scheduler);
            RowSubscription<TestComponent> subscription = null;

            session.Start();
            session.WatchRow<TestComponent>("id", 7L, null,
                sub => subscription = sub,
                _ => Assert.Fail("watch should not fail"));

            Assert.IsNull(subscription);
            Assert.AreEqual(0, transport.WatchedRows.Count);

            transport.RaiseConnected();

            Assert.NotNull(subscription);
            Assert.AreEqual(10, subscription.Data.Value);
            CollectionAssert.AreEqual(
                new[] { ("id", (object)7L) },
                transport.WatchedRows);
        }

        [Test]
        public void WatchRow_WithSameSubId_ReturnsOwnHandleSharingOneWatch()
        {
            var transport = new FakeTransport("c1");
            transport.RowResults[("id", 7L)] =
                new TestComponent { ID = 7, Value = 10 };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                scheduler);

            session.Start();
            transport.RaiseConnected();

            RowSubscription<TestComponent> first = null;
            RowSubscription<TestComponent> second = null;
            session.WatchRow<TestComponent>("id", 7L, null,
                sub => first = sub,
                _ => Assert.Fail("watch should not fail"));
            session.WatchRow<TestComponent>("id", 7L, null,
                sub => second = sub,
                _ => Assert.Fail("watch should not fail"));

            Assert.NotNull(first);
            Assert.NotNull(second);
            Assert.AreNotSame(first, second);
            Assert.AreEqual(10, first.Data.Value);
            Assert.AreEqual(10, second.Data.Value);
            CollectionAssert.AreEqual(
                new[] { ("id", (object)7L) },
                transport.WatchedRows);
        }

        [Test]
        public void WatchRow_PendingDuplicate_EachWaiterGetsOwnHandle()
        {
            var transport = new FakeTransport("c1") { HoldWatchCallbacks = true };
            transport.RowResults[("id", 7L)] =
                new TestComponent { ID = 7, Value = 10 };
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                new FakeScheduler());
            session.Start();
            transport.RaiseConnected();

            RowSubscription<TestComponent> first = null;
            RowSubscription<TestComponent> second = null;
            session.WatchRow<TestComponent>("id", 7L, null,
                sub => first = sub,
                _ => Assert.Fail("watch should not fail"));
            session.WatchRow<TestComponent>("id", 7L, null,
                sub => second = sub,
                _ => Assert.Fail("watch should not fail"));
            Assert.AreEqual(1, transport.HeldWatchCount, "在飞的同一订阅只派发一次");
            transport.ReleaseHeldWatches(false);

            Assert.NotNull(first);
            Assert.NotNull(second);
            Assert.AreNotSame(first, second);
            first.Dispose();
            Assert.IsFalse(second.IsDisposed, "一个等待方 Dispose 不能退掉另一个");
        }

        [Test]
        public void WatchRow_DisposeOneHandle_OtherStillRestoredAfterReconnect()
        {
            var first = new FakeTransport("c1");
            first.RowResults[("id", 7L)] = new TestComponent { ID = 7, Value = 10 };
            var second = new FakeTransport("c2");
            second.RowResults[("id", 7L)] = new TestComponent { ID = 7, Value = 20 };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler);
            session.Start();
            first.RaiseConnected();

            RowSubscription<TestComponent> a = null;
            RowSubscription<TestComponent> b = null;
            session.WatchRow<TestComponent>("id", 7L, null, sub => a = sub,
                _ => Assert.Fail("watch should not fail"));
            session.WatchRow<TestComponent>("id", 7L, null, sub => b = sub,
                _ => Assert.Fail("watch should not fail"));
            var bResynced = 0;
            b.OnResynced += () => bResynced++;

            a.Dispose();
            first.RaiseClosed("network lost");
            scheduler.RunNext();
            second.RaiseConnected();

            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            Assert.IsFalse(b.IsDisposed);
            Assert.IsFalse(b.IsStale);
            Assert.AreEqual(20, b.Data.Value);
            Assert.AreEqual(1, bResynced);
            CollectionAssert.AreEqual(
                new[] { ("id", (object)7L) },
                second.WatchedRows);
        }

        [Test]
        public void WatchRow_DisposeOneHandleWhileDisconnected_OtherStillRestored()
        {
            var first = new FakeTransport("c1");
            first.RowResults[("id", 7L)] = new TestComponent { ID = 7, Value = 10 };
            var second = new FakeTransport("c2");
            second.RowResults[("id", 7L)] = new TestComponent { ID = 7, Value = 20 };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler);
            session.Start();
            first.RaiseConnected();

            RowSubscription<TestComponent> a = null;
            RowSubscription<TestComponent> b = null;
            session.WatchRow<TestComponent>("id", 7L, null, sub => a = sub,
                _ => Assert.Fail("watch should not fail"));
            session.WatchRow<TestComponent>("id", 7L, null, sub => b = sub,
                _ => Assert.Fail("watch should not fail"));

            first.RaiseClosed("network lost");
            a.Dispose();
            Assert.IsTrue(b.IsStale, "另一个句柄仍在等重连");
            scheduler.RunNext();
            second.RaiseConnected();

            Assert.IsFalse(b.IsDisposed);
            Assert.IsFalse(b.IsStale);
            Assert.AreEqual(20, b.Data.Value);
            Assert.AreEqual(1, second.WatchedRows.Count);
        }

        [Test]
        public void WatchRow_DisposeEveryHandle_NotRestoredAfterReconnect()
        {
            var first = new FakeTransport("c1");
            first.RowResults[("id", 7L)] = new TestComponent { ID = 7, Value = 10 };
            var second = new FakeTransport("c2");
            second.RowResults[("id", 7L)] = new TestComponent { ID = 7, Value = 20 };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler);
            session.Start();
            first.RaiseConnected();

            RowSubscription<TestComponent> a = null;
            RowSubscription<TestComponent> b = null;
            session.WatchRow<TestComponent>("id", 7L, null, sub => a = sub,
                _ => Assert.Fail("watch should not fail"));
            session.WatchRow<TestComponent>("id", 7L, null, sub => b = sub,
                _ => Assert.Fail("watch should not fail"));

            a.Dispose();
            b.Dispose();
            first.RaiseClosed("network lost");
            scheduler.RunNext();
            second.RaiseConnected();

            Assert.AreEqual(0, second.WatchedRows.Count);
        }

        [Test]
        public void WatchRange_DisposeOneHandle_OtherStillRestoredAfterReconnect()
        {
            var key = ("value", (object)0, (object)10, 10, false, true);
            var first = new FakeTransport("c1");
            first.RangeResults[key] = new List<TestComponent>
            {
                new() { ID = 2, Value = 2 }
            };
            var second = new FakeTransport("c2");
            second.RangeResults[key] = new List<TestComponent>
            {
                new() { ID = 2, Value = 20 }
            };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler);
            session.Start();
            first.RaiseConnected();

            IndexSubscription<TestComponent> a = null;
            IndexSubscription<TestComponent> b = null;
            session.WatchRange<TestComponent>("value", 0, 10, 10, null,
                sub => a = sub, _ => Assert.Fail("watch should not fail"));
            session.WatchRange<TestComponent>("value", 0, 10, 10, null,
                sub => b = sub, _ => Assert.Fail("watch should not fail"));
            var bUpdates = new List<long>();
            b.OnUpdate += (_, id) => bUpdates.Add(id);

            a.Dispose();
            first.RaiseClosed("network lost");
            scheduler.RunNext();
            second.RaiseConnected();

            Assert.IsFalse(b.IsDisposed);
            Assert.AreEqual(20, b.Rows[2].Value);
            CollectionAssert.AreEqual(new long[] { 2 }, bUpdates);
            Assert.AreEqual(1, second.WatchedRanges.Count);
        }

        [Test]
        public void Close_DisposesEveryHandle()
        {
            var transport = new FakeTransport("c1");
            transport.RowResults[("id", 7L)] = new TestComponent { ID = 7, Value = 10 };
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                new FakeScheduler());
            session.Start();
            transport.RaiseConnected();

            RowSubscription<TestComponent> a = null;
            RowSubscription<TestComponent> b = null;
            session.WatchRow<TestComponent>("id", 7L, null, sub => a = sub,
                _ => Assert.Fail("watch should not fail"));
            session.WatchRow<TestComponent>("id", 7L, null, sub => b = sub,
                _ => Assert.Fail("watch should not fail"));

            session.Close();

            Assert.IsTrue(a.IsDisposed);
            Assert.IsTrue(b.IsDisposed);
        }

        [Test]
        public void WatchWithoutResponse_TimesOutIntoReconnect_ThenRetries()
        {
            var first = new FakeTransport("c1") { HoldWatchCallbacks = true };
            var second = new FakeTransport("c2");
            second.RowResults[("id", (object)7L)] =
                new TestComponent { ID = 7, Value = 5 };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler,
                requestTimeout: TimeSpan.FromSeconds(30));
            RowSubscription<TestComponent> received = null;
            Exception failure = null;

            session.Start();
            first.RaiseConnected();
            session.WatchRow<TestComponent>(
                "id", 7L, null,
                sub => received = sub,
                ex => failure = ex);

            // 复现服务端那条连接的接收协程悄悄结束：帧发出去了，socket 看着还活着，
            // 但永远等不到回应。以前这里的 await 会永久挂起，且两端零报错。
            Assert.AreEqual(1, first.HeldWatchCount, "前置：请求已发出、对端不给回应");
            Assert.AreEqual(HeTuSessionState.Ready, session.State);

            scheduler.RunNext(); // 请求超时定时器

            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State,
                "发出去的请求迟迟无回应，应判定连接不通并重连，而不是永久挂起");
            Assert.IsNull(received);
            Assert.IsNull(failure, "超时按连接失配处理，不直接把调用方打成失败");

            scheduler.RunNext(); // 重连退避
            second.RaiseConnected();

            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            Assert.NotNull(received, "重连 Ready 后必须把挂起的订阅重投出去");
            Assert.AreEqual(7, received.Data.ID);
            Assert.IsNull(failure);
        }

        [Test]
        public void CallWithoutResponse_TimesOutIntoReconnect_AsUnknownOutcome()
        {
            var first = new FakeTransport("c1") { HoldCallsOpen = true };
            var second = new FakeTransport("c2");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler,
                requestTimeout: TimeSpan.FromSeconds(30));
            Exception failure = null;

            session.Start();
            first.RaiseConnected();
            session.CallSystem("mutate", new object[] { 1 },
                _ => Assert.Fail("call should not complete"),
                ex => failure = ex);

            Assert.AreEqual(1, first.Calls.Count);
            Assert.AreEqual(HeTuSessionState.Ready, session.State);

            scheduler.RunNext(); // 请求超时定时器

            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
            // 调用可能已在服务端生效过，语义同"发出后掉线"：报结果未知，不静默重发
            Assert.IsInstanceOf<CallOutcomeUnknownException>(failure);
        }

        // 等推送的调用（rpcs）已收到回复、还在等推送时断线：提交确定发生了，按成功完成，不报结果
        // 未知；而且在会话切到 Reconnecting 之后才回调，续体里接着发的调用排队等重连，不被当场回绝。
        // 没收到回复的照旧报结果未知
        [Test]
        public void AnsweredPushCall_TransportClosed_CompletesAfterReconnecting()
        {
            var first = new FakeTransport("c1") { HoldCallsOpen = true };
            var second = new FakeTransport("c2");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler);
            var completed = 0;
            var stateAtCompletion = HeTuSessionState.Stopped;
            Exception failure = null;
            Exception unansweredFailure = null;
            Exception followUpFailure = null;

            session.Start();
            first.RaiseConnected();
            session.CallSystem("buy", new object[] { 1 }, response =>
            {
                completed++;
                stateAtCompletion = session.State;
                session.CallSystem("follow-up", Array.Empty<object>(), _ => { },
                    ex => followUpFailure = ex);
            }, ex => failure = ex, true);
            session.CallSystem("sell", new object[] { 2 },
                _ => Assert.Fail("call should not complete"),
                ex => unansweredFailure = ex, true);

            first.AnswerHeldPushCall("buy");
            first.RaiseClosed("network lost");

            Assert.AreEqual(1, completed);
            Assert.IsNull(failure);
            Assert.AreEqual(HeTuSessionState.Reconnecting, stateAtCompletion);
            Assert.IsInstanceOf<CallOutcomeUnknownException>(unansweredFailure);
            Assert.IsNull(followUpFailure, "续体里接着发的调用应排队等重连");

            scheduler.RunNext();
            second.RaiseConnected();

            CollectionAssert.AreEqual(new[] { "follow-up" },
                second.Calls.Select(call => call.SystemName));
            Assert.AreEqual(1, completed);
        }

        [Test]
        public void AnsweredPushCall_RequestTimeout_CompletesInsteadOfUnknown()
        {
            var first = new FakeTransport("c1") { HoldCallsOpen = true };
            var second = new FakeTransport("c2");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler,
                requestTimeout: TimeSpan.FromSeconds(30));
            var stateAtCompletion = HeTuSessionState.Stopped;
            Exception failure = null;

            session.Start();
            first.RaiseConnected();
            session.CallSystem("buy", new object[] { 1 },
                _ => stateAtCompletion = session.State, ex => failure = ex, true);
            first.AnswerHeldPushCall("buy");

            scheduler.RunNext(); // 请求超时定时器

            Assert.IsNull(failure);
            Assert.AreEqual(HeTuSessionState.Reconnecting, stateAtCompletion);
        }

        [Test]
        public void AnsweredPushCall_SessionClose_CompletesAfterStopped()
        {
            var transport = new FakeTransport("c1") { HoldCallsOpen = true };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                scheduler);
            var stateAtCompletion = HeTuSessionState.Ready;
            Exception failure = null;
            Exception unansweredFailure = null;

            session.Start();
            transport.RaiseConnected();
            session.CallSystem("buy", new object[] { 1 },
                _ => stateAtCompletion = session.State, ex => failure = ex, true);
            session.CallSystem("sell", new object[] { 2 },
                _ => Assert.Fail("call should not complete"),
                ex => unansweredFailure = ex, true);
            transport.AnswerHeldPushCall("buy");

            session.Close();

            Assert.IsNull(failure);
            Assert.AreEqual(HeTuSessionState.Stopped, stateAtCompletion);
            Assert.IsInstanceOf<OperationCanceledException>(unansweredFailure);
        }

        [Test]
        public void AnsweredPushCall_Kicked_CompletesAfterFaulted()
        {
            var transport = new FakeTransport("c1") { HoldCallsOpen = true };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                scheduler);
            var stateAtCompletion = HeTuSessionState.Ready;
            Exception failure = null;

            session.Start();
            transport.RaiseConnected();
            session.CallSystem("buy", new object[] { 1 },
                _ => stateAtCompletion = session.State, ex => failure = ex, true);
            transport.AnswerHeldPushCall("buy");

            transport.RaiseClosed("kicked", HeTuCloseCode.Kicked);

            Assert.IsNull(failure);
            Assert.AreEqual(HeTuSessionState.Faulted, stateAtCompletion);
        }

        [Test]
        public void WatchDispatchCanceledWhileReady_ReconnectsInsteadOfStrandingWatch()
        {
            var first = new FakeTransport("c1") { CancelWatchDispatch = true };
            var second = new FakeTransport("c2");
            second.RangeResults[("owner", 1L, 1L, 1, false, true)] =
                new List<TestComponent> { new() { ID = 7, Value = 42 } };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler);
            IndexSubscription<TestComponent> received = null;
            Exception failure = null;

            session.Start();
            first.RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Ready, session.State,
                "前置：会话必须自认为 Ready，否则没复现到状态失配");

            // 物理层已不可用但 Closed 没派发（关 Domain Reload 停 Play 的典型残留）：
            // 派发当场被取消。以前 promise 不结算、IsInFlight 停在 true，这条 watch
            // 再也不会重投，调用方的 await 永久挂起，服务器上也看不到订阅请求。
            session.WatchRange<TestComponent>(
                "owner", 1L, 1L, 1, null,
                sub => received = sub,
                ex => failure = ex);

            Assert.IsNull(received);
            Assert.IsNull(failure, "取消不该当成失败抛给调用方");
            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State,
                "会话状态与物理层失配时应触发重连，而不是干等");

            scheduler.RunNext();
            second.RaiseConnected();

            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            Assert.NotNull(received, "重连后必须把挂起的订阅重投出去");
            Assert.AreEqual(1, received.Rows.Count);
            Assert.IsNull(failure);
        }

        [Test]
        public void WatchRange_WithSameSubId_ReturnsOwnHandleSharingOneWatch()
        {
            var transport = new FakeTransport("c1");
            transport.RangeResults[("value", 0, 10, 10, false, true)] =
                new List<TestComponent>
                {
                    new() { ID = 1, Value = 1 }
                };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                scheduler);

            session.Start();
            transport.RaiseConnected();

            IndexSubscription<TestComponent> first = null;
            IndexSubscription<TestComponent> second = null;
            session.WatchRange<TestComponent>(
                "value", 0, 10, 10, null,
                sub => first = sub,
                _ => Assert.Fail("watch should not fail"));
            session.WatchRange<TestComponent>(
                "value", 0, 10, 10, null,
                sub => second = sub,
                _ => Assert.Fail("watch should not fail"));

            Assert.NotNull(first);
            Assert.NotNull(second);
            Assert.AreNotSame(first, second);
            Assert.AreEqual(1, first.Rows.Count);
            Assert.AreEqual(1, transport.WatchedRanges.Count);
        }

        [Test]
        public void WatchRow_WithIdIndex_RestoresAfterReconnect()
        {
            var first = new FakeTransport("c1");
            first.RowResults[("id", 7L)] = new TestComponent { ID = 7, Value = 10 };
            var second = new FakeTransport("c2");
            second.RowResults[("id", 7L)] = new TestComponent { ID = 7, Value = 20 };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler);

            session.Start();
            first.RaiseConnected();

            RowSubscription<TestComponent> subscription = null;
            session.WatchRow<TestComponent>("id", 7L, null,
                sub => subscription = sub,
                _ => Assert.Fail("watch should not fail"));
            var resynced = 0;
            subscription.OnResynced += () => resynced++;

            first.RaiseClosed("network lost");
            scheduler.RunNext();
            second.RaiseConnected();

            Assert.AreEqual(20, subscription.Data.Value);
            Assert.AreEqual(1, resynced);
            CollectionAssert.AreEqual(
                new[] { ("id", (object)7L) },
                second.WatchedRows);
        }

        [Test]
        public void WatchRow_ResolvedByNonId_RestoresUsingBoundRowId()
        {
            var first = new FakeTransport("c1");
            first.RowResults[("owner", 123L)] =
                new TestComponent { ID = 7, Value = 10 };
            var second = new FakeTransport("c2");
            second.RowResults[("id", 7L)] =
                new TestComponent { ID = 7, Value = 30 };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler);

            session.Start();
            first.RaiseConnected();

            RowSubscription<TestComponent> subscription = null;
            session.WatchRow<TestComponent>("owner", 123L, null,
                sub => subscription = sub,
                _ => Assert.Fail("watch should not fail"));

            first.RaiseClosed("network lost");
            scheduler.RunNext();
            second.RaiseConnected();

            Assert.AreEqual(7, subscription.Data.ID);
            CollectionAssert.AreEqual(
                new[] { ("id", (object)7L) },
                second.WatchedRows);
        }

        [Test]
        public void WatchRange_RestoresAndReplacesSnapshotAfterReconnect()
        {
            var first = new FakeTransport("c1");
            first.RangeResults[("value", 0, 10, 10, false, true)] =
                new List<TestComponent>
                {
                    new() { ID = 1, Value = 1 },
                    new() { ID = 2, Value = 2 }
                };
            var second = new FakeTransport("c2");
            second.RangeResults[("value", 0, 10, 10, false, true)] =
                new List<TestComponent>
                {
                    new() { ID = 2, Value = 20 },
                    new() { ID = 3, Value = 3 }
                };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler);

            session.Start();
            first.RaiseConnected();

            IndexSubscription<TestComponent> subscription = null;
            session.WatchRange<TestComponent>(
                "value", 0, 10, 10, null,
                sub => subscription = sub,
                _ => Assert.Fail("watch should not fail"));
            var resynced = 0;
            subscription.OnResynced += () => resynced++;

            first.RaiseClosed("network lost");
            scheduler.RunNext();
            second.RaiseConnected();

            CollectionAssert.AreEquivalent(new long[] { 2, 3 },
                subscription.Rows.Keys);
            Assert.AreEqual(20, subscription.Rows[2].Value);
            Assert.AreEqual(1, resynced);
        }

        // 复合索引的按组订阅：transport 拿到的是会话入口拷贝的那份 group，调用方事后改字典不影响
        // 发出的请求，重连恢复也带着订阅时的 group
        [Test]
        public void WatchRange_WithGroup_ForwardsCopyAndRestoresWithIt()
        {
            var key = ("level", (object)10L, (object)20L, 100, false, true);
            var first = new FakeTransport("c1");
            first.RangeResults[key] =
                new List<TestComponent> { new() { ID = 1, Value = 1 } };
            var second = new FakeTransport("c2");
            second.RangeResults[key] =
                new List<TestComponent> { new() { ID = 1, Value = 2 } };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler);
            session.Start();
            first.RaiseConnected();

            var group = new Dictionary<string, object> { ["zone"] = 3 };
            IndexSubscription<TestComponent> subscription = null;
            session.WatchRange<TestComponent>("level", 10L, 20L, 100, null,
                sub => subscription = sub,
                _ => Assert.Fail("watch should not fail"),
                group: group);
            group["zone"] = 4;

            Assert.AreEqual(1, first.WatchedRangeGroups.Count);
            Assert.AreNotSame(group, first.WatchedRangeGroups[0]);
            Assert.AreEqual(3, first.WatchedRangeGroups[0]["zone"]);
            Assert.AreEqual("TestComponent.level[10:20:1][:100]{zone=3}",
                subscription.SubId);

            first.RaiseClosed("network lost");
            scheduler.RunNext();
            second.RaiseConnected();

            Assert.AreEqual(1, second.WatchedRangeGroups.Count);
            Assert.AreEqual(1, second.WatchedRangeGroups[0].Count);
            Assert.AreEqual(3, second.WatchedRangeGroups[0]["zone"]);
            Assert.AreEqual(2, subscription.Rows[1].Value);
        }

        [Test]
        public void WatchRange_WithGroupBeforeReady_DispatchesTheCopy()
        {
            var transport = new FakeTransport("c1");
            transport.RangeResults[("level", 10L, 20L, 100, false, true)] =
                new List<TestComponent> { new() { ID = 1, Value = 1 } };
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                new FakeScheduler());
            session.Start();

            var group = new Dictionary<string, object> { ["zone"] = 3 };
            IndexSubscription<TestComponent> subscription = null;
            session.WatchRange<TestComponent>("level", 10L, 20L, 100, null,
                sub => subscription = sub,
                _ => Assert.Fail("watch should not fail"),
                group: group);
            group["zone"] = 4;
            transport.RaiseConnected();

            Assert.NotNull(subscription);
            Assert.AreEqual(3, transport.WatchedRangeGroups.Single()["zone"]);
        }

        [Test]
        public void WatchRange_SameGroupWhilePending_SharesOneWatch()
        {
            // 排队时按客户端查询键去重：语义相同的分组值（3 与 3.0）是同一个订阅，别的组另发
            var transport = new FakeTransport("c1");
            transport.RangeResults[("level", 10L, 20L, 100, false, true)] =
                new List<TestComponent> { new() { ID = 1, Value = 1 } };
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                new FakeScheduler());
            session.Start();

            var handles = new List<IndexSubscription<TestComponent>>();
            foreach (var zone in new object[] { 3, 3.0, 4 })
            {
                session.WatchRange<TestComponent>("level", 10L, 20L, 100, null,
                    handles.Add,
                    _ => Assert.Fail("watch should not fail"),
                    group: new Dictionary<string, object> { ["zone"] = zone });
            }

            transport.RaiseConnected();

            Assert.AreEqual(2, transport.WatchedRanges.Count);
            Assert.AreEqual(3, handles.Count);
            Assert.AreSame(handles[0].Core, handles[1].Core);
            Assert.AreNotSame(handles[0].Core, handles[2].Core);
        }

        [Test]
        public void WatchRow_WithGroup_ForwardsGroup_RestoresByIdWithout()
        {
            var first = new FakeTransport("c1");
            first.RowResults[("name", "abc")] = new TestComponent { ID = 7, Value = 10 };
            var second = new FakeTransport("c2");
            second.RowResults[("id", 7L)] = new TestComponent { ID = 7, Value = 30 };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler);
            session.Start();
            first.RaiseConnected();

            var group = new Dictionary<string, object> { ["zone"] = 3 };
            RowSubscription<TestComponent> subscription = null;
            session.WatchRow<TestComponent>("name", "abc", null,
                sub => subscription = sub,
                _ => Assert.Fail("watch should not fail"),
                group);
            group["zone"] = 4;

            Assert.AreEqual(3, first.WatchedRowGroups.Single()["zone"]);
            Assert.AreEqual(10, subscription.Data.Value);

            first.RaiseClosed("network lost");
            scheduler.RunNext();
            second.RaiseConnected();

            CollectionAssert.AreEqual(new[] { ("id", (object)7L) }, second.WatchedRows);
            Assert.IsNull(second.WatchedRowGroups.Single());
            Assert.AreEqual(30, subscription.Data.Value);
        }

        [Test]
        public void WatchWithInvalidGroup_ThrowsWithoutQueueing()
        {
            var transport = new FakeTransport("c1");
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                new FakeScheduler());
            session.Start();

            Assert.Throws<ArgumentException>(() => session.WatchRow<TestComponent>(
                "id", 7L, null, _ => { }, _ => { },
                new Dictionary<string, object> { ["zone"] = 1 }));
            Assert.Throws<ArgumentException>(() => session.WatchRange<TestComponent>(
                "level", 10L, 20L, 100, null, _ => { }, _ => { },
                group: new Dictionary<string, object> { ["zone"] = 1.5 }));
            transport.RaiseConnected();

            Assert.AreEqual(0, transport.WatchedRows.Count);
            Assert.AreEqual(0, transport.WatchedRanges.Count);
        }

        // limit < 1 在入口当场抛、不排队：发出去的话服务端以 4002 断开，会话就此终止
        [TestCase(0)]
        [TestCase(-1)]
        public void WatchRangeWithNonPositiveLimit_ThrowsWithoutQueueing(int limit)
        {
            var transport = new FakeTransport("c1");
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                new FakeScheduler());
            session.Start();

            Assert.Throws<ArgumentOutOfRangeException>(() =>
                session.WatchRange<TestComponent>(
                    "level", 10L, 20L, limit, null, _ => { }, _ => { }));
            transport.RaiseConnected();

            Assert.AreEqual(0, transport.WatchedRanges.Count);
        }

        [Test]
        public void WatchTable_RestoresViaTableAndReplacesSnapshotAfterReconnect()
        {
            var first = new FakeTransport("c1");
            first.TableResults["TestComponent"] = new List<TestComponent>
            {
                new() { ID = 1, Value = 1 },
                new() { ID = 2, Value = 2 }
            };
            var second = new FakeTransport("c2");
            second.TableResults["TestComponent"] = new List<TestComponent>
            {
                new() { ID = 2, Value = 20 },
                new() { ID = 3, Value = 3 }
            };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler);

            session.Start();
            first.RaiseConnected();

            IndexSubscription<TestComponent> subscription = null;
            session.WatchTable<TestComponent>(
                null,
                sub => subscription = sub,
                _ => Assert.Fail("watch should not fail"));
            Assert.IsNotNull(subscription);
            Assert.AreEqual("TestComponent.table", subscription.SubId);
            Assert.IsTrue(subscription.RestoreAsTable);
            CollectionAssert.AreEqual(new[] { "TestComponent" }, first.WatchedTables);

            var deleted = new List<long>();
            var inserted = new List<long>();
            var updated = new List<long>();
            subscription.OnDelete += (_, id) => deleted.Add(id);
            subscription.OnInsert += (_, id) => inserted.Add(id);
            subscription.OnUpdate += (_, id) => updated.Add(id);
            var resynced = 0;
            subscription.OnResynced += () => resynced++;

            first.RaiseClosed("network lost");
            scheduler.RunNext();
            second.RaiseConnected();

            // 重连后走的是 table 而不是 range
            CollectionAssert.AreEqual(new[] { "TestComponent" }, second.WatchedTables);
            Assert.AreEqual(0, second.WatchedRanges.Count);
            // 同一个订阅实例，快照按 diff 派发事件
            CollectionAssert.AreEquivalent(new long[] { 2, 3 },
                subscription.Rows.Keys);
            Assert.AreEqual(20, subscription.Rows[2].Value);
            CollectionAssert.AreEqual(new long[] { 1 }, deleted);
            CollectionAssert.AreEqual(new long[] { 3 }, inserted);
            CollectionAssert.AreEqual(new long[] { 2 }, updated);
            Assert.AreEqual(1, resynced);
        }

        [Test]
        public void WatchTable_WithSameComponent_ReturnsOwnHandleSharingOneWatch()
        {
            var first = new FakeTransport("c1");
            first.TableResults["TestComponent"] = new List<TestComponent>
            {
                new() { ID = 1, Value = 1 }
            };
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first }),
                new FakeScheduler());
            session.Start();
            first.RaiseConnected();

            IndexSubscription<TestComponent> a = null;
            IndexSubscription<TestComponent> b = null;
            session.WatchTable<TestComponent>(null, sub => a = sub,
                _ => Assert.Fail("watch should not fail"));
            session.WatchTable<TestComponent>("TestComponent", sub => b = sub,
                _ => Assert.Fail("watch should not fail"));

            Assert.IsNotNull(a);
            Assert.AreNotSame(a, b);
            Assert.AreEqual(1, first.WatchedTables.Count);
        }

        [Test]
        public void WatchRange_Resync_PreservesExistingRowSubject()
        {
            var first = new FakeTransport("c1");
            first.RangeResults[("value", 0, 10, 10, false, true)] =
                new List<TestComponent>
                {
                    new() { ID = 2, Value = 2 }
                };
            var second = new FakeTransport("c2");
            second.RangeResults[("value", 0, 10, 10, false, true)] =
                new List<TestComponent>
                {
                    new() { ID = 2, Value = 20 }
                };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler);

            session.Start();
            first.RaiseConnected();

            IndexSubscription<TestComponent> subscription = null;
            session.WatchRange<TestComponent>(
                "value", 0, 10, 10, null,
                sub => subscription = sub,
                _ => Assert.Fail("watch should not fail"));

            subscription.ObserveRow(2);
            var replaceSubjectsField = typeof(IndexSubscription<TestComponent>)
                .GetField("_replaceSubjects",
                    BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(replaceSubjectsField);
            var replaceSubjects = replaceSubjectsField.GetValue(subscription);
            var itemProperty = replaceSubjects.GetType().GetProperty("Item");
            Assert.NotNull(itemProperty);
            var subjectBefore = itemProperty.GetValue(replaceSubjects,
                new object[] { 2L });

            first.RaiseClosed("network lost");
            scheduler.RunNext();
            second.RaiseConnected();
            var subjectAfter = itemProperty.GetValue(replaceSubjects,
                new object[] { 2L });

            Assert.AreSame(subjectBefore, subjectAfter);
        }

        [Test]
        public void DisposedSubscriptionWhileDisconnected_IsNotRestored()
        {
            var first = new FakeTransport("c1");
            first.RowResults[("id", 7L)] = new TestComponent { ID = 7, Value = 10 };
            var second = new FakeTransport("c2");
            second.RowResults[("id", 7L)] = new TestComponent { ID = 7, Value = 20 };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler);

            session.Start();
            first.RaiseConnected();

            RowSubscription<TestComponent> subscription = null;
            session.WatchRow<TestComponent>("id", 7L, null,
                sub => subscription = sub,
                _ => Assert.Fail("watch should not fail"));

            first.RaiseClosed("network lost");
            subscription.Dispose();
            scheduler.RunNext();
            second.RaiseConnected();

            Assert.AreEqual(0, second.WatchedRows.Count);
        }

        [Test]
        public void RestoreOrder_BootstrapRunsBeforeSubscriptions()
        {
            var first = new FakeTransport("c1");
            first.RowResults[("id", 7L)] = new TestComponent { ID = 7, Value = 10 };
            var second = new FakeTransport("c2");
            second.RowResults[("id", 7L)] = new TestComponent { ID = 7, Value = 20 };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler,
                transport =>
                {
                    ((FakeTransport)transport).Operations.Add("bootstrap");
                    return Future.Completed;
                });

            session.Start();
            first.RaiseConnected();
            session.WatchRow<TestComponent>("id", 7L, null, _ => { },
                _ => Assert.Fail("watch should not fail"));

            first.RaiseClosed("network lost");
            scheduler.RunNext();
            second.RaiseConnected();

            CollectionAssert.AreEqual(
                new[] { "connect", "bootstrap", "watch-row" },
                second.Operations);
        }

        [Test]
        public void WatchRow_Miss_DoesNotRetainIntent()
        {
            var first = new FakeTransport("c1");
            var second = new FakeTransport("c2");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler);
            RowSubscription<TestComponent> subscription = null;

            session.Start();
            first.RaiseConnected();
            session.WatchRow<TestComponent>("owner", 123L, null,
                sub => subscription = sub,
                _ => Assert.Fail("watch should not fail"));

            Assert.IsNull(subscription);

            first.RaiseClosed("network lost");
            scheduler.RunNext();
            second.RaiseConnected();

            Assert.AreEqual(0, second.WatchedRows.Count);
        }

        [Test]
        public void Restore_LateCancelAfterReconnect_DoesNotCascadeIntoNewTransport()
        {
            var first = new FakeTransport("c1");
            first.RowResults[("id", 7L)] = new TestComponent { ID = 7, Value = 10 };
            var second = new FakeTransport("c2") { HoldWatchCallbacks = true };
            var third = new FakeTransport("c3");
            third.RowResults[("id", 7L)] = new TestComponent { ID = 7, Value = 30 };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second, third }),
                scheduler);

            session.Start();
            first.RaiseConnected();

            RowSubscription<TestComponent> subscription = null;
            session.WatchRow<TestComponent>("id", 7L, null,
                sub => subscription = sub,
                _ => Assert.Fail("watch should not fail"));
            Assert.NotNull(subscription);

            // 第一次断线 → 重连到 second，second 把 Restore 的 WatchRow 回调挂起不返回，
            // 模拟真实底层把 callback 留在 ResponseQueue 里等下一轮 CancelAll 触发。
            first.RaiseClosed("network lost");
            scheduler.RunNext();
            second.RaiseConnected();
            Assert.AreEqual(1, second.HeldWatchCount,
                "second 应正在 Restore，WatchRow 回调被挂起");
            Assert.AreEqual(HeTuSessionState.RestoringSubscriptions, session.State);

            // 第二次断线 → 重连到 third，third 立刻完成 Restore 进入 Ready。
            second.RaiseClosed("network lost again");
            scheduler.RunNext();
            third.RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            Assert.IsFalse(third.IsDisposed);

            // 现在 second 那条 stale 的 WatchRow 回调以 canceled=true 触发，
            // 模拟真实底层 ResponseQueue.CancelAll 在 third 的 ConnectSync 中冲掉它。
            // 修复前：会级联到 HandleRecoverableFailure，把刚 Ready 的 third 当场 Dispose
            // 并再排一次 reconnect。
            second.ReleaseHeldWatches(canceled: true);

            Assert.IsFalse(third.IsDisposed,
                "stale cancel 不应当级联 Dispose 当前 transport");
            Assert.AreEqual(0, scheduler.PendingCount,
                "不应当排出额外的 reconnect");
            Assert.AreEqual(HeTuSessionState.Ready, session.State);
        }

        [Test]
        public void CallSystemAfterClose_Throws()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }), scheduler);

            session.Start();
            transport.RaiseConnected();
            session.Close();

            Assert.Throws<HeTuNotReadyException>(() =>
                session.CallSystem("noop", Array.Empty<object>(),
                    _ => { }, _ => { }));
        }

        [Test]
        public void WatchRowAfterClose_Throws()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }), scheduler);

            session.Start();
            transport.RaiseConnected();
            session.Close();

            Assert.Throws<HeTuNotReadyException>(() =>
                session.WatchRow<TestComponent>("id", 1L, null,
                    _ => { }, _ => { }));
        }

        [Test]
        public void WatchRangeAfterClose_Throws()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }), scheduler);

            session.Start();
            transport.RaiseConnected();
            session.Close();

            Assert.Throws<HeTuNotReadyException>(() =>
                session.WatchRange<TestComponent>("value", 0, 10, 10, null,
                    _ => { }, _ => { }));
        }

        [Test]
        public void Close_LateWatchSuccess_DisposesSubscriptionInsteadOfOrphaning()
        {
            var transport = new FakeTransport("c1") { HoldWatchCallbacks = true };
            transport.RowResults[("id", 7L)] = new TestComponent { ID = 7, Value = 10 };
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }), scheduler);

            session.Start();
            transport.RaiseConnected();

            RowSubscription<TestComponent> received = null;
            Exception failure = null;
            session.WatchRow<TestComponent>("id", 7L, null,
                sub => received = sub,
                ex => failure = ex);
            Assert.AreEqual(1, transport.HeldWatchCount);

            // Close 期间 watch 还在 in-flight。
            session.Close();
            Assert.IsInstanceOf<OperationCanceledException>(failure);

            // 服务端晚到的成功响应。
            transport.ReleaseHeldWatches(canceled: false);

            // 用户回调不能被二次触发。
            Assert.IsNull(received,
                "Close 后晚到的成功响应不应再回调用户");
            // 新生成的订阅（没人持有）必须关掉，否则就是孤儿（服务器仍在推送）。
            Assert.NotNull(transport.LastIssuedSubscription);
            Assert.IsTrue(transport.LastIssuedSubscription.IsClosed,
                "Close 后晚到的 subscription 必须 Dispose，不能留在 session 里");
        }

        [Test]
        public void Reconnect_UsesExponentialBackoff()
        {
            var ts = new[]
            {
                new FakeTransport("c1"),
                new FakeTransport("c2"),
                new FakeTransport("c3"),
                new FakeTransport("c4")
            };
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: null,
                reconnectDelay: TimeSpan.FromSeconds(1),
                maxReconnectDelay: TimeSpan.FromSeconds(30));

            session.Start();
            // 先 Ready 一次：首次 Ready 之前任何 close 都直接进 Faulted，
            // 测不到 backoff。
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("e");
            scheduler.RunNext();
            ts[1].RaiseClosed("e");
            scheduler.RunNext();
            ts[2].RaiseClosed("e");
            scheduler.RunNext();
            ts[3].RaiseClosed("e");

            CollectionAssert.AreEqual(
                new[]
                {
                    TimeSpan.FromSeconds(1),
                    TimeSpan.FromSeconds(2),
                    TimeSpan.FromSeconds(4),
                    TimeSpan.FromSeconds(8)
                },
                scheduler.ScheduledDelays);
        }

        [Test]
        public void Reconnect_BackoffResetsAfterReady()
        {
            var ts = new[]
            {
                new FakeTransport("c1"),
                new FakeTransport("c2"),
                new FakeTransport("c3"),
                new FakeTransport("c4")
            };
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: null,
                reconnectDelay: TimeSpan.FromSeconds(1),
                maxReconnectDelay: TimeSpan.FromSeconds(30));

            session.Start();
            // 先把首次 Ready 拿到手，再开始测 backoff 重置。
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("e");
            scheduler.RunNext();
            ts[1].RaiseClosed("e");
            scheduler.RunNext();
            ts[2].RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            ts[2].RaiseClosed("e");
            scheduler.RunNext();
            ts[3].RaiseClosed("e");

            CollectionAssert.AreEqual(
                new[]
                {
                    TimeSpan.FromSeconds(1),
                    TimeSpan.FromSeconds(2),
                    TimeSpan.FromSeconds(1),
                    TimeSpan.FromSeconds(2)
                },
                scheduler.ScheduledDelays);
        }

        [Test]
        public void Reconnect_BackoffCapsAtMax()
        {
            var ts = new FakeTransport[6];
            for (var i = 0; i < ts.Length; i++)
                ts[i] = new FakeTransport($"c{i}");
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: null,
                reconnectDelay: TimeSpan.FromSeconds(1),
                maxReconnectDelay: TimeSpan.FromSeconds(4));

            session.Start();
            // 同样先 Ready 一次，才有 reconnect 语义可测。
            ts[0].RaiseConnected();
            for (var i = 0; i < ts.Length - 1; i++)
            {
                ts[i].RaiseClosed("e");
                scheduler.RunNext();
            }
            ts[^1].RaiseClosed("e");

            CollectionAssert.AreEqual(
                new[]
                {
                    TimeSpan.FromSeconds(1),
                    TimeSpan.FromSeconds(2),
                    TimeSpan.FromSeconds(4),
                    TimeSpan.FromSeconds(4),
                    TimeSpan.FromSeconds(4),
                    TimeSpan.FromSeconds(4)
                },
                scheduler.ScheduledDelays);
        }

        [Test]
        public void Reconnect_JitterShortensEachWaitButNotTheBackoff()
        {
            // 抖动 0.5：实际等待 = 退避延迟 × (1 - 0.5 × random)。退避序列本身不受影响，
            // 照旧按 1/2/4/8 翻倍，不会因为上一次等得短就越退越短。
            var ts = new[]
            {
                new FakeTransport("c1"),
                new FakeTransport("c2"),
                new FakeTransport("c3"),
                new FakeTransport("c4")
            };
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var randoms = new Queue<double>(new[] { 0.0, 0.5, 1.0, 0.25 });
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: null,
                reconnectDelay: TimeSpan.FromSeconds(1),
                maxReconnectDelay: TimeSpan.FromSeconds(30),
                reconnectJitter: 0.5,
                random: () => randoms.Dequeue());

            session.Start();
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("e");
            scheduler.RunNext();
            ts[1].RaiseClosed("e");
            scheduler.RunNext();
            ts[2].RaiseClosed("e");
            scheduler.RunNext();
            ts[3].RaiseClosed("e");

            CollectionAssert.AreEqual(
                new[]
                {
                    TimeSpan.FromMilliseconds(1000),
                    TimeSpan.FromMilliseconds(1500),
                    TimeSpan.FromMilliseconds(2000),
                    TimeSpan.FromMilliseconds(7000)
                },
                scheduler.ScheduledDelays);
        }

        [Test]
        public void Reconnect_JitteredWaitStaysWithinRangeAndUnderMax()
        {
            // 默认的随机源：每次等待都落在 [0.5, 1] × 退避延迟里，封顶之后也不超过上限
            var ts = new FakeTransport[8];
            for (var i = 0; i < ts.Length; i++)
                ts[i] = new FakeTransport($"c{i}");
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: null,
                reconnectDelay: TimeSpan.FromSeconds(1),
                maxReconnectDelay: TimeSpan.FromSeconds(4),
                reconnectJitter: 0.5);

            session.Start();
            ts[0].RaiseConnected();
            for (var i = 0; i < ts.Length - 1; i++)
            {
                ts[i].RaiseClosed("e");
                scheduler.RunNext();
            }
            ts[^1].RaiseClosed("e");

            var backoff = new[] { 1, 2, 4, 4, 4, 4, 4, 4 };
            Assert.AreEqual(backoff.Length, scheduler.ScheduledDelays.Count);
            for (var i = 0; i < backoff.Length; i++)
            {
                var wait = scheduler.ScheduledDelays[i].TotalSeconds;
                Assert.That(wait, Is.InRange(backoff[i] * 0.5, backoff[i]), $"第 {i} 次");
            }
        }

        [TestCase(-0.1)]
        [TestCase(1.1)]
        public void Constructor_RejectsJitterOutsideZeroToOne(double jitter)
        {
            Assert.Throws<ArgumentOutOfRangeException>(() =>
                new HeTuSessionClientBase(
                    () => new FakeTransport("c1"),
                    new FakeScheduler(),
                    reconnectJitter: jitter));
        }

        [Test]
        public void Reconnect_AfterMaxAttempts_EntersFaultedAndStopsRetrying()
        {
            var ts = new[]
            {
                new FakeTransport("c1"),
                new FakeTransport("c2"),
                new FakeTransport("c3"),
                new FakeTransport("never-used")
            };
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: null,
                reconnectDelay: TimeSpan.FromSeconds(1),
                maxReconnectDelay: TimeSpan.FromSeconds(30),
                maxReconnectAttempts: 3);

            var observed = new List<HeTuSessionState>();
            session.StateChanged += observed.Add;

            session.Start();
            // 先 Ready 一次。pre-Ready 任何 close 都直接 Faulted，测不到"重试 N 次"。
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("fail 1");
            scheduler.RunNext();
            ts[1].RaiseClosed("fail 2");
            scheduler.RunNext();
            ts[2].RaiseClosed("fail 3");

            Assert.AreEqual(HeTuSessionState.Faulted, session.State);
            Assert.Contains(HeTuSessionState.Faulted, observed);
            Assert.AreEqual(0, scheduler.PendingCount,
                "no further reconnect should be scheduled after Faulted");
            Assert.AreEqual(0, ts[3].ConnectCount,
                "the 4th transport should never be constructed");
        }

        [Test]
        public void Faulted_FailsPendingCallsAndWatchesAndRejectsNewWork()
        {
            var ts = new[] { new FakeTransport("c1") };
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: null,
                reconnectDelay: TimeSpan.FromSeconds(1),
                maxReconnectDelay: TimeSpan.FromSeconds(30),
                maxReconnectAttempts: 1);

            session.Start();

            Exception callFailure = null;
            Exception watchFailure = null;
            session.CallSystem("noop", Array.Empty<object>(),
                _ => Assert.Fail("call should not succeed"),
                ex => callFailure = ex);
            session.WatchRow<TestComponent>("id", 1L, null,
                _ => Assert.Fail("watch should not succeed"),
                ex => watchFailure = ex);

            ts[0].RaiseClosed("fatal");

            Assert.AreEqual(HeTuSessionState.Faulted, session.State);
            Assert.NotNull(callFailure, "queued CallSystem must fail when entering Faulted");
            Assert.NotNull(watchFailure, "queued WatchRow must fail when entering Faulted");

            Assert.Throws<HeTuNotReadyException>(() =>
                session.CallSystem("noop", Array.Empty<object>(),
                    _ => { }, _ => { }));
        }

        [Test]
        public void Close_CancelsScheduledReconnectAndStopsSession()
        {
            var first = new FakeTransport("c1");
            var second = new FakeTransport("c2");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { first, second }),
                scheduler);

            session.Start();
            first.RaiseConnected();
            first.RaiseClosed("network lost");

            Assert.AreEqual(1, scheduler.PendingCount);

            session.Close();
            scheduler.RunNext();

            Assert.AreEqual(HeTuSessionState.Stopped, session.State);
            Assert.AreEqual(0, second.ConnectCount);
        }

        // ----- Code-review 4 个问题对应的 TDD 用例 -----

        // 问题 #1：Ready 触发顺序破坏 FIFO。
        [Test]
        public void Ready_HandlerInvokedAfterPendingCallsFlushed()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                scheduler);

            session.Start();
            session.CallSystem("queued-before-ready", Array.Empty<object>(),
                _ => { }, _ => { });

            session.Ready += () =>
            {
                session.CallSystem("issued-from-ready-handler",
                    Array.Empty<object>(), _ => { }, _ => { });
            };

            transport.RaiseConnected();

            Assert.AreEqual(2, transport.Calls.Count);
            Assert.AreEqual("queued-before-ready",
                transport.Calls[0].SystemName,
                "排队请求必须先于 Ready 回调里新发的请求送出");
            Assert.AreEqual("issued-from-ready-handler",
                transport.Calls[1].SystemName);
        }

        // 问题 #2：用户回调抛异常会打断 Close 的清理循环。
        [Test]
        public void Close_OnePendingCallFailedHandlerThrows_OthersStillNotified()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }),
                scheduler);

            session.Start();

            var firstFailed = false;
            var secondFailed = false;
            session.CallSystem("first", Array.Empty<object>(), _ => { },
                _ =>
                {
                    firstFailed = true;
                    throw new InvalidOperationException("user handler boom");
                });
            session.CallSystem("second", Array.Empty<object>(), _ => { },
                _ => secondFailed = true);

            Assert.DoesNotThrow(() => session.Close(),
                "Close 不应把用户回调里的异常向外抛");
            Assert.IsTrue(firstFailed, "first pending 必须被通知");
            Assert.IsTrue(secondFailed,
                "first 的 OnFailed 抛异常后,second 仍必须被通知");
            Assert.AreEqual(HeTuSessionState.Stopped, session.State,
                "Close 必须能跑完到 Stopped 终态");
        }

        // 问题 #3：transport-level 重试耗尽时未触发 Faulted 事件。
        // (现在还顺便覆盖了 post-Ready 重试用尽的语义，因为只有 Ready 之后才会进退避循环。)
        [Test]
        public void Reconnect_AfterMaxAttempts_FiresFaultedEvent()
        {
            var ts = new[]
            {
                new FakeTransport("c1"),
                new FakeTransport("c2")
            };
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: null,
                reconnectDelay: TimeSpan.FromSeconds(1),
                maxReconnectDelay: TimeSpan.FromSeconds(30),
                maxReconnectAttempts: 1);

            Exception observed = null;
            session.Faulted += ex => observed = ex;

            session.Start();
            // 先 Ready 一次解锁 reconnect 语义；再断线触发 maxAttempts=1 退尽。
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("fatal close reason");

            Assert.AreEqual(HeTuSessionState.Faulted, session.State);
            Assert.IsNotNull(observed,
                "transport 重试耗尽进入 Faulted 终态前必须 invoke Faulted 事件");
            StringAssert.Contains("fatal close reason", observed.Message);
        }

        // pre-Ready 任何 close 都直接 Faulted——不重试，因为重试同一份配置无意义。
        [Test]
        public void PreReady_TransportClose_EntersFaultedImmediately()
        {
            var ts = new[]
            {
                new FakeTransport("c1"),
                new FakeTransport("never-used")
            };
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: null,
                reconnectDelay: TimeSpan.FromSeconds(1),
                maxReconnectDelay: TimeSpan.FromSeconds(30),
                maxReconnectAttempts: 20); // 给得很高，确认不依赖耗尽

            Exception observed = null;
            session.Faulted += ex => observed = ex;

            session.Start();
            ts[0].RaiseClosed("server-side rejection");

            Assert.AreEqual(HeTuSessionState.Faulted, session.State,
                "pre-Ready close 不应进入 reconnect 循环");
            Assert.IsNotNull(observed);
            StringAssert.Contains("server-side rejection", observed.Message);
            Assert.AreEqual(0, scheduler.PendingCount,
                "pre-Ready close 不应排重连");
            Assert.AreEqual(0, ts[1].ConnectCount,
                "第二条 transport 不应被构造");
        }

        // pre-Ready bootstrap/restore 抛出同样不重试——凭据/配置错误重试无用。
        [Test]
        public void PreReady_BootstrapFailure_EntersFaultedImmediately()
        {
            var ts = new[]
            {
                new FakeTransport("c1"),
                new FakeTransport("never-used")
            };
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: _ =>
                    Future.Failed(new InvalidOperationException("bad credentials")),
                reconnectDelay: TimeSpan.FromSeconds(1),
                maxReconnectDelay: TimeSpan.FromSeconds(30),
                maxReconnectAttempts: 20);

            Exception observed = null;
            session.Faulted += ex => observed = ex;

            session.Start();
            ts[0].RaiseConnected();

            Assert.AreEqual(HeTuSessionState.Faulted, session.State);
            Assert.IsNotNull(observed);
            StringAssert.Contains("bad credentials", observed.Message);
            Assert.AreEqual(0, scheduler.PendingCount);
            Assert.AreEqual(0, ts[1].ConnectCount);
        }

        // socket 关闭只要还会重试，也得通知 Faulted 事件；不能等到终态才告诉用户。
        [Test]
        public void Reconnect_TransientClose_FiresFaultedEventPerAttempt()
        {
            var ts = new[]
            {
                new FakeTransport("c1"),
                new FakeTransport("c2"),
                new FakeTransport("c3")
            };
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: null,
                reconnectDelay: TimeSpan.FromMilliseconds(10),
                maxReconnectDelay: TimeSpan.FromMilliseconds(10),
                maxReconnectAttempts: 0); // 不限次：永不进 Faulted 终态

            var observed = new List<Exception>();
            session.Faulted += observed.Add;

            session.Start();
            // 先 Ready 一次解锁 reconnect 语义；之后每次 close 都走重连而非 Faulted。
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("drop 1");
            scheduler.RunNext();
            ts[1].RaiseClosed("drop 2");
            // 不再 RunNext，状态留在 Reconnecting 等下一次。

            Assert.AreEqual(2, observed.Count,
                "每次 socket 关闭都应触发一次 Faulted 事件（即使会继续重试）");
            StringAssert.Contains("drop 1", observed[0].Message);
            StringAssert.Contains("drop 2", observed[1].Message);
            Assert.AreNotEqual(HeTuSessionState.Faulted, session.State,
                "maxReconnectAttempts=0 时不应进入 Faulted 终态");
        }

        // 被顶号（服务端 close 4001）= 账号在别处登录了。重连会重跑 bootstrap（登录）把对方
        // 顶掉，两边互踢 → 不重连，直接进 Faulted 终态，异常是 HeTuKickedException，应用据此提示。
        [Test]
        public void Kicked_EntersFaultedWithoutReconnect()
        {
            var ts = new[] { new FakeTransport("c1"), new FakeTransport("never-used") };
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: null,
                reconnectDelay: TimeSpan.FromSeconds(1),
                maxReconnectAttempts: 0); // 不限次重连也不重连

            var faults = new List<Exception>();
            session.Faulted += faults.Add;

            session.Start();
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("kicked", HeTuCloseCode.Kicked);

            Assert.AreEqual(HeTuSessionState.Faulted, session.State);
            Assert.AreEqual(0, scheduler.PendingCount, "被顶号后不应安排重连");
            Assert.AreEqual(0, ts[1].ConnectCount, "被顶号后不应建新连接");
            Assert.AreEqual(1, faults.Count);
            Assert.IsInstanceOf<HeTuKickedException>(faults[0]);

            var f = session.WaitForReady(TimeSpan.FromSeconds(5));
            Assert.IsTrue(f.IsFailed);
            Assert.IsInstanceOf<HeTuKickedException>(f.Exception);
            Assert.Throws<HeTuNotReadyException>(() =>
                session.CallSystem("noop", Array.Empty<object>(), _ => { }, _ => { }));
        }

        // 重连后的 bootstrap（登录）还没跑完就被顶号：同样不再重连
        [Test]
        public void Kicked_DuringReconnectBootstrap_EntersFaulted()
        {
            var ts = new[]
            {
                new FakeTransport("c1"),
                new FakeTransport("c2"),
                new FakeTransport("never-used")
            };
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var bootstrapCount = 0;
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: _ =>
                {
                    bootstrapCount++;
                    // 首次登录立即完成；重连后的那次挂着，等被顶号打断
                    return bootstrapCount == 1 ? Future.Completed : new Promise().Future;
                },
                reconnectDelay: TimeSpan.FromSeconds(1),
                maxReconnectAttempts: 0);

            Exception lastFault = null;
            session.Faulted += ex => lastFault = ex;

            session.Start();
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("network lost");
            scheduler.RunNext();
            ts[1].RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Bootstrapping, session.State);

            ts[1].RaiseClosed("kicked", HeTuCloseCode.Kicked);

            Assert.AreEqual(HeTuSessionState.Faulted, session.State);
            Assert.IsInstanceOf<HeTuKickedException>(lastFault);
            Assert.AreEqual(0, scheduler.PendingCount);
            Assert.AreEqual(0, ts[2].ConnectCount);
        }

        // 请求被拒（服务端 close 4002）= 客户端越界，比如客户端比服务器新、调了服务器上还没有的
        // System。重连后再调一样会被断开，周期性掉线 → 不重连，直接进 Faulted 终态。
        // 4000-4999 段都是河图的终态码，以后新增的（这里用 4099 代表）老 SDK 也不重连。
        [TestCase(HeTuCloseCode.Rejected)]
        [TestCase(4099)]
        public void TerminalCloseCode_EntersFaultedWithoutReconnect(int code)
        {
            var ts = new[] { new FakeTransport("c1"), new FakeTransport("never-used") };
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: null,
                reconnectDelay: TimeSpan.FromSeconds(1),
                maxReconnectAttempts: 0); // 不限次重连也不重连

            var faults = new List<Exception>();
            session.Faulted += faults.Add;

            session.Start();
            ts[0].RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            ts[0].RaiseClosed("rejected", code);

            Assert.AreEqual(HeTuSessionState.Faulted, session.State);
            Assert.AreEqual(0, scheduler.PendingCount, "终态 close 码不应安排重连");
            Assert.AreEqual(0, ts[1].ConnectCount, "终态 close 码不应建新连接");
            Assert.AreEqual(1, faults.Count);
            var rejected = faults[0] as HeTuConnectionRejectedException;
            Assert.IsNotNull(rejected, $"异常类型不对：{faults[0]}");
            Assert.AreEqual(code, rejected.Code);
            Assert.AreEqual("rejected", rejected.Reason);

            var f = session.WaitForReady(TimeSpan.FromSeconds(5));
            Assert.IsTrue(f.IsFailed);
            Assert.AreSame(faults[0], f.Exception);
        }

        // 服务端内部出错（close 1011，如后端连不上）不是客户端的错，照常退避重连
        [Test]
        public void InternalErrorCloseCode_Reconnects()
        {
            var ts = new[] { new FakeTransport("c1"), new FakeTransport("c2") };
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: null,
                reconnectDelay: TimeSpan.FromSeconds(1),
                maxReconnectAttempts: 0);

            session.Start();
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("internal error", HeTuCloseCode.InternalError);

            Assert.AreNotEqual(HeTuSessionState.Faulted, session.State);
            Assert.AreEqual(1, scheduler.PendingCount, "服务端出错应安排重连");
            scheduler.RunNext();
            ts[1].RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Ready, session.State);
        }

        [TestCase(HeTuCloseCode.Normal, false)]
        [TestCase(HeTuCloseCode.Abnormal, false)]
        [TestCase(HeTuCloseCode.InternalError, false)]
        [TestCase(3999, false)]
        [TestCase(HeTuCloseCode.Kicked, true)]
        [TestCase(HeTuCloseCode.Rejected, true)]
        [TestCase(4999, true)]
        [TestCase(5000, false)]
        public void CloseCode_IsTerminal(int code, bool terminal)
        {
            Assert.AreEqual(terminal, HeTuCloseCode.IsTerminal(code));
        }

        // 重连阶段 bootstrap（登录）主动抛异常 = 票据/凭据被永久拒绝（如 STALE_TICKET）,
        // 重跑同样的 bootstrap 不会有不同结果 → 直接进 Faulted 终态,不浪费重试次数。
        [Test]
        public void Reconnect_BootstrapThrows_EntersFaultedImmediately_WithoutRetry()
        {
            var first = new FakeTransport("c1");
            var second = new FakeTransport("c2");
            var third = new FakeTransport("never-used");
            var q = new Queue<FakeTransport>(new[] { first, second, third });
            var scheduler = new FakeScheduler();
            var bootstrapCalls = 0;
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: _ =>
                {
                    bootstrapCalls++;
                    return bootstrapCalls == 1
                        ? Future.Completed
                        : Future.Failed(new InvalidOperationException(
                            "round login rejected: STALE_TICKET"));
                },
                reconnectDelay: TimeSpan.FromSeconds(1),
                maxReconnectDelay: TimeSpan.FromSeconds(30),
                maxReconnectAttempts: 20);

            Exception observed = null;
            session.Faulted += ex => observed = ex;

            session.Start();
            first.RaiseConnected(); // 首次 bootstrap 成功 → Ready
            Assert.AreEqual(HeTuSessionState.Ready, session.State);

            first.RaiseClosed("network lost"); // 掉线（socket drop）→ 应正常重连
            scheduler.RunNext();
            second.RaiseConnected(); // 第二次 bootstrap 抛异常（socket 仍存活）

            Assert.AreEqual(HeTuSessionState.Faulted, session.State,
                "重连阶段 bootstrap 主动抛异常应直接进 Faulted 终态,而不是继续重试");
            Assert.IsNotNull(observed);
            StringAssert.Contains("STALE_TICKET", observed.Message);
            Assert.AreEqual(0, scheduler.PendingCount,
                "bootstrap 抛异常进终态后不应再排重连");
            Assert.AreEqual(0, third.ConnectCount,
                "不应再构造第三条 transport");
        }

        // 但 bootstrap 抛的是 OperationCanceledException（取消,如退出/切场景）不算永久
        // 拒绝——不进 Faulted,仍按普通失败继续重连。
        [Test]
        public void Reconnect_BootstrapCanceled_DoesNotFault_StillReconnects()
        {
            var first = new FakeTransport("c1");
            var second = new FakeTransport("c2");
            var third = new FakeTransport("c3");
            var q = new Queue<FakeTransport>(new[] { first, second, third });
            var scheduler = new FakeScheduler();
            var bootstrapCalls = 0;
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: _ =>
                {
                    bootstrapCalls++;
                    return bootstrapCalls == 1
                        ? Future.Completed
                        : Future.Failed(new OperationCanceledException("canceled"));
                },
                reconnectDelay: TimeSpan.FromSeconds(1),
                maxReconnectDelay: TimeSpan.FromSeconds(30),
                maxReconnectAttempts: 20);

            session.Start();
            first.RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Ready, session.State);

            first.RaiseClosed("network lost");
            scheduler.RunNext();
            second.RaiseConnected(); // 第二次 bootstrap 抛 OCE

            Assert.AreNotEqual(HeTuSessionState.Faulted, session.State,
                "bootstrap 抛 OperationCanceledException 不应被当作永久拒绝进 Faulted");
            Assert.AreEqual(1, scheduler.PendingCount,
                "OCE 应按普通失败继续排重连");
        }

        // 用户在 Faulted 回调里主动 Close 时，不应再调度新的重连或进 Faulted 终态。
        [Test]
        public void FaultedCallback_CallingClose_ShortCircuitsReconnect()
        {
            var ts = new[]
            {
                new FakeTransport("c1"),
                new FakeTransport("never-used")
            };
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: null,
                reconnectDelay: TimeSpan.FromMilliseconds(10),
                maxReconnectDelay: TimeSpan.FromMilliseconds(10),
                maxReconnectAttempts: 0);

            session.Faulted += _ => session.Close();

            session.Start();
            ts[0].RaiseClosed("user-aborted");

            Assert.AreEqual(HeTuSessionState.Stopped, session.State,
                "Faulted 回调里 Close 应该让 session 进 Stopped 而不是 Reconnecting/Faulted");
            Assert.AreEqual(0, scheduler.PendingCount,
                "Close 后不应再排重连");
            Assert.AreEqual(0, ts[1].ConnectCount,
                "第二条 transport 不应被构造");
        }

        // 问题 #4：bootstrap/restore 失败时 transport 只 Dispose 未 Close。
        [Test]
        public void Bootstrap_Failure_ClosesUnderlyingTransport()
        {
            var transport = new FakeTransport("c1");
            var fallback = new FakeTransport("c2");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport, fallback }),
                scheduler,
                _ => Future.Failed(new InvalidOperationException("bootstrap failed")));

            session.Start();
            transport.RaiseConnected();

            Assert.IsFalse(transport.IsConnected,
                "应用层 bootstrap 失败时 session 必须主动 Close 还活着的 transport, "
                + "否则要等到 TCP keepalive 服务器才会回收连接");
        }

        // -------- WaitForReady --------

        [Test]
        public void WaitForReady_OnAlreadyReady_CompletesImmediately()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }), scheduler);

            session.Start();
            transport.RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Ready, session.State);

            var f = session.WaitForReady(TimeSpan.FromSeconds(5));

            Assert.IsTrue(f.IsCompleted);
            Assert.IsFalse(f.IsFailed);
            Assert.AreEqual(0, scheduler.PendingCount,
                "已 Ready 时不应再排定 timeout");
        }

        [Test]
        public void WaitForReady_OnAlreadyClosed_FailsAsObjectDisposed()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }), scheduler);
            session.Close();

            var f = session.WaitForReady(TimeSpan.FromSeconds(5));

            Assert.IsTrue(f.IsFailed);
            Assert.IsInstanceOf<ObjectDisposedException>(f.Exception);
        }

        [Test]
        public void WaitForReady_OnAlreadyFaulted_FailsWithLastFault()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }), scheduler);

            session.Start();
            transport.RaiseClosed("network lost"); // 首次 Ready 前关闭 → Faulted

            Assert.AreEqual(HeTuSessionState.Faulted, session.State);

            var f = session.WaitForReady(TimeSpan.FromSeconds(5));

            Assert.IsTrue(f.IsFailed);
            Assert.IsNotNull(f.Exception);
            StringAssert.Contains("network lost", f.Exception.Message);
        }

        [Test]
        public void WaitForReady_CompletesWhen_TransitionsToReady()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }), scheduler);

            session.Start();
            var f = session.WaitForReady(TimeSpan.FromSeconds(5));
            Assert.IsFalse(f.IsCompleted);

            transport.RaiseConnected();

            Assert.IsTrue(f.IsCompleted);
            Assert.IsFalse(f.IsFailed);
        }

        [Test]
        public void WaitForReady_FailsWhen_TransitionsToFaulted_CarryingFault()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }), scheduler);

            session.Start();
            var f = session.WaitForReady(TimeSpan.FromSeconds(5));

            transport.RaiseClosed("bad creds");

            Assert.IsTrue(f.IsFailed);
            StringAssert.Contains("bad creds", f.Exception.Message);
        }

        [Test]
        public void WaitForReady_FailsAsOperationCanceled_WhenSessionStops()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }), scheduler);

            session.Start();
            var f = session.WaitForReady(TimeSpan.FromSeconds(5));

            session.Close();

            Assert.IsTrue(f.IsFailed);
            Assert.IsInstanceOf<OperationCanceledException>(f.Exception);
        }

        [Test]
        public void WaitForReady_TimeoutFires_ClosesSessionAndFailsWithTimeoutException()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }), scheduler);

            session.Start();
            var f = session.WaitForReady(TimeSpan.FromSeconds(5));

            Assert.IsFalse(f.IsCompleted);
            Assert.AreEqual(1, scheduler.PendingCount, "应排定 timeout");

            scheduler.RunNext(); // 触发 timeout

            Assert.IsTrue(f.IsFailed);
            Assert.IsInstanceOf<TimeoutException>(f.Exception);
            Assert.AreEqual(HeTuSessionState.Stopped, session.State,
                "timeout 内部应调用 Close 关闭会话");
        }

        [Test]
        public void WaitForReady_ZeroTimeout_DoesNotSchedule()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }), scheduler);

            session.Start();
            var f = session.WaitForReady(TimeSpan.Zero);

            Assert.IsFalse(f.IsCompleted);
            Assert.AreEqual(0, scheduler.PendingCount,
                "传 Zero 时不应排定 timer——调用方愿意一直等");
        }

        [Test]
        public void WaitForReady_TimerNoOp_AfterReady()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }), scheduler);

            session.Start();
            var f = session.WaitForReady(TimeSpan.FromSeconds(5));

            transport.RaiseConnected();
            Assert.IsTrue(f.IsCompleted);
            Assert.IsFalse(f.IsFailed);

            // 即使再驱动 scheduler，已被 Unwire 释放的 timer 不应再翻动状态
            scheduler.RunNext();
            Assert.AreEqual(HeTuSessionState.Ready, session.State);
        }

        // -------- SetBootstrap --------
        // 主用例：先匿名 Connect → Ready → 用户点登录后 SetBootstrap → 断线
        // 重连时跑这个新装的 bootstrap（典型"登录后才提权"流程）。
        [Test]
        public void SetBootstrap_AfterReady_NextReconnectUsesIt()
        {
            var ts = new[]
            {
                new FakeTransport("c1"),
                new FakeTransport("c2")
            };
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: null,
                TimeSpan.FromSeconds(1),
                TimeSpan.FromSeconds(1),
                maxReconnectAttempts: 0);

            session.Start();
            ts[0].RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Ready, session.State);

            var calls = new List<string>();
            session.SetBootstrap(_ =>
            {
                calls.Add("login");
                return Future.Completed;
            });

            ts[0].RaiseClosed("network");
            scheduler.RunNext();
            ts[1].RaiseConnected();

            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            CollectionAssert.AreEqual(new[] { "login" }, calls,
                "断线重连必须跑用 SetBootstrap 设置的新 bootstrap");
        }

        // 清空场景（用户退登 / 切账号前先收回登录态）。
        [Test]
        public void SetBootstrap_ToNull_NextReconnectSkipsBootstrap()
        {
            var ts = new[]
            {
                new FakeTransport("c1"),
                new FakeTransport("c2")
            };
            var q = new Queue<FakeTransport>(ts);
            var scheduler = new FakeScheduler();
            var calls = new List<string>();
            var session = new HeTuSessionClientBase(
                () => q.Dequeue(),
                scheduler,
                bootstrap: _ =>
                {
                    calls.Add("initial");
                    return Future.Completed;
                },
                TimeSpan.FromSeconds(1),
                TimeSpan.FromSeconds(1),
                maxReconnectAttempts: 0);

            session.Start();
            ts[0].RaiseConnected();
            Assert.AreEqual(1, calls.Count);

            session.SetBootstrap(null);

            ts[0].RaiseClosed("network");
            scheduler.RunNext();
            ts[1].RaiseConnected();

            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            Assert.AreEqual(1, calls.Count,
                "SetBootstrap(null) 后断线重连不应再跑旧 bootstrap");
        }

        // SetBootstrap 是配置型 API：不能打断当前 Ready 会话，也不能触发事件。
        [Test]
        public void SetBootstrap_OnReady_DoesNotChangeStateOrFireEvent()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var session = CreateSession(
                new Queue<FakeTransport>(new[] { transport }), scheduler);

            session.Start();
            transport.RaiseConnected();
            var stateChanges = new List<HeTuSessionState>();
            session.StateChanged += stateChanges.Add;

            session.SetBootstrap(_ => Future.Completed);

            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            Assert.AreEqual(0, stateChanges.Count,
                "SetBootstrap 不应触发 StateChanged");
        }

        // 构造时未传 bootstrap，Start 之前 SetBootstrap → 首次连接就用它。
        // 等价于"晚到的 ctor 参数"，避免调用方为了换 bootstrap 而必须重建 core。
        [Test]
        public void SetBootstrap_BeforeStart_TakesEffectOnFirstConnect()
        {
            var transport = new FakeTransport("c1");
            var scheduler = new FakeScheduler();
            var calls = new List<string>();
            var session = new HeTuSessionClientBase(
                () => transport,
                scheduler,
                bootstrap: null,
                TimeSpan.Zero);

            session.SetBootstrap(_ =>
            {
                calls.Add("login");
                return Future.Completed;
            });

            session.Start();
            transport.RaiseConnected();

            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            CollectionAssert.AreEqual(new[] { "login" }, calls);
        }

        // -------- helpers --------

        private static HeTuSessionClientBase CreateSession(
            Queue<FakeTransport> transports,
            FakeScheduler scheduler,
            HeTuSessionBootstrap bootstrap = null,
            TimeSpan? requestTimeout = null)
        {
            return new HeTuSessionClientBase(
                () => transports.Dequeue(),
                scheduler,
                bootstrap,
                TimeSpan.Zero,
                requestTimeout: requestTimeout);
        }

        private sealed class TestComponent : IBaseComponent
        {
            public long ID { get; set; }
            public int Value { get; set; }
        }

        private sealed class FakeTransport : IHeTuSessionTransport
        {
            private readonly FakeRemoteClient _remoteClient = new();

            public FakeTransport(string name)
            {
                Name = name;
                _remoteClient.ForceConnected();
            }

            public string Name { get; }
            public bool HoldCallsOpen { get; set; }

            // 非 null 时，CallSystem 以 CallOutcome.Failed + 该原因完成（模拟服务端 err 帧）。
            public string FailCallsWithReason { get; set; }

            // 非 null 时，CallSystem 当场抛出它、什么都不发（模拟参数没法序列化，编码时就抛）
            public Exception ThrowOnCall { get; set; }

            // 非 null 时，WatchRow / WatchRange / WatchTable 当场抛出它、什么都不发（模拟参数没法
            // 序列化，或同一 id 已用别的类型订过）
            public Exception ThrowOnWatch { get; set; }
            public bool HoldWatchCallbacks { get; set; }

            // 为 true 时任何 watch 派发都当场回 canceled，模拟物理层已不可用但
            // Closed 事件没送达（WatchRow/RangeSync 的 EnsureConnected 直接回绝）。
            public bool CancelWatchDispatch { get; set; }
            public bool IsConnected { get; private set; }
            public bool IsDisposed { get; private set; }
            public int ConnectCount { get; private set; }
            public List<string> Operations { get; } = new();
            public List<CallRecord> Calls { get; } = new();
            public List<(string Index, object Value)> WatchedRows { get; } = new();
            public List<(string Index, object Left, object Right, int Limit, bool Desc,
                bool Force)> WatchedRanges { get; } = new();

            // 每次 WatchRow / WatchRange 收到的 group（与上面两张表一一对应），没给时为 null
            public List<IReadOnlyDictionary<string, object>> WatchedRowGroups { get; } =
                new();
            public List<IReadOnlyDictionary<string, object>> WatchedRangeGroups { get; } =
                new();
            public Dictionary<(string Index, object Value), TestComponent> RowResults
            {
                get;
            } = new();
            public Dictionary<(string Index, object Left, object Right, int Limit,
                bool Desc, bool Force), List<TestComponent>> RangeResults { get; } = new();
            public List<string> WatchedTables { get; } = new();
            public Dictionary<string, List<TestComponent>> TableResults { get; } = new();
            public ManagedSubscriptionCore LastIssuedSubscription { get; private set; }
            public int HeldWatchCount => _heldWatches.Count;
            private readonly List<Action<bool>> _heldWatches = new();

            // 等推送的调用收到 rsp 时的通知（onAnswered），按系统名；测试用 AnswerHeldPushCall 触发
            private readonly Dictionary<string, Action<JsonObject>> _answerers = new();

            // 模拟服务端已回 rsp、sync 还没到（调用仍挂着）
            public void AnswerHeldPushCall(string systemName) =>
                _answerers[systemName](null);

            public void ReleaseHeldWatches(bool canceled)
            {
                var snapshot = _heldWatches.ToArray();
                _heldWatches.Clear();
                foreach (var responder in snapshot)
                    responder(canceled);
            }

            public event Action Connected;
            public event Action<int, string> Closed;

            public void Connect()
            {
                ConnectCount++;
                Operations.Add("connect");
            }

            public void Close() => IsConnected = false;

            public void RaiseConnected()
            {
                IsConnected = true;
                Connected?.Invoke();
            }

            public void RaiseClosed(string reason, int code = HeTuCloseCode.Abnormal)
            {
                IsConnected = false;
                Closed?.Invoke(code, reason);
            }

            // 模拟 socket 静默死亡：底层连接没了,但 Closed 事件没送达(典型如
            // Editor 关 Domain Reload 后停 Play,OnClose 卡在未派发的事件队列里),
            // 会话状态因此 stale 在 Ready。
            public void SimulateSilentDrop() => IsConnected = false;

            // 为 true 时调用当场被回绝、什么都不发（模拟 client 缓存的状态已不是 Connected，
            // CallSystemSync 的 EnsureConnected 当场以 Canceled 回调）
            public bool CancelCallsAtDispatch { get; set; }

            // ---- 帧计数与探活 ----

            public long ReceivedFrames { get; private set; }

            // 模拟收到别的帧（推送、别的回复）
            public void SimulateFrames(int count = 1) => ReceivedFrames += count;

            public int ProbeCount { get; private set; }

            // 为 true 时探活当场被回绝、什么都不发
            public bool RejectProbes { get; set; }

            // 为 true 时探活当场回复；否则挂住，测试用 ReplyProbes / CancelProbes 释放
            public bool AutoReplyProbes { get; set; }

            private readonly List<Action<bool>> _heldProbes = new();

            public bool Probe(Action<bool> onReplied)
            {
                if (RejectProbes)
                    return false;
                ProbeCount++;
                if (AutoReplyProbes)
                {
                    ReceivedFrames++;
                    onReplied(true);
                    return true;
                }

                _heldProbes.Add(onReplied);
                return true;
            }

            public void ReplyProbes()
            {
                var snapshot = _heldProbes.ToArray();
                _heldProbes.Clear();
                foreach (var respond in snapshot)
                {
                    ReceivedFrames++;
                    respond(true);
                }
            }

            public void CancelProbes()
            {
                var snapshot = _heldProbes.ToArray();
                _heldProbes.Clear();
                foreach (var respond in snapshot)
                    respond(false);
            }

            // HoldCallsOpen 时挂住的调用，测试用 ReleaseHeldCalls 以指定结果释放
            private readonly List<Action<JsonObject, CallOutcome, string>> _heldCalls = new();

            public void ReleaseHeldCalls(CallOutcome outcome)
            {
                var snapshot = _heldCalls.ToArray();
                _heldCalls.Clear();
                foreach (var respond in snapshot)
                    respond(null, outcome, null);
            }

            public bool CallSystem(string systemName, object[] args,
                Action<JsonObject, CallOutcome, string> onResponse,
                bool awaitPush = false,
                Action<JsonObject> onAnswered = null)
            {
                if (ThrowOnCall != null)
                    throw ThrowOnCall;
                if (CancelCallsAtDispatch)
                    return false;

                Calls.Add(new CallRecord(systemName, args, awaitPush));
                if (onAnswered != null)
                    _answerers[systemName] = onAnswered;
                if (HoldCallsOpen)
                {
                    _heldCalls.Add(onResponse);
                    return true;
                }
                if (FailCallsWithReason != null)
                    onResponse(null, CallOutcome.Failed, FailCallsWithReason);
                else
                    onResponse(null, CallOutcome.Completed, null);
                return true;
            }

            public void WatchRow<T>(
                string index, object value,
                Action<ManagedRowCore<T>, bool, Exception> onResponse,
                string componentName = null,
                ManagedRowCore<T> reusable = null,
                StackTrace creationTrace = null,
                IReadOnlyDictionary<string, object> group = null)
                where T : IBaseComponent
            {
                if (ThrowOnWatch != null)
                    throw ThrowOnWatch;
                Operations.Add("watch-row");
                WatchedRows.Add((index, value));
                WatchedRowGroups.Add(group);
                if (CancelWatchDispatch)
                {
                    onResponse(null, true, null);
                    return;
                }

                void Respond(bool canceled)
                {
                    if (canceled)
                    {
                        onResponse(null, true, null);
                        return;
                    }

                    if (!RowResults.TryGetValue((index, value), out var result))
                    {
                        onResponse(null, false, null);
                        return;
                    }

                    var compName = componentName ?? typeof(T).Name;
                    var row = (T)(IBaseComponent)result;
                    var subId = HeTuClientBase.MakeSubId(
                        compName, "id", row.ID, null, 1, false);
                    ManagedRowCore<T> resolved;
                    if (reusable != null)
                    {
                        reusable.Rebind(subId, row, _remoteClient);
                        resolved = reusable;
                    }
                    else
                    {
                        resolved = new ManagedRowCore<T>(
                            subId, compName, row, _remoteClient, creationTrace);
                    }

                    LastIssuedSubscription = resolved;
                    onResponse(resolved, false, null);
                }

                if (HoldWatchCallbacks)
                {
                    _heldWatches.Add(Respond);
                    return;
                }

                Respond(false);
            }

            public void WatchRange<T>(
                string index, object left, object right, int limit,
                Action<ManagedIndexCore<T>, bool, Exception> onResponse,
                bool desc = false, bool force = true, string componentName = null,
                ManagedIndexCore<T> reusable = null,
                StackTrace creationTrace = null,
                IReadOnlyDictionary<string, object> group = null)
                where T : IBaseComponent
            {
                if (ThrowOnWatch != null)
                    throw ThrowOnWatch;
                Operations.Add("watch-range");
                var key = (index, left, right, limit, desc, force);
                WatchedRanges.Add(key);
                WatchedRangeGroups.Add(group);
                if (CancelWatchDispatch)
                {
                    onResponse(null, true, null);
                    return;
                }
                // 结果设成 null = 服务端回 None（force=false 时范围是空的）
                if (RangeResults[key] == null)
                {
                    onResponse(null, false, null);
                    return;
                }

                var rows = RangeResults[key].Cast<T>().ToList();
                componentName ??= typeof(T).Name;
                // 同服务端：带 group 的 sub_id 在单列格式后面跟 {键=值,...}（键按名字排序）
                var subId = HeTuClientBase.MakeSubId(
                    componentName, index, left, right, limit, desc);
                if (group != null)
                    subId += "{" + string.Join(",", group.OrderBy(p => p.Key,
                        StringComparer.Ordinal).Select(p => $"{p.Key}={p.Value}")) + "}";
                if (reusable != null)
                {
                    reusable.Rebind(subId, rows, _remoteClient);
                    onResponse(reusable, false, null);
                    return;
                }

                var subscription = new ManagedIndexCore<T>(
                    subId, componentName, rows, _remoteClient, creationTrace);
                subscription.ConfigureRestoreQuery(index, left, right, limit, desc,
                    force, group);
                onResponse(subscription, false, null);
            }

            public void WatchTable<T>(
                Action<ManagedIndexCore<T>, bool, Exception> onResponse,
                string componentName = null,
                ManagedIndexCore<T> reusable = null,
                StackTrace creationTrace = null)
                where T : IBaseComponent
            {
                if (ThrowOnWatch != null)
                    throw ThrowOnWatch;
                Operations.Add("watch-table");
                componentName ??= typeof(T).Name;
                WatchedTables.Add(componentName);
                if (CancelWatchDispatch)
                {
                    onResponse(null, true, null);
                    return;
                }
                // 结果设成 null = 服务端回 None（行数超上限、没了权限）
                if (TableResults[componentName] == null)
                {
                    onResponse(null, false, null);
                    return;
                }

                var rows = TableResults[componentName].Cast<T>().ToList();
                var subId = HeTuClientBase.MakeTableSubId(componentName);
                if (reusable != null)
                {
                    reusable.Rebind(subId, rows, _remoteClient);
                    onResponse(reusable, false, null);
                    return;
                }

                var subscription = new ManagedIndexCore<T>(
                    subId, componentName, rows, _remoteClient, creationTrace);
                subscription.ConfigureRestoreTable();
                onResponse(subscription, false, null);
            }

            public void Dispose() => IsDisposed = true;

            public readonly struct CallRecord
            {
                public CallRecord(string systemName, object[] args, bool awaitPush)
                {
                    SystemName = systemName;
                    Args = args;
                    AwaitPush = awaitPush;
                }

                public string SystemName { get; }
                public object[] Args { get; }
                public bool AwaitPush { get; }
            }
        }

        private sealed class FakeScheduler : IHeTuSessionScheduler
        {
            private readonly Queue<ScheduledAction> _scheduled = new();

            public int PendingCount => _scheduled.Count(x => !x.IsDisposed);
            public List<TimeSpan> ScheduledDelays { get; } = new();

            public IDisposable Schedule(TimeSpan delay, Action action)
            {
                ScheduledDelays.Add(delay);
                var scheduled = new ScheduledAction(action);
                _scheduled.Enqueue(scheduled);
                return scheduled;
            }

            public void RunNext()
            {
                while (_scheduled.Count > 0)
                {
                    var scheduled = _scheduled.Dequeue();
                    if (scheduled.IsDisposed)
                        continue;
                    scheduled.Run();
                    return;
                }
            }

            private sealed class ScheduledAction : IDisposable
            {
                private readonly Action _action;

                public ScheduledAction(Action action) => _action = action;

                public bool IsDisposed { get; private set; }

                public void Run()
                {
                    if (!IsDisposed)
                        _action();
                }

                public void Dispose() => IsDisposed = true;
            }
        }

        private sealed class FakeRemoteClient : HeTuClientBase
        {
            public void ForceConnected() => State = ConnectionState.Connected;

            protected override void ConnectCore(string url, Action onConnected,
                Action<byte[]> onMessage, Action<int, string> onClose,
                Action<string> onError)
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
