using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using HeTu;
using NUnit.Framework;

namespace Tests.HeTu
{
    // bootstrap 抛出的异常怎么分类（临时的照常重连，其余当成永久拒绝进 Faulted），以及每一轮
    // bootstrap 的取消令牌（这一轮被放弃时取消）
    public sealed partial class SessionClientBaseTest
    {
        private static IEnumerable<TestCaseData> TransientBootstrapFaults()
        {
            yield return new TestCaseData(new OperationCanceledException("canceled"))
                .SetName("BootstrapFault_OperationCanceled_IsTransient");
            yield return new TestCaseData(new TimeoutException("slow login"))
                .SetName("BootstrapFault_Timeout_IsTransient");
            yield return new TestCaseData(
                    new HeTuNotReadyException(HeTuSessionState.Reconnecting))
                .SetName("BootstrapFault_NotReady_IsTransient");
            yield return new TestCaseData(new CallOutcomeUnknownException("issue_ticket"))
                .SetName("BootstrapFault_CallOutcomeUnknown_IsTransient");
            yield return new TestCaseData(
                    new HeTuCallRejectedException("login", "RATE_LIMITED"))
                .SetName("BootstrapFault_RateLimited_IsTransient");
        }

        // bootstrap 可能依赖另一个会话（比如先从主连接拿票据），那边的连接问题是暂时的；
        // 限流本身也是暂时的。这些不能把会话永久弄死
        [TestCaseSource(nameof(TransientBootstrapFaults))]
        public void TransientBootstrapFault_Reconnects(Exception fault)
        {
            var ts = Enumerable.Range(1, 3).Select(i => new FakeTransport($"c{i}")).ToArray();
            var scheduler = new VirtualScheduler();
            var attempt = 0;
            var session = CreateVirtualSessionWith(scheduler, ts, bootstrap: _ =>
            {
                attempt++;
                return attempt == 2 ? Future.Failed(fault) : Future.Completed;
            });
            session.Start();
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("network");
            scheduler.Advance(TimeSpan.FromSeconds(1));
            ts[1].RaiseConnected(); // 这一轮 bootstrap 失败

            Assert.AreEqual(HeTuSessionState.Reconnecting, session.State);
            scheduler.Advance(TimeSpan.FromSeconds(1));
            ts[2].RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Ready, session.State);
        }

        private static IEnumerable<TestCaseData> PermanentBootstrapFaults()
        {
            yield return new TestCaseData(new InvalidOperationException("STALE_TICKET"))
                .SetName("BootstrapFault_AppException_IsPermanent");
            yield return new TestCaseData(new HeTuCallFailedException("login", "boom"))
                .SetName("BootstrapFault_ServerErr_IsPermanent");
            yield return new TestCaseData(new HeTuCallRejectedException("login", "BANNED"))
                .SetName("BootstrapFault_OtherRejection_IsPermanent");
        }

        [TestCaseSource(nameof(PermanentBootstrapFaults))]
        public void PermanentBootstrapFault_EntersFaulted(Exception fault)
        {
            var ts = Enumerable.Range(1, 2).Select(i => new FakeTransport($"c{i}")).ToArray();
            var scheduler = new VirtualScheduler();
            var attempt = 0;
            var session = CreateVirtualSessionWith(scheduler, ts, bootstrap: _ =>
            {
                attempt++;
                return attempt == 2 ? Future.Failed(fault) : Future.Completed;
            });
            session.Start();
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("network");
            scheduler.Advance(TimeSpan.FromSeconds(1));
            ts[1].RaiseConnected();

            Assert.AreEqual(HeTuSessionState.Faulted, session.State);
        }

        [Test]
        public void BootstrapCancellation_CanceledWhenTheAttemptIsAbandoned()
        {
            // 被放弃那一轮的 bootstrap 不会自己停下，醒来后发的请求会落到当前这条连接上：
            // 它要拿本轮的取消令牌，跨会话等待之后先检查
            var ts = Enumerable.Range(1, 3).Select(i => new FakeTransport($"c{i}")).ToArray();
            var scheduler = new VirtualScheduler();
            var tokens = new List<CancellationToken>();
            HeTuSessionClientBase session = null;
            var queue = new Queue<FakeTransport>(ts);
            session = new HeTuSessionClientBase(
                () => queue.Dequeue(), scheduler,
                _ =>
                {
                    tokens.Add(session.BootstrapCancellation);
                    return tokens.Count == 2 ? new Promise().Future : Future.Completed;
                },
                TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1), 0,
                TimeSpan.FromSeconds(30), attemptTimeout: TimeSpan.FromSeconds(10));
            session.Start();
            ts[0].RaiseConnected();
            ts[0].RaiseClosed("network");
            scheduler.Advance(TimeSpan.FromSeconds(1));
            ts[1].RaiseConnected(); // 第二轮登录卡住

            Assert.IsTrue(tokens[1].CanBeCanceled);
            Assert.IsFalse(tokens[1].IsCancellationRequested);
            scheduler.Advance(TimeSpan.FromSeconds(10)); // 这一轮超时、被放弃

            Assert.IsTrue(tokens[1].IsCancellationRequested);
            scheduler.Advance(TimeSpan.FromSeconds(1));
            ts[2].RaiseConnected();
            Assert.AreEqual(HeTuSessionState.Ready, session.State);
            Assert.IsFalse(tokens[2].IsCancellationRequested, "下一轮拿到新的令牌");
            Assert.IsFalse(tokens[0].IsCancellationRequested, "成功的那一轮不取消");
        }

        [Test]
        public void BootstrapCancellation_CanceledOnClose()
        {
            var t1 = new FakeTransport("c1");
            var scheduler = new VirtualScheduler();
            CancellationToken token = default;
            HeTuSessionClientBase session = null;
            session = new HeTuSessionClientBase(
                () => t1, scheduler,
                _ =>
                {
                    token = session.BootstrapCancellation;
                    return new Promise().Future;
                });
            session.Start();
            t1.RaiseConnected();

            session.Close();

            Assert.IsTrue(token.IsCancellationRequested);
        }

        [Test]
        public void BootstrapCancellation_OutsideBootstrap_IsNone()
        {
            var scheduler = new VirtualScheduler();
            var session = CreateVirtualSession(scheduler, new FakeTransport("c1"));

            Assert.IsFalse(session.BootstrapCancellation.CanBeCanceled);
        }
    }
}
