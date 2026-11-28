using System;
using System.Collections.Generic;
using HeTu;
using NUnit.Framework;

namespace Tests.HeTu
{
    // 会话计时器：按累加的帧时间计时，不受 timeScale 影响，每帧最多算 1 秒（后台时主循环不跑，
    // 回前台第一帧的长间隔也只算 1 秒）
    [TestFixture]
    public sealed class FrameTimerQueueTest
    {
        [Test]
        public void Advance_FiresDueTimersInDeadlineOrder()
        {
            var queue = new FrameTimerQueue();
            var fired = new List<string>();
            queue.Schedule(TimeSpan.FromSeconds(0.3), () => fired.Add("c"));
            queue.Schedule(TimeSpan.FromSeconds(0.1), () => fired.Add("a"));
            queue.Schedule(TimeSpan.FromSeconds(0.2), () => fired.Add("b"));

            queue.Advance(0.15);
            CollectionAssert.AreEqual(new[] { "a" }, fired);

            queue.Advance(0.5);
            CollectionAssert.AreEqual(new[] { "a", "b", "c" }, fired);
        }

        [Test]
        public void SameDeadline_FiresInScheduleOrder()
        {
            var queue = new FrameTimerQueue();
            var fired = new List<int>();
            for (var i = 0; i < 20; i++)
            {
                var n = i;
                queue.Schedule(TimeSpan.FromSeconds(0.5), () => fired.Add(n));
            }

            queue.Advance(0.5);

            CollectionAssert.AreEqual(
                new[] { 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19 },
                fired);
        }

        [Test]
        public void DisposedTimer_DoesNotFire()
        {
            var queue = new FrameTimerQueue();
            var fired = false;
            var timer = queue.Schedule(TimeSpan.FromSeconds(0.1), () => fired = true);

            timer.Dispose();
            queue.Advance(1);

            Assert.IsFalse(fired);
            Assert.AreEqual(0, queue.PendingCount);
        }

        [Test]
        public void Advance_CountsAtMostOneSecondPerStep()
        {
            // 后台待了 10 分钟，回前台第一帧的 unscaledDeltaTime 很大：只算 1 秒，
            // 5 秒的超时不能在这一帧里就到点
            var queue = new FrameTimerQueue();
            var fired = false;
            queue.Schedule(TimeSpan.FromSeconds(5), () => fired = true);

            queue.Advance(600);

            Assert.IsFalse(fired);
            Assert.AreEqual(FrameTimerQueue.MaxStepSeconds, queue.Now, 1e-9);
        }

        [Test]
        public void Advance_IgnoresNegativeAndNaN()
        {
            var queue = new FrameTimerQueue();
            queue.Advance(-3);
            queue.Advance(double.NaN);

            Assert.AreEqual(0, queue.Now, 1e-9);
        }

        [Test]
        public void TimerScheduledDuringAdvance_FiresOnNextAdvance()
        {
            // 0 延迟 = 下一拍：在触发途中登记的计时器不在同一次 Advance 里触发
            var queue = new FrameTimerQueue();
            var fired = new List<string>();
            queue.Schedule(TimeSpan.Zero, () =>
            {
                fired.Add("first");
                queue.Schedule(TimeSpan.Zero, () => fired.Add("second"));
            });

            queue.Advance(0.016);
            CollectionAssert.AreEqual(new[] { "first" }, fired);

            queue.Advance(0.016);
            CollectionAssert.AreEqual(new[] { "first", "second" }, fired);
        }

        [Test]
        public void ThrowingTimer_DoesNotBlockOthers()
        {
            Logger.Instance.SetLogger(_ => { }, _ => { }, _ => { });
            var queue = new FrameTimerQueue();
            var fired = false;
            queue.Schedule(TimeSpan.FromSeconds(0.1),
                () => throw new InvalidOperationException("boom"));
            queue.Schedule(TimeSpan.FromSeconds(0.1), () => fired = true);

            Assert.DoesNotThrow(() => queue.Advance(0.2));
            Assert.IsTrue(fired);
        }

        [Test]
        public void Clear_DropsAllTimers()
        {
            var queue = new FrameTimerQueue();
            var fired = false;
            queue.Schedule(TimeSpan.FromSeconds(0.1), () => fired = true);

            queue.Clear();
            queue.Advance(1);

            Assert.IsFalse(fired);
            Assert.AreEqual(0, queue.PendingCount);
        }

        [Test]
        public void Scheduled_FiresForEveryTimer()
        {
            var queue = new FrameTimerQueue();
            var count = 0;
            queue.Scheduled += () => count++;

            queue.Schedule(TimeSpan.FromSeconds(1), () => { });
            queue.Schedule(TimeSpan.Zero, () => { });

            Assert.AreEqual(2, count);
        }
    }
}
