using System;
using System.Collections;
using HeTu;
using NUnit.Framework;
using UnityEngine;
using UnityEngine.TestTools;

namespace Tests.HeTu
{
    // 会话计时器（重连退避、请求超时、探活窗口）按真实帧时间走，不受 Time.timeScale 影响：
    // 暂停菜单把 timeScale 设成 0 时，重连和超时不能停住
    [TestFixture]
    public sealed class SessionTimersTest
    {
        [UnityTest]
        public IEnumerator Timer_Fires_When_TimeScaleIsZero()
        {
            var scheduler = new UnityHeTuSessionScheduler();
            var fired = false;
            var oldScale = Time.timeScale;
            Time.timeScale = 0;
            try
            {
                scheduler.Schedule(TimeSpan.FromSeconds(0.2), () => fired = true);
                var start = Time.realtimeSinceStartup;
                while (!fired && Time.realtimeSinceStartup - start < 2f)
                    yield return null;

                Assert.IsTrue(fired, "timeScale = 0 时计时器也要按真实时间触发");
            }
            finally
            {
                Time.timeScale = oldScale;
            }
        }

        [UnityTest]
        public IEnumerator DisposedTimer_DoesNotFire()
        {
            var scheduler = new UnityHeTuSessionScheduler();
            var fired = false;
            var timer = scheduler.Schedule(TimeSpan.FromSeconds(0.1), () => fired = true);
            timer.Dispose();

            var start = Time.realtimeSinceStartup;
            while (Time.realtimeSinceStartup - start < 0.4f)
                yield return null;

            Assert.IsFalse(fired);
        }

        [UnityTest]
        public IEnumerator ZeroDelay_FiresOnALaterFrame()
        {
            var scheduler = new UnityHeTuSessionScheduler();
            var fired = false;
            scheduler.Schedule(TimeSpan.Zero, () => fired = true);

            Assert.IsFalse(fired, "0 延迟也不在登记的调用栈上触发");
            var frames = 0;
            while (!fired && frames++ < 10)
                yield return null;

            Assert.IsTrue(fired);
        }
    }
}
