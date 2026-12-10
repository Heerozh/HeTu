// <copyright>
// Copyright 2026, Heerozh. All rights reserved.
// </copyright>
// <summary>旧版 Unity 上补一个静态清理标记</summary>

#if !UNITY_6000_5_OR_NEWER
using System;

namespace Unity.Scripting.LifecycleManagement
{
    /// <summary>
    ///     Unity 6000.5 起才公开的 <c>[NoAutoStaticsCleanup]</c>：旧版本（2022.3 / 6000.0）
    ///     里补一个同名的 internal 特性，SDK 里的标记照样能编译。只是标记，不生成代码；
    ///     测试程序集经 InternalsVisibleTo 用这一份。
    ///     Polyfill of the attribute Unity made public in 6000.5, so the SDK's static
    ///     state annotations compile on older editors.
    /// </summary>
    [AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct
                    | AttributeTargets.Field | AttributeTargets.Property
                    | AttributeTargets.Event)]
    internal sealed class NoAutoStaticsCleanupAttribute : Attribute
    {
    }
}
#endif
