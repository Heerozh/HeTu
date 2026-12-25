"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com

C++ 内核（hetu._native，源码在 native/src）的加载。内核是可选的：没编译、版本对不上、被关掉时 `core` 是
None，各处照走纯 Python 实现，行为一样，只是慢。

环境变量 HETU_NATIVE：
- 不设：有就用，没有就用纯 Python；
- 0：不用内核（排查问题、对比两种实现）；
- 1：必须用，加载不了直接报错（测试、压测用，免得悄悄退回纯 Python 还以为测的是内核）。

别的模块这样用::

    from ..native import core

    if core is not None:
        ...

Loader of the optional C++ core. `core` is the extension module, or None when it is not
built, out of date or disabled, in which case the pure Python implementation is used.
"""

import os
from typing import Any

# 和 native/src/module.cpp 的 kApiVersion 一起加一
API_VERSION = 1


def _load() -> tuple[Any, str]:
    """返回 (扩展模块 | None, 没用上内核的原因)"""
    mode = os.environ.get("HETU_NATIVE", "").strip()
    if mode == "0":
        return None, "HETU_NATIVE=0"
    try:
        from . import _native  # type: ignore[attr-defined]
    except ImportError as e:
        module, reason = None, f"{type(e).__name__}: {e}"
    else:
        found = getattr(_native, "API_VERSION", None)
        if found == API_VERSION:
            return _native, ""
        module, reason = (
            None,
            f"扩展的接口版本是 {found}，需要 {API_VERSION}，请重新编译",
        )
    if mode == "1":
        raise ImportError(f"HETU_NATIVE=1，但 C++ 内核用不了：{reason}")
    return module, reason


core, why_not = _load()
"""core：C++ 内核模块，用不了时为 None；why_not：用不了的原因"""
