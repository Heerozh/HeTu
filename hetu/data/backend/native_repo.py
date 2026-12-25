"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

from ...native import core
from .repo import SessionRepository

assert core is not None, "只有用得了 C++ 内核时才能导入这个模块"


class NativeRepository(core.Repo, SessionRepository):  # type: ignore[misc, name-defined]
    """
    `SessionRepository` 的 C++ 版，由 `Session.using` 选用，行为和它完全一样。

    `get` / `range` / `count` / `insert` / `update` / `upsert` / `delete` 的常见写法全程在 C++ 里做完
    （native/src/repo.cpp）；少见的写法、会报错的参数交回 `SessionRepository` 的原方法。改事务的
    语义要两边一起改，`tests/test_native_repo.py` 守着。
    """
