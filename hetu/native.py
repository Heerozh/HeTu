"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com

C++ 内核（hetu._native，源码在 native/src）的加载。事务缓存、`ctx.repo`、提交组装、行数据的编解码、Redis 收发都在
里面，没有它 HeTu 跑不起来。别的模块这样用::

    from ..native import core

Loads the C++ core: the transaction cache, `ctx.repo`, commits, row encoding and Redis I/O.
"""

from .i18n import _

# 和 native/src/module.cpp 的 kApiVersion 一起加一
API_VERSION = 1

_REBUILD = _(
    "从源码安装的，要有 C++ 编译器，再重新编译：uv sync --reinstall-package hetudb"
)

try:
    from . import _native as core
except ImportError as e:
    raise ImportError(
        _("加载不了 HeTu 的 C++ 内核（{error}）。{rebuild}").format(
            error=e, rebuild=_REBUILD
        )
    ) from e

if core.API_VERSION != API_VERSION:
    raise ImportError(
        _(
            "HeTu 的 C++ 内核和源码对不上（接口版本 {found}，需要 {expected}）。{rebuild}"
        ).format(found=core.API_VERSION, expected=API_VERSION, rebuild=_REBUILD)
    )
