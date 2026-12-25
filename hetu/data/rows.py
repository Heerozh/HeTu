"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com

组件的行数据类型。

有 C++ 内核时，每个组件有自己的 `np.record` 子类：字段是 C 的描述符，读写比 `np.record` 快几十倍，其余行为一样
（见 native/src/records.cpp）。没有内核时就是 `np.record` / `np.recarray`。
"""

import copyreg
import pkgutil
from typing import TYPE_CHECKING, Any

import numpy as np

from ..native import core

if TYPE_CHECKING:
    from .component import BaseComponent


class RowMeta(type):
    """各组件行类型的元类，只为 pickle：行类型是动态造的，按名字导入不了，序列化时换成 `np.record`"""


# 用标准库的函数还原：读的一方不用装 hetu，和以前直接 pickle np.record 一样
copyreg.pickle(RowMeta, lambda _cls: (pkgutil.resolve_name, ("numpy:record",)))


if core is None:
    RowArray = np.recarray  # type: ignore[assignment]
else:

    class RowArray(np.recarray):  # type: ignore[no-redef]
        """
        多行数据，用起来和 `np.recarray` 一样。换掉的几个方法：

        - 造视图时不把元素类型改成 `np.record`，遍历、下标取出来的行才是组件自己的行类型；
        - 取一列、切片少造几层视图：`rows.owner` 从约 1 µs 降到 0.3 µs
        """

        __array_finalize__ = core.finalize_rows  # type: ignore[assignment]
        # np.recarray 的是 Python 写的，每次读 rows.dtype、rows.size 都要经过它。它也是先找普通属性、找不到
        # 才当成列名，正是 __getattr__ 的时机
        __getattribute__ = np.ndarray.__getattribute__  # type: ignore[assignment]

        def __getattr__(self, name: str) -> np.ndarray:
            fields: Any = self.dtype.fields or {}
            field = fields.get(name)
            if field is None:
                raise AttributeError(f"recarray has no attribute {name}")
            return self.getfield(*field[:2]).view(np.ndarray)

        def __getitem__(self, index: Any) -> Any:
            got = np.ndarray.__getitem__(self, index)
            if not isinstance(got, np.ndarray):
                return got  # 一行
            dtype = got.dtype
            if dtype is self.dtype:
                return got
            if dtype.names is None:
                return got.view(np.ndarray)  # 一列
            # 部分列。行类型是按组件整行的布局读写的，换成普通的 np.record
            return got.view(np.dtype((np.record, dtype)))

        def __reduce__(self):
            return self.view(np.recarray).__reduce__()


def row_dtype(name: str, dtype: np.dtype) -> np.dtype:
    """
    给组件 `name` 的结构化 dtype 换上它自己的行类型。没有内核时原样返回。

    有 Python 对象列的内核不收，也原样返回：这种列不能定义，但以前的库里可能有，迁移时要加载旧 schema
    """
    if core is None or dtype.hasobject:
        return dtype
    return np.dtype((core.record_type(name, dtype, RowMeta), dtype))


def schema_of(comp_cls: type[BaseComponent]) -> Any:
    """组件类对应的 `core.Schema`，第一次用到时建，之后都是同一个。只在有内核时调用"""
    schema = comp_cls.__dict__.get("native_schema_")
    if schema is None:
        assert core is not None
        schema = core.Schema(comp_cls)
        comp_cls.native_schema_ = schema  # type: ignore[attr-defined]
    return schema


# ============ C++ 内核不认的值退回到这里 ============
# float16、复数、时间等少见的类型，还有手工写进库里的不规范文本。都借 numpy 按原来的写法转，结果和报错才会和 Python
# 实现一样。raw 是这个字段在行里的原始字节


def _scalar_row(dtype: np.dtype, raw: bytes) -> np.void:
    return np.frombuffer(raw, dtype=[("f", dtype)])[0]


def slow_decode(dtype: np.dtype, text: bytes) -> bytes:
    """同 `RedisModelClient.rows_decode_` 对一个字段做的事"""
    value = text if dtype.kind == "S" else text.decode("utf-8", "ignore")
    return np.array([(value,)], dtype=[("f", dtype)]).tobytes()


def slow_text(dtype: np.dtype, raw: bytes, whole_row: bool) -> str:
    """whole_row 同 `idmap._row_to_db`，否则同 `IdentityMap.get_commit_rows` 里 update 的字段"""
    row = _scalar_row(dtype, raw)
    return str(row.item()[0]) if whole_row else str(row["f"])


def slow_sortable(dtype: np.dtype, raw: bytes) -> bytes:
    """同 `to_sortable_bytes`"""
    from .backend.base import to_sortable_bytes

    return to_sortable_bytes(_scalar_row(dtype, raw)["f"])


def slow_differs(dtype: np.dtype, a: bytes, b: bytes) -> bool:
    """同 `idmap.changed_fields` 的按值比较"""
    return bool(_scalar_row(dtype, a)["f"] != _scalar_row(dtype, b)["f"])
