"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com

事务缓存 `core.SessionCore`（`Session.idmap`）交给 Python 看的两种东西。缓存本身在 C++ 里：native/src/session.hpp
写了它记些什么、为什么记，native/src/session_object.cpp 是给 Python 的方法。
"""

from dataclasses import dataclass, field
from enum import Enum


class RowState(Enum):
    """一行在事务缓存里的状态"""

    CLEAN = 0  # 读到的，没改过
    INSERT = 1  # 新插入
    UPDATE = 2  # 需更新数据
    DELETE = 3  # 需从数据库删除


@dataclass(slots=True)
class RangeObservation:
    """
    本事务一次 range / count 读的"观察"，提交时校验同样的查询现在返回的行没变（防幻读）。C++ 里是 `Observation`
    （native/src/session.hpp），这里只是它给 Python 看的样子。
    """

    index_name: str
    # 读到的行 id，按索引顺序。count 读只数了行数，是空的
    ids: list[int]
    # 观察的区间，ZLEXCOUNT 的两端。截断读（返回数 == limit）只到看到的最后一行为止
    bounds: tuple[bytes, bytes]
    # 各行在索引里的 member，与 ids 一一对应
    members: list[bytes]
    # 这次查询匹配的 member 闭区间，两端都含，区间为空时 lo > hi。截断了也不变
    query: tuple[bytes, bytes]
    # 等值点查的值，否则 None。复合索引是 (分组值…, 值)
    point: object | None = None
    # 查索引和取行之间被删掉、取不到的行 id
    missing: list[int] = field(default_factory=list)
    # 只保护返回的行、不校验区间（get 命中）
    rows_only: bool = False
    # 读的那个 zset，复合索引每组一个
    key: str = ""
    # count 读数到的行数（没算本事务的改动），range 读是 None
    count: int | None = None
    # 读空记录里存的，get 靠它返回 None
    absent: bool = False
