"""
C++ 内核对查询条件的规范化：和 Python 实现比对。内核可以拒收（返回 None，整个调用交给 Python 版），收下的必须和
Python 版一模一样；Python 版会报错的必须拒收。
"""

import enum
import math
import random

import numpy as np
import pytest

from hetu.common.snowflake_id import SnowflakeID
from hetu.data import BaseComponent, define_component, property_field
from hetu.data.backend.base import (
    BackendClient,
    group_prefix_,
    literal_bound_,
    resolve_group_,
    to_sortable_bytes,
)
from hetu.data.backend.redis_model import RedisModelClient
from hetu.data.backend.repo import _to_py
from hetu.data.rows import schema_of
from hetu.native import core

pytestmark = pytest.mark.skipif(core is None, reason="没有 C++ 内核")

SnowflakeID().init(1, 0)


@define_component(namespace="pytest", force=True)
class QueryKinds(BaseComponent):
    i1: np.int8 = property_field(0, index=True)
    i4: np.int32 = property_field(0, index=True)
    i8: np.int64 = property_field(0, unique=True)
    u1: np.uint8 = property_field(0, index=True)
    u8: np.uint64 = property_field(0, index=True)
    f2: np.float16 = property_field(0, index=True)
    f4: np.float32 = property_field(0, index=True)
    f8: np.float64 = property_field(0, index=True)
    text: str = property_field("", dtype="<U6", index=True)
    raw: bytes = property_field(b"", dtype="S5", index=True)
    in_text: np.int32 = property_field(0, groupby=("text", "u1"))
    in_raw: str = property_field("", dtype="<U3", groupby=("raw", "i8"), unique=True)


INTS = [0, 1, -1, 5, 127, 128, 255, 256, -128, -129, 2**31 - 1, 2**31, 2**53, 2**53 + 1,
        2**63 - 1, -(2**63), 2**63, 2**64 - 1, 10**30]  # fmt: skip
FLOATS = [0.0, -0.0, 0.5, 1.0, 1.5, -2.5, 5.0, 127.5, 1e9, 2.0**53, 1e18, 1e39, 1e300,
          math.inf, -math.inf, math.nan, 0.1]  # fmt: skip
TEXTS = ["", "a", "b", "abc", "中文", "abcdef", "abcdefg", "a\x00b", "a\x00", "\udc80", "[GM]", "(x",
         "[", "(", "10", "5", "5.0", "1e3", "inf", "nan", " 5", "5_0", "0x1", "-0"]  # fmt: skip


def _scalar(rng: random.Random):
    pool = rng.choice((INTS, INTS, FLOATS, TEXTS, TEXTS))
    value = rng.choice(pool)
    match rng.randrange(8):
        case 0 if isinstance(value, str) and value.isascii():
            return value.encode()
        case 1 | 2 if not isinstance(value, str):
            return rng.choice("([") + str(value)
        case 1 if isinstance(value, str):
            return rng.choice("([") + value
        case 3 if isinstance(value, str) and value.isascii():
            return (rng.choice("([") + value).encode()
        case 4 if isinstance(value, float):
            return rng.choice((np.float32, np.float64))(min(max(value, -1e30), 1e30))
        case 5 if isinstance(value, int) and -(2**63) <= value < 2**63:
            return np.int64(value)
        case 6 if isinstance(value, int) and 0 <= value < 256:
            return rng.choice((np.uint8(value), bool(value)))
    return value


def _python(index, groups, left, right, is_point):
    """Python 版：(lo, hi, 是不是空区间, 点查的值段 | None)，报错就返回异常"""
    try:
        dtype = QueryKinds.dtype_map_[index]
        columns = QueryKinds.index_groups_[index]
        group = dict(zip(columns, groups, strict=True)) or None
        values = resolve_group_(QueryKinds, index, group)
        prefix = group_prefix_(QueryKinds, index, values) if values else b""
        left, right = _to_py(left), None if right is None else _to_py(right)
        if is_point:
            left, right = literal_bound_(left), None
        lo, hi = RedisModelClient.range_normalize_(dtype, left, right, False, prefix)
        point = BackendClient.point_query_value_(dtype, left, right)
        key = None if point is None else prefix + to_sortable_bytes(point)
        return lo[1:], hi[1:], hi <= lo, key
    except (ValueError, TypeError, OverflowError) as e:
        return e


@pytest.mark.parametrize("seed", range(4))
def test_matches_python(seed):
    rng = random.Random(seed)
    schema = schema_of(QueryKinds)
    taken = 0
    for _ in range(30000):
        index = rng.choice(list(QueryKinds.indexes_))
        groups = tuple(_scalar(rng) for _ in QueryKinds.index_groups_[index])
        if rng.random() < 0.8:  # 多数时候分组值是合法的，好测到后面
            legal = {"text": "abc", "u1": 7, "raw": b"xy", "i8": -5}
            groups = tuple(legal[col] for col in QueryKinds.index_groups_[index])
        is_point = rng.random() < 0.4
        left, right = _scalar(rng), rng.choice((None, _scalar(rng), _scalar(rng)))
        if rng.random() < 0.2:
            right = left
        args = (index, groups, left, None if is_point else right, is_point)
        got = core.normalize_query(schema, *args)
        with np.errstate(all="ignore"):
            want = _python(*args)
        if got is None:
            continue
        taken += 1
        assert not isinstance(want, Exception), (args, want)
        assert got[:4] == want, args
        if got[3] is not None:
            # probe 里填好的分组列、本字段，编码出来就是点查的值段
            probe = np.frombuffer(got[4], dtype=QueryKinds.dtypes)
            assert schema.index_values(index, probe) == [got[3]], args
    assert taken > 5000


def test_string_subclasses_are_left_to_python():
    """str、bytes 的子类（StrEnum）作查询值，Python 版要查库时会报错，内核不能悄悄收下。numpy 的字符串标量照收"""

    class Kind(enum.StrEnum):
        A = "a"

    class Raw(bytes):
        pass

    schema = schema_of(QueryKinds)
    for index, value in (("text", Kind.A), ("raw", Raw(b"a")), ("i4", Kind.A)):
        for right in (None, value):
            assert core.normalize_query(schema, index, (), value, right, False) is None
    for index, value in (("text", np.str_("a")), ("raw", np.bytes_(b"a"))):
        assert core.normalize_query(schema, index, (), value, None, True)


def test_common_forms_are_taken():
    """常见写法不能拒收，不然悄悄退回慢路径"""
    schema = schema_of(QueryKinds)
    points = {
        "i8": [0, 5, -7, np.int64(9), True, 2**63 - 1, "10"],
        "i1": [5, np.int8(5), 5.0],
        "f4": [0.1, 3, np.float32(0.1), np.float64(2.5)],
        "f8": [0.1, 3, -1.5],
        "text": ["", "abc", "中文", "[GM]", np.str_("abc")],
        "raw": [b"", b"ab", b"\xff\x00a"],
    }
    for index, values in points.items():
        for value in values:
            assert core.normalize_query(schema, index, (), value, None, True), value
    inf = math.inf
    ranges = {
        "i8": [(0, 10), (-inf, inf), (5, inf), ("(5", 10), ("[5", "(9"), (0, 2.5)],
        "i1": [(0, 1000), (-1000, 5), (np.int8(1), np.int8(3))],
        "f4": [(0, 1.5), ("(0.5", inf), (-inf, 3)],
        "f8": [(0, 1.5), (f"({123.456}", inf), (np.float64(1), 2)],
        "text": [("a", "b"), ("(a", "[b"), ("", "zz"), ("abc", "abc")],
        "raw": [(b"a", b"b"), (b"(a", b"b")],
    }
    for index, pairs in ranges.items():
        for left, right in pairs:
            assert core.normalize_query(schema, index, (), left, right, False)
    assert core.normalize_query(schema, "in_text", ("abc", 3), 5, None, True)
    assert core.normalize_query(schema, "in_raw", (b"q", -5), "a", "b", False)
