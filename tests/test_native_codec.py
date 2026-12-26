"""
C++ 内核的行对象与编码：行对象和 numpy 的逐项比，索引编码和 base.py 的比，行在库里的文本和这里照约定写的比。
"""

import copy
import itertools
import math
import operator
import pickle
import random
import struct
import warnings

import numpy as np
import numpy.lib.recfunctions as rfn
import pytest

from hetu.common.snowflake_id import SnowflakeID
from hetu.data import BaseComponent, define_component, property_field
from hetu.data.backend.base import index_value_bytes_list_, to_sortable_bytes
from hetu.data.backend.table import TableReference
from hetu.data.rows import RowArray, row_dtype, schema_of
from hetu.native import core

SnowflakeID().init(1, 0)

INTS = ("i1", "i2", "i4", "i8", "u1", "u2", "u4", "u8")


@define_component(namespace="pytest", force=True)
class NativeKinds(BaseComponent):
    """每种类型一个字段；能建索引的都建上"""

    i1: np.int8 = property_field(0, index=True)
    i2: np.int16 = property_field(0, index=True)
    i4: np.int32 = property_field(0, index=True)
    i8: np.int64 = property_field(0, unique=True)
    u1: np.uint8 = property_field(0, index=True)
    u2: np.uint16 = property_field(0, index=True)
    u4: np.uint32 = property_field(0, index=True)
    u8: np.uint64 = property_field(0, index=True)
    f2: np.float16 = property_field(0, index=True)
    f4: np.float32 = property_field(0, index=True)
    f8: np.float64 = property_field(0, index=True)
    text: str = property_field("", dtype="<U6", index=True)
    raw: bytes = property_field(b"", dtype="S5", index=True)
    c8: np.complex64 = property_field(0)
    big: np.int32 = property_field(0, dtype=">i4")
    by_text: np.int32 = property_field(0, groupby=("text", "u1"))
    by_raw: str = property_field("", dtype="<U3", groupby=("raw", "i8"), unique=True)


FIELDS = [name for name, _prop in NativeKinds.properties_]
DESCR = np.dtype(NativeKinds.dtypes.descr)  # 布局一样，行类型是普通的 np.void
CHARS = (
    "aZ0 ([\x00\x01éß中\U0001f600"
    # UTF-8 从几个字节变成几个字节的边界，和代理区的两头
    "\x7f\x80\u07ff\u0800\ud7ff\ue000\uffff\U00010000\U0010ffff"
)


def _random_value(rng: random.Random, name: str):
    """这个字段的一个随机值，偏向边界"""
    dtype = NativeKinds.dtype_map_[name]
    if dtype.kind in "iu":
        info = np.iinfo(dtype)
        edges = (0, 1, -1, int(info.min), int(info.max), int(info.max) - 1)
        value = rng.choice((*edges, rng.randint(int(info.min), int(info.max))))
        return min(max(value, int(info.min)), int(info.max))
    if dtype.kind == "f":
        if rng.random() < 0.4:
            edges = (
                0.0,
                -0.0,
                1.0,
                0.1,
                1e16,
                1e-5,
                1e-4,
                math.nan,
                math.inf,
                123456789,
            )
            value = rng.choice(edges) * rng.choice((1, -1))
        else:
            size = min(dtype.itemsize, 8)
            fmt = {2: "<e", 4: "<f", 8: "<d"}[size]
            (value,) = struct.unpack(fmt, rng.randbytes(size))
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            return dtype.type(value)
    if dtype.kind == "c":
        return complex(rng.randint(-9, 9), rng.random())
    length = rng.choice((0, 1, 2, 5, 6, 9))
    if dtype.kind == "U":
        return "".join(rng.choices(CHARS, k=length))
    return bytes(rng.choices((0, 1, 65, 127, 128, 255), k=length))


def _random_row(rng: random.Random) -> np.record:
    row = NativeKinds.default_row_[0].copy()
    for name in FIELDS:
        row[name] = _random_value(rng, name)
    return row


def _whole_text(row: np.record) -> dict[str, str | bytes]:
    """整行写进库里的样子：bytes 列原样，别的列是 str(python 值)"""
    return {
        name: value if isinstance(value, bytes) else str(value)
        for name, value in zip(FIELDS, row.item(), strict=True)
    }


def _changed_text(new: np.record, old: np.record) -> dict[str, str | bytes]:
    """
    改了的列写进库里的样子，写的是 str(numpy 的值)。字节没变的不算改，所以没动过的 NaN 不算；字节变了、值相等的（0.0 和
    -0.0）也不算
    """
    return {
        name: bytes(new[name]) if isinstance(new[name], bytes) else str(new[name])
        for name in FIELDS
        if new[name].tobytes() != old[name].tobytes() and new[name] != old[name]
    }


def _numpy_decode(rows: list[dict[bytes, bytes]]) -> np.recarray:
    """库里的样子还原成行：bytes 列原样，别的按 UTF-8 解码、不合法的字节丢掉，再由 numpy 转成这一列的类型"""
    values = [
        tuple(
            text if dtype.kind == "S" else text.decode("utf-8", "ignore")
            for text, dtype in ((row[n.encode()], DESCR[n]) for n in FIELDS)
        )
        for row in rows
    ]
    return np.array(values, dtype=NativeKinds.dtypes).view(RowArray)


def _as_reply(row: np.record) -> dict[bytes, bytes]:
    """这一行在 Redis 里的样子，HGETALL 读回来的"""
    return {
        name.encode(): text if isinstance(text, bytes) else text.encode()
        for name, text in _whole_text(row).items()
    }


def _outcome(func, *args):
    try:
        result = func(*args)
    except Exception as e:  # noqa: BLE001 比的就是抛什么
        return type(e), str(e)
    return result.tobytes() if isinstance(result, np.ndarray) else result


def test_text():
    """整行、改动字段的文本，以及再读回来"""
    rng = random.Random(1)
    schema = schema_of(NativeKinds)
    rows = [_random_row(rng) for _ in range(3000)]
    for row, other in itertools.pairwise(rows):
        assert schema.row_to_db(row) == _whole_text(row)
        # 混一些没变的字段进去
        new = row.copy()
        for name in rng.sample(FIELDS, 5):
            new[name] = other[name]
        assert schema.changes_to_db(new, row) == _changed_text(new, row)
    replies = [_as_reply(row) for row in rows]
    assert schema.decode_rows(replies).tobytes() == _numpy_decode(replies).tobytes()


def test_dict_matches_python():
    """给客户端的 dict：值、python 类型都和 row.item() 一样"""
    rng = random.Random(8)
    schema = schema_of(NativeKinds)
    for _ in range(3000):
        row = _random_row(rng)
        got = schema.to_dict(row)
        assert list(got) == FIELDS
        for value, want in zip(got.values(), row.item(), strict=True):
            assert type(value) is type(want)
            assert value == want or (value != value and want != want)  # noqa: PLR0124
    # 基类、别的组件上也能调，只看这一行自己的字段
    row = NativeKinds.default_row_[0]
    assert BaseComponent.struct_to_dict(row) == NativeKinds.struct_to_dict(row)


def test_index_values_match_python():
    rng = random.Random(2)
    rows = np.array([_random_row(rng) for _ in range(3000)], dtype=NativeKinds.dtypes)
    schema = schema_of(NativeKinds)
    for index in NativeKinds.indexes_:
        expected = index_value_bytes_list_(NativeKinds, index, rows)
        assert schema.index_values(index, rows) == expected, index


def test_big_endian_string_groups(new_component_env):
    """分组列是大端字符串：内核不直接编码这种列，但后面的组终止符不能漏。漏了写进索引的位置就不对，按分组查不到"""

    @define_component(namespace="pytest", force=True)
    class BigEndian(BaseComponent):
        zone: str = property_field("", dtype=">U3")
        slot: np.int32 = property_field(0, groupby="zone")

    row = BigEndian.new_row(id_=5)
    row.zone, row.slot = "ab", 7
    rows = np.array([row], dtype=BigEndian.dtypes)
    want = index_value_bytes_list_(BigEndian, "slot", rows)
    assert schema_of(BigEndian).index_values("slot", rows) == want


def test_python_object_columns_are_refused():
    """列里是 Python 对象的 dtype：按字节拷就乱了引用计数，内核一律不收"""
    dtype = np.dtype([("id", "i8"), ("kind", "O")])
    with pytest.raises(TypeError, match="Python objects"):
        core.record_type("Bad", dtype, type)
    assert row_dtype("Bad", dtype) is dtype


def test_float_text_is_shortest_repr():
    """浮点文本要和 str() 逐字相同：最短、又能原样读回来"""
    rng = random.Random(3)
    schema = schema_of(NativeKinds)
    old = NativeKinds.default_row_[0].copy()
    for _ in range(20000):
        row = old.copy()
        (row.f8,) = struct.unpack("<d", rng.randbytes(8))
        (row.f4,) = struct.unpack("<f", rng.randbytes(4))
        whole, changed = schema.row_to_db(row), schema.changes_to_db(row, old)
        assert whole["f8"] == str(row.f8.item())
        assert whole["f4"] == str(row.f4.item())
        assert changed["f4"] == str(row.f4)


@pytest.mark.parametrize("name", FIELDS)
def test_odd_text(name):
    """手工改过的、写坏了的值：结果和报错都和 numpy 一样"""
    schema = schema_of(NativeKinds)
    base = _as_reply(NativeKinds.default_row_[0])
    texts = [
        b"", b" 5", b"+5", b"05", b"-0", b"1_0", b"1.5", b"1e3", b"300", b"-1", b"abc",
        b"9223372036854775807", b"9223372036854775808", b"18446744073709551616",
        b"nan", b"-nan", b"inf", b"Infinity", b"1e400", b"1e39", b"4e-320", b"0x10",
        b"3.4028236e38", b"1.00000017881393432617187499", b"16777217",
        "中文字符超出列宽".encode(), b"\xff\xfeab", b"a\xe4\xb8", b"\xed\xa0\x80z",
        b"a\x00b\x00", b"\xc0\x80", b"\xc1\x81", b"\xe0\x9f\xbf", b"\xf0\x8f\xbf\xbf",
        b"\xc3(", b"\xe4\xb8(", b"\xf0\x9f\x98(",
        b"\xf4\x90\x80\x80", b"(1+2j)", b"2026-12-25",
    ]  # fmt: skip
    for text in texts:
        reply = [{**base, name.encode(): text}]
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            expected = _outcome(_numpy_decode, reply)
            assert _outcome(schema.decode_rows, reply) == expected, (name, text)


def test_missing_extra_and_shuffled_fields():
    rng = random.Random(4)
    schema = schema_of(NativeKinds)
    for at in range(len(FIELDS) + 1):  # 多出来的字段排在哪都行
        reply = _as_reply(_random_row(rng))
        items = list(reply.items())
        rng.shuffle(items)
        items.insert(at, (b"dropped_column", b"1"))
        shuffled = dict(items)
        assert _outcome(schema.decode_rows, [shuffled]) == _outcome(
            _numpy_decode, [reply]
        )
    for missing in (b"_version", b"text", b"u8"):
        broken = {k: v for k, v in shuffled.items() if k != missing}
        expected = _outcome(_numpy_decode, [broken])
        assert expected[0] is KeyError
        assert _outcome(schema.decode_rows, [broken]) == expected
        # 前一行是全的，也不能拿它的值顶上
        assert _outcome(schema.decode_rows, [shuffled, broken]) == expected
    assert len(schema.decode_rows([])) == 0
    for wrong in ({**reply, b"i8": 5}, {**reply, "i8": b"5"}, [*reply.items()]):
        with pytest.raises(TypeError, match="must be"):
            schema.decode_rows([wrong])


def _plain_rows(rows: np.ndarray) -> np.recarray:
    """同样的数据、同样的布局，元素换回普通的 np.record"""
    return (
        rows.view(np.ndarray)
        .view(np.dtype((np.record, rows.dtype)))
        .copy()
        .view(np.recarray)
    )


def _plain(row: np.record) -> np.record:
    """同样的数据，换回普通的 np.record"""
    array = np.array(
        [row.item()], dtype=np.dtype((np.record, NativeKinds.dtypes.descr))
    )
    return array.view(np.recarray)[0]


def test_record_reads_like_numpy():
    rng = random.Random(5)
    for _ in range(500):
        row = _random_row(rng)
        plain = _plain(row)
        assert isinstance(row, np.record) and type(row) is NativeKinds.dtypes.type
        for name in FIELDS:
            for got in (getattr(row, name), row[name]):
                want = getattr(plain, name)
                assert type(got) is type(want)
                assert got.tobytes() == want.tobytes()
        assert row.item() == plain.item() or "nan" in str(row.item())
        assert str(row) == str(plain)


def test_record_writes_like_numpy():
    """各种来路的值写进各种字段：写进去的字节、报的错都一样"""
    rng = random.Random(6)
    values = [
        0, 1, -1, 127, 128, 255, 300, -129, 2**31, 2**53 + 1, 2**63 - 1, 2**63, 2**64,
        True, 1.5, -2.9, 1e10, 1e39, 1e300, math.nan, math.inf, "12", "x", "中文", "",
        "0123456789", "a\x00", b"12", b"ab\x00\xff", b"0123456789", None, (1, 2), [1],
        np.int8(-5), np.int64(300), np.int64(2**40), np.uint64(2**64 - 1), np.True_,
        np.float32(0.1), np.float64(0.1), np.float64(1e300), np.str_("éa"),
        np.bytes_(b"q"), np.array(7), np.array([8]), np.datetime64("2020-01-01"), 1 + 2j,
    ]  # fmt: skip

    def assign(row, name, value, by_item):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            if by_item:
                row[name] = value
            else:
                setattr(row, name, value)
        return row.tobytes(), sorted(str(w.message) for w in caught)

    for name in FIELDS:
        for value in values:
            for by_item in (False, True):
                row = _random_row(rng)
                plain = _plain(row)
                got = _outcome(assign, row, name, value, by_item)
                want = _outcome(assign, plain, name, value, by_item)
                assert got == want, (name, value, by_item)


def test_read_only_rows():
    """只读的行（设成只读的配置表、bytes 上的视图）写不进去，报错同 numpy。直接按地址写的话，会改掉别人以为不变的数据，
    只读映射的文件则是当场崩溃"""
    row = _random_row(random.Random(8))
    rows = np.array([row, row], dtype=NativeKinds.dtypes).view(RowArray)
    rows.flags.writeable = False
    plain = np.frombuffer(rows.tobytes(), dtype=np.dtype((np.record, DESCR)))
    shared = np.frombuffer(rows.tobytes(), dtype=NativeKinds.dtypes)
    for frozen in (rows[1], shared[1], rows[["i8", "text"]][1]):
        before = frozen.tobytes()
        for name in frozen.dtype.names:
            for assign in (setattr, operator.setitem):
                got = _outcome(assign, frozen, name, row[name])
                assert got == _outcome(assign, plain[1], name, row[name])
                assert got[0] is ValueError and "read-only" in got[1]
        assert frozen.tobytes() == before
    thawed = rows[1].copy()
    thawed.i8 = 7
    assert thawed.i8 == 7 and rows[1].i8 == row.i8


def test_derived_rows_are_records():
    """从行、行数组派生出来的（取几列、改了列的类型或名字、换成普通 dtype），取出来的行照样能按属性读，同 np.recarray"""
    rng = random.Random(10)
    rows = np.array([_random_row(rng) for _ in range(3)], dtype=NativeKinds.dtypes)
    rows = rows.view(RowArray)
    plain = _plain_rows(rows)
    wide = [(name, "i8" if name == "i4" else DESCR[name]) for name in DESCR.names]
    for derive in (
        lambda a: a[1][["i8", "text"]],
        lambda a: a[1].copy()[["i8", "text"]],
        lambda a: a[["i8", "text"]][1],
        lambda a: a.astype(wide)[1],
        lambda a: list(a.astype(wide))[1],
        lambda a: a.astype(wide)[1:][0],
        lambda a: a.view(DESCR)[1],
        lambda a: rfn.rename_fields(a, {"i8": "renamed"})[1],
        lambda a: rfn.repack_fields(a[["i8", "text"]])[1],
    ):
        got, want = derive(rows), derive(plain)
        assert isinstance(got, np.record) and got.dtype == want.dtype
        for name in want.dtype.names:
            assert _same_scalar(getattr(got, name), getattr(want, name)), name
    # 组件自己的行类型不受影响
    assert type(rows[1:][0]) is type(next(iter(rows))) is NativeKinds.dtypes.type


def _same_scalar(a, b) -> bool:
    return type(a) is type(b) and a.tobytes() == b.tobytes()


def test_record_rejects_unknown_fields():
    """写错字段名要报错，不能悄悄存成实例属性"""
    row = NativeKinds.default_row_[0].copy()
    with pytest.raises(AttributeError, match="glod"):
        row.glod = 1
    with pytest.raises(AttributeError, match="glod"):
        _ = row.glod
    with pytest.raises(AttributeError):
        del row.i8
    with pytest.raises(AttributeError):
        row.dtype = np.dtype("i4")
    for bad in ("glod", "dtype"):
        with pytest.raises((ValueError, KeyError, IndexError)):
            row[bad]


def _odd_layouts(rows: np.recarray) -> dict[str, np.ndarray]:
    """
    元素还是组件的行类型、布局却不是组件整行的数组：numpy 从一个 dtype 造另一个时会把行类型一起传过去
    """
    row_type = NativeKinds.dtypes.type
    some = rows[["i8", "text", "f4"]]
    renamed = rfn.rename_fields(rfn.repack_fields(some), {"i8": "extra"})
    return {
        "部分列": some,
        "部分列重排": rfn.repack_fields(some),
        "换字节序": rows.astype(NativeKinds.dtypes.newbyteorder()),
        "换字节序的行类型": rows.view(np.ndarray)
        .astype(NativeKinds.dtypes.newbyteorder())
        .view(np.dtype((row_type, NativeKinds.dtypes.newbyteorder()))),
        "多出来的列": renamed.view(np.dtype((row_type, renamed.dtype))),
    }


@pytest.mark.parametrize(
    "layout", ["部分列", "部分列重排", "换字节序", "换字节序的行类型", "多出来的列"]
)
def test_rows_of_other_layouts(layout):
    """布局对不上时不能按组件的偏移读写：读到、写进的是别处的内存。结果和 np.record 一样"""
    rng = random.Random(7)
    source = schema_of(NativeKinds).decode_rows(
        [_as_reply(_random_row(rng)) for _ in range(3)]
    )
    rows = _odd_layouts(source)[layout]
    plain = _plain_rows(rows)
    names = [*FIELDS, "extra", "nope"]

    def read(func, *args):
        try:
            return func(*args)
        except (KeyError, ValueError, AttributeError) as e:
            return type(e)

    def fields_of(row):
        by_name = {name: read(row.__getitem__, name) for name in names}
        return repr((by_name, {name: read(getattr, row, name) for name in names}))

    for row, want in zip(rows, plain, strict=True):
        assert isinstance(row, np.record)
        assert fields_of(row) == fields_of(want)
        for name in rows.dtype.names:
            value = source[0][name] if name in FIELDS else 123
            row[name], want[name] = value, value
            setattr(row, name, value)
            setattr(want, name, value)
        assert fields_of(row) == fields_of(want)
        copied = row.copy()
        assert copied.dtype == row.dtype and repr(copied) == repr(row)
    # 写错的列、这个布局里没有的列照样报错
    for name in {*FIELDS, "nope"} - set(rows.dtype.names):
        with pytest.raises(AttributeError):
            setattr(rows[0], name, 1)
    assert repr(rows.tolist()) == repr(plain.tolist())
    # 绕过 __setattr__、直接拿描述符来写的，也要先看布局
    row, want = rows[0], plain[0]
    fields = vars(NativeKinds.dtypes.type)
    if type(row) is NativeKinds.dtypes.type:
        for name in FIELDS:
            if name in rows.dtype.names:
                fields[name].__set__(row, source[1][name])
                want[name] = source[1][name]
            else:
                with pytest.raises(AttributeError):
                    fields[name].__set__(row, source[1][name])
            with pytest.raises(AttributeError, match="cannot delete"):
                fields[name].__delete__(row)
    assert fields_of(row) == fields_of(want)
    assert repr(rows.tolist()) == repr(plain.tolist())


@pytest.mark.parametrize(
    "layout", ["部分列", "部分列重排", "换字节序", "换字节序的行类型", "多出来的列"]
)
def test_rows_of_other_layouts_are_refused(layout):
    """把布局对不上的行交给内核要报错。照收的话按整行去读，存成乱码，短的还会越界"""
    row = _random_row(random.Random(7))
    rows = np.array([row], dtype=NativeKinds.dtypes).view(RowArray)
    bad = _odd_layouts(rows)[layout]
    schema = schema_of(NativeKinds)
    ref = TableReference(NativeKinds, "pytest", 1)
    cache = core.SessionCore()
    for call in (
        lambda: schema.row_to_db(bad[0]),
        lambda: schema.to_dict(bad[0]),
        lambda: schema.changes_to_db(bad[0], row),
        lambda: schema.changes_to_db(row, bad[0]),
        lambda: cache.add_insert(ref, bad[0]),
        lambda: cache.update(ref, bad[0]),
        lambda: cache.add_clean(ref, bad[0]),
        lambda: cache.add_clean(ref, bad),
    ):
        with pytest.raises(AssertionError, match="does not match component"):
            call()
    with pytest.raises((AssertionError, TypeError, ValueError)):
        schema.index_values("i8", bad)
    # struct_to_dict 不挑布局，有什么列给什么列
    want = dict(zip(bad.dtype.names, bad[0].item(), strict=True))
    assert str(NativeKinds.struct_to_dict(bad[0])) == str(want)
    # dtype 等价就收，不管是不是同一个对象、是不是组件的行类型：副本组件、反序列化回来的行都是这样
    plain = np.array([row.item()], dtype=NativeKinds.dtypes.descr)
    for good in (rows[:1][0], _plain(row), plain[0]):
        assert schema.row_to_db(good) == schema.row_to_db(row)


def test_row_array_access_like_recarray():
    """取一列、切片、掩码、花式下标：值和类型都和 np.recarray 一样"""
    rng = random.Random(9)
    rows = schema_of(NativeKinds).decode_rows(
        [_as_reply(_random_row(rng)) for _ in range(5)]
    )
    plain = _plain_rows(rows)
    for name in FIELDS:
        for got, want in (
            (getattr(rows, name), getattr(plain, name)),
            (rows[name], plain[name]),
        ):
            assert type(got) is type(want) is np.ndarray and got.dtype == want.dtype
            assert got.tobytes() == want.tobytes()
        assert np.shares_memory(getattr(rows, name), rows)
    for index in (
        slice(1, 4),
        slice(0, 0),
        np.array([True, False] * 2 + [True]),
        [3, 0],
        ...,
    ):
        got, want = rows[index], plain[index]
        assert type(got) is RowArray and got.dtype.type is NativeKinds.dtypes.type
        assert got.dtype == want.dtype and got.tobytes() == want.tobytes()
    some = rows[["i8", "text"]]
    assert some.dtype == plain[["i8", "text"]].dtype and type(some[0]) is np.record
    for bad in ("nope", "__missing__"):
        with pytest.raises(AttributeError, match=bad):
            getattr(rows, bad)
    with pytest.raises((KeyError, ValueError)):
        rows["nope"]
    rows.i4 = 5
    assert set(rows.i4.tolist()) == {5} and "i4" not in vars(rows)


def test_rows_keep_their_type():
    """下标、遍历、切片、掩码、拷贝出来的都还是组件自己的行类型；视图照样共享内存"""
    rows = schema_of(NativeKinds).decode_rows(
        [_as_reply(_random_row(random.Random(i))) for i in range(4)]
    )
    own = NativeKinds.dtypes.type
    assert isinstance(rows, RowArray) and isinstance(rows, np.recarray)
    for part in (rows, rows[1:], rows[rows.i1 >= -128], rows.copy(), rows[[2, 0]]):
        assert isinstance(part, RowArray)
        assert all(type(row) is own for row in part)
    rows[1].i8 = 77
    assert rows.i8[1] == 77
    detached = rows[1].copy()
    detached.i8 = 78
    assert rows.i8[1] == 77
    assert type(rows.i8) is np.ndarray
    assert type(NativeKinds.new_row()) is own
    assert all(type(row) is own for row in NativeKinds.new_rows(3))


def test_pickle_and_deepcopy():
    """序列化成普通的 np.record / np.recarray：读的一方不需要有这个组件"""
    row = _random_row(random.Random(7))
    rows = np.array([row, row], dtype=NativeKinds.dtypes).view(RowArray)
    for protocol in range(2, pickle.HIGHEST_PROTOCOL + 1):
        one, many = pickle.loads(pickle.dumps((row, rows), protocol))
        assert type(one) is np.record and type(many) is np.recarray
        assert one.tobytes() == row.tobytes() and many.tobytes() == rows.tobytes()
        assert type(many[0]) is np.record
    assert copy.deepcopy(row).tobytes() == row.tobytes()


def test_sortable_single_value_kinds():
    """to_sortable_bytes 的几个特例：-0.0 与 0.0 相同，NaN 不分符号，\\x00 转义"""
    schema = schema_of(NativeKinds)
    rows = np.zeros(4, dtype=NativeKinds.dtypes)
    rows["f8"] = [0.0, -0.0, math.nan, -math.nan]
    rows["text"] = ["a\x00b", "a", "", "\x00\x00c"]
    f8 = schema.index_values("f8", rows)
    assert f8[0] == f8[1] and f8[2] == f8[3]
    assert schema.index_values("text", rows) == [
        to_sortable_bytes(value) for value in rows["text"]
    ]
