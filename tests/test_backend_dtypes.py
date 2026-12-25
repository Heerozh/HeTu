"""
非常规字段类型与值在各后端的往返与索引查询：bool（定义时转成 int8）、无符号整型、bytes、
浮点的 ±inf / NaN、含 \\x00 的字符串。
"""

import numpy as np
import pytest
from fixtures.backends import raw_index_members
from fixtures.commit_payload import commit_payload
from fixtures.testdata import create_ref, def_item

from hetu.common.snowflake_id import SnowflakeID
from hetu.data.backend import Backend, RowFormat, TableReference, UniqueViolation
from hetu.data.backend.base import index_member_
from hetu.native import core

SnowflakeID().init(1, 0)

U32_MAX = 2**32 - 1
I64_MAX = 2**63 - 1


def def_blob():
    from hetu.data import BaseComponent, Permission, define_component, property_field

    global Blob

    @define_component(namespace="pytest", permission=Permission.USER, force=True)
    class Blob(BaseComponent):
        flag: bool = property_field(False, index=True)
        small: np.uint32 = property_field(0, index=True)
        big: np.uint64 = property_field(0, index=True)
        tag: "S16" = property_field(b"", unique=True)  # type: ignore  # noqa

    return Blob


@pytest.fixture
async def blob_ref(new_component_env, mod_auto_backend) -> TableReference:
    """定义 Blob 组件并建空表"""
    return create_ref(def_blob(), mod_auto_backend())


async def _insert(backend: Backend, comp, **values) -> list[int]:
    """values 的每个字段是等长列表，按位组成一行插入；返回各行 id"""
    n = len(next(iter(values.values())))
    ids = []
    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        for i in range(n):
            row = comp.new_row()
            for field, vals in values.items():
                row[field] = vals[i]
            await repo.insert(row)
            ids.append(int(row.id))
    await backend.wait_for_synced()
    return ids


async def test_bool_field_is_int8(blob_ref, mod_auto_backend):
    """bool 字段定义时被转成 int8（部分后端不支持 bool 列）：存 True 读回 1，
    按它的索引点查 / 更新后索引跟着变"""
    backend: Backend = mod_auto_backend()
    comp = blob_ref.comp_cls
    assert comp.dtype_map_["flag"] == np.int8

    on, off = await _insert(backend, comp, flag=[True, False], tag=[b"on", b"off"])
    servant = backend.servant
    assert (await servant.get(blob_ref, on)).flag == 1
    assert (await servant.get(blob_ref, off, RowFormat.TYPED_DICT))["flag"] == 0

    rows = await servant.range(blob_ref, "flag", 1)
    assert [int(r.id) for r in rows] == [on]

    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        row = await repo.get(id=off)
        assert row is not None
        row.flag = True
        await repo.update(row)
    await backend.wait_for_synced()
    rows = await servant.range(blob_ref, "flag", 1, limit=10)
    assert sorted(int(r.id) for r in rows) == sorted([on, off])
    assert len(await servant.range(blob_ref, "flag", 0)) == 0


async def test_unsigned_roundtrip(blob_ref, mod_auto_backend):
    """无符号整型最大值往返不溢出、不变号，三种 RowFormat 类型都对"""
    backend: Backend = mod_auto_backend()
    comp = blob_ref.comp_cls
    (row_id,) = await _insert(backend, comp, small=[U32_MAX], big=[I64_MAX])
    servant = backend.servant

    row = await servant.get(blob_ref, row_id)
    assert type(row.small) is np.uint32 and row.small == U32_MAX
    assert type(row.big) is np.uint64 and row.big == I64_MAX

    typed = await servant.get(blob_ref, row_id, RowFormat.TYPED_DICT)
    assert typed["small"] == U32_MAX and type(typed["small"]) is int
    assert typed["big"] == I64_MAX and type(typed["big"]) is int

    raw = await servant.get(blob_ref, row_id, RowFormat.RAW)
    assert str(raw["small"]) == str(U32_MAX)
    assert str(raw["big"]) == str(I64_MAX)


async def test_unsigned_index_range(blob_ref, mod_auto_backend):
    """无符号索引按数值排序：跨 2**31 的值不能按有符号排到前面去；desc、limit、更新后索引跟着变"""
    backend: Backend = mod_auto_backend()
    comp = blob_ref.comp_cls
    smalls = [U32_MAX, 0, 2**31, 2**31 - 1, U32_MAX - 1, 1]
    ids = await _insert(
        backend, comp, small=smalls, tag=[f"t{i}".encode() for i in range(6)]
    )
    by_small = dict(zip(smalls, ids))
    servant = backend.servant

    rows = await servant.range(blob_ref, "small", 2**31 - 1, U32_MAX, limit=10)
    assert list(rows.small) == [2**31 - 1, 2**31, U32_MAX - 1, U32_MAX]
    rows = await servant.range(blob_ref, "small", 0, U32_MAX, limit=2, desc=True)
    assert list(rows.small) == [U32_MAX, U32_MAX - 1]
    rows = await servant.range(blob_ref, "small", 2**31)
    assert [int(r.id) for r in rows] == [by_small[2**31]]
    rows = await servant.range(blob_ref, "big", 0, I64_MAX, limit=10)
    assert len(rows) == 6

    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        row = await repo.get(id=by_small[0])
        assert row is not None
        row.small = 2**31 + 5
        await repo.update(row)
    await backend.wait_for_synced()
    rows = await servant.range(blob_ref, "small", 2**31, 2**31 + 10, limit=10)
    assert list(rows.small) == [2**31, 2**31 + 5]
    assert len(await servant.range(blob_ref, "small", 0)) == 0


async def test_uint64_above_int64_max(blob_ref, mod_auto_backend):
    """uint64 超过 int64 上限的值原样往返，按无符号数值排序"""
    backend: Backend = mod_auto_backend()
    comp = blob_ref.comp_cls
    bigs = [2**64 - 1, I64_MAX, 2**63 + 5]
    ids = await _insert(backend, comp, big=bigs, tag=[b"x", b"y", b"z"])
    servant = backend.servant

    assert (await servant.get(blob_ref, ids[0])).big == 2**64 - 1
    assert [int(row.big) for row in await servant.get_many(blob_ref, ids)] == bigs
    rows = await servant.range(blob_ref, "big", I64_MAX, 2**64 - 1, limit=10)
    assert list(rows.big) == [I64_MAX, 2**63 + 5, 2**64 - 1]


BIN = b"\xff\x80\x00\xfe"  # 不是合法 UTF-8，中间还有 \x00


async def test_bytes_roundtrip(blob_ref, mod_auto_backend):
    """bytes 字段原样往返：中间的 \\x00、不是合法 UTF-8 的字节都不丢，
    STRUCT / TYPED_DICT / get_many 都一样"""
    backend: Backend = mod_auto_backend()
    comp = blob_ref.comp_cls
    tags = [b"a\x00b", BIN, "河图".encode()]
    ids = await _insert(backend, comp, tag=tags)
    servant = backend.servant

    for row_id, tag in zip(ids, tags):
        assert (await servant.get(blob_ref, row_id)).tag == tag
        typed = await servant.get(blob_ref, row_id, RowFormat.TYPED_DICT)
        assert typed["tag"] == tag
    rows = await servant.get_many(blob_ref, ids, RowFormat.TYPED_DICT)
    assert [row["tag"] for row in rows] == tags
    rows = await servant.get_many(blob_ref, [ids[2], 0, ids[0], ids[1]])
    assert [None if row is None else bytes(row.tag) for row in rows] == [
        tags[2],
        None,
        tags[0],
        tags[1],
    ]


async def test_bytes_index_follows_update_and_delete(blob_ref, mod_auto_backend):
    """bytes 字段改值、删行后索引跟着变：旧索引项要按真实字节撤掉，删掉后同值还能再插"""
    backend: Backend = mod_auto_backend()
    comp = blob_ref.comp_cls
    (row_id,) = await _insert(backend, comp, tag=[BIN])
    servant = backend.servant
    new_tag = b"\x01new\xff"

    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        row = await repo.get(id=row_id)
        assert row is not None
        row.tag = new_tag
        await repo.update(row)
    await backend.wait_for_synced()
    assert len(await servant.range(blob_ref, "tag", BIN)) == 0
    rows = await servant.range(blob_ref, "tag", new_tag)
    assert [int(r.id) for r in rows] == [row_id]

    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        assert await repo.get(id=row_id) is not None
        repo.delete(row_id)
    await backend.wait_for_synced()
    assert len(await servant.range(blob_ref, "tag", new_tag)) == 0
    # unique 索引里的旧项撤干净了：同值可以再插
    (again,) = await _insert(backend, comp, tag=[new_tag])
    assert (await servant.get(blob_ref, again)).tag == new_tag


async def test_bytes_index_range(blob_ref, mod_auto_backend):
    """bytes 索引按字节序：含 \\x00 的值夹在前缀和更大的值之间；点查只中那一行"""
    backend: Backend = mod_auto_backend()
    comp = blob_ref.comp_cls
    tags = [b"b", b"a\x00b", b"ab", b"a"]
    ids = await _insert(backend, comp, tag=tags)
    servant = backend.servant

    rows = await servant.range(blob_ref, "tag", b"a\x00b")
    assert [int(r.id) for r in rows] == [ids[1]]
    rows = await servant.range(blob_ref, "tag", b"a", b"ab", limit=10)
    assert list(rows.tag) == [b"a", b"a\x00b", b"ab"]
    rows = await servant.range(blob_ref, "tag", b"a", b"b", limit=2, desc=True)
    assert list(rows.tag) == [b"b", b"ab"]


async def test_bytes_trailing_nul_is_padding(blob_ref, mod_auto_backend):
    """
    S 列定宽、结尾用 \\x00 补齐：结尾的 \\x00 一赋值就被当成补齐丢掉了（中间的不丢），带不
    带它是同一个值。索引 member 按去掉它的值写，与行一致；查询值、upsert 的锚定值带着它也
    按去掉的算，能命中写进去的行。只是数据存不住，索引不受影响
    """
    backend: Backend = mod_auto_backend()
    comp = blob_ref.comp_cls
    (row_id,) = await _insert(backend, comp, tag=[b"a\x00b\x00"])
    servant = backend.servant
    assert (await servant.get(blob_ref, row_id)).tag == b"a\x00b"
    # 值段是 a\x00b 的转义，后面直接是终止符和 id：没有结尾 \x00 转义出的 \x00\xff
    member = index_member_(b"a\x00\xffb", row_id)
    assert raw_index_members(backend, blob_ref, "tag") == [member]
    for query in (b"a\x00b", b"a\x00b\x00", b"a\x00b\x00\x00"):
        rows = await servant.range(blob_ref, "tag", query)
        assert [int(r.id) for r in rows] == [row_id], query

    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        async with repo.upsert(tag=b"a\x00b\x00") as row:
            assert int(row.id) == row_id
            row.small = 7
    await backend.wait_for_synced()
    assert (await servant.get(blob_ref, row_id)).small == 7
    # 不带 \x00 的同值再插，撞 unique
    with pytest.raises(UniqueViolation):
        await _insert(backend, comp, tag=[b"a\x00b"])

    backend.get_table_maintenance().rebuild_index(blob_ref)
    assert raw_index_members(backend, blob_ref, "tag") == [member]


async def test_bytes_upsert_anchor_overflows_column(blob_ref, mod_auto_backend):
    """
    S 列和 str 列一样：要新建行时锚定值超过列宽就报 ValueError。结尾的 \\x00 是补齐，不算超过
    """
    backend: Backend = mod_auto_backend()
    comp = blob_ref.comp_cls
    full = b"x" * comp.str_max_len("tag")
    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        with pytest.raises(ValueError, match="tag"):
            async with repo.upsert(tag=full + b"y") as row:
                row.small = 1
        async with repo.upsert(tag=full + b"\x00\x00") as row:
            row.small = 2
    await backend.wait_for_synced()
    rows = await backend.servant.range(blob_ref, "tag", full)
    assert [(r.tag, int(r.small)) for r in rows] == [(full, 2)]


async def test_rebuild_index_matches_commit(blob_ref, mod_auto_backend):
    """重建索引（hetu upgrade 默认每次都做）按行数据重算的 member 要与 commit 写的逐字节
    一致：bytes 用真实字节，不是合法 UTF-8、非 ASCII 的值都不能让重建失败"""
    backend: Backend = mod_auto_backend()
    comp = blob_ref.comp_cls
    ids = await _insert(
        backend,
        comp,
        flag=[True, False, True],
        small=[U32_MAX, 0, 2**31],
        big=[2**64 - 1, I64_MAX, 5],
        tag=[b"a\x00b", BIN, "河图".encode()],
    )
    before = [raw_index_members(backend, blob_ref, name) for name in comp.indexes_]

    backend.get_table_maintenance().rebuild_index(blob_ref)
    after = [raw_index_members(backend, blob_ref, name) for name in comp.indexes_]
    assert after == before
    await backend.wait_for_synced()
    rows = await backend.servant.range(blob_ref, "tag", BIN)
    assert [int(r.id) for r in rows] == [ids[1]]


@pytest.mark.parametrize(
    "value", [float("inf"), float("-inf"), float("nan")], ids=["inf", "-inf", "nan"]
)
async def test_float_special_values(item_ref, mod_auto_backend, value):
    """
    浮点列存 ±inf / NaN 原样读回。后端存不下的值要在写入前明确拒绝（ValueError，同
    uint64），不能交给驱动报错，更不能被当成竞态重试。
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    row = comp.new_row()
    row.name, row.time, row.model = "s", 1, value
    try:
        async with backend.session("pytest", 1) as session:
            await session.using(comp).insert(row)
    except ValueError:
        return  # 后端存不下，写入前明确拒绝也可以
    got = await backend.master.get(item_ref, int(row.id))
    assert got is not None
    np.testing.assert_equal(got.model, np.float32(value))
    for batch_row in await backend.master.get_many(item_ref, [int(row.id)] * 2):
        np.testing.assert_equal(batch_row.model, np.float32(value))


async def test_str_with_nul_roundtrip(item_ref, mod_auto_backend):
    """
    字符串中间的 \\x00 原样存取、能按它点查。后端存不下的要在写入前明确拒绝（ValueError）。
    """
    backend: Backend = mod_auto_backend()
    comp = item_ref.comp_cls
    row = comp.new_row()
    row.name, row.time = "a\x00b", 1
    try:
        async with backend.session("pytest", 1) as session:
            await session.using(comp).insert(row)
    except ValueError:
        return  # 后端存不下，写入前明确拒绝也可以
    got = await backend.master.get(item_ref, int(row.id))
    assert got is not None and got.name == "a\x00b"
    batch = await backend.master.get_many(item_ref, [int(row.id)] * 2)
    assert [r.name for r in batch] == ["a\x00b"] * 2
    rows = await backend.master.range(item_ref, "name", "a\x00b", limit=-1)
    assert [int(r.id) for r in rows] == [int(row.id)]


def _tricky_rows():
    """覆盖各种 dtype 边界值的两个组件的行：{组件: recarray}。要在 new_component_env 里调"""
    item = def_item()
    items = item.new_rows(3)
    items.owner = [-1, 0, I64_MAX]
    items.model = [np.nan, np.inf, -0.0]
    items.qty = [-32768, 0, 32767]
    items.name = ["", "中文名", "a\x00b"]
    items.used = [True, False, True]
    blob = def_blob()
    blobs = blob.new_rows(3)
    blobs.flag = [True, False, True]
    blobs.small = [0, U32_MAX, 5]
    blobs.big = [0, 2**64 - 1, 7]
    blobs.tag = [b"", b"\xff\x00a", b"abc"]
    return {item: items, blob: blobs}


def _stored(comp, rows) -> list[dict[bytes, bytes]]:
    """insert 这些行时写进 Redis 的内容，也就是 HGETALL 读回来的。随机的版本号换回行里的 0"""
    ref = TableReference(comp, "pytest", 1)
    idmap = core.SessionCore()
    for row in rows:
        idmap.add_insert(ref, row)
    pushes = commit_payload(idmap)[1]
    # ["HSET", key, 字段, 值, 字段, 值, …]
    hashes = [dict(zip(cmd[2::2], cmd[3::2])) for cmd in pushes if cmd[0] == b"HSET"]
    return [fields | {b"_version": b"0"} for fields in hashes]


def test_redis_rows_decode_roundtrip(new_component_env):
    """Redis 一次解码多行：提交时写出去的内容，解码回来与原行逐字节一致。单行解码
    （row_decode_ 的 STRUCT）是它的特例，0 行得到空 recarray"""
    from hetu.data.backend.redis import RedisBackendClient
    from hetu.data.rows import RowArray

    for comp, rows in _tricky_rows().items():
        raw = _stored(comp, rows)
        assert len(raw) == len(rows)
        decoded = RedisBackendClient.rows_decode_(comp, raw)
        assert type(decoded) is RowArray and decoded.dtype == comp.dtypes
        assert decoded.tobytes() == rows.tobytes()
        single = RedisBackendClient.row_decode_(comp, raw[1], RowFormat.STRUCT)
        assert single.tobytes() == rows[1].tobytes()
        empty = RedisBackendClient.rows_decode_(comp, [])
        assert len(empty) == 0 and empty.dtype == comp.dtypes
