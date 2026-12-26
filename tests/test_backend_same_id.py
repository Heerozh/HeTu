"""
id 相同的行：本事务 insert 的行，库里已经有同一个 id（没先读过，不知道）；或者同一个事务里在别的表删了 id 相同的行。
另有查 NaN、None 的边角。
"""

import math

import numpy as np
import pytest
from fixtures.testdata import create_ref

from hetu.common.snowflake_id import SnowflakeID
from hetu.data import BaseComponent, define_component, property_field
from hetu.data.backend import Backend, RaceCondition, TableReference, UniqueViolation

SnowflakeID().init(1, 0)


def def_tables() -> tuple[type[BaseComponent], type[BaseComponent]]:
    global Card, Note

    @define_component(namespace="pytest", force=True)
    class Card(BaseComponent):
        owner: np.int64 = property_field(0, index=True)
        level: np.int32 = property_field(0, index=True)
        score: np.float32 = property_field(0.0, index=True)
        key: np.int64 = property_field(0, unique=True)

    @define_component(namespace="pytest", force=True)
    class Note(BaseComponent):
        seq: np.int64 = property_field(0, commit_seq=True)
        key: np.int64 = property_field(0, unique=True)

    return Card, Note


@pytest.fixture
async def refs(new_component_env, mod_auto_backend) -> list[TableReference]:
    """(Card, Note)。Card 里 id=1..4 都是 owner=1，level、key 同 id"""
    backend: Backend = mod_auto_backend()
    refs = [create_ref(comp, backend) for comp in def_tables()]
    await _insert(backend, *(_card(i, owner=1) for i in range(1, 5)))
    return refs


def _card(row_id: int, **fields) -> np.record:
    row = Card.new_row(id_=row_id)
    row.level = row.key = row_id
    for name, value in fields.items():
        row[name] = value
    return row


async def _insert(backend: Backend, *rows: np.record) -> None:
    async with backend.session("pytest", 1) as session:
        for row in rows:
            comp = Card if row.dtype == Card.dtypes else Note
            await session.using(comp).insert(row)
    await backend.wait_for_synced()


async def _delete(backend: Backend, row_id: int) -> None:
    async with backend.session("pytest", 1) as session:
        await session.using(Card).get(id=row_id)
        session.using(Card).delete(row_id)
    await backend.wait_for_synced()


# ============ 本事务 insert 的行，库里已经有同一个 id ============


async def test_limited_read_makes_up_for_replaced_rows(refs, mod_auto_backend):
    """库里那行在本事务眼里已经被顶替，不在结果里；它占掉的 limit 名额要补上"""
    async with mod_auto_backend().session("pytest", 1) as session:
        repo = session.using(Card)
        await repo.insert(_card(1, owner=2, key=100))
        assert (await repo.range(owner=(1, 1), limit=2)).id.tolist() == [2, 3]
        assert (await repo.range(owner=(1, 1), limit=3, desc=True)).id.tolist() == [
            4, 3, 2,
        ]  # fmt: skip
        assert (await repo.get(owner=1)).id == 2
        # unique 列也一样：key=1 在库里是 id=1 那行的，本事务里它的 key 是 100
        assert await repo.get(key=1) is None
        assert (await repo.range(owner=(1, 1), limit=-1)).id.tolist() == [2, 3, 4]
        session.discard()


async def test_own_rows_do_not_fill_the_gap(refs, mod_auto_backend):
    """不够 limit 时不能拿本事务的行凑数：还没读到的库里的行可能排在它前面"""
    async with mod_auto_backend().session("pytest", 1) as session:
        repo = session.using(Card)
        # 库里按 level 是 1、2、3、4。本事务里 1 排到了 3 前面，2 排到了最后
        await repo.insert(_card(1, level=3, key=100))
        await repo.insert(_card(2, level=9, key=101))
        for limit, expected in (
            (1, [1]),
            (2, [1, 3]),
            (3, [1, 3, 4]),
            (9, [1, 3, 4, 2]),
        ):
            got = await repo.range(level=(0, 9), limit=limit)
            assert got.id.tolist() == expected, limit
        for limit, expected in ((1, [2]), (2, [2, 4]), (3, [2, 4, 3])):
            got = await repo.range(level=(0, 9), limit=limit, desc=True)
            assert got.id.tolist() == expected, limit
        session.discard()


async def test_many_replaced_rows_take_few_trips(refs, mod_auto_backend, monkeypatch):
    """insert 的很多行库里都有：每次翻倍地多读，不是一次多读一行"""
    backend: Backend = mod_auto_backend()
    await _insert(backend, *(_card(i, owner=7) for i in range(100, 164)))
    async with backend.session("pytest", 1) as session:
        repo = session.using(Card)
        for i in range(100, 163):
            await repo.insert(_card(i, owner=8, key=i + 1000))
        reads = []
        client_cls = type(backend.master)
        original = client_cls.zrange_bylex_

        def counting(self, *args):
            reads.append(args)
            return original(self, *args)

        monkeypatch.setattr(client_cls, "zrange_bylex_", counting)
        assert (await repo.range(owner=(7, 7), limit=1)).id.tolist() == [163]
        assert len(reads) <= 7  # 有内核连接池的不经过它，是 0
        session.discard()


async def test_replaced_row_still_there_is_a_unique_violation(refs, mod_auto_backend):
    """那一行一直在：是确定性的主键冲突。不能因为读过那个区间就判成竞态，一直重试"""
    backend: Backend = mod_auto_backend()
    for limit in (2, -1):
        with pytest.raises(UniqueViolation, match=r"Card\.id id=1 insert"):
            async with backend.session("pytest", 1) as session:
                repo = session.using(Card)
                await repo.insert(_card(1, owner=2, key=100))
                await repo.range(owner=(1, 1), limit=limit)
                assert await repo.get(owner=1) is not None
                await repo.count(owner=(1, 1))


@pytest.mark.parametrize("limit", [2, -1])
async def test_replaced_row_makes_way_for_another(refs, mod_auto_backend, limit):
    """
    读完之后那一行被删了、区间里又插进来一行，行数正好没变：读到的已经过时，要判竞态。只数行数的话会提交成功，漏掉
    新来的那行
    """
    backend: Backend = mod_auto_backend()
    with pytest.raises(RaceCondition, match=r"Card\.owner"):
        async with backend.session("pytest", 1) as session:
            repo = session.using(Card)
            await repo.insert(_card(1, owner=2, key=100))
            await repo.range(owner=(1, 1), limit=limit)
            await _delete(backend, 1)
            await _insert(backend, _card(0, owner=1))


@pytest.mark.parametrize("limit", [2, -1])
async def test_replaced_row_gone_is_fine(refs, mod_auto_backend, limit):
    """只是那一行没了：读到的结果里本来就没有它，能提交"""
    backend: Backend = mod_auto_backend()
    async with backend.session("pytest", 1) as session:
        repo = session.using(Card)
        await repo.insert(_card(1, owner=2, key=100))
        got = await repo.range(owner=(1, 1), limit=limit)
        assert got.id.tolist() == [2, 3, 4][: limit if limit > 0 else None]
        await _delete(backend, 1)
    await backend.wait_for_synced()
    async with backend.session("pytest", 1) as session:
        assert (await session.using(Card).get(id=1)).owner == 2


async def test_absent_value_held_by_replaced_row(refs, mod_auto_backend):
    """unique 点查读空，是因为占着它的那行被本事务顶替了：那行没了就能提交，还在就是主键冲突"""
    backend: Backend = mod_auto_backend()
    for gone in (False, True):
        session = backend.session("pytest", 1)
        await session.__aenter__()
        repo = session.using(Card)
        await repo.insert(_card(1, owner=2, key=100))
        assert await repo.get(key=1) is None and await repo.get(key=1) is None
        if gone:
            await _delete(backend, 1)
            await session.commit()
        else:
            with pytest.raises(UniqueViolation, match=r"Card\.id id=1 insert"):
                await session.commit()
            session.discard()


@pytest.mark.parametrize("write", ["insert", "update", "upsert"])
async def test_absent_value_then_taken(refs, mod_auto_backend, write):
    """
    接上一条，读空之后自己用上这个值：那行还在库里的话仍是主键冲突。判成竞态的话，重试多少次都一样；那行没了、值又被别的
    事务占了，才是竞态
    """
    backend: Backend = mod_auto_backend()

    async def take(between=None):
        async with backend.session("pytest", 1) as session:
            repo = session.using(Card)
            await repo.insert(_card(1, owner=2, key=100))
            if write == "upsert":
                async with repo.upsert(key=1) as row:
                    row.owner = 5
            else:
                assert await repo.get(key=1) is None
                if write == "insert":
                    await repo.insert(_card(99, key=1))
                else:
                    row = await repo.get(id=2)
                    row.key = 1
                    await repo.update(row)
            if between:
                await between()

    async def replace_it():
        await _delete(backend, 1)
        await _insert(backend, _card(50, key=1))

    with pytest.raises(UniqueViolation, match=r"Card\.id id=1 insert"):
        await take()
    with pytest.raises(RaceCondition, match=r"Card\.key"):
        await take(replace_it)
    await _delete(backend, 50)
    await take()
    await backend.wait_for_synced()
    async with backend.session("pytest", 1) as session:
        got = await session.using(Card).range(key=(1, 1), limit=-1)
        assert len(got) == 1 and got.id[0] != 1


async def test_replacing_row_forgotten_after_reading(refs, mod_auto_backend):
    """按「库里那行被顶替了」读过之后，又把 insert 的这一行删掉（等于没插过）：读到的结果不成立，不能提交"""
    backend: Backend = mod_auto_backend()
    with pytest.raises(UniqueViolation, match=r"Card\.id id=1 insert"):
        async with backend.session("pytest", 1) as session:
            repo = session.using(Card)
            await repo.insert(_card(1, owner=2, key=100))
            got = await repo.range(owner=(1, 1), limit=-1)
            assert got.id.tolist() == [2, 3, 4]
            repo.delete(1)
            await repo.insert(_card(60, owner=len(got)))


async def test_replaced_row_on_commit_seq_index(refs, mod_auto_backend):
    """提交序号列：本事务 insert 的行还没有号，不在结果里；库里同 id 的那行也不能拿来充数"""
    backend: Backend = mod_auto_backend()
    rows = [Note.new_row(id_=i) for i in (1, 2, 3)]
    for row in rows:
        row.key = row.id
    await _insert(backend, *rows)
    async with backend.session("pytest", 1) as session:
        repo = session.using(Note)
        again = Note.new_row(id_=1)
        again.key = 100
        await repo.insert(again)
        got = await repo.range(seq=(0, math.inf), limit=2)
        assert got.id.tolist() == [2, 3] and got.seq.tolist() == [2, 3]
        assert (await repo.range(seq=(0, math.inf), limit=-1)).id.tolist() == [2, 3]
        assert await repo.get(seq=1) is None
        session.discard()


# ============ 别的表里 id 相同的行 ============


async def test_deleting_same_id_elsewhere_frees_nothing(refs, mod_auto_backend):
    """在别的表删了 id 相同的行，不等于腾出了这张表里的 unique 值"""
    backend: Backend = mod_auto_backend()
    note = Note.new_row(id_=1)
    note.key = 5
    await _insert(backend, note)
    with pytest.raises(UniqueViolation, match=r"Card\.key"):
        async with backend.session("pytest", 1) as session:
            await session.using(Note).get(id=1)
            session.using(Note).delete(1)
            await session.using(Card).insert(_card(99, key=1))  # 库里 id=1 占着
    with pytest.raises(UniqueViolation, match=r"Card\.key"):
        async with backend.session("pytest", 1) as session:
            await session.using(Note).get(id=1)
            session.using(Note).delete(1)
            row = await session.using(Card).get(id=2)
            row.key = 1
            await session.using(Card).update(row)
    # 自己那行删了，值才算腾出来
    async with backend.session("pytest", 1) as session:
        repo = session.using(Card)
        await repo.get(id=1)
        repo.delete(1)
        await repo.insert(_card(99, key=1))
    await backend.wait_for_synced()
    async with backend.session("pytest", 1) as session:
        got = await session.using(Card).range(key=(1, 1), limit=-1)
        assert got.id.tolist() == [99]


# ============ NaN、None ============


async def test_nan_does_not_count_as_moved(refs, mod_auto_backend):
    """NaN 和自己不相等，但没动过就是没动过：改了别的列之后仍然查得到这一行"""
    backend: Backend = mod_auto_backend()
    await _insert(backend, _card(50, score=math.nan))
    async with backend.session("pytest", 1) as session:
        repo = session.using(Card)
        row = await repo.get(id=50)
        row.level = 77
        await repo.update(row)
        assert (await repo.get(score=math.nan)).level == 77
        got = await repo.range(score=(math.nan, math.nan))
        assert got.level.tolist() == [77]
        # 真的改走了就查不到了
        row.score = 1.0
        await repo.update(row)
        assert await repo.get(score=math.nan) is None
        assert (await repo.get(score=1.0)).id == 50
        session.discard()


async def test_get_nan_written_by_this_transaction(refs, mod_auto_backend):
    """按 NaN 查，本事务插入的、改成 NaN 的行也查得到，和 range、count 一样"""
    backend: Backend = mod_auto_backend()
    await _insert(backend, _card(50, score=1.0))
    async with backend.session("pytest", 1) as session:
        repo = session.using(Card)
        assert await repo.get(score=math.nan) is None
        row = await repo.get(id=50)
        row.score = math.nan
        await repo.update(row)
        assert (await repo.get(score=math.nan)).id == 50
        await repo.insert(_card(40, score=math.nan))
        assert (await repo.get(score=math.nan)).id == 40
        got = await repo.range(score=(math.nan, math.nan))
        assert got.id.tolist() == [40, 50]
        assert await repo.count(score=(math.nan, math.nan)) == 2


@pytest.mark.parametrize("column", ["score", "level", "key", "id"])
async def test_none_is_not_a_value(refs, mod_auto_backend, column):
    """查 None 报错。不会在浮点列上当成查 NaN，也不会把"3 级以上"写成 (3, None) 的当成只查 3 级"""
    async with mod_auto_backend().session("pytest", 1) as session:
        repo = session.using(Card)
        with pytest.raises(ValueError, match=f"{column} 的值不能是 None"):
            await repo.get(**{column: None})
        for bounds in ((None, 5), (5, None), (None, None), [5, None]):
            for read in (repo.range, repo.count):
                with pytest.raises(ValueError, match=f"{column} 的上下界都不能是 None"):
                    await read(**{column: bounds})
        # 位置参数写法里不给上界，就是只查一个值
        assert len(await repo.range(column, 5, None)) == 0
        assert await repo.count(column, 5) == 0
