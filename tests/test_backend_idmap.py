"""
一个事务的缓存 core.SessionCore（`Session.idmap`）：读过、写过的行，读空过的值，本事务在各索引上的改动。这里直接调
它的方法，不连数据库
"""

from collections.abc import Callable

import numpy as np
import pytest

from hetu.common.snowflake_id import SnowflakeID
from hetu.data.backend.base import index_member_, to_sortable_bytes
from hetu.data.backend.idmap import RangeObservation, RowState
from hetu.data.backend.table import TableReference
from hetu.data.component import BaseComponent
from hetu.native import core

SnowflakeID().init(1, 0)


def test_add_clean_and_get(mod_item_model):
    """测试添加干净行和获取行"""
    Item = mod_item_model
    item_ref = TableReference(Item, "TestServer", 1)

    id_map = core.SessionCore()

    # 创建测试数据
    row = Item.new_row()
    row.id = 100
    row.name = "TestItem"
    row.owner = 1

    # 添加到缓存
    id_map.add_clean(item_ref, row)

    # 验证获取
    fetched_row, status = id_map.get(item_ref, 100)
    assert fetched_row is not None
    assert fetched_row["id"] == 100
    assert fetched_row["name"] == "TestItem"
    assert status == RowState.CLEAN

    # 事务第一行直接建缓存时，缓存也必须是拷贝：改调用方的行不能影响缓存
    row.name = "Changed after add"
    cached, _ = id_map.get(item_ref, 100)
    assert cached is not None and cached.name == "TestItem"

    # 验证重复添加报错
    with pytest.raises(ValueError, match="already exists"):
        id_map.add_clean(item_ref, row)


def test_get_returns_copy_not_view(mod_item_model):
    """get 返回的行必须是拷贝：numpy 结构化数组的标量下标是视图，直接返回会让调用方改字段
    时把缓存里的"旧值"一起改掉，后续 update 的变化检测就判不出差异。"""
    Item = mod_item_model
    item_ref = TableReference(Item, "TestServer", 1)
    id_map = core.SessionCore()

    row = Item.new_row()
    row.id = 100
    row.qty = 1
    id_map.add_clean(item_ref, row)

    fetched, _ = id_map.get(item_ref, 100)
    assert fetched is not None
    fetched.qty = 7  # 改调用方拿到的行
    again, _ = id_map.get(item_ref, 100)
    assert again is not None
    assert again.qty == 1  # 缓存里的值不能跟着变

    # 正常 update 仍然生效（update 是显式写回）
    fetched["_version"] = again["_version"]
    id_map.update(item_ref, fetched)
    updated, _ = id_map.get(item_ref, 100)
    assert updated is not None and updated.qty == 7


def test_add_wrong_component(mod_item_model, mod_rls_test_model):
    """测试添加错误组件类型报错"""
    item_ref = TableReference(mod_item_model, "TestServer", 1)
    id_map = core.SessionCore()

    item_row = mod_item_model.new_row()
    item_row.name = "AnotherItem"

    rls_row = mod_rls_test_model.new_row()
    rls_row.friend = 1

    id_map.add_clean(item_ref, item_row)

    with pytest.raises(AssertionError, match="dtype"):
        id_map.add_clean(item_ref, rls_row)
    with pytest.raises(AssertionError, match="dtype"):
        id_map.add_insert(item_ref, rls_row)
    with pytest.raises(AssertionError, match="dtype"):
        id_map.update(item_ref, rls_row)


def test_add_insert(mod_item_model):
    """测试添加新插入行"""
    Item = mod_item_model
    item_ref = TableReference(Item, "TestServer", 1)
    id_map = core.SessionCore()

    row = Item.new_row()
    row.name = "NewItem"
    row.owner = 2

    # 添加插入
    id_map.add_insert(item_ref, row)

    # 验证分配了ID
    assert row["id"] > 0
    temp_id = row["id"]

    # 验证缓存中存在
    fetched, status = id_map.get(item_ref, temp_id)
    assert fetched is not None
    assert fetched["name"] == "NewItem"
    assert status == RowState.INSERT

    # 验证状态
    dirties = id_map.get_dirty_rows()
    assert item_ref in dirties
    inserts = dirties[item_ref][0]
    assert len(inserts) == 1
    assert int(inserts[0]["id"]) == temp_id

    # 测试添加多行干净
    rows = Item.new_rows(5)
    rows.id = [1, 2, 3, 4, 5]

    id_map.add_clean(item_ref, rows)
    # 验证状态：有数据库态、没写过的正是这 5 行，insert 的那行没有数据库态
    assert list(id_map.get_clean_rows()[item_ref]) == [1, 2, 3, 4, 5]
    assert id_map.db_row(item_ref, temp_id) is None

    # 测试version!=0
    row_v = Item.new_row()
    row_v._version = 1
    with pytest.raises(AssertionError, match="_version"):
        id_map.add_insert(item_ref, row_v)


def test_update_clean_row(mod_item_model):
    """测试更新干净行"""
    Item = mod_item_model
    item_ref = TableReference(Item, "TestServer", 1)
    id_map = core.SessionCore()

    # 初始数据
    row = Item.new_row()
    row.id = 200
    row.name = "Original"
    id_map.add_clean(item_ref, row)

    # 更新数据
    row_update = row.copy()
    row_update.name = "Updated"
    id_map.update(item_ref, row_update)

    # 验证数据已更新
    fetched, status = id_map.get(item_ref, 200)
    assert fetched is not None
    assert fetched["name"] == "Updated"
    assert status == RowState.UPDATE

    # 验证状态流转为 UPDATE
    dirties = id_map.get_dirty_rows()
    assert item_ref in dirties
    updates = dirties[item_ref][1]
    assert len(updates[1]) == 1
    assert updates[1][0]["name"] == "Updated"
    # 只含有更新的字段
    assert set(updates[1][0].keys()) == {"name"}

    # 修改_version 字段报错
    row_update._version += 1
    with pytest.raises(AssertionError, match="_version"):
        id_map.update(item_ref, row_update)


def test_update_inserted_row(mod_item_model):
    """测试更新刚插入的行（状态应保持INSERT）"""
    Item = mod_item_model
    item_ref = TableReference(Item, "TestServer", 1)
    id_map = core.SessionCore()

    # 插入数据
    row = Item.new_row()
    row.name = "Original"
    id_map.add_insert(item_ref, row)
    temp_id = row["id"]

    # 更新插入的数据
    row_update = row.copy()
    row_update.name = "Updated"
    id_map.update(item_ref, row_update)

    # 验证数据更新
    fetched, _status = id_map.get(item_ref, temp_id)
    assert fetched is not None
    assert fetched["name"] == "Updated"

    # 验证状态仍为 INSERT，不应出现在 UPDATE 列表中
    dirties = id_map.get_dirty_rows()
    inserts, (_, update_new) = dirties[item_ref][0], dirties[item_ref][1]
    assert len(inserts) == 1
    assert inserts[0]["name"] == "Updated"
    assert len(update_new) == 0


def test_mark_deleted(mod_item_model):
    """测试标记删除"""
    Item = mod_item_model
    item_ref = TableReference(Item, "TestServer", 1)
    id_map = core.SessionCore()

    row = Item.new_row()
    row.id = 300
    id_map.add_clean(item_ref, row)

    # 标记删除
    id_map.mark_deleted(item_ref, 300)

    # 验证 get 返回 None
    fetched, status = id_map.get(item_ref, 300)
    assert fetched is not None
    assert fetched.id == 300
    assert status is RowState.DELETE

    # 验证无法更新已删除的行
    with pytest.raises(ValueError, match="marked as DELETE"):
        id_map.update(item_ref, row)

    # 验证脏数据列表
    dirties = id_map.get_dirty_rows()
    assert item_ref in dirties
    deletes = dirties[item_ref][2]
    assert "300" in [d["id"] for d in deletes]


def test_row_state_matches_get(mod_item_model):
    """row_state 只查状态字典，结果和 get 返回的状态一致：读到的、insert 的、改过的、删掉的，
    以及不在缓存里的（含本事务 insert 后又删掉、直接从缓存去掉的）"""
    Item = mod_item_model
    item_ref = TableReference(Item, "TestServer", 1)
    id_map = core.SessionCore()
    assert id_map.row_state(item_ref, 1) is None  # 这张表还没有缓存

    clean, edited, gone = Item.new_row(), Item.new_row(), Item.new_row()
    clean.id, edited.id, gone.id = 401, 402, 403
    clean.time, edited.time, gone.time = 1, 2, 3
    id_map.add_clean(item_ref, clean)
    id_map.add_clean(item_ref, edited)
    id_map.add_clean(item_ref, gone)
    edited.qty = 9
    id_map.update(item_ref, edited)
    id_map.mark_deleted(item_ref, 403)
    fresh, dropped = Item.new_row(), Item.new_row()
    fresh.id, dropped.id = 404, 405
    fresh.time, dropped.time = 4, 5
    id_map.add_insert(item_ref, fresh)
    id_map.add_insert(item_ref, dropped)
    id_map.mark_deleted(item_ref, 405)

    for row_id in (401, 402, 403, 404, 405, 999):
        assert id_map.row_state(item_ref, row_id) == id_map.get(item_ref, row_id)[1]
    assert id_map.row_state(item_ref, np.int64(402)) is RowState.UPDATE
    assert id_map.row_state(item_ref, 405) is None


def test_absent_ids_to_check(mod_item_model):
    """按 id 读空（mark_absent_id）的 id，commit 时要确认仍然不存在：读空记录照常登记；本事务
    insert 了的不算（insert 的主键检查就是这一条）；只经 mark_absent 登记的（range 的 id 点查）
    不在这里"""
    Item = mod_item_model
    item_ref = TableReference(Item, "TestServer", 1)
    id_map = core.SessionCore()
    assert id_map.absent_ids_to_check() == {}

    for row_id in (30, 10, 20):
        id_map.mark_absent_id(item_ref, row_id)
    id_map.mark_absent(item_ref, "id", 40)
    assert id_map.observed_absent(item_ref, "id", 10)
    assert id_map.observed_absent(item_ref, "id", 40)

    row = Item.new_row()
    row.id, row.time = 20, 1
    id_map.add_insert(item_ref, row)
    assert id_map.absent_ids_to_check() == {item_ref: [10, 30]}


def test_absent_observation(mod_item_model):
    """读空记录带着那次读空的区间观察（get 靠读空记录返回 None 时补登记它）：同一个值留第一个
    不为 None 的观察；值按 np 标量与 python 值归一；按 id 读空没有观察（由 NX 校验）"""
    Item = mod_item_model
    item_ref = TableReference(Item, "TestServer", 1)
    id_map = core.SessionCore()
    assert id_map.absent_observation(item_ref, "name", "x") is None  # 没有读空记录

    def point_obs(index_name: str, value: object, key: str) -> RangeObservation:
        bounds = (b"[v\x00", b"[v\x00\xff")
        return RangeObservation(index_name, [], bounds, [], (b"", b""), value, key=key)

    first, later = point_obs("name", "x", "first"), point_obs("name", "x", "later")
    id_map.mark_absent(item_ref, "name", "x")  # 先登记的没带观察：之后带观察的补上
    assert id_map.observed_absent(item_ref, "name", "x")
    assert id_map.absent_observation(item_ref, "name", "x") is None
    id_map.mark_absent(item_ref, "name", "x", first)
    id_map.mark_absent(item_ref, "name", "x", later)
    id_map.mark_absent(item_ref, "name", "x")
    assert id_map.absent_observation(item_ref, "name", "x") == first
    assert id_map.absent_observation(item_ref, "name", "y") is None

    obs = point_obs("time", 5, "time")
    id_map.mark_absent(item_ref, "time", np.int64(5), obs)
    assert id_map.absent_observation(item_ref, "time", 5) == obs

    id_map.mark_absent_id(item_ref, 7)
    assert id_map.observed_absent(item_ref, "id", 7)
    assert id_map.absent_observation(item_ref, "id", 7) is None


def test_exceptions(mod_item_model):
    """测试异常情况"""
    Item = mod_item_model
    item_ref = TableReference(Item, "TestServer", 1)
    id_map = core.SessionCore()

    # 获取不存在的 Component
    assert id_map.get(item_ref, 999) == (None, None)

    # 更新不存在的 Component
    row = Item.new_row()
    row.id = 999
    with pytest.raises(ValueError, match="not in cache"):
        id_map.update(item_ref, row)

    # 初始化 Component 缓存后，更新不存在的 ID
    dummy = Item.new_row()
    dummy.id = 1
    id_map.add_clean(item_ref, dummy)

    with pytest.raises(ValueError, match="exists"):
        id_map.add_clean(item_ref, dummy)

    with pytest.raises(ValueError, match="not found in cache"):
        id_map.update(item_ref, row)

    # 删除不存在的 Row
    with pytest.raises(ValueError, match="not found in cache"):
        id_map.mark_deleted(item_ref, row.id)

    # 删除不存在的 Component：一行都没放进来过的表
    class OtherComponent(BaseComponent):
        pass

    other_ref = TableReference(OtherComponent, "TestServer", 1)
    with pytest.raises(ValueError, match="not in cache"):
        id_map.mark_deleted(other_ref, 1)


def test_filter(mod_item_model):
    """测试过滤已删除行"""
    Item = mod_item_model
    item_ref = TableReference(Item, "TestServer", 1)
    id_map = core.SessionCore()

    # 添加干净行
    row1 = Item.new_row()
    row1.id = 1
    row1.name = "Item1"
    row1.level = 10
    id_map.add_clean(item_ref, row1)

    row2 = Item.new_row()
    row2.id = 2
    row2.name = "Item2"
    row2.level = 10
    id_map.add_clean(item_ref, row2)

    row3 = Item.new_row()
    row3.id = 3
    row3.name = "Item3"
    row3.level = 10
    id_map.add_clean(item_ref, row3)

    row4 = Item.new_row()
    row4.id = 4
    row4.name = "Item1"
    row4.level = 20
    id_map.add_clean(item_ref, row4)

    # 标记第二行删除
    id_map.mark_deleted(item_ref, 2)

    # 获取所有符合条件行，过滤已删除的
    rows = id_map.filter(item_ref, level=10, name="Item1")

    assert len(rows) == 1
    assert rows[0]["id"] == 1
    assert rows[0]["name"] == "Item1"


def test_get_absent_unique_fields(mod_item_model):
    """commit 用：对待 INSERT/UPDATE 的行，返回其 unique 列中本事务曾 get 读空的列集合"""
    Item = mod_item_model
    ref = TableReference(Item, "TestServer", 1)
    idmap = core.SessionCore()
    assert idmap.get_absent_unique_fields() == {}

    # 只有 absent 记录、没有缓存行 → 空（不能 KeyError）
    idmap.mark_absent(ref, "name", "nobody")
    assert idmap.get_absent_unique_fields() == {}

    # get(id=100) / get(name="a") 读空后 insert 同值：id/name 命中，time 未观察
    idmap.mark_absent(ref, "id", 100)
    idmap.mark_absent(ref, "name", "a")
    row = Item.new_row(id_=100)
    row.name, row.time = "a", 1
    idmap.add_insert(ref, row)
    # 未观察过的 insert 行不出现
    row2 = Item.new_row(id_=101)
    row2.name, row2.time = "b", 2
    idmap.add_insert(ref, row2)
    # CLEAN 行即使值命中也不出现
    row3 = Item.new_row(id_=102)
    row3.name, row3.time = "c", 3
    idmap.add_clean(ref, row3)
    idmap.mark_absent(ref, "name", "c")
    # UPDATE 行：改成曾观察不存在的 time
    row4 = Item.new_row(id_=103)
    row4.name, row4.time = "d", 4
    idmap.add_clean(ref, row4)
    idmap.mark_absent(ref, "time", 44)
    row4, _ = idmap.get(ref, 103)
    assert row4 is not None
    row4.time = 44
    idmap.update(ref, row4)
    # DELETE 行不出现
    row5 = Item.new_row(id_=104)
    row5.name, row5.time = "e", 5
    idmap.add_clean(ref, row5)
    idmap.mark_absent(ref, "name", "e")
    idmap.mark_deleted(ref, 104)

    assert idmap.get_absent_unique_fields() == {
        ref: {100: {"id", "name"}, 103: {"time"}}
    }

    # np 标量与 python 原生值归一化后能对上
    idmap2 = core.SessionCore()
    idmap2.mark_absent(ref, "time", np.int64(7))
    r = Item.new_row(id_=1)
    r.time = 7
    idmap2.add_insert(ref, r)
    assert idmap2.get_absent_unique_fields() == {ref: {1: {"time"}}}


def test_dirty_rows_mixed_states_and_reverted_update(mod_item_model):
    """混合状态只输出实际写入，改回原值的 UPDATE 不生成空更新，但和只读的行一样要校验版本"""
    ref = TableReference(mod_item_model, "TestServer", 1)
    idmap = core.SessionCore()
    rows = mod_item_model.new_rows(5)
    rows.id = [11, 12, 13, 14, 15]
    rows.name = ["clean", "update", "delete", "revert", "insert"]
    rows.qty = 1
    idmap.add_clean(ref, rows[:4])
    idmap.add_insert(ref, rows[4])
    changed = rows[1].copy()
    changed.qty = 9
    idmap.update(ref, changed)
    reverted = rows[3].copy()
    reverted.qty = 8
    idmap.update(ref, reverted)
    reverted.qty = 1
    idmap.update(ref, reverted)
    idmap.mark_deleted(ref, 13)

    inserts, (old_rows, new_rows), deletes = idmap.get_dirty_rows()[ref]
    assert [r["id"] for r in inserts] == ["15"]
    assert [r["id"] for r in old_rows] == ["12"]
    assert old_rows[0]["qty"] == "1"
    assert new_rows == [{"qty": "9"}]
    assert [r["id"] for r in deletes] == ["13"]
    assert set(idmap.get_clean_rows()[ref]) == {11, 14}


def test_dirty_rows_skip_read_only_tables(mod_item_model):
    """读 A 写 B 的事务：只读过的表不输出，单行缓存和多行全是 CLEAN 的表都一样"""
    Item = mod_item_model
    read_one = TableReference(Item.duplicate("pytest", "read_one"), "TestServer", 1)
    read_many = TableReference(Item.duplicate("pytest", "read_many"), "TestServer", 1)
    written = TableReference(Item, "TestServer", 1)
    idmap = core.SessionCore()

    idmap.add_clean(read_one, read_one.comp_cls.new_row(id_=1))
    rows = read_many.comp_cls.new_rows(2)
    rows.id = [2, 3]
    idmap.add_clean(read_many, rows)
    target = Item.new_row(id_=4)
    idmap.add_clean(written, target)
    changed = target.copy()
    changed.qty = 9
    idmap.update(written, changed)

    dirties = idmap.get_dirty_rows()
    assert dirties[read_one] == ([], ([], []), [])
    assert dirties[read_many] == ([], ([], []), [])
    assert dirties[written][1][1] == [{"qty": "9"}]


def test_dirty_rows_unchanged_nan_is_not_a_change(mod_item_model):
    """没动过的 NaN 不算变更：改回原值不发更新，改别的字段时只写那个字段；
    0.0 改成 -0.0 仍和按值比较一样算没变。不发更新的行提交时照样校验版本"""
    Item = mod_item_model
    ref = TableReference(Item, "TestServer", 1)
    idmap = core.SessionCore()
    rows = Item.new_rows(4)
    rows.id = [1, 2, 3, 4]
    rows.model = [np.nan, np.nan, 0.0, 0.0]
    idmap.add_clean(ref, rows)

    reverted = rows[0].copy()
    reverted.qty = 5
    idmap.update(ref, reverted)
    reverted.qty = rows[0].qty
    idmap.update(ref, reverted)
    changed = rows[1].copy()
    changed.qty = 7
    idmap.update(ref, changed)
    signed_zero = rows[2].copy()
    signed_zero.model = -0.0
    signed_zero.level = 3
    idmap.update(ref, signed_zero)
    only_signed_zero = rows[3].copy()
    only_signed_zero.model = -0.0
    idmap.update(ref, only_signed_zero)

    _, (old_rows, new_rows), _ = idmap.get_dirty_rows()[ref]
    assert [r["id"] for r in old_rows] == ["2", "3"]
    assert new_rows == [{"qty": "7"}, {"level": "3"}]
    assert set(idmap.get_clean_rows()[ref]) == {1, 4}


@pytest.mark.parametrize("preload", [False, True])
def test_add_clean_batch_snapshots_are_independent(mod_item_model, preload):
    """批量原值快照不能与输入、工作缓存或后续加入的批次相互污染。"""
    comp = mod_item_model
    ref = TableReference(comp, "pytest", 1)
    idmap = core.SessionCore()
    if preload:
        first = comp.new_row(id_=99)
        first.qty = 9
        idmap.add_clean(ref, first)
    rows = comp.new_rows(50)
    rows.id = np.arange(1, 51)
    rows.qty = 1
    idmap.add_clean(ref, rows)
    rows.qty = 7
    cached, state = idmap.get(ref, 1)
    assert cached is not None and cached.qty == 1 and state == RowState.CLEAN
    cached.qty = 3
    idmap.update(ref, cached)
    clean = idmap.db_row(ref, 1)
    assert clean is not None and clean.qty == 1
    updated, _ = idmap.get(ref, 1)
    assert updated is not None and updated.qty == 3
    second, _ = idmap.get(ref, 2)
    assert second is not None and second.qty == 1
    second_clean = idmap.db_row(ref, 2)
    assert second_clean is not None and second_clean.qty == 1
    assert idmap.get_clean_rows()[ref][2] == "0"
    assert idmap.get_dirty_rows()[ref][1][1] == [{"qty": "3"}]
    if preload:
        first_clean = idmap.db_row(ref, 99)
        assert first_clean is not None and first_clean.qty == 9
    with pytest.raises(ValueError, match="already exists"):
        idmap.add_clean(ref, rows)


@pytest.mark.parametrize("others", [0, 2])
def test_delete_after_update_sends_db_values(mod_item_model, others):
    """先 update 再删：DELETE 带的是数据库里的原值，不是改后的值。Redis 按这些值 ZREM 索引，
    拿改后的值去删，原值上的索引项就成了孤儿。others 覆盖单行、多行两条分派路径"""
    Item = mod_item_model
    ref = TableReference(Item, "TestServer", 1)
    idmap = core.SessionCore()
    row = Item.new_row(id_=7)
    row.time, row.name, row.owner = 100, "old", 1
    idmap.add_clean(ref, row)
    if others:
        rows = Item.new_rows(others)
        rows.id = np.arange(20, 20 + others)
        idmap.add_clean(ref, rows)
    changed = row.copy()
    changed.time, changed.name, changed.owner = 200, "new", 2
    idmap.update(ref, changed)
    idmap.mark_deleted(ref, 7)

    _, (old_rows, _), deletes = idmap.get_dirty_rows()[ref]
    assert old_rows == []
    assert [(d["id"], d["time"], d["name"], d["owner"]) for d in deletes] == [
        ("7", "100", "old", "1")
    ]


def test_delete_inserted_row_leaves_nothing_to_commit(mod_item_model):
    """本事务 insert 的行又删掉：数据库里从没有过这行，提交时什么都不用发，事务也不算脏
    （当成库里的行按 _version=0 去删，每次提交都判竞态）。删掉后这个 id 可以再 insert"""
    Item = mod_item_model
    ref = TableReference(Item, "TestServer", 1)
    idmap = core.SessionCore()
    idmap.add_clean(ref, Item.new_row(id_=1))
    row = Item.new_row(id_=8)
    row.name = "a"
    idmap.add_insert(ref, row)
    changed = row.copy()
    changed.qty = 5
    idmap.update(ref, changed)
    idmap.mark_deleted(ref, 8)

    assert not idmap.is_dirty
    # range 合并本事务的改动时也当它没插过
    local = idmap.local_index(ref, "name")
    assert local is not None and not local.placed and not local.moved
    assert idmap.get_dirty_rows()[ref] == ([], ([], []), [])
    assert len(idmap.filter(ref, name="a")) == 0

    row.name = "b"
    idmap.add_insert(ref, row)
    inserts, _, deletes = idmap.get_dirty_rows()[ref]
    assert [(r["id"], r["name"]) for r in inserts] == [("8", "b")]
    assert deletes == []


def test_delete_reinserted_db_row_still_deletes_it(mod_item_model):
    """库里的行删掉、同一个 id 又 insert、再删：状态虽是 INSERT，库里那行仍然要删，不能
    当成本事务新插的行直接忘掉"""
    Item = mod_item_model
    ref = TableReference(Item, "TestServer", 1)
    idmap = core.SessionCore()
    row = Item.new_row(id_=9)
    row.name = "db"
    idmap.add_clean(ref, row)
    idmap.mark_deleted(ref, 9)
    again = Item.new_row(id_=9)
    again.name = "again"
    idmap.add_insert(ref, again)
    idmap.mark_deleted(ref, 9)

    inserts, _, deletes = idmap.get_dirty_rows()[ref]
    assert inserts == []
    assert {(d["id"], d["name"]) for d in deletes} == {("9", "db")}


@pytest.mark.parametrize("seed", range(20))
def test_local_index_matches_recomputed(mod_item_model, seed):
    """
    本事务在索引上的改动（local_index）是增量维护的：随机 insert、改索引列、改别的列、删，隔几步
    同步一次，每次的结果都和从头重算的一样——哪些行按当前值放进结果、哪些行库里还在原值上，以及
    它们的排序键。同一行改了又改、删掉的行多了，排好序的两份键列表要跟着增删
    """
    import random

    Item = mod_item_model
    ref = TableReference(Item, "TestServer", 1)
    rng = random.Random(seed)
    idmap = core.SessionCore()
    rows = Item.new_rows(200)
    rows.id = np.arange(1, 201)
    rows.owner = rng.choices(range(8), k=200)
    idmap.add_clean(ref, rows)
    # 独立的模型：库里的原值、本事务眼里的当前值、删掉的库里行
    db = {int(row.id): int(row.owner) for row in rows}
    current = dict(db)
    deleted: set[int] = set()

    def key(owner: int, row_id: int) -> bytes:
        """排序键就是这一行在 owner 索引里的 member"""
        return index_member_(to_sortable_bytes(np.int64(owner)), row_id)

    # owner 在 [3, 5] 里的所有行
    lo = to_sortable_bytes(np.int64(3)) + b"\x00"
    hi = to_sortable_bytes(np.int64(5)) + b"\x00\xff"

    def check() -> None:
        local = idmap.local_index(ref, "owner")
        assert local is not None
        placed = {
            row_id: key(owner, row_id)
            for row_id, owner in current.items()
            if db.get(row_id) != owner
        }
        moved = {row_id: key(db[row_id], row_id) for row_id in deleted} | {
            row_id: key(db[row_id], row_id)
            for row_id, owner in current.items()
            if row_id in db and db[row_id] != owner
        }
        in_range = sorted((k, row_id) for row_id, k in placed.items() if lo <= k <= hi)
        assert local.placed_between(lo, hi) == in_range
        assert local.moved_between(lo, hi) == sum(lo <= k <= hi for k in moved.values())
        assert local.placed == placed and local.moved == moved
        assert local.placed_keys == sorted((k, row_id) for row_id, k in placed.items())
        assert local.moved_keys == sorted(moved.values())

    for _step in range(300):
        op = rng.random()
        if op < 0.3:
            row = Item.new_row()
            row.owner = rng.randrange(8)
            idmap.add_insert(ref, row)
            current[int(row.id)] = int(row.owner)
        elif op < 0.8 and current:
            row_id = rng.choice(sorted(current))
            row, _ = idmap.get(ref, row_id)
            assert row is not None
            if rng.random() < 0.6:
                row.owner = rng.randrange(8)
                current[row_id] = int(row.owner)
            else:
                row.qty = rng.randrange(100)  # 不是索引列
            idmap.update(ref, row)
        elif current:
            row_id = rng.choice(sorted(current))
            idmap.mark_deleted(ref, row_id)
            del current[row_id]
            if row_id in db:
                deleted.add(row_id)
        sync = rng.random()
        if sync < 0.2:
            check()
        elif sync < 0.4:
            idmap.local_index(ref, "owner")  # 只同步、不算排序键（get 就是这样用的）
    check()


# ---- 一个事务里很多行：每行的开销不能随事务里已有的行数增长 ----


def _cost_growth(measure: Callable[[], list[float]], k: int = 200) -> float:
    """
    最后 k 次与最前 k 次操作耗时的中位数之比；每次操作的开销与已有行数无关时约为 1。measure 从头做一遍，返回每次操作的
    耗时。最前面不到 2 µs 的按 2 µs 算：一行只要零点几 µs，碰一个新的内存页就能差出几倍，那不是随行数增长。

    机器忙时后半段可能正好被别的进程拖慢，量三遍取最小的：真随行数增长的话，每一遍都大
    """
    import gc
    import statistics

    growths = []
    for _ in range(3):
        gc.disable()
        try:
            costs = measure()
        finally:
            gc.enable()
        first, last = statistics.median(costs[:k]), statistics.median(costs[-k:])
        growths.append(last / max(first, 2e-6))
    return min(growths)


def _def_big_row():
    """一行很大的组件：同 FutureCalls 的 args（<U1024，numpy 里一行 4 KB 多）"""
    from hetu.data import define_component, property_field

    @define_component(namespace="pytest", force=True)
    class BigRow(BaseComponent):
        owner: np.int64 = property_field(0, index=True)
        blob: str = property_field("", dtype="<U1024")

    return BigRow


def test_insert_cost_flat_in_big_transaction(mod_item_model):
    """
    一个事务里逐行 insert 很多行，每行的开销不能随已插入的行数增长。原来每次 insert 都把本事务
    缓存的行扫一遍（unique 检查的 filter 逐行判是否删除、np.append 复制整个缓存），n 行是平方
    级：3000 行要好几秒，这段是同步计算，worker 的事件循环一直卡着
    """
    import asyncio
    import time
    from types import SimpleNamespace

    from hetu.data.backend import Session, SessionRepository

    Item = mod_item_model
    rows = []
    for i in range(2000):
        row = Item.new_row()
        row.time, row.name = i, f"n{i}"  # 两个 unique 列各不相同
        rows.append(row)

    async def insert_all() -> list[float]:
        # insert 不读写数据库，Session 不需要真的后端
        backend = SimpleNamespace(master=None)
        session = Session(backend, "TestServer", 1)  # type: ignore
        await session.__aenter__()
        repo = SessionRepository(session, Item)
        costs = []
        for row in rows:
            started = time.perf_counter()
            await repo.insert(row)
            costs.append(time.perf_counter() - started)
        return costs

    # 本模块的夹具是模块级的同步用例环境，用 async 用例会让 pytest-asyncio 重建夹具
    assert _cost_growth(lambda: asyncio.run(insert_all())) < 3


def test_add_clean_cost_flat_with_big_rows(mod_item_model):
    """
    逐行读进缓存（get 没命中缓存、读到库里已有的行）很多行时，每行的开销不能随缓存行数增长。
    原来每读一行都 np.isin 判重、np.append 复制整个缓存，行大时（如 FutureCalls）是平方级
    """
    import time

    BigRow = _def_big_row()
    ref = TableReference(BigRow, "TestServer", 1)
    rows = []
    for i in range(2000):
        row = BigRow.new_row()
        row.owner, row.blob = i, "x" * 40
        row._version = 1
        rows.append(row)

    def add_all() -> list[float]:
        idmap = core.SessionCore()
        costs = []
        for row in rows:
            started = time.perf_counter()
            idmap.add_clean(ref, row)
            costs.append(time.perf_counter() - started)
        return costs

    assert _cost_growth(add_all) < 3


def test_merge_own_rows_cost_flat_in_big_transaction(mod_item_model):
    """
    一个事务里反复"range 一次、查不到就 insert"（插进去的行不在查的区间里）：每次 range 前同步本事务在这个索引上的改动，
    只处理新写的那一行，算过的排序键不重算。整个重算的话是平方级
    """
    import time

    Item = mod_item_model
    ref = TableReference(Item, "TestServer", 1)
    rows = []
    for i in range(2000):
        row = Item.new_row()
        row.time, row.name, row.owner = i, f"n{i}", i
        rows.append(row)
    lo = to_sortable_bytes(np.int64(-2)) + b"\x00"
    hi = to_sortable_bytes(np.int64(-1)) + b"\x00\xff"

    def check_then_insert_all() -> list[float]:
        idmap = core.SessionCore()
        idmap.add_insert(ref, rows[0])
        costs = []
        for row in rows[1:]:
            started = time.perf_counter()
            local = idmap.local_index(ref, "owner")
            assert local is not None and local.placed_between(lo, hi) == []
            idmap.add_insert(ref, row)
            costs.append(time.perf_counter() - started)
        return costs

    assert _cost_growth(check_then_insert_all) < 3


def test_cache_consistent_across_growth_and_compaction(mod_item_model):
    """
    缓存行数跨过多次扩容、中间删掉库里的行（标 DELETE）和本事务 insert 的行（从缓存里拿掉）
    之后接着读、接着 insert：get / filter / 脏行都要对得上
    """
    Item = mod_item_model
    ref = TableReference(Item, "TestServer", 1)
    idmap = core.SessionCore()

    def item(row_id, owner, version=1):
        row = Item.new_row(id_=row_id)
        row.owner, row.time, row.name = owner, row_id, f"r{row_id}"
        row._version = version
        return row

    # 先整批读进 5 行，再逐行读 45 行（库里的行，_version=1）
    batch = np.rec.array(np.stack([item(i, i % 3) for i in range(1, 6)]))
    idmap.add_clean(ref, batch)
    for i in range(6, 51):
        idmap.add_clean(ref, item(i, i % 3))
    # 再 insert 50 行（_version=0）
    for i in range(51, 101):
        idmap.add_insert(ref, item(i, i % 3, version=0))

    # 改几行、删几行：删库里的行（标 DELETE）、删本事务 insert 的行（从缓存拿掉）
    for i in (2, 30, 60):
        row, _ = idmap.get(ref, i)
        assert row is not None
        row.qty = 77
        idmap.update(ref, row)
    for i in (3, 31, 61, 99):
        idmap.mark_deleted(ref, i)
    # 拿掉行之后接着读、接着 insert，再跨一次扩容
    for i in range(101, 131):
        idmap.add_clean(ref, item(i, i % 3))
    for i in range(131, 161):
        idmap.add_insert(ref, item(i, i % 3, version=0))

    live = set(range(1, 161)) - {3, 31, 61, 99}
    for i in range(1, 161):
        row, state = idmap.get(ref, i)
        if i in (61, 99):  # 本事务 insert 又删掉的：当它没插过
            assert row is None and state is None
            continue
        assert row is not None and int(row.id) == i
        assert int(row.qty) == (77 if i in (2, 30, 60) else 1)
    assert idmap.get(ref, 3)[1] == RowState.DELETE
    assert idmap.get(ref, 31)[1] == RowState.DELETE

    for owner in range(3):
        got = sorted(int(i) for i in idmap.filter(ref, owner=owner).id)
        assert got == sorted(i for i in live if i % 3 == owner), owner
    # 删掉的库里的行不算
    assert len(idmap.filter(ref, name="r3")) == 0
    assert len(idmap.filter(ref, name="r31")) == 0

    inserts, (old_rows, new_rows), deletes = idmap.get_dirty_rows()[ref]
    assert sorted(int(r["id"]) for r in inserts) == sorted(
        [*(i for i in range(51, 101) if i not in (61, 99)), *range(131, 161)]
    )
    assert sorted(int(r["id"]) for r in old_rows) == [2, 30]
    assert all(r == {"qty": "77"} for r in new_rows)
    assert {int(r["id"]) for r in deletes} == {3, 31}
