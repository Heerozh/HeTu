"""
客户端查询白名单（property_field(client_query=...)，设计稿
docs/superpowers/specs/2026-11-29-client-query-allowlist-design.md）：定义时的默认值与检查，
订阅入口按组件的 client_queries_ 放行 / 拒绝
"""

import json
from collections.abc import AsyncGenerator, Callable
from contextlib import ExitStack
from contextvars import ContextVar
from typing import Any
from unittest.mock import patch

import numpy as np
import pytest
from fixtures.contexts import admin_ctx_, make_ctx, user_ctx_
from fixtures.testdata import create_ref

from hetu.common.snowflake_id import SnowflakeID
from hetu.data import BaseComponent, Permission, define_component, property_field
from hetu.data.backend import Backend, TableReference
from hetu.data.sub import RowSubscription, SubscriptionBroker, SubscriptionHub

SnowflakeID().init(1, 0)

MAX_ID = 2**63 - 1


# ============================ 定义：默认值 ============================


def test_public_component_defaults_to_id_only(new_component_env):
    """公开表只默认开放 id 点查；unique、普通索引都要声明"""

    @define_component(namespace="pytest", force=True, permission=Permission.EVERYBODY)
    class Pub(BaseComponent):
        owner: np.int64 = property_field(0, unique=True)
        zone: np.int32 = property_field(0, index=True)
        score: np.int32 = property_field(0, index=True, client_query="range")

    assert dict(Pub.client_queries_) == {"id": "point", "score": "range"}


def test_owner_component_defaults(new_component_env):
    """OWNER：owner 默认只能查自己，unique 默认点查（owner 本身是 unique 时也是 caller），
    按 owner 分组的复合索引、别的索引都要声明"""

    @define_component(namespace="pytest", force=True, permission=Permission.OWNER)
    class Bag(BaseComponent):
        owner: np.int64 = property_field(0, index=True)
        serial: str = property_field("", dtype="U8", unique=True)
        slot: np.int32 = property_field(0, groupby="owner")
        price: np.int32 = property_field(0, index=True)

    assert dict(Bag.client_queries_) == {
        "id": "point",
        "owner": "caller",
        "serial": "point",
    }

    @define_component(namespace="pytest", force=True, permission=Permission.OWNER)
    class Wallet(BaseComponent):
        owner: np.int64 = property_field(0, unique=True)

    assert dict(Wallet.client_queries_) == {"id": "point", "owner": "caller"}


def test_eq_rls_component_defaults(new_component_env):
    """判定为相等的 RLS：判定列与 unique 默认点查（不是 caller），别的索引要声明"""

    @define_component(
        namespace="pytest",
        force=True,
        permission=Permission.RLS,
        rls_compare=("eq", "team", "team"),
    )
    class Member(BaseComponent):
        team: np.int32 = property_field(0, index=True)
        name: str = property_field("", dtype="U8", unique=True)
        level: np.int32 = property_field(0, index=True)

    assert dict(Member.client_queries_) == {
        "id": "point",
        "team": "point",
        "name": "point",
    }


def test_non_eq_rls_component_defaults_to_id_only(new_component_env):
    """判定不是相等的 RLS：看得见的行分布在很多个判定值上，只默认开放 id，声明照常生效"""

    @define_component(
        namespace="pytest",
        force=True,
        permission=Permission.RLS,
        rls_compare=("le", "min_level", "level"),
    )
    class Quest(BaseComponent):
        min_level: np.int32 = property_field(0, index=True)
        code: str = property_field("", dtype="U8", unique=True)
        reward: np.int32 = property_field(0, index=True, client_query="range")

    assert dict(Quest.client_queries_) == {"id": "point", "reward": "range"}


def test_hidden_indexes_are_not_opened_by_default(new_component_env):
    """hidden 的判定列、hidden 的 unique、分组列 hidden 的组内唯一索引都不默认开放"""

    @define_component(namespace="pytest", force=True, permission=Permission.OWNER)
    class Secret(BaseComponent):
        owner: np.int64 = property_field(0, index=True, hidden=True)
        serial: str = property_field("", dtype="U8", unique=True, hidden=True)
        slot: np.int32 = property_field(0, unique=True, groupby="owner")

    assert dict(Secret.client_queries_) == {"id": "point"}


def test_declaration_overrides_default(new_component_env):
    """声明覆盖默认值：OWNER 的 owner 开 range、unique 改成只能查自己"""

    @define_component(namespace="pytest", force=True, permission=Permission.OWNER)
    class Bag(BaseComponent):
        owner: np.int64 = property_field(0, index=True, client_query="range")
        ticket: np.int64 = property_field(0, unique=True, client_query="caller")

    assert dict(Bag.client_queries_) == {
        "id": "point",
        "owner": "range",
        "ticket": "caller",
    }


def test_admin_component_accepts_declarations(new_component_env):
    """不按组件权限限制声明：ADMIN 表上的声明不起作用（只有 admin 能读）但不报错"""

    @define_component(namespace="pytest", force=True, permission=Permission.ADMIN)
    class Audit(BaseComponent):
        at: np.int64 = property_field(0, index=True, client_query="range")

    assert dict(Audit.client_queries_) == {"id": "point", "at": "range"}


# ============================ 定义：检查 ============================


def _define_bad_value(value: Any):
    @define_component(namespace="pytest", force=True)
    class Bad(BaseComponent):
        v: np.int64 = property_field(0, index=True, client_query=value)


def _define_not_indexed():
    @define_component(namespace="pytest", force=True)
    class Bad(BaseComponent):
        v: np.int64 = property_field(0, client_query="point")


def _define_hidden():
    @define_component(namespace="pytest", force=True)
    class Bad(BaseComponent):
        v: np.int64 = property_field(0, index=True, hidden=True, client_query="point")


def _define_hidden_group_column():
    @define_component(namespace="pytest", force=True)
    class Bad(BaseComponent):
        zone: np.int32 = property_field(0, hidden=True)
        level: np.int32 = property_field(0, groupby="zone", client_query="range")


def _define_caller_on_str():
    @define_component(namespace="pytest", force=True)
    class Bad(BaseComponent):
        name: str = property_field("", dtype="U8", index=True, client_query="caller")


def _define_caller_on_float():
    @define_component(namespace="pytest", force=True)
    class Bad(BaseComponent):
        score: np.float64 = property_field(0.0, index=True, client_query="caller")


@pytest.mark.parametrize(
    "define",
    [
        lambda: _define_bad_value("all"),
        lambda: _define_bad_value(True),
        _define_not_indexed,
        _define_hidden,
        _define_hidden_group_column,
        _define_caller_on_str,
        _define_caller_on_float,
    ],
)
def test_bad_client_query_rejected_at_define(new_component_env, define):
    """值不合法、字段没索引（不顺带建）、hidden（含分组列）、caller 用在非整数字段：定义时报错"""
    with pytest.raises(ValueError, match="client_query"):
        define()


def _level_comp(**kwargs: Any) -> type[BaseComponent]:
    @define_component(namespace="pytest", force=True)
    class Comp(BaseComponent):
        level: np.int32 = property_field(0, index=True, **kwargs)

    return Comp


def test_client_query_not_in_schema(new_component_env):
    """client_query 不进 schema：声明与否 json_（schema 版本）一样，改它不用 hetu upgrade"""
    declared = _level_comp(client_query="range").json_
    assert _level_comp().json_ == declared
    assert "client_query" not in json.dumps(json.loads(declared))


def test_duplicate_keeps_declarations_load_json_does_not(new_component_env):
    """副本从主组件拷 client_queries_；按 schema 重建的组件类只有 id 能点查。按 schema 重建的
    Property 上 client_query 恒为 None，要以 client_queries_ 为准"""

    @define_component(namespace="pytest", force=True, permission=Permission.OWNER)
    class Bag(BaseComponent):
        owner: np.int64 = property_field(0, index=True)
        price: np.int32 = property_field(0, index=True, client_query="range")

    expected = {"id": "point", "owner": "caller", "price": "range"}
    assert dict(Bag.client_queries_) == expected
    assert dict(Bag.duplicate("pytest", "copy").client_queries_) == expected
    assert dict(BaseComponent.load_json(Bag.json_).client_queries_) == {"id": "point"}
    assert all(prop.client_query is None for _name, prop in Bag.properties_)


# ============================ 订阅入口 ============================


@pytest.fixture
async def broker(mod_auto_backend) -> AsyncGenerator[SubscriptionBroker]:
    """本用例独享 hub 的订阅管理器（手动模式）"""
    RowSubscription._RowSubscription__cache = ContextVar("user_row_cache")  # type: ignore
    backend = mod_auto_backend("main")
    broker = SubscriptionBroker(backend, hub=SubscriptionHub(backend, autostart=False))
    yield broker
    await broker.close()
    await broker._hub.close()


async def _insert(backend: Backend, comp, *rows: dict[str, Any]) -> list[int]:
    ids = []
    async with backend.session("pytest", 1) as session:
        repo = session.using(comp)
        for fields in rows:
            row = comp.new_row()
            for name, value in fields.items():
                setattr(row, name, value)
            await repo.insert(row)
            ids.append(int(row.id))
    await backend.wait_for_synced()
    return ids


def _read_counter(stack: ExitStack, backend: Backend) -> Callable[[], int]:
    """各 servant 上订阅用的读（range / get / get_many）的总次数"""
    spies = [
        stack.enter_context(patch.object(servant, meth, wraps=getattr(servant, meth)))
        for servant in backend._servants  # type: ignore[reportPrivateUsage]
        for meth in ("range", "get", "get_many")
    ]
    return lambda: sum(spy.call_count for spy in spies)


def _rejected(caplog, comp_index: str) -> bool:
    """服务端打了这个索引的白名单告警"""
    return any(
        comp_index in rec.getMessage() and "client_query" in rec.getMessage()
        for rec in caplog.records
    )


@pytest.fixture
async def room(new_component_env, broker) -> tuple[TableReference, list[int]]:
    """公开表：code 点查、score 区间、owner 只能查自己、level / weight 点查、zone 不开放"""

    @define_component(
        namespace="pytest", permission=Permission.EVERYBODY, table_sub=True
    )
    class Room(BaseComponent):
        code: str = property_field("", dtype="U8", unique=True, client_query="point")
        score: np.int32 = property_field(0, index=True, client_query="range")
        owner: np.int64 = property_field(0, index=True, client_query="caller")
        level: np.int32 = property_field(0, index=True, client_query="point")
        weight: np.float32 = property_field(0.0, index=True, client_query="point")
        zone: np.int32 = property_field(0, index=True)

    backend = broker._backend
    ref = create_ref(Room, backend)
    ids = await _insert(
        backend,
        Room,
        {"code": "A1", "score": 10, "owner": 10, "level": 1, "zone": 1},
        {"code": "B2", "score": 20, "owner": 11, "level": 2, "zone": 1},
    )
    return ref, ids


async def test_undeclared_index_rejected_without_reading(broker, room, caplog):
    """没开放的索引：get / 点查 / 区间都回 None，不登记、不订频道、不读库，服务端打警告并写明
    该声明什么。匿名连接也一样"""
    ref, _ids = room
    backend = broker._backend
    with ExitStack() as stack:
        reads = _read_counter(stack, backend)
        for ctx in (user_ctx_(10), make_ctx(caller=0)):
            assert await broker.subscribe_get(ref, ctx, "zone", 1) == (None, None)
            assert await broker.subscribe_range(ref, ctx, "zone", 1) == (None, [])
            assert await broker.subscribe_range(ref, ctx, "zone", 0, 9) == (None, [])
        assert reads() == 0
    assert broker.count() == (0, 0, 0) and not broker._subs
    assert not broker._hub.mq.subscribed_channels
    assert _rejected(caplog, "Room.zone")
    assert 'client_query="point"' in caplog.text
    assert 'client_query="range"' in caplog.text


async def test_point_index(broker, room, caplog):
    """client_query="point"：get、省略 right / left == right 的 range 放行，区间、( 开头的开区间拒绝。get 一律
    算点查：( 开头按字面比较，整数列上的小数、浮点列上的 NaN 照常放行（查不到行）"""
    ref, ids = room
    ctx = user_ctx_(10)
    sub_id, row = await broker.subscribe_get(ref, ctx, "code", "A1")
    assert sub_id and row and row["id"] == ids[0]
    sub_id, rows = await broker.subscribe_range(ref, ctx, "code", "B2")
    assert sub_id and [r["id"] for r in rows] == [ids[1]]
    sub_id, rows = await broker.subscribe_range(ref, ctx, "code", "B2", "B2")
    assert sub_id and [r["id"] for r in rows] == [ids[1]]

    caplog.clear()
    assert await broker.subscribe_get(ref, ctx, "code", "(A1") == (None, None)
    assert await broker.subscribe_get(ref, ctx, "level", 1.5) == (None, None)
    assert await broker.subscribe_get(ref, ctx, "weight", float("nan")) == (None, None)
    assert not _rejected(caplog, "Room.")

    for args in (("code", "A", "Z"), ("code", "(A1", "(A1"), ("level", 1.5)):
        caplog.clear()
        assert await broker.subscribe_range(ref, ctx, *args) == (None, [])
        assert _rejected(caplog, f"Room.{args[0]}")


async def test_range_index(broker, room):
    """client_query="range"：点查、区间都放行"""
    ref, ids = room
    ctx = user_ctx_(10)
    sub_id, rows = await broker.subscribe_range(ref, ctx, "score", 0, 100)
    assert sub_id and sorted(r["id"] for r in rows) == sorted(ids)
    sub_id, row = await broker.subscribe_get(ref, ctx, "score", 20)
    assert sub_id and row and row["id"] == ids[1]


async def test_caller_index(broker, room, caplog):
    """client_query="caller"：只放行值精确等于 ctx.caller 的点查；别人的值、区间、小数、匿名连接都拒绝"""
    ref, ids = room
    ctx = user_ctx_(10)
    sub_id, row = await broker.subscribe_get(ref, ctx, "owner", 10)
    assert sub_id and row and row["id"] == ids[0]
    sub_id, rows = await broker.subscribe_range(ref, ctx, "owner", 10)
    assert sub_id and [r["id"] for r in rows] == [ids[0]]

    assert await broker.subscribe_get(ref, ctx, "owner", 11) == (None, None)
    assert await broker.subscribe_get(ref, ctx, "owner", 10.5) == (None, None)
    assert await broker.subscribe_range(ref, ctx, "owner", 10, 11) == (None, [])
    anon = make_ctx(caller=0)
    assert await broker.subscribe_get(ref, anon, "owner", 0) == (None, None)
    assert await broker.subscribe_range(ref, anon, "owner", 0) == (None, [])
    assert _rejected(caplog, "Room.owner")


async def test_out_of_range_int_bound_is_not_a_point_query(broker, room, caplog):
    """整数索引上超出 dtype 范围的值：range 里不算点查（"point" 索引拒绝），get 照常按点查放行"""
    ref, _ids = room
    ctx = user_ctx_(10)
    assert await broker.subscribe_range(ref, ctx, "level", 2**40) == (None, [])
    assert _rejected(caplog, "Room.level")
    caplog.clear()
    assert await broker.subscribe_get(ref, ctx, "level", 2**40) == (None, None)
    assert not _rejected(caplog, "Room.level")


async def test_caller_on_composite_index_checks_only_the_field(
    broker, new_component_env, caplog
):
    """复合索引上的 "caller" 只管本字段：本字段要等于 caller，分组值不检查"""

    @define_component(namespace="pytest", permission=Permission.EVERYBODY)
    class Seat(BaseComponent):
        zone: np.int32 = property_field(0)
        owner: np.int64 = property_field(0, groupby="zone", client_query="caller")

    backend = broker._backend
    ref = create_ref(Seat, backend)
    (mine,) = await _insert(backend, Seat, {"zone": 1, "owner": 10})
    ctx = user_ctx_(10)
    sub_id, rows = await broker.subscribe_range(
        ref, ctx, "owner", 10, group={"zone": 1}
    )
    assert sub_id and [r["id"] for r in rows] == [mine]
    sub_id, rows = await broker.subscribe_range(
        ref, ctx, "owner", 10, group={"zone": 99}
    )
    assert sub_id and rows == []
    assert not _rejected(caplog, "Seat.owner")
    assert await broker.subscribe_range(ref, ctx, "owner", 11, group={"zone": 1}) == (
        None,
        [],
    )
    assert _rejected(caplog, "Seat.owner")


async def test_id_point_only(broker, room, caplog):
    """id：点查放行，区间拒绝（提示按时间戳字段查）；按 id 带分组值照旧是非法参数"""
    ref, ids = room
    ctx = make_ctx(caller=0)
    sub_id, row = await broker.subscribe_get(ref, ctx, "id", ids[0])
    assert sub_id and row and row["id"] == ids[0]
    sub_id, rows = await broker.subscribe_range(ref, ctx, "id", ids[1])
    assert sub_id and [r["id"] for r in rows] == [ids[1]]
    assert await broker.subscribe_range(ref, ctx, "id", 0, MAX_ID) == (None, [])
    assert _rejected(caplog, "Room.id")
    with pytest.raises(ValueError):
        await broker.subscribe_get(ref, ctx, "id", ids[0], group={"zone": 1})


async def test_admin_unrestricted(broker, room):
    """admin 连接不受白名单限制"""
    ref, ids = room
    ctx = admin_ctx_()
    sub_id, rows = await broker.subscribe_range(ref, ctx, "zone", 0, 9)
    assert sub_id and sorted(r["id"] for r in rows) == sorted(ids)
    sub_id, rows = await broker.subscribe_range(ref, ctx, "id", 0, MAX_ID)
    assert sub_id and len(rows) == 2


async def test_table_subscription_unaffected(broker, room):
    """整表订阅不看白名单（table_sub 本来就要显式声明）"""
    ref, _ids = room
    sub_id, rows = await broker.subscribe_table(ref, user_ctx_(10))
    assert sub_id and len(rows) == 2


async def test_caller_query_cannot_join_others_shared_subscription(broker, room):
    """判断在登记之前、按各自的 ctx：别人订了 owner == 10，caller 11 加不进这个共享订阅"""
    ref, ids = room
    other = SubscriptionBroker(broker._backend, hub=broker._hub)
    try:
        sub_id, rows = await broker.subscribe_range(ref, user_ctx_(10), "owner", 10)
        assert sub_id and [r["id"] for r in rows] == [ids[0]]
        assert await other.subscribe_range(ref, user_ctx_(11), "owner", 10) == (
            None,
            [],
        )
        assert other.count() == (0, 0, 0)
    finally:
        await other.close()


async def test_duplicate_component_uses_copied_declarations(broker, room):
    """客户端能按名字订副本组件（"Room:copy"）：按副本的 client_queries_ 判断，和主组件一样"""
    ref, _ids = room
    copy = ref.comp_cls.duplicate("pytest", "copy")
    copy_ref = create_ref(copy, broker._backend)
    ctx = user_ctx_(10)
    assert await broker.subscribe_range(copy_ref, ctx, "zone", 0, 9) == (None, [])
    sub_id, rows = await broker.subscribe_range(copy_ref, ctx, "score", 0, 99)
    assert sub_id and rows == []


@pytest.fixture
async def bag(new_component_env, broker) -> tuple[TableReference, list[int]]:
    """OWNER 表：owner 默认只能查自己、serial（unique）默认点查、slot 按 owner 分组开放区间、
    price 不开放。owner 10、11 各一行"""

    @define_component(namespace="pytest", permission=Permission.OWNER)
    class Bag(BaseComponent):
        owner: np.int64 = property_field(0, index=True)
        serial: str = property_field("", dtype="U8", unique=True)
        slot: np.int32 = property_field(0, groupby="owner", client_query="range")
        price: np.int32 = property_field(0, index=True)

    backend = broker._backend
    ref = create_ref(Bag, backend)
    ids = await _insert(
        backend,
        Bag,
        {"owner": 10, "serial": "S10", "slot": 1, "price": 5},
        {"owner": 11, "serial": "S11", "slot": 1, "price": 5},
    )
    return ref, ids


async def test_owner_component(broker, bag, caplog):
    """OWNER 表：查自己的 owner 放行、别人的当场拒绝（不读库）、owner 区间拒绝；unique 点查放行，
    看不见的由 RLS 筛掉（不打白名单告警）；按 owner 分组的复合索引声明后放行，别人的组筛成空；
    没开放的 price 拒绝"""
    ref, (mine, _theirs) = bag
    ctx = user_ctx_(10)
    sub_id, row = await broker.subscribe_get(ref, ctx, "owner", 10)
    assert sub_id and row and row["id"] == mine
    sub_id, rows = await broker.subscribe_range(ref, ctx, "owner", 10, force=False)
    assert sub_id and [r["id"] for r in rows] == [mine]

    with ExitStack() as stack:
        reads = _read_counter(stack, broker._backend)
        assert await broker.subscribe_get(ref, ctx, "owner", 11) == (None, None)
        assert await broker.subscribe_range(ref, ctx, "owner", 0, 99) == (None, [])
        assert reads() == 0
    assert _rejected(caplog, "Bag.owner")

    caplog.clear()
    sub_id, row = await broker.subscribe_get(ref, ctx, "serial", "S10")
    assert sub_id and row and row["id"] == mine
    assert await broker.subscribe_get(ref, ctx, "serial", "S11") == (None, None)
    sub_id, rows = await broker.subscribe_range(
        ref, ctx, "slot", 0, 9, group={"owner": 10}
    )
    assert sub_id and [r["id"] for r in rows] == [mine]
    sub_id, rows = await broker.subscribe_range(
        ref, ctx, "slot", 0, 9, group={"owner": 11}
    )
    assert sub_id and rows == []
    assert not _rejected(caplog, "Bag.")

    assert await broker.subscribe_range(ref, ctx, "price", 0, 9) == (None, [])
    assert _rejected(caplog, "Bag.price")


async def test_eq_rls_component(broker, new_component_env, caplog):
    """判定为相等的 RLS：判定列点查放行（别的值由 RLS 筛成空），判定列区间、别的索引拒绝，
    unique 点查放行"""

    @define_component(
        namespace="pytest",
        permission=Permission.RLS,
        rls_compare=("eq", "team", "team"),
    )
    class Member(BaseComponent):
        team: np.int32 = property_field(0, index=True)
        name: str = property_field("", dtype="U8", unique=True)
        level: np.int32 = property_field(0, index=True)

    backend = broker._backend
    ref = create_ref(Member, backend)
    mine, theirs = await _insert(
        backend,
        Member,
        {"team": 1, "name": "a", "level": 1},
        {"team": 2, "name": "b", "level": 1},
    )
    ctx = make_ctx(caller=10)
    ctx.user_data["team"] = 1
    sub_id, rows = await broker.subscribe_range(ref, ctx, "team", 1)
    assert sub_id and [r["id"] for r in rows] == [mine]
    sub_id, rows = await broker.subscribe_range(ref, ctx, "team", 2)
    assert sub_id and rows == []
    assert await broker.subscribe_get(ref, ctx, "name", "b") == (None, None)
    assert not _rejected(caplog, "Member.")

    assert await broker.subscribe_range(ref, ctx, "team", 0, 9) == (None, [])
    assert await broker.subscribe_range(ref, ctx, "level", 1) == (None, [])
    assert _rejected(caplog, "Member.team") and _rejected(caplog, "Member.level")
    assert theirs


async def test_non_eq_rls_component(broker, new_component_env, caplog):
    """判定不是相等的 RLS：只默认开放 id，判定列、unique 都要声明；声明了的照现有规则先查后筛"""

    @define_component(
        namespace="pytest",
        permission=Permission.RLS,
        rls_compare=("le", "min_level", "level"),
    )
    class Quest(BaseComponent):
        min_level: np.int32 = property_field(0, index=True)
        code: str = property_field("", dtype="U8", unique=True)
        reward: np.int32 = property_field(0, index=True, client_query="range")

    backend = broker._backend
    ref = create_ref(Quest, backend)
    easy, _hard = await _insert(
        backend,
        Quest,
        {"min_level": 10, "code": "Q1", "reward": 5},
        {"min_level": 40, "code": "Q2", "reward": 6},
    )
    ctx = make_ctx(caller=10)
    ctx.user_data["level"] = 30
    assert await broker.subscribe_range(ref, ctx, "min_level", 10) == (None, [])
    assert await broker.subscribe_get(ref, ctx, "code", "Q1") == (None, None)
    assert _rejected(caplog, "Quest.min_level") and _rejected(caplog, "Quest.code")
    sub_id, rows = await broker.subscribe_range(ref, ctx, "reward", 0, 100)
    assert sub_id and [r["id"] for r in rows] == [easy]
