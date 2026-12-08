"""订阅：本地数据与事件、共享核心与计数、退订的时机、迟到的回复、本地校验。"""

import asyncio
from datetime import datetime
from decimal import Decimal

import pytest
from fakes import RecordingObserver, make_client, settle
from hetu_client import ConnectionClosed, SubscribeFailed
from hetu_client.subscription import copy_group, range_key

ROW_SUB = "Item.id[5:None:1][:1]"
RANGE_SUB = "Item.owner[1:1:1][:10]"


def row(id_, **kw):
    return {"id": id_, **kw}


async def watch_row(client, t, sent_before, reply, *args):
    task = asyncio.create_task(client.watch_row(*args))
    await t.wait_sent(sent_before + 1)
    t.push(reply)
    return await task


async def test_row_subscription_data_and_events():
    obs = RecordingObserver()
    client, t = make_client(obs)
    sub = await watch_row(
        client, t, 0, ["sub", ROW_SUB, row(5, v=1)], "Item", "owner", 1
    )
    assert t.messages()[0] == ["sub", "Item", "get", "owner", 1]
    assert (sub.sub_id, sub.row_id, sub.data) == (ROW_SUB, 5, row(5, v=1))
    seen = []
    sub.on_update(lambda h: seen.append(("update", h.data["v"])))
    sub.on_delete(lambda h: seen.append(("delete", h.data["v"])))
    t.push(["updt", ROW_SUB, {5: row(5, v=2)}])
    t.push(["updt", ROW_SUB, {5: None}])
    await settle()
    assert seen == [("update", 2), ("delete", 2)]  # 删除回调里还能读到删除前的值
    assert sub.data is None
    assert ("pushed", "Item", ROW_SUB, 1) in obs.events


async def test_watch_row_without_match_returns_none():
    client, t = make_client()
    assert (
        await watch_row(client, t, 0, ["sub", None, None], "Item", "owner", 9) is None
    )


async def test_range_subscription_rows_and_events():
    client, t = make_client()
    task = asyncio.create_task(client.watch_range("Item", "owner", 1, 1, 10))
    assert (await t.wait_sent(1))[0] == [
        "sub", "Item", "range", "owner", 1, 1, 10, False, True,
    ]  # fmt: skip
    t.push(["sub", RANGE_SUB, [row(1, v=1), row(2, v=2)]])
    sub = await task
    assert sub is not None
    assert set(sub.rows) == {1, 2}
    seen = []
    sub.on_insert(lambda h, rid, r: seen.append(("insert", rid)))
    sub.on_update(lambda h, rid, r: seen.append(("update", rid)))
    sub.on_delete(lambda h, rid: seen.append(("delete", rid, rid in h.rows)))
    t.push(["updt", RANGE_SUB, {3: row(3), 1: row(1, v=9), 2: None, 99: None}])
    await settle()
    assert seen == [("insert", 3), ("update", 1), ("delete", 2, True)]
    assert set(sub.rows) == {1, 3}


async def test_range_without_force_and_empty_returns_none():
    client, t = make_client()
    task = asyncio.create_task(
        client.watch_range("Item", "owner", 1, 1, 10, force=False)
    )
    await t.wait_sent(1)
    t.push(["sub", None, []])
    assert await task is None


async def test_same_query_shares_one_core_and_unsubscribes_with_the_last_handle():
    client, t = make_client()
    a = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5)], "Item", "id", 5)
    b = await client.watch_row("Item", "id", 5)  # 不再发 sub
    assert b is not None
    assert len(t.sent) == 1 and a is not b and b.data is a.data
    a.dispose()
    await settle()
    assert len(t.sent) == 1  # 还有 b
    t.push(["updt", ROW_SUB, {5: row(5, v=3)}])
    await settle()
    assert b.data == row(5, v=3)
    b.dispose()
    assert (await t.wait_sent(2))[1] == ["unsub", ROW_SUB]


async def test_watch_by_other_index_merges_into_the_existing_core_by_reply_sub_id():
    client, t = make_client()
    by_id = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5)], "Item", "id", 5)
    by_owner = await watch_row(
        client, t, 1, ["sub", ROW_SUB, row(5)], "Item", "owner", 1
    )
    assert by_owner.sub_id == by_id.sub_id
    by_id.dispose()
    await settle()
    assert len(t.sent) == 2  # 同一个服务端订阅还有句柄
    # 之后再按 owner 订：别名直接命中，不再发 sub
    again = await client.watch_row("Item", "owner", 1)
    assert again is not None
    assert len(t.sent) == 2
    by_owner.dispose()
    again.dispose()
    assert (await t.wait_sent(3))[2] == ["unsub", ROW_SUB]


async def test_unsub_waits_while_a_sub_is_in_flight():
    client, t = make_client()
    a = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5)], "Item", "id", 5)
    pending = asyncio.create_task(client.watch_range("Item", "owner", 1, 1, 10))
    await t.wait_sent(2)
    a.dispose()
    await settle()
    assert len(t.sent) == 2  # 有 sub 在途：退订挂起
    t.push(["sub", RANGE_SUB, []])
    await pending
    assert (await t.wait_sent(3))[2] == ["unsub", ROW_SUB]


async def test_parked_unsub_is_dropped_when_the_sub_id_is_registered_again():
    client, t = make_client()
    a = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5)], "Item", "id", 5)
    pending = asyncio.create_task(client.watch_row("Item", "owner", 1))
    await t.wait_sent(2)
    a.dispose()  # 在途的 sub 会落到同一行上
    await settle()
    t.push(["sub", ROW_SUB, row(5)])
    b = await pending
    assert b is not None
    await settle()
    assert len(t.sent) == 2  # 退订作废
    t.push(["updt", ROW_SUB, {5: row(5, v=7)}])
    await settle()
    assert b.data == row(5, v=7)


async def test_late_sub_reply_is_unsubscribed():
    obs = RecordingObserver()
    client, t = make_client(obs)
    with pytest.raises(TimeoutError):
        await client.watch_row("Item", "id", 5, timeout=0.05)
    t.push(["sub", ROW_SUB, row(5)])
    assert (await t.wait_sent(2))[1] == ["unsub", ROW_SUB]
    assert ("replied", "sub", "Item", "late") in obs.events


async def test_wait_for_returns_when_predicate_holds():
    client, t = make_client()
    sub = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5, v=1)], "Item", "id", 5)
    waiting = asyncio.create_task(sub.wait_for(lambda r: r is not None and r["v"] >= 3))
    t.push(["updt", ROW_SUB, {5: row(5, v=2)}])
    await settle()
    assert not waiting.done()
    t.push(["updt", ROW_SUB, {5: row(5, v=3)}])
    await asyncio.wait_for(waiting, 1)
    with pytest.raises(TimeoutError):
        await sub.wait_for(lambda r: False, timeout=0.05)


async def test_wait_for_raises_when_connection_closes():
    client, t = make_client()
    sub = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5)], "Item", "id", 5)
    waiting = asyncio.create_task(sub.wait_for(lambda r: False))
    await settle()
    t.server_close(1001)
    with pytest.raises(ConnectionClosed):
        await asyncio.wait_for(waiting, 1)
    assert sub.closed and sub.data == row(5)  # 留着最后的数据


async def test_callback_errors_do_not_affect_other_handles():
    client, t = make_client()
    a = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5)], "Item", "id", 5)
    b = await client.watch_row("Item", "id", 5)
    assert b is not None
    seen = []
    a.on_update(lambda h: 1 / 0)
    b.on_update(lambda h: seen.append(h.data["v"] if h.data else None))
    t.push(["updt", ROW_SUB, {5: row(5, v=1)}])
    t.push(["updt", ROW_SUB, {5: row(5, v=2)}])
    await settle()
    assert seen == [1, 2]


@pytest.mark.parametrize("limit", [0, -1, True, 1.5, "10"])
async def test_bad_limit_raises_before_sending(limit):
    client, t = make_client()
    with pytest.raises((TypeError, ValueError)):
        await client.watch_range("Item", "owner", 1, 1, limit)
    assert t.sent == []


# 同 C# CompositeIndexGroupTest 的 InvalidGroups（C# 的 char、枚举 Python 没有对应的）
BAD_GROUPS = [
    {1: "a"},  # 键不是 str
    {"": 1},  # 空键
    {"zone=n:1": 1},  # 键含 =
    {"k": None},  # 服务端按非法封包以 4002 断开
    {"k": 1.5},
    {"k": 0.5},
    {"k": float("nan")},
    {"k": float("inf")},
    {"k": float("-inf")},
    {"k": 1e20},  # 下面几个放不进 64 位整数
    {"k": 2.0**64},
    {"k": -9.3e18},
    {"k": 2**64},
    {"k": -(2**63) - 1},
    {"k": Decimal(3)},
    {"k": [1]},
    {"k": {"x": 1}},
    {"k": datetime(2026, 1, 1)},
]


@pytest.mark.parametrize("api", ["row", "range"])
@pytest.mark.parametrize("group", BAD_GROUPS)
async def test_bad_group_raises_before_sending(api, group):
    client, t = make_client()
    with pytest.raises((TypeError, ValueError)):
        if api == "row":
            await client.watch_row("Item", "zone", 1, group=group)
        else:
            await client.watch_range("Item", "score", 0, 9, 10, group=group)
    assert t.sent == []


async def test_group_is_copied_and_sent_last():
    client, t = make_client()
    group = {"zone": 2, "kind": "a"}
    task = asyncio.create_task(
        client.watch_range("Item", "score", 0, 9, 10, group=group)
    )
    msg = (await t.wait_sent(1))[0]
    group["zone"] = 3
    assert msg[-1] == {"kind": "a", "zone": 2}
    t.push(["sub", "Item.score[0:9:1][:10]{kind='a',zone=2}", []])
    assert await task is not None


async def test_debug_sub_fail_raises():
    client, t = make_client()
    task = asyncio.create_task(client.watch_table("Item"))
    await t.wait_sent(1)
    t.push(
        ["sub", "fail", [{"id": 0, "info": "DEBUG MODE: server rejected the request."}]]
    )
    with pytest.raises(SubscribeFailed):
        await task


async def test_close_drops_parked_unsubs_and_keeps_data():
    client, t = make_client()
    a = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5)], "Item", "id", 5)
    asyncio.create_task(client.watch_range("Item", "owner", 1, 1, 10))
    await t.wait_sent(2)
    a.dispose()
    t.server_close(1006)
    await client.wait_closed()
    await settle()
    assert len(t.sent) == 2


# ---- 对照 C# SubscriptionHandleTest 补的 ----


async def test_disposed_handle_stops_only_its_own_events():
    client, t = make_client()
    a = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5, v=1)], "Item", "id", 5)
    b = await client.watch_row("Item", "id", 5)
    assert b is not None
    seen = []
    a.on_update(lambda h: seen.append("a"))
    b.on_update(lambda h: seen.append("b"))
    a.dispose()
    a.dispose()  # 重复放掉什么也不做
    assert a.closed and not b.closed
    t.push(["updt", ROW_SUB, {5: row(5, v=2)}])
    await settle()
    assert seen == ["b"]
    b.dispose()
    b.dispose()
    await t.wait_sent(2)
    await settle()
    assert [m[0] for m in t.messages()] == ["sub", "unsub"]


@pytest.mark.parametrize("kind", ["range", "table"])
async def test_one_index_handle_disposed_the_other_keeps_updating(kind):
    client, t = make_client()
    sub_id = RANGE_SUB if kind == "range" else "Item"

    async def watch():
        if kind == "range":
            return await client.watch_range("Item", "owner", 1, 1, 10)
        return await client.watch_table("Item")

    task = asyncio.create_task(watch())
    await t.wait_sent(1)
    t.push(["sub", sub_id, [row(7, v=1)]])
    a = await task
    b = await watch()  # 同一查询：不再发 sub
    assert a is not None and b is not None and a is not b
    assert len(t.sent) == 1
    seen = []
    b.on_update(lambda h, rid, r: seen.append((rid, r["v"])))
    a.dispose()
    t.push(["updt", sub_id, {7: row(7, v=2)}])
    await settle()
    assert seen == [(7, 2)] and b.rows[7]["v"] == 2
    assert len(t.sent) == 1  # 还有 b，不退订


async def test_later_range_handle_sees_the_current_rows():
    client, t = make_client()
    task = asyncio.create_task(client.watch_range("Item", "owner", 1, 1, 10))
    await t.wait_sent(1)
    t.push(["sub", RANGE_SUB, [row(7, v=10)]])
    a = await task
    assert a is not None
    t.push(["updt", RANGE_SUB, {8: row(8, v=1)}])
    await settle()
    b = await client.watch_range("Item", "owner", 1, 1, 10)
    assert b is not None and b is not a
    # 后来的句柄直接读到当前的行（C# 的 ObserveAdd 会把已有的行重放一遍；Python 版读 rows，事件只报之后的变化）
    assert {rid: r["v"] for rid, r in b.rows.items()} == {7: 10, 8: 1}
    seen = []
    b.on_update(lambda h, rid, r: seen.append((rid, r["v"])))
    t.push(["updt", RANGE_SUB, {8: row(8, v=2)}])
    await settle()
    assert seen == [(8, 2)] and len(a.rows) == 2


async def test_identical_watches_in_flight_share_one_core():
    # 两次都在回复前发出：服务端对重复订阅回同一个 sub_id、不计数，最后只能发一次 unsub
    client, t = make_client()
    first = asyncio.create_task(client.watch_range("Item", "owner", 1, 1, 10))
    second = asyncio.create_task(client.watch_range("Item", "owner", 1, 1, 10))
    assert [m[0] for m in await t.wait_sent(2)] == ["sub", "sub"]
    t.push(["sub", RANGE_SUB, [row(7, v=10)]])
    t.push(["sub", RANGE_SUB, [row(7, v=10)]])
    a, b = await first, await second
    assert a is not None and b is not None and a is not b
    a.dispose()
    await settle()
    assert len(t.sent) == 2
    b.dispose()
    assert (await t.wait_sent(3))[2] == ["unsub", RANGE_SUB]


async def test_unsubscribe_drops_the_key_mapping():
    # 不停换区间订阅（比如带小数的边界）时，查询键到核心的映射不能一直累积
    client, t = make_client()
    for i in range(3):
        task = asyncio.create_task(
            client.watch_range("Item", "value", i + 0.5, i + 1.0, 10)
        )
        await t.wait_sent(2 * i + 1)
        t.push(["sub", f"Item.value[{i}.5:{i + 1}.0:1][:10]", [row(7, v=10)]])
        sub = await task
        assert sub is not None
        sub.dispose()
        await t.wait_sent(2 * i + 2)
    assert [m[0] for m in t.messages()] == ["sub", "unsub"] * 3
    assert client._subs.cores == {} and client._subs.aliases == {}


async def test_first_of_two_in_flight_disposed_on_arrival_keeps_the_second():
    client, t = make_client()
    first = asyncio.create_task(client.watch_range("Item", "owner", 1, 1, 10))
    second = asyncio.create_task(client.watch_range("Item", "owner", 1, 1, 10))
    await t.wait_sent(2)
    t.push(["sub", RANGE_SUB, [row(7, v=10)]])
    a = await first
    assert a is not None
    a.dispose()
    await settle()
    assert len(t.sent) == 2  # 第二个还在途：退订挂起
    t.push(["sub", RANGE_SUB, [row(7, v=10)]])
    b = await second
    assert b is not None
    await settle()
    assert len(t.sent) == 2  # 退订作废
    t.push(["updt", RANGE_SUB, {7: row(7, v=11)}])
    await settle()
    assert b.rows[7]["v"] == 11
    b.dispose()
    assert (await t.wait_sent(3))[2] == ["unsub", RANGE_SUB]


async def test_unsub_waits_for_a_null_reply_too():
    client, t = make_client()
    a = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5)], "Item", "id", 5)
    pending = asyncio.create_task(client.watch_row("Item", "owner", 9))
    await t.wait_sent(2)
    a.dispose()
    await settle()
    assert len(t.sent) == 2
    t.push(["sub", None, None])  # 在途的那个没有匹配
    assert await pending is None
    assert (await t.wait_sent(3))[2] == ["unsub", ROW_SUB]


async def test_parked_unsub_and_a_dispose_on_arrival_send_one_unsub():
    client, t = make_client()
    a = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5)], "Item", "id", 5)

    async def watch_and_drop():
        sub = await client.watch_row("Item", "owner", 1)
        assert sub is not None
        sub.dispose()  # 回复一到就放掉

    task = asyncio.create_task(watch_and_drop())
    await t.wait_sent(2)
    a.dispose()  # 有 sub 在途：挂起
    t.push(["sub", ROW_SUB, row(5)])  # 在途的回复落到同一行上：挂起的那条作废
    await task
    await t.wait_sent(3)
    await settle()
    assert [m[0] for m in t.messages()] == ["sub", "sub", "unsub"]


async def test_call_in_flight_does_not_delay_unsub():
    client, t = make_client()
    a = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5)], "Item", "id", 5)
    call = asyncio.create_task(client.call_system("move"))
    await t.wait_sent(2)
    a.dispose()
    assert (await t.wait_sent(3))[2] == ["unsub", ROW_SUB]  # 只有在途的 sub 才推迟退订
    t.push(["rsp", "ok"])
    assert await call == "ok"


# ---- 对照 C# CompositeIndexGroupTest 补的：分组值与查询键 ----


def _group_key(group):
    return range_key("Item", "level", 10, 20, 100, False, copy_group(group))


def test_group_key_tells_types_apart():
    # 服务端把这些当作不同的分组值（或不同列类型下的值），查询键也必须两两不同
    values = [
        3, "3", b"\x03", b"3", "33", 33, "4142", b"AB", 4142, "AB",
        "n:3", "b:33", "s:1:3", "", b"", 0, -3, 30, True, "True",
    ]  # fmt: skip
    assert len({_group_key({"b": v}) for v in values}) == len(values)


def test_group_key_tells_key_sets_and_pairings_apart():
    groups = [
        {"a": 1}, {"a": 1, "b": 2}, {"a": 2, "b": 1}, {"b": 1}, {"a": "1"},
        {"a": "a:b"}, {"a:b": 1}, {"a": "b", "c": "d"}, {"a": "b,c=d"},
    ]  # fmt: skip
    assert len({_group_key(g) for g in groups}) == len(groups)
    plain = range_key("Item", "level", 10, 20, 100, False, None)
    assert plain not in {_group_key(g) for g in groups}


def test_group_key_ignores_numeric_type_and_order():
    # 服务端把 True 与 1、3 与 3.0 当成同一组：同一个键，少发一次订阅
    assert _group_key({"zone": 3}) == _group_key({"zone": 3.0})
    assert _group_key({"zone": 1}) == _group_key({"zone": True})
    assert _group_key({"zone": 0}) == _group_key({"zone": False})
    assert _group_key({"zone": 0}) == _group_key({"zone": -0.0})
    assert _group_key({"zone": 2**63}) == _group_key({"zone": 9223372036854775808.0})
    assert _group_key({"zone": -(2**63)}) == _group_key({"zone": -(2.0**63)})
    assert _group_key({"a": 1, "b": 2}) == _group_key({"b": 2, "a": 1})


async def test_whitelisted_group_values_are_sent_as_given():
    client, t = make_client()
    group = {
        "i": 1, "l": -2, "ul": 2**64 - 1, "t": True, "d": 8.0,
        "big": 9223372036854775808.0, "min": -(2.0**63), "str": "x", "empty": "",
        "raw": b"\x01\xff", "noraw": b"", "buf": bytearray(b"\x02"),
    }  # fmt: skip
    task = asyncio.create_task(
        client.watch_range("Item", "level", 10, 20, 100, group=group)
    )
    sent = (await t.wait_sent(1))[0][-1]
    assert sent == {**group, "buf": b"\x02"}
    assert type(sent["t"]) is bool and type(sent["d"]) is float  # 原样发，不换类型
    t.push(["sub", "Item.level[10:20:1][:100]{...}", []])
    assert await task is not None


async def test_id_index_with_a_group_raises_and_an_empty_group_is_plain():
    # 按 id 订阅带分组值，服务端以 4002 断开：本地就拦。空分组就是没有分组
    client, t = make_client()
    with pytest.raises(ValueError):
        await client.watch_row("Item", "id", 7, group={"zone": 3})
    with pytest.raises(ValueError):
        await client.watch_range("Item", "id", 1, 9, 10, group={"zone": 3})
    assert t.sent == []
    task = asyncio.create_task(client.watch_row("Item", "id", 7, group={}))
    assert await t.wait_sent(1) == [["sub", "Item", "get", "id", 7]]
    t.push(["sub", None, None])
    assert await task is None


async def test_row_group_is_sent_last_only_when_given():
    client, t = make_client()
    grouped = asyncio.create_task(client.watch_row("Item", "rank", 1, group={"z": 3}))
    plain = asyncio.create_task(client.watch_row("Item", "rank", 1))
    assert await t.wait_sent(2) == [
        ["sub", "Item", "get", "rank", 1, {"z": 3}],
        ["sub", "Item", "get", "rank", 1],
    ]
    t.push(["sub", None, None])
    t.push(["sub", None, None])
    assert await grouped is None and await plain is None


async def test_same_group_shares_the_core_and_a_plain_query_does_not():
    client, t = make_client()
    grouped = asyncio.create_task(
        client.watch_range("Item", "level", 10, 20, 100, group={"zone": 3})
    )
    await t.wait_sent(1)
    t.push(["sub", "Item.level[10:20:1][:100]{zone=3}", [row(7, v=1)]])
    a = await grouped
    # 同一组（3.0 与 3 是同一个值）：不再发 sub
    b = await client.watch_range("Item", "level", 10, 20, 100, group={"zone": 3.0})
    assert a is not None and b is not None and len(t.sent) == 1
    plain = asyncio.create_task(client.watch_range("Item", "level", 10, 20, 100))
    await t.wait_sent(2)
    t.push(["sub", "Item.level[10:20:1][:100]", []])
    c = await plain
    assert c is not None and c.sub_id != a.sub_id and c.rows == {}
