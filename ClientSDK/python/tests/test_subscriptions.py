"""订阅：本地数据与事件、共享核心与计数、退订的时机、迟到的回复、本地校验。"""

import asyncio

import pytest
from fakes import RecordingObserver, make_client, settle
from hetu_client import ConnectionClosed, SubscribeFailed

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


@pytest.mark.parametrize(
    "group", [{1: "a"}, {"k": 1.5}, {"k": [1]}, {"k": None}, {"k": float("nan")}]
)
async def test_bad_group_raises_before_sending(group):
    client, t = make_client()
    with pytest.raises((TypeError, ValueError)):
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
