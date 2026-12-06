"""调用：回复按顺序对应、rej / err、等推送的调用、超时不撤位置、断开收尾。"""

import asyncio

import hetu_client
import pytest
from fakes import RecordingObserver, make_client, settle
from hetu_client import CallFailed, CallRejected, ConnectionClosed


async def test_replies_match_requests_in_order():
    obs = RecordingObserver()
    client, t = make_client(obs)
    a = asyncio.create_task(client.call_system("a", 1))
    b = asyncio.create_task(client.call_system("b", 2))
    c = asyncio.create_task(client.call_system("c", 3))
    assert await t.wait_sent(3) == [["rpc", "a", 1], ["rpc", "b", 2], ["rpc", "c", 3]]
    t.push(["rsp", {"v": "A"}])
    t.push(["rej", "b", "RATE_LIMITED"])
    t.push(["err", "c", "boom"])
    assert await a == {"v": "A"}
    with pytest.raises(CallRejected) as rej:
        await b
    assert (rej.value.system, rej.value.code) == ("b", "RATE_LIMITED")
    with pytest.raises(CallFailed) as err:
        await c
    assert err.value.reason == "boom"
    assert ("replied", "rpc", "b", "rejected") in obs.events
    assert ("replied", "rpc", "c", "failed") in obs.events


async def test_timeout_keeps_the_slot_and_drops_the_late_reply():
    obs = RecordingObserver()
    client, t = make_client(obs)
    with pytest.raises(TimeoutError):
        await client.call_system("slow", timeout=0.05)
    b = asyncio.create_task(client.call_system("b"))
    await t.wait_sent(2)
    t.push(["rsp", "for slow"])
    t.push(["rsp", "for b"])
    assert await b == "for b"
    assert ("replied", "rpc", "slow", "late") in obs.events


async def test_unencodable_args_raise_without_taking_a_slot():
    client, t = make_client()
    with pytest.raises(TypeError):
        await client.call_system(
            "x", object()
        )  # msgspec 编码不了任意对象（numpy 标量也不行）
    b = asyncio.create_task(client.call_system("b"))
    await t.wait_sent(1)
    t.push(["rsp", "ok"])
    assert await b == "ok"


async def test_await_push_waits_for_both_rsp_and_sync_in_any_order():
    obs = RecordingObserver()
    client, t = make_client(obs)
    first = asyncio.create_task(client.call_system_await_push("build", 7))
    second = asyncio.create_task(client.call_system_await_push("build", 8))
    msgs = await t.wait_sent(2)
    assert msgs == [["rpcs", 1, "build", 7], ["rpcs", 2, "build", 8]]
    # 第一个：rsp 先到，sync 后到
    t.push(["rsp", "r1"])
    await settle()
    assert not first.done()
    t.push(["sync", 1])
    assert await first == "r1"
    # 第二个：sync 先到
    t.push(["sync", 2])
    await settle()
    assert not second.done()
    t.push(["rsp", "r2"])
    assert await second == "r2"
    assert ("synced", "build") in obs.events


async def test_await_push_rejected_fails_at_once():
    client, t = make_client()
    task = asyncio.create_task(client.call_system_await_push("guarded", -1))
    await t.wait_sent(1)
    t.push(["rej", "guarded", "NEGATIVE"])
    with pytest.raises(CallRejected):
        await task


async def test_close_completes_answered_push_calls_and_fails_the_rest():
    client, t = make_client()
    answered = asyncio.create_task(client.call_system_await_push("a"))
    pending = asyncio.create_task(client.call_system_await_push("b"))
    plain = asyncio.create_task(client.call_system("c"))
    await t.wait_sent(3)
    t.push(["rsp", "ra"])  # a 收到了回复，还没等到 sync
    await settle()
    t.server_close(1011, "internal error")
    assert await answered == "ra"
    with pytest.raises(ConnectionClosed) as e1:
        await pending
    with pytest.raises(ConnectionClosed) as e2:
        await plain
    assert e1.value.code == e2.value.code == 1011
    assert await client.wait_closed() == 1011
    assert client.closed and client.close_reason == "internal error"


async def test_calls_after_close_raise_connection_closed():
    client, t = make_client()
    t.server_close(4001, "kicked")
    await client.wait_closed()
    with pytest.raises(ConnectionClosed) as e:
        await client.call_system("x")
    assert e.value.kicked and e.value.terminal


async def test_text_frames_are_ignored():
    client, t = make_client()
    task = asyncio.create_task(client.call_system("x"))
    await t.wait_sent(1)
    t.push_text("👋 Welcome to HeTu Database!")
    t.push(["rsp", "ok"])
    assert await task == "ok"


async def test_reply_without_request_closes_the_connection():
    client, t = make_client()
    t.push(["rsp", "nobody asked"])
    assert await client.wait_closed() == hetu_client.CloseCode.ABNORMAL
    assert "reply without a request" in client.close_reason


async def test_send_raw_returns_the_raw_reply():
    client, t = make_client()
    task = asyncio.create_task(
        client.send_raw(["sub", "Connection", "get", "id", 0], expect_reply=True)
    )
    await t.wait_sent(1)
    t.push(["sub", None, None])
    assert await task == ["sub", None, None]


async def test_counters_and_close_hook():
    obs = RecordingObserver()
    client, t = make_client(obs)
    task = asyncio.create_task(client.call_system("x"))
    await t.wait_sent(1)
    t.push(["rsp", "ok"])
    await task
    await client.close()
    assert client.frames_sent == 1 and client.frames_received == 1
    assert client.bytes_sent > 0 and client.bytes_received > 0
    assert obs.events[-1] == ("closed", 1000)
    assert t.closed_by_client == 1000
