"""调用：回复按顺序对应、rej / err、等推送的调用、超时不撤位置、断开收尾。"""

import asyncio
import gc

import hetu_client
import pytest
from fakes import RecordingObserver, make_client, settle
from hetu_client import CallFailed, CallRejected, ConnectionClosed, Observer


async def test_replies_match_requests_in_order():
    obs = RecordingObserver()
    client, t = make_client(obs)
    a = asyncio.create_task(client.call_system("a", 1))
    b = asyncio.create_task(client.call_system("b", 2))
    c = asyncio.create_task(client.call_system("c", 3))
    d = asyncio.create_task(client.call_system("d", 4))
    assert await t.wait_sent(4) == [
        ["rpc", "a", 1], ["rpc", "b", 2], ["rpc", "c", 3], ["rpc", "d", 4]
    ]  # fmt: skip
    t.push(["rsp", {"v": "A"}])
    t.push(["rej", "b", "RATE_LIMITED"])
    t.push(["err", "c", "boom"])
    t.push(["rsp", "D"])  # rej / err 之后照样按顺序对应
    assert await a == {"v": "A"}
    with pytest.raises(CallRejected) as rej:
        await b
    assert (rej.value.system, rej.value.code) == ("b", "RATE_LIMITED")
    with pytest.raises(CallFailed) as err:
        await c
    assert err.value.reason == "boom"
    assert await d == "D"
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


@pytest.mark.parametrize(
    ("frame", "error"),
    [(["rej", "buy", "NEGATIVE"], CallRejected), (["err", "buy", "boom"], CallFailed)],
)
async def test_await_push_rej_or_err_fails_at_once(frame, error):
    client, t = make_client()
    task = asyncio.create_task(client.call_system_await_push("buy", -1))
    await t.wait_sent(1)
    t.push(frame)
    with pytest.raises(error):
        await task
    # 之后再来的 sync、不认识的 sync 都丢掉，连接照常
    t.push(["sync", 1])
    t.push(["sync", 99])
    after = asyncio.create_task(client.call_system("move"))
    await t.wait_sent(2)
    t.push(["rsp", "ok"])
    assert await after == "ok" and not client.closed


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


async def test_send_failure_leaves_no_unretrieved_exception():
    """
    写 socket 失败（连接在断，读循环还没察觉）：调用方直接拿到 ConnectionClosed。它在回复队列里的位置照旧
    留着，读循环收尾时不能再往那个没人等的 future 里塞异常，不然 asyncio 报 "Future exception was never
    retrieved"（PR #257 的 CI 日志里出现过）
    """
    reported: list[str] = []
    asyncio.get_running_loop().set_exception_handler(
        lambda _loop, ctx: reported.append(ctx["message"])
    )
    client, t = make_client()
    t.close_code = 1006  # 写不出去，读循环还没收到断开
    with pytest.raises(ConnectionClosed):
        await client.call_system("a")
    with pytest.raises(ConnectionClosed):
        await client.call_system_await_push("b")
    t.server_close(1006)
    assert await client.wait_closed() == 1006
    await settle()
    gc.collect()
    assert reported == []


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


# ---- 对照 C# CallSystemAwaitPushTest / HeadlessHeTuClientTests 补的 ----


async def test_await_push_ids_count_up_per_connection_and_wrap():
    client, t = make_client()

    async def push_call(sent: int, sync_id: int) -> None:
        task = asyncio.create_task(client.call_system_await_push("s"))
        assert (await t.wait_sent(sent))[-1][1] == sync_id
        t.push(["rsp", "ok"])
        t.push(["sync", sync_id])
        assert await task == "ok"

    await push_call(1, 1)
    await push_call(2, 2)
    client._sync_seq = 2**31 - 1  # 到上限之后回到 1
    await push_call(3, 1)
    other, t2 = make_client()  # 新连接从 1 数起
    task = asyncio.create_task(other.call_system_await_push("s"))
    assert (await t2.wait_sent(1))[0][1] == 1
    t2.push(["rsp", "ok"])
    t2.push(["sync", 1])
    await task


async def test_plain_calls_complete_while_a_push_call_waits_for_sync():
    client, t = make_client()
    order = []

    async def call(coro, name):
        await coro
        order.append(name)

    buy = asyncio.create_task(call(client.call_system_await_push("buy"), "buy"))
    move = asyncio.create_task(call(client.call_system("move"), "move"))
    await t.wait_sent(2)
    t.push(["rsp", "ok"])
    t.push(["rsp", "ok"])
    await move
    assert order == ["move"]
    t.push(["sync", 1])
    await buy
    assert order == ["move", "buy"]


async def test_await_push_is_reported_answered_on_rsp_before_sync():
    # rsp 一到就报一次回复（第二期的会话层据此在断线时把它当成功），完成要等 sync
    obs = RecordingObserver()
    client, t = make_client(obs)
    task = asyncio.create_task(client.call_system_await_push("buy"))
    await t.wait_sent(1)
    t.push(["rsp", "ok"])
    await settle()
    assert ("replied", "rpcs", "buy", "ok") in obs.events and not task.done()
    t.push(["sync", 1])
    assert await task == "ok"


async def test_answered_push_call_completes_after_on_closed():
    # 断开时已收到 rsp 的按成功完成，续体跑在 on_closed 之后：连接拆完了才轮到调用方的代码
    order = []

    class ClosedHook(Observer):
        def on_closed(self, code):
            order.append(("closed", code))

    client, t = make_client(ClosedHook())

    async def buy():
        result = await client.call_system_await_push("buy")
        order.append(("done", result, client.closed))

    task = asyncio.create_task(buy())
    await t.wait_sent(1)
    t.push(["rsp", "r"])
    await settle()
    t.server_close(1006, "network lost")
    await task
    assert order == [("closed", 1006), ("done", "r", True)]


async def test_close_inside_a_completed_push_call_completes_each_once():
    client, t = make_client()
    done = []

    async def buy():
        done.append(await client.call_system_await_push("buy"))
        await client.close()  # 续体里再关一次

    async def sell():
        done.append(await client.call_system_await_push("sell"))

    tasks = [asyncio.create_task(buy()), asyncio.create_task(sell())]
    await t.wait_sent(2)
    t.push(["rsp", "b"])
    t.push(["rsp", "s"])
    await settle()
    t.server_close(1006)
    await asyncio.gather(*tasks)
    assert done == ["b", "s"]


async def test_await_push_encode_failure_leaves_nothing_pending():
    client, t = make_client()
    with pytest.raises(TypeError):
        await client.call_system_await_push("buy", object())
    assert client._push_calls == {} and not client._replies and t.sent == []


async def test_after_close_calls_and_watches_raise_and_close_again_is_fine():
    client, t = make_client()
    await client.close()
    await client.close()  # 再关一次不出错
    assert await asyncio.wait_for(client.wait_closed(), 1) == 1000
    with pytest.raises(ConnectionClosed):
        await client.call_system_await_push("buy")
    with pytest.raises(ConnectionClosed):
        await client.watch_row("Item", "id", 1)
    with pytest.raises(ConnectionClosed):
        await client.watch_range("Item", "owner", 1, 1, 10)
    assert t.sent == []
