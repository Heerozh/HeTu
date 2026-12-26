"""
C++ 内核的 WebSocket 连接 core.WsConn：拆帧和 aiohttp 的纯 Python 解析器比对，收发、背压、心跳、关闭各自的约定。

连接底下是内存里的 transport，见 fixtures/ws_memory.py。标准循环、uvloop 各跑一遍（conftest）。接在 aiohttp 上、走真网络的见
test_aiohttp_adapter.py。
"""

import asyncio
import gc
import itertools
import os
import random
import struct
import sys
import time
import tracemalloc
import weakref
from typing import Any, cast

import msgspec
import pytest
from aiohttp import WebSocketError, WSMsgType
from aiohttp._websocket.reader_py import WebSocketDataQueue, WebSocketReader
from aiohttp.base_protocol import BaseProtocol
from fixtures.ws_memory import MemoryConnection

from hetu.common.stats import STATS
from hetu.native import core
from hetu.server.conn import ConnectionClosed, Draining, ProtocolError
from hetu.server.pipeline import JSONBinaryLayer, MessagePipeline

pytestmark = pytest.mark.timeout(60, method="thread")

TEXT, BINARY, CLOSE, PING, PONG = 0x1, 0x2, 0x8, 0x9, 0xA


def _frame(
    opcode: int,
    payload: bytes = b"",
    *,
    fin: bool = True,
    rsv: int = 0,
    mask: bytes | None = b"\x12\x34\x56\x78",
    wide: int = 0,
) -> bytes:
    """一帧的字节。wide：长度至少用几字节的写法（0、2、8），可以比需要的长"""
    size = len(payload)
    if size > 65535 or wide == 8:
        length = 127, struct.pack("!Q", size)
    elif size > 125 or wide == 2:
        length = 126, struct.pack("!H", size)
    else:
        length = size, b""
    head = bytes([fin << 7 | rsv << 4 | opcode, (mask is not None) << 7 | length[0]])
    if mask is not None:
        keys = (mask * (size // 4 + 1))[:size]
        payload = (
            int.from_bytes(payload, "little") ^ int.from_bytes(keys, "little")
        ).to_bytes(size, "little")
    return head + length[1] + (mask or b"") + payload


def _open(conn: MemoryConnection) -> MemoryConnection:
    """握完手的：之后收发都过一层 msgpack"""
    pipe = MessagePipeline()
    pipe.add_layer(JSONBinaryLayer())
    conn.start(pipe.codec([None]))
    return conn


def _pack(message: Any) -> bytes:
    return msgspec.msgpack.encode(message)


async def _settle(rounds: int = 5) -> None:
    for _ in range(rounds):
        await asyncio.sleep(0)


async def _until(predicate, timeout: float = 5) -> None:
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.005)


# ============ 拆帧：和 aiohttp 的比 ============


def _random_stream(rng: random.Random) -> tuple[list[bytes], int | None]:
    """一串随机的帧，多半合规，偶尔有不合规的；和消息上限"""
    limit = rng.choice((None, None, 100, 1000))
    wild = rng.random() < 0.6
    frames = []
    fragmented = False
    for _ in range(rng.randrange(1, 25)):
        size = rng.choice(
            (0, 1, 5, 7, 8, 9, 60, 99, 100, 101, 125, 126, 127, 999, 1001)
        )
        if rng.random() < 0.03:
            size = rng.choice((65535, 65536, 70000))
        payload = rng.randbytes(size)
        mask = rng.randbytes(4) if rng.random() < 0.9 else None
        wide = rng.choice((0, 0, 0, 2, 8))
        kind = rng.random()
        if kind < 0.2:
            opcode = rng.choice((PING, PONG))
            payload = payload[: 130 if wild and rng.random() < 0.05 else 125]
            fin = not (wild and rng.random() < 0.03)
            wide = wide if wild and rng.random() < 0.05 else 0
        elif kind < 0.24:
            opcode, fin, wide = CLOSE, True, 0
            code = rng.choice((1000, 1001, 1003, 1007, 1011, 1014, 3000, 4999))
            if wild:
                code = rng.choice((code, 0, 999, 1004, 1005, 1015, 1016, 2999))
            reason = "再见".encode() if rng.random() < 0.8 else b"\xff\xfe"
            payload = rng.choice((b"", b"\x03", struct.pack("!H", code) + reason))
            if payload == b"\x03" and not wild:
                payload = b""
        else:
            fin = rng.random() < 0.6
            opcode = 0 if fragmented else rng.choice((TEXT, BINARY))
            if wild and rng.random() < 0.04:
                opcode = rng.choice((0, TEXT, BINARY, 3, 7, 0xB))
            if opcode == TEXT and rng.random() < 0.8:
                payload = "字a\U0001f600".encode() * (size // 8)
            # 第一片是空的、没收完又来一条新消息，aiohttp 会放过，我们不放
            if opcode in (TEXT, BINARY) and not fin:
                payload = payload or b"x"
            fragmented = not fin
        rsv = rng.randrange(1, 8) if wild and rng.random() < 0.02 else 0
        frames.append(_frame(opcode, payload, fin=fin, rsv=rsv, mask=mask, wide=wide))
    return frames, limit


type _Outcome = tuple[list[str | bytes], list[bytes], int | None]


def _reference(data: bytes, limit: int | None) -> _Outcome:
    """aiohttp 的解析器给出的：(消息, ping 的内容, 出错的 close 码)，到 close 帧为止"""
    loop = asyncio.get_running_loop()
    queue = WebSocketDataQueue(BaseProtocol(loop), 2**40, loop=loop)
    # 它判超限用的是 >=，0 是不限
    reader = WebSocketReader(
        queue, 0 if limit is None else limit + 1, compress=False, decode_text=True
    )
    reader.feed_data(data)
    messages: list[str | bytes] = []
    pings: list[bytes] = []
    for msg, _size in queue._buffer:
        if msg.type is WSMsgType.CLOSE:
            return messages, pings, None
        if msg.type is WSMsgType.PING:
            pings.append(bytes(msg.data))
        elif msg.type is not WSMsgType.PONG:
            messages.append(cast(Any, msg.data))
    error = queue.exception()
    if error is None:
        return messages, pings, None
    assert isinstance(error, WebSocketError)
    return messages, pings, int(error.code)


async def _ours(chunks: list[bytes], limit: int | None, rng: random.Random) -> _Outcome:
    conn = MemoryConnection(max_size=limit)
    messages: list[Any] = []

    async def receive():
        while True:
            messages.append(await conn.recv())

    task = asyncio.ensure_future(receive())
    for chunk in chunks:
        conn.wire.feed(chunk)
        if rng.random() < 0.3:
            await asyncio.sleep(0)
    while conn.wire.unread and not conn.wire.closing:
        await asyncio.sleep(0)
    await _settle()
    conn.disconnect()
    with pytest.raises(ConnectionClosed):
        await task
    error = conn.protocol_error()
    assert error is None or isinstance(error, ProtocolError)
    return messages, conn.client_pongs, None if error is None else error.code


def _cut(data: bytes, rng: random.Random) -> list[bytes]:
    """随机切成几块，和 TCP 一样不管帧的边界"""
    if rng.random() < 0.2:
        return [data]
    points = sorted(rng.randrange(len(data) + 1) for _ in range(rng.randrange(1, 12)))
    if rng.random() < 0.2:  # 开头几个字节一个一个来：帧头被切开
        points = sorted({*points, *range(min(len(data), 16))})
    edges = [0, *points, len(data)]
    return [data[a:b] for a, b in itertools.pairwise(edges) if a < b]


def _seeds(default: int) -> range:
    start, _, stop = os.environ.get("HETU_FUZZ_SEEDS", f"0:{default}").partition(":")
    return range(int(start), int(stop))


async def test_frames_match_aiohttp():
    """随机的帧、随机切块：交出的消息、回的 pong、断开用的码都和 aiohttp 的解析器一样"""
    codes = set()
    for seed in _seeds(1500):
        rng = random.Random(seed)
        frames, limit = _random_stream(rng)
        data = b"".join(frames)
        want = _reference(data, limit)
        got = await _ours(_cut(data, rng), limit, rng)
        assert got == want, f"种子 {seed}"
        codes.add(want[2])
    # 各种结局都走到过
    assert codes >= {None, 1002, 1007, 1009}


async def test_garbage_never_escapes():
    """随便什么字节喂进来都只是断开这条连接"""
    for seed in _seeds(1500):
        rng = random.Random(seed)
        data = bytearray(b"".join(_random_stream(rng)[0]))
        for _ in range(rng.randrange(1, 30)):
            data[rng.randrange(len(data))] = rng.randrange(256)
        if rng.random() < 0.2:
            data[:] = rng.randbytes(len(data))
        await _ours(_cut(bytes(data), rng), rng.choice((None, 1000)), rng)


@pytest.mark.parametrize("size", [2**16, 2**31, 2**32 + 5, 2**62, 2**63, 2**64 - 1])
async def test_absurd_length_is_refused_at_once(size):
    """帧头里声称的长度大得离谱：看到就拒，不等内容、不先分配内存"""
    conn = MemoryConnection(max_size=1000)
    conn.wire.feed(b"\x82\xff" + struct.pack("!Q", size) + b"mask")
    with pytest.raises(ConnectionClosed):
        await conn.recv()
    assert conn.client_close_frame == (1009, "")
    error = conn.protocol_error()
    assert isinstance(error, ProtocolError) and error.code == 1009
    assert conn.close_code is None  # 不是本端主动断开的


async def test_fragments_count_together_towards_the_limit():
    conn = MemoryConnection(max_size=100)
    conn.wire.feed(_frame(BINARY, b"x" * 60, fin=False) + _frame(0, b"y" * 40))
    assert await conn.recv() == b"x" * 60 + b"y" * 40
    conn.wire.feed(_frame(BINARY, b"x" * 60, fin=False) + _frame(0, b"y" * 41))
    with pytest.raises(ConnectionClosed):
        await conn.recv()
    assert conn.client_close_frame == (1009, "")


async def test_new_message_inside_a_fragmented_one_is_refused():
    """第一片是空的也不行（aiohttp 会放过，这里照 RFC）"""
    conn = MemoryConnection()
    conn.wire.feed(_frame(TEXT, b"", fin=False) + _frame(TEXT, b"hi"))
    with pytest.raises(ConnectionClosed):
        await conn.recv()
    assert conn.client_close_frame == (1002, "")


async def test_server_frames_are_well_formed():
    """各种长度的消息，websockets 的实现都解得开（长度的三种写法）"""
    conn = MemoryConnection()
    for size in (0, 1, 125, 126, 127, 65535, 65536, 300_000):
        data = os.urandom(size)
        await conn.send(data)
        assert await conn.client_recv_raw() == data
        await conn.send("字" * (size // 3))
        assert await conn.client_recv_raw() == "字" * (size // 3)


# ============ 收 ============


async def test_recv_waits_and_times_out():
    conn = MemoryConnection()
    start = time.monotonic()
    assert await conn.recv(timeout=0.05) is None
    assert 0.03 < time.monotonic() - start < 1
    assert await conn.recv(0) is None
    waiting = asyncio.ensure_future(conn.recv(timeout=5))
    await asyncio.sleep(0.02)
    conn.client_send_raw("文本")
    assert await waiting == "文本"
    conn.client_send_raw(b"early")
    assert await conn.recv(0) == b"early"


async def test_messages_in_order_across_chunks():
    """一块里有好几条、一条跨好几块：按先后一条条交出"""
    conn = _open(MemoryConnection())
    data = b"".join(_frame(BINARY, _pack(["rpc", i, "x" * i])) for i in range(300))
    got = []

    async def receive():
        while len(got) < 300:
            got.append((await conn.next_message())[1])

    task = asyncio.ensure_future(receive())
    rng = random.Random(5)
    for chunk in _cut(data, rng):
        conn.wire.feed(chunk)
        await asyncio.sleep(0)
    await task
    assert got == list(range(300))


async def test_next_message():
    """解开的 list 直接交出；文本帧、空帧原样交出，由调用方去拒"""
    conn = _open(MemoryConnection())
    for message in (["rpc", "x", 1.5, None], ["motd"]):
        conn.client_send_raw(_pack(message))
        assert await conn.next_message() == message
    conn.client_send_raw("text")
    conn.client_send_raw(b"")
    assert await conn.next_message() == "text"
    assert await conn.next_message() == b""


@pytest.mark.parametrize(
    ("data", "reason"),
    [
        (b"\xc1", "Invalid message encoding: DecodeError:"),
        (_pack({"a": 1}), "Invalid message format"),
        (_pack([]), "Invalid message format"),
        (_pack("rpc"), "Invalid message format"),
    ],
)
async def test_undecodable_message(data, reason):
    conn = _open(MemoryConnection())
    conn.client_send_raw(data)
    with pytest.raises(ValueError, match=reason) as exc_info:
        await conn.next_message()
    assert ("encoding" in reason) == (exc_info.value.__cause__ is not None)
    assert not conn.closed  # 断不断开由调用方定


async def test_next_message_needs_start():
    conn = MemoryConnection()
    conn.client_send_raw(_pack(["x"]))
    with pytest.raises(RuntimeError, match="start"):
        await conn.next_message()
    with pytest.raises(RuntimeError, match="start"):
        conn.try_reply(["x"])
    with pytest.raises(TypeError, match=r"core\.Codec"):
        conn.start(cast(Any, object()))


async def test_only_one_receiver():
    conn = MemoryConnection()
    first = asyncio.ensure_future(conn.recv())
    await _settle()
    with pytest.raises(RuntimeError, match="already receiving"):
        await conn.recv()
    conn.client_send_raw(b"x")
    assert await first == b"x"
    # 被取消的不占着位子，也不会吃掉消息
    second = asyncio.ensure_future(conn.recv())
    await _settle()
    second.cancel()
    await asyncio.wait([second])
    conn.client_send_raw(b"y")
    assert await conn.recv() == b"y"


async def test_message_arriving_with_a_cancel_is_not_lost():
    """消息刚把它叫醒，任务就被取消了：消息留给下一次"""
    conn = MemoryConnection()
    task = asyncio.ensure_future(conn.recv())
    await _settle()
    conn.client_send_raw(b"x")
    task.cancel()
    await asyncio.wait([task])
    assert task.cancelled()
    assert await conn.recv() == b"x"


async def test_flood_yields_to_others():
    """一个客户端一次灌来几千条，处理途中别的任务照样轮得到"""
    conn = _open(MemoryConnection())
    conn.wire.feed(_frame(BINARY, _pack(["x"])) * 3000)
    turns = 0

    async def other():
        nonlocal turns
        while True:
            turns += 1
            await asyncio.sleep(0)

    task = asyncio.ensure_future(other())
    for _ in range(3000):
        await conn.next_message()
    task.cancel()
    assert turns >= 30


async def test_reading_pauses_when_messages_pile_up():
    """来不及处理就不读 socket 了，处理掉一半再接着读；只是一条大消息还没收全的不算"""
    conn = MemoryConnection()
    big = _frame(BINARY, b"x" * 400_000)
    for i in range(0, len(big), 50_000):
        conn.wire.feed(big[i : i + 50_000])
    assert conn.wire.calls == ["pause_reading"]  # 收全了才停：这时确实有一条在等着
    assert len(cast(bytes, await conn.recv())) == 400_000

    waiting = asyncio.ensure_future(conn.recv())
    await _settle()
    assert conn.wire.calls == ["pause_reading", "resume_reading"]
    conn.wire.calls.clear()
    # 有人在等的时候来了大消息的前一半，不停
    conn.wire.feed(big[:300_000])
    await _settle()
    assert conn.wire.calls == []
    conn.wire.feed(big[300_000:])
    assert len(cast(bytes, await waiting)) == 400_000

    small = _frame(BINARY, b"y" * 1000)
    for _ in range(200):
        conn.wire.feed(small)
    assert conn.wire.calls == ["pause_reading"]
    assert 60 < len(conn.wire.unread) < 140  # 停下来之后的都没读进来
    for _ in range(200):
        assert await conn.recv() == b"y" * 1000
    assert conn.wire.calls.count("pause_reading") == conn.wire.calls.count(
        "resume_reading"
    )


async def test_large_fragments_do_not_stall():
    """分片的大消息，前面几片就让它停了读：要接着读，不然等不到后面的"""
    conn = MemoryConnection()
    part = _frame(0, b"x" * 100_000, fin=False)
    conn.wire.feed(_frame(BINARY, b"x" * 100_000, fin=False))
    for _ in range(3):
        conn.wire.feed(part)
    conn.wire.feed(_frame(0, b"end"))
    message = await asyncio.wait_for(conn.recv(), 5)
    assert message == b"x" * 400_000 + b"end"
    assert "pause_reading" in conn.wire.calls
    assert await conn.recv(0) is None  # 要下一条时才接着读
    assert not conn.wire.reading_paused


@pytest.mark.skipif(
    sys.platform != "linux" or "ASAN_OPTIONS" in os.environ,
    reason="看 /proc 里的常驻内存；带内存检查时，释放的内存先留在隔离区里",
)
async def test_idle_connections_keep_no_large_buffers():
    """收过大消息（整条的、分片的）之后，空闲的连接不留着那么大的缓冲"""

    def resident() -> int:
        with open("/proc/self/statm") as f:
            return int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")

    whole = _frame(BINARY, bytes(3_000_000))
    parts = _frame(BINARY, bytes(3_000_000), fin=False) + _frame(0, b"end")
    conns = [MemoryConnection() for _ in range(50)]
    before = resident()
    for conn in conns:
        for data in (whole, parts, _frame(BINARY, b"small")):
            conn.wire.feed(data)
            await conn.recv()
    assert resident() - before < 50_000_000  # 都留着的话是 150 MB 起


# ============ ping / pong ============


async def test_ping_is_answered_between_fragments():
    conn = MemoryConnection()
    waiting = asyncio.ensure_future(conn.recv())
    await _settle()
    conn.wire.feed(
        _frame(TEXT, b"he", fin=False) + _frame(PING, b"are you there") + _frame(PONG)
    )
    await _settle()
    assert conn.client_pongs == [b"are you there"]
    assert not waiting.done()
    conn.wire.feed(_frame(0, b"llo"))
    assert await waiting == "hello"


async def test_ping_flood_from_peer_that_stops_reading():
    """对端光发 ping、不收 pong：等它收了再接着回，写缓冲不会一直涨"""
    conn = MemoryConnection()
    conn.wire.stuck = True
    waiting = asyncio.ensure_future(conn.recv())
    for _ in range(500):
        conn.wire.feed(_frame(PING, b"x" * 125))
    conn.client_send_raw(b"after")
    await _settle()
    assert len(conn.wire.pending) == 1
    conn.wire.stuck = False
    conn.wire.flush()
    assert await waiting == b"after"
    assert len(conn.client_pongs) == 500


async def test_heartbeat():
    """一直没收到东西才发 ping；回了 pong、来了别的数据都重新算"""
    conn = MemoryConnection(ping_interval=0.1)
    pings: list[float] = []
    deliver = conn.wire.deliver

    def spy(data: bytes) -> None:
        if data[0] & 0x0F == PING:
            pings.append(time.monotonic())
        deliver(data)

    conn.wire.deliver = spy
    waiting = asyncio.ensure_future(conn.recv())
    start = time.monotonic()
    while time.monotonic() - start < 0.3:  # 一直有数据，不用 ping
        conn.wire.feed(_frame(PONG))
        await asyncio.sleep(0.02)
    assert pings == []
    await asyncio.sleep(0.55)
    assert 3 <= len(pings) <= 6
    assert not conn.closed and not waiting.done()
    waiting.cancel()


async def test_heartbeat_timeout():
    """对端没回：直接断开，不发 close 帧。不算本端主动断开，也不算协议错误"""
    conn = MemoryConnection(ping_interval=0.1)
    conn.wire.stuck = True  # ping 发不出去，也就没有 pong
    start = time.monotonic()
    with pytest.raises(ConnectionClosed):
        await conn.recv()
    assert 0.12 < time.monotonic() - start < 1
    assert conn.closed
    assert (conn.close_code, conn.protocol_error()) == (None, None)
    assert conn.wire.calls == ["close"]
    with pytest.raises(ConnectionClosed):
        await conn.send(b"x")


async def test_heartbeat_ignores_time_spent_not_reading():
    """是我们停了读，收不到 pong 不能怪对端"""
    conn = MemoryConnection(ping_interval=0.05)
    conn.wire.feed(_frame(BINARY, b"x" * 100_000))
    conn.wire.feed(_frame(BINARY, b"last"))
    assert conn.wire.reading_paused
    await asyncio.sleep(0.3)
    assert not conn.closed
    assert len(cast(bytes, await conn.recv())) == 100_000
    assert await conn.recv() == b"last"
    await asyncio.sleep(0.2)
    assert not conn.closed


async def test_no_heartbeat_by_default():
    conn = MemoryConnection()
    await asyncio.sleep(0.1)
    assert not conn.closed and conn.client_inbox.empty()


# ============ 发 ============


async def test_send_waits_while_the_peer_is_slow():
    conn = MemoryConnection()
    conn.wire.stuck = True
    sending = asyncio.ensure_future(conn.send(b"one"))
    await _settle()
    assert not sending.done()  # 已经写进去了，等它疏通
    conn.wire.stuck = False
    conn.wire.flush()
    assert await sending is None
    assert await conn.client_recv_raw() == b"one"
    await conn.drain()  # 没堵，马上返回


@pytest.mark.parametrize("how", ["fail", "disconnect", "abort"])
@pytest.mark.parametrize("method", ["send", "drain"])
async def test_stuck_send_wakes_when_closed(how, method):
    """卡在发送上的时候断开了：抛 ConnectionClosed，不能正常返回，那一帧多半没发出去"""
    conn = MemoryConnection(abort_timeout=0.1, close_timeout=0.05)
    conn.wire.stuck = True
    sending = asyncio.ensure_future(conn.send(b"one"))
    await _settle()
    if method == "drain":
        sending.cancel()
        await asyncio.wait([sending])
        sending = asyncio.ensure_future(conn.drain())
        await _settle()
        assert not sending.done()
    if how == "fail":
        conn.fail(4001, "kicked")
    elif how == "disconnect":
        conn.disconnect()
    else:
        conn.wire.abort()
    with pytest.raises(ConnectionClosed):
        await asyncio.wait_for(sending, 2)


async def test_send_can_be_cancelled():
    conn = MemoryConnection()
    conn.wire.stuck = True
    sending = asyncio.ensure_future(conn.send(b"one"))
    await _settle()
    sending.cancel()
    await asyncio.wait([sending])
    assert sending.cancelled() and not conn.closed


@pytest.mark.parametrize("bad", [None, 5, ["x"], bytearray(b"x")])
async def test_send_refuses_other_types(bad):
    conn = MemoryConnection()
    with pytest.raises(TypeError, match="must be bytes or str"):
        await conn.send(bad)


@pytest.mark.parametrize("silent", [False, True], ids=["uvloop", "标准循环"])
async def test_write_error_before_the_disconnect_notice(silent):
    """
    写出错了、断线的通知还没到：当断开处理，不再写。这时再写，uvloop 抛异常；标准库的循环（Windows 上用的）悄悄丢掉，丢多了
    每次记一条 socket.send() raised exception
    """
    conn = _open(MemoryConnection())
    conn.wire.broken = True
    written = []

    def drop(data):
        written.append(data)

    if silent:
        conn.wire.write = drop
    waiting = asyncio.ensure_future(conn.recv())
    await _settle()
    with pytest.raises(ConnectionClosed):
        await conn.send(b"x")
    assert conn.closed and conn.close_code is None
    with pytest.raises(ConnectionClosed):
        await waiting
    assert conn.try_reply(["rsp", "ok"]) is False
    assert not written


async def test_other_write_errors_are_raised():
    """不是断线引起的异常照抛"""
    conn = MemoryConnection()

    def explode(data):
        raise ZeroDivisionError

    conn.wire.write = explode
    with pytest.raises(ZeroDivisionError):
        await conn.send(b"x")
    assert not conn.closed


async def test_try_reply():
    """前面没有排着的、写缓冲没堵，才当场发；统计里算一帧回复"""
    conn = _open(MemoryConnection())
    STATS.drain()
    assert conn.try_reply(["rsp", "ok"]) is True
    data = await conn.client_recv_raw()
    assert msgspec.msgpack.decode(data) == ["rsp", "ok"]
    assert STATS.drain()["reply"] == [1, len(data)]

    conn.unsent_replies += 1
    assert conn.try_reply(["rsp", 2]) is False
    conn.unsent_replies -= 1

    conn.wire.stuck = True
    assert conn.try_reply(["rsp", 3]) is True  # 这一条写进去之后才堵上
    assert conn.try_reply(["rsp", 4]) is False
    conn.wire.stuck = False
    conn.wire.flush()
    assert conn.try_reply(["rsp", 5]) is True

    with pytest.raises(TypeError):
        conn.try_reply(["rsp", object()])
    conn.fail(1000, "")
    assert conn.try_reply(["rsp", 6]) is False
    got = [msgspec.msgpack.decode(await conn.client_recv_raw())[1] for _ in range(2)]
    assert got == [3, 5]


# ============ 关 ============


async def test_fail_sends_the_close_frame_before_returning():
    conn = MemoryConnection()
    waiting = asyncio.ensure_future(conn.recv())
    await _settle()
    conn.fail(4001, "kicked")
    assert conn.client_close_frame == (4001, "kicked")
    assert (conn.closed, conn.close_code) == (True, 4001)
    conn.fail(4002, "rejected")  # 第一次的生效
    assert conn.close_code == 4001
    with pytest.raises(ConnectionClosed):
        await waiting
    with pytest.raises(ConnectionClosed):
        await conn.recv()
    with pytest.raises(ConnectionClosed):
        await conn.send(b"x")
    # 对端回了 close 帧就关 TCP，不用等
    await _until(lambda: conn.wire.lost, 1)
    assert conn.protocol_error() is None


async def test_unread_messages_are_dropped_after_fail():
    """fail 之后没读的都不交了；停着的读要恢复，不然等不到对端的 close 帧"""
    conn = MemoryConnection(close_timeout=5)
    for _ in range(100):
        conn.client_send_raw(b"x" * 1000)
    assert conn.wire.reading_paused
    conn.fail(1001, "")
    with pytest.raises(ConnectionClosed):
        await conn.recv()
    await _until(lambda: conn.wire.lost, 1)
    assert conn.wire.calls == ["pause_reading", "resume_reading", "close"]


async def test_peer_that_ignores_the_close_frame():
    """对端不回 close 帧：等 close_timeout 就关 TCP"""
    conn = MemoryConnection(close_timeout=0.1)
    conn.client_flush = lambda: None
    start = time.monotonic()
    conn.fail(1001, "")
    for _ in range(5):
        conn.wire.feed(_frame(BINARY, b"still talking"))
    await _until(lambda: conn.wire.lost, 2)
    assert 0.08 < time.monotonic() - start < 1
    assert conn.wire.calls == ["close"]


async def test_stuck_transport_is_aborted():
    """close 帧堵在写缓冲里发不出去：到了 abort_timeout 强行断开"""
    conn = MemoryConnection(close_timeout=0.05, abort_timeout=0.3)
    conn.wire.stuck = True
    start = time.monotonic()
    conn.fail(1001, "")
    await asyncio.wait_for(conn.wait_closed(), 0.1)  # 不能再发了就算关了
    await _until(lambda: conn.wire.lost, 2)
    assert 0.25 < time.monotonic() - start < 1
    # 还堵着的时候不关：关了就不再读，对端没读的数据多时会收到 RST，丢掉 close 帧
    assert conn.wire.calls == ["abort"]


async def test_close_reason_is_cut_at_a_character():
    conn = MemoryConnection()
    conn.fail(4000, "字" * 60)
    assert conn.client_close_frame == (4000, "字" * 41)


@pytest.mark.parametrize("payload", [b"", b"\x03\xe8", b"\x0f\xa1bye"])
async def test_peer_closes_first(payload):
    """对端先关：之前的消息都交完，回一个 1000，关 TCP。不算本端断开的"""
    conn = MemoryConnection()
    conn.wire.feed(_frame(BINARY, b"last") + _frame(CLOSE, payload) + b"garbage")
    assert await conn.recv() == b"last"
    with pytest.raises(ConnectionClosed):
        await conn.recv()
    assert conn.closed
    assert conn.client_close_frame == (1000, "")
    conn.fail(1001, "")
    assert (conn.close_code, conn.protocol_error()) == (None, None)
    await _settle()
    assert conn.wire.lost


@pytest.mark.parametrize(
    ("payload", "code"),
    [
        (b"\x03", 1002),
        *(
            (struct.pack("!H", n), 1002)
            for n in (0, 999, 1004, 1005, 1006, 1015, 1016, 2999, 5000, 65535)
        ),
        (b"\x03\xe8\xff", 1007),
    ],
)
async def test_malformed_close_frame(payload, code):
    conn = MemoryConnection()
    conn.wire.feed(_frame(CLOSE, payload))
    with pytest.raises(ConnectionClosed):
        await conn.recv()
    assert conn.client_close_frame == (code, "")
    error = conn.protocol_error()
    assert isinstance(error, ProtocolError) and error.code == code


async def test_messages_before_a_disconnect_are_still_delivered():
    """客户端发完最后几条就断线：已经收到的照样交出去，之后才抛"""
    conn = MemoryConnection()
    for i in range(3):
        conn.client_send_raw(bytes([i]))
    conn.wire.feed(_frame(PING))  # 已经断了，pong 不用回
    conn.client_send_raw(b"after ping")
    conn.disconnect()
    assert conn.closed
    assert [await conn.recv() for _ in range(4)] == [b"\0", b"\1", b"\2", b"after ping"]
    with pytest.raises(ConnectionClosed):
        await conn.recv()


async def test_stop_receiving():
    conn = MemoryConnection()
    waiting = asyncio.ensure_future(conn.recv())
    await _settle()
    conn.stop_receiving()
    with pytest.raises(Draining):
        await waiting
    conn.client_send_raw(b"unread")
    with pytest.raises(Draining):
        await conn.recv()
    await conn.send(b"still sending")
    assert await conn.client_recv_raw() == b"still sending"
    conn.fail(1001, "")
    with pytest.raises(ConnectionClosed) as exc_info:
        await conn.recv()
    assert exc_info.type is ConnectionClosed


async def test_wait_closed():
    conn = MemoryConnection()
    waiting = [asyncio.ensure_future(conn.wait_closed()) for _ in range(3)]
    await _settle()
    waiting[0].cancel()
    await asyncio.wait([waiting[0]])
    assert not any(task.done() for task in waiting[1:])
    conn.disconnect()
    await asyncio.wait_for(asyncio.gather(*waiting[1:]), 1)
    await conn.wait_closed()


# ============ 建连接 ============


async def test_connection_lost_during_the_upgrade():
    """transport 已经没了：一直是关着的"""
    conn = core.WsConn(None, None, cast(Any, None), ping_interval=0.01)
    assert conn.closed
    for op in (conn.recv(), conn.send(b"x"), conn.drain()):
        with pytest.raises(ConnectionClosed):
            await op
    await conn.wait_closed()
    conn.fail(1001, "")
    assert conn.close_code is None
    conn.feed_eof()


async def test_constructor_checks():
    conn = MemoryConnection()
    with pytest.raises(RuntimeError, match="open already"):
        core.WsConn.__init__(conn, conn.wire, conn.wire, conn.wire.drain)
    with pytest.raises(ValueError, match="ping_interval"):
        MemoryConnection(ping_interval=0)
    with pytest.raises((OverflowError, TypeError, ValueError)):
        MemoryConnection(max_size=-1)
    with pytest.raises(AttributeError):
        del conn.unsent_replies
    with pytest.raises(TypeError):
        conn.unsent_replies = cast(Any, "x")
    with pytest.raises(TypeError):
        conn.recv(1, 2)  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        conn.recv(wait=1)  # type: ignore[call-arg]
    # 没初始化过的，和关着的一样
    blank = core.WsConn.__new__(core.WsConn)
    assert blank.closed
    blank.fail(1000, "")


# ============ 内存 ============


async def _whole_life(kind: int) -> None:
    conn = _open(MemoryConnection(ping_interval=60))
    receiving = asyncio.ensure_future(conn.next_message())
    closing = asyncio.ensure_future(conn.wait_closed())
    await _settle(2)
    conn.client_send_raw(_pack(["rpc", "x", {"a": [1, 2, 3]}]))
    await receiving
    conn.try_reply(["rsp", "ok"])
    await conn.send(b"push")
    if kind == 0:
        conn.fail(4001, "kicked")
    elif kind == 1:
        conn.client_close()
    elif kind == 2:
        conn.wire.feed(b"\xff\xff")
    receiving = asyncio.ensure_future(conn.next_message())
    await _settle()
    conn.disconnect()
    await asyncio.wait([receiving, closing])
    receiving.exception()


async def test_no_leaks():
    """反复建连接、用、以各种方式断开，对象个数不涨，也不留给 GC"""
    for i in range(40):
        await _whole_life(i % 4)
    gc.collect()
    gc.disable()
    try:
        before = len(gc.get_objects())
        tracemalloc.start()
        base = tracemalloc.take_snapshot()
        for i in range(200):
            await _whole_life(i % 4)
        await asyncio.sleep(0)
        gc.collect()
        grown = len(gc.get_objects()) - before
        kept = sum(
            s.size_diff
            for s in tracemalloc.take_snapshot().compare_to(base, "filename")
        )
    finally:
        tracemalloc.stop()
        gc.enable()
    assert grown < 100
    assert kept < 200_000


async def test_abandoned_connection_is_collected():
    """没断线就没人要了的连接（连同等在上面的任务）收得掉，定时器不拖着它"""
    conn = MemoryConnection(ping_interval=60)
    probe = weakref.ref(conn)
    waiting = asyncio.ensure_future(conn.recv())
    closing = asyncio.ensure_future(conn.wait_closed())
    await _settle()
    waiting.cancel()
    closing.cancel()
    await asyncio.wait([waiting, closing])
    del conn, waiting, closing
    gc.collect()
    assert probe() is None


async def test_waiting_task_is_kept_alive():
    """没人留着引用的任务在等消息：连接还在，它就不能被 GC 收走（asyncio 只弱引用任务）"""
    conn = MemoryConnection()
    got: list[Any] = []

    async def receive():
        got.append(await conn.recv())

    asyncio.ensure_future(receive())
    await _settle()
    gc.collect()
    conn.client_send_raw(b"x")
    await _until(lambda: got == [b"x"], 1)
