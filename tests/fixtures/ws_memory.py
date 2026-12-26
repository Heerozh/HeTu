"""
内存里的 WebSocket 连接：服务端一侧是真的 `core.WsConn`，底下的 transport 是替身，不走网络、不起 Web 框架。客户端一侧用
websockets 库的协议实现，和我们的是两份独立的代码，服务端发的帧不合规当场就能看出来。

An in-memory WebSocket connection for tests: the real native connection on a fake transport.
"""

import asyncio
from collections.abc import Callable
from typing import Any

from websockets.exceptions import InvalidState
from websockets.frames import Frame, Opcode
from websockets.protocol import Protocol, Side, State

from hetu.native import core
from hetu.server.conn import next_conn_id

# 开始关闭之后，写缓冲一直堵着的过多久强行断开（秒），对应 aiohttp 适配层的 ABORT_TIMEOUT
ABORT_DELAY = 3.0


class MemoryWire:
    """
    aiohttp 的 transport 和协议对象的替身，合成一个，行为照它们的约定：断线的通知总是晚一轮事件循环；关闭时先把写缓冲
    发完；写缓冲堵没堵看 `writing_paused`，疏通时 `drain()` 醒来。
    """

    def __init__(self, deliver: Callable[[bytes], None]) -> None:
        self._loop = asyncio.get_running_loop()
        # 把服务端写的交给对端
        self.deliver = deliver
        # 断线时通知它，建好连接之后填
        self.conn: core.WsConn | None = None
        # 对端不读数据：写进来的都堵着，直到 abort
        self.stuck = False
        # 慢链路：每次写完要过这么多秒才发得出去
        self.delay = 0.0
        # 写出错了、断线的通知还没到：再写就抛异常
        self.broken = False
        self.writing_paused = False
        self.reading_paused = False
        self.closing = False
        self.lost = False
        # 有东西堵在写缓冲里了
        self.blocked = asyncio.Event()
        self.calls: list[str] = []
        # 堵在写缓冲里的；停读期间到了、还没交给连接的
        self.pending: list[bytes] = []
        self.unread: list[bytes] = []
        self._drained: asyncio.Future[None] | None = None

    # ---- transport ----

    def write(self, data: bytes) -> None:
        assert type(data) is bytes and data
        assert not self.closing, "已经开始关了还在写"
        if self.broken:
            raise RuntimeError("the handler is closed")  # 同 uvloop
        self.pending.append(data)
        if self.stuck or self.delay:
            self.writing_paused = True
            self.blocked.set()
            if self.delay:
                self._loop.call_later(self.delay, self.flush)
        else:
            self.flush()

    def flush(self) -> None:
        """写缓冲都发出去"""
        if self.lost:
            return
        pending, self.pending = self.pending, []
        for data in pending:
            self.deliver(data)
        self.writing_paused = False
        self.blocked.clear()
        self._wake_drain()
        if self.closing:
            self._loop.call_soon(self.connection_lost)

    def is_closing(self) -> bool:
        return self.closing or self.broken

    def close(self) -> None:
        self.calls.append("close")
        if self.closing:
            return
        self.closing = True
        if not self.pending:
            self._loop.call_soon(self.connection_lost)

    def abort(self) -> None:
        self.calls.append("abort")
        self.closing = True
        self.pending.clear()
        self._loop.call_soon(self.connection_lost)

    def connection_lost(self) -> None:
        """TCP 断了，通知连接"""
        if self.lost:
            return
        self.lost = self.closing = True
        self._wake_drain()
        assert self.conn is not None
        self.conn.feed_eof()

    # ---- 协议对象 ----

    def pause_reading(self) -> None:
        self.calls.append("pause_reading")
        self.reading_paused = True

    def resume_reading(self) -> None:
        self.calls.append("resume_reading")
        self.reading_paused = False
        self._loop.call_soon(self._feed_unread)

    async def drain(self) -> None:
        if self.lost or not self.writing_paused:
            return
        if self._drained is None or self._drained.done():
            self._drained = self._loop.create_future()
        await self._drained

    def _wake_drain(self) -> None:
        if self._drained is not None and not self._drained.done():
            self._drained.set_result(None)

    # ---- 对端发来的 ----

    def feed(self, data: bytes) -> None:
        self.unread.append(data)
        self._feed_unread()

    def _feed_unread(self) -> None:
        while self.unread and not self.reading_paused:
            data = self.unread.pop(0)
            if self.closing:  # transport 关了就不再读
                continue
            assert self.conn is not None
            assert self.conn.feed_data(data) == (False, b"")


class MemoryConnection(core.WsConn):
    """一条内存里的连接。`client_*` 是客户端一侧"""

    def __init__(self, client_ip: str = "10.0.0.1", **options: Any) -> None:
        self.wire = MemoryWire(self._client_received)
        options.setdefault("abort_timeout", ABORT_DELAY)
        super().__init__(self.wire, self.wire, self.wire.drain, **options)
        self.wire.conn = self
        self.conn_id = next_conn_id()
        self.client_ip = client_ip
        self.request: Any = None
        self.client = Protocol(Side.CLIENT, state=State.OPEN, max_size=None)
        # 客户端收到的消息：文本是 str，二进制是 bytes
        self.client_inbox: asyncio.Queue[Any] = asyncio.Queue()
        # 客户端收到的 pong 的内容
        self.client_pongs: list[bytes] = []

    def _client_received(self, data: bytes) -> None:
        self.client.receive_data(data)
        # 服务端发的帧都合规
        assert self.client.parser_exc is None, self.client.parser_exc
        for frame in self.client.events_received():
            assert isinstance(frame, Frame) and frame.fin
            if frame.opcode is Opcode.TEXT:
                self.client_inbox.put_nowait(bytes(frame.data).decode())
            elif frame.opcode is Opcode.BINARY:
                self.client_inbox.put_nowait(bytes(frame.data))
            elif frame.opcode is Opcode.PONG:
                self.client_pongs.append(bytes(frame.data))
        # 客户端自动回的 close、pong，晚一轮事件循环才到服务端
        asyncio.get_running_loop().call_soon(self.client_flush)

    def client_flush(self) -> None:
        for data in self.client.data_to_send():
            if data:
                self.wire.feed(data)

    def client_send_raw(self, data: str | bytes) -> None:
        """客户端发一条消息。已经在关了就发不出去"""
        try:
            if isinstance(data, str):
                self.client.send_text(data.encode())
            else:
                self.client.send_binary(data)
        except InvalidState:
            return
        self.client_flush()

    async def client_recv_raw(self, timeout: float = 5) -> Any:
        return await asyncio.wait_for(self.client_inbox.get(), timeout)

    def client_close(self, code: int = 1000, reason: str = "") -> None:
        self.client.send_close(code, reason)
        self.client_flush()

    @property
    def client_closed(self) -> bool:
        """客户端知道连接关了：收到了 close 帧，或者 TCP 断了"""
        return self.client.state is not State.OPEN or self.wire.lost

    @property
    def client_close_frame(self) -> tuple[int, str] | None:
        """客户端收到的 close 帧"""
        rcvd = self.client.close_rcvd
        return None if rcvd is None else (rcvd.code, rcvd.reason)

    def disconnect(self) -> None:
        """对端断开 TCP，没有 close 帧"""
        self.wire.connection_lost()
