"""
单元测试用的假传输：只有 jsonb 一层的管线（没有握手层），测试代码扮演服务端，按脚本发帧。

Fake transport for unit tests: the test plays the server.
"""

from __future__ import annotations

import asyncio
from typing import Any

import msgspec
from hetu_client import ClientPipeline, HeTuClient, JsonbLayer, Observer


class FakeTransport:
    def __init__(self) -> None:
        self.sent: list[bytes] = []
        self._incoming: asyncio.Queue[bytes | str | None] = asyncio.Queue()
        self.close_code: int | None = None
        self.close_reason = ""
        self.closed_by_client: int | None = None
        self.sent_event = asyncio.Event()

    # Transport 协议
    async def send(self, data: bytes) -> None:
        if self.close_code is not None or self.closed_by_client is not None:
            raise ConnectionResetError("closed")
        self.sent.append(data)
        self.sent_event.set()

    async def receive(self) -> bytes | str | None:
        return await self._incoming.get()

    async def close(self, code: int = 1000) -> None:
        # 同 aiohttp：读循环卡在 receive() 时，close 先让那次 receive 返回（这时还没有 close 码），
        # 对端回了 close 帧才有 close 码
        if self.close_code is None and self.closed_by_client is None:
            self.closed_by_client = code
            self._incoming.put_nowait(None)
            await asyncio.sleep(0)
            self.close_code = code

    # 测试扮演服务端
    def push(self, message: list) -> None:
        self._incoming.put_nowait(msgspec.msgpack.encode(message))

    def push_text(self, text: str) -> None:
        self._incoming.put_nowait(text)

    def server_close(self, code: int, reason: str = "") -> None:
        self.close_code = code
        self.close_reason = reason
        self._incoming.put_nowait(None)

    def messages(self) -> list[Any]:
        return [msgspec.msgpack.decode(f) for f in self.sent]

    async def wait_sent(self, count: int) -> list[Any]:
        """等客户端一共发出 count 条，返回全部（已解码）"""
        while len(self.sent) < count:
            self.sent_event.clear()
            await asyncio.wait_for(self.sent_event.wait(), 5)
        return self.messages()


class RecordingObserver(Observer):
    def __init__(self) -> None:
        self.events: list[tuple] = []

    def on_sent(self, kind, target, nbytes):
        self.events.append(("sent", kind, target))

    def on_replied(self, kind, target, outcome, seconds, nbytes):
        self.events.append(("replied", kind, target, outcome))

    def on_synced(self, target, seconds):
        self.events.append(("synced", target))

    def on_pushed(self, component, sub_id, rows, nbytes):
        self.events.append(("pushed", component, sub_id, rows))

    def on_closed(self, code):
        self.events.append(("closed", code))


def make_client(observer: Observer | None = None) -> tuple[HeTuClient, FakeTransport]:
    transport = FakeTransport()
    client = HeTuClient.from_transport(
        transport, ClientPipeline([JsonbLayer()]), observer=observer
    )
    return client, transport


async def settle() -> None:
    """让读循环处理完已经排进来的帧"""
    for _ in range(5):
        await asyncio.sleep(0)
