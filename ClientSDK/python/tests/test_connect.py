"""
connect() 本身：HTTP 拒绝、握手中途断开、超时。对端是本地的 aiohttp 服务器（只做 WebSocket 升级，不是 HeTu），
真服务器上的握手由 HeTu 的端到端测试覆盖。
"""

import socket
from collections.abc import AsyncIterator, Awaitable, Callable

import aiohttp
import hetu_client
import msgspec
import pytest
from aiohttp import web

Handler = Callable[[web.Request], Awaitable[web.StreamResponse]]


@pytest.fixture
async def serve() -> AsyncIterator[Callable[[Handler], Awaitable[str]]]:
    """serve(handler) 起一个本地服务器，返回 ws://127.0.0.1:<端口>/hetu/test"""
    runners: list[web.AppRunner] = []

    async def start(handler: Handler) -> str:
        app = web.Application()
        app.router.add_get("/hetu/test", handler)
        runner = web.AppRunner(app)
        await runner.setup()
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        await web.SockSite(runner, sock).start()
        runners.append(runner)
        return f"ws://127.0.0.1:{sock.getsockname()[1]}/hetu/test"

    yield start
    for runner in runners:
        await runner.cleanup()


async def _accept(request: web.Request) -> web.WebSocketResponse:
    """接受升级，收到什么都不回"""
    ws = web.WebSocketResponse()
    await ws.prepare(request)
    async for _ in ws:
        pass
    return ws


async def test_refused_upgrade_reports_status_and_retry_after(serve):
    async def refuse(request: web.Request) -> web.Response:
        return web.Response(status=429, headers={"Retry-After": "7"})

    url = await serve(refuse)
    with pytest.raises(hetu_client.ConnectRefused) as refused:
        await hetu_client.connect(url)
    assert refused.value.status == 429
    assert refused.value.retry_after == 7.0


async def test_server_closing_during_handshake_is_a_handshake_error(serve):
    async def reject(request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive()  # hello
        await ws.close(code=4002)
        return ws

    url = await serve(reject)
    with pytest.raises(hetu_client.HandshakeError) as failed:
        await hetu_client.connect(url)
    assert failed.value.close_code == 4002


async def test_silent_server_times_out(serve):
    url = await serve(_accept)
    with pytest.raises(TimeoutError):
        await hetu_client.connect(url, connect_timeout=0.3)


async def test_timeout_on_a_full_shared_session_names_the_pool_limit(serve):
    url = await serve(_accept)
    connector = aiohttp.TCPConnector(limit=1)
    async with aiohttp.ClientSession(connector=connector) as http:
        first = await http.ws_connect(url)  # 占满唯一的名额
        with pytest.raises(TimeoutError, match=r"limit=0"):
            await hetu_client.connect(url, session=http, connect_timeout=0.3)
        await first.close()


async def test_refused_port_raises_os_error():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))  # 只绑不监听：关掉之后这个端口上没人
        port = sock.getsockname()[1]
    with pytest.raises(OSError):  # aiohttp 的 ClientConnectorError，原样抛出
        await hetu_client.connect(f"ws://127.0.0.1:{port}/hetu/test", connect_timeout=5)


async def test_handshake_frames_count_toward_the_totals(serve):
    # 握手的两帧也算进总量（同 C#：第二期的探活按收到的帧数判断，握手回复也算一帧）
    reply = msgspec.msgpack.encode([])  # 只有 jsonb 一层：没有要握手的层

    async def handshake(request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive()
        await ws.send_bytes(reply)
        async for _ in ws:
            pass
        return ws

    url = await serve(handshake)
    client = await hetu_client.connect(url, layers=[hetu_client.JsonbLayer()])
    hello = msgspec.msgpack.encode([])
    assert (client.frames_sent, client.bytes_sent) == (1, len(hello))
    assert (client.frames_received, client.bytes_received) == (1, len(reply))
    await client.close()
