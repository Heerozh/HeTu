"""
连接层：一条 WebSocket 连接上的握手、调用、订阅、推送，语义对齐 C# SDK 的 ``HeTuClientBase``。

协议见设计稿 docs/superpowers/specs/2026-12-06-python-client-sdk-design.md §4，行为见 §6、§7。

Connection layer: handshake, calls, subscriptions and pushes on one WebSocket.
"""

from __future__ import annotations

import asyncio
import collections
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol, Self

import aiohttp

from .errors import (
    CallFailed,
    CallRejected,
    CloseCode,
    ConnectionClosed,
    ConnectRefused,
    HandshakeError,
    SubscribeFailed,
)
from .observer import Observer
from .pipeline import ClientLayer, ClientPipeline, default_layers
from .subscription import (
    IndexSubscription,
    RowSubscription,
    SubscriptionTable,
    check_limit,
    query_group,
    range_key,
    row_key,
    table_key,
)

logger = logging.getLogger("hetu_client")

SYNC_ID_MAX = 2**31 - 1


class Transport(Protocol):
    """
    已经建立的 WebSocket。``receive`` 返回 bytes（二进制帧）、str（文本帧）或 None（连接已断）。

    An established WebSocket; ``receive`` returns bytes, str, or None once closed.
    """

    async def send(self, data: bytes) -> None: ...
    async def receive(self) -> bytes | str | None: ...
    async def close(self, code: int = CloseCode.NORMAL) -> None: ...
    @property
    def close_code(self) -> int | None: ...
    @property
    def close_reason(self) -> str: ...


class AiohttpTransport:
    """aiohttp 的 WebSocket 客户端。``own_session`` 是本连接自己建的 ClientSession，close 时一起关。"""

    def __init__(
        self,
        ws: aiohttp.ClientWebSocketResponse,
        own_session: aiohttp.ClientSession | None = None,
    ) -> None:
        self._ws = ws
        self._own_session = own_session
        self._reason = ""

    async def send(self, data: bytes) -> None:
        await self._ws.send_bytes(data)

    async def receive(self) -> bytes | str | None:
        msg = await self._ws.receive()
        if msg.type is aiohttp.WSMsgType.BINARY:
            return msg.data
        if msg.type is aiohttp.WSMsgType.TEXT:
            return msg.data
        if msg.type is aiohttp.WSMsgType.CLOSE:
            self._reason = str(msg.extra or "")
        return None  # CLOSE / CLOSING / CLOSED / ERROR

    async def close(self, code: int = CloseCode.NORMAL) -> None:
        try:
            await self._ws.close(code=code)
        finally:
            if self._own_session is not None:
                await self._own_session.close()

    @property
    def close_code(self) -> int | None:
        return self._ws.close_code

    @property
    def close_reason(self) -> str:
        return self._reason


@dataclass(eq=False)
class _Waiter:
    """回复队列里的一个位置。回复没有请求 id，按发送顺序对应；超时、取消都不撤位置（§6.2）"""

    kind: str
    target: str
    future: asyncio.Future
    sent_at: float = 0.0
    # 订阅：(查询键, "row" / "index")
    sub: tuple[tuple, str] | None = None
    # 等推送的调用
    push: _PushCall | None = None


@dataclass(eq=False)
class _PushCall:
    """等推送的调用（rpcs）：rsp 与 sync 都到了才完成，谁先到都行"""

    sync_id: int
    system: str
    future: asyncio.Future
    sent_at: float = 0.0
    response: Any = None
    rsp_arrived: bool = False
    synced: bool = False


class HeTuClient:
    """
    一条连接。用 :func:`connect` 建；``from_transport`` 给测试和自定义传输用（传输要已握手完）。

    One connection. Create it with :func:`connect`.
    """

    def __init__(
        self,
        transport: Transport,
        pipeline: ClientPipeline,
        *,
        observer: Observer | None = None,
        name: str | None = None,
    ) -> None:
        self._transport = transport
        self._pipe = pipeline
        self._observer = observer or Observer()
        self.name = name
        self._loop = asyncio.get_running_loop()
        self._send_lock = asyncio.Lock()
        self._replies: collections.deque[_Waiter] = collections.deque()
        self._push_calls: dict[int, _PushCall] = {}
        self._sync_seq = 0
        self._subs = SubscriptionTable(self)
        self._closed = self._loop.create_future()
        self._reader: asyncio.Task | None = None
        self.close_code: int | None = None
        self.close_reason = ""
        # 主动 close 了：之后的断开都按正常关闭（1000）算，新的请求不再发
        self._closing = False
        self.frames_sent = 0
        self.bytes_sent = 0
        self.frames_received = 0
        self.bytes_received = 0

    @classmethod
    def from_transport(
        cls,
        transport: Transport,
        pipeline: ClientPipeline,
        *,
        observer: Observer | None = None,
        name: str | None = None,
    ) -> HeTuClient:
        """用已握手的传输建连接并开始读。Build a client on a handshaken transport."""
        client = cls(transport, pipeline, observer=observer, name=name)
        client._reader = client._loop.create_task(
            client._read_loop(), name=f"hetu_client.reader:{name or id(client)}"
        )
        return client

    # ------------------------------------------------------------ 状态

    @property
    def closed(self) -> bool:
        return self.close_code is not None

    async def wait_closed(self) -> int:
        """等到连接断开，返回 close 码。Wait until closed; returns the close code."""
        return await asyncio.shield(self._closed)

    async def close(self) -> None:
        """主动关闭（1000），等读循环收尾。可以重复调用。Close and wait for teardown."""
        self._closing = True
        try:
            await self._transport.close(CloseCode.NORMAL)
        except Exception:  # 关闭时 socket 已坏，收尾照样做
            logger.debug("[hetu_client] close 出错", exc_info=True)
        if self._reader is not None:
            await asyncio.wait([self._reader])
        self._finish(CloseCode.NORMAL, "")

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    # ------------------------------------------------------------ 调用

    async def call_system(self, system: str, *args: Any, timeout: float | None = None):
        """
        调用 System / Endpoint，返回回复的内容。rej → ``CallRejected``，err → ``CallFailed``，
        断开 → ``ConnectionClosed``，超时 → ``TimeoutError``（位置不撤，迟到的回复丢掉）。

        Call a System / Endpoint and return its response payload.
        """
        waiter = await self._request("rpc", system, ["rpc", system, *args])
        return await self._wait(waiter.future, timeout)

    async def call_system_await_push(
        self, system: str, *args: Any, timeout: float | None = None
    ):
        """
        等推送的调用（rpcs）：返回时，这次调用引起的、本连接订阅的推送都已经合并进本地数据。断开时已收到
        回复的按成功返回（提交确定发生了）。和订阅本身一样是尽力而为：服务端负载过高时，推送仍可能晚于它返回。

        Like call_system, but returns only after the pushes the call caused arrived.
        Best effort, like subscriptions: under heavy server load a push can still arrive
        after it returns.
        """
        self._sync_seq = 1 if self._sync_seq >= SYNC_ID_MAX else self._sync_seq + 1
        call = _PushCall(self._sync_seq, system, self._loop.create_future())
        await self._request(
            "rpcs", system, ["rpcs", call.sync_id, system, *args], push=call
        )
        return await self._wait(call.future, timeout)

    async def send_raw(
        self, message: list, *, expect_reply: bool, timeout: float | None = None
    ) -> Any:
        """
        原样发一条消息，绕过本地校验，只给测试和排查用。``expect_reply`` 为真时按顺序等一条回复并原样返回。

        Send a raw message (tests / debugging only).
        """
        target = str(message[1]) if len(message) > 1 else ""
        if not expect_reply:
            await self._request("raw", target, message, reply=False)
            return None
        waiter = await self._request("raw", target, message)
        return await self._wait(waiter.future, timeout)

    # ------------------------------------------------------------ 订阅

    async def watch_row(
        self,
        component: str,
        index: str,
        value: Any,
        *,
        group: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> RowSubscription | None:
        """
        订阅 ``index == value`` 的第一行，之后盯这一行的 id。没有匹配返回 None（之后建出来也不会自动订上）。

        Watch the first row matching ``index == value``; None if there is none.
        """
        group = query_group(index, group)
        key = row_key(component, index, value, group)
        message = ["sub", component, "get", index, value]
        if group:
            message.append(group)
        return await self._watch(key, "row", component, message, timeout)

    async def watch_range(
        self,
        component: str,
        index: str,
        left: Any,
        right: Any,
        limit: int,
        *,
        desc: bool = False,
        force: bool = True,
        group: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> IndexSubscription | None:
        """
        订阅索引区间。``force`` 为假且当前为空时返回 None。

        Watch an index range; None if empty and ``force`` is false.
        """
        check_limit(limit)
        group = query_group(index, group)
        key = range_key(component, index, left, right, limit, desc, group)
        message = ["sub", component, "range", index, left, right, limit, desc, force]
        if group:
            message.append(group)
        return await self._watch(key, "index", component, message, timeout)

    async def watch_table(
        self, component: str, *, timeout: float | None = None
    ) -> IndexSubscription | None:
        """
        订阅整张表（组件要声明 ``table_sub=True``）。没权限、没声明、超行数返回 None。

        Watch a whole table (the component must declare ``table_sub=True``).
        """
        message = ["sub", component, "table"]
        return await self._watch(
            table_key(component), "index", component, message, timeout
        )

    async def _watch(self, key, kind, component, message, timeout) -> Any:
        core = self._subs.lookup(key)
        if core is not None:
            return core.attach()
        waiter = await self._request("sub", component, message, sub=(key, kind))
        try:
            return await self._wait(waiter.future, timeout)
        except TimeoutError, asyncio.CancelledError:
            # 回复刚到、任务就被取消：句柄已经建了，没人拿得到，放掉
            fut = waiter.future
            if fut.done() and not fut.cancelled() and fut.exception() is None:
                handle = fut.result()
                if handle is not None:
                    handle.dispose()
            raise

    # ------------------------------------------------------------ 发送

    async def _request(
        self,
        kind: str,
        target: str,
        message: list,
        *,
        sub: tuple[tuple, str] | None = None,
        push: _PushCall | None = None,
        reply: bool = True,
    ) -> _Waiter:
        """
        编码、登记、写 socket，三步在发送锁里做：加密的 nonce 和 zlib 的流都在编码时前进，帧必须按编码的
        顺序上线路；登记在写之前，回复才不会比登记先到。编码失败直接抛，不占位置
        """
        async with self._send_lock:
            if self.closed or self._closing:
                raise ConnectionClosed(
                    self.close_code or CloseCode.NORMAL, self.close_reason
                )
            frame = self._pipe.encode(message)
            waiter = _Waiter(
                kind, target, self._loop.create_future(), sub=sub, push=push
            )
            waiter.sent_at = self._loop.time()
            if reply:
                self._replies.append(waiter)
            if sub is not None:
                self._subs.in_flight += 1
            if push is not None:
                push.sent_at = waiter.sent_at
                self._push_calls[push.sync_id] = push
            try:
                await self._send_frame(frame, kind, target)
            except ConnectionClosed:
                # 写不出去：调用方直接拿到这个异常，不会再等。位置照旧留着由读循环收尾，future 撤掉，
                # 收尾时就不会往没人等的 future 里塞异常（asyncio 会报 never retrieved）
                waiter.future.cancel()
                if push is not None:
                    push.future.cancel()
                raise
        return waiter

    async def _send_frame(self, frame: bytes, kind: str, target: str) -> None:
        try:
            await self._transport.send(frame)
        except Exception as e:
            # 写不出去只能是连接在断：队列里的等待者由读循环收尾
            raise ConnectionClosed(self._lost_code(), str(e)) from e
        self.frames_sent += 1
        self.bytes_sent += len(frame)
        self._notify("on_sent", kind, target, len(frame))

    async def _send_unsubs(self, table: SubscriptionTable) -> None:
        """订阅表叫的：在发送锁里取走该发的退订再发（有 sub 在途时取不到）"""
        async with self._send_lock:
            if self.closed or self._closing:
                return
            for sub_id, component in table.take_unsubs():
                frame = self._pipe.encode(["unsub", sub_id])
                try:
                    await self._send_frame(frame, "unsub", component)
                except ConnectionClosed:
                    return

    @staticmethod
    async def _wait(fut: asyncio.Future, timeout: float | None) -> Any:
        if timeout is None:
            return await fut
        async with asyncio.timeout(timeout):
            return await fut

    # ------------------------------------------------------------ 接收

    async def _read_loop(self) -> None:
        code: int | None = None
        reason = ""
        try:
            while True:
                raw = await self._transport.receive()
                if raw is None:
                    break
                if isinstance(raw, str):
                    continue  # 只有 motd 会回文本帧
                self.frames_received += 1
                self.bytes_received += len(raw)
                self._dispatch(self._pipe.decode(raw), len(raw))
        except asyncio.CancelledError:
            raise
        except Exception as e:  # 解不开（流不同步、被篡改）、服务端乱回：断开
            code, reason = CloseCode.ABNORMAL, f"{type(e).__name__}: {e}"
            logger.exception("[hetu_client] 读循环出错，断开：%s", reason)
        finally:
            if code is None:
                code = self._lost_code()
                reason = "" if self._closing else self._transport.close_reason
            self._finish(code, reason)
            # 服务端断开的也关一下：释放自己建的 ClientSession。已经关了的什么也不做
            try:
                await self._transport.close(CloseCode.NORMAL)
            except Exception:
                logger.debug("[hetu_client] 收尾关闭出错", exc_info=True)

    def _dispatch(self, msg: Any, nbytes: int) -> None:
        if not isinstance(msg, list) or not msg:
            raise ValueError(f"unexpected message: {msg!r:.100}")
        kind = msg[0]
        if kind == "updt":
            core = self._subs.on_update(msg[1], msg[2])
            if core is not None:
                self._notify("on_pushed", core.component, msg[1], len(msg[2]), nbytes)
        elif kind == "sync":
            self._on_sync(msg[1])
        elif kind in ("rsp", "rej", "err", "sub"):
            if not self._replies:
                raise ValueError(f"reply without a request: {msg!r:.100}")
            self._on_reply(self._replies.popleft(), msg, nbytes)
        else:
            logger.warning("[hetu_client] 不认识的消息：%r", msg[:2])

    def _on_reply(self, waiter: _Waiter, msg: list, nbytes: int) -> None:
        seconds = self._loop.time() - waiter.sent_at
        # 等的一方已经超时或取消（等推送的调用等的是 push.future）
        late = (waiter.push.future if waiter.push else waiter.future).cancelled()
        kind = msg[0]
        if waiter.kind == "raw":
            outcome = "ok"
            self._resolve(waiter.future, result=msg)
        elif waiter.kind == "sub":
            assert waiter.sub is not None
            key, sub_kind = waiter.sub
            self._subs.sub_settled()
            if kind != "sub":
                raise ValueError(f"expected a sub reply, got {msg!r:.100}")
            if msg[1] == "fail":
                outcome = "failed"
                self._resolve(waiter.future, exc=SubscribeFailed(waiter.target, msg[2]))
            else:
                handle = self._subs.on_reply(
                    key, sub_kind, waiter.target, msg, not late
                )
                outcome = "ok" if msg[1] is not None else "null"
                self._resolve(waiter.future, result=handle)
        else:
            outcome, result, exc = self._call_result(waiter.target, msg)
            if waiter.push is not None:
                self._on_push_reply(waiter.push, outcome, result, exc)
            else:
                self._resolve(waiter.future, result=result, exc=exc)
        self._notify(
            "on_replied", waiter.kind, waiter.target, "late" if late else outcome,
            seconds, nbytes,
        )  # fmt: skip

    @staticmethod
    def _call_result(system: str, msg: list) -> tuple[str, Any, Exception | None]:
        kind = msg[0]
        if kind == "rsp":
            return "ok", msg[1] if len(msg) > 1 else None, None
        if kind == "rej":
            code = msg[2] if len(msg) > 2 else "REJECTED"
            return "rejected", None, CallRejected(system, code)
        if kind == "err":
            return "failed", None, CallFailed(system, msg[2] if len(msg) > 2 else None)
        raise ValueError(f"expected a call reply, got {msg!r:.100}")

    def _on_push_reply(self, call: _PushCall, outcome, result, exc) -> None:
        if exc is not None:
            # rej / err：没有提交，服务端不发 sync
            self._push_calls.pop(call.sync_id, None)
            self._resolve(call.future, exc=exc)
            return
        call.response = result
        call.rsp_arrived = True
        if call.synced:
            self._complete_push(call)

    def _on_sync(self, sync_id: Any) -> None:
        call = self._push_calls.get(sync_id) if isinstance(sync_id, int) else None
        if call is None:
            return  # 已因 rej / err 结束
        call.synced = True
        self._notify("on_synced", call.system, self._loop.time() - call.sent_at)
        if call.rsp_arrived:
            self._complete_push(call)

    def _complete_push(self, call: _PushCall) -> None:
        if self._push_calls.get(call.sync_id) is call:
            del self._push_calls[call.sync_id]
        self._resolve(call.future, result=call.response)

    @staticmethod
    def _resolve(
        fut: asyncio.Future, *, result: Any = None, exc: Exception | None = None
    ):
        if fut.done():
            return  # 等的一方已经超时或取消
        if exc is not None:
            fut.set_exception(exc)
        else:
            fut.set_result(result)

    def _lost_code(self) -> int:
        """
        连接断了用哪个 close 码。主动 close 的算正常关闭：aiohttp 在读循环卡在 receive() 时 close，先让那次
        receive 返回，这时还没握完关闭、没有 close 码，照 transport 的会报成 1006
        """
        if self._closing:
            return CloseCode.NORMAL
        return self._transport.close_code or CloseCode.ABNORMAL

    def _finish(self, code: int, reason: str) -> None:
        """连接断了（只做一次）：收尾所有等待者、订阅"""
        if self.close_code is not None:
            return
        self.close_code = code
        self.close_reason = reason
        # 已收到 rsp 的等推送调用按成功完成：提交确定发生了
        for call in list(self._push_calls.values()):
            if call.rsp_arrived:
                self._resolve(call.future, result=call.response)
            else:
                self._resolve(call.future, exc=ConnectionClosed(code, reason))
        self._push_calls.clear()
        while self._replies:
            waiter = self._replies.popleft()
            if waiter.push is None:
                self._resolve(waiter.future, exc=ConnectionClosed(code, reason))
        self._subs.close_all()
        if not self._closed.done():
            self._closed.set_result(code)
        self._notify("on_closed", code)

    def _notify(self, hook: str, *args: Any) -> None:
        try:
            getattr(self._observer, hook)(*args)
        except Exception:  # 钩子出错不影响连接
            logger.exception("[hetu_client] observer.%s 出错", hook)


# ---------------------------------------------------------------- 建连接


class _Connecting:
    """:func:`connect` 的返回值：既能 await，也能 async with（同 aiohttp 的 ws_connect）"""

    def __init__(self, coro_factory: Callable[[], Any]) -> None:
        self._factory = coro_factory
        self._client: HeTuClient | None = None

    def __await__(self):
        return self._factory().__await__()

    async def __aenter__(self) -> HeTuClient:
        client = await self._factory()
        self._client = client
        return client

    async def __aexit__(self, *exc: object) -> None:
        if self._client is not None:
            await self._client.close()


def connect(
    url: str,
    *,
    auth_key: str | bytes | None = None,
    layers: list[ClientLayer] | None = None,
    observer: Observer | None = None,
    session: aiohttp.ClientSession | None = None,
    headers: Mapping[str, str] | None = None,
    connect_timeout: float | None = 30.0,
    name: str | None = None,
) -> _Connecting:
    """
    连到 ``url``（``ws://host:port/hetu/<instance>``）并握手。``layers`` 缺省是
    ``default_layers(auth_key)``，给了就用它。HTTP 拒绝 → ``ConnectRefused``，握手失败 →
    ``HandshakeError``，超时 → ``TimeoutError``。

    ``session`` 是多条连接共用的 ``aiohttp.ClientSession``。aiohttp 缺省每个 session 最多 100 条
    连接，WebSocket 也占名额，满了之后新的连接一直等到超时：开很多连接时用
    ``aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0))``。

    Connect to ``url`` and handshake. A shared ``session`` should use
    ``aiohttp.TCPConnector(limit=0)``: aiohttp caps a session at 100 connections by default,
    WebSockets included, and further connects wait until they time out.
    """

    async def open_() -> HeTuClient:
        own = session is None
        http = aiohttp.ClientSession() if own else session
        assert http is not None
        ws: aiohttp.ClientWebSocketResponse | None = None
        try:
            async with asyncio.timeout(connect_timeout):
                try:
                    ws = await http.ws_connect(
                        url,
                        headers=headers,
                        compress=0,
                        max_msg_size=0,
                        autoping=True,
                    )
                except aiohttp.WSServerHandshakeError as e:
                    raise ConnectRefused(e.status, _retry_after(e.headers)) from e
                transport = AiohttpTransport(ws, http if own else None)
                pipe = ClientPipeline(
                    layers if layers is not None else default_layers(auth_key)
                )
                hello = pipe.hello()
                await transport.send(hello)
                reply = await transport.receive()
                if not isinstance(reply, bytes):
                    raise HandshakeError(
                        "connection closed during handshake", transport.close_code
                    )
                pipe.handshake(reply)
        except BaseException as e:
            if ws is not None:
                await ws.close()
            if own:
                await http.close()
            limit = http.connector.limit if http.connector is not None else 0
            if isinstance(e, TimeoutError) and not own and limit:
                # 共用 session 的连接名额满了时 ws_connect 只是干等，超时看不出原因
                raise TimeoutError(
                    f"connect timed out; the shared ClientSession allows at most {limit} "
                    "connections (WebSockets count too): use "
                    "aiohttp.TCPConnector(limit=0) for many connections"
                ) from e
            raise
        client = HeTuClient.from_transport(
            transport, pipe, observer=observer, name=name
        )
        # 握手的两帧也算进总量（同 C#：第二期的探活按收到的帧数判断，握手回复也算一帧）。读任务还没跑起来
        client.frames_sent, client.bytes_sent = 1, len(hello)
        client.frames_received, client.bytes_received = 1, len(reply)
        return client

    return _Connecting(open_)


def _retry_after(headers: Any) -> float | None:
    try:
        value = headers.get("Retry-After") if headers else None
        return float(value) if value is not None else None
    except TypeError, ValueError:
        return None
