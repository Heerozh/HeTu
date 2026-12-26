"""
ws 连接的接口。HeTu 处理连接的代码（`serve_connection`、`client_handler`、`send_loop`）只经它收发，
不直接碰 Web 框架，由适配层实现（`adapters/aiohttp_app.py` 的 `AiohttpWsConnection`）。
设计稿 docs/superpowers/specs/2026-11-14-aiohttp-migration-design.md §5.3。

@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024-2026, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com

WebSocket connection interface used by HeTu's connection handling, implemented by the
web framework adapter.
"""

import itertools
from collections.abc import Awaitable
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from ..native import core


class ConnectionClosed(Exception):
    """
    对端已断开，或本端已经 fail 了连接，收发不了了。

    The peer is gone or the connection was failed locally.
    """


class Draining(ConnectionClosed):
    """
    服务器在关服排空（第 4b 步），这条连接不再收新消息：适配层要求停止接收之后，`recv` 抛它。连接还
    开着，发送照常，排在前面的回复发完之后由发送循环断开。不认识它的地方当成 ConnectionClosed 处理
    也安全：停下来、不再收。

    The server is draining: stop receiving, keep sending queued replies.
    """


class ProtocolError(Exception):
    """
    对端违反了 WebSocket 协议（帧格式错、消息超长等）。code 是断开它用的 close 码。

    The peer violated the WebSocket protocol; ``code`` is the close code used.
    """

    def __init__(self, code: int, reason: str) -> None:
        super().__init__(reason)
        self.code = code


class WsConnection(Protocol):
    """
    一个已经完成 ws 握手（HTTP upgrade）的连接。

    - `recv`：收一整条消息（分片已经重组），原样交出：文本帧是 str、二进制帧是 bytes；给了 timeout 时超时返回
      None。握手用它。
    - `start`：握完手调一次，之后的消息由 codec 编解码。calls 是直通 RPC 要用到的东西（见 receiver.py 的
      `direct_calls`），None 就不直通。
    - `next_message`：收下一条消息，已经解开的，是个非空的 list。文本帧、空帧不解，原样交出（str、b""），由调用方
      拒绝。解不开、不是 list、是空的，抛 `ValueError`。能直通的 RPC 当场做完、回复，不交出来；其中有一次抛了异常就
      返回 None（日志已经记了），由调用方断开。
    - 收的两个方法同一时刻只能有一个在等。要求停止接收（关服排空）之后抛 `Draining`，正在等的也醒来抛它；没读的
      消息不再交出去。本端 fail 之后马上抛 `ConnectionClosed`；对端断开的，先把已经收到的交完再抛。
    - `send`：发一条编好的消息，str 发文本帧、bytes 发二进制帧，写缓冲堵着就等它疏通。连接已断开或已 fail 时抛
      `ConnectionClosed`。
    - `drain`：等写缓冲疏通，没堵就马上返回。连接已断开时抛 `ConnectionClosed`。
    - `try_reply`：前面排着的回复都写出去了（`unsent_replies` 是 0），写缓冲又没堵，就当场编码、写出一条回复，返回真；
      否则什么也不做、返回假，由调用方排队。回复没有请求 id，SDK 按先后对应，不能越过前面的。
    - `fail`：同步调用，立即生效：返回时 close 码就已经定下、close 帧已经写出。可以重复调用，只有第一次的 code 生效；
      保证在有限时间内断开，正卡在发送上的 send 也要在有限时间内醒来（抛 `ConnectionClosed`），不受对端配合与否影响。
    - `protocol_error`：对端违反协议的错误（帧格式错、消息超长等，见 `ProtocolError`），没有就返回 None。对端正常
      掉线、直接断开不算。

    A WebSocket connection whose opening handshake is done.
    """

    conn_id: str
    """本进程内唯一的连接编号（见 `next_conn_id`），连接相关的任务名、日志用它"""

    client_ip: str
    """客户端地址，已经按 PROXIES_COUNT、REAL_IP_HEADER 等配置解析过"""

    request: Any
    """框架的原始请求，放进 ctx.request（unsafe）"""

    unsent_replies: int
    """排进 push_queue、还没写出去的回复有几条，由 `PushQueue` 和发送循环增减"""

    @property
    def close_code(self) -> int | None:
        """
        本端先断开时第一次 `fail` 用的 close 码。还没 fail 过（还开着），或者 fail 之前已经发现对端断开了（对端关的、
        断网），是 None。按 IP 的短连接限制据此认出关服断开的连接（hetu/server/admission.py）
        """
        ...

    def recv(self, timeout: float | None = None) -> Awaitable[str | bytes | None]: ...

    def start(
        self, codec: core.Codec, calls: tuple[Any, ...] | None = None, /
    ) -> None: ...

    def next_message(self) -> Awaitable[Any]: ...

    def send(self, data: str | bytes, /) -> Awaitable[None]: ...

    def drain(self) -> Awaitable[None]: ...

    def try_reply(self, message: Any, /) -> bool: ...

    def fail(self, code: int, reason: str, /) -> None: ...

    def protocol_error(self) -> BaseException | None: ...


# 本进程的连接序号。不能用客户端给的值（原来用过 Sanic 的 request.id，它取自 X-Request-ID 头）：
# 两个连接同名时任务表互相覆盖，一个连接拆掉时会取消掉另一个连接的接收协程
_conn_seq = itertools.count(1)


def next_conn_id() -> str:
    """
    分配一个本进程内唯一的连接编号。适配层建 `WsConnection` 时调用。

    Allocate a connection id that is unique within this process.
    """
    return str(next(_conn_seq))
