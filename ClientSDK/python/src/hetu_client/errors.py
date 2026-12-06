"""
异常与 WebSocket close 码。

Exceptions and WebSocket close codes.
"""

from __future__ import annotations

from typing import Any


class CloseCode:
    """
    WebSocket close 码，同 C# SDK 的 ``HeTuCloseCode``（服务端见 ``hetu/endpoint/connection.py``）。

    WebSocket close codes, same as ``HeTuCloseCode`` of the C# SDK.
    """

    NORMAL = 1000
    GOING_AWAY = 1001  # 服务端关服排空
    ABNORMAL = 1006  # 没收到 close 帧就断了
    INTERNAL_ERROR = 1011  # 服务端出错，可以退避重连
    KICKED = 4001  # 被顶号，不要自动重连
    REJECTED = 4002  # 请求被拒（客户端越界），不要自动重连


def is_terminal(code: int | None) -> bool:
    """
    是不是终态的 close 码：4000–4999 都由河图定义为终态，不应自动重连。

    Whether the close code is terminal (4000–4999): do not reconnect automatically.
    """
    return code is not None and 4000 <= code <= 4999


class HeTuError(Exception):
    """本包所有异常的基类。Base class of all exceptions in this package."""


class HandshakeError(HeTuError):
    """
    握手失败：服务端拒绝（层不一致、auth_key 不一致）、回复格式不对，或者握手完成前连接就断了。

    The handshake failed: rejected by the server, malformed reply, or closed early.
    """

    def __init__(self, message: str, close_code: int | None = None):
        super().__init__(message)
        self.close_code = close_code


class ConnectRefused(HandshakeError):
    """
    升级 WebSocket 之前被 HTTP 拒绝，比如 429：同一 IP 的匿名连接数或短连接额度用完。

    The HTTP upgrade was refused (e.g. 429: too many anonymous / short connections).
    """

    def __init__(self, status: int, retry_after: float | None = None):
        super().__init__(f"server refused the WebSocket upgrade: HTTP {status}")
        self.status = status
        self.retry_after = retry_after


class ConnectionClosed(HeTuError):
    """
    连接已断开。``code`` 是 close 码（没收到 close 帧时是 1006）。

    The connection is closed. ``code`` is the close code (1006 without a close frame).
    """

    def __init__(self, code: int | None, reason: str = ""):
        super().__init__(f"connection closed: {code} {reason}".rstrip())
        self.code = code
        self.reason = reason

    @property
    def terminal(self) -> bool:
        return is_terminal(self.code)

    @property
    def kicked(self) -> bool:
        return self.code == CloseCode.KICKED

    @property
    def rejected(self) -> bool:
        return self.code == CloseCode.REJECTED


class CallRejected(HeTuError):
    """
    调用被服务端软拒绝（rej 帧，比如限频 ``RATE_LIMITED``、守卫的 ``ClientReject``），连接保持。

    The call was rejected by a server guard (rej frame); the connection stays open.
    """

    def __init__(self, system: str, code: str):
        super().__init__(f"{system} rejected by server: {code}")
        self.system = system
        self.code = code


class CallFailed(HeTuError):
    """
    System 在服务端执行失败（err 帧）。只在服务端 DEBUG 模式下出现；release 模式服务端直接断开。

    The System failed on the server (err frame, DEBUG servers only).
    """

    def __init__(self, system: str, reason: str | None):
        super().__init__(f"{system} failed on server: {reason}")
        self.system = system
        self.reason = reason


class SubscribeFailed(HeTuError):
    """
    订阅被服务端判为非法（DEBUG 模式下的 ``["sub", "fail", ...]``；release 模式服务端直接断开）。

    The subscription was rejected as illegal (DEBUG servers only).
    """

    def __init__(self, component: str, info: Any):
        super().__init__(f"subscribe {component} failed on server: {info}")
        self.component = component
        self.info = info
