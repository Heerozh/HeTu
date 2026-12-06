"""
河图（HeTu）的 Python 客户端：asyncio + aiohttp，一个进程开多条连接。

HeTu Python client (asyncio + aiohttp). See README.md.
"""

from .client import AiohttpTransport, HeTuClient, Transport, connect
from .errors import (
    CallFailed,
    CallRejected,
    CloseCode,
    ConnectionClosed,
    ConnectRefused,
    HandshakeError,
    HeTuError,
    SubscribeFailed,
    is_terminal,
)
from .observer import Observer
from .pipeline import (
    ClientLayer,
    ClientPipeline,
    CryptoLayer,
    JsonbLayer,
    ZlibLayer,
    default_layers,
    layers_from_config,
)
from .subscription import IndexSubscription, RowSubscription

__all__ = [
    "AiohttpTransport",
    "CallFailed",
    "CallRejected",
    "ClientLayer",
    "ClientPipeline",
    "CloseCode",
    "ConnectRefused",
    "ConnectionClosed",
    "CryptoLayer",
    "HandshakeError",
    "HeTuClient",
    "HeTuError",
    "IndexSubscription",
    "JsonbLayer",
    "Observer",
    "RowSubscription",
    "SubscribeFailed",
    "Transport",
    "ZlibLayer",
    "connect",
    "default_layers",
    "is_terminal",
    "layers_from_config",
]
