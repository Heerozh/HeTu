"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com

`RedisBackendClient` 的读写接到 C++ 内核的连接池（`core.Pool`，native/src/net.cpp）上要做的事：看能不能用、建连接、
握手。排队、收发、超时、断线都在 C++ 里。

连接一律用 RESP2，不发 HELLO。依赖的 redis-py 内部接口由 tests/test_native_net.py 钉住。
"""

import asyncio
import socket
from collections.abc import Mapping
from functools import partial
from typing import TYPE_CHECKING, Any, cast

from redis._parsers import BaseParser
from redis.asyncio.connection import Connection, parse_url
from redis.exceptions import (
    AuthenticationWrongNumberOfArgsError,
    InvalidResponse,
)
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from ....common.stats import STATS
from ....i18n import _
from ....native import core, why_not

if TYPE_CHECKING:
    from redis.asyncio import Redis

    from .pool import HeTuConnectionPool

# 数据库 URL 里内核认得的选项（`parse_url` 解析出来的名字）。别的都可能改变收发的行为，比如 retry_on_timeout、
# health_check_interval，碰到就整个走 redis-py，不能悄悄当没看见
_KNOWN_OPTIONS = frozenset(
    {
        "host",
        "port",
        "db",
        "username",
        "password",
        "client_name",
        "socket_timeout",
        "socket_connect_timeout",
        "socket_keepalive",
        "max_connections",
        "timeout",
        # 只影响 redis-py 自己怎么收、怎么解析
        "protocol",
        "socket_read_size",
    }
)


def why_unsupported(urls: list[str], raw_clustering: bool) -> str:
    """
    连着这些地址的客户端，在当前事件循环上用不了内核的连接池的原因。空串是能用。
    """
    if core is None:
        return why_not
    if raw_clustering:
        return "raw_clustering"
    loop = asyncio.get_running_loop()
    if not _has_add_reader(loop):
        return _("事件循环 {loop} 不支持 add_reader").format(loop=type(loop).__name__)
    for url in urls:
        options = parse_url(url)
        if "connection_class" in options:
            return url.partition("://")[0] + "://"
        if unknown := options.keys() - _KNOWN_OPTIONS:
            return _("URL 里有内核不支持的选项 {options}").format(
                options=", ".join(sorted(unknown))
            )
    return ""


def _has_add_reader(loop: asyncio.AbstractEventLoop) -> bool:
    """事件循环能不能监听套接字可读，试一下就知道。Windows 上 asyncio.run 默认的 Proactor 不能"""
    with socket.socket() as probe:
        try:
            loop.add_reader(probe, lambda: None)
        except NotImplementedError:
            return False
        loop.remove_reader(probe)
    return True


def open_pool(aio: Redis) -> Any:
    """按这个 redis-py 客户端的参数建 `core.Pool`，绑在当前事件循环上。连接用到时才建"""
    assert core is not None
    pool = cast("HeTuConnectionPool", aio.connection_pool)
    # 借一条没连上的连接取参数：没写的选项，它按当前版本的 redis-py 补上了默认值
    params = cast(Connection, pool.make_connection())
    return core.Pool(
        asyncio.get_running_loop(),
        partial(connect, params),
        f"{params.host}:{params.port}",
        pool.max_connections,
        pool.timeout,
        params.socket_timeout,
        STATS.pool_wait,
    )


async def connect(params: Connection) -> socket.socket:
    """建一条连接、握手，返回非阻塞的 socket。出错时的异常同 redis-py 建连接时的"""
    address = f"{params.host}:{params.port}"
    try:
        async with asyncio.timeout(params.socket_connect_timeout):
            sock = await _open_socket(params)
    except TimeoutError:
        raise RedisTimeoutError("Timeout connecting to server") from None
    except OSError as e:
        reason = f"{e.errno} connecting to {address}. {e.strerror}"
        raise RedisConnectionError(f"Error {reason}.") from e
    try:
        async with asyncio.timeout(params.socket_timeout):
            await _handshake(sock, params)
    except TimeoutError:
        sock.close()
        raise RedisTimeoutError(f"Timeout reading from {address}") from None
    except OSError as e:
        sock.close()
        reason = f"Error while handshaking with {address} : {e.args}"
        raise RedisConnectionError(reason) from e
    except BaseException:
        sock.close()
        raise
    return sock


async def _open_socket(params: Connection) -> socket.socket:
    loop = asyncio.get_running_loop()
    addresses = await loop.getaddrinfo(
        params.host, params.port, type=socket.SOCK_STREAM
    )
    error: OSError | None = None
    # 一个名字可能解析出几个地址（localhost 的 ::1 和 127.0.0.1），挨个试
    for family, type_, proto, _name, address in addresses:
        sock = socket.socket(family, type_, proto)
        try:
            sock.setblocking(False)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            if params.socket_keepalive:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
                options = cast(Mapping[int, int], params.socket_keepalive_options)
                for option, value in options.items():
                    sock.setsockopt(socket.IPPROTO_TCP, option, value)
            await loop.sock_connect(sock, address)
        except OSError as e:
            sock.close()
            error = e
        except BaseException:
            sock.close()
            raise
        else:
            return sock
    raise error or OSError(None, "no address found")


async def _handshake(sock: socket.socket, params: Connection) -> None:
    loop = asyncio.get_running_loop()

    async def command(*args: str | int) -> None:
        """发一条命令，回复只能是 +OK 这样的一行"""
        await loop.sock_sendall(sock, b"".join(params.pack_command(*args)))
        reply = b""
        while not reply.endswith(b"\r\n"):
            data = await loop.sock_recv(sock, 4096)
            if not data:
                raise RedisConnectionError("Connection closed by server.")
            reply += data
        text = reply[1:-2].decode("utf-8", "replace")
        if reply.startswith(b"-"):
            raise BaseParser.parse_error(text)
        if not reply.startswith(b"+"):
            raise InvalidResponse(f"Protocol Error: {reply!r}")

    if params.username or params.password:
        password = params.password or ""
        try:
            if params.username:
                await command("AUTH", params.username, password)
            else:
                await command("AUTH", password)
        except AuthenticationWrongNumberOfArgsError:
            # 前面的代理层不认带用户名的写法，同 redis-py：只发口令再试一次
            await command("AUTH", password)
    if params.client_name:
        await command("CLIENT", "SETNAME", params.client_name)
    if params.db:
        await command("SELECT", params.db)
    else:
        # 至少来回一次才算连上。前面有端口转发、代理层时，后面的 Redis 没起来 TCP 也连得通；不试一下，第一条命令
        # 就会断在半路，要是提交，就成了结果未知
        await command("PING")
