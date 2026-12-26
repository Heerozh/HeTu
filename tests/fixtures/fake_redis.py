"""
由用例指挥的假 Redis：收到什么命令用例看得到，回什么、什么时候回、什么时候断开都由用例决定。

真 Redis 掐不准"命令到了、回复还没到"这种时刻，靠它把收发里的各种交错一步一步摆出来，不用 sleep 猜时间。
"""

import asyncio
import socket
import struct
import sys


class Peer:
    """客户端连上来的一条连接"""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.reader = reader
        self.writer = writer

    async def command(self, within: float | None = 10) -> list[bytes]:
        """等客户端的下一条命令，返回命令名和参数。最多等 within 秒，在后台一直应答的不要限时（None）"""
        async with asyncio.timeout(within):
            count = int((await self.reader.readline())[1:])
            args = []
            for _ in range(count):
                size = int((await self.reader.readline())[1:])
                args.append((await self.reader.readexactly(size + 2))[:-2])
            return args

    def reply(self, data: bytes) -> None:
        """发给客户端的原始字节，不一定是一条完整的回复"""
        self.writer.write(data)

    def close(self) -> None:
        """正常断开，客户端收到 EOF"""
        self.writer.close()

    def reset(self) -> None:
        """异常断开，客户端收到 RST"""
        sock = self.writer.get_extra_info("socket")
        linger = struct.pack("hh" if sys.platform == "win32" else "ii", 1, 0)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, linger)
        self.writer.transport.abort()

    def raw(self) -> socket.socket:
        """同一条连接的另一个 socket 对象：不经过事件循环，当场发数据、断开"""
        fd = self.writer.get_extra_info("socket").fileno()
        return socket.fromfd(fd, socket.AF_INET, socket.SOCK_STREAM)

    async def closed_by_client(self) -> bool:
        """客户端有没有关掉这条连接（最多等一会儿）。只在没有命令要收的时候用"""
        try:
            async with asyncio.timeout(5):
                return await self.reader.read(1) == b""
        except ConnectionError:
            return True
        except TimeoutError:
            return False


class FakeRedis:
    """
    shake_hands 时替用例回掉握手（最后一条是 PING），`accept` 拿到的是握完手的连接；否则一连上就交给用例。
    """

    def __init__(self, shake_hands: bool = True) -> None:
        self._shake_hands = shake_hands
        self._server: asyncio.Server | None = None
        self._incoming: asyncio.Queue[Peer] = asyncio.Queue()
        self._peers: list[Peer] = []
        self.port = 0

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]

    @property
    def url(self) -> str:
        return f"redis://127.0.0.1:{self.port}/0"

    @property
    def accepted(self) -> int:
        """一共连上来几条"""
        return len(self._peers)

    async def _serve(self, reader, writer) -> None:
        peer = Peer(reader, writer)
        self._peers.append(peer)
        if self._shake_hands:
            while await peer.command() != [b"PING"]:
                peer.reply(b"+OK\r\n")
            peer.reply(b"+PONG\r\n")
        self._incoming.put_nowait(peer)

    async def accept(self, within: float | None = 10) -> Peer:
        """等下一条连上来的连接，within 同 `Peer.command`"""
        async with asyncio.timeout(within):
            return await self._incoming.get()

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
        for peer in self._peers:
            peer.writer.transport.abort()
        # 让事件循环把断开处理完，不留给后面的用例
        await asyncio.sleep(0)
