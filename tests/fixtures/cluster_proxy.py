"""
挡在 Redis Cluster 各节点前面的 TCP 转发：让提交脚本的回复在路上出事，或者让节点拒绝执行、连不上。

真集群里"脚本执行完了、回复还没到"这一刻从外面掐不准，靠它卡住：EVALSHA 原样发给节点，等节点的回复到了
转发手里（脚本一定已经执行完）才停下来，由用例决定怎么处置，不用 sleep 猜时间。
"""

import asyncio
from collections import deque
from collections.abc import Iterable
from functools import partial

from redis.asyncio.cluster import RedisCluster


class HeldReply:
    """被转发扣在手里的一条提交回复"""

    def __init__(self) -> None:
        self._arrived = asyncio.Event()
        self._deliver: asyncio.Future[bool] = asyncio.get_running_loop().create_future()

    async def executed(self) -> None:
        """等到节点的回复到了转发手里：脚本已经执行完，客户端还什么都没收到"""
        async with asyncio.timeout(10):
            await self._arrived.wait()

    @property
    def was_executed(self) -> bool:
        return self._arrived.is_set()

    def deliver(self) -> None:
        """照常交给客户端"""
        self._decide(True)

    def cut(self) -> None:
        """回复丢掉，断开客户端的这条连接"""
        self._decide(False)

    def _decide(self, deliver: bool) -> None:
        # 客户端自己先断开了的话，转发那边已经不等了
        if not self._deliver.done():
            self._deliver.set_result(deliver)

    async def decided_(self) -> bool:
        """转发用：回复到了，等用例处置。返回要不要交给客户端"""
        self._arrived.set()
        return await self._deliver


class ClusterProxy:
    """
    平时原样转发。只认 EVALSHA（提交脚本），用例的 payload 都很小，一次读得完。

    commits 是真的发给了节点的 EVALSHA 条数。
    """

    def __init__(self) -> None:
        self.commits = 0
        self._hold: HeldReply | None = None
        self._rejections: deque[bytes] = deque()
        self._cuts = 0
        # {节点端口: 转发端口}
        self._ports: dict[int, int] = {}
        # {转发端口: 还要拒绝几条新连接} / {转发端口: 现有的客户端连接}
        self._refusals: dict[int, int] = {}
        self._clients: dict[int, set[asyncio.StreamWriter]] = {}
        self._servers: list[asyncio.Server] = []
        self._tasks: set[asyncio.Task] = set()

    async def start(self, aio: RedisCluster, node_ports: Iterable[int]) -> None:
        """每个节点前各起一个转发，让 aio（还没执行过命令的）按转发的地址连各个节点"""
        for node_port in node_ports:
            await self.forward(node_port)
        aio.nodes_manager.address_remap = lambda addr: (
            "127.0.0.1",
            self._ports[addr[1]],
        )

    async def forward(self, node_port: int) -> int:
        """在一个节点前面起一个转发，返回转发的端口。单机模式的 Redis 也可以用"""
        server = await asyncio.start_server(
            partial(self._serve, node_port), "127.0.0.1", 0
        )
        self._servers.append(server)
        port: int = server.sockets[0].getsockname()[1]
        self._ports[node_port] = port
        self._refusals[port] = 0
        self._clients[port] = set()
        return port

    # ============ 用例怎么使坏（port 都是客户端看到的，也就是转发的端口） ============

    def hold_next_commit(self) -> HeldReply:
        """扣下下一条提交的回复。不处置它就是一直没有回复，客户端等到超时"""
        self._hold = HeldReply()
        return self._hold

    def reject_next_commits(self, times: int, error: str) -> None:
        """接下来 times 条提交不发给节点，直接替节点回这个错误（真节点拒绝时脚本也没有执行）"""
        self._rejections.extend([f"-{error}\r\n".encode()] * times)

    def cut_next_commits(self, times: int) -> None:
        """接下来 times 条提交刚收到开头就断开客户端，一个字节都不发给节点"""
        self._cuts = times

    def restart_node(self, port: int, refuse: int = 0) -> None:
        """
        这个节点重启：断开它现有的全部连接，接下来 refuse 条新连接一连上就断开（前面有端口转发、进程
        还没起来时就是这样：TCP 连得上，握手失败）
        """
        self._refusals[port] = refuse
        for writer in list(self._clients[port]):
            writer.transport.abort()

    def refusals_left(self, port: int) -> int:
        return self._refusals[port]

    # ============ 转发 ============

    def _redirect(self, data: bytes) -> bytes:
        """重定向里写的是节点自己宣告的地址，换成转发的，不然客户端就绕过转发了"""
        if not data.startswith((b"-MOVED ", b"-ASK ")):
            return data
        head, _, node_port = data.rstrip().rpartition(b":")
        return b"%s:%d\r\n" % (head, self._ports[int(node_port)])

    async def _serve(
        self,
        node_port: int,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        port = self._ports[node_port]
        if self._refusals[port] > 0:
            self._refusals[port] -= 1
            writer.transport.abort()
            return
        serving = asyncio.current_task()
        assert serving is not None
        self._tasks.add(serving)
        self._clients[port].add(writer)
        node_reader, node_writer = await asyncio.open_connection("127.0.0.1", node_port)
        held: HeldReply | None = None

        async def to_node() -> None:
            nonlocal held
            while data := await reader.read(65536):
                if b"EVALSHA" in data:
                    if self._cuts:
                        self._cuts -= 1
                        writer.transport.abort()
                        return
                    if self._rejections:
                        writer.write(self._rejections.popleft())
                        continue
                    self.commits += 1
                    held, self._hold = self._hold, None
                node_writer.write(data)

        async def to_client() -> None:
            nonlocal held
            while data := await node_reader.read(65536):
                if held is not None:
                    reply, held = held, None
                    if not await reply.decided_():
                        writer.transport.abort()
                        return
                writer.write(self._redirect(data))

        pumps = {asyncio.create_task(to_node()), asyncio.create_task(to_client())}
        try:
            # 哪一边断了都把另一边也断开
            await asyncio.wait(pumps, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for pump in pumps:
                pump.cancel()
            await asyncio.gather(*pumps, return_exceptions=True)
            writer.close()
            node_writer.close()
            self._clients[port].discard(writer)
            self._tasks.discard(serving)

    async def close(self) -> None:
        for server in self._servers:
            server.close()
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
