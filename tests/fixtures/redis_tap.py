"""
挡在 Redis 节点前面的 TCP 代理：记下经过的每条命令，并且能在某条命令发给 Redis 之前、或者它的回复交给客户端
之前停下来，先做别的事。

ctx.repo 的一次 range 在 C++ 内核里连着做完"查索引、合并本事务的改动、取行"，中间不回 Python：patch 客户端的方法数不到
它读了几次库，也插不进它的两次读之间。从网络上拦就都管得到，数到的也是真的发出去的命令。

代理和用例跑在同一个事件循环里，钩子就是普通的协程：可以用另一条不经过代理的连接写库，可以让同一个事务的别的读
写先走一步，也可以把回复扣住、改掉、把连接断开。钩子没做完时，只有它拦住的那条连接等着，别的连接照常转发。::

    tap = RedisTap()
    backend = await tap.backend(master_url, replica_url)

    tap.before("HGETALL", delete_that_row)  # range 查完索引、取行之前，别的事务把行删了
    rows = await repo.range(owner=(1, 1))
    assert tap.names() == ["ZRANGE", "HGETALL", "HGETALL"]

    held = tap.hold_reply("ZRANGE")  # 命令执行了，回复还在路上
    task = asyncio.create_task(repo.range(owner=(1, 1)))
    await held.reached()
    task.cancel()
    held.release()
"""

import asyncio
import dataclasses
import itertools
from collections import deque
from collections.abc import Awaitable, Callable
from functools import partial
from urllib.parse import urlsplit, urlunsplit

import pytest

from hetu.data.backend import Backend

# 建连接时发的，和用例无关，不记进 log
HANDSHAKE = frozenset({"HELLO", "AUTH", "SELECT", "CLIENT", "PING", "READONLY"})


@dataclasses.dataclass(slots=True)
class Command:
    """经过代理的一条命令。钩子可以改 args、reply，改成什么就转发什么"""

    node: str
    """发给哪个节点，就是 `RedisTap.listen` 给的名字"""
    conn: int
    """第几条连接。同时在路上的命令，连接相同就是同一次操作发的"""
    trip: int
    """这条连接上的第几次往返。一次发来一批（pipeline）的是同一次"""
    args: list[bytes]
    reply: bytes = b""
    """原样的 RESP 回复，回复到了才有"""

    @property
    def name(self) -> str:
        return self.args[0].decode().upper()


class CommandLog:
    """发给数据库的命令，按先后"""

    def __init__(self) -> None:
        self.log: list[Command] = []
        """不含握手的。用例可以随时 clear"""

    def names(self) -> list[str]:
        """命令名，按先后"""
        return [command.name for command in self.log]

    def count(self, name: str) -> int:
        """名叫 name 的命令发了几条"""
        return self.names().count(name)

    def trips(self, name: str) -> int:
        """名叫 name 的命令一共用了几次往返"""
        return len({(c.node, c.conn, c.trip) for c in self.log if c.name == name})


type Hook = Callable[[Command], Awaitable[object]]


class Disconnect(Exception):
    """钩子里抛它就断开这条连接。给了 last_words 的，断开之前先把这些字节发给客户端"""

    def __init__(self, last_words: bytes = b""):
        super().__init__(last_words)
        self.last_words = last_words


class Hold:
    """一条被扣住的命令（或者它的回复），由用例决定放行还是断开"""

    def __init__(self) -> None:
        self._reached = asyncio.Event()
        self._decided = asyncio.Event()
        self._cut = False

    async def __call__(self, _command: Command) -> None:
        self._reached.set()
        await self._decided.wait()
        if self._cut:
            raise Disconnect

    async def reached(self) -> None:
        """等到它到了代理手里"""
        async with asyncio.timeout(10):
            await self._reached.wait()

    def release(self) -> None:
        """放行"""
        self._decided.set()

    def cut(self) -> None:
        """丢掉，断开这条连接"""
        self._cut = True
        self._decided.set()


class Meeting:
    """碰头点：每条连接到了都停下，凑齐 parties 条再一起放行，之后来的不再等"""

    def __init__(self, parties: int):
        self._parties = parties
        self._conns: set[int] = set()
        self._everyone = asyncio.Event()

    async def __call__(self, command: Command) -> None:
        self._conns.add(command.conn)
        if len(self._conns) >= self._parties:
            self._everyone.set()
        async with asyncio.timeout(10):
            await self._everyone.wait()


@dataclasses.dataclass(slots=True, eq=False)
class Trap:
    """`before`、`after` 设下的一个钩子"""

    point: str
    name: str
    hook: Hook
    match: Callable[[Command], bool] | None
    skip: int
    times: int | None
    fired: int = 0
    """触发过几次"""


class RedisTap(CommandLog):
    """
    一组代理，每个 `listen` 过的节点前面各一个，命令按经过的先后都记在同一个 `log` 里。

    只认一问一答的连接：订阅用的连接上，回复原样转发，不会触发 `after`。
    """

    def __init__(self) -> None:
        super().__init__()
        self.redis_py_conns: set[int] = set()
        """发过 HELLO 的连接：只有 redis-py 用 RESP3，内核的连接不发它"""
        self._traps: list[Trap] = []
        self._conn_ids = itertools.count(1)
        self._servers: list[asyncio.Server] = []
        self._serving: set[asyncio.Task] = set()
        self._backends: list[Backend] = []
        self._errors: list[Exception] = []

    async def listen(self, node: str, url: str) -> str:
        """在 url 这个节点前面起一个代理，返回连代理用的 url"""
        target = urlsplit(url)
        server = await asyncio.start_server(
            partial(self._serve, node, target.hostname, target.port), "127.0.0.1", 0
        )
        self._servers.append(server)
        port = server.sockets[0].getsockname()[1]
        return urlunsplit(target._replace(netloc=f"127.0.0.1:{port}"))

    async def backend(
        self, master_url: str, servant_url: str | None = None, **config
    ) -> Backend:
        """
        建一个连接全都经过代理的 `Backend`，节点名是 master、servant；`close` 时一起关。config 是 BACKENDS
        里的其余配置。不给 servant_url 时，"副本"就是同一个 Redis，读不会落后，但照样分得出命令发给了谁。

        `Backend` 建的时候有同步的连接（PING、载入提交脚本），也要经过代理；代理跑在本事件循环上，所以放到线程里
        建，不然互相等死。同理，建出来之后不要在事件循环里拿它做同步的事（建表、`io`），用不经过代理的后端做
        """
        config |= {
            "type": "redis",
            "master": await self.listen("master", master_url),
            "servants": [await self.listen("servant", servant_url or master_url)],
        }

        def build() -> Backend:
            backend = Backend(config)
            backend.post_configure(components=[])
            return backend

        backend = await asyncio.to_thread(build)
        self._backends.append(backend)
        self.log.clear()
        return backend

    async def close(self) -> None:
        for backend in self._backends:
            await backend.close()
        for server in self._servers:
            server.close()
        serving = list(self._serving)
        for task in serving:
            task.cancel()
        await asyncio.gather(*serving, return_exceptions=True)
        # 出错的钩子只是断开了那条连接，用例看到的是连接错误，真正的原因在这里
        if self._errors:
            raise ExceptionGroup("代理的钩子里出错了", self._errors)
        idle = [f"{t.point} {t.name}" for t in self._traps if t.times is not None]
        assert not idle, f"这些钩子没有触发，用例没测到想测的：{idle}"

    # ============ 拦 ============

    def before(
        self,
        name: str,
        hook: Hook,
        *,
        match: Callable[[Command], bool] | None = None,
        skip: int = 0,
        times: int | None = 1,
    ) -> Trap:
        """
        名叫 name 的命令到了、还没发给 Redis 时先等 hook 做完。

        match 再挑一遍命令；skip 是放过前面几条；times 是一共拦几条，None 是不限。只拦一条时，hook 里自己发的
        同名命令不会再被拦
        """
        self._traps.append(Trap("before", name, hook, match, skip, times))
        return self._traps[-1]

    def after(
        self,
        name: str,
        hook: Hook,
        *,
        match: Callable[[Command], bool] | None = None,
        skip: int = 0,
        times: int | None = 1,
    ) -> Trap:
        """名叫 name 的命令执行完了、回复还没交给客户端时先等 hook 做完。参数同 `before`"""
        self._traps.append(Trap("after", name, hook, match, skip, times))
        return self._traps[-1]

    def drop(self, trap: Trap) -> None:
        """撤掉一个钩子，触发过、已经不在的也可以撤"""
        if trap in self._traps:
            self._traps.remove(trap)

    def clear_traps(self) -> None:
        """撤掉全部钩子"""
        self._traps.clear()

    def hold_command(self, name: str, **options) -> Hold:
        """扣下一条命令，不发给 Redis。options 同 `before`"""
        hold = Hold()
        self.before(name, hold, **options)
        return hold

    def hold_reply(self, name: str, **options) -> Hold:
        """扣下一条命令的回复，命令已经执行完了。options 同 `after`"""
        hold = Hold()
        self.after(name, hold, **options)
        return hold

    async def run_hooks(self, point: str, command: Command) -> None:
        for trap in list(self._traps):
            if (trap.point, trap.name) != (point, command.name):
                continue
            if trap.match is not None and not trap.match(command):
                continue
            if trap.skip:
                trap.skip -= 1
                continue
            trap.fired += 1
            if trap.fired == trap.times:
                # 先撤掉再等：等的时候来的同名命令不归它管
                self._traps.remove(trap)
            await trap.hook(command)

    # ============ 转发 ============

    async def _serve(
        self,
        node: str,
        host: str,
        port: int,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        serving = asyncio.current_task()
        assert serving is not None
        self._serving.add(serving)
        conn = next(self._conn_ids)
        redis_reader, redis_writer = await asyncio.open_connection(host, port)
        # 发给了 Redis、回复还没交给客户端的命令
        waiting: deque[Command] = deque()
        subscribed = False

        async def to_redis() -> None:
            nonlocal subscribed
            trip = 0
            buffer = bytearray()
            while data := await reader.read(65536):
                buffer += data
                while (found := _split_command(buffer)) is not None:
                    args, end = found
                    del buffer[:end]
                    if not waiting:
                        trip += 1
                    command = Command(node, conn, trip, args)
                    if command.name == "HELLO":
                        self.redis_py_conns.add(conn)
                    if command.name not in HANDSHAKE:
                        self.log.append(command)
                    subscribed |= command.name.endswith("SUBSCRIBE")
                    waiting.append(command)
                    await self.run_hooks("before", command)
                    redis_writer.write(_pack_command(command.args))

        async def to_client() -> None:
            buffer = bytearray()
            while data := await redis_reader.read(65536):
                buffer += data
                while not subscribed and (end := _reply_end(buffer)) is not None:
                    reply = bytes(buffer[:end])
                    del buffer[:end]
                    if not reply.startswith(b">"):  # RESP3 的推送，不是谁的回复
                        command = waiting[0]
                        command.reply = reply
                        await self.run_hooks("after", command)
                        reply = command.reply
                        waiting.popleft()
                    writer.write(reply)
                if subscribed:
                    writer.write(bytes(buffer))
                    buffer.clear()

        pumps = {asyncio.create_task(to_redis()), asyncio.create_task(to_client())}
        try:
            # 哪一边断了都把另一边也断开
            done, _ = await asyncio.wait(pumps, return_when=asyncio.FIRST_COMPLETED)
            for pump in done:
                if pump.cancelled():
                    continue
                match pump.exception():
                    case Disconnect(last_words=last_words) if last_words:
                        writer.write(last_words)
                        await writer.drain()
                    case Disconnect():
                        writer.transport.abort()
                    case None | ConnectionError():
                        pass
                    case Exception() as error:
                        self._errors.append(error)
        finally:
            writer.close()
            redis_writer.close()
            self._serving.discard(serving)
            for pump in pumps:
                pump.cancel()
            await asyncio.gather(*pumps, return_exceptions=True)


def _pack_command(args: list[bytes]) -> bytes:
    parts = [b"*%d\r\n" % len(args)]
    for arg in args:
        parts += (b"$%d\r\n" % len(arg), arg, b"\r\n")
    return b"".join(parts)


def _split_command(buffer: bytearray) -> tuple[list[bytes], int] | None:
    """缓冲开头的一条命令 → (参数, 到哪结束)，还没收全时为 None。客户端发的都是字符串数组"""
    eol = buffer.find(b"\r\n")
    if eol < 0:
        return None
    assert buffer[:1] == b"*", f"不认识的命令格式：{bytes(buffer[:80])!r}"
    args: list[bytes] = []
    pos = eol + 2
    for _ in range(int(buffer[1:eol])):
        eol = buffer.find(b"\r\n", pos)
        if eol < 0:
            return None
        start = eol + 2
        pos = start + int(buffer[pos + 1 : eol]) + 2
        if pos > len(buffer):
            return None
        args.append(bytes(buffer[start : pos - 2]))
    return args, pos


def _reply_end(buffer: bytearray) -> int | None:
    """缓冲开头的一条完整回复（RESP2、RESP3）到哪结束，还没收全时为 None"""
    pos, values = 0, 1  # 还差几个值才算完
    while values:
        eol = buffer.find(b"\r\n", pos)
        if eol < 0:
            return None
        kind, head = chr(buffer[pos]), buffer[pos + 1 : eol]
        pos = eol + 2
        values -= 1
        if kind in "$!=":
            if int(head) >= 0:
                pos += int(head) + 2
        elif kind in "*~>":
            values += max(int(head), 0)
        elif kind in "%|":
            # 键值成对；| 是属性，后面还跟着它修饰的那个值
            values += 2 * int(head) + (kind == "|")
        if pos > len(buffer):
            return None
    return pos


@pytest.fixture
async def redis_tap():
    """这个用例用的 `RedisTap`，结束时连同它建的后端一起关掉"""
    tap = RedisTap()
    yield tap
    await tap.close()
