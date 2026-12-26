"""
aiohttp 适配：跑 HeTu 的服务（设计稿 docs/superpowers/specs/2026-11-14-aiohttp-migration-design.md
§5.4、§5.7），由 `hetu start`（hetu/cli/start.py）调用。

- `AiohttpWsConnection`：一条 ws 连接，收发在 C++ 内核里，字节走 aiohttp 的 transport；
- `AiohttpServer`：一次开服到关服，`hetu start` 和测试 harness 共用；
- `run()`：单进程运行，处理关服信号；
- `run_worker()`：多进程时每个 worker 里跑的，由管理进程（hetu/server/supervisor.py）经控制管道通知停服。

@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024-2026, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com

aiohttp adapter: serves HeTu on aiohttp, in a single process or in each worker of the
supervisor.
"""

import asyncio
import ipaddress
import logging
import math
import os
import signal
import socket
import sys
from collections.abc import Callable, Mapping
from typing import Any, Protocol, override

from aiohttp import WSCloseCode, web

import hetu

from ... import webext
from ...endpoint import connection
from ...i18n import _
from ...native import core
from ..config import DEFAULTS, HeTuConfig, listen_backlog
from ..conn import next_conn_id
from ..forwarded import client_ip
from ..receiver import close_connection
from ..runtime import (
    LEASE_LOST_EXIT_CODE,
    WorkerRuntime,
    prepare_worker,
    setup_logging,
    setup_message_pipeline,
)
from ..threaded_accept import IS_WINDOWS, install_threaded_accept
from ..websocket import serve_connection

logger = logging.getLogger("HeTu.root")

# 关闭握手时等对端回 close 帧的时间（秒）。等不到就 transport.close()，写缓冲里剩下的数据（包括 close 帧）照常发完
CLOSE_TIMEOUT = 2.0
# 开始关闭之后，最多再过多久直接 abort（秒），同原来 Sanic 的 close_timeout。abort 会丢掉写缓冲里还没发出的
# 数据，太短的话链路慢、积压多的客户端收不到 close 帧（比如顶号的 4001）
ABORT_TIMEOUT = 10.0
# HTTP keep-alive 的空闲超时（秒），对应原来 Sanic 的 REQUEST_TIMEOUT。aiohttp 默认 3630 秒
KEEPALIVE_TIMEOUT = 60.0
# runner.cleanup() 等还在处理的 HTTP 请求的时间（秒）。ws 连接在那之前已经由 HeTu 自己拆完
SHUTDOWN_TIMEOUT = 2.0
SHUTDOWN_SIGNALS = (signal.SIGINT, signal.SIGTERM)
# Windows 上每隔多久叫醒一次事件循环（秒）：selector 事件循环等 I/O 时 Python 收不到信号，Ctrl+C
# 要等它醒来才生效
WINDOWS_WAKEUP_INTERVAL = 0.1
# Linux 内核的监听队列上限，listen 的 backlog 超过它会被截短
SOMAXCONN_PATH = "/proc/sys/net/core/somaxconn"


class WorkerControl(Protocol):
    """
    worker 和管理进程之间的控制管道，`run_worker` 用（实现见 hetu/server/supervisor.py 的
    `WorkerChannel`）。

    The control channel between a worker and its manager process.
    """

    def listen(self, on_stop: Callable[[], None]) -> None:
        """开始等管理进程的停服通知；收到、或者管理进程没了时，从别的线程调用 on_stop"""
        ...

    def send_ready(self) -> None:
        """告诉管理进程：开好服了，开始接连接"""
        ...

    def send_lease_lost(self) -> None:
        """告诉管理进程：Worker ID 租约丢了，本 worker 关服退出，要重启"""
        ...


class AiohttpWsConnection(core.WsConn):
    """
    一条升级完的 ws 连接，`WsConnection`（契约见 hetu/server/conn.py）在 aiohttp 上的实现。收发、心跳、关闭都在
    C++ 里（native/src/ws.cpp），这里只是把 aiohttp 的 transport 交给它，再带上连接的编号和来路。

    A WebSocket connection served through an aiohttp transport.
    """

    __slots__ = ("client_ip", "conn_id", "request")

    def __init__(
        self, request: web.BaseRequest, client_ip: str, options: Mapping[str, Any]
    ) -> None:
        super().__init__(
            request.transport,
            request.protocol,
            request.writer.drain,
            close_timeout=CLOSE_TIMEOUT,
            abort_timeout=ABORT_TIMEOUT,
            **options,
        )
        self.conn_id = next_conn_id()
        self.client_ip = client_ip
        self.request = request


class HeTuWebSocketResponse(web.WebSocketResponse):
    """
    用 aiohttp 做 HTTP 升级（校验请求头、回 101），之后的收发换成 `AiohttpWsConnection`。

    - `_post_start`：aiohttp 回完 101 在这里装上自己的帧解析、起心跳，改成把连接对象装到那个位置
      （`protocol.set_parser`）：之后来了数据 aiohttp 调它的 `feed_data`，断线时调 `feed_eof`；
    - `write_eof`：处理函数返回时 aiohttp 用它关连接。连接由我们自己关，什么也不做。

    `_post_start` 是 aiohttp 的私有方法，它的签名、这里依赖的约定由
    tests/test_aiohttp_adapter.py::test_aiohttp_parser_hook_contract 盯着。

    Lets aiohttp do the HTTP upgrade, then hands the transport to `AiohttpWsConnection`.
    """

    conn: AiohttpWsConnection

    def __init__(self, client_ip: str, options: Mapping[str, Any]) -> None:
        # 不协商 permessage-deflate：HeTu 自己有 zlib 层，浏览器又一定会请求压缩
        super().__init__(compress=False)
        self._hetu_args = client_ip, options

    @override
    def _post_start(self, request: Any, protocol: Any, writer: Any) -> None:
        self.conn = AiohttpWsConnection(request, *self._hetu_args)
        request.protocol.set_parser(self.conn)
        request.protocol.keep_alive(False)

    @override
    async def write_eof(self, data: bytes = b"") -> None:
        pass


def ws_options(config: Mapping[str, Any]) -> dict[str, Any]:
    """
    建连接（`core.WsConn`）用的配置项：

    - max_size：`WEBSOCKET_MAX_SIZE`，消息超过它以 1009 关闭，刚好等于的能收。None 不限；0 只收空消息；
    - ping_interval：每 `WEBSOCKET_PING_INTERVAL` 秒没收到东西就发一次 ping，再过它的一半还没动静就断开（不发
      close 帧）。没配就不发。
    """
    max_size = config.get("WEBSOCKET_MAX_SIZE")
    ping_interval = config.get("WEBSOCKET_PING_INTERVAL")
    return {
        "max_size": int(max_size) if max_size is not None else None,
        "ping_interval": float(ping_interval) if ping_interval else None,
    }


class AiohttpServer:
    """
    aiohttp 栈上的一次开服到关服：建 `WorkerRuntime`，起 aiohttp，按 HeTu 自己的顺序关服（不依赖
    aiohttp `on_shutdown` 的顺序）。`hetu start`（单进程）和测试 harness 共用。

    on_stop_requested：服务要求停下时调用（目前只有雪花号租约丢失）。调用方负责随后调 `stop()`，
    `runtime.exit_code` 会被置为非 0。restartable：多进程的 worker（由管理进程重启），只影响日志的说法。

    One server run on aiohttp, from startup to an orderly shutdown.
    """

    def __init__(
        self,
        config: HeTuConfig,
        *,
        on_stop_requested: Callable[[], None] | None = None,
        restartable: bool = False,
    ) -> None:
        self.config = config
        self.restartable = restartable
        self.runtime = WorkerRuntime(config, on_lease_lost=self._on_lease_lost)
        # 还开着的 ws 连接：关服时先排空（_drain），没排空的再 fail(1001)
        self.connections: set[AiohttpWsConnection] = set()
        # 开始关服了：之后才登记的连接（停止监听之前接进来、还在握手的）由 handler 自己马上 fail
        self.stopping = False
        self.ws_options = ws_options(config)
        self.drain_timeout = float(config["SHUTDOWN_DRAIN_TIMEOUT"])
        # 排空的截止时刻（事件循环时间），第一次排空时定下
        self._drain_deadline: float | None = None
        self._on_stop_requested = on_stop_requested
        self._runner: web.AppRunner | None = None
        self._site: web.SockSite | None = None
        self._stop_lock = asyncio.Lock()
        self._stopped = False

    def _on_lease_lost(self) -> None:
        """
        续约发现 worker id 已经不属于本进程：再发号就可能和接手的进程撞号，必须换一个新进程重新租。
        停服并把退出码置为非 0：多进程时由管理进程重启本 worker；单进程没有管理进程，交给 docker /
        systemd / k8s 重启
        """
        if self.restartable:
            logger.error(
                _(
                    "❌ [📡WorkerKeeper] Worker ID 租约已丢失，停止本 worker，由管理进程重启"
                )
            )
        else:
            logger.error(
                _(
                    "❌ [📡WorkerKeeper] Worker ID 租约已丢失，单进程模式没法只重启 worker，停止服务器"
                )
            )
        self.runtime.exit_code = LEASE_LOST_EXIT_CODE
        if self._on_stop_requested is not None:
            self._on_stop_requested()

    async def start(self, sock: socket.socket) -> None:
        """
        开服：建 aiohttp 的 app（用户的 `on_server_setup` 回调在这里跑），`runtime.start()`（连后端、拿租约、
        跑启动 System），在已经 bind 好的 sock 上开始监听，再起后台任务（FutureCalls）。开服失败时
        `StartupAborted` 原样抛出；开始监听这一步失败时先关服（释放租约、关后端）再抛出。
        """
        # 先建 app：用户的回调（webext）出错时还没连后端、没跑启动 System，马上就能报出来，不用等开完服，
        # 启动 System 也不会已经写过数据。同原来 Sanic 的时机（建 app 时，后端还没连）。监听队列长度
        # 也在连后端之前读，配错了马上报
        app = build_app(self)
        backlog = listen_backlog(self.config)
        await self.runtime.start()
        try:
            self._runner = web.AppRunner(
                app,
                handle_signals=False,
                # 访问日志交给前面的反向代理（推荐 Caddy）。aiohttp 默认开着
                access_log=None,
                keepalive_timeout=KEEPALIVE_TIMEOUT,
                shutdown_timeout=SHUTDOWN_TIMEOUT,
            )
            await self._runner.setup()
            # aiohttp 开始监听时会按这里的 backlog 再 listen 一次，不传就用它的默认值 128，把
            # bind_socket 设的覆盖掉（设计稿 §12.4）
            self._site = web.SockSite(self._runner, sock, backlog=backlog)
            await self._site.start()
        except BaseException:
            await self.stop()
            raise
        self.runtime.start_background()
        # 节点发现：开好服才登记（设计稿 docs/superpowers/specs/2026-11-15-node-discovery-design.md §4.3）
        self.runtime.start_registration()

    async def _drain(self) -> None:
        """
        关服排空：各连接停止接收，等它们都关了（发送循环发完回复后以 1001 断开，或者发现对端已经断开），
        最多 drain_timeout 秒。关服被打断后再调时，只等预算剩下的部分
        """
        loop = asyncio.get_running_loop()
        if self._drain_deadline is None:
            self._drain_deadline = loop.time() + self.drain_timeout
        conns = list(self.connections)
        if not conns:
            return
        for conn in conns:
            conn.stop_receiving()
        waiters = [asyncio.ensure_future(conn.wait_closed()) for conn in conns]
        try:
            _done, pending = await asyncio.wait(
                waiters, timeout=max(0.0, self._drain_deadline - loop.time())
            )
        finally:
            for waiter in waiters:
                waiter.cancel()
        if pending:
            logger.warning(
                _(
                    "⚠️ [📡Server] 关服排空：{count}个连接没在{timeout}秒内排空，直接断开，"
                    "在途的调用随之取消"
                ).format(count=len(pending), timeout=self.drain_timeout)
            )

    async def stop(self) -> None:
        """
        关服，可以重复调用、并发调用，只关一次；关到一半被打断后再调，接着关。顺序：

        0. 节点发现打开时先注销（`runtime.withdraw()`）：登记改成 draining，照常服务几秒、等网关刷新过再往下
           关，免得网关在这之前连过来被拒、把这台摘掉（设计稿
           docs/superpowers/specs/2026-11-15-node-discovery-design.md §4.3）；
        1. 停止监听；
        2. 排空（`_drain`，最多 SHUTDOWN_DRAIN_TIMEOUT）：各连接不再收新消息，已经收到的处理完、回复发
           出去之后以 1001 断开。没读的消息不执行，客户端重连后重发不会重复执行；
        3. 没在预算内排空的：`fail(1001)`，再取消各连接的收发任务，在途的 RPC 随之取消。不取消的话 RPC
           照样提交，回复却发不出去，客户端重连重试时就重复执行了；
        4. `runtime.stop()`：等连接拆完（断线 System、删 Connection 行，最多 GRACEFUL_SHUTDOWN_TIMEOUT）、
           取消后台任务、释放租约、关后端；
        5. 收掉 aiohttp（这时 ws 的 handler 都已经返回）。`runtime.stop()` 出错也照样收。
        """
        async with self._stop_lock:
            if self._stopped:
                return
            # 注销等待期间 stopping 还是假，新连接照常接、照常服务：Caddy 只在连不上时换节点重试，HTTP 层的
            # 拒绝会原样回给客户端
            await self.runtime.withdraw()
            self.stopping = True
            if self._site is not None:
                site, self._site = self._site, None
                await site.stop()
            await self._drain()
            for conn in list(self.connections):
                conn.fail(WSCloseCode.GOING_AWAY, "")
            await self.runtime.tasks.cancel_all(self.runtime.graceful_shutdown_timeout)
            try:
                await self.runtime.stop()
            finally:
                if self._runner is not None:
                    runner, self._runner = self._runner, None
                    await runner.cleanup()
            self._stopped = True


SERVER_KEY = web.AppKey("hetu_server", AiohttpServer)


async def _websocket_handler(request: web.Request) -> web.StreamResponse:
    """ws 路由 /hetu/{db_name}：做完 ws 握手，把连接交给 serve_connection"""
    server = request.app[SERVER_KEY]
    ip = client_ip(request.headers, request.remote or "", server.config)
    # 短连接太多的 IP：升级 WebSocket 之前就拒，不握手、不做加密、不碰后端（设计稿
    # docs/superpowers/specs/2026-11-29-flood-limits-design.md §4）。额度用完时限制器已经记过警告
    wait = server.runtime.short_connections.retry_after(ip)
    if wait > 0:
        logger.debug(f"[📡WSConnect] reject {ip}: too many short connections")
        return web.Response(
            status=429,
            text="Too Many Requests",
            headers={"Retry-After": str(max(1, math.ceil(wait)))},
        )
    # 同一 IP 的匿名连接到了上限：也在升级之前拒，不握手、不碰后端（设计稿
    # docs/superpowers/specs/2026-11-29-lazy-connection-row-design.md §3.5）。不扣短连接额度：NAT 后面一群人同时重连
    # 时，超过上限的那些会被这样拒掉、退避重连，扣的话整个出口 IP 都会被 429 拖慢。名额从这里占到连接登录成功
    # （serve_connection 里还）或者这个处理函数结束。占名额和 with 之间不能有 await：在那里被取消的话名额永远还不回去
    with server.runtime.anonymous_connections.admit(ip) as slot:
        if slot is None:
            logger.debug(f"[📡WSConnect] reject {ip}: too many anonymous connections")
            # 正文和短连接的 429 不同，运维能分清是哪个限制；要等的是这个 IP 的某个匿名连接登录或断开，算不出
            # 时间，不带 Retry-After
            return web.Response(status=429, text="Too Many Anonymous Connections")
        ws = HeTuWebSocketResponse(ip, server.ws_options)
        await ws.prepare(request)
        conn = ws.conn
        server.connections.add(conn)
        if server.stopping:
            # 停止监听之前接进来、这时才握完手：赶上关服了，收不到关服时的 fail，自己断开
            conn.fail(WSCloseCode.GOING_AWAY, "")
        try:
            await serve_connection(
                server.runtime,
                conn,
                request.match_info["db_name"],
                anonymous_slot=slot,
            )
        except Exception:
            # serve_connection 不该抛异常。真抛了，给一个服务端出错的码（客户端可以重连），不是下面的正常关闭
            close_connection(conn, connection.CLOSE_INTERNAL_ERROR)
            raise
        finally:
            server.connections.discard(conn)
            # 还开着的（关服排空时还没握完手的）在这里关。已经关了的什么也不做。不管怎么关的，对端不读数据时最多
            # ABORT_TIMEOUT 秒就强行断开
            conn.fail(WSCloseCode.GOING_AWAY if server.stopping else WSCloseCode.OK, "")
    return ws


async def _web_root(request: web.Request) -> web.Response:
    """HeTu 的默认欢迎页"""
    return web.Response(text=f"Powered by HeTu(v{hetu.__version__}) Database! ")


def build_app(server: AiohttpServer) -> web.Application:
    """
    建 aiohttp 的 app，路由按这个顺序注册：

    1. ws 入口 /hetu/{db_name}，带尾斜杠的也注册（和原来 Sanic 一样能连上）。aiohttp 先按路径前缀的
       索引找 resource，同一个前缀里才按注册顺序，所以用户在 "/" 下注册的通配路由抢不走 /hetu 下的它；
       排在最前，是让用户在 on_server_setup 里绕过 define_route 的检查、注册到 /hetu 下的路由也排在后面；
    2. 用户的 `@hetu.define_route` 路由、`@hetu.on_server_setup` 回调（hetu/webext.py）；
    3. 默认欢迎页 "/"：用户自己注册了 "/"（或挂在 "/" 上的静态目录）就让给用户。
    """
    app = web.Application(client_max_size=int(server.config["REQUEST_MAX_SIZE"]))
    app[SERVER_KEY] = server
    app.router.add_get("/hetu/{db_name}", _websocket_handler)
    app.router.add_get("/hetu/{db_name}/", _websocket_handler)
    webext.apply_to(app)
    # 挂在 "/" 上的静态目录，canonical 是空串
    if not any(resource.canonical in ("", "/") for resource in app.router.resources()):
        app.router.add_get("/", _web_root)
    return app


def prepare(config: Mapping[str, Any]) -> HeTuConfig:
    """
    进程级的准备：加载玩家的 app 文件、建簇、配日志、建消息流水线。aiohttp 的日志并到 HeTu.root
    下面。返回 `HeTuConfig`

    Process-wide preparation: load the app file, build the clusters, configure logging and
    the message pipeline. Returns the HeTuConfig.
    """
    if not isinstance(config, HeTuConfig):
        config = HeTuConfig(config)
    prepare_worker(config)
    setup_logging(config)
    finish_prepare(config)
    return config


def finish_prepare(config: HeTuConfig) -> None:
    """
    `prepare` 的后半段（加载完 app、配好日志之后）：aiohttp 的日志并到 HeTu.root 下面，建消息流水线。
    多进程的 worker 先配日志再加载 app，分开调用

    The second half of `prepare`, after the app is loaded and logging is configured.
    """
    aiohttp_logger = logging.getLogger("aiohttp")
    aiohttp_logger.parent = logger
    if int(config["DEBUG"]) > 1:
        aiohttp_logger.setLevel(logging.DEBUG)
    setup_message_pipeline(config)


def bind_socket(
    listen: str, backlog: int = DEFAULTS["LISTEN_BACKLOG"]
) -> socket.socket:
    """
    按 LISTEN（host:port）建好监听 socket，端口冲突等错误在这里就抛出，不会先跑一遍开服。和原来 Sanic
    的 bind_socket 一样：IPv6 地址用 AF_INET6（是否双栈按系统默认），主机名用 AF_INET；只是 Windows 上
    不设 SO_REUSEADDR：那里设了它，端口冲突报的是 10013（WSAEACCES）而不是 10048，会被当成端口落在
    excludedportrange 里、打出误导的提示（Win11 实测，设了也抢不到别的进程正在监听的同一个地址）。
    backlog 是监听队列长度（LISTEN_BACKLOG），开服时 aiohttp 还会按同一个值再 listen 一次
    """
    host, port = listen.rsplit(":", 1)
    host = host.strip("[]")
    try:
        version = ipaddress.ip_address(host).version
    except ValueError:  # 主机名
        version = 4
    sock = socket.socket(socket.AF_INET6 if version == 6 else socket.AF_INET)
    try:
        if not IS_WINDOWS:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((host, int(port)))
        sock.listen(backlog)
    except BaseException:
        sock.close()
        raise
    _warn_if_backlog_capped(backlog)
    return sock


def _warn_if_backlog_capped(backlog: int) -> None:
    """Linux 内核把监听队列截到 net.core.somaxconn，截短了就提示一句（5.4 之前的内核默认只有 128）"""
    if not sys.platform.startswith("linux"):
        return
    try:
        with open(SOMAXCONN_PATH, encoding="ascii") as f:
            somaxconn = int(f.read())
    except OSError, ValueError:
        return
    if somaxconn < backlog:
        logger.warning(
            _(
                "⚠️ [📡Server] 监听队列 LISTEN_BACKLOG={backlog} 被内核截到了 "
                "net.core.somaxconn={somaxconn}，大批客户端同时重连时排不下的握手会被丢掉，"
                "建议调大 net.core.somaxconn"
            ).format(backlog=backlog, somaxconn=somaxconn)
        )


def new_event_loop() -> asyncio.AbstractEventLoop:
    """aiohttp 栈用的事件循环：Linux / macOS 上用 uvloop，Windows 上用 selector 事件循环（threaded_accept 依赖它）"""
    if IS_WINDOWS:
        return asyncio.SelectorEventLoop()
    import uvloop

    return uvloop.new_event_loop()


def _ignore_shutdown_signals() -> None:
    for sig in SHUTDOWN_SIGNALS:
        signal.signal(sig, signal.SIG_IGN)


def _install_stop_signals(
    loop: asyncio.AbstractEventLoop, request_stop: Callable[[], None]
) -> Callable[[], None]:
    """
    装上关服信号（SIGINT / SIGTERM）的处理，返回卸载用的函数。

    非 Windows：关服信号只认第一个，同原来的 Sanic 栈（设计稿 §5.2 末尾）。第一个一到就把两种信号都忽略掉，
    之后再来的不会打断关服；卸载之后也继续忽略，免得关完服、进程退出前的收尾（关事件循环、刷日志）
    被它直接杀掉。代价是第二次 Ctrl+C 不能强退。

    Windows：事件循环不支持 add_signal_handler，在 Python 的信号处理里转回事件循环，再定时叫醒事件循环，
    信号才能及时处理；第二次 Ctrl+C 强退。都同原来 Sanic 的 ctrlc_workaround_for_windows。
    """
    if not IS_WINDOWS:
        signalled = False

        def on_signal() -> None:
            nonlocal signalled
            signalled = True
            _ignore_shutdown_signals()
            request_stop()

        for sig in SHUTDOWN_SIGNALS:
            loop.add_signal_handler(sig, on_signal)

        def restore() -> None:
            # remove_signal_handler 会把信号恢复成默认处理
            for sig in SHUTDOWN_SIGNALS:
                loop.remove_signal_handler(sig)
            if signalled:
                _ignore_shutdown_signals()

        return restore

    pressed = False

    def on_ctrl_c(*_args: Any) -> None:
        nonlocal pressed
        if pressed:
            raise KeyboardInterrupt("Non-graceful Ctrl+C")
        pressed = True
        loop.call_soon_threadsafe(request_stop)

    previous = signal.signal(signal.SIGINT, on_ctrl_c)

    async def wake_periodically() -> None:
        while True:
            await asyncio.sleep(WINDOWS_WAKEUP_INTERVAL)

    waker = loop.create_task(wake_periodically())

    def restore_windows() -> None:
        waker.cancel()
        signal.signal(signal.SIGINT, previous)

    return restore_windows


def _call_soon_threadsafe(
    loop: asyncio.AbstractEventLoop, func: Callable[[], Any]
) -> None:
    """从别的线程把 func 交给事件循环；事件循环已经关了就算了（进程正在退出）"""
    try:
        loop.call_soon_threadsafe(func)
    except RuntimeError:
        pass


async def _serve(
    config: HeTuConfig, sock: socket.socket, control: WorkerControl | None = None
) -> int:
    """
    开服，等关服信号（或租约丢失），关服，返回退出码。control 不为 None 时是多进程的 worker：管理进程
    经控制管道通知停服（管理进程没了也停），开好服后告诉它 ready，丢租约时告诉它要重启
    """
    loop = asyncio.get_running_loop()
    # Windows 上 accept 挪到专用线程（见 threaded_accept.py），要在开始监听之前装
    if IS_WINDOWS and install_threaded_accept(loop):
        logger.info(
            _("🧵 进程[{pid}] 监听socket改由accept线程接连接").format(pid=os.getpid())
        )
    stop_requested = asyncio.Event()

    def on_stop_requested() -> None:  # 租约丢失
        if control is not None:
            control.send_lease_lost()
        stop_requested.set()

    server = AiohttpServer(
        config, on_stop_requested=on_stop_requested, restartable=control is not None
    )
    if control is not None and IS_WINDOWS:
        # Windows 上 Ctrl+C 会发给控制台里的所有进程：worker 不理（入口处已经忽略了 SIGINT），由
        # 管理进程经控制管道通知停服。控制管道的线程用 call_soon_threadsafe 叫醒事件循环，不用定时醒
        def restore_signals() -> None:
            pass

    else:
        # Unix 上终端里的 Ctrl+C 会发给整个前台进程组，worker 也会收到，同样只认第一个
        restore_signals = _install_stop_signals(loop, stop_requested.set)
    if control is not None:
        control.listen(lambda: _call_soon_threadsafe(loop, stop_requested.set))
    try:
        # 开服（连后端、拿租约、跑启动 System）可能要很久，期间收到关服信号就不等了：取消开服，已经拿到
        # 的租约随之放弃（见 WorkerRuntime.start），再把开到一半的关掉
        starting = asyncio.ensure_future(server.start(sock))
        signalled = asyncio.ensure_future(stop_requested.wait())
        await asyncio.wait((starting, signalled), return_when=asyncio.FIRST_COMPLETED)
        signalled.cancel()
        if not starting.done():
            logger.info(_("⌚ [📡Server] 开服途中收到关服信号，中止开服"))
            starting.cancel()
            await asyncio.wait((starting,))
            if not starting.cancelled() and starting.exception() is not None:
                starting.result()  # 被取消之前就已经失败了：照常抛出
            await server.stop()
            return server.runtime.exit_code
        starting.result()  # 开服失败：StartupAborted 等照常抛出
        logger.info(_("✅ [📡Server] 服务器已就绪，开始接受连接"))
        if control is not None:
            control.send_ready()
        await stop_requested.wait()
        logger.info(_("⌚ [📡Server] 开始关服..."))
        await server.stop()
    finally:
        restore_signals()
    return server.runtime.exit_code


def run(config: HeTuConfig, sock: socket.socket) -> int:
    """
    单进程跑 aiohttp 栈：在已经 bind 好的 sock 上开服，阻塞到收到关服信号（或租约丢失）、关完服，
    返回退出码。开服失败时 `StartupAborted` 原样抛出。`DEBUG > 1` 时打开事件循环的 debug 模式。

    Serve on aiohttp in this process until a shutdown signal; returns the exit code.
    """
    debug = int(config["DEBUG"]) > 1
    with asyncio.Runner(debug=debug, loop_factory=new_event_loop) as runner:
        return runner.run(_serve(config, sock))


def run_worker(config: HeTuConfig, sock: socket.socket, control: WorkerControl) -> int:
    """
    多进程时在一个 worker 里跑 aiohttp 栈，同 `run()`，另外经 control 和管理进程打交道：管理进程通知
    停服（或者它没了）就关服，开好服后报 ready，丢租约时报告并以非 0 退出，由管理进程重启。

    Serve on aiohttp in a worker process managed by the supervisor; returns the exit code.
    """
    debug = int(config["DEBUG"]) > 1
    with asyncio.Runner(debug=debug, loop_factory=new_event_loop) as runner:
        return runner.run(_serve(config, sock, control))
