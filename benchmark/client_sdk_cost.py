"""
Python 客户端 SDK（hetu_client）自身的开销：一个进程开 N 条连接，量

1. 客户端每收一帧推送花多少 CPU：aiohttp 收帧、解密、解压、解码、合并进订阅、事件循环，全算上；
2. 连接 + 握手 + 登录 + 订阅，每秒能建多少条。

服务端用 `hetu start` 起一个 worker（SQLite 库建在临时目录里），应用是 client_sdk_app.py：每条连接登录后订
一个 zone（Tick.zone == z，每个 zone --per-zone 行）；写入方另开一条连接按 --rate 调 bump，轮流改各 zone 的
全部行，订这个 zone 的连接各收一帧推送。客户端的 CPU 用 time.process_time()（本进程全部线程，含写入方那条
连接，量很小），除以收到的推送帧数。服务端和客户端在同一台机器上抢 CPU，Linux 上可以用 --client-cpus /
--server-cpus 分开绑核。

设计稿 docs/superpowers/specs/2026-12-06-python-client-sdk-design.md §9.4，结果记在 client_sdk_cost_result.md。

用法：
    uv run python benchmark/client_sdk_cost.py --conns 1000 --zones 100 --rate 100 --seconds 20
"""

import argparse
import asyncio
import json
import os
import platform
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import aiohttp
import hetu_client

HERE = Path(__file__).resolve().parent


class PushCounter(hetu_client.Observer):
    """全部订阅连接共用：数推送的帧、行、字节"""

    def __init__(self) -> None:
        self.frames = 0
        self.rows = 0
        self.bytes = 0

    def on_pushed(self, component: str, sub_id: str, rows: int, nbytes: int) -> None:
        self.frames += 1
        self.rows += rows
        self.bytes += nbytes


def parse_cpus(text: str | None) -> set[int] | None:
    return {int(c) for c in text.split(",")} if text else None


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def start_server(args, port: int, workdir: Path) -> subprocess.Popen:
    cmd = [
        sys.executable, "-m", "hetu", "start",
        "--app-file", str(HERE / "client_sdk_app.py"),
        "--namespace", "client_sdk_bench",
        "--instance", "bench",
        "--port", str(port),
        "--workers", "1",
        "--db", f"sqlite:///{workdir / 'bench.db'}",
    ]  # fmt: skip
    if args.server_cpus:  # taskset 绑核，之后起的 worker 子进程跟着继承
        cmd = ["taskset", "-c", args.server_cpus, *cmd]
    log = (workdir / "server.log").open("w")
    # 新会话：收尾时整组发信号，worker 子进程一起停
    return subprocess.Popen(
        cmd, cwd=workdir, stdout=log, stderr=subprocess.STDOUT, start_new_session=True
    )


def stop_server(proc: subprocess.Popen) -> None:
    for sig, wait in ((signal.SIGTERM, 15), (signal.SIGKILL, 5)):
        try:
            os.killpg(proc.pid, sig)
        except ProcessLookupError:
            return
        try:
            proc.wait(wait)
            return
        except subprocess.TimeoutExpired:
            continue


async def wait_ready(
    url: str, http: aiohttp.ClientSession, timeout: float = 60
) -> None:
    """连得上、握得了手才算起好了"""
    deadline = time.monotonic() + timeout
    while True:
        try:
            client = await hetu_client.connect(url, session=http, connect_timeout=5)
        except OSError, hetu_client.HandshakeError, TimeoutError:
            if time.monotonic() > deadline:
                raise
            await asyncio.sleep(0.2)
            continue
        await client.close()
        return


async def wait_quiet(
    counter: PushCounter, quiet: float = 1.0, limit: float = 30
) -> float:
    """等推送停下来（quiet 秒没有新帧），返回等了多久"""
    start = last_change = time.perf_counter()
    seen = counter.frames
    while time.perf_counter() - last_change < quiet:
        await asyncio.sleep(0.1)
        if counter.frames != seen:
            seen, last_change = counter.frames, time.perf_counter()
        if time.perf_counter() - start > limit:
            break
    return time.perf_counter() - start


async def run(args, url: str) -> dict:
    counter = PushCounter()
    # 共用一个 session：aiohttp 缺省每个 session 最多 100 条连接（WebSocket 也算），要 limit=0
    connector = aiohttp.TCPConnector(limit=0)
    async with aiohttp.ClientSession(connector=connector) as http:
        await wait_ready(url, http)
        writer = await hetu_client.connect(url, session=http)
        await writer.call_system("login", 1)
        for zone in range(args.zones):
            await writer.call_system("seed", zone, args.per_zone)

        sem = asyncio.Semaphore(args.concurrency)

        async def open_one(i: int) -> hetu_client.HeTuClient:
            async with sem:
                client = await hetu_client.connect(url, session=http, observer=counter)
                await client.call_system("login", 1000 + i)
                zone = i % args.zones
                sub = await client.watch_range(
                    "Tick", "zone", zone, zone, args.per_zone
                )
                assert sub is not None and len(sub.rows) == args.per_zone
                return client

        t0 = time.perf_counter()
        clients = await asyncio.gather(*(open_one(i) for i in range(args.conns)))
        connect_s = time.perf_counter() - t0

        # 推送：写入方串行调 bump（等回复），按 --rate 排点
        frames0, rows0, bytes0 = counter.frames, counter.rows, counter.bytes
        cpu0, wall0 = time.process_time(), time.perf_counter()
        bumps = 0
        next_at = wall0
        while time.perf_counter() - wall0 < args.seconds:
            await writer.call_system("bump", bumps % args.zones, args.per_zone)
            bumps += 1
            next_at += 1.0 / args.rate
            await asyncio.sleep(max(0.0, next_at - time.perf_counter()))
        send_s = time.perf_counter() - wall0
        drain_s = await wait_quiet(counter)
        cpu_s = time.process_time() - cpu0
        frames = counter.frames - frames0
        # bump 第 b 次改 zone b % zones 的全部行，订这个 zone 的每条连接都要收到这些行（服务端可能拆成几帧）
        subs = [
            args.conns // args.zones + (z < args.conns % args.zones)
            for z in range(args.zones)
        ]
        expected_rows = sum(subs[b % args.zones] for b in range(bumps)) * args.per_zone
        rows = counter.rows - rows0

        for client in clients:
            await client.close()
        await writer.close()

    return {
        "conns": args.conns,
        "zones": args.zones,
        "per_zone": args.per_zone,
        "concurrency": args.concurrency,
        "connect_s": round(connect_s, 3),
        "connects_per_s": round(args.conns / connect_s, 1),
        "bumps": bumps,
        "bumps_per_s": round(bumps / send_s, 1),
        "push_frames": frames,
        "row_ratio": round(rows / expected_rows, 4) if expected_rows else None,
        "rows_per_frame": round(rows / frames, 2) if frames else None,
        "bytes_per_frame": round((counter.bytes - bytes0) / frames, 1)
        if frames
        else None,
        "frames_per_s": round(frames / (send_s + drain_s), 1),
        "client_cpu_s": round(cpu_s, 3),
        "client_us_per_frame": round(cpu_s / frames * 1e6, 2) if frames else None,
        "drain_s": round(drain_s, 2),
        "python": platform.python_version(),
        "aiohttp": aiohttp.__version__,
        "machine": platform.processor() or platform.machine(),
    }


def main() -> None:
    ap = argparse.ArgumentParser(
        description="Python 客户端 SDK 自身的开销：每帧推送的 CPU、建连速率"
    )
    ap.add_argument("--conns", type=int, default=1000)
    ap.add_argument("--zones", type=int, default=100)
    ap.add_argument("--per-zone", type=int, default=10)
    ap.add_argument("--rate", type=float, default=100, help="bump 次数 / 秒")
    ap.add_argument("--seconds", type=float, default=20)
    ap.add_argument("--concurrency", type=int, default=50, help="同时在建的连接数")
    ap.add_argument("--client-cpus", help="客户端进程绑的核，如 2,3（Linux）")
    ap.add_argument("--server-cpus", help="服务端进程绑的核，如 0（Linux）")
    args = ap.parse_args()

    if cpus := parse_cpus(args.client_cpus):
        os.sched_setaffinity(0, cpus)
    port = free_port()
    with tempfile.TemporaryDirectory(prefix="hetu_client_sdk_cost_") as tmp:
        proc = start_server(args, port, Path(tmp))
        try:
            result = asyncio.run(run(args, f"ws://127.0.0.1:{port}/hetu/bench"))
        except BaseException:
            print((Path(tmp) / "server.log").read_text()[-3000:], file=sys.stderr)
            raise
        finally:
            stop_server(proc)
    print(json.dumps(result, ensure_ascii=False))
    print(
        f"{result['conns']} 条连接：建连 {result['connects_per_s']} 条/秒；"
        f"推送 {result['frames_per_s']} 帧/秒，客户端每帧 {result['client_us_per_frame']} µs CPU，"
        f"收到的行 / 应收 {result['row_ratio']}"
    )


if __name__ == "__main__":
    main()
