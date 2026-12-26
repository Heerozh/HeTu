"""单个 worker 一秒最多能做多少次 RPC，每次花多少 CPU。只支持 Linux。

`ya` 压的是整台机器，客户端自己要占一半的核，服务端快了总数也不会同比例涨。这里只起一个 worker、绑一个核，由 C++ 写的压测端
（rpc_load/loadgen.cpp，自动编译，要有 g++、libsodium、zlib 的开发包）从别的核压满它，量出来的就是服务端自己的上限。

先起一个单独的 Redis，别用有数据的：

    docker run -d --rm --name hetu-bench-redis --network host --cpuset-cpus 0 redis:8 \\
        redis-server --port 16389 --save "" --appendonly no --notify-keyspace-events ghzK

三种负载各压一遍；和另一个工作树比（用那边的代码和 .venv）；定速，看延迟：

    uv run python benchmark/rpc_ceiling.py
    uv run python benchmark/rpc_ceiling.py --root ../dev
    uv run python benchmark/rpc_ceiling.py --rate 35000 hello_world

笔记本上注意挑核：服务端绑性能核，压测端绑别的核，几个数跑下来要连着跑，不要一边跑别的。

Single-worker RPC ceiling, measured with a native closed-loop or fixed-rate client.
"""

import argparse
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import psutil
from seed_get_rows import seed_get_rows

HERE = Path(__file__).resolve().parent
WORKLOADS = ("hello_world", "just_get", "upsert")
CONFIG = """
APP_FILE: {root}/benchmark/server/app.py
NAMESPACE: bench
INSTANCES: [bench]
LISTEN: 127.0.0.1:{port}
WORKER_NUM: 1
DEBUG: false
CLIENT_SEND_LIMITS: []
SERVER_SEND_LIMITS: []
MAX_ANONYMOUS_CONNECTION_BY_IP: 0
PACKET_LAYERS:
  - type: jsonb
  - type: zlib
    level: 1
  - type: crypto
BACKENDS:
  Redis:
    type: Redis
    master: {redis}
"""


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("workloads", nargs="*", default=WORKLOADS, metavar="负载")
    parser.add_argument("--root", type=Path, default=HERE.parent, help="服务端的代码")
    parser.add_argument("--redis", default="redis://127.0.0.1:16389/0")
    parser.add_argument("--port", type=int, default=18600)
    parser.add_argument("--server-cpu", default="3")
    parser.add_argument("--client-cpus", default="4,5,6,7", help="每个核一个线程")
    parser.add_argument("--connections", type=int, default=16, help="每个线程的连接数")
    parser.add_argument("--rate", type=float, help="定速：每秒一共多少次。不给就压满")
    parser.add_argument("--seconds", type=float, default=3)
    parser.add_argument("--rounds", type=int, default=2, help="压几轮，取最高的一轮")
    args = parser.parse_args()
    if unknown := set(args.workloads) - set(WORKLOADS):
        parser.error(f"没有这些负载：{unknown}，可选 {WORKLOADS}")
    return args


def build_loadgen(into: Path) -> Path:
    out = into / "loadgen"
    subprocess.run(
        ["g++", "-std=c++20", "-O2", "-pthread", str(HERE / "rpc_load/loadgen.cpp")]
        + ["-lsodium", "-lz", "-o", str(out)],
        check=True,
    )
    return out


def start_server(args: argparse.Namespace, workdir: Path) -> subprocess.Popen[bytes]:
    root = args.root.resolve()
    config = workdir / "config.yml"
    config.write_text(CONFIG.format(root=root, port=args.port, redis=args.redis))
    log = workdir / "server.log"
    python = root / ".venv/bin/python"
    with log.open("wb") as out:
        server = subprocess.Popen(
            ["taskset", "-c", args.server_cpu, str(python), "-m", "hetu", "start"]
            + ["--config", str(config)],
            env={**os.environ, "PYTHONPATH": str(root), "LANG": "zh_CN.UTF-8"},
            cwd=workdir,
            stdout=out,
            stderr=out,
            start_new_session=True,
        )
    process = psutil.Process(server.pid)
    deadline = time.monotonic() + 30
    while not any(
        c.status == psutil.CONN_LISTEN for c in process.net_connections("tcp")
    ):
        if server.poll() is not None or time.monotonic() > deadline:
            stop_server(server)
            sys.exit("服务端没起来：\n" + log.read_text(errors="replace")[-3000:])
        time.sleep(0.05)
    return server


def stop_server(server: subprocess.Popen[bytes]) -> None:
    if server.poll() is None:
        os.killpg(server.pid, signal.SIGINT)
        try:
            server.wait(10)
        except subprocess.TimeoutExpired:
            os.killpg(server.pid, signal.SIGKILL)


def measure(
    args: argparse.Namespace, loadgen: Path, server: int, workload: str
) -> dict[str, float]:
    command = [str(loadgen), str(args.port), str(args.connections), args.client_cpus]
    command += ["0.5", str(args.seconds), workload]
    if args.rate:
        command.append(str(args.rate))
    process = psutil.Process(server)
    with subprocess.Popen(
        command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
    ) as client:
        assert client.stdout is not None
        first = client.stdout.readline()
        if not first.startswith("BEGIN"):
            sys.exit("压测端出错：" + first + client.stdout.read())
        begin, end = map(float, first.split()[1:])
        time.sleep(max(0.0, begin - time.monotonic()))
        cpu, start = process.cpu_times(), time.monotonic()
        time.sleep(max(0.0, end - time.monotonic() - 0.05))
        used, took = process.cpu_times(), time.monotonic() - start
        rest = client.stdout.read()
    if "RESULT" not in rest:
        sys.exit("压测端出错：" + rest)
    calls, p50, p99, p999 = map(float, rest.split("RESULT")[1].split())
    return {
        "calls": calls,
        "user": (used.user - cpu.user) / took * 1e6 / calls,
        "system": (used.system - cpu.system) / took * 1e6 / calls,
        "p50": p50,
        "p99": p99,
        "p999": p999,
    }


def main() -> None:
    args = parse_args()
    with tempfile.TemporaryDirectory(prefix="hetu-rpc-ceiling-") as tmp:
        workdir = Path(tmp)
        loadgen = build_loadgen(workdir)
        server = start_server(args, workdir)
        try:
            if "just_get" in args.workloads:
                seed_get_rows(args.root.resolve(), args.redis)
            print("负载          次/秒    每次 CPU（µs）      p50     p99   p99.9 ms")
            for workload in args.workloads:
                rounds = [
                    measure(args, loadgen, server.pid, workload)
                    for _ in range(args.rounds)
                ]
                r = max(rounds, key=lambda r: r["calls"])
                print(
                    f"{workload:12s}{r['calls']:8.0f}   "
                    f"{r['user']:5.2f} + {r['system']:4.2f} 内核   "
                    f"{r['p50']:6.3f}  {r['p99']:6.3f}  {r['p999']:6.3f}"
                )
        finally:
            stop_server(server)


if __name__ == "__main__":
    main()
