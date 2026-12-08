# Python 客户端 SDK 的开销（client_sdk_cost.py）

机器：Intel Core Ultra X7 358H（16 核：4 个 P 核、8 个 E 核、4 个低功耗核）；Python 3.14.10、aiohttp 3.14.5、
msgspec 0.23.0、cryptography 51.0.1；客户端绑 CPU 2、服务端绑 CPU 0（两个不同的 P 核；一个 worker，SQLite）。
2026-12-06 测，每档 20 秒。

```
uv run python benchmark/client_sdk_cost.py --conns 100 --zones 10 --rate 50 --client-cpus 2 --server-cpus 0
uv run python benchmark/client_sdk_cost.py --conns 1000 --zones 100 --rate 100 --client-cpus 2 --server-cpus 0
uv run python benchmark/client_sdk_cost.py --conns 1000 --zones 100 --rate 400 --client-cpus 2 --server-cpus 0
```

| 连接 | zone | bump/秒 | 建连/秒 | 推送帧/秒 | 每帧行数 | 每帧字节 | 客户端每帧 CPU | row_ratio |
|---|---|---|---|---|---|---|---|---|
| 100 | 10 | 50 | 1097 | 519 | 9.12 | 66.0 | 42.8 µs | 1.0 |
| 1000 | 100 | 100 | 857 | 993 | 9.5 | 69.0 | 40.7 µs | 1.0 |
| 1000 | 100 | 400 | 875 | 3839 | 9.82 | 68.1 | 33.2 µs | 1.0 |

- 每帧 CPU 含 aiohttp 收帧、解密、解压、解码、合并进订阅、事件循环。纯解码（解密 + 解压 + msgpack）每帧只有
  1.3–3.3 µs（原型时量的），大头在 aiohttp 收帧、事件循环和合并。帧越密每帧越便宜：第三档 1000 条连接、3839 帧/秒，
  客户端只用了约 0.13 个核。
- 建连含连接、握手（两边各一次 X25519）、登录、订阅，同时在建 50 条（`--concurrency`）。
- 三档 `row_ratio` 都是 1.0：收到的行数等于改了的行数 × 订阅者数，没有丢。

## 结论

- 一个客户端核按每帧 33–43 µs 算，能收约 2.3–3 万帧/秒。服务端给每个连接每 100 ms 最多推一帧（见
  `sub_scenarios_result.md`），所以一个客户端核大约带得动 2300–3000 条一直有推送的连接。
- **推送密集的压测，客户端可能先到头。** 服务端推一帧约 17–19 µs worker CPU（`sub_scenarios_result.md` 的聊天场景；
  每帧的行数和这里不同，只作量级参考），客户端收一帧大约贵一倍。机器人的核数要按服务端 worker 核数的两倍左右准备，
  并盯着机器人进程的 CPU：机器人进程吃满时，量到的是客户端的上限，不是服务端的。
- 以调用为主的压测，客户端每次调用是一发一收两帧，服务端还要执行 System、读写数据库，各自的开销要在压测里一起看。
- 建连 850–1100 条/秒，几千条连接几秒就建完，不是瓶颈。量服务端扛建连潮用 `connect_storm.py`。
