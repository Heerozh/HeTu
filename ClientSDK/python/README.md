# hetudb-client

河图（HeTu）的 Python 客户端：asyncio + aiohttp，一个进程开多条连接。用于压测机器人、工具脚本和测试。语义同 Unity /
C# SDK 的连接层（`HeTuClientBase`）；首期没有自动重连（会话层）。

## 安装

在 HeTu 仓库里已经是 uv workspace 成员。别的项目用路径依赖：

```toml
[project]
dependencies = ["hetudb-client"]

[tool.uv.sources]
hetudb-client = { path = "../HeTu/ClientSDK/python", editable = true }
```

## 用法

```python
import asyncio

import hetu_client


async def main():
    url = "ws://127.0.0.1:2466/hetu/server1"
    async with hetu_client.connect(url, auth_key="secret") as c:
        await c.call_system("login", 7)
        rows = await c.watch_range("Item", "owner", 7, 7, 50)
        # 返回时，这次调用引起的推送已经到了
        await c.call_system_await_push("pick_up", 42)
        print(rows.rows)


asyncio.run(main())
```

- 层的种类和顺序要和服务端 `config.yml` 的 `PACKET_LAYERS` 一致。缺省是 jsonb、zlib、crypto（同服务端缺省）；服务端配了
  别的，用 `layers_from_config(...)` 或自己传 `layers=`。首期只支持这三层。
- 服务端 crypto 层配了 `auth_key` 时，`connect(..., auth_key=...)` 必填。
- System 返回 `ResponseToClient` 时，`call_system` 拿到它的内容；返回别的时拿到 `"ok"`。
- 订阅句柄用完 `dispose()`。同一条连接上的同一个订阅共用一份数据，最后一个句柄放掉才退订。
- 异常：`CallRejected`（rej，连接保持）、`CallFailed`（只在服务端 DEBUG 下）、`ConnectionClosed`（看 `code`：4001 被顶号、
  4002 被拒是终态，别自动重连）、`HandshakeError` / `ConnectRefused`（HTTP 429 等）、`TimeoutError`。TCP 连不上、DNS
  解析失败是 aiohttp 的异常（`OSError` 的子类），原样抛出。
- 参数要能被 msgpack 编码：numpy 标量先转成 `int` / `float`。
- 本地校验：`watch_range` 的 `limit` 要是 ≥ 1 的 int；`group`（复合索引的分组值）的值只能是 int、bool、整数值的
  float（都要放得进 64 位整数）、str、bytes，键不能是空串、不能含 `=`；按 `id` 订阅不能带 `group`。不合法的当场抛
  `TypeError` / `ValueError`，不发出去（发出去服务端以 4002 断开）。

## 一个进程开很多连接

```python
import aiohttp
import hetu_client

connector = aiohttp.TCPConnector(limit=0)
async with aiohttp.ClientSession(connector=connector) as http:
    clients = [await hetu_client.connect(url, session=http) for _ in range(1000)]
```

共用的 `ClientSession` 一定要 `limit=0`：aiohttp 缺省每个 session 最多 100 条连接，WebSocket 也占名额，满了之后新连接
一直等到超时。不传 `session` 时每条连接自己建一个。

压测钩子：`connect(..., observer=...)` 传一个 `hetu_client.Observer` 的子类（每次发送、回复、推送、断开各回调一次）；
`frames_sent / bytes_sent / frames_received / bytes_received` 是总量。

协议和行为的完整说明见 HeTu 的 `docs/superpowers/specs/2026-12-06-python-client-sdk-design.md`，文档见
`docs/zh/python-client.md`。
