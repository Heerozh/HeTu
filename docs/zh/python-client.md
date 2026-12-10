---
title: "Python 客户端 SDK"
description: "用 Python 连 HeTu 服务器：一个进程开多条连接的 asyncio 客户端，给压测机器人、工具脚本和测试用。"
type: docs
weight: 36
prev: unity-client
next: advanced
---

Python SDK（发行包 `hetudb-client`，导入名 `hetu_client`）用 asyncio + aiohttp 连 HeTu 服务器，一个进程可以开成百上千
条连接。它是给压测机器人、工具脚本和测试用的，不是给游戏客户端用的。语义和 [Unity SDK](unity-client.md) 的连接层
（`HeTuClient`）一致：调用 `System`、订阅行与区间、回复按顺序对应、同一个订阅共用一份数据。首期没有会话层，断线后
不会自动重连，也不会恢复订阅（见[首期没有的](#首期没有的)）。

本文假设你已读过[概念](concepts.md)，`Components`、`Systems` 和订阅不再重新解释。

## 安装

需要 Python 3.14 及以上。在 HeTu 仓库里它已经是 uv workspace 成员；别的项目用路径依赖：

```toml
[project]
dependencies = ["hetudb-client"]

[tool.uv.sources]
hetudb-client = { path = "../HeTu/ClientSDK/python", editable = true }
```

只依赖 aiohttp、msgspec、cryptography，不 import `hetu`。

## 连接与握手

```python
import asyncio

import hetu_client


async def main():
    url = "ws://127.0.0.1:2466/hetu/server1"
    async with hetu_client.connect(url, auth_key="secret") as c:
        await c.call_system("login", 7)
        items = await c.watch_range("Item", "owner", 7, 7, 50)
        # 返回时，这次调用引起的推送已经到了
        await c.call_system_await_push("pick_up", 42)
        print(items.rows)


asyncio.run(main())
```

- **URL 格式**：`ws://<host>:<port>/hetu/<instance>`，`<instance>` 要和服务端 `config.yml` 的 `INSTANCES` 之一（或
  `--instance`）一致。前面有终止 TLS 的反向代理时用 `wss://...`。
- **`connect` 握完手才返回。** 可以 `c = await hetu_client.connect(...)`，用完 `await c.close()`；也可以像上面那样用
  `async with`，退出时自动关闭。
- **层要和服务端一致。** 消息要经过服务端 `config.yml` 里 `PACKET_LAYERS` 配的那几层，种类和顺序都要对上。缺省是
  jsonb、zlib、crypto，和服务端的缺省相同。服务端配了别的，用 `hetu_client.layers_from_config(packet_layers)` 照配置
  建（传已经解析好的 `PACKET_LAYERS` 列表），或者自己传 `layers=[hetu_client.JsonbLayer(), ...]`。首期只支持这三层。
- **`auth_key`**：服务端的 crypto 层配了 `auth_key`（或用 `--authkey` 启动）时必填，握手用它签名。两边不一致时服务端
  拒绝握手，抛 `HandshakeError`。
- **连不上的几种情况**：升级 WebSocket 时被 HTTP 拒绝（比如 429：同一 IP 的匿名连接数用完）抛 `ConnectRefused`，
  `status` 是状态码，`retry_after` 是服务端建议等待的秒数；握手失败或握手完成前连接就断了，抛 `HandshakeError`；超过
  `connect_timeout`（缺省 30 秒）抛 `TimeoutError`；TCP 连不上、DNS 解析失败是 aiohttp 的异常（`OSError` 的子类），
  原样抛出。
- `headers=` 给升级请求加 HTTP 头；`name=` 给连接起个名字，读任务的名字里会带上，排查时好认。

## 调用 `Systems`

```python
result = await c.call_system("buy", item_id)  # 等回复
await c.call_system("move_to", x, z, timeout=5)  # 最多等 5 秒
```

- **回复的内容**：`System` 返回 `ResponseToClient(...)` 时，拿到它包着的内容；返回别的（包括 `None`）时拿到 `"ok"`。
- **三种失败**：
  - `CallRejected`：服务端软拒绝（rej 帧），比如限频的 `RATE_LIMITED`、守卫的 `ClientReject`。`code` 是原因，连接保持。
  - `CallFailed`：`System` 在服务端出错（err 帧）。只在服务端 DEBUG 模式下有；release 模式下服务端直接断开连接。
  - `ConnectionClosed`：还没等到回复连接就断了，`code` 是 close 码。
- **回复按顺序对应。** 服务端按请求的顺序回复，SDK 按顺序把回复交给各个调用，同一条连接上同时发很多调用没有问题。
- **`timeout` 不撤回请求。** 超时只是这次 `await` 不再等（抛 `TimeoutError`），请求已经发出去了，服务端照常执行；
  回复到了照样占它在队列里的位置，然后被丢掉，这样后面的调用不会拿错别人的回复。
- **参数要能被 msgpack 编码**：编码不了（numpy 标量、任意对象）时当场抛 `TypeError`，请求不会发出去。numpy 标量先转成
  `int` / `float`。

**等推送的调用。** `call_system` 的回复在服务端提交后立刻发出，这次写入引起的订阅推送要再晚约一个推送间隔（默认
100ms）才到，所以调用一返回就读订阅数据，读到的还是旧值。要读到新值，用 `call_system_await_push`：返回时，这次调用引起
的、本连接订阅的推送都已经合并进本地数据。

```python
gold = await c.watch_row("Gold", "owner", me)
await c.call_system_await_push("buy", item_id)
print(gold.data["value"])  # 已经是买完之后的值
```

它比 `call_system` 约多等一个推送间隔，期间不耽误同一条连接上别的调用和推送。断开时已经收到回复的按成功返回（提交
确定已经发生），还没收到回复的抛 `ConnectionClosed`。它和订阅本身一样是尽力而为：服务端负载过高时，推送仍可能晚于它
返回。推送因服务端的发送额度（`SERVER_SEND_LIMITS`）积压时，它要等积压发完才返回。

## 订阅

| API | 返回 | 使用场景 |
|---|---|---|
| `watch_row(component, index, value, *, group=None)` | `RowSubscription`，没有匹配行时为 `None` | 按唯一键订一行：自己的血量、自己的钱包 |
| `watch_range(component, index, left, right, limit, *, desc=False, force=True, group=None)` | `IndexSubscription` | 订索引上的一个区间：自己的物品、附近的玩家、排行榜前 N 名 |
| `watch_table(component)` | `IndexSubscription`，不允许时为 `None` | 订整张表，组件要声明 `table_sub=True` |

三个方法都有 `timeout=` 参数，语义同调用。

**本地数据与事件**

- `RowSubscription.data` 是这一行（dict，行删了是 `None`），`row_id` 是行 id；`IndexSubscription.rows` 是
  `{行 id: 行}`。行是服务端推来的 dict，键是列名。
- 行订阅有 `on_update(cb)`、`on_delete(cb)`，回调收到句柄；范围订阅和整表订阅有 `on_insert(cb)`、`on_update(cb)`，
  回调收到 `(句柄, 行 id, 行)`，`on_delete(cb)` 收到 `(句柄, 行 id)`，删除回调里 `rows` 还有这一行。注册返回一个取消函数。
- 回调在读循环里同步调用，不能阻塞，耗时的事自己 `asyncio.create_task`。回调抛异常只记日志，不影响别的回调，也不影响
  之后的推送。
- `await sub.wait_for(predicate, timeout=None)`：调用时和之后每次本地数据变化时检查一次 `predicate(数据)`（行订阅传
  `data`，范围订阅传 `rows`），成立就返回；超时抛 `TimeoutError`，连接断了抛 `ConnectionClosed`。机器人等"建造完成"
  "余额够了"就用它，不用轮询。

```python
items = await c.watch_range("Item", "owner", me, me, 100)
items.on_insert(lambda sub, row_id, row: print("got", row["name"]))
await c.call_system("craft", "sword")
await items.wait_for(
    lambda rows: any(r["name"] == "sword" for r in rows.values()), timeout=10
)
```

**查询的规则**

- **`watch_row` 只订当时那一行。** 按非 `id` 的索引订阅时，服务端订的是当时第一条匹配的行，之后盯这一行的 id，这一行
  不再匹配也不换；没有匹配返回 `None`，之后建出来也不会自动订上。要订"可能还没建出来的行"，用 `force=True` 的单值
  `watch_range`（`left == right`）。
- **`force`**：`watch_range` 的 `force=True`（缺省）即使当前没有行也保持订阅，之后进入区间的行照样推送；`force=False`
  且当前为空时返回 `None`。
- **能按哪些索引查由服务端决定**：非 `id` 的索引要服务端用 `client_query` 开放（见
  [概念 · 客户端能怎么查](concepts.md#客户端能怎么查)）。没开放的查询返回 `None`，连接不断开，原因只写在服务端日志里。
  `id` 只能点查。
- **`limit`** 要是 ≥ 1 的 int，否则当场抛 `TypeError` / `ValueError`，请求不会发出去；超过服务端的 `MAX_RANGE_LIMIT`
  （默认 200）时服务端以 4002 断开。
- **复合索引按组订**：服务端用 `property_field(groupby=...)` 声明的复合索引，用 `group={"zone": 3}` 给出全部分组列的
  值，只订这一组（见 [Unity 客户端 · 按组订阅复合索引](unity-client.md#按组订阅复合索引)）。值只能是 int、bool、整数值
  的 float（都要放得进 64 位整数）、str、bytes，键不能是空串、不能含 `=`；按 `id` 订阅不能带 `group`。这些不合法时当场
  抛 `TypeError` / `ValueError`，请求不会发出去。分组列名写错、值和列类型不符，客户端看不出来，服务端以 4002 断开。字典
  会拷一份，调用之后再改不影响这次订阅。

**生命周期**

- **用完 `dispose()`。** 每次 watch 返回一个新句柄；同一条连接上的同一个订阅共用一份数据，最后一个句柄放掉时才退订。
  句柄也能当上下文管理器用（`with sub:`），退出时放掉。放掉之后 `closed` 为真，不再回调；重复 `dispose()` 没有影响。
- 断开之后句柄留着最后的数据，`closed` 为真，不再更新（首期不恢复订阅）。
- 订阅推送是尽力而为的最终一致：正常负载下推送在变更后 100～200ms 内到；需要强一致的判断交给服务端 `System`。

## 断开与关闭码

```python
code = await c.wait_closed()  # 等到断开，返回 close 码
if hetu_client.is_terminal(code):
    ...  # 4000–4999：不要自动重连
```

| close 码 | 常量 | 含义 | 能不能重连 |
|---|---|---|---|
| 1000 | `CloseCode.NORMAL` | 正常关闭，包括你自己调 `close()` | — |
| 1001 | `CloseCode.GOING_AWAY` | 服务端关服排空 | 可以，稍后再连或换一个节点 |
| 1006 | `CloseCode.ABNORMAL` | 没收到 close 帧就断了（网络断开） | 可以，退避重连 |
| 1011 | `CloseCode.INTERNAL_ERROR` | 服务端内部出错 | 可以，退避重连 |
| 4001 | `CloseCode.KICKED` | 被顶号：同一账号在另一条连接登录 | 不要，重连会把对方顶掉 |
| 4002 | `CloseCode.REJECTED` | 请求被拒：调了不存在的 `System`、无权限、报文非法、发消息超出频率上限等 | 不要，重连后再调一样被断 |

- 4000–4999 都是终态（`hetu_client.is_terminal(code)`）；`ConnectionClosed` 有 `terminal`、`kicked`、`rejected` 三个
  属性可以直接判断。
- 连接断开时，所有还在等的调用抛 `ConnectionClosed`（已收到回复的等推送调用除外），之后再调用、再订阅也抛
  `ConnectionClosed`。`c.closed`、`c.close_code`、`c.close_reason` 是断开后的状态。
- `close()` 可以重复调用；断开之后再调 `wait_closed()` 立刻返回。

## 一个进程开很多连接

```python
import aiohttp
import hetu_client

connector = aiohttp.TCPConnector(limit=0)
async with aiohttp.ClientSession(connector=connector) as http:
    clients = [await hetu_client.connect(url, session=http) for _ in range(1000)]
```

- 共用的 `ClientSession` 一定要 `TCPConnector(limit=0)`：aiohttp 缺省每个 session 最多 100 条连接，WebSocket 也占名额，
  第 101 条连接会一直等到超时（SDK 超时时会在错误消息里点明）。不传 `session` 时每条连接自己建一个。
- 建连含握手（两边各一次 X25519）和登录，一个核每秒大约建 850–1100 条（同时在建 50 条）。并发建连用
  `asyncio.gather` 加信号量限制同时在建的条数。
- 服务端对同一 IP 的匿名连接数、客户端发消息的频率都有上限，超了是 HTTP 429（`ConnectRefused`）或以 4002 断开；推送
  超出服务端的发送额度只会变慢，不断开。SDK 不替你限速。
  回环地址不受匿名连接数限制。
- 客户端每收一帧推送约花 33–43µs CPU，一个核大约能收 2.3～3 万帧/秒（`benchmark/client_sdk_cost_result.md`）。推送
  密集的压测里，客户端收一帧大约是服务端推一帧的两倍贵，机器人用的核数要按服务端 worker 核数的两倍左右准备。

## 压测钩子

`connect(..., observer=...)` 传一个 `hetu_client.Observer` 的子类，方法全部可选：

```python
from collections import Counter

import hetu_client


class Stats(hetu_client.Observer):
    def __init__(self):
        self.latency = []
        self.outcomes = Counter()

    def on_replied(self, kind, target, outcome, seconds, nbytes):
        self.latency.append(seconds)
        self.outcomes[target, outcome] += 1
```

| 方法 | 什么时候调 |
|---|---|
| `on_sent(kind, target, nbytes)` | 每发一条消息。`kind` 是 `rpc` / `rpcs` / `sub` / `unsub` / `raw`，`target` 是 `System` 名或组件名 |
| `on_replied(kind, target, outcome, seconds, nbytes)` | 每收到一条回复。`outcome` 是 `ok` / `rejected` / `failed` / `null`（订阅回了 None）/ `late`（等的一方已经超时或取消）；`seconds` 从写 socket 之前量到回复解码完 |
| `on_synced(target, seconds)` | 等推送的调用等到了推送 |
| `on_pushed(component, sub_id, rows, nbytes)` | 每收到一次订阅推送 |
| `on_closed(code)` | 连接断开 |

钩子在发送路径和读循环里同步调用，要便宜；抛出的异常只记日志。`nbytes` 是线上的字节数。不挂钩子也能看总量：
`c.frames_sent`、`c.bytes_sent`、`c.frames_received`、`c.bytes_received`，握手的两帧也算在内。

## 首期没有的

- **自动重连（会话层）**：断线后不重连、不重跑登录、不恢复订阅，连接断了就是断了；需要时自己重新 `connect`、登录、订阅。
  Unity SDK 的 `HeTuSessionClient` 那一套（自动重连、恢复订阅、调用结果未知、探活）放在第二期。
- **brotli / zstd 层**：服务端配了这两种压缩层时连不上，`layers_from_config` 抛 `NotImplementedError`。

## 下一步

- **[Unity 客户端](unity-client.md)** — 同一套协议的游戏客户端，订阅与关闭码的说明更详细。
- **[高级](advanced.md)** — `System` 副本、计划中的将来调用、原始 `Endpoints`、自定义管道层等引擎内部机制。
- SDK 的源码与 README 在仓库的 `ClientSDK/python/`。
