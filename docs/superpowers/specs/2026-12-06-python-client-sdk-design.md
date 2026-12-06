# HeTu Python 客户端 SDK 设计（`ClientSDK/python`）

- 日期：2026-12-06
- 仓库：`HeTu`（分支 `dev`）
- 首个使用方：`ssw_re_server` 的真实栈压测机器人（`tools/grindsim/src/grindsim/stack/bots.py` 的后继）
- 状态：已实现（分支 `feat/python-client-sdk`，实施计划 `docs/superpowers/plans/2026-12-06-python-client-sdk.md`，实施记录在计划末尾；游戏仓库的 grindsim 在分支 `feat/grindsim-hetu-client`）

## 1. 背景

HeTu 现有两个客户端：Unity 包（`ClientSDK/unity/cn.hetudb.clientsdk`）和纯 .NET 的 `HeadlessHeTuClient`
（`ClientSDK/csharp`，链接 Unity 包的源码）。没有 Python 客户端。

需要 Python 客户端的地方有两类：

- **压测机器人。** 游戏的真实栈压测（ssw 的 `grindsim.stack`）是 Python 写的：摆场直接用
  `hetu.local.open_local_app` 调真 System，登录票用服务端的签票函数，机器人和摆场共用这些代码。C# 的
  `HeadlessHeTuClient` 用不上它们（客户端仓库的 `Tools/ChatStress` 用它压过大厅聊天，场景简单），而且它每条
  连接一个泵线程。
- **HeTu 自己的 benchmark 和测试。**

现在这些地方各自手写了一份客户端，共 6 处：

| 位置 | 用途 | 加密层的 hello |
|---|---|---|
| `benchmark/ya_hetu_rpc.py`、`connect_storm.py`、`sub_budget_ws.py`、`sub_scenarios_ws.py` | 服务端压测 | 未签名的旧格式 |
| `tests/fixtures/server_harness.py` | 测试 harness 的客户端连接 | 未签名的旧格式（pynacl 生成密钥） |
| `ssw_re_server/tools/grindsim/src/grindsim/stack/bots.py` | 真实栈压测机器人 | H2A1 签名 |

`tests/test_pipeline.py` 也自己拼了签名版 hello、调了 `CryptoLayer.client_handshake()`，但它测的是服务端的层本身
（对照 pynacl 和 RFC 7748 的已知向量），不是客户端，不在要换的范围里。

共同的问题：

1. **借服务端的层当客户端用。** `hetu/server/pipeline` 的层只实现了服务端那一侧。大家先调
   `MessagePipeline.handshake()`（加密层按服务端的逻辑把对端公钥当成客户端公钥，白生成一对密钥），再手工把
   加密层的上下文换成 `CryptoLayer.client_handshake()` 的结果。`ZlibLayer.__init__` 会按本进程加载的组件生成
   一份 zlib 字典并 `print` 一行：客户端每开一条连接都做一次，生成的字典也用不上（握手时用服务端发来的）。
2. **协议语义各管各的。** 回复按顺序对应、`sync`、重复订阅、退订时机、关闭码，各处自己处理或者不处理；
   `bots.py` 只数帧，不维护订阅数据。
3. **服务端改协议时，这些副本不会报错**，只会悄悄坏掉。

## 2. 目标

1. 独立的 Python 包，放 `ClientSDK/python/`，和 Unity、C#、JS 并列。只依赖 `aiohttp`、`msgspec`、
   `cryptography`，**不依赖 hetudb**：import 它不会带上服务端。
2. 连接层，语义对齐 C# 的 `HeTuClientBase`：握手、`call_system`、`call_system_await_push`、
   `watch_row` / `watch_range` / `watch_table`（本地行数据、变化事件、等条件成立）、关闭码与异常。
3. 一个进程开多条连接，没有单例。压测机器人一个进程几百条。
4. 给压测用的观察钩子：每次发送、回复（耗时、结果）、推送、断开各回调一次。
5. HeTu 的测试套件用真服务器跑它的交叉测试和集成测试：服务端改了协议而客户端没跟上，CI 当场红。
6. 换掉上面 6 处手写客户端。

## 3. 非目标（首期不做）

- **会话层**：自动重连、重连后重跑登录、恢复订阅、断线时在途调用报"结果未知"、探活。放第二期（§12）。连接层
  断开就是断开，如实交给调用方。这和 `HeadlessHeTuClient` 首期的取舍一样（它的设计稿：「压测要如实暴露断连」）。
- **brotli / zstd 层和自定义层的客户端实现。** 游戏实际只用 jsonb + zlib + crypto（Unity 也只支持这三层）。层的
  接口留着，用到再加。
- 同步 API；类型化的行（行就是 dict）；`hetu build` 生成 Python 代码。
- 发 PyPI。首期用路径依赖，同 `HeadlessHeTuClient` 首期不发 NuGet。
- 客户端限频。SDK 不替调用方排队限速，超了照样被服务端以 4002 断开，如实报出来。

## 4. 协议摘要

实现照这一节写。权威源是 `hetu/server/receiver.py`、`hetu/server/websocket.py`、`hetu/server/pipeline/`，
有出入以代码为准。

### 4.1 握手

1. WebSocket 连到 `/hetu/<instance>`。
2. 客户端先发一帧：每个要握手的层给一条 hello，按层的顺序排成列表，msgpack 编码后直接发（这一帧不过 zlib 和
   加密）。默认三层里 jsonb 不握手，列表是 `[zlib 的 hello, crypto 的 hello]`。
   - zlib 的 hello 是空字节串，表示用服务端的字典。
   - crypto 的 hello：配了 auth_key 时是 92 字节的签名版：`b"H2A1"` + X25519 公钥（32 字节）+ 时间戳（8 字节，
     C# 现在填 0，服务端不校验）+ 随机数（16 字节）+ 前 60 字节的 HMAC-SHA256（32 字节，密钥是 auth_key）。
     没配 auth_key 时是旧格式，只有 32 字节公钥。服务端配了 auth_key 就只收签名版；没配时两种都收，也不验签名。
3. 服务端回一帧 msgpack 列表，按同样的顺序给各层的回复：zlib 的字典、服务端的 X25519 公钥。
   - 握手失败（条数不对、签名不对、格式认不出）时回空列表，再以 4002 断开；
   - 实例名不存在时不回，直接 4002；
   - 10 秒内没收到 hello 也是 4002。
4. 之后每一帧都依次过 jsonb → zlib → crypto，收的时候倒过来：
   - jsonb：msgspec 的 msgpack，缺省设置。
   - zlib：wbits 15，字典用服务端发来的；每条消息 `compress` 之后 `flush(Z_SYNC_FLUSH)`，两个方向各是一条连续
     的流。客户端自己压缩用 level 1（同服务端缺省）。
   - crypto：会话密钥 = BLAKE2b-256（X25519 共享点）；ChaCha20-Poly1305；nonce 不上线路，是方向字节（客户端发
     `0xff`、服务端发 `0x00`）加 11 字节大端计数，每个方向从 1 开始，每帧加一。

### 4.2 消息

客户端发（握手之后，都是列表）：

| 消息 | 格式 | 回复 |
|---|---|---|
| 调用 | `["rpc", system, *args]` | 一条，按顺序：`["rsp", payload]`；软拒绝 `["rej", system, code]`；System 出错 `["err", system, reason]`（只在服务端 DEBUG） |
| 等推送的调用 | `["rpcs", sync_id, system, *args]` | 同上；回了 `rsp` 的，之后再来一帧 `["sync", sync_id]` |
| 行订阅 | `["sub", comp, "get", index, value(, group)]` | 一条：`["sub", sub_id, row]`；没有匹配或不可见时 `["sub", None, None]` |
| 范围订阅 | `["sub", comp, "range", index, left, right, limit, desc, force(, group)]` | `["sub", sub_id, rows]`；`force` 为假且为空时 `["sub", None, []]` |
| 整表订阅 | `["sub", comp, "table"]` | `["sub", sub_id, rows]`；没权限、没声明 `table_sub`、超行数时 `["sub", None, []]` |
| 退订 | `["unsub", sub_id]` | 无 |

- 回复不带请求 id，按请求的顺序回来。`unsub` 没有回复。服务端 DEBUG 下非法订阅回 `["sub", "fail", [...]]`，
  release 下直接断开。
- 服务端主动发两种帧，都不占回复顺序：
  - 推送 `["updt", sub_id, {row_id: 行 | None}]`：同一个订阅的变化合成一帧，`None` 是删除或移出范围；
  - `["sync", sync_id]`：可能比它对应的 `rsp` 先到。
- 行订阅的 sub_id 总是按行 id 的那种（`"Comp.id[<row_id>:None:1][:1]"`）：按别的索引订阅时，服务端先查到第一条
  匹配的行，之后盯这一行。
- `sync_id` 的范围是 0..2^31−1，每连接递增，服务端只校验类型和范围，原样带回。
- 行是 dict：字段名 → 值，含 `id`，不含隐藏字段和 `_version`。
- `rsp` 的 payload 是 System / Endpoint 返回的 `ResponseToClient` 的内容；返回别的（包括普通值）一律回 `"ok"`。
- 另有 `["motd"]`，服务端回一个不过管线的文本帧，SDK 不用。

### 4.3 断开

| 码 | 意思 | 能不能重连 |
|---|---|---|
| 1000 | 正常关闭 | — |
| 1001 | 服务端关服排空 | 能 |
| 1006 | 没收到 close 帧就断了 | 能 |
| 1011 | 服务端出错（release 下 System 抛异常、后端连不上等） | 能，要退避 |
| 4001 | 被顶号：同一账号在别处登录 | 不能 |
| 4002 | 被拒：非法调用、报文不对、收发超限、订阅数超限、limit 越界 | 不能 |

4000–4999 都是终态（同 C# 的 `HeTuCloseCode.IsTerminal`）。升级 WebSocket 之前还可能被 HTTP 429 拒：同一 IP 的
匿名连接数（`MAX_ANONYMOUS_CONNECTION_BY_IP`，默认 10，登录后不再算）或短连接额度（`SHORT_CONNECTION_LIMITS_BY_IP`）
用完了。

### 4.4 服务端限额（`CONFIG_TEMPLATE.yml` 的默认值）

| 配置 | 未登录 | 登录（elevate）后 |
|---|---|---|
| `CLIENT_SEND_LIMITS` / `SERVER_SEND_LIMITS`（令牌桶） | 突发 10 条，长期每秒 1 条 | 每档的 n × 10 |
| `MAX_ROW_SUBSCRIPTION` / `MAX_INDEX_SUBSCRIPTION` / `MAX_TABLE_SUBSCRIPTION` | 10 / 1 / 1 | × 50 |
| `MAX_RANGE_LIMIT` | 200 | 不变 |

超了都是 4002。机器人一登录就订十几张表、同一个 IP 开几百条连接时要留意这几项。

## 5. 协议层：客户端自己实现一份

**决定**：`hetu_client` 自己实现 jsonb、zlib、crypto 三层的客户端一侧，不 import 服务端代码。和服务端的层能不能
互通，由 HeTu 测试套件里的交叉测试保证（§9.2）。

理由：

- 包要独立、要轻，不能 import `hetu`（会带上 numpy、redis 等）。
- 要重写的只有编解码：msgpack 用同一个库，zlib 是标准库的流式压缩，加密是 `cryptography` 的
  ChaCha20-Poly1305 加隐式 nonce，三层合计约一百行。订阅、回复对应这些客户端逻辑本来就要新写；C# 也是独立
  实现的一份。
- 交叉测试在同一个仓库、同一次 CI 里拿服务端的层和客户端的层对跑。现在 `test_pipeline.py` 的客户端一侧用的
  就是服务端的层，等于自己测自己；换成客户端包的层才真正测到互通。

否决的做法（服务端改为依赖客户端包、两边共用一份层）见 §13。

接口：

```python
class ClientLayer:
    """客户端一侧的层。一条连接一份实例，握手得到的状态存在实例里。"""

    handshake_required: bool = True

    def client_hello(self) -> bytes: ...
    def client_handshake(self, reply: bytes) -> None: ...
    def encode(self, data: bytes | list | dict) -> bytes | list | dict: ...
    def decode(self, data: bytes | list | dict) -> bytes | list | dict: ...


class ClientPipeline:
    def __init__(self, layers: list[ClientLayer]): ...
    def hello(self) -> bytes: ...  # 第一帧
    def handshake(self, reply_frame: bytes) -> None: ...  # 空列表、条数不对时抛 HandshakeError
    def encode(self, message: list) -> bytes: ...
    def decode(self, frame: bytes) -> list | dict: ...
```

- 层的种类和顺序必须和服务端的 `PACKET_LAYERS` 一致（同 C# 的 `SetupPipeline`）。
  - `default_layers(auth_key=None)` 给出和服务端默认配置相同的三层。
  - `layers_from_config(packet_layers, auth_key=None)` 照 `config.yml` 的 `PACKET_LAYERS` 建；遇到不认识的
    `type` 报错，并说明首期只支持哪几种。
- 签名版 hello 的布局照抄 C#（时间戳 8 字节填 0、随机数 16 字节）。服务端以后要校验时间戳时，两个 SDK 一起改。

## 6. 连接层 `HeTuClient`

### 6.1 公开 API

```python
import hetu_client

client = await hetu_client.connect(
    "ws://127.0.0.1:2466/hetu/pytest",
    auth_key="pytest",     # 服务端 crypto 层配了 auth_key 时必填；不给就发未签名的旧格式
    layers=None,           # 缺省 default_layers(auth_key)；给了就用它，auth_key 不再起作用
    observer=None,         # 压测钩子，§6.6
    session=None,          # 共用的 aiohttp.ClientSession；不给就自己建一个，close 时关掉。共用的要用
                           # TCPConnector(limit=0)：aiohttp 缺省每个 session 最多 100 条连接，WebSocket 也占
                           # 名额，满了之后新连接一直等到 connect_timeout（2026-12-06 在 aiohttp 3.14.5 上实测）
    headers=None,          # 升级请求的额外 HTTP 头（经网关时、测试里装成别的 IP 时用）
    connect_timeout=30.0,  # TCP + 升级 + 握手回复
    name=None,             # 日志里区分连接
)
# 也可以 async with hetu_client.connect(...) as client:
# 同 aiohttp 的 ws_connect，返回的对象既能 await 也能 async with

reply = await client.call_system("login", token)
reply = await client.call_system_await_push("build", planet, slot)  # 返回时，这次调用引起的推送已经到了
row = await client.watch_row("Character", "owner", uid)  # RowSubscription | None
fleets = await client.watch_range("Fleet", "owner", uid, uid, 16)  # IndexSubscription | None
names = await client.watch_table("PlayerName")  # IndexSubscription | None
await fleets.wait_for(lambda rows: any(r["state"] == 2 for r in rows.values()), timeout=60)
fleets.dispose()
await client.close()

client.closed  # bool
client.close_code  # 断开后是 int（没收到 close 帧记 1006），之前是 None
await client.wait_closed()  # 等到断开，返回 close 码
```

所有调用和订阅都可以给 `timeout=`（秒），缺省不限时（§6.2）。

### 6.2 调用

- `call_system(system, *args)`：发 `rpc`。
  - `rsp` → 返回 payload；
  - `rej` → 抛 `CallRejected(system, code)`；
  - `err` → 抛 `CallFailed(system, reason)`。
  - release 模式下 System 抛异常、调用不合法时，服务端直接断开，调用方拿到 `ConnectionClosed`（1011 / 4002）。
- `call_system_await_push(system, *args)`：发 `rpcs`。
  - `sync_id` 每连接从 1 递增，到 2^31−1 之后回到 1。
  - `rsp` 和 `sync` 都到了才返回，谁先到都行；`rej` / `err` 立即抛（服务端不发 sync）。
  - 断开时已收到 `rsp` 的按成功返回（提交确定发生了），没收到的抛 `ConnectionClosed`。同 C#。
- **超时与取消。** 回复没有请求 id，等待者在回复队列里的位置不能撤，撤了之后的回复就会对错人。所以超时
  （抛 `TimeoutError`）或调用方的任务被取消时，只把这个位置标成"没人等"，回复到了就丢掉；迟到的订阅回复如果带着
  sub_id、又没有句柄要它，按 §6.3 的规则退订。连接不断。
- 参数必须能被 msgpack 编码（msgspec 只认内置类型，numpy 标量要先转成 int / float）。编码在登记和发送之前，
  失败直接抛出，不占回复队列的位置。

### 6.3 订阅

对齐 C# 的"共享核心 + 句柄"（`Subscription.cs`）。

**三种订阅**

- `watch_row(component, index, value, *, group=None)` → `RowSubscription | None`。按非 id 索引时，服务端订的是
  当时第一条匹配的行，之后这一行不再匹配也不换；没有匹配就返回 None，之后建出来也不会自动订上。要订"可能还没建
  出来的行"，用 `force=True` 的单值 `watch_range`（同 C#）。
- `watch_range(component, index, left, right, limit, *, desc=False, force=True, group=None)` →
  `IndexSubscription | None`。`force` 为假且当前为空时返回 None。
- `watch_table(component)` → `IndexSubscription | None`。

**共享与计数**

- 每次 watch 返回一个新句柄。同一连接上的同一个订阅只有一个核心，核心持有服务端订阅和本地数据；第二次 watch
  同一个订阅不再发 `sub`，直接挂到已有的核心上。
- 怎么判"同一个"：发 `sub` 之前按客户端自己的查询键查。键由查询的各项拼成元组，值带上类型：str、bytes、数
  各不相同；数不分 int / float / bool，`True` 与 `1`、`3` 与 `3.0`、`-0.0` 与 `0` 是同一个键（服务端把它们当成
  同一个值，同 C#）。只要求不同的查询不撞键，不必和服务端的 sub_id 一样。认不出的同一订阅（按非 id 索引的
  `watch_row` 落到同一行、两次都还在途）在回复到达后按服务端的 sub_id 归并，客户端的键记成它的别名（同 C#）；
  退订时别名一起删掉。
- 句柄 `dispose()` 只放掉自己。核心的最后一个句柄放掉、而且这个 sub_id 登记的还是这个核心时，才退订。服务端
  对同一连接上的重复订阅不计数，一次 `unsub` 就撤掉，所以计数只能在客户端做。客户端合并之后，服务端也不会
  再打"数据重复订阅"的警告。
- **有 `sub` 在途时不发 `unsub`。** 不按 id 的 `watch_row` 可能正落在要撤的那个订阅上。退订先挂起，等在途的
  `sub` 全部回来，再看这个 sub_id 有没有被新的核心登记：有就丢掉这次退订，没有才发。断开时丢掉挂起的退订。
  C# 否决过"只挂起可能撞上的那些"：客户端拼的键和服务端的 sub_id 不总是一样，漏判一次就把竞态带回来了。

**本地数据与事件**

- `RowSubscription.data: dict | None`、`.row_id`；`IndexSubscription.rows: dict[int, dict]`。
- 推送逐行合并：
  - 行订阅收到 `None` = 行删了（`data` 置 None，订阅还在）；
  - 范围订阅收到 `None` = 删除或移出范围（本地没有这行就忽略）；收到行 = 新增或更新。
- 事件：行订阅 `on_update(cb)`、`on_delete(cb)`；范围订阅 `on_insert(cb)`、`on_update(cb)`、`on_delete(cb)`。
  注册返回一个取消函数。
- 回调在读循环里同步调用，不能阻塞，耗时的事自己 `create_task`。回调抛异常只记日志，不影响别的句柄，也不影响
  之后的推送。
- `wait_for(predicate, timeout=None)`：调用时和之后每次本地数据变化时检查一次，成立就返回。机器人等"建筑升完了"
  "舰队到了"用。
- 断开后句柄留着最后的数据，`closed` 为真，不再更新（首期不恢复）。

**本地校验**（类型不对抛 `TypeError`、值不对抛 `ValueError`，都不发出去，免得服务端以 4002 断开）

- `limit` 是 ≥ 1 的 int（bool 不算）。上限是服务端的 `MAX_RANGE_LIMIT`，客户端不知道，留给服务端判。
- `group`（同 C# 的 `CopyGroup`）：键是 str，不能是空串、不能含 `=`；值是 int、bool、整数值的 float（都要放得
  进 64 位整数：−2^63 ≤ x < 2^64）、str、bytes（bytearray / memoryview 拷成 bytes），原样发出、不换类型。拷一份
  再用，调用方事后改字典不影响已经发出去的订阅。空字典等于没给。
- 按 `id` 订阅不能带分组值：`id` 不是复合索引，服务端以 4002 断开（同 C#）。

### 6.4 读循环、发送与断开

- 一条连接一个读任务：按到达的顺序逐帧解密、解压、解码，再分派：
  - `rsp` / `rej` / `err` / `sub` → 交给回复队列的队头；
  - `updt` → 按 sub_id 找核心、合并、发事件；找不到的（已经退订了）丢掉；
  - `sync` → 按 id 找等推送的调用；找不到的（已因 rej / err 结束）丢掉；
  - 文本帧（只有 `motd` 会有）→ 忽略。
- 发送：编码、登记等待者、写 socket 三步在一把 `asyncio.Lock` 里做。加密的 nonce 和 zlib 的流都在编码时前进，
  帧必须按编码的顺序上线路；等待者必须在写 socket 之前登记，回复才不会比登记先到。
  写失败（连接在断）时调用方直接拿到 `ConnectionClosed`；登记的位置照旧留着、由读循环收尾，它的 future 撤掉，
  收尾时就不会往没人等的 future 里塞异常（asyncio 会报 "Future exception was never retrieved"，PR #257 的 CI
  日志里出现过）。
- aiohttp 的 `ws_connect` 参数：
  - `compress=0`：不协商 permessage-deflate，同桌面客户端（HeTu 自己已经压缩过）；
  - `max_msg_size=0`：不限，整表订阅可能很大；
  - `autoping=True`。
- 断开（收到 close 帧、socket 出错、主动 `close()`）时：
  - 记下 close 码；
  - 已收到 `rsp` 的等推送调用按成功完成，回复队列里其余的等待者抛 `ConnectionClosed`；
  - 丢掉挂起的退订，句柄标 `closed`；
  - 调 `observer.on_closed`。
- 主动 `close()` 一开始就记下"在关"：之后的断开一律按 1000 算，新的调用、订阅抛 `ConnectionClosed(1000)`，退订不再发。
  aiohttp 在别的任务卡在 `receive()` 时 close，先让那次 `receive()` 返回，这时还没握完关闭、没有 close 码；照
  transport 的 close 码收尾会把主动关闭报成 1006（Task 11 的真实栈冒烟查出来的）。
- 服务器没发 close 帧就断了（进程被 SIGKILL，内核替它收尾）报 1006。这依赖 aiohttp 的实现细节：读到 EOF 时
  `client_ws.py` 先记 1000（`WSCloseCode.OK`），随后回 close 帧写不进已关的传输，才改成 1006。收尾后实测过：真起
  单 worker 的服务器，websockets、裸 aiohttp、SDK 同时连着，asyncio 与 uvloop 各 3 轮，SIGKILL 时 `wait_closed()`
  和在途的调用都是 1006（websockets 看到的是没有 close 帧），SIGINT 时三种客户端都是 1001。SDK 测试里没有真 socket
  的用例守着这一点，升级 aiohttp、改走 wss / 代理时要复查。
- 升级被 HTTP 拒（aiohttp 的 `WSServerHandshakeError`）时，转成 `ConnectRefused(status, retry_after)`。

### 6.5 异常

```
HeTuError
├── HandshakeError        握手被拒（回了空列表）、回复格式不对、握手完成前就断开（带 close_code）
│   └── ConnectRefused    升级 WebSocket 之前被 HTTP 拒：status（如 429）、retry_after
├── ConnectionClosed      连接断了：code、reason；terminal（4000–4999）、kicked（4001）、rejected（4002）
├── CallRejected          rej 帧：system、code（如 RATE_LIMITED）
├── CallFailed            err 帧：system、reason（只在服务端 DEBUG）
└── SubscribeFailed       服务端 DEBUG 下的 ["sub", "fail", ...]
```

超时用内置的 `TimeoutError`。`connect` 在共用的 session 上超时、而这个 session 有连接数上限时，`TimeoutError` 的
消息里点明这个上限和 `TCPConnector(limit=0)` 的改法：名额满了时 `ws_connect` 只是干等，超时本身看不出原因。

TCP 连不上、DNS 解析失败等网络错误原样抛 aiohttp 的异常（`aiohttp.ClientConnectorError` 等，都是 `OSError` 的
子类），不另包一层。第二期的会话层按 `OSError` 判断可以重试。

`CloseCode` 常量和 `is_terminal(code)` 同 C# 的 `HeTuCloseCode`。

### 6.6 观察钩子

```python
class Observer:
    """方法全部可选，缺省什么也不做。在发送路径和读循环上同步调用，要便宜。"""

    def on_sent(self, kind: str, target: str, nbytes: int) -> None: ...
    def on_replied(
        self, kind: str, target: str, outcome: str, seconds: float, nbytes: int
    ) -> None: ...
    def on_synced(self, target: str, seconds: float) -> None: ...
    def on_pushed(self, component: str, sub_id: str, rows: int, nbytes: int) -> None: ...
    def on_closed(self, code: int) -> None: ...
```

- `kind`：`rpc` / `rpcs` / `sub` / `unsub` / `raw`；`target`：System 名或组件名。
- `outcome`：`ok` / `rejected` / `failed` / `null`（订阅回了 None）/ `late`（等的一方已经超时或取消）。
- `seconds` 从写 socket 之前量到回复解码完；`on_synced` 量到 `sync` 到达。`nbytes` 是线上的字节数。
- 另有 `client.frames_sent / bytes_sent / frames_received / bytes_received` 四个计数，不挂钩子也能看总量。握手的
  两帧（hello 与回复）也算在内（同 C#：第二期的探活按收到的帧数判断）。
- 聚合（直方图、分位数）留给压测工具，SDK 不做。

## 7. 并发与正确性要点

- 一条连接的编码、解码都在事件循环线程上：收只有一个读任务，发在锁里。不用线程。
- 帧按编码的顺序上线路；等待者在写 socket 之前登记；回复按顺序交给队头；`sync`、`updt` 不进回复队列。
- 等待者超时、被取消都不撤位置（§6.2）。
- 有 `sub` 在途时不发 `unsub`（§6.3）。
- 读循环里不 `await` 用户代码，回调不能把读循环卡住。
- 没有全局状态：一个进程任意多条连接，可以共用一个 `aiohttp.ClientSession`。

## 8. 打包、依赖与版本

目录：

```
ClientSDK/python/
├── pyproject.toml          # name = "hetudb-client"
├── README.md
├── CLAUDE.md
├── src/hetu_client/
│   ├── __init__.py         # 公开 API
│   ├── pipeline.py         # 客户端一侧的层、ClientPipeline、default_layers、layers_from_config
│   ├── client.py           # HeTuClient、connect
│   ├── subscription.py     # 核心与句柄
│   ├── errors.py           # 异常、CloseCode
│   └── observer.py
└── tests/                  # 不连服务器的单元测试
```

- 依赖：`aiohttp~=3.14`、`msgspec>=0.20.0`、`cryptography>=45.0.1`（版本下限同 hetudb）。
  `requires-python >= 3.14`（同 HeTu，CI 只测 3.14）。
- 构建：setuptools，同 HeTu。
- 版本：独立版本号，从 0.1.0 起（同 Unity 包的做法），README 写配套的服务器版本；协议有不兼容的改动时两边一起升。
- HeTu 仓库：
  - `ClientSDK/python` 加进 `[tool.uv.workspace] members`；`dev` 组加 `hetudb-client`，`[tool.uv.sources]`
    指向 workspace；`benchmark` 成员同样依赖它。
  - hetudb 本身**不**依赖它，只有测试和 benchmark 用。
  - CI（`ci.yml`）：`pip install -e ClientSDK/python` 放在装 dev 组之前；另加一步跑 `ClientSDK/python/tests`
    （根 pytest 配置的 `norecursedirs` 排除了 `ClientSDK`）。
- 游戏仓库：`tools/grindsim` 加 `hetudb-client = { path = "../../../HeTu/ClientSDK/python", editable = true }`，
  同各包依赖 hetudb 的写法。

## 9. 测试

### 9.1 客户端单元测试（`ClientSDK/python/tests/`，不连服务器、不 import hetu）

用内存里的假传输，加上只有 jsonb 一层的管线，按脚本发服务端的帧：

- 回复按顺序对应；`rej` / `err`；`sync` 在 `rsp` 之前、之后；断开时已收到 `rsp` 的等推送调用按成功完成。
- 超时、取消不撤位置，迟到的回复丢掉；迟到的订阅回复触发退订。
- 重复 watch 共用核心；最后一个句柄放掉才退订；有 `sub` 在途时退订挂起，等它们回来后，被重新登记的那些丢掉。
- 推送合并与事件；回调抛异常不影响别的句柄；`wait_for`。
- `limit`、`group` 的本地校验。
- 参数编码失败不占回复队列的位置。
- `connect` 本身：对端是本地的 aiohttp 服务器（只做 WebSocket 升级，不是 HeTu）。HTTP 429 带 `Retry-After` →
  `ConnectRefused`；握手中途被 4002 断开 → `HandshakeError(close_code=4002)`；不回 hello → `TimeoutError`；
  共用 session 名额满了 → 消息里带 `limit=0` 的 `TimeoutError`。

### 9.2 交叉测试与集成测试（HeTu `tests/test_client_sdk_*.py`）

- **管线互通**：客户端的层对服务端的层，两个方向各跑一串帧（验证 nonce 和 zlib 流的连续）。握手的几种组合：
  两边配同一个 auth_key；两边配的不一样（服务端拒）；服务端没配（签名版和旧格式都收）；服务端配了而客户端发
  旧格式（服务端拒）。
- **端到端**（`ServerHarness` + `tests/app.py`；后端照现有 ws 测试的做法选，sqlite 不用 Docker）：
  - 连接、登录（`login`）、调用；`rej`（限频的 `rate_limited_add`、守卫的 `guarded_add`）；DEBUG 下的 `err`；
    release 下 System 抛异常断开 1011、调不存在的 System 断开 4002。
  - 等推送的调用：返回时推送已经合并进本地数据。`sync` 先于 `rsp` 的次序端到端很难稳定地造出来，由客户端单元
    测试覆盖。
  - 三种订阅的初始数据与推送（增、改、删、移出范围）；`force` 为假的空范围返回 None；没声明 `table_sub` 的整表
    订阅返回 None。
  - 同一账号在第二条连接上顶号登录，第一条收到 `ConnectionClosed(4001)`。
  - 探活契约：发 `["sub", "Connection", "get", "id", 0]` 回 `["sub", None, None]`，连接不断。第二期会话层的
    `check_alive` 要靠它；`tests/test_sdk_probe_contract.py` 已经从服务端一侧钉着。
  - 同一个事件循环、一个共用的 session（`limit=0`）里 120 条连接并发登录、订阅：超过 aiohttp 缺省的 100 条名额。
  - 匿名连接数到上限时抛 `ConnectRefused(429)`。
- `server_harness.py` 的客户端一侧换成 `hetu_client` 的管线。harness 仍然收发解码后的原始消息，协议层面的测试
  不受影响。`test_pipeline.py` 测的是服务端的层本身，不动。

为了测服务端的拒绝路径，客户端留一个 `send_raw(message, *, expect_reply)`：绕过本地校验，只给测试和排查用。

### 9.3 对照 C# 的用例清单

C# 连接层的用例逐条过一遍：适用的写成 Python 用例，不适用的在实施计划里写明原因。

| C# 用例 | 条数 | 对照 |
|---|---|---|
| `SubscriptionHandleTest.cs` | 25 | 全部 |
| `CallSystemAwaitPushTest.cs`、headless 的 `CallSystemAwaitPushTests.cs` | 15 + 15 | 全部 |
| `CallRejectTest.cs`、headless 的 `CallRejectTests.cs` | 4 + 4 | 全部 |
| headless 的 `HeadlessHeTuClientTests.cs` | 12 | 不涉及泵线程 / 调用方线程的部分（连接、关闭码、编码失败、本地校验、分组拷贝） |
| headless 的 `AwaitPushIntegrationTests.cs` | 6 | 对真服务器：返回之前推送已到（私有 / 共享、行 / 区间、进出区间），对应端到端用例 |
| `CompositeIndexGroupTest.cs` | 26 | 分组值的校验与拷贝；客户端查询键只要求单射，格式不必和 C# 一样 |
| `ConnectionSemanticsTest.cs`、`SubscriptionTest.cs` | 2、15 | 不涉及恢复的部分（恢复属于会话层） |
| `ProbeTest.cs` | 7 | 首期只验服务端契约，探活本身在第二期 |
| `SessionClientBaseTest*.cs` | 153 | 第二期 |
| `FrameTimerQueueTest`、`FutureTest`、`LoggerTest`、headless 的 `SerialExecutorTests`、`WebSocketTransportTests` | 9、22、10、2、3 | 不适用：C# 自己的基础设施 |

### 9.4 Benchmark

`benchmark/client_sdk_cost.py`：一个进程开 N 条连接，量两样：

1. 客户端每收一帧推送花多少 CPU（aiohttp 收帧、解密、解压、解码、合并进订阅、事件循环，全算上）；
2. 连接 + 握手 + 登录 + 订阅每秒能建多少条。

服务端由脚本用 `hetu start` 起一个 worker（SQLite，库建在临时目录），应用 `benchmark/client_sdk_app.py`：每条连接
订一个 zone，写入方按速率改一个 zone 的全部行。收到的行数要等于"改了的行数 × 订阅者数"，不等说明有丢失，数据作废。
结果写进 `benchmark/client_sdk_cost_result.md`，同其他 benchmark。

原型实测（2026-12-06，16 线程笔记本，客户端、服务端各绑一个 P 核，Python 3.14.10、aiohttp 3.14.5）：1000 条连接
建连约 860 条/秒（同时在建 50 条）；推送 1000 帧/秒时客户端每帧约 40 µs CPU，3850 帧/秒时约 34 µs（0.13 核）。
其中纯解码（解密 + 解压 + msgpack）每帧只有 1.3–3.3 µs，其余是 aiohttp 收帧、事件循环与合并。一个核按这个开销能收
约 2.5 万帧/秒。服务端推一帧约 17–19 µs worker CPU（`benchmark/sub_scenarios_result.md` 的聊天场景），客户端收一帧
大约贵一倍：推送密集的压测，机器人的核数要按服务端 worker 核数的两倍左右准备，不然先到头的是客户端。
（初稿写的是"压测时瓶颈在服务端"，没和服务端每帧的开销比，Task 8 时改正。）

实施后实测（同一台机器、同样绑核，`benchmark/client_sdk_cost_result.md`）：三档（100 条 / 50 次每秒、1000 条 / 100 次
每秒、1000 条 / 400 次每秒）每帧 42.8 / 40.7 / 33.2 µs，建连 1097 / 857 / 875 条/秒，`row_ratio` 都是 1.0，和原型一致。

## 10. 换掉现有的手写客户端

- HeTu（和 SDK 同一个 PR）：4 个 benchmark、`server_harness.py`。
- 游戏仓库（另提交）：`grindsim/stack/bots.py` 的 `Conn` 换成 `hetu_client`。推送的帧数、字节和非正常断开改由
  `observer` 数；RPC 延迟仍在机器人里围着调用计时（rej 算拿到回复，超时、断开不计），和原来一样，之前几轮压测的稳态
  读数能直接比（登录延迟不能，见下）。共用的 `ClientSession` 用 `TCPConnector(limit=0)`。
- 实测（Task 11，20 人、90 s，同参数和换之前各跑一轮）：稳态 `fleet_order` 延迟（p50 4.35 / 之前 4.43 ms）、推送
  （0.206 / 0.213 帧/秒/人）、观战流量、`order_errors` 的种类都一致。冒烟顺带查出两处：SDK 主动 `close()` 被报成
  1006（已修，见 §6.4），seed 核对免战没加 `raw=True`、真实栈跑不起来（游戏仓库另修）。
- 登录延迟（收尾后排查）：第一次对比是旧版一轮对新版两轮（p50 17.7 / 35 ms），放大了；各跑 5 轮，每轮均值平均是
  27.4 / 34.1 ms（+6.7 ms）。**不是 SDK 慢**：
  - 时间全在服务端排队：请求写出到回复解码占了登录的全部，机器人进程自己只花 0.03 ms，登录阶段 CPU 一成、事件循环
    没卡。单独起服对比两种客户端：SDK 建连更省（0.44 / 0.63 ms CPU），第一次调用一样（0.73 / 0.74 ms），8 个同时
    登录也一样（4.9 / 4.7 ms）。
  - 排队长短看两个机器人进程的登录突发（各 8 个、3 ms 内发出）是不是同时到。旧 `bots.py` import 整个服务端
    （`hetu.server.pipeline`）加 websockets，两个进程同时起要 190 ms，import 完成的时刻相差中位 9–15 ms、最多约
    50 ms；新的 128 ms、相差 4–5 ms，几乎总是 16 个一起到。两个进程按时刻对齐量了 6 轮：旧版错开 51 / 15 / 3 ms
    时登录均值 21.5 / 26.7 / 46.6 ms，新版错开 10 / 2 / 2 ms 时 30.1 / 29.2 / 34.9 ms——旧版碰巧对齐的那一轮最慢。
  - 放大项：Round 的 4 个 worker 共用一个监听 socket，uvloop 一次收光排着的连接，同时到的 16 条常有 6–14 条落进
    同一个 worker（这个 worker 上 1–3 条时约 18 ms、8 条时约 44 ms）。设 `UV_TCP_SINGLE_ACCEPT=1` 能分匀，登录均值
    却不降（约 35 ms）：瓶颈在 worker 共用的资源上（推测是单线程的 Redis，没单独验）。aiohttp 迁移 spec §12.4 测的
    6000 条风暴分得匀，小突发分不匀是另一回事。
  - 所以 20 人这种小场里，登录读数主要量突发的形态，同一份代码每轮均值能差一倍，不宜拿来比较客户端或版本。
- 计划外查到的手写握手，收尾时定为不迁：`tests/test_supervisor.py`、`tests/test_server_signals.py`、
  `tests/test_discovery_registry.py` 借服务端的 `MessagePipeline` + `JSONBinaryLayer` 做只有 jsonb 层的握手，测的是
  服务端的生命周期（supervisor、关服信号、服务发现）。理由：
  - 断言的是线上原样的东西：断开码，以及"恰好一条回复、没有别的、然后 1001"。经过 SDK，不认识的消息记日志丢掉，
    多出来的回复会让 SDK 自己以 1006 断开，断言变松；挂了还要先分清是服务端还是 SDK 的问题（§6.4 主动关闭被报成
    1006，就出在 SDK 换算断开码那段）。harness 只换了编解码、留着 websockets 传输，也是因为要收发原始帧。
  - 没有复制协议逻辑：编解码、握手调的都是服务端自己的类，手写的只有空 hello，握手格式改了会在握手处当场挂。
  - 去不掉 websockets：另有 6 个测试、benchmark 文件在用。
- `benchmark/ya_hetu_pubsub.py` 不握手、早就连不上现在的服务器，和这次无关。

## 11. 文档

- `ClientSDK/python/README.md`：安装、最小例子、怎么和服务端的 `PACKET_LAYERS` 对上。
- `ClientSDK/python/CLAUDE.md`：参照 Unity 包的那份，写明改协议时服务端和两个 SDK 同一个提交改、测试怎么跑。
- `docs/zh/python-client.md`、`docs/en/python-client.md`：文档页按 front matter 的 `weight` 和 `prev` / `next` 串起来
  （weight 36，放在 Unity 客户端之后），`_index.md` 不用改；`hetu/llms.txt` 加一条。
- skill：`hetu/skills/hetu-python-client/`，同 `hetu-csharp-client`。
- `AGENTS.md`：数据流图的客户端列表加上 Python；Rule 里写明"改 `pipeline/` 或 `receiver.py` 的消息约定时，
  C# 和 Python 两个 SDK 同一个提交跟着改"。

## 12. 第二期：会话层（概要）

照 C# 的 `HeTuSessionClientBase` 做，到时另写设计稿：

```python
session = hetu_client.SessionClient(url, auth_key=..., bootstrap=login)
await session.connect()  # 返回时 Ready
```

- 状态：Stopped / Connecting / Bootstrapping / RestoringSubscriptions / Ready / Reconnecting / Faulted。
- 首次 Ready 之前出错直接 Faulted，不重试。Ready 之后，非终态的断开按退避重连：缺省从 1 s 起、翻倍到 30 s 封顶、
  抖动 0.5、连续失败 20 次进 Faulted；4001 / 4002 直接 Faulted。
- 每次重连都跑 bootstrap（登录），再按原始意图恢复订阅（行订阅按第一次解析出的行 id）；句柄在恢复期间标 stale，
  恢复后发 resynced。
- 没发出去的调用排队等 Ready；已发出、断开时还没收到回复的抛 `CallOutcomeUnknown`，**绝不自动重发**；等推送的
  调用收到了 `rsp` 的按成功。
- 单次请求无响应超时（缺省 30 s）就判连接已死，按断线处理；`check_alive()` 用 §9.2 的探活。
- 验收：对照 C# `SessionClientBaseTest*.cs` 的约 150 条用例。

压测要模拟"断线重连潮"时，机器人的退避和抖动必须和真客户端一样，到那时再做。

## 13. 备选方案与否决理由

| 方案 | 否决理由 |
|---|---|
| 放进 hetudb（`hetu/client/`） | 用户定了单独的包（2026-12-06）：和其他客户端 SDK 并列，不带服务端依赖 |
| 服务端改为依赖客户端包，两边共用一份层 | 服务端每帧都走的层要挪到另一个包；层里的 i18n 日志、按组件生成 zlib 字典、配置工厂都得拆开；Docker 镜像和发版要带上第二个包。换来的"不会不互通"，交叉测试已经能保证 |
| 继续借服务端的层（现状） | 独立包 import 不了 hetu；而且这正是要消掉的写法 |
| 机器人用 C# 的 `HeadlessHeTuClient` | 用不上服务端的 Python 代码（摆场、签票、组件定义）；每条连接一个线程。`Tools/ChatStress` 保持原样 |
| 用 `websockets` 代替 aiohttp | 都能用。aiohttp 本来就是服务端的依赖，帧解析有 C 加速；`websockets` 现在只是测试依赖。选 aiohttp，客户端的依赖就是服务端依赖的子集 |

## 14. 待定项（附推荐）

2026-12-06 用户同意下面三条推荐，照推荐实现。

1. 发行包名 / 导入名：推荐 `hetudb-client` / `hetu_client`。`hetu` 是服务端的常规包，不能拆给两个发行包做命名
   空间包。
2. Python 版本下限：推荐同 HeTu 的 3.14。以后要给别的环境用再放宽（要加 CI 矩阵）。
3. 版本号：推荐独立版本号（同 Unity 包），README 写配套的服务器版本。

## 15. 验收标准

1. `pip install -e ClientSDK/python` 只装 aiohttp、msgspec、cryptography；`import hetu_client` 之后
   `sys.modules` 里没有 `hetu`。
   **结果：通过。** 全新 pip venv 里装上只多了这三个包和它们自己的依赖；客户端的 `tests/test_pipeline.py` 在子进程里
   核对 `hetu`、`numpy` 都不在 `sys.modules`。
2. 默认三层和服务端互通，有 auth_key、没有 auth_key 两种握手都过交叉测试。
   **结果：通过。** `tests/test_client_sdk_pipeline.py` 三种 auth_key 组合握手、两个方向各 200 帧；端到端
   `test_auth_key_handshake` 连真服务器。
3. `tests/test_client_sdk_*.py` 在 sqlite 和 redis 后端都过，`ClientSDK/python/tests` 全过，CI 两处都跑。
   **结果：通过。** 交叉 9 条、端到端 10 条 × Redis / SQLite；客户端单元测试 108 passed；HeTu 全套 4134 passed、6 skipped（`uv run pytest -n 8 tests/`，约 4 分钟）。CI 的 `run`
   job 跑客户端单元测试，`run` 与 `api-docs-drift` 两处都先装 `ClientSDK/python`（在全新 pip venv 里照 CI 的顺序验过）。
4. 一个进程 1000 条连接同时登录、订阅，跑得通；benchmark 记下每帧 CPU 和建连速率，收到的行一行不少。
   **结果：通过。** `benchmark/client_sdk_cost.py` 1000 条连接两档，`row_ratio` 都是 1.0（数见 §9.4）。
5. 6 处手写客户端换完：HeTu 的 5 处在同一个 PR 里，grindsim 在游戏仓库另提交。
   **结果：通过。** HeTu 的 harness 与 4 个 benchmark 在 f5d125af，grindsim 在游戏仓库 33a27d28（分支
   `feat/grindsim-hetu-client`），真实栈冒烟过（§10）。另外查到 3 个测试里的 jsonb 握手没在盘点里，收尾时定为不迁（§10）。
6. 线格式没变，两个 C# SDK 不受影响。
   **结果：通过。** 相对 dev 的分叉点，`hetu/` 只改了 `llms.txt` 和两个 skill，`ClientSDK/unity`、`ClientSDK/csharp`
   没有改动。
