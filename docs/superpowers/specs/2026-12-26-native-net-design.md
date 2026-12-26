# C++ 内核：WebSocket 收发与 RPC 直通 — 设计

- 日期：2026-12-26
- 分支：`feat/native-net`（基于 dev `c7b476de`）
- 状态：已实现，结果见 §8。§1、§2 里的数来自动手之前的原型，测法见 §9
- 前一份：`2026-12-25-native-core-design.md`（下面叫「内核设计稿」）。它 §4 的代码约定、§5.2 的可等待对象，这里照用

## 1. 要做什么

事务搬进 C++ 之后，一次 `upsert` 占 worker 约 30 µs（原来约 300），其中四成花在「收到字节 → 调 System → 发出回复」这段
Python 上。这次把这段搬进内核。

现在一次 `hello_world`（不碰数据库）占约 11.5 µs：

| 花在哪 | µs |
|---|---|
| 操作系统收发 | 1.8 |
| aiohttp、uvloop | 3.0 |
| 收、发两个协程来回切换，队列，各项检查 | 3.5 |
| 三层管道 | 2.3，其中真正在加解密、压缩、序列化的 1.4 |
| `EndpointExecutor` | 0.7，其中函数本身不到 0.1 |

零件本来就是 C / Rust 写的，慢在用 Python 协程把它们串起来。所以要搬的是「串」这件事，只换掉 socket 收发不够。

分三步，每步都先在原型上量过（单 worker 绑一个核；推送是每帧的 user 态周期）：

| 做到哪一步（逐步累加） | hello_world | just_get | upsert | 推送一帧 |
|---|---:|---:|---:|---:|
| 现状 | 8.0 万/秒 | 4.4 | 2.9 | 6.8 万周期 |
| 1. 三层管道合成一次 C++ 调用 | 9.4 | 没测 | 没测 | 没测 |
| 2. WebSocket 收发、分帧，回复当场发 | 16.1 | 6.7 | 3.9 | 6.0 |
| 3. RPC 直通 | 23.7 | 8.2 | 4.8 | 6.0 |

**不做的**：

- 换掉加解密、压缩的实现。直接用 zlib、libsodium 的 C 接口，`hello_world` 能到约 31 万，但真实的 System 只再快 7%～11%，要给每个
  平台的 wheel 加依赖；
- 推送的投递（hub → 待发区 → 发送循环）。推送的开销大半在那里，要做得另立一份；
- 精简 `SystemCaller`；
- 换事件循环、HTTP 部分、线协议、SDK；
- `sub` / `unsub` / `motd`，仍由 Python 处理。

## 2. 几个关键决定

### 2.1 收发仍走 aiohttp 的 transport，不自己拿 fd

三种接法都量过（第 3 步做完的 `hello_world`，万次/秒）：

| 接法 | uvloop（Linux） | 标准库的 selector 循环（Windows 用的那种） |
|---|---:|---:|
| 自己拿 fd 收发 | 23.7 | 20.4 |
| **接在 aiohttp 放 parser 的位置** | 23.7 | 19.3 |
| 用 `set_protocol` 换掉 aiohttp 的协议对象 | 24.1 | 19.4 |
| （现状） | 8.0 | 6.6 |

差别很小，选第二种。写缓冲、没写完的续写、断线通知、Windows 上的不同，都由现成的 transport 管；aiohttp 自己的 WebSocket 就是从这个
位置接进去的，它对连接的记账不用我们补。

事件循环也不用换：做完第 3 步，selector 循环只比 uvloop 慢不到两成。

### 2.2 RPC 在接收协程自己的 Task 里跑

另一种做法是每条消息当场起一个 eager Task，uvloop 上快不到 2%，selector 循环上快 10%。不选它：现在同一条连接的调用都在接收协程里依次
执行，取消（断线、关服、顶号）、日志的上下文、`asyncio.current_task()` 都建立在这上面，换成许多个 Task 就得一样样补回来。

做法是让接收协程一直停在 `await conn.next_message()` 里：来了数据叫醒它，它在 C++ 里解码、调 System、回复，然后接着等，不回到
Python 的循环。

### 2.3 Python 那条完整的路径留着，C++ 只接肯定能过的调用

同内核设计稿的第 2 条原则。有守卫的、该查顶号的、参数不对的，C++ 在动手之前就原样交回去，走现在的 `rpc()`。拒绝、报错、断开的规则仍只有
Python 里的一份，现有的用例也都还有效。这条路自己也会变快，就是上面表里第 2 步的数。

### 2.4 不加依赖

加解密、压缩、msgpack 仍用现在的三个库（cryptography、zlib、msgspec），只是改由 C++ 直接调。线上的字节不变，C# 和 Python 的 SDK 不用改。

## 3. 一条 RPC 怎么走

`⇢` 是叫醒另一个协程，要绕事件循环一圈。

```
现在  transport → aiohttp 拆帧、排队
        ⇢ 接收协程：recv → 三层解码 → rpc() → execute() → System → push_queue
        ⇢ 发送协程：三层编码 → aiohttp 封帧 → transport

以后  transport → 缓冲
        ⇢ 接收协程，一直在 C++ 里：拆帧 → 解码 → 检查 → System → 编码、封帧 → transport
```

## 4. 分层

| 文件（`native/src/`） | 内容 | 换掉的 Python 代码 |
|---|---|---|
| `ws_frame.*` | 拆帧、封帧。纯 C++，不碰 Python | aiohttp 的 WebSocket reader、writer |
| `pipeline.*` | `core.Codec`：一条连接的管道 | `MessagePipeline` 逐条消息的 `encode` / `decode` |
| `ws.cpp` | `core.WsConn`：连接的状态、定时器、背压、收发 | aiohttp 的 `WebSocketResponse`（握手除外） |
| `rpc.*` | RPC 直通：能不能直通的判定、调用、组装回复 | `rpc()`、`EndpointExecutor.execute()` 的常见情况 |

连接池的定时器抽成 `aio.*` 里的 `Timer`，两边共用。

Python 侧：

- `adapters/aiohttp_app.py`：aiohttp 只做 HTTP 升级，`AiohttpWsConnection` 改为继承 `core.WsConn`；
- `server/conn.py`：`WsConnection` 接口照 §5.2 改；
- `server/websocket.py`、`receiver.py`：握手之后改调新接口。握手、订阅、发送循环、拆连接的逻辑不动；
- `endpoint/`：从 `execute()` 里拆出几个小函数给内核调，见 §5.4。

`API_VERSION` 加一，接口写进 `hetu/_native.pyi`。

## 5. 各模块

### 5.1 接进 aiohttp

`HeTuWebSocketResponse` 仍继承 `web.WebSocketResponse`，升级握手（校验请求头、回 101）用它的，只覆盖两个方法：

- `_post_start`：回完 101，aiohttp 在这里装上自己的 reader、起心跳。改成建我们的连接对象，交给 `request.protocol.set_parser()`；
- `write_eof`：处理函数返回时 aiohttp 用它关连接。连接已经由我们关了，什么也不做。

之后每来一块数据，aiohttp 调 `conn.feed_data(data)`；断线时调 `conn.feed_eof()`。首帧跟升级请求挤在同一个包里的，由 `set_parser()` 交
过来。写用 `transport.write()`，堵没堵看 `protocol.writing_paused`，等它疏通用 `drain()`。两种事件循环上都试通了。

`_post_start` 是唯一用到的私有方法。加一条用例盯着它的签名和上面这几条约定，同 `test_threaded_accept.py` 盯 CPython 的做法：aiohttp 改了，
CI 当场红。

### 5.2 连接 `core.WsConn`

```python
class WsConn:
    unsent_replies: int                                     # 见 §5.5
    def feed_data(self, data) -> tuple[bool, bytes]: ...    # aiohttp 调：来了数据
    def feed_eof(self) -> None: ...                         # aiohttp 调：断线了
    async def recv(self, timeout) -> bytes | str | None: ... # 收一条，原样交出。握手用
    def start(self, codec, calls) -> None: ...              # 握手完：之后按 codec 解码；calls 见 §5.4，None 是不直通
    def next_message(self) -> Awaitable[Any]: ...           # 下一条要 Python 处理的消息
    def send(self, frame) -> Awaitable[None]: ...           # 发一条编好的消息；写缓冲堵着就等
    def drain(self) -> Awaitable[None]: ...                 # 等写缓冲疏通
    def try_reply(self, message) -> bool: ...               # 能当场发就编码、写出，见 §5.5
    # fail / stop_receiving / wait_closed / protocol_error / close_code：含义不变
```

**拆帧在取消息时做**，不在 `feed_data` 里。`feed_data` 只往缓冲里追加，攒够一帧、又有人在等，才叫醒。控制帧因此和数据帧按先后处理，同现在；
缓冲本身就是队列。

**宽严照 aiohttp**：保留位、未知的 opcode、分片的或超过 125 字节的控制帧、接不上的续帧，1002；文本不是 UTF-8，1007；超过
`WEBSOCKET_MAX_SIZE`，读到长度时就拒，1009。没加掩码的照收。有两处更严，aiohttp 会放过，这里照 RFC 报
1002：第一片是空的分片消息没收完，又来一条新消息；对端的 close 帧用了不该出现在帧里的码（1006、5000 以上）。

**背压**：

- 读：缓冲超过 64 KB，而且里面已经有完整的一帧（是处理不过来，不是消息大），就停读 socket，降到一半、或者剩下的凑不出一条
  时再恢复。停读期间不算心跳：收不到 pong 是因为我们没去读；
- 写：`send()` 写完发现堵了就等 `drain()`。断线时 `drain()` 也正常返回、不抛异常，醒来要再看连接还在不在。每次写之前先看 transport 是不是
  已经在关，同 aiohttp：写出错之后、断线的通知到之前再写，uvloop 会抛异常，标准库的循环只是悄悄丢掉，丢多了每次记一条警告。

**定时器**：每条连接最多挂一个，定在最早的那个期限（该发 ping、等 pong、等对端的 close、强行断开）。收到数据只记下时刻，不动定时器，到点
再算。时长和含义都同现在。

**关闭**照 `fail()` 现在的约定：返回时 close 帧已经写出、码已经定下，在等的 `next_message()` 醒来抛 `ConnectionClosed`；对端 2 秒没回
就关，10 秒强行断开兜底。

### 5.3 编解码 `core.Codec`

握手仍由 Python 的管道做，握完按各层的结果建 `Codec`。每层由 `native_step_()` 给出内核该直接调什么：

| 层 | 内核直接调 |
|---|---|
| jsonb | msgspec 的 `encode`、`decode` |
| zlib | 压缩对象的 `compress`、`flush`，解压对象的 `decompress` |
| crypto | cryptography 的 `encrypt`、`decrypt`，计数器在 C++ 里走 |
| 其余（zstd、brotli、用户自己的层） | 这一层的 `encode`、`decode` 方法 |

所以什么组合都能用，只是不认得的层省不了那一层的开销。继承 jsonb / zlib / crypto 再改写的子类也按「其余」算，免得绕过它改写的方法。

一条连接只有一个 `Codec`，发送循环和直接回复共用。**编码和写出之间不能让出**：zlib 流、加密的计数器都按顺序走，编好一帧没写出去又编了
别的，对端就解不开了。

解不开时，各层照旧记自己那条日志，连接以 4002 断开。

### 5.4 RPC 直通

`start()` 时把要用的一次给齐（`receiver.py` 的 `direct_calls()`）：直通表、`ctx`、`alive_checker`、记接收频率的、排队的、下面的几个
回调。开着 DEBUG（配置或日志级别）、replay 日志的不给，这条连接的 RPC 就都走 Python，日志一条不少。

**走直通要全部满足**，都在动手之前判：

1. 形状对：`["rpc", 名字, 参数…]` 或 `["rpcs", sync_id, 名字, 参数…]`；
2. 名字在直通表里。表由 `EndpointDefines` 按 namespace 建、各连接共用，只收没有守卫、权限是 `EVERYBODY` 或 `USER` 的，记着函数、
   参数个数的上下限、要不要登录；
3. 参数个数对；要登录的，`ctx.caller` 不为 0；
4. 已登录的连接，这时不用查顶号、不用写心跳：`now < alive_checker.quiet_until`；
5. 没超过接收频率。放在最后：过了就算记下了这一条，会超的不记，交回去由 `client_handler` 照旧记、告警。

有一条不满足，`next_message()` 就把消息原样返回，由 `client_handler` 照现在的路处理：该拒的拒，该查的查，该断的断。

`quiet_until` 是新加的一个数：在这之前又没收到顶号通知，就什么都不用查。`ConnectionAliveChecker` 每次查完、写完心跳算一次，收到通知、确认
被顶号时清零。规则还在 Python 里，C++ 只比大小。

接收频率仍用 Python 的令牌桶。模板默认开四档，记一次约 0.8 µs：`hello_world` 从 22.5 万降到 18.8 万。没有搬：一条连接一秒也就
十来条消息，只有压测才会在意，而压测本来就要关掉限流。

**执行**：设好 `ctx.timestamp`，调函数，在接收协程里接着跑它的协程。做完之后：

- 返回 `ResponseToClient` 就回 `["rsp", message]`，`RejectResponse` 回 `rej`，其余回 `["rsp", "ok"]`；
- 这次调用里登录了的，先等 `executor.logged_in_()`（订顶号通知等，从 `execute()` 里拆出来），再回复；
- `rpcs` 回了 `rsp` 之后调 `broker.sync_()` 起栅栏；
- 抛了异常，由 `executor.call_failed_()` 记日志（从 `execute_()` 里拆出来），`next_message()` 返回 None，`client_handler` 以 1011
  断开；
- 被取消就照协程的规矩往里传。

连着处理了 64 条都没等过，就让出一次事件循环，免得一个客户端灌一大批把别人饿着。

### 5.5 回复的先后

SDK 按先后把回复对上请求，所以当场发的不能越过前面还没发出的。规则只有一条，写在 `try_reply()` 里：

> 前面排着的回复（含订阅回复的占位）都写出去了，写缓冲又没堵，才当场发；否则进 `push_queue` 排队。

连接为此多记一个数 `unsent_replies`：排进去、还没写出的回复有几条，`PushQueue` 加、发送循环减。`PushQueue.put()` 遇到回复也先试
`try_reply()`，所以走 Python 那条路的回复同样省掉一次叫醒：第 2 步的 16.1 万里有它一份，没有它是 12.7 万。

- 推送不会饿死：当场发的回复不经过发送循环，hub 交来推送时照常叫醒它；
- `["sync", id]` 仍由发送循环发，栅栏在回复之后才起，先后不变；
- 关服排空时，当场发的回复可能还堵在写缓冲里，发送循环等它疏通了再断开。

## 6. 行为上的变化

- 断线发现得更早：aiohttp 一通知就算关了，原来要等下一次收或发。关服排空因此少等；
- DEBUG、replay 日志开没开，每条连接只在握手完看一次。运行中才打开 replay 的，已有连接上直通的调用不会记；
- 停读期间不再因为收不到 pong 断开连接，见 §5.2；
- 协议错误的异常从 aiohttp 的 `WebSocketError` 换成自己的 `ProtocolError`，只出现在日志里。

close 码、各个超时、心跳、统计都不变。

## 7. 测试

- **现有用例**：真网络的（`test_websocket.py`、`test_client_sdk_*.py`）和连接语义的（`test_aiohttp_adapter.py`）照跑，只有直接看 aiohttp
  内部的三处跟着改；
- **两条路径结果一样**：`test_ws_serve.py` 的假连接换成真的 `core.WsConn` 加内存里的 transport，和 `test_websocket.py` 一起，直通开、
  关各跑一遍；
- **拆帧**：随机的帧、任意切块，和 aiohttp 的纯 Python 版 reader 比对。Autobahn 套件手动跑过一遍（1～7、9、10 共 301 条）：没有失败，
  294 条 OK，3 条只供参考，4 条 NON-STRICT（6.4.1～6.4.4，分片文本里的坏 UTF-8 要等收全了才报）；
- **编解码**：和 Python 各层逐字节比对，包括各种组合和自定义的层；
- **直通的判定**：随机的端点定义、身份、参数，内核说能过的，`execute_check()` 一定也过；
- **回复的先后**：直通的、走 Python 的、订阅的占位、推送、写缓冲堵住，随机交错，客户端收到的回复要和请求一一对上；
- **内存**：以上都进 `scripts/native_asan.sh`。拆帧直接吃外网来的字节，另外喂随机的坏数据；反复建连、断连，对象个数和内存不涨。

## 8. 步骤与验收

一个分支、一个 PR，按步分组提交，每步各自通过全部测试和内存检查：

| 步 | 内容 | 过关线（`hello_world`，万次/秒） | 实测 |
|---|---|---:|---:|
| 1 | `core.Codec`，接到接收协程和发送循环上 | 9 | 9.5 |
| 2 | `ws_frame`、`core.WsConn`，`PushQueue` 当场回复 | 14 | 15.7 |
| 3 | RPC 直通 | 20 | 22.3 |
| 4 | C++ 压测端（`benchmark/rpc_ceiling.py`），更新 AGENTS.md、运维文档，本文补上实测结果 | | |

全部做完，和现状同机、同样的测法比：

| | 现状 | 要求 | 实测 |
|---|---:|---:|---:|
| `hello_world`，万次/秒 | 7.9 | 20 | 22.5 |
| `just_get` | 4.3 | 7.5 | 8.2 |
| `upsert` | 2.8 | 4.4 | 4.6 |
| 推送一条聊天给 1000 人，worker 的 user 态周期 | 6815 万 | 少 8% | 6005 万（少 12%） |
| 定速 3.5 万次/秒，`hello_world` 的 p99 | 0.15 ms | 不高于现状 | 0.02 ms |
| 2000 条连接时 worker 的常驻内存 | 623 MB | 不高于现状 | 621 MB |

这些都是在笔记本的 Linux 上量的，日志用缺省的级别。配置模板把 `HeTu.root`、`HeTu.replay` 开在 `DEBUG`，那样不直通，`hello_world` 只有
1 万（原来 0.85 万），运维文档里写了生产环境要关。

Windows 上也测了（9950X3D，MSVC 14.52，事件循环是标准库的 selector）：

- 全部测试四种后端都过；wheel 开着 `-WX` 编过，装进干净的环境自检通过；C# SDK 的集成测试通过；
- 真起服务，正常的调用里混着断线、发坏数据、不读数据的客户端，再带着负载按 Ctrl+C（1 个、4 个 worker）：执行了几次就回了几次，正常的
  客户端都收到 1001，内存不涨；
- 找到一处只在标准库的循环上有的问题，已改：写出错之后、断线的通知到之前，接着写的都被悄悄丢掉，每次记一条警告，见 §5.2 的背压。

单 worker 绑一个核，两份代码的服务端同时开着、交替压，客户端是 Python 的，Redis 在 Docker 里。当时机器上还开着别的程序，绝对值偏低，
看倍数：

| | 现状 | 做完 | 倍数 | 每次 CPU，µs（用户态 + 内核态） |
|---|---:|---:|---:|---|
| `hello_world`，万次/秒 | 3.0 | 4.9 | 1.63 | 20.4 + 12.1 → 8.3 + 12.4 |
| `just_get` | 1.25 | 1.70 | 1.34 | 46.5 + 30.7 → 24.4 + 33.1 |
| `upsert` | 0.64 | 0.76 | 1.18 | 82.9 + 67.2 → 56.3 + 66.8 |

每次省下的 CPU 不比 Linux 上少，倍数却小：Windows 的 socket 收发每次在内核里就要花 12 µs，这次没动它。

`ya` 压整机（12 个 worker、240 条连接）：`hello_world` 14.2 → 17.3 万，`just_get` 3.6 → 4.0 万，`upsert` 都是 1.4 万，上限在 Redis。总数不会
同比例涨，原因见 §9。

## 9. 原型怎么测的

- 笔记本（Core Ultra X7 358H），服务端绑 P 核 CPU 3，压测端绑 E 核，Redis 绑 CPU 0；Python 3.14.10、uvloop 0.24.0、aiohttp 3.14.5。单
  worker、64 条连接、一问一答，三层管道全开，限流关闭。每档两轮以上取高的，相差一般在 2% 以内；`upsert` 第一轮要新插行，约低 8%；
- 压测端用 C++ 写，对每个回复都验签、解压，`hello_world` 核对全文。原来的 Python 压测端每次调用自己要花约 30 µs，四个进程量不到 20 万；
- 推送用 `sub_scenarios_ws.py`：1000 条连接、每秒 10 条聊天，每帧一条。每次的交付数都等于应交付数；
- `just_get` / `upsert` 是 `benchmark/server/app.py` 里的 System，Redis 单节点。

原型没做的：心跳、分片、背压、限流、关服排空、订阅、出错的处理。关服时果然有在途的调用撞上已经关掉的后端，这些都是正式实现的活。

用 `ya` 压同一台机器（20 个 worker、600 条连接、CPU 全满）时，总数从 22.6 万涨到 36.3 万，没有同比例涨：客户端先占 8.5 核，后占 10.7 核
（共 16 核），上限在它那里。

## 10. 风险

- **直接解析外网来的字节**。Python 里的失误只是断一条连接，C++ 里可能崩掉整个 worker，甚至更糟。拆帧单独成文件、不碰 Python、先查长度再动
  内存，靠 §7 的随机比对和 ASan 压低；
- **aiohttp 升级**。依赖是 `aiohttp~=3.14`，只用到一个私有方法，有用例守着（`test_aiohttp_parser_hook_contract`）；
- **没有退路**。同内核设计稿：不留旧实现，出了问题只能回滚版本；
- **写入的总上限不会变**。它在 Redis 主库，这次省的是 worker 的机器。读和不碰库的调用才会直接提高上限。

## 11. 解压后的大小

`WEBSOCKET_MAX_SIZE` 对解压之后的大小同样算数，超了当非法报文，以 4002 断开，不加新配置；出错日志里的封包只留开头一截。这一条先在 dev 上
单独改掉（`fix/inflate-limit`），`core.Codec` 沿用。

上限最初想取它的 16 倍（按模板是 8 MB），量过之后改成 1 倍：几 KB 的一帧解开、再反序列化成 Python 对象，8 MB 能占几百 MB 内存、卡住
worker 几百毫秒；取 1 倍，最坏情况就和一帧没压缩的最大消息一样。
