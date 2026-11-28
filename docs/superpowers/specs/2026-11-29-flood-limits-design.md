# 收发频率上限改令牌桶、按 IP 限短连接 — 设计稿

- 日期：2026-11-29
- 状态：已与用户确认。三步里先做前两步（§3、§4），第三步"匿名连接不落库"（§5.3）以后单独开 PR。
- 基线：dev `b4c41217`
- 影响范围：`hetu/common/token_bucket.py`（新）、`hetu/endpoint/connection.py`（`ConnectionFloodChecker`）、
  `hetu/endpoint/context.py`（文档字符串）、`hetu/server/admission.py`（新）、`hetu/server/runtime.py`、
  `hetu/server/websocket.py`、`hetu/server/conn.py`、`hetu/server/adapters/aiohttp_app.py`、
  `hetu/server/config.py`、`hetu/cli/start.py`、`hetu/CONFIG_TEMPLATE.yml`、运维文档（zh / en）、测试。
- **不改**：配置项 `CLIENT_SEND_LIMITS` / `SERVER_SEND_LIMITS` 的格式；`elevate` 把每档的 n 乘 10；超出收发上限
  照旧以 4002 断开；Connection 行的落库时机（§5.3）；客户端 SDK；线协议。

## 1. 背景

### 1.1 分档是从周期开头累计的：安静之后能连发

`ConnectionFloodChecker` 从一个周期开始时累计收到（发出）的条数，每一档 `[n, t]` 只在周期开头的 t 秒里检查
（`hetu/endpoint/connection.py:322`、`:346`）；过了最长一档的窗口，计数才清零。配置模板的四档
`[[10, 1], [27, 5], [100, 50], [300, 300]]` 看起来是"任意 1 秒最多 10 条……"，实际是"周期头 1 秒最多 10 条、头
5 秒最多 27 条……"。过了第 50 秒就只剩"本周期累计不超过 300 条"。用假时钟模拟（一瞬间能连发多少条）：

| 连接安静了多久 | 未登录 | 登录后（每档 ×10） |
| --- | --- | --- |
| 0 秒 | 10 | 100 |
| 1.5 秒 | 27 | — |
| 6 秒 | 100 | — |
| 51 秒 | 300 | 3000 |

不用重连，一直连着的客户端安静 50 秒就能一口气连发 300 条（登录后 3000 条）。服务端推送的发送上限
（`SERVER_SEND_LIMITS`）用的是同一套算法。

### 1.2 重连清零

计数器每个连接一个（`hetu/server/websocket.py:269`）。断开重连就回到"周期头一秒"，每次白拿 10 条（登录后 100
条），重连越快拿得越多；未登录的连接每个 IP 还能同时开 `MAX_ANONYMOUS_CONNECTION_BY_IP`（默认 10）个。

### 1.3 一次连接打到 master 上的命令（实测）

一主一从，Redis `MONITOR` 数的 master 命令：

- 匿名连上就断：2 次提交（插入、删除 Connection 行，Lua 里一共 12 条 `redis.call`，其中插入时有 1 条
  PUBLISH 发给 `owner == 0` 的值频道，没有人订）；5–6 次 `INFO replication`；1 次按地址计数的 ZRANGE（随机落到
  主或从）。
- 登录后再断：另加 elevate 的一次提交（PUBLISH 发给 `owner == 用户` 的值频道，顶号通知要用）、一次心跳
  `last_active` 的写、两次 master 上的 HGETALL（登录后、断开时各核一次是否被顶号）。
- INFO 来自 `new_connection` 里的 `wait_for_synced`：副本大约每秒才向 master 报一次复制偏移
  （`REPLCONF ACK`），所以每个新连接要等 0.36–0.66 秒（8 次实测）才开始处理第一条消息，等的时候每 100 ms
  打一次 INFO。只要 master 下面挂着副本就会这样，`servants` 留空也一样。

断开重连刷额度的同时，每一轮都要 master 干这些活。未登录的客户端就能这样给 master 加负载。

## 2. 目标与非目标

目标：

1. 任何时候一口气能连发的条数有上限，不再有"安静之后连发"的口子。
2. 断开重连换不来更多额度：每个 IP 能产生多少短命连接有上限，顺带限住重连给 master、握手加密带来的负担。
3. 不增加 master 的负担：新的状态都只在 worker 内存里。

非目标：

- 跨 worker、跨节点精确的全局限制（要写 master，或者在网关上做，§5.2）。
- 减少一次连接本身打到 master 上的命令数（§5.3，第三步）。
- `@rate_limit` 守卫（每「连接 × System」的防连点限流，重连清零是设计时接受过的，
  `docs/superpowers/specs/2026-06-08-system-rate-limit-guards-design.md` §1）。

## 3. 第一步：收发频率上限改令牌桶

### 3.1 算法

每档 `[n, t]` 是一个令牌桶：最多攒 n 个令牌，每秒补回 n/t 个，新连接的桶是满的。每收（发）一条从每个桶各扣一个，
扣完有桶透支（不到 0）就算超限，照旧断开（收：4002；发：判为订阅攻击，同样 4002）。几档一起用时每一档都要满足：
n 最小的那档限住一口气能连发多少，n/t 最小的那档限住长期速率。

按模板的四档：未登录时一口气最多 10 条，之后每秒补回 10 条，但第二档（27 个、每秒补 5.4 个）、第三档（100 个、
每秒补 2 个）依次接管，长期是每秒 1 条（第四档）；登录后都乘 10。

公用的 `TokenBuckets`（`hetu/common/token_bucket.py`）：`take(limits, count, now)` 先按经过的时间补到 now，再按
当前档位从每个桶扣 count 个，返回第一个透支的档的下标（都够返回 None）；透支了也照扣。时钟用
`time.monotonic`，可以注入（测试用假时钟）。§4 的短连接限制也用它。

### 3.2 换档

档位每次都从 `ctx.client_limits` / `ctx.server_limits` 现读，登录后 `elevate` 会换成乘了 10 的，System 里也可以
自己改。档位变了时（按值比较，就地改了列表里的数也认）：按下标对应，**已经用掉、还没补回来的量照记**（新的令牌数 =
新容量 − 已用量），新容量比已用量还小就直接透支；多出来的档从满的开始，少了的档丢掉。登录前用掉的量这样就延续到
登录后：现有用例 `test_call_flooding_lv1_normal`（连着 100 次登录调用）照常通过：第一条用掉未登录的 10 个里的 1
个，登录后第一档变成 100 个、还剩 99 个。

档位不再要求按 t 从小到大排列（以前按最后一档的窗口清零），`Context.configure` 的说明跟着改。System 里把档位改
错了（t 为 0、不是两个数、n 或 t 不是正数）的那一档不生效，记一条错误：以前 t 为 0 的档就是不生效，令牌桶下会除零，
每条消息都以 1011 断开、SDK 重连后登录又改一遍，循环（审核时发现）。

### 3.3 和现在的差别（破坏性）

- 长期平均速率不变（未登录每秒 1 条，登录后 10 条）。
- 任何时候一口气最多连发第一档的 n 条（10 / 100）。以前一直连着的客户端在周期中段能连发 300 / 3000 条，
  靠这个口子的客户端（比如切场景时一下子订几百行）会被以 4002 断开，要在配置里调大第一档。
- 周期头几秒：以前"头 5 秒累计 27 条"之类的写法允许第二秒里猛发十几条；令牌桶下第二秒只补回 10 条，这种发法
  会更早被判超限。各档在各自的 t 秒窗口里允许的总量大约是 n 加上这段时间补回的量，比以前的 n 宽。
- 日志的措辞改成"超过第 i 档上限 [n, t]"，不再报"多少条 in 多少秒"。

### 3.4 配置校验

令牌桶要算 n/t，t 为 0 会除零（以前那一档只是永远不生效）。新增 `rate_limits(config, key)`
（`hetu/server/config.py`）：值要是列表，每项 `[n, t]`，n 是正整数、t 是正数（有限），空列表或不写表示不限，
`None` 按空列表算；格式不对抛 ValueError。`hetu start` 读完配置就对 `CLIENT_SEND_LIMITS`、`SERVER_SEND_LIMITS`
（和 §4 的新配置）做检查，配错打出说明、以 2 退出（同 `MAX_RANGE_LIMIT`）。运行中 System 自己改的
`ctx.client_limits` 不校验。

## 4. 第二步：按 IP 限短连接

### 4.1 规则

每个 worker 的内存里，每个 IP 一组令牌桶（档位 `SHORT_CONNECTION_LIMITS_BY_IP`，格式和语义同 §3.1，默认
`[[30, 600]]`：最多攒 30 次，每 20 秒补回 1 次）。

- **扣**：一条连接断开时，活了不到 `SHORT_CONNECTION_SECONDS`（默认 60）秒，从它的 IP 扣 1 个。不扣的只有两种：
  关服（以 1001 断开，或者握手前就排空了），连接建立之前服务器自己出错（初始化失败、`serve_connection` 抛出意外
  的异常）。会话中途以 1011 断开的照扣：处理消息时出了意外的异常也是 1011，客户端发一条畸形的消息（比如
  `["rpc", []]`）、给 System 传个类型不对的参数就能要到，按码豁免的话限制形同虚设。匿名连接数
  超限被拒的（`TooManyAnonymousConnections`，带 1011 断开）也不扣：NAT 后面一群人同时重连时，超过
  `MAX_ANONYMOUS_CONNECTION_BY_IP` 的那些会被这样拒掉、退避重连，扣的话整个出口 IP 都会被 429 拖慢（审核时按 SDK
  的退避模拟，单 worker 50 人同时重连从 8 秒拖到 51 秒）。代价是占满匿名名额再猛连的客户端不受这个限制，每次花
  一次握手和一次读、不写 master，同这个 PR 之前；§5.3 的第三步把匿名计数挪进内存后，能在升级之前就拒。扣到 0 为止、不欠账（令牌数不低于 0）：网络抖动时 NAT 出口一下子断掉
  一批短连接，欠账会扣出几个小时的封锁；不欠账的话，抖动停了最多等一个补回周期（默认 20 秒）。代价是同一时刻
  并发进来的连接都能通过检查（检查只看不扣），一批最多是同时在线的连接数。
- **查**：新连接进来、升级 WebSocket 之前，它的 IP 的桶不到 1 个令牌就直接回 HTTP 429（带 `Retry-After`：还要等
  多少秒补够 1 个），不升级、不做 HeTu 握手和加密、不碰后端。
- 本机地址不限：`localhost` 和回环地址（127.0.0.0/8、`::1`，也认 IPv4 映射的 `::ffff:127.0.0.1`，带不带方括号都行），
  服务器自己的连接、本机调试。`MAX_ANONYMOUS_CONNECTION_BY_IP` 也改用同一个判断（`connection.is_local_address`），
  原来只认 `localhost`、`127.0.0.1` 两个字符串。
- 按什么算一个 IP（`bucket_key`）：IPv4 按地址；IPv6 按 /64 前缀，一个用户（家宽、手机、云主机）一般拿到一整个
  /64，按完整地址的话换一个地址就是一个满的新桶；IPv4 映射的按 IPv4；认不出是 IP 的（代理头里 `_` 开头的混淆标识
  之类）按原样，只取前 64 个字符。`MAX_ANONYMOUS_CONNECTION_BY_IP` 仍按完整地址计数（计数存在 Connection 行里），
  不在这个 PR 里改。
- `SHORT_CONNECTION_LIMITS_BY_IP` 为空列表时不限。
- 桶空了的那一刻（扣完不到 1 个）记一条警告，同一个 IP 最多每 10 分钟一条（一直在刷的 IP 每次补回 1 个又被扣空
  都会再空一次，默认约 20 秒一次）；被拒的连接只记 debug，免得被攻击时刷屏。

### 4.2 为什么只扣短连接

- 正常玩家的连接都是长的，不扣额度：NAT 后面一群人同时连、开服或网关重启后大家一起重连，都不会被挡。SDK 首次
  连接失败是终态、不重试（`docs/zh/unity-client.md` 的会话状态表），误挡一次的代价大，所以不按建连次数扣。
- 靠重连刷额度、刷 master 的客户端，连接都活不长，扣得最狠。活够 60 秒再断的不扣，但新连接的桶是满的：按模板的
  四档，未登录的连接 60 秒里最多能发约 220 条（第三档的 100 个加 60 秒补回的 120 个），长期速率是 60 条，这样
  重连的收益约 3.7 倍，而且受同时在线的连接数限制。
- 关服、连接建立之前服务器出错的不扣：服务端出故障（后端连不上）时所有玩家的连接都建立不起来，扣了的话故障恢复后
  NAT 出口反而被挡住。会话中途的 1011 分不清是服务端的 bug 还是客户端故意要的，照扣；误扣有"扣到 0 为止"兜着，
  故障恢复后最多等一个补回周期。

### 4.3 在哪查、在哪扣

- 限制器 `ShortConnectionLimiter`（`hetu/server/admission.py`，与 Web 框架无关）挂在 `WorkerRuntime` 上
  （`runtime.short_connections`），每次开服新建一个。
- 查在适配层：`_websocket_handler` 先按 `client_ip()` 算出地址，查限制器，不行就回 429，行才 `ws.prepare()`。
- 扣在 `serve_connection`：开头记下时刻，所有出口（握手失败、初始化失败、正常拆完）都在最外层的 finally 里按
  活了多久、本端的 close 码（1001）和本体返回的"免记"标记决定扣不扣；本体抛出意外的异常也算免记，取消照常记账。为此 `WsConnection` 加一个只读的 `close_code`：本端第一次 `fail` 用的码，
  没 fail 过（对端先断开、断网）是 None。aiohttp 适配层在 `fail` 里记下它；测试替身 `FakeWsConnection` 已经有
  同名字段、语义一致。

### 4.4 内存上限

表里只存还没补满的 IP，每个 IP 只存 `[算到的时刻, 各档的令牌数...]`，档位的容量、补回速度整个限制器共用一份（不用
`TokenBuckets`：它每个实例都带一份档位，一条约 680 字节）。每分钟最多全表扫一次，补满的（和新建的没区别）删掉。
最多存 10,000 个 IP，满了直接删最早扣过额度的，不扫表。实测（单档 `[[30, 600]]`）：每条约 240 字节，1 万条约
2.4 MB；表满时扣一次中位数 4 µs；全表扫一次 7 ms。审核前的实现是满了先全表扫一遍，10 万条时每扣一次卡事件循环约
50 ms。被大量不同 IP 攻击时会提前忘掉一些 IP 的记录，那种规模按 IP 限本来也挡不住，要靠网关或云厂商的防护。

### 4.5 配置

```yaml
# 限制每个 IP 产生短连接的频率：活不到 SHORT_CONNECTION_SECONDS 秒就断开的连接（关服断开的、连接建立之前服务器
# 自己出错的不算）每条从它的 IP 扣一次额度，扣完之前这个 IP 的新连接在升级 WebSocket 之前就被拒（HTTP 429）。格式同
# CLIENT_SEND_LIMITS（令牌桶），默认最多攒 30 次、每 20 秒补回 1 次；[] 为不限。只扣短连接，正常玩家的长连接、
# 大家一起重连都不受影响。每个 worker 各算一份，不碰数据库；要全局精确的限制，在网关上做
SHORT_CONNECTION_LIMITS_BY_IP:
  - [ 30, 600 ]
SHORT_CONNECTION_SECONDS: 60
```

两项都进 `DEFAULTS`（不写配置也是开着的），`rate_limits` / `short_connection_seconds` 校验，`hetu start` 开服前
查。`SHORT_CONNECTION_SECONDS` 要是正数。

### 4.6 每个 worker 一份

同一个监听 socket 由各 worker 抢着 accept，网关又按 `least_conn` 分到各台，同一个 IP 的连接落在哪个 worker 是
随机的。N 个 worker 时，一个 IP 实际能用的额度是 N 份。和 `MAX_ANONYMOUS_CONNECTION_BY_IP` 的全局计数不同，
这里有意不写 master（目标 3）。文档写明；要全局精确的限制在网关或云 WAF 上做（§5.2）。

## 5. 不做的事，以及理由

### 5.1 让计数跨连接保留

- 存 worker 内存：重连随机落到别的 worker（§4.6），N 个 worker 就是 N 份额度，基本挡不住。
- 存 Redis：每次断连多写一次 master（正是要减的）；而且先开新连接、再断旧连接时，新连接读到的是旧连接写回之前的
  值，照样拿满额度。
- 按 IP 共享收发额度：NAT 后面的玩家共用一份，会被别人用完；超限是 4002，SDK 不重连，玩家直接掉线。
- 都补不上 §1.1 的口子。

### 5.2 只在网关上做

参考部署用的官方 Caddy 镜像不带限速（`rate_limit` 要用 xcaddy 编进第三方的 `caddy-ratelimit` 模块），HeTu 也可以
不经 Caddy 部署；网关也解决不了 §1.1 和匿名连接打 master 的问题。网关、云 WAF 可以作为全局精确限制的补充，写进
运维文档。

### 5.3 第三步：匿名连接不落库（以后单独开 PR）

把 Connection 行推迟到 `elevate` 时插入（owner 直接写用户，省掉一次提交和那条没人订的 PUBLISH），按 IP 的匿名
连接数改在 worker 内存里计，去掉 `wait_for_synced`（登录后副本上读不到本行时回 master 核一次）。效果：未登录的
客户端完全不碰 master，每个连接少等约 0.5 秒，登录的连接从 3 次提交降到 2 次。改动大（elevate、取消时删行、
沙盒、测试），已与用户确认另开 PR。

## 6. 测试计划

第一步（`HETU_TEST_BACKENDS=redis` 或 `sqlite`）：

- `TokenBuckets`（`tests/test_flood_limits.py`，假时钟）：满桶能连发 n 个、第 n+1 个透支；按 n/t 补回；多档里
  任一档透支即超限、返回它的下标；透支照扣；换档时已用量延续、容量缩小时直接透支、增减档；`wait` 算出补够要等的
  秒数；`full` 补满后为真。
- `ConnectionFloodChecker`（`tests/test_endpoint_connection.py` 里原来的发送限流用例改写，收、发两边各一份）：
  §1.1 的口子（安静 51 秒后最多连发 10 条）；长期按最慢一档的速率发不超限；档位乘 10 后已用量延续；不配档位不限。
- 端到端（`tests/test_websocket.py`）：连着 100 次登录调用不超限（原用例，改注释）；一口气发 1000 条以 4002 断开
  （代替原来按"头一秒 101 条"判的用例，令牌桶下处理期间会补回令牌，按条数卡边界会不稳）；原来按"头 5 秒累计"写的
  两个第二档用例删掉，多档的组合由上面的假时钟用例覆盖。
- 配置（`tests/test_flood_limits.py`）：`rate_limits` 对格式错的值抛 ValueError；`hetu start` 配错以 2 退出。

第二步：

- `ShortConnectionLimiter` 单元测试（假时钟）：扣空后拒、`Retry-After` 秒数；补回后放行；扣到 0 为止；长连接、
  1001、标明免记的不扣，1011 照扣；回环地址不限（含 IPv6）；IPv6 按 /64、IPv4 映射按 IPv4 分桶；空档位不限；额度用完记警告、同一个 IP 最多每 10 分钟一条；补满的被清掉、超过上限时删
  最早扣过的。
- `serve_connection` 的扣法（`tests/test_ws_serve.py`，假连接 + 真 runtime）：握手超时（4002）扣；对端断开的短连接
  扣；会话中途客户端要到的 1011（畸形消息、System 参数类型错）扣；初始化失败（1011）、意外异常、握手前排空、
  匿名连接数超限被拒的不扣；活够阈值的不扣。
- 配置（`tests/test_short_connection_limit.py`）：默认值；`SHORT_CONNECTION_SECONDS` 不是正数、
  `SHORT_CONNECTION_LIMITS_BY_IP` 格式错时 `hetu start` 以 2 退出。
- 端到端（`tests/test_short_connection_limit.py`，ServerHarness，SQLite，`PROXIES_COUNT: 1` + `X-Forwarded-For`）：
  同一 IP 两条短连接之后第三条收到 429、带 `Retry-After`；别的 IP 照常连上；不带代理头（127.0.0.1）不受限。

## 7. 分步与提交计划

1. 设计稿（本文）。
2. 收发频率上限改令牌桶：`TokenBuckets`、`ConnectionFloodChecker`、`rate_limits` 与 `hetu start` 的检查、
   `Context.configure` 的说明、配置模板里两项的注释、测试。
3. 按 IP 限短连接：`close_code`、`ShortConnectionLimiter`、runtime / 适配层 / `serve_connection` 的接线、配置与
   检查、配置模板、测试。
4. 运维文档（zh / en）：频率上限的语义、短连接限制与 429、每个 worker 一份、全局限制在网关上做。

PR 指向 dev。

## 8. 风险

- **破坏性**：§3.3，靠"周期中段连发"的客户端会被断开。配置模板和运维文档写明，用户按需调大第一档。
- 被拒的连接收到 429：SDK 当作连接失败处理，首次连接即终态（应用要自己提示重试），`Ready` 之后按退避重连。只扣
  短连接，正常情况下碰不到。
- 每个 worker 一份（§4.6）：worker 多时一个 IP 的额度成倍放大，文档写明。
- `PROXIES_COUNT` 配错（在网关后面却是 0）时所有玩家都是网关的 IP：网关在本机（`127.0.0.1`）时不受限，在别的机器
  时所有玩家共用一份短连接额度。和匿名连接数上限是同一个前提，`hetu start` 在打开节点发现时已经检查。
