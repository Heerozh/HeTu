# 订阅推送超出发送额度时延后发送、不断开 — 设计稿

- 日期：2026-12-10
- 状态：方案已与用户确认：rpcs 的 sync 跟着被延后的推送走，写进文档、积压太久时服务端记警告（不做服务端兜底、不改 SDK）；
  回复、sync 都不计入额度；模板默认值改；待发区不设上限，只做统计和告警。已实现，PR #268（指向 dev），实施记录见 §9，一路
  独立审查之后的修改见 §10。
- 基线：dev `d01f241d`，分支 `feat/push-throttle`
- 影响范围：
  - `hetu/common/token_bucket.py`：`available` / `wait_available`（现在能扣几个、还要等多久才能扣一个）；
  - `hetu/endpoint/connection.py`：新增 `PushBudget`（推送额度），`ConnectionFloodChecker` 只剩接收一侧；
  - `hetu/data/sub.py`：只动 `SubscriptionBroker`（待发区按开始等的先后取一部分、sync 的水位、等额度时不叫醒）；
    `SubscriptionHub` 不动；
  - `hetu/server/websocket.py`：`send_loop` 按额度发推送；
  - `hetu/common/stats.py`：周期统计加 `throttle`、`outbox`；
  - `hetu/CONFIG_TEMPLATE.yml`、docstring、文档（zh / en 的 operations、advanced）、测试。
- **不改**：`CLIENT_SEND_LIMITS`（超了照旧 4002）；`SERVER_SEND_LIMITS` / `ctx.server_limits` 的格式、`elevate` 把每档的 n
  乘 10、不写或 `[]` 为不限；订阅配额；线协议；各 SDK。

## 1. 背景

`send_loop`（`hetu/server/websocket.py`）每发一帧回复（RPC、订阅的回复）或推送（每个订阅一帧 `updt`）都调 `flooded()`，
记一次发送、按 `ctx.server_limits` 的令牌桶算，任何一档透支就以 4002 断开（rpcs 的 sync 帧不记，关服排空时发的不记）。
SDK 收到 4000-4999 不重连。

推送有多少由别人的写入决定，订阅者自己控制不了：

- 同一个频道的通知在 MQClient 里合并、满一个 interval（100ms）才弹出，所以一个一直在变的行订阅、整表订阅大约每秒
  10 帧，正好是模板登录后的长期额度（第四档 `[300, 300]` × 10）。
- 范围订阅给范围内每一行各订一个行频道（`IndexSubscription`），各行的通知各自满期，相邻 tick 最短只隔 5ms
  （`TICK_SPACING_INTERVALS`），一个"附近的玩家"那样的范围订阅能远超 10 帧/秒。
- 四档叠起来，长期每秒 15 帧的连接要大约 10 分钟才把第四档的 3000 个令牌用完，玩着玩着被当成订阅攻击踢下线。

应用侧只能给每个高频订阅算帧数预算、在写入侧节流，漏算一次就成批掉线。而待发区里的推送本来就按 sub_id / row_id
合并：晚一点发只是多合并几次，不丢最终状态。

## 2. 目标与非目标

目标：

1. 推送有额度才发；额度不够时留在待发区继续合并，等补回来再发，不再因为推送超限断开。
2. 回复不等额度，延迟和以前一样；推送把额度用光之后紧跟着的回复不会把连接踢掉。
3. 额度不够时订阅之间公平：一个热订阅不能让别的订阅一直发不出去。
4. `SERVER_SEND_LIMITS` 的含义从"超了断开"变成"推送最快发多快"。
5. rpcs 的 sync 照旧排在它等的推送之后：推送被延后时它跟着延后。
6. 周期统计里看得到因为额度被延后的量。

非目标：按字节限速（额度仍按帧算）；按订阅分别限速；改 hub 的读与合并；改 SDK 的请求超时（§4.2）。

## 3. 设计

### 3.1 额度只管推送

回复和 sync 都不计入 `SERVER_SEND_LIMITS`。回复和客户端的请求一一对应：rpc、sub 各回一条（只有 debug 模式下订阅超限多一条
BAD_SUBS），unsub 不回，motd 由接收协程直接发、本来就不走发送循环；它们已经由 `CLIENT_SEND_LIMITS` 限过频，理由同 sync
不计（设计稿 2026-10-10-rpcs-sync §4.5）。这样：

- `SERVER_SEND_LIMITS` 就是"推送最快发多快"，RPC 多的客户端不会挤掉自己的推送；
- 模板和运维文档里"客户端一次发很多条时，两项的第一档要一起调大"这条坑没了。

`ConnectionFloodChecker` 只剩接收一侧（`received` / `recv_limit_reached`），发送一侧（`sent` / `send_limit_reached`）删掉，
它的警告"可能是订阅攻击，将断开连接"也跟着删。

### 3.2 令牌桶：现在能扣几个、还要等多久

`TokenBuckets` 加两个只读的方法（都先补到 now、换成现读的档位，不扣）：

- `available(limits, now)`：现在能扣几个而每个桶都不透支：各桶令牌数的最小值，向下取整，不到 0 算 0；没有生效的档是 inf。
- `wait_available(limits, now)`：还要等多少秒才能扣 1 个，现在就能扣返回 0。

两者的判定用同一个容差（`_EPSILON`），`wait_available` 返回 0 时 `available` 一定 ≥ 1，等到点醒来不会白等一圈。

容量不到 1 的档（比如 `[0.5, 1]`）：以前第一帧就透支、断开；按"令牌够 1 个才发"的话永远凑不够，推送一直发不出去。规定
这种档满着就算能扣 1 个（扣完透支，下一帧要等它再满），长期速率仍是 n/t 帧/秒，和档位的字面意思一致。配置校验
（`rate_limits`）要求 n 是正整数，这种档只会来自 System 里改 `ctx.server_limits`。

### 3.3 `PushBudget`

`hetu/endpoint/connection.py` 新增，一个连接一个，绑定连接的 ctx，档位每次都现读 `ctx.server_limits`（elevate 换档、
System 里就地改都认，已经用掉、还没补回来的量照记，同 `ConnectionFloodChecker`）：

- `allowance()`：现在最多能发几帧推送（`available`），不限时是 inf；
- `wait()`：还要等多少秒才能再发一帧（`wait_available`）；
- `spend(count)`：发了 count 帧推送，从每个桶各扣 count 个；
- `backlogged(waited, subs, rows)`：发送循环因为额度不够要等时调，最早的那条推送已经等了 waited 秒、待发 subs 个订阅
  共 rows 行。等了 `PUSH_BACKLOG_WARN`（10 秒）以上就记一条警告，同一个连接两条之间至少隔
  `PUSH_BACKLOG_WARN_INTERVAL`（60 秒），见 §3.10。

### 3.4 待发区：按开始等的先后取一部分

`SubscriptionBroker._outbox` 本来就是 dict：

- 新的 sub_id 交来时放在最后；
- 合并（`deliver_` 里 `outbox[sub_id] = merged` / `pending.update`）不改位置；
- 取走之后再交来，又放在最后。

所以 dict 的顺序就是"开始等的先后"。额度不够时从头取：有几个令牌取几条，剩下的留着继续合并、留在原位。取走的订阅再有
变化就排到最后，订阅之间自然轮流：冷订阅的变化最多等"排在它前面的条数 ÷ 额度"秒，热订阅挤不掉它。

"攒够再取"不行：有变化的订阅数可以比桶的容量大（永远凑不够），而且边等边涨。

新增（都与 `_outbox` 同步增删，`close` 时清空）：

- `_outbox_meta: dict[str, tuple[int, float]]`：每条的（序号，开始等的时刻），与 `_outbox` 同序。序号每进一条加一，给 sync
  的水位用（§3.5）；时刻用 `time.monotonic()`，给统计、积压告警用。
- `_outbox_rows`：待发区一共多少行，`deliver_` 按合并前后的行数差增减，取走、退订时减。给统计和告警用，不用每次去数。

接口：

- `take_pushes_(limit=inf)`：从头取走最多 limit 条，返回 `[(sub_id, 行, 开始等的时刻)]`。取走之后照旧 `hub.resume_`；
- `take_updates_()`：照旧取走全部，返回 `{sub_id: 行}`（`get_updates`、测试用），由 `take_pushes_` 实现；
- `backlog_()`：（条数，行数，最早那条开始等的时刻），没有就是 `(0, 0, None)`。

从 dict 头上反复删再取，CPython 要跳过头上删掉的空位，代价最多是 O(条数)。一个连接的条数受订阅配额限制（模板登录后约
600），每帧多花几微秒，不另做数据结构。

### 3.5 sync 的水位

以前：栅栏回调（`_fenced`）在它那个 tick 交付之后才把 sync_id 记下，发送循环在同一个同步段里先取整个待发区、再取 sync，所以
应排在 sync 前面的推送要么已经发出，要么就在这一次取走的待发区里。

现在待发区可能只取一部分。栅栏触发时记下水位：这时待发区最后一条的序号（`_outbox_seq`）。之后进来的条目序号都比它大，
所以只要待发区头一条的序号比水位大（或者待发区空了），水位之前的条目就都已经取走，这个 sync 就可以发：

- `_synced` 改成 `[(sync_id, 水位)]`，水位单调不减，可发的总是排在前面的一段；
- `has_synced_()`：有没有**可发**的 sync（头一个的水位 < 待发区头一条的序号）；
- `take_synced_()`：取走可发的那一段，按触发顺序。

发送循环仍在同一个同步段里先取推送、再取 sync，先发推送再发 sync。不变式与以前相同：取到的 sync 所等的推送，要么之前已经
发出，要么就在这一轮里、排在它前面。

叫醒：栅栏触发时待发区不空，水位之前的条目都还没取，sync 现在发不了，叫醒也没用；待发区空着时 sync 立即可发，强制叫醒
（不管是否在等额度，§3.6）。退订（`unsubscribe`）删掉条目后可能让排着的 sync 变得可发，也强制叫醒一次。

### 3.6 发送循环

```
while True:
    有推送 = broker.has_updates_()
    额度 = budget.allowance() if 有推送 else 0
    能发 = (有推送 and 额度 >= 1) or broker.has_synced_()
    能取 = 队列空；或推送被回复压住超过 PUSH_MAX_HOLD、队列里没有订阅回复占位（同以前，只是"压住"只算能发的）
    if 能取 and 能发:
        pushes = broker.take_pushes_(额度); synced = broker.take_synced_()   # 同一个同步段
        budget.spend(len(pushes))
        发 pushes（updt），再发 synced（sync）
        continue
    if 队列空:
        if 有推送:        # 能发的话上面已经取走了，到这里一定是额度不够
            等待时限 = max(budget.wait(), THROTTLE_MIN_WAIT)
            budget.backlogged(...)      # 积压太久记警告
        broker.idle_(True, throttled=有推送)
        reply = await push_queue.get()，有等待时限就带超时；超时了 continue
        broker.idle_(False)
    else:
        reply = push_queue.get_nowait()
    ...（PUSH_UPDATES / PUSH_CLOSE / PUSH_DRAINED / 订阅回复占位 / 回复，同以前，回复不再记次数）
```

要点：

- **回复不等额度**：等额度时等的是 push_queue（带超时），回复一到就醒，照常立刻发。超时用 `asyncio.timeout` 包
  `Queue.get()`：`get` 被取消时元素还留在队列里，不会丢。`THROTTLE_MIN_WAIT`（1ms）防止浮点误差、定时器略早醒来时
  空转。
- **等额度期间仍算空闲**（`idle_(True)`）：`stalled_()` 为假，hub 照常为这个连接读、比对、合并进待发区，每次发出去的都是
  最新的。不让 hub 停读（park）：停读时攒的通知要等取走待发区才重读，发出去的那帧是停读那一刻的旧数据，重读出来的新数据
  还得再等一轮额度。
- **等额度期间 hub 交来推送不叫醒发送循环**：醒了也发不了，每个 tick 都会白醒一次。`idle_` 加参数 `throttled`，为真时
  `_wake_sender` 不叫，只有强制叫醒（可发的 sync，§3.5）才叫。额度补回来由等待时限叫醒。
- **中途换档**：elevate 的那次 RPC 有回复，回复会叫醒发送循环，醒来按新档位重算。System 里改小了档位的，最多按旧的等待
  时限晚醒一次。
- 关服排空的 `PUSH_DRAINED`：照旧把待发区和 sync 全部发掉、不计额度（`_send_pending_pushes`）。超了额度也发：是服务端要关，
  客户端重连、重新订阅时会拿到最新数据，这里发掉的只是关之前的最后一批。

### 3.7 hub 不动

以前没有"等额度"这一状态，推送要么正发着，要么卡在 `ws.send` 上（客户端网络拥塞，`stalled_()` 为真时 hub 停读、攒着）。
现在等额度时发送循环空闲等着，不算卡住，hub 的行为与连接没超额时完全一样，开销也一样：超额的连接不再被踢掉，hub 照常为它
读、比对，但不会比它没超额时更多。防订阅攻击此后只靠订阅数配额（`MAX_*_SUBSCRIPTION`）和 `CLIENT_SEND_LIMITS`。

发送循环在等额度、又正好在发回复（不空闲）的那一小段，待发区不空、不在等，`stalled_()` 为真，hub 照旧停读攒着；之后取走
待发区（哪怕只取一部分）时 `resume_` 让它们重读。与以前客户端连发 RPC 时一样。

### 3.8 待发区会不会一直变大

不会无限变大。按"开始等的先后"轮流取，每个有变化的订阅最多隔"有变化的订阅数 ÷ 额度"秒就发一次，所以一个订阅攒下的行数
约等于它的变动速率乘这个间隔：

- 行订阅最多 1 行；
- 范围订阅里进进出出的行会攒成一串删除（`None`，客户端从没见过的行也算）。SDK 收到自己没有的行的删除直接忽略（C#
  `ManagedIndexCore.Update`），无害，只多占内存和字节；
- 整表订阅最多攒到这段时间里变过的行数。

有变化的订阅数受订阅配额限制，额度也有下限（配置），所以有界。不设上限：到了上限只能断开，又回到原来的问题，重连还会带来
一整批订阅回复。周期统计给出待发区行数的峰值（`outbox`），积压太久记警告（§3.10）。

### 3.9 rpcs 的 sync

sync 跟着它前面的推送一起被延后（§3.5）：限速时等推送的调用要等整个积压发完，不只是这次调用引起的那些推送（栅栏分不出
哪些推送是这次调用引起的）。积压的时长约为"排在前面的有变化的订阅数 ÷ 额度"。

Unity 的 `HeTuSessionClient` 请求超时默认 30 秒，`CallSystemAwaitPush` 的超时要等 sync 到了才撤（收到 rsp 时不撤），超时按
传输无响应处理、断线重连。按模板登录后每秒 50 帧，要排在前面的有变化的订阅超过约 1500 个才会碰到，比模板登录后的订阅配额
（约 600 个）还多，默认配置下碰不到；订阅配额调大、额度调低时可能碰到。已定：写进文档，积压太久时服务端记警告（§3.10），不做服务端兜底（等太久的 sync 把它前面的推送不计额度发掉：
客户端连发 rpcs 就能绕过额度）、不改 SDK。Python SDK 的 `call_system_await_push` 默认不设超时，不受影响。

### 3.10 周期统计与告警

周期统计（`STATS`）加两项：

- `throttle`：`[帧, 延后秒数之和, 最长延后秒]`，因为推送额度被延后发出的推送。发送循环里"在限速"的定义：进入等额度
  （有推送、一帧的额度都没有）时置上；一轮取走时额度被用完、还有剩下的，仍在限速，全部取走了就不在；待发区空了也不在。
  取之前在限速的那一轮发出的推送都算延后，延后 = 取走的时刻 − 这一条开始等的时刻。
- `outbox`：单个连接的待发区被取走时攒着多少行，取这个窗口里的最大值（`take_pushes_` 取之前记）。不只限速，客户端网络
  拥塞时攒下的也算。

告警：发送循环每次进入等额度时把最早那条已经等了多久交给 `PushBudget.backlogged`。超过 10 秒记一条警告，带连接身份、
待发订阅数和行数，提示等推送的调用会跟着等、Unity 会话客户端默认 30 秒超时，以及可以调大 `SERVER_SEND_LIMITS`、减少订阅。
同一个连接两条之间至少隔 60 秒。用"等了多久"而不是"攒了多少行"做阈值：攒下的行数随等的时长增长，等得久的连接才有攒多的
问题；一次交来很多行（比如整表重同步）、马上就发走的不是问题。

### 3.11 模板默认值

```yaml
SERVER_SEND_LIMITS:
  - [ 10, 2 ]
```

未登录：一口气最多 10 帧、长期每秒 5 帧；登录后 ×10：一口气 100 帧、长期每秒 50 帧。一个一直在变的行订阅、整表订阅约每秒
10 帧，登录后的额度约够 5 个这样的订阅同时满速；再多就降频合并，不断开。只留一档：限速时四档叠起来的速率会随时间分好几段
变化（模拟：登录后先 100、54、20 帧/秒，约 4 分钟后才落到 10 帧/秒），不好预期。

以前模板登录后长期每秒 10 帧（超了断开）。长期不超过它、也没有持续几秒的高速突发的连接，行为不变；原来会被踢的连接，现在
最多每秒 50 帧。例外是突发：旧四档 ×10 时，每秒 80 帧的突发要约 10 秒才断开（第二档 270 ÷ (80 − 54)）；新档约 3 秒
（100 ÷ (80 − 50)）就降到每秒 50 帧。所以每秒 50~100 帧、持续 3~10 秒的突发现在会被延后，只是延后，不断开。

已部署项目的配置多半照抄了旧模板的四档。升级后它们不再断开，而是限速：按上面的模拟，长期只有新模板的五分之一。运维文档
加了升级提示（§10）。

## 4. 行为变化与边界

1. 跨订阅的中间态停得更久：一次提交改了订阅 A、B，限速时客户端可能先看到 A 的变化、几秒后才看到 B 的（以前基本是相邻两帧）。
   推送本来就是尽力而为的最终一致，不算违约，文档写明；要等齐用 rpcs。
2. rpcs 的完成时间跟着积压走，见 §3.9。
3. 超额的连接不再被踢，hub 照常为它工作，见 §3.7。
4. 容量不到 1 的档，见 §3.2。
5. `get_updates`（测试、headless 等直接用门面的）照旧一次取走全部，不受额度影响。

## 5. 文档

- `hetu/CONFIG_TEMPLATE.yml`：`SERVER_SEND_LIMITS` 的说明与默认值；`CLIENT_SEND_LIMITS` 注释里"SERVER_SEND_LIMITS 的第一档要
  一起调大"删掉。
- `docs/zh|en/operations.md`：close 码条目（"超出收发频率上限"改成"超出接收频率上限"）；收发频率上限条目重写。
- `docs/zh|en/advanced.md`：`ctx.server_limits` 条目；周期统计的 `throttle`、`outbox`。
- docstring：`Context.server_limits`、`Context.configure`、`ConnectionFloodChecker`、`PushBudget`、`SubscriptionBroker` 的待发区。
  `docs/api` 不在功能 PR 里改，发版时生成。
- 本设计稿。

## 6. 测试计划

- 令牌桶（`test_flood_limits.py`）：`available` 向下取整、多档取最小、没有档是 inf、透支算 0；`wait_available` 与 `available`
  一致；容量不到 1 的档满了能扣 1 个、长期速率是 n/t。
- `PushBudget`（`test_endpoint_connection.py`）：现读 ctx 的档位、elevate 乘 10 后已用的照记、不限时 inf、积压告警的阈值与
  间隔；`ConnectionFloodChecker` 收发两边分开算的用例改成只测接收。
- 门面（`test_backend_sub_hub.py`）：按开始等的先后取一部分、取走的再来排到最后、合并不改位置、行数计数；sync 的水位（被延后
  的推送之后才可发、待发区空时立即可发、退订让它可发时叫醒）；等额度时交来推送不叫醒。
- 发送循环（`test_websocket.py`，假门面 + 假额度）：额度不够时只发几帧、其余等补回来；等额度期间回复立刻发出；sync 排在被延后
  的推送之后；冷订阅轮得到；排空时不计额度全发；统计 `throttle`；积压告警。原来传 `flooded` 的用例改传额度。
- 端到端（`test_ws_serve.py`，真 hub，Redis / SQLite）：
  - 一个订阅持续以高于额度的速率变化：不断开，收到的帧数约等于额度，停止变化后最后一帧是最新数据；
  - 推送把额度用光时发 RPC：回复立刻到，不断开；
  - 一热一冷两个订阅：冷的那个的变化在有限时间内送达；
  - `test_send_flooding_closes_with_rejected` 改成回复超过 `SERVER_SEND_LIMITS` 不断开；`CLIENT_SEND_LIMITS` 超限照旧 4002（已有
    `test_recv_flooding_closes_with_rejected`）。

## 7. 分步与提交计划

1. 设计稿。
2. 令牌桶 `available` / `wait_available` + 测试。
3. `PushBudget`，`ConnectionFloodChecker` 去掉发送一侧 + 测试。
4. 门面：待发区按先后取一部分、sync 水位、等额度不叫醒、行数计数 + 测试。
5. 发送循环按额度发、统计、告警 + 测试（含端到端）。
6. 模板默认值、文档。

## 8. 风险

- 发送循环的状态（空闲、叫醒、`PUSH_MAX_HOLD`、订阅回复占位、等额度）组合多，靠针对性的单元测试兜：每条路径都有用例。
- 等额度期间不叫醒：漏叫会让 sync 或推送晚到。能让 sync 变得可发的只有取走条目（发送循环自己）、待发区本来就空（栅栏
  触发时强制叫醒）、退订（强制叫醒）三种，都覆盖到；推送靠等待时限醒来。

## 9. 实施记录（2026-12-10）

按 §7 分步提交，每步带测试：

1. 设计稿。
2. `TokenBuckets.available` / `wait_available`（`test_flood_limits.py` 加 7 条，含"按 wait_available 等了就一定有令牌"的 2000 次卡点、容量
   不到 1 的档）。
3. `PushBudget`（`test_endpoint_connection.py` 加 4 条）。为了每一步都能跑通，`ConnectionFloodChecker` 的发送一侧留到第 5 步再删。
4. 门面：`take_pushes_` / `backlog_` / 水位 / `idle_(throttled)`（`test_backend_sub_race.py` 加 10 条，用替身订阅、不连库）。
5. 发送循环、周期统计、删 `ConnectionFloodChecker` 的发送一侧（`test_websocket.py` 的发送循环用例改用假额度并加 6 条，
   `test_ws_serve.py` 加 3 条端到端、原来"发送超限断开"那条改成"回复超过额度不断开"）。端到端的 4 条在旧代码上都失败（换回
   改动前的 `websocket.py` / `connection.py` 跑过）。
6. 模板默认值、文档。

与 §5 的出入：

- 文档另外改了 `concepts.md`（推送有发送额度、跨订阅的中间态）、`unity-client.md` / `python-client.md`（等推送的调用跟着积压等、
  close 码表里 4002 只剩"发消息超出频率上限"），以及 `runtime.py` / `websocket.py` 里的注释。
- `STATS.outbox_rows` 在 `take_pushes_` 里记（取之前），不在发送循环里：关服排空、`get_updates` 取走时也算。
- 没改：Unity SDK `ClientBase.cs` 里 4002 的 XML 注释还写着"超出收发频率上限等"（不改 SDK）；`docs/api` 发版时生成。

## 10. 审查（2026-12-10，PR #268，一路独立审查）

结论：没有找到正确性 bug。核心不变式（回复不等额度、sync 不早于水位、等额度时不叫醒只漏掉本来也发不了的那几次、`Queue.get`
取消不丢、订阅回复占位不变、不限时与旧行为等价）都经推理和复现确认。提的问题与处理：

| # | 问题 | 处理 |
| --- | --- | --- |
| 1 | 照抄旧模板四档的配置，升级后变成限速，长期只有新模板的五分之一，文档没有升级提示 | 运维文档（zh / en）和模板注释加升级提示，建议改成 `[[10, 2]]`；§3.11 补了说明 |
| 2 | 验收点覆盖偏弱：热订阅用例没有帧速率下限，最新一帧之后不再来旧数据没测；需求 5 没有端到端用例；"不空转"没断言；"没额度但有可发的 sync"、"压住插队"两条路径没有单测 | 都补上：热订阅用例加下限、停下后再等一个令牌周期再查；`test_rpcs_sync_waits_for_throttled_pushes`（端到端）；真额度用例数等额度的次数；`test_send_loop_sends_a_ready_sync_without_budget`；"压住插队"由下面第 5 条的用例覆盖 |
| 3 | `deliver_` 每个新条目读一次时钟，热路径（每个 tick × 每个成员）多出约 160 ns | hub 交付时一个 tick 读一次时钟，传给各成员的 `deliver_`。同一台机器上实测，新条目多出的开销从约 +100 ns 降到约 +54 ns |
| 4 | 积压警告只按连接限频，大量连接同时积压时会刷屏 | 加 worker 级限频 `BacklogWarnings`：每 60 秒最多一条，期间别的连接只计数，下一条带上个数 |
| 5 | `throttle` 漏记：一轮额度正好用完、之后客户端一直有回复排着时，发送循环进不了等额度的分支，延后的推送不计 | 只要"有推送、额度不够一帧"就算在限速，不管队列空不空；加了复现用例（也测额度补回后压住一阵就插队） |
| 6 | System 把 `ctx.server_limits` 设成 None 时会记一条"档位格式不对"的错误，接收一侧没有 | `PushBudget` 对没有档位（`[]` / None）直接按不限 |

细节：英文类 docstring 里的 `take_updates_`、`stats.py` 指向的统计键说明（加了本设计稿 §3.10 和用户文档的位置）、on_poke
的"不占发送频率上限"改成"不占推送额度"、英文 Unity 文档 4002 条目的措辞、§3.2 注明容量不到 1 的档只来自 System 里改
`ctx.server_limits`。模板里"各键的含义见 docs 的……"原来指向的标题不存在，一并改成进阶篇实际的那一节。没改的：Unity SDK
`ClientBase.cs` 的 4002 注释（不改 SDK）；"限速时攒几个令牌再醒"的优化（实测一轮约 4 µs，不构成问题）。
