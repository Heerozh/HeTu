# 每个 worker 的周期统计（`STATS_INTERVAL`）— 设计稿

- 日期：2026-12-06
- 状态：方向已与用户确认（ssw 日常承载压测 M2 的一部分）：「HeTu 周期统计在 HeTu 里做，另开 spec 与 PR，生产也能用」。
- 基线：dev `37202684`
- 影响范围：`hetu/common/stats.py`（新）、`hetu/system/caller.py`、`hetu/system/future.py`、`hetu/server/websocket.py`、
  `hetu/data/sub.py`（hub 的 tick 计时、数订阅）、`hetu/data/backend/redis/pool.py`（等连接）、`hetu/server/runtime.py`（起统计任务）、
  `hetu/server/config.py`（校验）、`hetu/CONFIG_TEMPLATE.yml`、文档 `docs/{zh,en}/advanced.md`、测试。
- **不改**：慢日志（`SlowLog`）的行为；replay 日志；线协议；客户端 SDK。

## 1. 背景

ssw 的日常承载压测（`ssw_re_server/docs/superpowers/specs/2026-12-06-daily-load-test-server-design.md`）第二步要回答两件事：
各种操作花多少，后台的未来调用链跟不跟得上。HeTu 现在给不出这些数：

- **未来调用晚了多久，没有地方记**：`pop_upcoming_call` 取出一条时把 `scheduled` 就地顺延成租约（`hetu/system/future.py:426`），
  取出之前到期的时刻随即被覆盖。ssw 的人口 tick 是每个玩家一条一次性调用、按注册时刻每小时一节：开服一秒注册 1000 人，
  一小时后就有 1000 条在同一秒到期。看不到它们晚了多久，就判断不了这一波是不是吃得下。
- **System 的调用数、耗时、冲突只有慢日志**：超过 1 秒或 5 次冲突才打一行，打的是这个 worker 开机以来（每小时清一次）的平均值。
  压测现在靠 replay 日志按行数 `[RaceCondition]`，replay 要开到 INFO，而它本身就是很重的负载。
- **推送量、订阅数、连接池排队，服务端都没有数**：压测只能从机器人那一侧数推送；连接池等满 5 秒抛
  `No connection available.`，之前没有任何迹象（ssw 开服压测里 1011 断开全部来自这里）。

生产也缺这些。

## 2. 设计

### 2.1 配置与输出

- 新配置 `STATS_INTERVAL`（秒，缺省 0 = 关）。大于 0 时每个 worker 开服后起一个后台任务 `hetu:stats`
  （`WorkerRuntime.start_background`，和未来调用的任务一起由 `stop()` 停掉），每 `STATS_INTERVAL` 秒打一行 INFO。
- logger 用 `HeTu.stats`：不在 `HeTu.root` 下面，可以单独调级别、单独写文件；不配置时传到 root，和别的日志一起走 log_queue。
- 一行 = 固定前缀 `📊 [Stats] ` + 紧凑 JSON（不换行、键名短），方便日志平台和压测按行解析。

### 2.2 一行里有什么

窗口量是距上一行（第一行从任务启动算起）的增量，瞬时量是打这一行时的值。

| 键 | 类型 | 含义 |
|---|---|---|
| `t` | 瞬时 | 打这一行的墙钟时刻（epoch 秒，1 位小数）：不依赖日志格式里的时间，按时段切分直接用它 |
| `w` / `pid` | 瞬时 | 雪花 worker id、进程号 |
| `dt` | 窗口 | 这个窗口实际多少秒 |
| `cpu` | 窗口 | 本进程用掉的 CPU 秒（`time.process_time` 之差，含所有线程） |
| `lag` | 窗口 | `[平均, 最大]` 事件循环延迟（毫秒）：统计任务每 0.5 秒 sleep 一次，记醒来晚了多少 |
| `conn` | 瞬时 | 本 worker 的连接数（`runtime.live_connections`） |
| `subs` | 瞬时 | `[订阅对象, 成员]`：本 worker 各 hub 里的订阅对象数（共享的算一个），以及各订阅成员数之和（≈ 连接订了多少条） |
| `hub` | 窗口 | `[tick 数, 秒]`：订阅 hub 处理了几个 tick、合计挂钟时间（含等 Redis） |
| `push` | 窗口 | `[帧, 字节]`：发出的 `updt` 推送，字节是编码、压缩、加密之后的帧长 |
| `reply` | 窗口 | `[帧, 字节]`：其余发出的帧（RPC 回复、订阅回复、`sync`） |
| `pool` | 窗口 | `[次, 秒, 最长秒, 超时]`：Redis 连接池满了要排队的次数、合计与最长等待、等满超时抛错的次数 |
| `sys` | 窗口 | `{System: [次, 秒, 最长秒, 冲突, 失败]}`：本 worker 执行的每个 System（客户端调用、`ctx.systems.call` 嵌套、未来调用都算）。秒是从第一次尝试到返回或抛出的挂钟时间（含冲突后睡的那一下），冲突是 `RaceCondition` 次数，失败是最终抛了异常（含重试用光）。只列窗口里有调用的 |
| `future` | 窗口 | `{System: [条, 晚的秒数之和, 最晚秒]}`：本 worker 取出的未来调用，晚 = 取出时刻 − 取出前的 `scheduled`。只列窗口里有的 |
| `due` | 瞬时 | 此刻已经到期 1 秒以上、还没被取走的未来调用条数（各张未来调用表相加，每张至多数到 1000） |

- `sys` 的条目数以 app 定义的 System 个数为上限，不另外截断。
- `due` 由每个 worker 各读一次（servant 上的 `scheduled` 索引区间，只取 id），同一时刻各 worker 读到的应当相近，汇总时取最大，不相加。
- 冲突按 System 计，不按表：提交脚本返回的冲突原因是一段文本，要细到表还得看 replay 日志。

### 2.3 埋点

进程级一个对象 `hetu.common.stats.STATS`，各处只做加法，不加锁（一个 worker 一个事件循环；SystemCaller 只在事件循环里跑）。
统计任务每个窗口把累计量取走、清零（`STATS.drain()`），所以 `STATS_INTERVAL = 0` 时没有人取，累计量只增：
`sys` / `future` 的键数以 System 个数为上限，其余是几个整数，不会无限占内存。

| 埋点 | 位置 |
|---|---|
| System 一次调用 | `SystemCaller.call_` 的重试循环外面包一层：返回或抛出时记一次（不是每次尝试记一次，和慢日志不同） |
| 未来调用晚了多久 | `pop_upcoming_call` 改写 `scheduled` 之前记下到期时刻，提交成功（真的取到了）才记 |
| 推送、回复的帧 | `websocket.send_loop` 与关服排空 `_send_pending_pushes`：`pack` 之后、`send` 之前按帧长记 |
| hub 的 tick | `SubscriptionHub._tick` 有活干时计时 |
| 订阅对象与成员 | 统计任务打行时数：hub 的 `_by_token`（全部订阅对象）与各订阅的 `members` |
| 连接池排队 | `HeTuConnectionPool._wait_for_connection`：进入算一次，拿到或超时时记时长，超时另计 |

开销：每次 System 调用多一次 dict 查找和几次加法，每帧多一次加法，和一次 Redis 往返比可以忽略。数订阅要遍历一遍订阅对象，
1000 个连接、每连接 30 条也就三万个对象，每个窗口一次。

## 3. 测试

- `Stats` 本身：累加、`drain` 取走并清零、按 §2.2 的格式出 JSON。
- System：sandbox 里调一个 System 记一次；制造一次冲突，冲突数为 1、调用仍是 1 次；抛异常的记失败。
- 未来调用：建一条已经到期 N 秒的调用，取出后 `future` 里晚的秒数 ≥ N；被别的 worker 抢走（提交冲突）的不记。
- 推送：现有的 websocket 测试里订阅一行、改它，`push` 的帧数加一、字节数等于发出的帧长。
- 连接池：`max_connections` 设小、占满，再要一个，排队一次；等到超时，超时计一次。
- 运行时：`STATS_INTERVAL` 设成很小，开服后日志里出现格式正确的行；0 时不起任务。

## 4. 以后

- 压测之外的用法：日志平台按 `HeTu.stats` 收，画每个 worker 的 CPU、连接、推送、未来调用延迟。要不要再加一个 HTTP 拉取的端点，等真上线用起来再说。
- 冲突细到表：要提交脚本把冲突的 key 结构化地返回回来，另议。
