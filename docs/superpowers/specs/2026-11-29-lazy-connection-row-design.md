# 匿名连接不落库（Connection 行推迟到登录时插入）— 设计稿

- 日期：2026-11-29
- 状态：草稿，待独立审核。来自 `2026-11-29-flood-limits-design.md` §5.3 的第三步；用户另定：顺带删掉
  `Connection.address` 的索引，升级要跑一次 `hetu upgrade`（§3.7）。
- 基线：dev `a4dba763`
- 影响范围：`hetu/endpoint/connection.py`（`elevate`、`ConnectionAliveChecker`、`del_connection`，删
  `new_connection` / `TooManyAnonymousConnections` / `MAX_ANONYMOUS_CONNECTION_BY_IP` 占位）、
  `hetu/endpoint/context.py`（两个内部字段）、`hetu/endpoint/executor.py`（`initialize` / `terminate` /
  `initialized`）、`hetu/server/admission.py`（匿名连接计数）、`hetu/server/runtime.py`、`hetu/server/config.py`、
  `hetu/server/websocket.py`、`hetu/server/adapters/aiohttp_app.py`、`hetu/cli/start.py`、`hetu/CONFIG_TEMPLATE.yml`、
  运维 / 进阶文档（zh / en）、`tests/test_arch_master_reads.py` 的理由、测试。
- **不改**：线协议与客户端 SDK；close 码；`MAX_ANONYMOUS_CONNECTION_BY_IP` 的名字、默认值（10）和"0 为不限"；
  顶号检测与顶号通知（`owner` 索引值频道）；被顶号的连接以 `ctx.caller == 0` 跑断线 System；关服时拆连接的先后；
  `Sandbox.call` / `hetu call` 的用法；SDK 探活的契约（表名 `Connection`、ADMIN 权限，
  `tests/test_sdk_probe_contract.py`）。

## 1. 背景

### 1.1 一次连接打到 master 上的命令

flood-limits §1.3 的实测（一主一从，Redis `MONITOR`），加上读代码核对出的一项：

- 匿名连上就断：2 次提交（插入、删除 Connection 行；插入时发 1 条 PUBLISH 给 `owner == 0` 的值频道，没有人订）；
  5–6 次 `INFO replication`（`new_connection` 里的 `wait_for_synced`）；1 次按地址计数的 ZRANGE（随机落到主或从）。
- 匿名连接调用 Endpoint：`ConnectionAliveChecker.is_illegal` 不分登录与否都写心跳 `last_active`（`direct_set`，
  master 上的 `HSETEX FXX`），第一次调用就写，之后每 `ENDPOINT_CALL_IDLE_TIMEOUT / 5`（默认 24）秒一次。§1.3 的实测
  没有调用，没数到它。
- 登录再断：另加 `elevate` 的一次提交（PUBLISH 给 `owner == 用户` 的值频道，顶号通知要用）、心跳写、两次 master 上
  的 HGETALL（登录后、断开时各核一次是否被顶号）。
- 每个新连接要等 0.36–0.66 秒的副本同步才开始处理第一条消息：副本大约每秒才向 master 报一次复制偏移，只要 master
  下面挂着副本就要等，`servants` 留空也一样。

### 1.2 匿名连接的行只有计数在用

读 Connection 行的地方：

- 顶号核查（`kicked()`、`is_illegal`）：只查已登录的连接；
- `elevate`：按 owner 找已登录的旧连接，再读本连接的行、把 owner 改成用户；
- 匿名连接数上限：按 `address` 索引数同一地址、owner 为 0 的行（`new_connection`）；
- SDK 探活订阅 id 0 那一行：表是 ADMIN 权限，非 admin 连接在读库之前就被挡下；
- ADMIN 后台工具可以订阅这张表。

匿名连接的行只有第三项在用。为了这个计数，每个连接都要写两次 master、等一次副本同步。

### 1.3 漏掉的行会把整个出口 IP 堵死

Connection 行没有 TTL，也没有清理任务（`connection.py` 里的 todo），只有 `hetu upgrade` 清空易失表时才会清掉。
worker 被硬杀、崩溃时留下的行，以及顶号时被改成 owner=0 的行，都一直算作那个地址的匿名连接；攒够
`MAX_ANONYMOUS_CONNECTION_BY_IP` 条，同一出口的客户端就再也连不上（`websocket.py` 初始化那段注释说的就是这个）。

## 2. 目标与非目标

目标：

1. 未登录的连接，连接本身的记账（建连、调用、断开）不发任何 master 命令。
2. 登录的连接少一次提交；所有连接建连都不再等副本同步。
3. 漏掉的行不再影响别人连接；崩溃留下的旧行在该用户下次登录时清掉。
4. 顶号检测、顶号通知、断线 System 的身份、关服时拆连接的先后都不变。

非目标：

- 匿名客户端调用会写库的 System（比如登录）照样写 master，这由收发频率上限管。
- 全局精确的匿名连接数：要么写 master，要么在网关上做（同 flood-limits §5.2）。
- `last_active` 超时的行定时清理（todo 照旧）。

## 3. 设计

### 3.1 建连不碰库

`EndpointExecutor.initialize` 只分配连接 id（雪花号）、记下地址和连接建立的时刻，不读写后端，也不再抛
`TooManyAnonymousConnections`（匿名计数挪到适配层，§3.5）。`initialized` 就是"分配过 id"：断线 System 照旧只给
走完 initialize 的连接跑。

`new_connection`、`TooManyAnonymousConnections`、`connection.MAX_ANONYMOUS_CONNECTION_BY_IP` 占位都删掉，它们不在
`hetu` 的公开导出里；`benchmark/` 只在配置里把 `MAX_ANONYMOUS_CONNECTION_BY_IP` 设成 0，不受影响。

### 3.2 登录时插入，顶号删旧行

`elevate` 的事务改成：

```
already = get(owner=user_id)
if already:
    if kick_logged_in or 闲置超过 ENDPOINT_CALL_IDLE_TIMEOUT:
        delete(already.id)          # 原来是把 owner 改成 0
    else:
        返回 USER_ALREADY_LOGGED_IN
insert(id=ctx.connection_id, owner=user_id, address=ctx.address,
       created=连接建立的时刻, last_active=now)
```

- 插入是"行进入 `owner == user_id`"，commit 照旧发这个值频道（`redis_model.py` 登记"进入"的那段：insert 的值、
  update 后的新值），被顶的旧连接照样收到通知；删旧行是"离开"，不发。
- 原来"读不到本连接的行就抛 RaceCondition 重试"那条路径（行还没同步到副本时，按 0.1、0.2、0.4 秒……退避）没了。
- 本连接的 id 是新发的雪花号，elevate 是一次性的（`ctx.caller` 非 0 直接返回），同一连接上的 RPC 在接收循环里按
  顺序处理（`client_handler` 里直接 `await rpc(...)`），插入不会撞上已有的行。
- 同一用户两处同时登录：两边都按 owner 读过区间，提交时的区间校验让后提交的那个 RaceCondition，重试时看到前一个
  的行、把它删掉（同现在，现在是改 owner）。
- 删旧行而不是改 owner=0：读这一行的地方都把"读不到"和"owner 不对"一样当被顶号（`kicked()` 返回
  `conn is None or conn.owner != ctx.caller`，`is_illegal` 同）；被顶连接的心跳是 `direct_set`（`HSETEX FXX`），
  行不存在时什么都不写，不会把行写回来；它拆连接时删行也只是读不到、什么都不做（§3.4）。好处：崩溃留下的旧行在
  该用户下次登录时就删掉；顶号那次少一条没人订的 PUBLISH（改成 owner=0 是"进入 `owner == 0`"）。
- `created` 保持"连接建立的时刻"：`initialize` 记在 ctx 上，elevate 取用。仓库里没有读 `created` 的代码，改成
  登录时刻也行，但保持原义成本很小。

### 3.3 去掉 wait_for_synced，副本上读不到回 master 核

以前有三处靠建连时等过副本同步：

1. `is_illegal`（已登录连接调用前的核查）：副本上读本行，读不到或 owner 不对就判被顶号。改为：副本上对得上直接
   放行；对不上调 `kicked()` 从 master 核一次，以它为准。刚登录、副本还没同步到的那几毫秒走 master；真被顶号的，
   master 上也对不上。
2. `elevate` 读本连接的行：没了（§3.2）。
3. `del_connection`（拆连接删行）：在事务里读本行再删，读走 `master_or_servant`。以前副本上至少有这一行的旧版本，
   乐观锁会重试到读到新版本；改后刚登录就断开的连接，副本上可能还没有这一行，读到空就不删，而 Session 没有写入时
   根本不提交（`Session.commit` 里的 `if self._idmap.is_dirty`），这次读空也就不会被校验，行就漏了。改为：读不到
   时开一个 `only_master` 的事务再读一次、再删。

代价：副本落后于刚完成的登录时多读 master。正常情况下副本只落后毫秒级，基本走不到这一步；副本坏了时，新登录的
连接每次核查都落到 master（通知模式下是收到通知、或每 `CONNECTION_ALIVE_RECHECK_INTERVAL` 秒一次）。
`tests/test_arch_master_reads.py` 的清单已经放行 `endpoint/connection.py` 的 `get`（`kicked()`），理由里补上这两处；
`only_master` 事务的读扫描看不到（见该文件开头的说明），也在理由里写明。

### 3.4 拆连接时删行

`ctx.caller` 是 elevate 提交成功之后才设的，提交途中被取消时行可能已经落库，所以另记一个标记：ctx 上的内部字段
"本连接的 Connection 行可能已落库"。elevate 在开事务之前置真；没写就返回（`USER_ALREADY_LOGGED_IN`）时置回假；
提交可能已经发出之后不再置假。`terminate()` 只在标记为真时删行（§3.3 第 3 条），否则什么都不做。

| 情形 | 标记 | `ctx.caller` | 库里的行 | 拆连接时 |
| --- | --- | --- | --- | --- |
| 一直没登录 | 假 | 0 | 没有 | 不碰库 |
| 登录被拒（`USER_ALREADY_LOGGED_IN`） | 假 | 0 | 没有 | 不碰库 |
| 已登录 | 真 | 用户 | 有 | 删掉（副本读不到回 master） |
| 已登录、之后被顶号 | 真 | 用户 | 已被新连接删掉 | 副本、master 都读不到，不删 |
| 登录的提交途中被取消，或 elevate 抛了异常 | 真 | 0 | 不确定 | 读到就删 |

拆连接的顺序不变：停收发协程（等接收协程里在途的 elevate 收尾）→ 退订 → 断线 System（只给走完 initialize 的
连接跑）→ 删行。

残余竞态：登录的提交已经发出、还没收到回复时被取消，拆连接回 master 的那次读理论上可能先于这次提交到达 master。
两者之间隔着停接收协程、退订（等 UNSUBSCRIBE 的 ack）、断线 System 几个来回，实际碰不到；真碰上了，漏下的是一行
owner 为该用户的行，他下次登录时按顶号或闲置超时删掉（`kick_logged_in=False` 时最多挡
`ENDPOINT_CALL_IDLE_TIMEOUT` 秒）。现在 initialize 被取消时也有同样的窗口，只是 `wait_for_synced` 把它拉长了。
不为它加"等在途的 elevate 跑完"，见 §5。

### 3.5 匿名连接数在 worker 内存里计

`hetu/server/admission.py` 加 `AnonymousConnectionLimiter`（runtime 上一个，`runtime.anonymous_connections`）：

- 按 `bucket_key` 计（IPv6 按 /64、IPv4 映射按 IPv4，同短连接限制）；本机地址（`connection.is_local_address`）、
  `MAX_ANONYMOUS_CONNECTION_BY_IP` 为 0 时不限。
- 单独一个 dict：key → 本 worker 上这个 IP 开着的匿名连接数（另记上次警告的时刻），归零就删。不和短连接的表合成
  一张：那张表会定期清掉补满的项、满 1 万条直接删最早的，活着的连接的计数不能被这样删掉；这张表的大小天然不超过
  本 worker 的连接数。
- `acquire(ip)`：没到上限就加一、返回名额（`release()` 可以重复调用，只减一次）；到了上限返回 None，记警告（同一个
  IP 每 10 分钟最多一条，同短连接限制）。不限的 IP 返回一个什么都不做的名额，调用方不用分情况。
- 适配层在查完短连接额度之后、`ws.prepare()` 之前 acquire；到了上限回 HTTP 429，不带 `Retry-After`（要等的是这个
  IP 的某个匿名连接登录或断开，算不出时间），不握手、不碰后端。
- 名额在两处释放：这条连接登录成功（`serve_connection` 新增关键字参数 `anonymous_slot`，在 `on_elevated` 里先释放
  名额、再订顶号通知），或者处理函数结束（适配层的 `finally`，覆盖升级失败、握手失败、初始化失败、正常断开）。
- 被拒的不扣短连接额度（同 flood-limits §4.1 的决定：NAT 后面一群人同时重连）。
- 从升级之前就占名额：还没发握手消息的连接也占（最多 `HANDSHAKE_TIMEOUT` 10 秒），现在是插入行之后才算。
- 配置在建 runtime 时校验（非负整数，bool 不算），`hetu start` 配错以 2 退出（同 flood-limits §3.4）。

和现在的区别（文档写明）：

- 每个 worker 一份：同一 IP 的连接随机落到各 worker，W 个 worker、N 个节点时，一个 IP 全集群最多 W×N×MAX 个
  匿名连接（现在共用一个 Redis，全集群一共 MAX 个）。不按 worker 数折算：连接是随机分的，折算之后 NAT 后面的玩家
  反而更容易被挡。
- 一个 worker 上的所有实例合计（现在每个实例一张 Connection 表、各算各的）。
- 被拒的表现从"握手完以 1011 断开"变成"升级前 429"。C# SDK（`HeTuSessionClientBase`）上一样：第一次 Ready 之前
  不分原因直接进终态，Ready 之后按退避重连。

### 3.6 心跳只给已登录的连接写

`is_illegal` 只在 `ctx.caller` 非 0 时写 `last_active`（行在登录之后才有）。登录时插入的行 `last_active` 就是当时，
`EndpointExecutor` 在一次调用里看到登录成功时，把心跳的缓存时刻设成当时，登录后的第一次调用不再写。

### 3.7 删掉 address 索引

`address` 留作普通列（登录时照写，后台工具照样能看），去掉 `index=True`：插入、删除各少维护一个索引（commit Lua 里
各少一条 `redis.call`），也省下这个 zset 的内存。原来插入前按列宽截断地址，是为了计数和写入用同一个值；计数不读库
了，截断交给列本身（字符串列写入时按列宽截断）。

升级：Connection 的 schema 变了，`hetu start` 报表结构需要迁移、拒绝启动（`runtime.py` 的 schema 检查）；
`hetu upgrade` 要先停掉所有服务器（它检查 Worker ID 租约）；易失组件不走迁移脚本，直接按新定义重建
（`migration_schema`，旧的行和索引 key 按表前缀一起删），不用 `--drop-data`。所以升级到这个版本要停服、跑一次
`upgrade`、再开服。运维文档在"HeTu 自己改了索引的存储格式时也一样"那段旁边写明，发版说明里也要写。也因此不会有
新旧版本混跑同一个库的情况（旧版本按库计数、新版本不写匿名行）。

### 3.8 文档与注释

- 配置模板 `MAX_ANONYMOUS_CONNECTION_BY_IP`：每个 worker 一份、IPv6 按 /64、本机地址不限、升级前就回 429、0 为不限。
- 运维文档（zh / en）：连接限制那一节（匿名连接数上限的语义）、升级说明（§3.7）。
- 进阶文档（zh / en）：`Connection` 从"每个 websocket 的存在记录"改成"每个已登录连接的记录"。
- 代码注释：`connection.py` 里 `elevate`、`ConnectionAliveChecker` 的说明（顶号是删旧行、插新行）；`websocket.py`
  里初始化、顶号、`_call_disconnect_system` 那几段；`runtime.py` 里 `live_connections` 的注释（"Connection 行已
  落库的连接协程"）。

## 4. 效果

| 场景 | 现在 | 改后 |
| --- | --- | --- |
| 匿名连上就断 | 2 次提交（含 1 条 PUBLISH）、5–6 次 INFO、1 次计数读 | 不碰 master |
| 匿名连接调用 Endpoint | 第一次起每 24 秒写一次心跳 | 不写 |
| 登录再断 | 3 次提交、5–6 次 INFO、心跳写、2 次 master 读 | 2 次提交、2 次 master 读，登录后第一次调用不写心跳 |
| 顶号 | 旧行改 owner=0（多 1 条 PUBLISH） | 删旧行 |
| 建连到处理第一条消息 | master 下挂着副本时多等 0.36–0.66 秒 | 不等 |

实现之后用 `MONITOR` 复测（同 flood-limits §1.3 的方法），把实测数写进 §10。

## 5. 不做的事，以及理由

- **全局的匿名连接数**：要写 master（正是要省的），或者各 worker 共享内存（supervisor 起的是独立进程，跨节点也
  不管用）。要全局精确的限制在网关上做。
- **按 worker 数折算上限**、**和短连接的表合成一张**：见 §3.5。
- **等在途的 elevate 跑完再删行**：要 shield 登录事务、在 ctx 上挂任务、拆连接时先等它跑完再跑断线 System，还要
  处理任务跑完时 `ctx.caller` 变了的情况。为一个实际碰不到、碰上了也能自愈的窗口（§3.4），不值。
- **匿名连接异步落库、批量落库**：命令数省不下来，计数照样要读库。
- **区分"后端故障引起的 1011"免记短连接**：见 §8。

## 6. 测试计划

TDD 时 `HETU_TEST_BACKENDS=redis` 或 `sqlite`，推送前全量。

单元：

- `AnonymousConnectionLimiter`：到上限返回 None；release 之后放行；release 重复调用只减一次；归零的 IP 从表里删掉；
  IPv6 同一 /64 共用、IPv4 映射按 IPv4；回环地址、上限为 0 不限；警告同一 IP 10 分钟一条。
- 配置：负数、bool、浮点、字符串抛 ValueError；建 runtime 时就报；`hetu start` 以 2 退出。

Endpoint 层（`tests/test_endpoint_connection.py`，executor + tbl_mgr）：

- initialize 不调后端：包上 master / servant 的读写方法计数，全是 0；匿名 executor 的调用、terminate 也是 0。
- elevate 插入的行：owner、address、created（连接建立的时刻）、last_active。
- 顶号删旧行：原有三个顶号用例（`test_connect_kick` / `test_connect_not_kick` / `test_connect_kick_timeout`）照旧要
  过，另加断言旧行已删、新行在；`kicked()` 为真。
- `kick_logged_in=False` 被拒：不插行、标记为假、terminate 不碰库；闲置超时的旧行被删。
- `is_illegal`：副本读不到刚插入的行 → 回 master、不判被顶号；副本、master 都读不到 → 判被顶号（用桩模拟副本滞后）。
- 心跳：匿名连接的调用不写；登录后第一次调用不写；之后按 IDLE/5 写。
- `del_connection`：副本读不到 → `only_master` 再读、删掉；哪里都没有 → 不提交。
- 删掉按库计数的三个用例（`test_flood_detect`、`test_flood_detect_exact_limit_and_ipv6`、
  `test_flood_detect_same_ip_concurrent_no_race`）和 `test_future_call_bypass_flood_detect`，由上面的单元用例代替。

连接层（`tests/test_ws_serve.py`，假连接 + 真 runtime）：

- 匿名连接握手、调用、断开，master 上一条命令都没有（提交、`direct_set`、`is_synced`、读）。
- `test_cancel_during_initialize_still_deletes_connection_row` 改成"登录的提交途中被取消"：提交已执行的，行被删掉、
  断线 System 以 `caller == 0` 跑；没执行的，库里没有行。
- `test_anonymous_limit_rejection_does_no_cleanup_work`、`test_anonymous_limit_rejection_is_not_charged` 挪到适配层
  （下面）。
- 登录释放名额：上限 1 时，第一条连接登录之后第二条能连上；不登录时第二条被拒。
- `test_setup_failure_closes_with_internal_error`：说明改掉（初始化失败时已经没有行了），断线 System 照常跑。

适配层（`tests/test_short_connection_limit.py` 的 ServerHarness，SQLite，`PROXIES_COUNT: 1` + `X-Forwarded-For`）：

- 超上限：升级前 429、不带 `Retry-After`、不扣短连接额度；处理函数结束（含握手超时、握手前对端断开）后名额释放；
  别的 IP 不受影响。

端到端（`tests/test_websocket.py`）：

- 登录 → 别处登录顶号：旧连接收到 4001、旧行被删、新行在；都断开之后表是空的。
- 原来按"初始化途中断开""初始化失败""没收到 FIN 就断线"写的、断言 Connection 行数的几个用例，改成在登录之后断开。

master 预算（`tests/test_master_read_budget.py`，`master_weight: 0`）：匿名连接整个生命周期 master 读 0 次；登录连接
按 §4 钉死次数。

其他：

- `Sandbox.call(caller=…)` 照常（elevate 插行、调用完删掉）；`caller=0` 不落行。
- 带 address 索引的旧 Connection 表，不带 `--drop-data` 跑 `hetu upgrade` 能过、之后能开服（已有的
  `test_manager_volatile_drop_column_without_force` 覆盖删列，另加一个删索引的）。
- 改坏代码的试验：去掉 `del_connection` 的 master 回读、去掉 `is_illegal` 的 master 核查、标记在提交之后才置真、登录
  不释放名额、release 减两次，各自要有用例变红。

## 7. 分步与提交计划

1. 设计稿（本文）。
2. 顶号删旧行：现在的行为下也成立，可以单独提交。
3. 匿名计数挪进内存：`AnonymousConnectionLimiter`、适配层 429、登录释放名额、配置校验与 `hetu start`；删掉
   `new_connection` 里按库计数的那段。
4. Connection 行推迟到登录时插入：initialize 不碰库、elevate 插入、标记与拆连接删行（副本读不到回 master）、
   `is_illegal` 回 master 核、心跳只给已登录连接写、去掉 `wait_for_synced`、删 `new_connection` /
   `TooManyAnonymousConnections`；master 守门清单的理由、预算用例。
5. 删 address 索引。
6. 文档：配置模板、运维（zh / en，含升级说明）、进阶（zh / en）。

每步带测试，PR 指向 dev。

## 8. 风险

- **升级要停服**（§3.7）：运维文档、发版说明写明。
- **匿名连接数上限放宽到每 worker 一份**（§3.5）：文档写明，全局限制在网关上做。
- **后端故障期间的短连接记账**：以前后端连不上时 initialize 就失败，按服务器故障不扣短连接额度；改后 initialize 不碰
  库，连接能建立起来，到第一次调用（SDK 的 bootstrap 登录）或订阅时才以 1011 断开，按"会话中的 1011 照扣"扣额度。
  故障期间 SDK 每次退避重连都会扣，NAT 后面的出口 IP 可能被扣空；准入只看不扣，故障恢复后最多等补回 1 次的时间
  （默认 20 秒，每个 worker 各算）就都能连上。本稿接受，不为它区分"后端故障引起的 1011"。
- **副本坏了时 master 读增加**（§3.3）。
- **Connection 表看不到匿名连接**：后台面板看不到；排查攻击时只能看日志，拒绝时的警告带 IP 和计数。
- **残余竞态**（§3.4）：实际碰不到，碰上了能自愈。

## 9. 待定

- `created` 用连接建立的时刻（本稿）还是登录时刻。
- 后端故障期间的短连接记账（§8）：本稿接受。
- 429 不带 `Retry-After`（本稿），还是给一个固定值。

## 10. 设计审核

（待填）
