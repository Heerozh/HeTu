# 匿名连接不落库（Connection 行推迟到登录时插入）— 设计稿

- 日期：2026-11-29
- 状态：第二版，已过独立审核（§12），已实现（§13，基线 rebase 到 dev `cf751ecf`）；§9 按本稿的默认做。第一版过了
  正确性、完整性两路审核（§10）；之后用户定连接记账不读 master（§11），改成本版。来自
  `2026-11-29-flood-limits-design.md` §5.3 的第三步；用户另定：顺带删掉 `Connection.address` 的索引，升级要跑一次
  `hetu upgrade`（§3.7）。
- 基线：dev `a4dba763`
- 影响范围：`hetu/endpoint/connection.py`（`elevate`、`ConnectionAliveChecker`、`del_connection`，删
  `new_connection` / `TooManyAnonymousConnections` / `MAX_ANONYMOUS_CONNECTION_BY_IP` 占位）、
  `hetu/endpoint/context.py`（两个内部字段）、`hetu/endpoint/executor.py`（`initialize` / `terminate` /
  `initialized` / `execute` 里登录成功的分支）、`hetu/server/admission.py`（匿名连接计数）、`hetu/server/runtime.py`、
  `hetu/server/config.py`、`hetu/server/websocket.py`、`hetu/server/adapters/aiohttp_app.py`、`hetu/cli/start.py`、
  `hetu/data/backend/__init__.py`（`wait_for_synced` 的说明）、`hetu/data/sub.py`（一处注释）、`hetu/CONFIG_TEMPLATE.yml`、
  运维 / 进阶文档（zh / en）、`tests/test_arch_master_reads.py`（删掉 `endpoint/connection.py` 那一条）、测试（§6）。
- **不改**：线协议与客户端 SDK；close 码；`MAX_ANONYMOUS_CONNECTION_BY_IP` 的名字、不写时按 0（不限）、模板里的 10；
  顶号通知（`owner` 索引值频道）与顶号时把旧行 owner 改成 0；被顶号的连接以 `ctx.caller == 0` 跑断线 System；关服
  时拆连接的先后；`Sandbox.call` / `hetu call` 的用法；SDK 探活的契约（表名 `Connection`、ADMIN 权限，
  `tests/test_sdk_probe_contract.py`）。

## 1. 背景

### 1.1 一次连接打到 master 上的命令

flood-limits §1.3 的实测（一主一从，Redis `MONITOR`），加上读代码核对出的一项：

- 匿名连上就断：2 次提交（插入、删除 Connection 行；插入时发 1 条 PUBLISH 给 `owner == 0` 的值频道，没有人订）；
  5–6 次 `INFO replication`（`new_connection` 里的 `wait_for_synced`）；1 次按地址计数的 ZRANGE（随机落到主或从）。
- 匿名连接调用 Endpoint：`ConnectionAliveChecker.is_illegal` 不分登录与否都写心跳 `last_active`（`direct_set`，
  master 上的 `HSETEX FXX`），第一次调用就写，之后每 `ENDPOINT_CALL_IDLE_TIMEOUT / 5`（默认 24）秒一次。§1.3 的实测
  没有调用，没数到它。
- 登录再断：另加 `elevate` 的一次提交（PUBLISH 给 `owner == 用户` 的值频道，顶号通知要用）、心跳写、最多两次 master
  上的 HGETALL（登录后、断开时各核一次是否被顶号）。
- 每个新连接要等 0.36–0.66 秒才开始处理第一条消息：`wait_for_synced` 等的是调用那一刻 master 上的全部写入同步到
  所有副本（按 `master_repl_offset` 比，不只是本连接那一行），副本大约每秒才向 master 报一次复制偏移。只要 master
  下面挂着副本就要等，`servants` 留空也一样。

### 1.2 匿名连接的行只有计数在用

读 Connection 行的地方：

- 顶号核查（`kicked()`、`is_illegal`）：只查已登录的连接；
- `elevate`：按 owner 找已登录的旧连接，再读本连接的行、把 owner 改成用户；
- 匿名连接数上限：按 `address` 索引数同一地址、owner 为 0 的行（`new_connection`）；
- SDK 探活订阅 id 0 那一行：表是 ADMIN 权限，非 admin 连接在读库之前就被挡下；
- ADMIN 后台工具可以订阅、查询这张表。

匿名连接的行只有第三项在用。为了这个计数，每个连接都要写两次 master、等一次副本同步。

### 1.3 漏掉的行会把整个出口 IP 堵死

Connection 行没有 TTL，也没有清理任务（`connection.py` 里的 todo），只有 `hetu upgrade` 清空易失表时才会清掉。
worker 被硬杀、崩溃时留下的行，以及顶号时被改成 owner=0 的行，都一直算作那个地址的匿名连接；攒够
`MAX_ANONYMOUS_CONNECTION_BY_IP` 条，同一出口的客户端就再也连不上（`websocket.py` 初始化那段注释说的就是这个）。

### 1.4 推荐部署下"读 master"不一定读到主节点，现在就有误判顶号的窗口

推荐部署走 Redis 代理层：`servants` 留空，`master` 指向代理，读写分离由代理做（配置模板 `servants` 那段）。这时
HeTu 发给 master 的读也经代理，可能被分给副本，HeTu 没有办法保证读到主节点。

现在的代码在这种部署下有一个窗口：

1. 建连时插入匿名行（owner=0），等副本同步；
2. 登录：elevate 的事务在主节点把本行 owner 从 0 改成用户，提交成功；
3. 这次调用返回之前，服务器订上 `owner == 用户` 的顶号通知，订上后马上核一次是否被顶号（`kicked()`，代码里写的是
   读 master，代理部署下被分给某个副本）；
4. 那个副本还没同步到第 2 步，读到 owner 还是 0，判成被顶号，以 4001 断开；SDK 把 4001 当终态，提示"账号已在
   别处登录"，不重连。

第 3 步离第 2 步只隔一次订阅的往返，和复制延迟是同一个量级。登录后第一次调用前的核查（读副本）也是同样的判法，
只是隔一次客户端往返，碰上的机会小一些。根子在判定规则："读不到、或者 owner 不是自己"就算被顶号，把"副本还没
同步到"和"真被顶号了"当成了一回事。

## 2. 目标与非目标

目标：

1. 未登录的连接，连接本身的记账（建连、调用、断开）不发任何 master 命令。
2. 登录的连接少一次提交、不读 master；所有连接建连都不再等副本同步。
3. 漏掉的行不再影响别人连接。
4. 正确性不靠读 master：servants、代理、单机三种部署走同一套逻辑，没有按拓扑切换的分支；修掉 §1.4 的窗口。
5. 顶号通知、断线 System 的身份规则、关服时拆连接的先后都不变。被顶号的连接被发现得晚一点可以接受（用户定）。

非目标：

- 匿名客户端调用登录、会写库的 System，照样读写 master，这由收发频率上限管。
- 全局精确的匿名连接数：要么写 master，要么在网关上做（同 flood-limits §5.2）。
- `last_active` 超时、崩溃留下的行定时清理（todo 照旧，但清理的规则受 §3.3 的前提约束）。

## 3. 设计

### 3.0 一致性规则

连接记账里所有的读都走副本（`master_or_servant` / `servant`，代理部署下就是代理），不读 master。对错只靠两样，
三种部署下都成立：

1. **提交时的乐观锁**：commit 的 Lua 总在主节点执行（代理必须把 EVALSHA 发给主节点，否则写都写不进去），基于旧
   数据的事务提交时失败重试。
2. **副本读只信正面证据**：副本上看到的东西一定在主节点上发生过；没看到的（读不到行、读到的行在主节点上可能已经
   变了），隔一个复制延迟预算再确认。预算用订阅尾随重读的同一个：`1 / MQClient.UPDATE_FREQUENCY`（默认 10，即
   100 ms），运维文档已经要求复制延迟远低于它。连接记账经 `connection.py` 里一个单独的函数取预算（测试 patch 它，
   §6）。

复制延迟超过预算时，下面这些地方只会变慢，或者有界地出错、能自愈，见 §8。

### 3.1 建连不碰库

`EndpointExecutor.initialize` 只分配连接 id（雪花号）、记下地址和连接建立的时刻，不读写后端，也不再抛
`TooManyAnonymousConnections`（匿名计数挪到适配层，§3.5）。`initialized` 就是"分配过 id"：断线 System 照旧只给
走完 initialize 的连接跑。

`new_connection`、`TooManyAnonymousConnections`、`connection.MAX_ANONYMOUS_CONNECTION_BY_IP` 占位都删掉，它们不在
`hetu` 的公开导出里；`benchmark/` 只在配置里把 `MAX_ANONYMOUS_CONNECTION_BY_IP` 设成 0，不受影响。

ctx 上加两个内部字段：连接建立的时刻（§3.2 的 `created` 用），和本连接 Connection 行的状态（没有 / 可能已落库 /
登录成功过，§3.4）。都用 `field(init=False, repr=False, compare=False)`，不出现在 `Context` 的构造签名里
（`docs/api` 由它生成）。

### 3.2 登录时插入，顶号照旧打标记

`elevate` 的事务改成（读都走副本）：

```
own = get(id=ctx.connection_id) if 行的状态不是"没有" else None   # 之前某次登录可能已经提交
already = get(owner=user_id)
if already 是本连接自己的行（already.id == ctx.connection_id）:
    当作已经登录成功，不再写
else:
    if already:
        if kick_logged_in or 闲置超过 ENDPOINT_CALL_IDLE_TIMEOUT:
            already.owner = 0; update(already)    # 顶号：打标记，同现在
        elif 这是第一遍:
            隔一个复制延迟预算，从头再来一遍         # 副本上可能还留着刚删掉的旧行
        else:
            返回 USER_ALREADY_LOGGED_IN
    if own:                                       # 之前提交过，之后又被别处打了标记
        own.owner = user_id; own.last_active = now; update(own)
    else:
        insert(id=ctx.connection_id, owner=user_id, address=ctx.address,
               created=连接建立的时刻, last_active=now)
    行的状态记为"可能已落库"（§3.4），提交
提交成功：行的状态记为"登录成功过"，设 ctx.caller
```

- **通知照旧**：插入是"行进入 `owner == user_id`"，commit 照旧发这个值频道（`redis_model.py` 登记"进入"的那段：
  insert 的值、update 后的新值），被顶的旧连接照样收到通知。旧行打标记是"进入 `owner == 0`"，同现在一样多发一条
  没人订的 PUBLISH，只在顶号时有。
- **原来"读不到本连接的行就抛 RaceCondition 重试"那条路径没了**（行还没同步到副本时按 0.1、0.2、0.4 秒……退避）。
- **同一用户两处同时登录**：两边都读空时，后提交的报区间变了（Range changed）；都读到旧行时报版本不符；重试时看到
  前一个的行、给它打标记（审核时在 SQLite 上实测过，同现在）。给主节点上已经删掉的旧行打标记，报版本不符、退避重试
  （实测）。
- **被拒之前隔一个预算再读一遍**：建连时的 `wait_for_synced` 是一道全局屏障，顺带保证了"上一个会话断开时删掉的行，
  新连接登录时副本上一定已经没有了"。去掉之后，`kick_logged_in=False` 时玩家正常退出又马上重开，`get(owner)` 可能在
  落后的副本上读到刚删掉的旧行，`last_active` 还很新，就会误回 `USER_ALREADY_LOGGED_IN`；这一遍只读、不提交，读到的
  旧行也不会被校验（`Session.commit` 里的 `if self._idmap.is_dirty`）。所以第一遍要拒的话，隔一个预算从头再来一遍，
  第二遍还在才拒。踢人的那条路不用：给一行已经不在、或已经变了的行打标记，提交时版本不符，退避重试。
- **之前某次登录已经提交**：提交的 Lua 已经执行、但回复丢了或超时，抛的不是 RaceCondition，异常原样往外抛
  （`RetryAttempt.__aexit__`），`ctx.caller` 还是 0。通常连接会因此以 1011 断开、拆连接时按行的状态删行；但 DEBUG
  模式下 Endpoint 抛异常不断连接（`receiver.py` 回 `err` 帧），用户代码也可能吞掉异常，这条连接就会再登录一次。所以
  行的状态不是"没有"时，先按 id 读一次本连接的行（第一次登录不多读）：
  - 读到了、owner 是自己：`get(owner)` 读到的"已登录的旧连接"就是它，当作已经登录成功。不特殊处理的话，同一事务里
    先给自己打上被顶号的标记、再插同一个 id，`repo.insert` 会因为这个 id 已经在本事务里而断言失败，之后每次登录都
    失败。
  - 读到了、owner 是 0：之前提交过，之后又被别处的登录打了标记。按正常规则处理别处那条连接，再把本行改回自己。不
    特殊处理的话，再插同一个 id 会主键冲突（`UNIQUE: Key already exists`，不重试），之后每次登录都失败（审核时在
    SQLite 上实测）。
  - 读不到（副本还没同步到，或者确实没插入）：照常插入。按 id 读空在提交时会校验，主节点上已经有这一行的话报
    RaceCondition、退避重试，直到读到它；只有 `get(owner)` 读空时也一样，报的是区间变了（实测）。
- **顶号照旧打标记，不删旧行**：判被顶号要能区分"副本还没同步到本连接刚插入的行"（读不到）和"真被顶号"（读到
  owner 不是自己，§3.3）；删旧行的话两者都是读不到。崩溃留下的旧行因此不会在下次登录时删掉，而是被打上 owner=0
  留着（同现在）；它们已经不影响匿名计数（§3.5），只占空间。第一版的"顶号删旧行"撤回（§11）。
- **`created` 保持"连接建立的时刻"**：`initialize` 记在 ctx 上，elevate 取用。仓库里没有读 `created` 的代码，改成
  登录时刻能省掉一个字段（§9）。

### 3.3 判被顶号只信正面证据

**规则**：读到本行、而且 owner 不是自己（被打了标记），才算被顶号；读不到就当副本还没同步到本连接刚插入的行（或者
本连接正在拆、刚删掉），算没被顶号。引擎里会改本连接行的只有：登录时插入（owner 是自己）、被别处登录打标记
（owner 改成 0，带版本校验，同一用户 owner 等于他的行至多一行）、自己拆连接时删掉，心跳只写 `last_active`。所以
"看到 owner 不是自己"一定是真被顶号，副本落后只会让发现晚一点，不会把刚登录的人误判成被顶号，§1.4 的窗口没了。

**前提：本连接的行只能由它自己拆连接时删掉。** 要让一条连接下线只能打标记（owner 改成 0），不能删它的行：删了，它就
再也判不出被顶号；同一用户在别处登录时也读不到旧行、直接插入，两边一直同时在线，到旧连接断开为止。现在的规则下删行
等于踢人（`websocket.py` 订顶号通知那段注释就是这么写的），本稿之后不再是。所以：

- 以后的定时清理（`connection.py` 末尾的 todo）只能删确定已经没有活连接的行，不能按 `last_active` 删：心跳只在调用时
  写，没有调用的活连接早就"超时"了。todo 的注释跟着写明。
- 后台工具、`hetu shell` 要让一条连接下线，就把它那行的 owner 改成 0：这不发通知（owner 是"离开"本用户），它在下一次
  调用前的核查时发现、断开（通知模式下最多晚 `CONNECTION_ALIVE_RECHECK_INTERVAL` 秒，同现在"只把本行 owner 改走"的
  情况）。运维 / 进阶文档写明，别删行。
- 服务器开着时跑 `hetu upgrade` 会清空易失表（SQLite 上查不出有没有服务器在跑），本来就不支持，后果见 §8。

**读都走副本**：`is_illegal`（调用前的核查）照旧读副本，只改规则；`kicked()` 从读 master 改成读副本。
`tests/test_arch_master_reads.py` 清单里 `endpoint/connection.py` 那一条删掉，以后这个文件里不该再有读 master 的地方。

**核查的时机**：

- 登录后订上顶号通知，在后台核一次，不拖慢登录的回复；收到顶号通知时置脏标记（下次调用前必查，同现在），也在后台
  核一次。后台核查隔一个预算读第一次，没看到被顶号的标记就再隔 5、25 个预算各读一次（默认约 0.1、0.5、2.5 秒），
  看到了就断开、停止；同一条连接同时只留一个这样的后台核查，新的通知重新开始计。订上通知之前就被顶号的收不到通知，
  要靠登录后这一组；没有调用的连接也只能靠它们，所以要多读几次，一次读到落后超过预算的副本也不至于再也发现不了。
- 登录后这一组都读不到本行（不是 owner 不对，是整行没有），记一条警告：副本落后超过约 2.5 秒，或者主从切换丢了这次
  插入（§8）。
- 调用前：通知模式下脏标记或每 `CONNECTION_ALIVE_RECHECK_INTERVAL` 秒一次，同现在。

**已经看到过被顶号的，记下来**：之后的核查、拆连接时断线 System 用谁的身份跑，都直接按被顶号处理，不再读。经代理
的下一次读可能落到更旧的副本，又读到 owner 是自己。拆连接开始之后读到的也记下来，只是不再发 4001。

**断线 System 之前那次核查**：没记下被顶号的，隔一个预算再读一次副本（拆连接不赶这点时间）。这样以用户身份跑断线
System 只剩"副本落后超过预算"一种情况：这是文档里已经写了的竞态（被顶号的同时自己断开），窗口从几毫秒变成副本
落后超过预算的那部分；代理部署下现在其实更长。

### 3.4 拆连接时删行

`ctx.caller` 在提交成功之后才设，判成被顶号时、跑断线 System 之前又会被置回 0，拆连接时靠它判断不了"行在不在"。
所以 ctx 上另记本连接行的状态：

- **没有**：初始。
- **可能已落库**：elevate 在事务里暂存了 insert / update 之后、提交之前记下（同一个同步段里，中间没有 await），之后
  不再退回"没有"。在这之前就失败的登录（参数类型错在读的时候就抛了、被拒）不记：否则匿名客户端发一个参数错的登录，
  就能让拆连接去读库。
- **登录成功过**：提交成功时记下，和设 `ctx.caller` 在同一个同步段里。

`terminate()` 在"没有"时什么都不做；否则 `del_connection` 读副本、按版本删：

- 读到了就删；版本不符照旧重试。被顶号的连接，行还在（owner=0），照常删掉。
- 读不到：按副本还没同步到处理，像 elevate 现在处理"读不到本连接的行"那样按 RaceCondition 退避重试（`retry(5)`，
  审核时实测 5 次读在 0、0.11、0.33、0.73、1.55 秒）。循环体里抛的 RaceCondition 最后一次原样抛出，提交时的竞态最后
  一次变成 RuntimeError，两种都要接住。窗口过了还读不到："登录成功过"的记一条警告（这一行漏了），"可能已落库"的
  当作没插入。

| 情形 | 行的状态 | 库里的行 | 拆连接时 |
| --- | --- | --- | --- |
| 一直没登录；登录在暂存写入之前就失败 | 没有 | 没有 | 不碰库 |
| 已登录 | 登录成功过 | 有 | 删掉（副本读不到就退避重试，过了窗口告警） |
| 已登录、之后被顶号 | 登录成功过 | 有（owner=0） | 删掉 |
| 提交途中被取消，或提交抛了异常 | 可能已落库 | 不确定 | 重试窗口内读到就删 |

拆连接的顺序不变：停收发协程（等接收协程里在途的 elevate 收尾）→ 退订 → 断线 System（只给走完 initialize 的
连接跑）→ 删行。各连接的拆连接并发进行，删行的重试窗口在关服的 `GRACEFUL_SHUTDOWN_TIMEOUT`（默认 15 秒）之内。

残余竞态：登录的提交已经发出、还没收到回复时被取消，这次提交要在重试窗口（约 1.5 秒）之内到达主节点、再同步到
副本，才会被删掉；超出窗口（比如提交所在的 TCP 段丢包重传、副本卡住）就漏下一行 owner 为该用户的行。漏下的行在该
用户下次登录时被打标记（`kick_logged_in=False` 时最多挡 `ENDPOINT_CALL_IDLE_TIMEOUT` 秒），之后和崩溃留下的行一样
占着空间。SQLite 上不会发生（master 客户端单线程、按顺序执行）。不为它加"等在途的 elevate 跑完"，见 §5。

### 3.5 匿名连接数在 worker 内存里计

`hetu/server/admission.py` 加 `AnonymousConnectionLimiter`（runtime 上一个，`runtime.anonymous_connections`）：

- 按 `bucket_key` 计（IPv6 按 /64、IPv4 映射按 IPv4，同短连接限制）；本机地址（`connection.is_local_address`）、
  `MAX_ANONYMOUS_CONNECTION_BY_IP` 为 0 时不限。
- 计数单独一个 dict：key → 本 worker 上这个 IP 开着的匿名连接数，归零就删。不和短连接的表合成一张：那张表会定期
  清掉补满的项、满 1 万条直接删最早的，活着的连接的计数不能被这样删掉；这张表的大小天然不超过本 worker 的连接数。
- 警告：到了上限记一条，同一个 IP 每 10 分钟最多一条（同短连接限制）。上次警告的时刻另存一张有上限、按时间清理的
  表，不跟着计数归零删掉，否则一个 IP 反复占满再归零就每轮都警告。
- 接口做成上下文管理器：进入时占名额（到了上限给 None），退出时释放；名额的 `release()` 可以重复调用，只减一次；
  不限的 IP 给一个什么都不做的名额，调用方不用分情况。占名额和受保护的区域之间不能有 await，否则处理函数在那里被
  取消，名额永远还不回去，等于在内存里重现 §1.3。另提供只读的 `count(ip)`，时钟可注入（测试用）。
- 适配层在查完短连接额度之后、`ws.prepare()` 之前占名额（受保护的区域要从 `ws.prepare()` 之前开始，现在的
  try 在它后面）；到了上限回 HTTP 429，不带 `Retry-After`（要等的是这个 IP 的某个匿名连接登录或断开，算不出时间；
  SDK 也不读它），正文和短连接的 429 不同，运维能分清是哪个限制。不握手、不碰后端。
- 名额在两处释放：这条连接登录成功，或者处理函数结束（适配层，覆盖升级失败、握手失败 / 超时、关服排空、初始化
  失败、意外异常、取消、正常断开）。登录那处：`serve_connection` 新增关键字参数 `anonymous_slot`，**总是**挂上
  登录钩子（`on_elevated`），先释放名额，只有通知模式下才再订顶号通知。现在 `on_elevated` 只在 Connection 表的后端
  就是 `runtime.default_backend` 时才挂；配置里有一个不排第一、名字叫 "default" 的后端时（`_create_backends`
  支持这种配置，Connection 的 `backend="default"` 会落在它上面）不是，登录就不会释放名额。
- 被拒的不扣短连接额度（同 flood-limits §4.1 的决定：NAT 后面一群人同时重连）。
- 从升级之前就占名额：还没发握手消息的连接也占（最多 `HANDSHAKE_TIMEOUT` 10 秒），现在是插入行之后才算。
- 配置：不写这个键时按 0（不限），同现在（它不在 `DEFAULTS` 里，10 只是模板里的值，不进 `DEFAULTS`，免得没写配置
  的 `hetu start` 命令行模式行为变了）；`null` 按 0（现在也是不限）；其余必须是非负整数（bool 不算），建 runtime 时
  校验，`hetu start` 配错以 2 退出（同 flood-limits §3.4）。

和现在的区别（文档写明）：

- 每个 worker 一份：同一 IP 的连接随机落到各 worker，W 个 worker、N 个节点时，一个 IP 全集群最多 W×N×MAX 个
  匿名连接（现在共用一个 Redis，全集群一共 MAX 个）。不按 worker 数折算：连接是随机分的，折算之后 NAT 后面的玩家
  反而更容易被挡。
- 一个 worker 上的所有实例合计（现在每个实例一张 Connection 表、各算各的）。
- 被拒的表现从"握手完以 1011 断开"变成"升级前 429"。C# SDK（`HeTuSessionClientBase`）上一样：第一次 Ready 之前
  不分原因直接进终态，Ready 之后按退避重连；SDK 不单独处理 429。

### 3.6 心跳只给已登录的连接写

`is_illegal` 只在 `ctx.caller` 非 0 时写 `last_active`（行在登录之后才有；现在匿名连接的行也没人读它的
`last_active`）。登录时插入的行 `last_active` 就是当时，`EndpointExecutor.execute` 在"本次调用里登录成功"的分支
把心跳的缓存时刻设成当时，登录后的第一次调用不再写。

去掉匿名心跳那一步（§7 第 2 步）先于推迟插入单独提交，那时 elevate 还是改已有的匿名行，要顺带写 `last_active`：
现在登录那次调用开头的核查会顺带写一次心跳，去掉之后，匿名停留超过 `ENDPOINT_CALL_IDLE_TIMEOUT` 才登录的连接，在
登录后第一次调用之前会被 `kick_logged_in=False` 的登录当成闲置的踢掉。

### 3.7 删掉 address 索引

`address` 留作普通列（登录时照写，后台工具照样能看），去掉 `index=True`：插入、删除各少维护一个索引（commit Lua 里
各少一条 `redis.call`），也省下这个 zset 的内存。原来插入前按列宽截断地址，是为了计数和写入用同一个值；计数不读库
了，截断交给列本身（字符串列写入时按列宽截断）。

升级：删索引会改变组件的 json，schema 版本跟着变，`hetu start` 报表结构需要迁移、拒绝启动（`runtime.py` 的 schema
检查）；`hetu upgrade` 要先停掉所有服务器（它检查 Worker ID 租约；SQLite 查不出有没有服务器在跑）；易失组件不走
迁移脚本，直接按新定义重建（`migration_schema`，旧的行和索引 key 按表前缀一起删），不用 `--drop-data`。所以升级到
这个版本要停服、跑一次 `upgrade`、再开服。新旧版本互相拒启，不会混跑同一个库。

发版说明要写（仓库里没有 CHANGELOG，写在 GitHub Release 和 dev → main 发版 PR 的描述里）：升级要停服跑
`hetu upgrade`；后台工具按 `address` 查询、订阅 Connection 表会因为索引没了而报错；Connection 表里只剩已登录的
连接；删 Connection 行不再能踢人，要改 owner 为 0；`MAX_ANONYMOUS_CONNECTION_BY_IP` 改成每个 worker 一份；被顶号的
连接要隔约一个复制延迟预算才断开。

### 3.8 文档与注释

- 配置模板 `MAX_ANONYMOUS_CONNECTION_BY_IP`：每个 worker 一份、IPv6 按 /64、本机地址不限、升级之前就回 429、0 为
  不限。
- 运维文档（zh / en）：
  - "按 IP 限短连接"那一条后面加一条"同一 IP 的匿名连接数"（现在没有专门讲它的段落）；
  - "按 IP 限短连接"那一条里"和 `MAX_ANONYMOUS_CONNECTION_BY_IP` 一样靠正确的客户端地址，但只在每个 worker 的内存里
    算"的对比改后不成立，改写；
  - "复制延迟预算"那一条：顶号的发现、登录被拒之前的重读、拆连接删行也按这个预算；"每个登录连接还订阅 Connection
    表……被顶号时服务器据此主动断开它"那一条补上"隔约一个预算核实之后"，以及"要让连接下线，把它那行的 owner 改成
    0，别删行"（§3.3）；
  - 关服步骤里"跑断线 System、删掉 Connection 行"改成"删掉已登录连接的 Connection 行"；
  - 升级说明放在"HeTu 自己改了索引的存储格式时也一样"那一段旁边（§3.7）。
- 进阶文档（zh / en）：`Connection` 从"每个 websocket 的存在记录"改成"每个已登录连接的记录"；被顶号的连接以
  `ctx.caller == 0` 跑 `on_disconnect` 那一条里的竞态说明，窗口改成"副本落后超过复制延迟预算时"。
- 代码注释与 docstring：
  - `connection.py`：`elevate`（公开 API，按约定中英双语）、`ConnectionAliveChecker`（"只做非事务的单 key 读写
    （`servant_get` / `master.get` / `direct_set`）"里去掉 `master.get`；判定规则）、`kicked()`（读副本）、`_dirty`
    初值那条"顺带确认副本已同步"；末尾清理 todo 补上"只能删确定没有活连接的行，不能按 last_active 删"（§3.3）；
  - `websocket.py`：初始化、顶号核查、`_call_disconnect_system` 那几段（"刚被顶号时副本可能还是旧的，这里从 master
    再核一次"改掉）；订顶号通知那段里"删掉本行……要等下次调用时兜底重查"（删行等于踢人）改掉；
  - `sub.py`：`SubscriptionBroker.close` 里"它会去 master 核一次，白读"；
  - `runtime.py`：`live_connections` 的注释（"Connection 行已落库的连接协程"）；
  - `data/backend/__init__.py`：`wait_for_synced` 的说明里"比如创建新用户连接"。

## 4. 效果

| 场景 | 现在 | 改后 |
| --- | --- | --- |
| 匿名连上就断 | 2 次提交（含 1 条 PUBLISH）、5–6 次 INFO、1 次计数读 | 不碰 master |
| 匿名连接调用 Endpoint | 第一次起每 24 秒写一次心跳 | 不写 |
| 登录再断 | 3 次提交、5–6 次 INFO、心跳写、最多 2 次 master 读 | 2 次提交，不读 master；登录后第一次调用不写心跳；后台核查多读 1–3 次副本，定义了断线 System 时拆连接前再读 1 次副本 |
| 发现被顶号 | 收到通知马上读 master | 隔 1 个预算读副本，没看到再隔 5、25 个预算各读一次 |
| 登录被拒（`kick_logged_in=False`） | 读一次副本 | 隔一个预算再读一次副本，多等约 100 ms |
| 建连到处理第一条消息 | master 下挂着副本时多等 0.36–0.66 秒 | 不等 |

副本落后于登录时，拆连接删行另有退避重试（§3.4），都读副本。

实现之后用 `MONITOR` 复测（同 flood-limits §1.3 的方法），把实测数补进本节。

## 5. 不做的事，以及理由

- **回 master 读**（第一版的做法）：代理部署下发给 master 的读也经代理、可能落到副本，挡不住副本滞后；要求代理把
  读发给主节点又违背读写分离（§11）。
- **用 Lua 做强一致读**（EVALSHA 总在主节点执行，经代理也一样）：能读到最新值，但要耗 master；这里正面证据加预算
  就够了。
- **顶号删旧行**（第一版的做法）：§3.2。
- **给每个已登录连接定时核查**：每个连接每几秒一次读，在线人数多时副本吃不消；只在登录、收到通知之后按退避核几次
  （§3.3）。
- **全局的匿名连接数**：要写 master（正是要省的），或者各 worker 共享内存（supervisor 起的是独立进程，跨节点也
  不管用）。要全局精确的限制在网关上做。
- **按 worker 数折算上限**、**和短连接的表合成一张**：见 §3.5。
- **等在途的 elevate 跑完再删行**：要 shield 登录事务、在 ctx 上挂任务、拆连接时先等它跑完再跑断线 System，还要
  处理任务跑完时 `ctx.caller` 变了的情况。为一个罕见、碰上了也有界的窗口（§3.4），不值。
- **匿名连接异步落库、批量落库**：命令数省不下来，计数照样要读库。
- **区分"后端故障引起的 1011"免记短连接**：见 §8。
- **保留建连时的全局同步屏障**：每个连接 0.36–0.66 秒、5–6 次 INFO，正是要省的；它顺带挡住的情况见 §3.2、§8。

## 6. 测试计划

TDD 时 `HETU_TEST_BACKENDS=redis` 或 `sqlite`，推送前全量。每条写明落在 §7 的哪一步。

写法上的约定：

- 副本滞后用桩模拟：包一层读，按次数（前几次给旧值 / 给空）或按事件循环的时刻决定返回什么；按时刻的桩以 watch
  回调触发的时刻为起点。
- 事务读走 `master_or_servant`，夹具的 `master_weight` 默认 1，约一半的读落在 master 上：只桩 servant 的话，改坏代码
  的试验只有一半概率变红，"不读 master"的断言也会挂。用 `master_weight: 0` 的 backend，或者桩
  `Backend.master_or_servant`。
- 预算调小 patch `connection.py` 里取预算的那个函数，不改 `MQClient.UPDATE_FREQUENCY`：SQLite 的通知轮询间隔在
  `_run` 开头只取一次、`FENCE_DELAY` 建实例时就算好，模块级夹具中途改会对不上。
- 等效果用轮询加超时，不靠 sleep 排先后。

单元（第 5 步）：

- `AnonymousConnectionLimiter`：到上限给 None；释放之后放行；`release()` 重复调用只减一次；上下文管理器退出时释放；
  归零的 IP 从计数表里删掉；IPv6 同一 /64 共用、IPv4 映射按 IPv4；回环地址、上限为 0 不限；警告同一 IP 10 分钟一条
  （假时钟），计数归零再占满不重复警告。
- 配置：负数、bool、浮点、字符串抛 ValueError；不写、`null` 按 0；建 runtime 时就报；`hetu start` 以 2 退出。

Endpoint 层（`tests/test_endpoint_connection.py`，executor + tbl_mgr）：

- 第 2 步：匿名连接的调用不写心跳；匿名停留超过 `ENDPOINT_CALL_IDLE_TIMEOUT` 再登录，行的 `last_active` 是登录时刻，
  不会被 `kick_logged_in=False` 的登录当成闲置。
- 第 3 步（这一步 `kicked()` 还读 master，桩它读的那个客户端）：第一次看到被顶号之后，桩再给 owner 是自己的行，断线
  System 前的核查仍判被顶号、不再读；没记下被顶号的，断线 System 前的核查隔一个预算才读。
- 第 4 步：`del_connection` 前几次读不到（桩）→ 退避重试后删掉；一直读不到 → 窗口过后放弃，不读 master；最后一次是
  RaceCondition、RuntimeError 都接住。
- 第 5 步：删掉按库计数的三个用例（`test_flood_detect`、`test_flood_detect_exact_limit_and_ipv6`、
  `test_flood_detect_same_ip_concurrent_no_race`）和 `test_future_call_bypass_flood_detect`，由上面的单元用例代替。
- 第 6 步：
  - initialize 不调后端：包上 master / servant 的读写方法计数，全是 0；匿名 executor 的调用、terminate 也是 0。
  - elevate 插入的行：owner、address、created（连接建立的时刻）、last_active；登录后第一次调用不写心跳，之后按
    IDLE/5 写。
  - 判定规则：读不到本行 → 不算被顶号；读到 owner=0 → 被顶号；读到 owner 是自己 → 没被顶。`kicked()` 不读 master。
    原有三个顶号用例（`test_connect_kick` / `test_connect_not_kick` / `test_connect_kick_timeout`）照旧要过，另加断言
    旧行 owner=0、新行在（中间状态在这一层断言，端到端读不稳）。
  - 参数类型错的登录：行的状态还是"没有"，terminate 不读库。
  - `kick_logged_in=False`：真有人登录着 → 重读一遍后仍被拒、不插行；桩第一遍给一行已删的旧行、第二遍给空 → 登录
    成功。
  - 之前某次登录已经提交：让提交执行之后抛异常（包一层 commit），再登录一次成功，不给自己打标记；之后又被别处登录
    打了标记的，再登录一次也成功（不报主键冲突），对方被打标记；terminate 删掉这一行。
  - 拆连接告警：登录成功过、被顶号之后行读不到（桩）→ 过了窗口告警；只是"可能已落库"的不告警。

连接层（`tests/test_ws_serve.py`，假连接 + 真 runtime）：

- 第 3 步：登录的回复不等顶号核查；订上通知之前就被顶号的（桩在预算之后才给出 owner=0），隔一个预算后以 4001
  断开；收到通知之后同样。
- 第 5 步：`mod_runtime` 夹具里 `mp.setattr(connection, "MAX_ANONYMOUS_CONNECTION_BY_IP", 0)` 跟着占位一起删（不删
  的话整个文件在夹具阶段就 AttributeError）；`test_anonymous_limit_rejection_does_no_cleanup_work`、
  `test_anonymous_limit_rejection_is_not_charged` 挪到适配层（下面）；登录释放名额：上限 1 时第一条连接登录之后第二条
  能连上，不登录时第二条被拒；非通知模式（配一个不排第一、名叫 "default" 的后端）下登录也释放。
- 第 6 步：
  - 没有调用的连接被顶号：桩让前两次后台核查读到 owner 还是自己，第三次读到 owner=0，以 4001 断开；同一条连接同时
    只有一个后台核查。
  - 登录后这一组后台核查都读不到本行（桩），记一条警告，连接不断开。
  - 匿名连接握手、调用、断开，master 上一条命令都没有（提交、`direct_set`、`is_synced`、读）。
  - 登录、调用、断开（含被顶号的那条），master 上一条读都没有：`master_weight: 0` 下是确定的，不用等同步。放在这个
    文件里（假连接 `FakeWsConnection` 在这里），或者把假连接挪进 `tests/fixtures`；`tests/test_master_read_budget.py`
    那边同步加一条。
  - 刚登录、副本还读不到本行（桩）：不判被顶号，调用照常。
  - `test_cancel_during_initialize_still_deletes_connection_row` 改成"登录的提交途中被取消"：提交已执行的，行被删掉、
    断线 System 以 `caller == 0` 跑；没执行的，库里没有行。
  - 匿名连接断言"Connection 行删掉"的用例（收发超限、发送出错等）改成"全程没有行"，否则恒为真；
    `test_setup_failure_closes_with_internal_error` 的说明改掉（初始化失败时已经没有行了），断线 System 照常跑。

适配层（`tests/test_short_connection_limit.py` 的 ServerHarness，SQLite，`PROXIES_COUNT: 1` + `X-Forwarded-For`；第 5 步）：

- 超上限：升级前 429、不带 `Retry-After`、正文和短连接的不同、不扣短连接额度；别的 IP 不受影响。
- 名额释放：处理函数结束（握手超时要 patch `HANDSHAKE_TIMEOUT`；握手前对端断开）后，轮询 `count(ip)` 回到 0。握手前
  就结束的连接不进 `live_connections`，等不到它们拆完，只能看计数。
- `tests/test_aiohttp_adapter.py` 里两个假的 `serve_connection`（`_hetu_app` 里的 `serve`、
  `test_close_code_when_serve_connection_raises` 的 `broken`）要收 `**kwargs`，否则适配层传 `anonymous_slot=` 时
  用 `_hetu_app` 的用例全挂。

端到端（`tests/test_websocket.py`，第 6 步）：

- 登录 → 别处登录顶号：旧连接收到 4001、它的行在它拆连接之后不在了，新行在；都断开之后表是空的。
- 断言 Connection 行数的几个用例：初始化失败那个（`test_websocket_setup_failure_deletes_connection_row`，订阅管理器
  在接收循环之前就构造失败，没法先登录）改成"初始化失败时不碰库"；"没收到 FIN 就断线""握手完立刻断开"两个改成在
  登录之后断开。

其他：

- `tests/test_arch_master_reads.py`：删掉 `endpoint/connection.py` 那一条之后照样通过（第 6 步）。
- `Sandbox.call(caller=…)` 照常（elevate 插行、调用完删掉）；`caller=0` 不落行（第 6 步）。
- 带 address 索引的旧 Connection 表，不带 `--drop-data` 跑 `hetu upgrade` 能过、之后能开服（已有的
  `test_manager_volatile_drop_column_without_force` 覆盖删列，另加一个删索引的；第 7 步）。
- 改坏代码的试验，各自要有用例变红：判定规则改回"读不到也算被顶号"、核查不隔预算（桩在预算之后才同步）、后台核查
  只读一次、不记已确认的顶号、断线 System 前的核查不等预算、删行读不到不重试、被拒之前不重读、行的状态在暂存写入
  之前或提交之后才记、不认"之前某次登录已经提交"、拆连接按 `ctx.caller` 判断告警、登录不释放名额、只在通知模式
  释放、`release()` 减两次、第 2 步 elevate 不写 `last_active`。

## 7. 分步与提交计划

1. 设计稿（本文）。
2. 匿名连接不写心跳；elevate 改 owner 时顺带写 `last_active`（§3.6，现在的行为下也成立）。
3. 顶号核查改到后台、隔一个复制延迟预算再做（各读一次，`kicked()` 这一步仍读 master）；已确认的顶号记下来（拆连接
   开始之后读到的也记），之后的核查、断线 System 直接按被顶号处理；没记下的，断线 System 前的核查隔一个预算再读。
   现在的行为下也成立。
4. `del_connection` 读不到时按副本还没同步到退避重试，最后一次的两种异常都接住（现在 initialize 走完行一定在，也
   成立）。
5. 匿名计数挪进内存：`AnonymousConnectionLimiter`、适配层 429、登录释放名额（总是挂登录钩子）、配置校验与
   `hetu start`；删掉 `new_connection` 里按库计数的那段和 `connection.MAX_ANONYMOUS_CONNECTION_BY_IP` 占位。同一个
   提交里删 / 挪 §6 列的计数用例，改 `mod_runtime` 夹具和 `test_aiohttp_adapter.py` 的两个假 `serve_connection`。
6. Connection 行推迟到登录时插入：initialize 不碰库、ctx 的两个内部字段、elevate 插入（之前某次登录已经提交、被拒
   之前隔预算重读、行的状态）、判被顶号只信正面证据（`is_illegal`、`kicked()`，`kicked()` 改读副本）、后台核查按
   1、5、25 个预算退避、登录后都读不到时告警、拆连接按行的状态告警、去掉 `wait_for_synced`、登录后第一次调用不写
   心跳、删 `new_connection` / `TooManyAnonymousConnections`；master 守门清单删掉 `connection.py` 那一条、预算用例；
   同一个提交里改写 §6 列的依赖匿名行的用例。判定规则必须和推迟插入一起改：现在建连时就有 owner=0 的行，副本落后时
   读到的 owner=0 分不清是没同步到还是被顶号；反过来只推迟插入、不改规则，又会把"副本还没同步到"判成被顶号。后台
   核查的退避也放在这一步：第 3 步时 `kicked()` 还读 master，提前加会多出 master 读。
7. 删 address 索引，加删索引的升级用例。
8. 文档：配置模板、运维（zh / en，含升级说明）、进阶（zh / en）、代码注释（§3.8）。

每步带测试、单独提交后全绿，PR 指向 dev。

## 8. 风险

- **升级要停服**（§3.7）：运维文档、发版说明写明。
- **匿名连接数上限放宽到每 worker 一份**（§3.5）：文档写明，全局限制在网关上做。
- **复制延迟超过预算时**：
  - 发现被顶号更晚。有调用的连接，最晚在下一次调用前发现（脏标记，或通知模式下每
    `CONNECTION_ALIVE_RECHECK_INTERVAL` 秒一次）；没有调用的连接靠登录后、收到通知后的那组后台核查（约 2.5 秒内读
    三次），副本落后超过这个时间就要等到它下一次调用。期间新旧两条连接同时在线，被顶的那条仍以该用户的身份收着推送；
    事务有乐观锁兜着，代码注释里本来就接受两条连接同时跑同一用户的事务。不会误判。
  - 登录可能被误拒（`kick_logged_in=False`、玩家退出又马上重开、副本落后超过预算）：玩家再登录一次就好。
  - 拆连接删行在重试窗口里都读不到：漏一行（登录成功过的记警告），见 §3.4。
  - 刚被顶号又自己断开的连接，断线 System 可能以用户身份跑（§3.3，文档里已有的竞态）。
- **本连接的行被别人删掉**（§3.3 的前提被破坏：按 `last_active` 清理、后台工具删行、服务器开着时跑 `hetu upgrade`）：
  这条连接再也判不出被顶号，同一用户在别处登录时两边一直同时在线，到它断开为止；它拆连接时会告警。文档写明要踢人
  改 owner、别删行。
- **主从切换丢了刚插入的行**：建连时的全局同步去掉之后，登录时刚插入的行可能在切换丢写入时整行丢掉（异步复制下切换
  本来就会丢最近的写入）。这条连接之后判不出被顶号，后果同上一条；登录后的那组后台核查读不到会告警，拆连接时也会。
- **建连不再是全局同步屏障**：以前每条新连接都等过"调用那一刻 master 上的全部写入同步到所有副本"。去掉之后，新连接
  和别的连接一样按副本读：玩家刚断开又马上重开，只读的 System、订阅在副本滞后尖峰时可能看不到上一个会话最后写的
  数据（写事务有乐观锁，不受影响）。副本只落后毫秒级时碰不到。
- **后端故障期间的短连接记账**：以前后端连不上时 initialize 就失败，按服务器故障不扣短连接额度；改后 initialize 不碰
  库，连接能建立起来，到第一次调用（SDK 的 bootstrap 登录）或订阅时才以 1011 断开，按"会话中的 1011 照扣"扣额度。
  故障期间 SDK 每次退避重连都会扣，NAT 后面的出口 IP 可能被扣空；准入只看不扣，故障恢复后最多等补回 1 次的时间
  （默认 20 秒，每个 worker 各算）就都能连上。本稿接受，不为它区分"后端故障引起的 1011"。
- **崩溃留下的行不会被清掉**：被打上 owner=0 后一直留着（同现在），不影响匿名计数，只占空间；以后的定时清理受
  §3.3 的前提约束。
- **Connection 表看不到匿名连接**：后台面板看不到；排查攻击时只能看日志，拒绝时的警告带 IP 和计数。

## 9. 待定

- `created` 用连接建立的时刻（本稿），还是登录时刻（完整性审核建议：仓库里没人读它，能省掉 ctx 上一个字段）。
- 后端故障期间的短连接记账（§8）：本稿接受。

已定：被拒的 429 不带 `Retry-After`，正文和短连接的 429 不同（SDK 不读 `Retry-After`、不单独处理 429，这个选择不
影响客户端）。被顶号的连接隔约一个复制延迟预算才被发现，可以接受（用户定）。

## 10. 第一版的设计审核

2026-11-29 正确性、完整性两路独立审核了第一版（`e138dd47`）。下表的发现都已对照代码核实；正确性那一路的 SQLite
复现脚本（"删 X 再插 X"、两处同时登录）也重跑确认过，脚本在会话的临时目录里，会被清掉。两路都核实为成立的说法：
插入登记"进入"、删除不发；两处同时登录的区间校验；`HSETEX FXX` 和 SQLite 不会把删掉的行写回来；Session 读空又没有
写入时不提交、不校验；删索引改变 schema 版本、`hetu start` 拒启、`hetu upgrade` 按前缀重建；C# SDK 首次 Ready 前
任何失败都进终态；C# 代码生成跳过 ADMIN 组件；要删的名字都不在公开导出里。"处理"一栏按第二版写，第二版改了的标出。

| # | 程度 | 来源 | 发现 | 处理 |
| --- | --- | --- | --- | --- |
| 1 | 高 | 完整性 | 漏列两处会让整个测试文件变红的地方：`test_ws_serve.py` 的 `mod_runtime` 夹具 setattr 占位（删占位就 AttributeError）、`test_aiohttp_adapter.py` 两个假 `serve_connection` 不收关键字参数；§7 没写测试改动落在哪一步 | §6 补上，§7 每步写明连带改的测试 |
| 2 | 中 | 两路 | 登录释放名额挂在 `on_elevated` 上，它只在 Connection 表的后端就是默认后端时才挂；配了不排第一、名叫 "default" 的后端时登录不释放，之后同 IP 一律 429 | 总是挂登录钩子，先释放名额，通知模式下才订通知（§3.5）；补用例 |
| 3 | 中 | 两路 | 标记"开事务之前置真"太早：参数类型错的登录在读的时候就抛了、没提交，拆连接却要读库，匿名客户端能借此制造读；被拒时置回假，上次提交结果不明时会漏行 | 暂存写入之后、提交之前才记"可能已落库"，不退回（§3.4） |
| 4 | 中 | 正确性 | `wait_for_synced` 是全局屏障：去掉后 `kick_logged_in=False` 时正常退出又马上重开，落后副本上的旧行让登录被误拒（只读、不提交、不校验）；只读 System 同理 | 第二版改：被拒之前隔一个预算再读一遍副本（§3.2）；只读 System、订阅写进 §8 |
| 5 | 低 | 两路 | 上次提交已执行但回复丢了、连接没断（DEBUG 下 Endpoint 抛异常不断连接、用户代码吞了异常）时再登录，同一事务删 X 再插 X 抛 ValueError，之后每次都失败 | 先按 id 读本连接的行，分三种情况处理（§3.2；第二版审核第 3 条补全） |
| 6 | 中 | 两路 | §6 有几条会抖或不可行：登录连接的 master 预算（测试用真副本）；适配层"握手超时后释放"（要 patch 超时，握手前结束的连接不进 `live_connections`）；初始化失败的端到端用例没法先登录；匿名连接"行删掉"的断言会变成恒为真 | §6 改写；第二版不读 master，登录连接的预算是确定的 0 |
| 7 | 中 | 完整性 | 文档段落没列全：短连接那条里和匿名上限的对比改后不成立；没有现成的"连接限制那一节"；关服步骤里的"删掉 Connection 行"；仓库没有 CHANGELOG | §3.8 逐段列出；发版说明写在 GitHub Release 和发版 PR 描述里（§3.7） |
| 8 | 低 | 两路 | 配置缺省：不写这个键时是 0（不限），10 只是模板值；`null` 现在按不限，新校验会让它以 2 退出 | 不写、`null` 都按 0，不进 `DEFAULTS`（§3.5） |
| 9 | 低 | 两路 | 计数归零就删，会连上次警告的时刻一起删，反复占满再归零的 IP 每轮都警告 | 警告时刻另存（§3.5） |
| 10 | 低 | 两路 | 被顶号的连接拆连接时，`kicked()` 已经从 master 读到本行不在，删行又要读两次 | 第二版撤销：顶号照旧打标记，被顶号连接的行还在，拆连接照常删 |
| 11 | 低 | 正确性 | 残余竞态"实际碰不到"说得太满：没有订阅、断线 System 不读库时只隔一次副本往返，TCP 重传就够让回读先到 | 第二版改：删行读不到按退避重试，窗口约 1.5 秒（§3.4） |
| 12 | 低 | 正确性 | 后台工具按 `address` 查询、订阅 Connection 会因为索引没了而报错 | 发版说明写明（§3.7） |
| 13 | 低 | 完整性 | ctx 的内部字段会出现在 `Context` 的构造签名里（`docs/api` 由它生成） | `field(init=False, repr=False, compare=False)`（§3.1） |
| 14 | 低 | 完整性 | 占名额和 try 之间有 await 的话，处理函数在那里被取消，名额永远还不回去 | 接口做成上下文管理器，受保护区域从 `ws.prepare()` 之前开始（§3.5） |
| 15 | 低 | 完整性 | 第 4 步可以再拆：在现在的行为下也成立的几项单独提交 | §7 拆开；判定规则必须和推迟插入一起改（§7 第 6 步） |
| 16 | 低 | 完整性 | §4 的"2 次 master 读"有前提（定义了断线 System、副本不滞后） | 第二版不读 master，§4 改写 |
| 17 | 低 | 完整性 | 没列到的注释：`wait_for_synced` 的说明、`_dirty` 初值那条、`elevate` 是公开 API 要中英双语 | §3.8 |
| 18 | 低 | 完整性 | 两种 429 正文一样，运维分不清；SDK 不读 `Retry-After` | 正文不同，不带 `Retry-After`（§3.5、§9） |
| 19 | 存疑 | 正确性 | 回 master 核默认 `backend.master` 的读一定落在主节点；经读写分离的代理时可能被分给副本 | 第二版不再读 master（§11） |

## 11. 第二版：连接记账不读 master

审核之后，旁路提醒：第一版防"刚登录被误判顶号"、拆连接删行、登录被拒之前确认，靠的都是"读 master 一定读到主节点"，
而推荐部署走的是代理，代理可能把读分给副本（§10 第 19 条）；要求代理把读发给主节点又违背读写分离。用户确认推荐部署
就是代理、分不出主从，也要减少 master 读、架构简洁，被顶号的连接发现得晚一点可以接受，定了本版的方向。和第一版的区别：

- 新增一致性规则（§3.0）：只靠提交时的乐观锁和副本读；副本读只信正面证据，没看到的隔复制延迟预算再确认。
- 判被顶号改成"读到本行、owner 不是自己"，读不到算没被顶（§3.3）；`kicked()` 改读副本，master 读守门清单里删掉
  `connection.py` 那一条。
- 顶号照旧打标记，撤回"顶号删旧行"（§3.2）：删了的话"读不到"分不清没同步到还是被顶号。
- 登录后、收到通知的核查在后台按预算退避做；已确认的顶号记下来（§3.3）。
- 删行读不到按退避重试，代替 `only_master` 再读（§3.4）。
- 被拒之前隔一个预算再读一遍副本，代替 `only_master` 确认（§3.2）。
- 顺带修掉现在代理部署下的误判顶号窗口（§1.4）。
- 分步（§7）：判定规则必须和推迟插入一起改，第一版拆出来单独提交的"回 master 核"不再有。

## 12. 第二版的设计审核

2026-11-29 一路独立审核了第二版（`9f697ab5`），没有高严重度问题：在引擎自己的代码路径上，"只信正面证据"成立，找不到
误发 4001 的路径。下表的发现都已对照代码核实，审稿人的 SQLite 实验（重插自己的 id、给已删的行打标记、`retry(5)`
的时序、之前提交过又被打了标记的再登录）也重跑确认过，脚本在会话的临时目录里，会被清掉。

核实为成立的说法：引擎里会改 Connection 行的只有本连接登录时插入、别处登录打标记（只动 owner 等于该用户的行，带
版本校验）、本连接拆连接时删掉、心跳（只写 `last_active`，FXX），owner 等于某个用户的行至多一行；后台核查读回之后看
`closing`，拆连接之后的读只会读不到或读到 owner=0 而被忽略，适配层和 `runtime.stop` 都会取消这些任务，不会泄漏；提交
成功到设 caller 之间没有挂起点；判定规则必须和推迟插入一起改，第 3、4、5 步单独提交在现在的行为下成立；master 负载
只降不升；第一版审核的处理在第二版里仍然成立（第 5 条的描述有误，见下表第 3 条）。

| # | 程度 | 发现 | 处理 |
| --- | --- | --- | --- |
| 1 | 中 | 没有调用的连接可能永远发现不了被顶号：后台核查只在收到通知、登录后各起一次，兜底间隔只在调用前的核查里用；那一次读落到落后超过预算的副本（或经代理落到更旧的副本），之后就不会再查。现在配了 servants 的部署里这次读走 master、结果确定，所以是回退 | 后台核查没看到被顶号的标记就按 1、5、25 个预算退避再读，同一连接只留一个；登录后都读不到本行时告警（§3.3）；§8 改写 |
| 2 | 中 | "读不到算没被顶"要求本连接的行只能由它自己删，稿子没写，还和要引用的清理 todo 冲突：按 `last_active` 清理会删掉没有调用的活连接的行；后台工具、`hetu shell` 能删行；SQLite 上服务器开着时跑 `hetu upgrade` 会清空易失表。现在的规则下删行等于踢人，新规则下删了的连接再也判不出被顶号 | §3.3 写明前提：要让连接下线只能打标记、清理只能删确定没有活连接的行；todo、`websocket.py` 的注释、运维 / 进阶文档、发版说明跟着改；§8 写明后果 |
| 3 | 低 | §3.2"本连接自己的行"描述不对，还漏了一种情形：副本没同步到自己那一行时再插同一个 id 报的是区间变了的 RaceCondition、会退避重试，不是"UniqueViolation 不重试"；之前提交过、之后又被别处打了标记的，再登录每次都报主键冲突 | 行的状态不是"没有"时先按 id 读本连接的行，读到 owner 是自己 / 是 0 / 读不到分别处理（§3.2） |
| 4 | 低 | 判成被顶号时断线 System 之前会把 `ctx.caller` 置 0，拆连接时按"caller 非 0 才算行应该在"会把被顶号的连接归成"不确定"，漏行不告警 | 行的状态改成三档：没有 / 可能已落库 / 登录成功过，告警按"登录成功过"（§3.4） |
| 5 | 低 | 断线 System 之前那次核查直接读副本、不等预算，和 §3.0 的规则不一致；拆连接开始之后读到的被顶号也可以记下 | 没记下被顶号的隔一个预算再读；拆连接之后读到的也记，只是不发 4001（§3.3） |
| 6 | 低 | 第 2 步单独提交时，去掉匿名心跳之后登录那次调用不再顺带写心跳，匿名停留超过 `ENDPOINT_CALL_IDLE_TIMEOUT` 才登录的连接会被 `kick_logged_in=False` 的登录当成闲置踢掉 | 第 2 步让 elevate 改 owner 时顺带写 `last_active`（§3.6、§7） |
| 7 | 低 | §6：第 3 步 `kicked()` 还读 master，桩副本没用；夹具 `master_weight` 是 1，只桩 servant 的话改坏试验只有一半概率变红；改 `UPDATE_FREQUENCY` 调预算会让 SQLite 的通知轮询对不上；端到端读"旧行先被打上 owner=0"这个中间状态读不稳 | §6 的写法约定：桩 `kicked()` 读的那个客户端、用 `master_weight: 0` 或桩 `master_or_servant`、预算走 `connection.py` 的单独函数、中间状态在 Endpoint 层断言 |
| 8 | 低 | §8 漏了主从切换丢掉刚插入的行；§3.8 漏列 `sub.py` 里"它会去 master 核一次"的注释 | §8、§3.8 补上 |

## 13. 实现记录

2026-11-29 按 §7 实现，分支 rebase 到 dev `cf751ecf` 之后提交。§9 两项用户没有另外指定，按本稿的默认做：`created` 记
连接建立的时刻，后端故障期间重连照扣短连接额度。

| 步 | 提交 | 内容 |
| --- | --- | --- |
| 2 | `7ba2d2db` | 匿名连接不写心跳，elevate 改 owner 时顺带写 `last_active` |
| 3 | `24e0c6f5` | 顶号核查改到后台、隔一个预算再读，已确认的顶号记下来（`kicked_seen`），断线 System 前也等预算 |
| 4 | `6616bade` | `del_connection` 读不到时按预算的 1、2、4、8 倍退避重试，最后一次的两种异常都接住 |
| 5 | `df35bff2` | `AnonymousConnectionLimiter`、适配层升级前 429、登录钩子总是挂、配置校验；删按库计数 |
| 6 | `943c8274` | Connection 行推迟到登录时插入、判被顶号只信正面证据、后台核查退避、行的状态三档、去掉 `wait_for_synced` |
| 7 | `781dbc44` | 去掉 `Connection.address` 的索引，加易失组件删索引的迁移用例 |
| 8 | `7564e41e` | 运维 / 进阶文档（zh / en）、配置模板 |

和本稿不一样的地方：

- `TooManyAnonymousConnections` 在第 5 步就删了（它唯一抛出的地方在这一步去掉），`new_connection` 在第 6 步删。
- 代码注释（§3.8 里 `connection.py`、`websocket.py`、`sub.py`、`runtime.py`、`wait_for_synced` 的那几处）跟着第 6 步改，
  不等第 8 步，免得中间的提交注释和代码对不上。
- 没有用 `MONITOR` 复测 §4 的数字，改由用例钉住：匿名连接握手、调用、断开，主从上一条读写库的命令都没有
  （`test_anonymous_connection_touches_no_backend`）；事务读只选副本时，登录、调用、被顶号、拆连接，master 上一条读
  都没有（`test_logged_in_connection_reads_no_master`）。

改坏代码的试验（§6 列的，每条都有用例变红）：判定规则改回"读不到也算被顶号"、后台核查只读一次、被拒之前不重读、
行的状态在读之前就记、告警按 `ctx.caller` 判断、之前提交过又被打了标记时照样插入、`kicked()` 读 master（守门测试也
红）、登录不还名额、只在通知模式还名额、`release()` 减两次。"不认之前某次登录已经提交"一开始测不出来：按 id 读到
本行时后面的改回 owner 会兜住，只有两次读落到不一致的副本（按 id 读不到、按 owner 读到自己）时才出事，补了
`test_login_again_when_replicas_disagree`。

测试：全量 `uv run --with pytest==9.1.1 pytest -n 8 tests/`（全部后端）4013 passed、60 skipped。按 `-n 4` 挑几个文件
一起跑时，`test_backend_sub.py::test_redis_notify_configuration[redis]` 会挂（断言有副本时 master 上没开 keyspace
通知）；在 dev `cf751ecf` 上同样的组合也挂，是原有的用例顺序问题，和本改动无关。

## 14. 实现审核

2026-11-29 正确性、测试与文档两路独立审核了实现（`7ba2d2db..49b32cc1`），都没有高严重度问题。下表的发现都已对照
代码核实，正确性那一路的 SQLite 实验也重跑确认过（脚本在会话的临时目录里，会被清掉）。测试与文档那一路逐个检出
6 个改代码的提交都是绿的，做了 35 种改坏代码的试验，没变红的整理进下表。修复按问题分步提交，每步带用例，修完之后
全量（`uv run --with pytest==9.1.1 pytest -n 8 tests/`，全部后端）4050 passed、60 skipped。

| # | 程度 | 来源 | 发现 | 处理 |
| --- | --- | --- | --- | --- |
| 1 | 中 | 正确性 | 之前那次登录的提交结果不明时重新登录，把本行从 owner=0（或别的用户）改回自己。副本上没同步到这次改写的旧版本成了"owner 不是自己"，误发 4001，还记成了已确认的顶号 | 改写时记下被覆盖的 `_version`（`ctx.stale_row_versions_`），判被顶号时读到这些版本当作没看到（`31a4e90c`） |
| 2 | 低 | 正确性 | 两次读落到同步进度不同的副本时（按 id 读到被打了标记的本行，按 owner 读的索引还是旧的），"已登录的旧连接就是自己"直接返回成功：对方没被顶，本连接反被判成被顶号 | owner 对不上就重读（`e64f659c`） |
| 3 | 低 | 正确性 | 同一个分支不刷新 `last_active`，隔久了才重新登录的连接会被 `kick_logged_in=False` 的登录当成闲置踢掉 | 照常改回自己、刷新 `last_active`，提交时按版本校验（`e64f659c`） |
| 4 | 低 | 正确性 | 后台顶号核查有一次读抛异常，整组就放弃了 | 异常挪进循环，记警告后接着等下一档（`34ac8eb5`） |
| 5 | 低 | 正确性 | 拆连接开始之后再来的顶号通知会起一个没人取消的核查，多读一次库 | `start_recheck` 在 `closing` 之后直接返回（`34ac8eb5`） |
| 6 | 中 | 测试与文档 | 顶号通知起的核查没有用例测得到：现有用例都是登录后马上在别处登录，登录后那组核查总比通知先发现 | 等登录后那组读完再在别处登录（`23ce40ec`） |
| 7 | 中 | 测试与文档 | 运维文档说"改 owner 不发通知，下一次调用前断开"不对：调用前只在有脏标记、或距上次核查满兜底间隔时才读，一直不调用的连接永远不会断开 | 改写运维文档和配置模板里兜底间隔的说明（`66f5cdbd`） |
| 8 | 中 | 测试与文档 | §6 列了但没钉住：每连接只留一个后台核查、删行最后一次提交冲突包成的 RuntimeError、429 的正文、握手前断开和握手超时之后还名额、`Sandbox.call` 插行删行 | 都补了用例（`23ce40ec`、`9bb70974`、`d4f747db`、`df099a0b`）。登录连接不读 master 的预算用例放在 `tests/test_endpoint_connection.py`（executor 层），没放进 `test_master_read_budget.py` |
| 9 | 低 | 测试与文档 | 匿名连接用例里结束时等行数回到原样的断言恒为真；发完登录就断开的端到端用例走到哪条路是随机的 | 删掉恒真的断言；后者标明只是冒烟（`746ad729`） |
| 10 | 低 | 测试与文档 | 名不副实的断言：第 6 步之后 `direct_set` 对还没有的行是空操作，"匿名停留很久"没模拟出来；`pytest.approx` 默认容差对时间戳约 ±1800 秒 | 改成把连接建立的时刻拨早；用绝对误差（`9bb70974`） |
| 11 | 低 | 测试与文档 | ruff format 把一处 `type: ignore[arg-type]` 挪离了它要压的那一行，basedpyright 多报一条 | 挪正（`746ad729`） |
| 12 | 低 | 测试与文档 | 文档漏了"一个 worker 上的所有实例合计""null 也不限"；`elevate` 的英文说明少了"隔约一个复制延迟预算" | 补上（`66f5cdbd`） |
| 13 | 低 | 测试与文档 | 没钉住的小项：读到本行之后不告警、拆连接时取消后台核查、ctx 字段 `init=False`、第一次登录不按 id 读本行、重新登录时刷新 `last_active`；删行退避在没有复制延迟的后端上测不出 | 前五项补了用例（`23ce40ec`、`34ac8eb5`、`9bb70974`、`e64f659c`）；删行退避不另测 |
| 14 | 存疑 | 测试与文档 | 端到端的顶号用例固定睡 0.5 秒后断言已断开：发现顶号要隔约一个预算，副本落后时第二次读要到约 0.6 秒 | 改成等连接关掉（`23ce40ec`） |
