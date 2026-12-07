# 服务器戳用户的连接（`hetu.poke` / `on_poke`）— 设计稿

- 日期：2026-12-08
- 状态：已实现（分支 `feat/connection-poke`，实施记录见 §9）
- 基线：dev `d3d716ee`
- 影响范围：`hetu/endpoint/poke.py`（新：`UserPoke` 组件、`poke`）、`hetu/endpoint/__init__.py` 与 `hetu/__init__.py`（导出）、
  `hetu/data/backend/session.py`（一个只读属性）、`hetu/server/poke.py`（新：每连接的 on_poke 执行器）、`hetu/server/websocket.py`
  （接线）、文档 `docs/{zh,en}/advanced.md`、`hetu/skills/building-on-hetu/SKILL.md`、`hetu/llms.txt`、测试。
- **不改**：线协议与两个客户端 SDK（不给客户端发任何帧）；commit 脚本（不加 PUBLISH）；`Connection` 表与连接记账；
  `EndpointExecutor` 与接收循环（RPC 路径上不加锁）。

## 1. 背景

RLS 订阅每次推送都现读连接的 `ctx.user_data` 判可见性（订阅对象里存的就是连接的 ctx，`hetu/data/sub.py:89`、`:265`），但
`user_data` 只能在这条连接自己的调用里改。别人改了他的身份（被踢出军团、被开除势力），他连接里的还是旧值；客户端不主动刷新
（比如改版客户端），就能一直收到旧组之后写入的行，直到重连。

ssw 大厅军团的用法：退出 / 被踢 / 解散时戳被移出的人，`on_poke` 里重读 `PlayerPublicInfo.legion_id` 写回 `user_data`，他就收不到
原军团的频道消息、成员变化和匹配目标了。对局里被开除势力的人同理。

## 2. 目标与非目标

目标（验收）：

1. System / Endpoint 里 `await hetu.poke(ctx, *user_ids)`，在事务外调用（先 `await ctx.session_commit()`）。
2. 之后这些用户在本实例当前在线的每条连接（不管在哪个 worker），各自以自己的身份（caller、user_data、group 都是那条连接的）调一次
   应用定义的 System `on_poke(ctx)`，和引擎调 `on_disconnect` 一样。应用没定义 `on_poke` 就什么都不做。
3. 一直不调用的空闲连接也要收到，延迟和订阅推送同一量级（1 秒内）。
4. 用户不在线：什么都不发生，不报错。
5. 不给客户端发任何帧，不占 `SERVER_SEND_LIMITS`。
6. `on_poke` 抛错只记日志、不断连接。同一连接被连着戳几次可以合并，保证最后一次戳之后至少跑一次。
7. `on_poke` 改了 `user_data` 之后，这条连接之后推送的行按新值判 RLS（推送时现读，本来就是）。

非目标：

- **不带参数**：`poke` 只有用户 id，`on_poke(ctx)` 没有别的参数。通知本身不带内容（keyspace 通知没有内容，往 PUBLISH 里塞内容
  `tests/test_arch_publish.py` 不许），要传参只能写进库里；几次戳合并之后参数算哪一次的也说不清。`on_poke` 按库里的现状刷新即可。
- **不撤回已经推过的行**：可见性变了之后不再写入的旧行，客户端手里那份留着。也不做"把这条连接的 RLS 订阅重判一遍、看不见的
  推删除"：行订阅、索引订阅可以用定向补读（`SubscriptionHub.reread_for`）做，整表订阅要么全表重读、要么把还看得见的行重推一遍，
  复杂度和流量都不划算。以后需要再加。
- **不做到与数据同一次提交**：要和数据原子，`UserPoke` 就得写进 System 的 `components`，所有会戳人的 System 按组件交集并成一个
  大簇（`hetu/system/definer.py:175`），cluster 模式下全压在一个 slot 上；而 cluster 模式的 Lua 不能跨 slot，不并簇就没有同一次
  提交的写法。所以戳是提交之后的另一次小写入：提交和戳之间进程崩溃会丢这次戳。
- **不做"事务里登记、提交后自动发"**：保证级别和"提前 `session_commit` 再戳"完全一样，只是写法省一行，不值得为它在 Session 上
  加提交后回调。在事务里调用直接抛错，开发期就能发现。

## 3. 设计

### 3.1 API

```python
async def poke(ctx: Context, *user_ids: int) -> None
```

- 导出为 `hetu.poke`（同 `hetu.elevate`），定义在 `hetu/endpoint/poke.py`。
- **在事务里调用抛 `RuntimeError`**（提示先 `await ctx.session_commit()`）。判断看 ctx 当前的事务开没开着（`ctx.repo` 里 repo 的
  session 还在 `async with` 里、没提交没放弃），不能只看 `ctx.repo` 非空：System 返回之后 `ctx.repo` 不会被清掉，Endpoint 里调完
  System 再戳会被误判。为此给 `Session` 加一个只读属性（是否已进入、还没提交 / 放弃），值就是现在断言用的 `_entered`。
  所以事务回滚、冲突重试、System 抛错时执行流都走不到 `poke`，自然不戳。
- 应用没定义 `on_poke`（`SystemCaller.call_check` 找不到）时什么都不做，直接返回：不写库。
- 用户 id 转 `int`、去重，0（未登录）跳过；全被跳过时不写库。负数照常（用户 id 由应用定，引擎不限制正负）。
- 写入：在 `UserPoke` 表上开一个小事务，每个用户 `upsert(id=uid)` 把计数加一，几个用户同一次提交。冲突按 `Session.retry` 重试；
  **一直冲突（重试用尽、或者循环体里冒出 `RaceCondition`）时放弃这次戳、记一条警告，不往外抛**：调用方的数据已经提交，不能因此
  让它失败；更不能漏出 `RaceCondition`，`SystemCaller` 会把它当成这个 System 的提交冲突，把已经提交了的 System 整个重跑一遍。
  （审查后改：原来是转成 `RuntimeError` 抛出，见 §10）
- 用户不在线时照样写这一行，只是没人订：无事发生（不先查在不在线：多一次读，还和登录有竞态）。
- 服务器之外跑 System 的进程（`hetu call` / `hetu shell` / `LocalApp`）也能戳：只要有 `ctx.systems`（`tbl_mgr`）。它们自己没有
  连接，不会被戳。

### 3.2 信号：`UserPoke` 行 + 行 key 的 keyspace 通知

```python
@define_component(namespace="core", volatile=True, permission=Permission.ADMIN)
class UserPoke(BaseComponent):
    count: np.int64 = property_field(0)  # 每戳一次加一，内容没人读，写入本身就是信号
```

- 行 id 就是用户 id。连接登录后订这一行的行频道（`row_channel`，即行 key 的 keyspace 通知）：副本应用写入时自己产生，master 上
  只多一次小提交，**不用 PUBLISH**，commit 脚本不动。这一行只有 `poke` 写，连接的心跳碰不到它。
- 不照搬顶号用的 `Connection.owner` 值频道：值频道只在有行"进入"时由 commit 脚本 PUBLISH，戳人就得往 `Connection` 插一行
  owner=uid 的假连接（`elevate` 会把它当成在线连接），用完还得再开事务删掉；PUBLISH 要 master 和每个副本各执行一遍；顶号和戳还会
  挤进同一个回调。
- 不用 `direct_set` 代替事务：它只改已存在的行，建行的事务省不掉；它的契约是"不保证通知"（SQLite 后端不发，PR #164 定的）。
- ADMIN 权限：客户端订不到；`hetu build` 不为它生成客户端代码（跳过 ADMIN 组件）。
- 易失：`hetu upgrade` 时清空。每个被戳过的用户留一行（几个字段），直到下次 upgrade；戳得很少，不另做清理。
- 每个实例一张（`INSTANCES` 里各实例各戳各的）。

### 3.3 接收：每条连接的 on_poke 执行器

接线在 `hetu/server/websocket.py`，和顶号通知同一处；执行器是 `hetu/server/poke.py` 的一个小类，可以单测。

- **登录后订阅**：`EndpointExecutor.on_elevated` 钩子里（登录的那次调用返回前），应用定义了 `on_poke`、且 `UserPoke` 表在默认
  后端上时，`broker.watch_channel(row_channel(UserPoke 表, uid), 执行器.poked)`。没定义 `on_poke` 的应用不订，每条连接不多占一个
  pubsub 频道。
- **登录后补跑一次**：订上之后立刻当作收到一次戳。订阅生效之前（login System 读完数据到订上之间）来的戳收不到通知，补跑这一次
  就兜住了。所以 `on_poke` 也会在每次登录之后跑一次（约一个复制延迟预算之后），应用要把它写成幂等的"按库里现状刷新"。
- **回调只记时刻**：`poked()` 在通知接收器的监听协程里同步调用，只记下"最近一次戳到达的时刻"，没有在跑的任务就起一个（登记进
  `runtime.tasks`，关服时一起取消）。
- **等一个复制延迟预算再跑**：任务等到"最近一次通知 + `replication_budget()`"（默认 0.1 秒）才跑 `on_poke`。`on_poke` 读的是副本，
  只读不写的 System 不经过版本校验，要等副本同步到戳之前提交的数据；道理同订阅的尾随重读，也一样是尽力而为（复制延迟超过预算时
  仍可能读到旧值）。跑之前清掉标记；跑的期间又来的戳会让它跑完之后再等、再跑一次。所以连着几次戳合并成一两次，最后一次戳之后
  至少跑一次。
- **不跑的情况**：已经开始拆连接；已确认被顶号（`kicked_seen`）；连接没登录（`caller == 0`）。被顶号但服务器还没发现的旧连接仍会
  跑（同它这期间的 RPC）。
- **拆连接**：先关掉执行器（之后来的通知不再起任务），把它的任务和收发协程一起取消、等结束，再跑 `on_disconnect`：两者不交错，
  `on_poke` 不会在 `on_disconnect` 之后又以用户身份写库。

### 3.4 执行 `on_poke`：独立的 ctx（同未来调用）

`SystemCaller._call_attempts` 每次调用都会改写 ctx 的 `repo` / `depend` / `race_count`（`hetu/system/caller.py:148`、`:196`），
连接自己的 ctx 在跑 RPC，后台的 `on_poke` 不能拿它跑。照未来调用的做法（每个 worker 一个专用 ctx，`hetu/system/future.py:632`）：

- 每次跑新建一个 `SystemContext` 和 `SystemCaller`：caller、connection_id、address、group、request 照抄连接的，**`user_data` 传
  连接 ctx 的同一个 dict 对象**，`timestamp` 是开跑时刻。repo / depend / race_count 都是它自己的，和在途 RPC 互不覆盖；RPC 路径上
  不加锁，`on_poke` 跑得慢也不卡客户端的调用。
- RLS 判定读的是连接 ctx 的 `user_data`：`on_poke` 就地改这个 dict（`ctx.user_data["legion_id"] = x`）立即生效。跑完如果它把
  `ctx.user_data` 整个换掉了、或者改了 `ctx.group`（RLS 也可能按 Context 的属性判），就写回连接的 ctx（只在 `on_poke` 改了的时候
  写，不动它没碰的）。文档要求 `user_data` 一律就地改：`on_poke` 和 RPC 谁整个换掉它，另一边对旧 dict 的修改都会丢（§10）。
- 返回值丢弃，不发任何帧。抛出的 `Exception` 只记日志（同 `on_disconnect` 的格式），连接不断。
- 同一连接的 `on_poke` 只由这一个任务串行地跑，相当于每条连接一个迷你的未来调用循环。

### 3.5 和 RPC 交错

`on_poke` 和这条连接的 RPC 可能交错改 `user_data`（比如 `on_poke` 读到旧的军团号，写回时覆盖了刚加入新军团的那次调用写的值）。
加锁也挡不住这类问题：锁只保证不同时跑，排在 RPC 后面的 `on_poke` 照样可能读到还没同步到那次 RPC 提交的副本，把旧值写回去。
最终正确靠用法，写进文档：**凡是改变归属的地方都戳一下当事人，包括他自己加入军团的那次调用**；最后一次戳之后 `on_poke` 至少再跑
一次、而且是等过复制延迟预算才跑，结果就是对的。

### 3.6 簇

新 core 组件自成一个簇。每个 namespace 的簇按"核心组件类名"排序编号、簇 id 写在 key 里（`hetu/system/definer.py:278`），名字排在
`UserPoke` 后面的簇 id 都会加一：已有的库起服报 `cluster_mismatch`，要停服 `hetu upgrade` 迁簇。用户定：目前没有已部署的服务器，
不做规避（不钉进 `Connection` 的簇）；本地开发库升级 HeTu 后跑一次 `hetu upgrade`。

### 3.7 开销

- 定义了 `on_poke` 的应用：每条已登录连接多订一个 pubsub 频道；每次登录多跑一次 `on_poke`。
- 每次 `poke`：每个用户一次副本读（upsert），加一次小提交（不管几个用户）；master 上没有 PUBLISH。
- 被戳的连接：一条通知、一次 `on_poke`。

## 4. 边界

- **同一用户多条连接**（顶号的过渡期）：每条都订了这一行，都跑；被确认顶号的那条不跑。
- **Sandbox**：`Sandbox.call` 每次都是新连接、调用完即断，收不到戳；应用单测 `on_poke` 用 `call_system("on_poke", caller=..., user_data=...)`。
- **多 namespace**：按名字找主 namespace 的 `on_poke`，同 `on_disconnect`。
- **`on_poke` 的 permission**：文档要求 `permission=None`（同 `on_disconnect`），否则会生成客户端可调用的同名 Endpoint。引擎调用时
  不看权限。

## 5. 文档

- `docs/zh/advanced.md`、`docs/en/advanced.md`：生命周期钩子一节加 `on_poke`（用法、补跑、合并与延迟、独立 ctx 与就地改
  `user_data`、事务外调用、"改归属处都戳当事人"、不撤回旧行）；开头的列表与"每连接状态"一节各加一句指过去。中英同一个提交。
- `hetu/skills/building-on-hetu/SKILL.md`、`hetu/llms.txt`：提到 `on_disconnect` 的地方带上 `on_poke` / `hetu.poke`。
- `docs/api` 不提交（发版时生成）。

## 6. 测试计划

单元（`tests/test_poke.py`，按后端参数化）：

- `poke` 写行：两个用户各加一；重复的 id 只算一次；0 跳过；全跳过时不写。
- 在事务里调用抛 `RuntimeError`、不写；`session_commit` 之后调用正常写；Endpoint 里调完 System 再戳不误判。
- 应用没定义 `on_poke` 时不写。
- 写信号行一直冲突时不抛、记警告、不写（审查后改，原来断言抛 `RuntimeError`）。
- 未来调用里戳（§10 第 1 条）。
- 执行器：一串戳合并成一次、在最后一次之后一个预算才跑；跑的期间来的戳再跑一次；关掉之后不再起任务；`on_poke` 抛错不影响下一次。

端到端（`tests/test_poke_ws.py` + 专用的 `tests/app_poke.py`，起服 harness，redis 与 sqlite 各一遍；独立实例名，不和别的模块撞簇）：

- 空闲连接：A 登录后不再调用；另一个线程、另一个事件循环、另一套后端连接（相当于另一个 worker，同 `test_headless_ws`）里的 System
  提交后戳 A → A 的 `on_poke` 很快以 A 的 ctx（caller、connection_id、登录时写的 user_data）跑了一次；全程 A 收不到多余的帧。
- 事务里戳（回滚）→ 不跑；戳不在线的用户 → 无事发生、不报错。
- `on_poke` 抛错 → A 不断线，之后的调用照常。
- RLS：A 按 user_data 里的军团号判可见；被移出军团并被戳之后，原军团新写的行不再推给 A。
- 和 RPC 交错：`on_poke` 跑到一半（在事务里等着）时 A 发 RPC，两边都成功、各用各的 repo。
- 登录后补跑一次。
- 拆连接：`on_poke` 还在跑时断开，`on_disconnect` 照常跑，`on_poke` 不会在它之后写库。

## 7. 分步与提交计划

1. 设计稿（本文）。
2. `Session` 只读属性 + `UserPoke` / `poke` + 导出 + 单元测试。
3. `hetu/server/poke.py` 执行器 + 单元测试。
4. `websocket.py` 接线（订阅、补跑、独立 ctx 执行与写回、不跑的情况、拆连接）+ 端到端测试。
5. 文档。

每步跑相关测试、ruff（只对改过的文件）；最后跑一次全量（`uv run --with pytest==9.1.1 pytest -n 8 tests/`）。

## 8. 风险

- 新增 core 组件导致簇 id 错位：已有的库起服报 `cluster_mismatch`，跑一次 `hetu upgrade`（§3.6）。测试里各模块用自己的实例名建表，
  不受影响；断言簇 id、表数量的既有测试要跟着改。
- `on_poke` 写库：登录补跑、被顶号未发现的旧连接也会跑，文档要求它只做"按现状刷新"，写库要自己保证幂等。
- 复制延迟超过预算时 `on_poke` 可能读到旧值，与订阅推送同一保证级别；下一次戳会纠正。

## 9. 实施记录（2026-12-08）

按 §7 分步提交：`470347b8`（`Session.active` + `UserPoke` / `poke` + 单元测试）、`c75a1e0e`（`hetu/server/poke.py` 执行器与
`call_poke_system`）、`4358ef51`（`websocket.py` 接线 + 端到端测试）、`de2ff794`（文档）。

- 实现与设计稿一致。`on_poke_defined()` 放在 `hetu/server/poke.py`；`hetu.endpoint` 包上的 `poke` 是导出的函数，遮住了同名
  模块（同 `guard`），测试里用 `importlib.import_module("hetu.endpoint.poke")` 拿模块。
- 测试：`tests/test_poke.py`（单元，四个后端）、`tests/test_poke_ws.py`（端到端，redis / sqlite）、`tests/app_poke.py`（专用应用）。
  全量 `uv run --with pytest==9.1.1 pytest -n 8 tests/`：4167 passed、60 skipped。
- 反向验证：去掉 `websocket.py` 的接线，端到端 5 条失败（戳不在线用户、断开时取消两条本来就不依赖接线）；`call_poke_system`
  改成拿连接自己的 ctx 跑，"on_poke 在事务里等着时 RPC 照常执行"和"以连接的身份跑"两条失败，报 `KeyError`：RPC 把 on_poke
  的 `ctx.repo` 换掉了。

## 10. 审查（2026-12-08，PR #260，一路独立审查）

用户定的处理原则：保持低复杂度；戳是一致性要求不高的小功能，副本没在预算内同步到之类导致这次戳没生效可以接受，文档写明
"尽力而为、有小概率丢失"。

| # | 发现 | 处理 |
|---|---|---|
| 1 | 高：未来调用的 ctx 一直是 `systems=None`（别处建 ctx 都补上了，on_start 也按实例设了，只有未来调用漏了），未来调用里 `hetu.poke` 一定抛 `AttributeError`，数据已提交、戳却丢了 | 修：`exec_future_call` 每次执行前按实例设 `ctx.systems`（`9dde7e7f`）；顺带让未来调用里能用 `ctx.systems.call`，文档写明嵌套的调用不受未来调用约 2 秒的重试预算限制 |
| 2 | 中：`on_poke` 把 `user_data` 整个换掉后写回，覆盖这期间 RPC 对旧 dict 别的键的修改 | 只改文档：`user_data` 一律就地改 |
| 3 | 低：反过来，RPC 整个换掉 `user_data` 时 `on_poke` 就地改的内容丢失 | 同上 |
| 4 | 低：System 里嵌套 `ctx.systems.call` 之后（它会换掉外层的 `ctx.repo`），"是否在事务里"判错，外层还没提交就戳了 | 不改：嵌套调用换掉外层 repo 是既有问题，那样的写法本来就用不了外层的 repo；后果最多是早戳一次，`on_poke` 是幂等刷新 |
| 5 | 低：写信号行冲突重试用尽（约 1.5 秒）时抛错，调用方数据已提交却被 1011 断开 | 改成放弃、记警告，算"小概率丢失"的一种（`8a6eae7f`） |
| 6 | 测试：两条用例靠 `sleep(0.4)` 假定 on_poke 已在事务里等着，机器慢时会空过；没有未来调用里戳的用例 | on_poke 在 user_data 里打标记，测试等到标记再继续（`7398446f`，去掉接线时这两条失败而不是空过）；未来调用的用例随第 1 条补上。valkey / redis_cluster 的端到端（审查时手动跑过通过）、同一用户两条连接、已顶号不跑：不加 |

文档另外写明戳是尽力而为、有小概率丢失：副本落后超过预算时 `on_poke` 读到旧值；提交之后、戳之前进程崩溃；写信号行一直冲突。

