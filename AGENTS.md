# Repository Guidelines

## Project Overview

HeTu (河图) 是一个高性能、多进程分布式的 game server engine，基于 ECS
(Entity-Component-System) architecture，并使用 Redis 作为 backend。它通过 WebSocket 暴露类似
database 的接口，client 可订阅数据变更并通过 RPC 调用 server-side logic。

```bash
uv sync --group dev          # 安装依赖
uv run ruff check .          # 代码检查（Lint）
uv run ruff format .         # 代码格式化
uv run basedpyright          # 类型检查
uv run pytest tests/         # 运行全部测试
uv run pytest tests/test_backend_basic.py  # 运行单个测试文件
uv run pytest tests/test_backend_basic.py::test_name  # 运行单个测试
uv run pytest --cov-config=.coveragerc --cov=hetu tests/  # 覆盖率
uv run pytest -n 8 tests/     # 多进程并行测试（pytest-xdist）
uv run scripts/gen_api_docs.py # 重新生成 docs/api：只在发版前跑，功能 PR 不提交，见下
```

需要 Python 3.14。测试依赖 Docker（用于启动 Redis/Valkey 容器；SQLite 后端无需 Docker）。
`HETU_TEST_BACKENDS` 接受逗号分隔的子集，取值范围：`redis`、`valkey`、`redis_cluster`、`sqlite`。
未设置时跑全部后端；一般TDD时只需跑`redis`（或免 Docker 的 `sqlite`）。CI 只在 PR 上跑（全部
后端 + 上传覆盖率），直接 `push` 到任何分支都不跑，推送前请在本地跑过测试。

`docs/api/` 由 `scripts/gen_api_docs.py` 从 docstring 生成，条目带源码行号。功能 PR **不提交**
docs/api 的改动：行号一变，改了同一个源文件的 PR 就会互相冲突。PR 上的 CI 只确认生成脚本能跑通；
发版时先在 dev 上跑一次脚本、单独提交，再开 dev → main 的 PR，CI 只在指向 main 的 PR 上比对
docs/api 是否过期。它的读者（文档站、`hetu/llms.txt`）只读 main。

`hetu/i18n/*/LC_MESSAGES/messages.po` 不用手动同步：dev → main 的发版 PR 打开（及之后每次往
dev 推）时，CI 的 `i18n` job 跑 `autolang sync` + `autolang translate`，译文有变化才提交回 dev，
随该 PR 当版生效，**合并前等 CI 跑完**。译文提交带 `[skip ci]`、自己不触发 CI：`i18n` job 提交后
单独跑 `tests/test_i18n_catalogs.py`（检查译文的 `%` / `{}` 占位符与原文一致），这一轮的结果由
`i18n-status` 挂到译文提交上。`.mo` 不进 git，由 `setup.py` 在打 wheel / 镜像时编译进包；
editable 安装不编（测试按 zh_CN 断言中文原文）。

测试容器按 pytest 进程隔离（`tests/fixtures/docker_infra.py`）：每个进程（含 xdist 的每个
worker）用带会话 ID 的容器名、docker 随机分配的端口启动自己的一套容器，所以多个 worktree /
终端可以同时跑测试。`-n` 并行时默认按（测试文件, 后端）分组调度，每个 worker 只启动自己用到
的后端；worker 多、机器忙时少数时序敏感的测试（订阅推送、sleep 精度）偶尔会抖，用 `--lf` 重跑
确认。被强杀的测试进程留下的容器会在下次跑测试时自动回收（只回收属主进程已退出的）；手动
清理：`docker rm -f $(docker ps -aq --filter label=hetu.test)`。

## Architecture

### Core ECS Pattern

三个核心抽象对应 ECS，通过 decorators 定义：

- **Component** (`@define_component`)：数据 schema 由 NumPy structured arrays 支撑（类似 C
  struct 的 row）。定义在用户 app 代码中，存储在 Redis。每个 component 都是一张 table，通过
  `property_field()` 定义带类型的 columns。 支持字段 `unique`/`index`；`groupby` 建复合索引
  （按分组列分组、组内按本字段排序，查询要给出全部分组列，设计见
  `docs/superpowers/specs/2026-11-08-composite-index-design.md`）。权限级别：
  `EVERYBODY`、`USER`、`OWNER`/`RLS`、
  `ADMIN`（`OWNER` = 行级私有：自动只让 client 订阅到 `owner==ctx.caller` 的行， 等价
  `rls_compare=("eq", "owner", "caller")`，组件需有 `owner` 字段；服务端代码不受限）。

- **System** (`@define_system`)：在 transaction 中操作 Components 的 server-side logic
  function。System 声明其引用的 Components；engine 会将引用 Component 重叠的 Systems
  归为“co-location clusters”（`SystemClusters`），用于 transaction isolation。遇到
  `RaceCondition` 时 transaction 会自动重试。

- **Endpoint** (`@define_endpoint`)：更底层的连接处理器。System 本质上是 Endpoint
  的特化形式，并带有 transaction 支持。

### Data Flow

```
Client (Unity/JS/C#/Python) ─WebSocket─► aiohttp Worker ──► EndpointExecutor
                                                                │
                                                 ┌──────────────┤
                                                 ▼              ▼
                                           SystemCaller    SubscriptionBroker（每连接）
                                                 │              │
                                                 │         SubscriptionHub（每 worker）
                                                 │              │
                                           Session/Repo    MQClient (pub/sub)
                                                 │              │
                                                 ▼              ▼
                                               Redis ◄──────────┘
```

1. Client 通过 WebSocket 连接到 `/hetu/<instance_name>`，并经过 message pipeline （jsonb →
   zlib → crypto）。
2. RPC 调用（`callSystem`）经由 `EndpointExecutor` → `SystemCaller` 路由（常见的由 C++ 内核直接调 Endpoint，不经过
   `EndpointExecutor`，见下），后者会 打开
   `Session`（transaction）、为每个 Component 创建 `SessionRepository`、执行 System function
   并 commit。
3. 数据订阅（`select`/`query`）会创建 `RowSubscription`/`IndexSubscription`/`TableSubscription`
   对象，在 worker 级的 `SubscriptionHub` 里处理：每个 worker × backend 一个 MQ 队列和一个处理
   循环，收到变更通知后重读、比对，tick 末尾把更新交给各连接的 `SubscriptionBroker`（每连接的
   门面：权限、sub_id、订阅数、待发区），再推送给 client。设计见
   `docs/superpowers/specs/2026-09-28-worker-subscriptions-design.md`。

### Backend Layer (`hetu/data/backend/`)

- `Backend`：管理 master + servant（read replica）连接，使用 weighted random selection。
- `BackendClient` / `BackendClientFactory`：抽象 DB client。生产用 Redis（`backend/redis/`，
  含 cluster 支持）；`backend/sqlite/` 是只给开发用的 SQLite 后端，在 SQLite 上模拟 Redis 的
  数据模型（行表 / lex zset / commit_v2.lua 的 Python 版 / keyspace 通知），行为与 Redis 一致、
  不考虑性能。两者共用 `redis_model.py` 里的纯逻辑（key 布局、索引编码）；
- `Session`：transaction manager，使用 optimistic concurrency。读过、写过的都记在事务缓存
  （`session.idmap`，C++ 的 `core.SessionCore`）里，提交时据此检测冲突并抛出 `RaceCondition`。
- `SessionRepository`：Session 内按 Component 进行 CRUD（`get`、`range`、
  `upsert`、`insert`、`delete`、`update_rows`）。
- `Table` / `TableReference`：Component 到 backend 的映射，由
  `ComponentTableManager` 管理。
- `MQClient`：本地 message queue（合批、尾随重读），用于 subscription notification。每个
  worker 级订阅器（`SubscriptionHub`）一个；连接做服务端内部关注（`watch_channel`，如顶号
  检测）时另有自己的一个。后端每个 worker 对每个 servant 只有一个共享的通知接收器
  （Redis `PubSubHub` 一条 pubsub 连接 / SQLite `SQLiteNotifyHub` 一个通知表轮询任务）
  按频道分发到各 MQClient 的队列。一个 MQClient 挂在所有 servant 的通知接收器上
  （`HubMQClient`）：频道按哈希分到各 servant 订阅，某个 servant 断线时换到别的上重订、补读。

### C++ 内核（`native/src/`，编译成 `hetu._native`）

事务的读写都在这里，没有 Python 版：`SessionRepository` 的方法就是 C++ 的（`repo.py` 只有文档、少见写法的参数
换算和报错文案），改事务语义改 `native/src`。连接的收发也在这里：WebSocket 的帧、三层管道、心跳、关闭，和常见的 RPC。经
`hetu.native.core` 使用，接口见 `hetu/_native.pyi`，设计见 `docs/superpowers/specs/2026-12-25-native-core-design.md`、
`2026-12-26-native-net-design.md`。

- `session.*`：事务缓存，写了每样东西为什么要记；`session_object.cpp` 是给 Python 的方法。
- `repo.cpp`：`ctx.repo` 的 get / range / count / insert / update / upsert / delete。
- `commit.cpp`：组装提交脚本的输入，格式见 `backend/redis/commit_v2.lua`。
- `net.*`、`resp.*`、`aio.*`：Redis 连接池、协议、可 await 的对象。连不了的（SQLite、`raw_clustering`、
  `rediss://`……）由 `repo.cpp` 去 await 客户端的 `zrange_bylex_` / `hgetall_many_` / `zlexcount_`。
- `schema.*`、`codec.cpp`、`records.cpp`、`query.*`：组件定义、行的编解码、行对象、查询条件。
- `ws_frame.*`、`ws.cpp`：WebSocket 拆帧封帧（纯 C++，直接吃外网的字节）；一条连接 `core.WsConn`，约定见
  `hetu/server/conn.py`。字节仍走 aiohttp 的 transport。
- `pipeline.*`：握完手之后一条连接的编解码 `core.Codec`，把各层底下的库函数串起来，每层给它什么见
  `MessageProcessLayer.native_step_`；自定义的层调它自己的 `encode` / `decode`。
- `rpc.*`：RPC 直通。没有守卫、`EVERYBODY` / `USER` 权限、参数个数对、这时不用查顶号的调用，在内核里做完、回复；拿不准的
  原样交给 `receiver.py`，拒绝、报错、断开的规则只在 Python 里。改了 `rpc()`、`EndpointExecutor.execute`、
  `ConnectionAliveChecker` 的规则，看一遍 `RpcContext::accept` 那几条还对不对。

改了 `.cpp` 之后 `uv run` 会自动重新编译（要有 C++20 编译器）。提交前用 `bash scripts/native_asan.sh` 带内存检查跑
一遍（要 Docker），CI 也跑它。

改事务的语义，先改朴素模型 `tests/fixtures/txn_model.py`，再让内核跟上，`tests/test_native_repo.py` 拿随机事务比对两边
（`HETU_FUZZ_SEEDS=0:3000` 多跑些种子）。有意改了发给 Redis 的命令、提交的内容、报错的文案，用 `HETU_RECORD=1` 重录
`tests/data`，再看 git diff 该不该变，见 `tests/fixtures/recorded.py`。

### Server Layer (`hetu/server/`)

- 基于 aiohttp（原来是 Sanic，迁移的设计见
  `docs/superpowers/specs/2026-11-14-aiohttp-migration-design.md`）。每个 worker process 独立运行。
- `runtime.py`：与框架无关的 `WorkerRuntime` —— 每次开服新建一个，持有 backends、
  ComponentTableManagers、雪花号租约、任务表、连接表，管开服 / 关服的先后顺序；
  `prepare_worker` 加载 app 文件、建 SystemClusters。
- `adapters/aiohttp_app.py`：aiohttp 适配。`AiohttpServer` 管一次开服到关服，`hetu start` 和测试
  harness 共用；关服时先排空（在途的 RPC 处理完、回复发出去再断开）。单进程时 `run()`，多进程时每个
  worker 里跑 `run_worker()`。
- `supervisor.py`：多进程管理（`WORKER_NUM>1`）。管理进程不加载 app 文件，用 spawn 起
  worker，经控制管道通知停服、收 ready；ready 之前的失败整体中止，之后崩溃的以同一序号退避重启；DEBUG 时
  自动重载。测试用假 worker（`tests/fixtures/fake_workers.py`）。
- `forwarded.py`：从反向代理头取客户端地址（`PROXIES_COUNT` 等），规则同原来的 Sanic。
- `conn.py`：`WsConnection` 接口（recv / next_message / send / try_reply / fail……）和 `ConnectionClosed`，
  处理连接的代码只经它收发，不碰 Web 框架。实现是 C++ 的 `core.WsConn`。
- `websocket.py`：`serve_connection` —— 为每个连接创建 `EndpointExecutor`、
  `SystemCaller`、`SubscriptionBroker`，收、发各起一个协程，任意一边结束就拆连接。
- `receiver.py`：message dispatcher —— 路由 `rpc`、`rpcs`、`sub`、`unsub`、`motd` 命令。常见的 `rpc` / `rpcs` 由内核
  直接做完，不到这里（`direct_calls`）；开着 `DEBUG`、回放日志时都到这里。回复能当场发就不进 `push_queue`，先后靠
  `unsent_replies` 保证。
  `rpcs` 是等推送的调用：照常回 rsp，再在 `SubscriptionHub` 里起栅栏（`fence_`），这次调用
  引起的推送发出之后发 `["sync", id]`（设计见
  `docs/superpowers/specs/2026-10-10-rpcs-sync-design.md`）。
- `pipeline/`：分层 message processing（jsonb serialization、zlib/brotli/zstd
  compression、ChaCha20 encryption）。各层通过带 `alias` 的
  `__init_subclass__` 自动注册。

### Key Patterns

- **Singleton metaclass** (`common/singleton.py`)：用于 `SystemClusters`、
  `ComponentDefines`、`SnowflakeID`。
- **Factory pattern with auto-registration**：`BackendClientFactory`、
  `MessageProcessLayerFactory` —— subclass 会自动注册。
- **SnowflakeID**：分布式唯一 ID 生成，通过 `WorkerKeeper` 基于 Redis 管理 worker IDs。
- **FutureCalls**：内置的定时/周期性 System 调用，作为 Component 存储在
  `HeTu` namespace。

## Module Map

| Module                   | Role                                                                                    |
|--------------------------|-----------------------------------------------------------------------------------------|
| `hetu/data/component.py` | `@define_component`, `BaseComponent`, `property_field`                                  |
| `hetu/system/definer.py` | `@define_system`, `SystemClusters`（cluster grouping）                                  |
| `hetu/system/caller.py`  | `SystemCaller` —— 执行 System 并支持 transaction retry                                  |
| `hetu/system/context.py` | `SystemContext` —— 带 `repo` dict 的 transaction context                                |
| `hetu/endpoint/`         | `@define_endpoint`, `Context`, `elevate()`, `EndpointExecutor`                          |
| `hetu/data/backend/`     | `Backend`, `Session`, `SessionRepository`, `Table`                                      |
| `native/src/`, `hetu/native.py` | C++ 内核：事务缓存、`ctx.repo`、提交组装、行编解码、Redis 收发；WebSocket 收发、管道、RPC 直通 |
| `hetu/data/sub.py`       | `SubscriptionHub`（worker 级）, `SubscriptionBroker`（每连接）, 三种 Subscription      |
| `hetu/server/`           | aiohttp workers、多进程 supervisor、WebSocket handler、message pipeline                 |
| `hetu/manager.py`        | `ComponentTableManager` —— 将 Components 映射到 backend Tables                          |
| `hetu/cli/`              | CLI commands：`start`（启动服务）、`upgrade`（schema 迁移）、`build`（生成 client SDK）；调试用 `call` / `get` / `range` / `shell`；节点发现用 `dns`（网关上的 DNS 桥）/ `nodes` |
| `hetu/discovery/`        | 节点发现：注册表 `hetu:nodes`（`registry`，开好服登记、关服先注销）、开服检查（`netcheck`，广播地址、只支持 host 网络）、`hetu dns`（`dns`，手写的 DNS 报文），设计见 `docs/superpowers/specs/2026-11-15-node-discovery-design.md` |
| `hetu/local.py`          | `LocalApp` / `open_local_app` —— 进程内直连后端跑 System、读写组件表（`hetu call` / `shell` 与 `Sandbox` 共用） |
| `hetu/data/backend/snowflake_lease.py` | `SnowflakeLease` —— 雪花号租约生命周期（worker id + 时间戳水位 + 续约），服务器与 CLI 共用 |
| `hetu/sourcegen/`        | Client SDK code generation（C#）；由 `hetu build` 调用                                  |
| `hetu/safelogging/`      | 进程安全的日志 queue/listener；通过 YAML 配置见 hetu/CONFIG_TEMPLATE.yml                |
| `hetu/i18n/`             | gettext 风格的翻译，所有用户可见字符串都包在 `_("...")` 中                              |

客户端 SDK 不在 `hetu/` 里：Unity / C# 在 `ClientSDK/unity/`（headless 版在 `ClientSDK/csharp/`），Python 在
`ClientSDK/python/`（独立包 `hetudb-client`，见它的 CLAUDE.md）。

## Conventions

- 4 空格缩进，行长 88（Ruff）
- `snake_case` functions、`PascalCase` classes、`UPPER_SNAKE_CASE` constants
- public APIs 使用中英双语 docstrings
- 测试文件：`test_*.py`，fixtures 在 `tests/fixtures/`
- pytest 配置中使用 `asyncio_mode = "auto"`；fixture/test 的 loop scope 为 `module`
- 若在 Windows 上看到  `UnicodeEncodeError: 'gbk' codec can't encode character`，Agent
  等会捕获输出的 环境下跑 `pytest -s`，请加 `PYTHONUTF8=1` 前缀。

## Rule

设计约束：

重要：架构受限Redis的master节点性能，主要通过读写分离扩展性能。所以：

- 尽可能不要使用master的cpu，不需要master读的地方都不要通过master，
  使用master_or_servant随机选节点的方法，其中master被随机选中的概率是可调的。
  比如事务中所有repo.get ()读操作可以是servant读，如果读到了旧数据有乐观锁。
  `tests/test_arch_master_reads.py` 负责守门，摸底用 `tools/master_read_audit`。
- 副本间应隔离，不要使用会消耗所有副本甚至master cpu的指令，比如PUBLISH。

协议约束：

- 改 `hetu/server/pipeline/` 的握手 / 编解码（C++ 那份在 `native/src/pipeline.cpp`，
  `tests/test_native_pipeline.py` 逐字节比对），或 `receiver.py` / `websocket.py` 的消息约定时，C#（`ClientSDK/unity`）和
  Python（`ClientSDK/python`）两个客户端 SDK 同一个提交跟着改；`tests/test_client_sdk_*.py` 会当场红。
