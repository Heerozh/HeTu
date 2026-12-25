# C++ 内核 — 设计

- 日期：2026-12-25
- 分支：`feat/native-core`（基于 dev `e99a7d12`）
- 状态：已实现，等合并。结果见 §10

## 1. 要做什么

把事务路径搬进一个 C++ 写的 Python 扩展 `hetu._native`：行对象、`ctx.repo`、事务缓存、索引编码、提交组装、Redis 收发。
System、asyncio、WebSocket、订阅、命令行都留在 Python，worker 仍是进程。

原型实测（worker 忙时，一次读两行、写两行的 System 占多少 CPU）：现在约 700 µs，换掉内核后 23～39 µs。

**不做的**：跨请求合批、多线程、C++ 写的 System。

**用户代码不用改**。公开 API、返回值的类型、异常、日志、Redis 里存的字节都不变，新旧两种实现可以同时连着一个库跑。

## 2. 原则

1. **Python 版是标准答案**。C++ 版的行为以它为准，包括报什么异常、按什么顺序写。对不上就是 C++ 版的 bug；觉得 Python 版不对的，记下来，不
   顺手改。审查时找到两处例外，单独提交、两边一起改了：`range` 取行期间，同事务的别的协程改了已在缓存里的行，交回的是旧内容（接着
   `update` 会盖掉别人的修改）；字段类型写成 Python 对象（枚举、`list`）的，定义组件时就报错（§6.1）。
2. **内核是可选的**。没编译、被关掉、连接方式不支持（§6.5）时走纯 Python，行为一样，只是慢。SQLite 后端一直走 Python。
3. **热路径 C++，冷路径 Python**。常见写法全程在 C++ 里跑完；碰到少见的写法、会报错的参数，C++ 在动手之前就「拒收」，整个调用交给原来的
   Python 方法。它跑在同一份事务缓存、同一套收发上（L1～L3 已经换掉了），所以结果、报错天然和原来一样，C++ 里不用再写一遍。
4. **能分层验证**。每一层都是现有某个 Python 接口的直接替换（§3），换上之后跑现有的测试就能验收，不用等全部做完。
5. **不改 Redis 上做的事**。命令的种类、条数、发给哪个节点都和现在一样（AGENTS.md：master 的 CPU 是瓶颈）。
6. **结果未知的提交不重发**。提交脚本整条发出去之后断线、超时，抛出去；没发完就断了的肯定没执行，可以换条连接再发。

## 3. 分层

| 层 | 换掉的 Python 接口 | 怎么验收 |
|---|---|---|
| L0 行与编码 | `np.record` 的字段读写、`rows_decode_`、`index_value_bytes_list_`、`_row_to_db`、`changed_fields` | 差分测试；全部现有测试 |
| L1 事务缓存 | `IdentityMap`，公开方法同名同义 | `test_backend_idmap.py` 两种实现都跑；现有的事务测试 |
| L2 提交组装 | `RedisModelClient.build_commit_payload_` 加 msgpack 打包 | 同一串操作，两边的 payload 相同；现有的提交测试 |
| L3 Redis 收发 | `hgetall_many_`、`zrange_bylex_`、`zlexcount_`、`kv_get_many_`、`commit_script_`，以及 `get`、`get_many`、`get_many_array_` | 现有的后端测试；断线、超时、取消、池满的专门测试 |
| L4 repo 热路径 | `SessionRepository` 的 `get` / `range` / `count` / `insert` / `update` / `upsert` / `delete` | 现有的事务测试；同一串操作，两边的结果和 payload 相同 |

L1～L3 换完，大头已经省下来了；L4 再把它们在 C++ 里串起来，省掉中间的 Python 调用和多余的 Task 唤醒。

## 4. 文件归属

一个文件只有一个负责人，别人要改先说。`native/src/*.cpp` 新加文件会自动编进来。

| 文件 | 内容 | 负责 |
|---|---|---|
| `native/src/common.hpp`、`module.cpp`、`hetu/native.py`、`setup.py` | 公共设施、加载 | 主会话 |
| `native/src/schema.hpp`、`schema.cpp`、`records.cpp`、`codec.cpp`，`hetu/data/rows.py` | L0 | 主会话 |
| `native/src/query.*` | L4 用的查询条件规范化 | 主会话 |
| `native/src/aio.*`、`resp.*`、`net.*`、`commands.*`，`hetu/data/backend/redis/native.py`，`redis/client.py` 里的接线 | L3 | 收发 |
| `native/src/session.*`、`session_object.cpp`、`commit.*` | L1、L2 | 事务缓存 |
| `native/src/repo.*`，`hetu/data/backend/native_repo.py`，`session.py` 里的接线 | L4 | repo |
| `.github/workflows/*`、`Dockerfile`、`tests/test_packaging.py`、`docs/{zh,en}` 的安装说明 | 打包、CI | 打包 |

## 5. 公共约定

- C++20，CPython C API，不引入绑定库。写法看 `common.hpp` 开头：`Ref` 管所有权，内部出错抛 `PyError`，入口包 `guarded()`。
- 要在 MSVC、GCC、Clang 上都能编，`/W3`、`-Wall -Wextra` 下没有警告。不用 `long`（Windows 上是 32 位）。
- 只在事件循环线程、持有 GIL 时跑，不加锁。
- 热路径上不建临时的 Python 对象：字段名、关键字用驻留的 str 比指针，比不上再按内容比。
- 用户能看到的文案仍在 Python 里、包 `_()`；C++ 里只写内部错误。
- 注释写「为什么」，用中文，和仓库现有的风格一致。
- Python 侧新文件照 AGENTS.md：88 列、公开 API 中英双语 docstring。

## 6. 各模块

### 6.1 L0：组件定义、行、编码

`core.Schema(comp_cls)`：一个组件类一份，挂在类上，`hetu.data.rows.schema_of(comp_cls)` 取。C++ 侧的 `Schema` 有字段表（名字、类型、偏移、
长度）、索引表（顺序同 `indexes_`，因为它决定提交里命令的顺序）、`uniques_`、分组列、`commit_seq_` 等，别的模块只读它，不再碰组件类。

**行对象仍是 `np.record`**，只是换成每个组件一个的子类，字段用 C 的描述符读写，返回的还是 numpy 标量。`comp_cls.dtypes` 的 `type` 就是这个
子类，所以 numpy 自己造出来的元素（下标、遍历、`copy()`）也都是它。实测读一个字段从 1081 ns 降到 19 ns，`row.gold += 1` 从 1906 ns 降到
49 ns；写错字段名、越界、截断的行为和 `np.record` 一致。字段名本来就不许和 numpy 的行属性重名（`NUMPY_ROW_ATTRS`），不会互相盖住。

**行类型不等于布局**：numpy 从一个 dtype 造另一个时会把行类型一起传过去，部分列重排（`repack_fields`）、换字节序之后，元素还是这个类型，偏移却
变了。所以按偏移读写前先核对字段表是不是同一个对象，对不上的按名字走 numpy 原来的路。少了这一步，读写的就是别处的内存。

多行是 `hetu.data.rows.RowArray`，`np.recarray` 的子类。要它是因为 `view(np.recarray)` 会把元素类型改回 `np.record`；顺带把取列、切片这两样
原来用 Python 写的换掉了，快 3～7 倍。

**不收 Python 对象的列**。类型写成枚举、`list` 又没给 dtype 的，numpy 当成 object 列：存进库里是文本，读回来是字符串，本来就没真正能用；内核按
字节拷行，还会乱了它们的引用计数。现在定义组件时就报错。旧库里已经有的，迁移时照样能加载旧 schema，走 Python 版的解码。

编码规则（可排序字节、member、组前缀、频道 token）照 `base.py`、`redis_model.py`。少见的类型（float16、复数、时间）和不规范的文本退回 Python
转换，不在 C++ 里模仿 numpy。

### 6.2 L3：收发

**可等待对象**（`aio.hpp`）。内核的异步操作在 Python 看来就是协程：有 `__await__` / `send` / `throw` / `close`，能直接给
`asyncio.create_task`、`gather`、`TaskGroup`。和协程一样，第一次被 await 时才开始做事；从来没 await 过就被回收时，照协程那样报
`RuntimeWarning: coroutine '…' was never awaited`，忘写 `await` 才不会静悄悄丢掉一次写入。

```cpp
class Op {                       // 一次异步操作
public:
    virtual ~Op() = default;
    virtual bool start() = 0;    // 第一次被 await 时调。返回 true：已经有结果；false：要等，之后由 wake() 叫醒
    virtual bool resume();       // 叫醒之后在 Task 里调。返回 false：还要再等一趟。默认 true
    virtual Ref result() = 0;    // 返回结果或抛 PyError。在等它的 Task 里执行，可以调 Python 代码
    virtual void cancel() {}     // 等的人不等了（取消、close）。之后不再调 result()
protected:
    void wake();                 // 叫醒等着的 Task。只在网络回调里调
};
Ref make_awaitable(std::unique_ptr<Op> op, PyObject* qualname);
```

等待用 `loop.create_future()` 加 `_asyncio_future_blocking`，所以 `asyncio.timeout`、取消、上下文变量都照旧。

**一次操作占一条连接**（`net.hpp`），发完收齐就还，不和别的操作共用（不合批）。一次操作可以接着发几轮命令（先 ZRANGE、再 HGETALL），中间不用
叫醒 Task；要先回到 Task 里看看再决定发什么的，覆盖 `more()`，再上网一趟。

```cpp
struct Elem {                    // 回复按先序摊平成一串，指针只在 on_reply 期间有效
    enum Type : std::uint8_t { Status, Error, Int, Bulk, Nil, Array } type;
    std::int64_t n;              // Int 是值，Array 是元素个数，其余是字节数
    const char* p;
};
struct Reply { const Elem* elems; std::size_t size; };

class NetOp : public Op {
protected:
    virtual bool prepare();                                           // 第一次被 await 时：要上网就 use(pool)、返回 true
    virtual int send(CommandWriter& out) = 0;                         // 拿到连接：写命令，返回要收几条回复
    virtual int on_reply(const Reply& reply, CommandWriter& out) = 0; // 处理一条回复。还要接着发就写进 out、返回多收几条，否则 0
    virtual int on_error(const Elem& error, CommandWriter& out);      // 回的是错误。默认抛 redis-py 对应的异常
    virtual bool more();                                              // 收齐了、回到 Task 里：返回 true 就再上网一趟
    virtual Ref value() = 0;                                          // 做完了，在 Task 里造结果
};
```

`on_reply` 抛了异常（解码失败、服务端回错）就算这次操作失败；这条连接上还没到的回复照样收完、丢掉，连接还能用。

**连接池** `core.Pool`，每个节点每个事件循环一个。规则照 `HeTuConnectionPool`：有上限，满了按先来后到排队，等过 `pool_timeout` 抛
`ConnectionError("No connection available.")`，排队时间记进 `STATS.pool_wait`。

- **建连接、握手留在 Python**（`async def connect()`，返回握完手的非阻塞 socket）：地址解析、口令、选库都是冷路径。一律用 RESP2，不发 HELLO。
  没有别的命令要发时发一条 PING，至少来回一次才算连上：前面有代理、端口转发时，后面的 Redis 没起来 TCP 也连得通。
- **没建成的连接算谁的**：由它开始建之前就在排队的里面最靠前的承担，报错。都是那之后才来的就谁也不算，另建。
- **空闲连接**：读事件一到（断开、来了不请自来的数据）就从池里拿掉；取出来用之前再看一眼，事件循环可能还没来得及通知。
- **什么时候能还**：回复收齐、接收缓冲空了、命令也发完了。命令没发完回复就齐了的（服务端嫌它太大）关掉，不然下一条命令会接在半条旧命令后面。
- **超时**：整个池一个定时器，定在最早到期的那个时刻，不给每条命令挂定时器。
- **取消**：回复还没到就取消的，连接等那条迟到的回复收完再还，不能串给下一个操作。
- **断线、超时时的在途操作**：抛 redis-py 的 `ConnectionError` / `TimeoutError`，连接关掉。命令没发完就断的肯定没执行，换一条连接从头再来，最多三
  次；只在用过的连接上这么做，新建的也发不出去就直接报错。
- 异常类型一律用 redis-py 的，错误回复用它的 `parse_error` 转，外面按原来的类型接。

**提交**：EVALSHA，回 NOSCRIPT 就载入再发。整条命令交给内核之后断线、超时就抛；没发完就断的可以换条连接重发。

**重入**。内核调 Python（增减监听、定时、叫醒 Task、`str(id)`、解码的退路）时，Python 可能转回来取消操作、开始新操作、关掉整个池、丢掉最后一个引
用。所以调之前先拿着要接着用的对象，调完重新看一遍状态。

**接线**：`RedisBackendClient` 的读写方法里，有 `Pool` 就用它，否则照旧走 redis-py。`Pool` 在第一次用到时按当前事件循环建。两个池并存，上限都是
`max_connections`；redis-py 的那个只剩少量命令在用，平时只占几条。

### 6.3 L1、L2：事务缓存、提交组装

`core.SessionCore()` 能直接顶替 `IdentityMap`：公开方法同名、同参数、同返回值，所以现在的 `SessionRepository` 不改一行就能用它。每张表的行放在
一块连续内存里，没改过的行和数据库态共用一格，第一次 `update` 才分开；按 id、按 unique 值找行，行多了才建散列表。

它比 `IdentityMap` 多一个方法 `build_commit()`，返回 `(keys, 打包好的 payload, seq_rows)`，内容和 `build_commit_payload_` 再
`msg_packer.pack` 逐字节相同（新行的随机版本号除外）。`_range_checks`、`_drop_covered`、`_implied_by_unique` 这些判定一起搬过去。没东西可提
交、改了提交序号列这些要报错的，和少见的情况返回 `None`，由 Python 版从同一份缓存组装、报错。

每次重试 `Session.clean()` 会换一份新的缓存。上一次尝试里没收尾的读（`gather` 里别的协程）回来时要写进旧的那份，不能写进新的：C++ 的读从头到尾拿
着开始时的那份。Python 版的 `get_by_id`、`count` 在这点上不严，迟到的结果会进新事务的缓存；提交时照常校验，不会写坏数据，没有改它。

### 6.4 L4：repo 热路径

`core.Repo` 是基类，`hetu.data.backend.native_repo.NativeRepository(core.Repo, SessionRepository)` 是实际用的类，`isinstance(repo,
SessionRepository)` 仍成立，没搬的方法继承现成的。

- 热路径收：一个关键字、有索引的字段、类型对得上的标量值；`range` 的 `字段=(下界, 上界)`，加 `limit` / `desc` / `phantom_check`；对应的位置参数写
  法；复合索引给全分组列的。值怎么换算成索引区间在 `query.hpp`，它也负责判断收不收。
- 其余写法（`_group`、要转换类型的值、不合法的参数）拒收，整个调用交给 `SessionRepository` 的原方法。读在调用的当时就拒收；写要到 await 时才知道会
  不会报错，那时缓存还没动，再把原方法跑一遍。
- 和协程一样，第一次被 await 时才开始做事，事务的状态以那一刻为准。
- 一次 `range` 从查索引、取行到登记观察，只叫醒 Task 一次，全在一条连接上。本事务改过这个索引的叫醒两次：收到索引先回到 Task，合并了本事务的改动、截
  到 `limit`，再去取行。在回调里合并的话，要是同一事务的别的协程（`gather`）先跑、又改了这张表，结果就和 Python 版不一样了。
- 各行的内容都到最后交回去时才从缓存里拿，交回的总是那一刻的样子。交回旧的，调用方改完 `update` 回去就把别人的修改盖掉了。
- 选节点的规则照 `Session.master_or_servant`；`only_master`、`master_weight` 照旧。
- 用哪个类由 `Session.using` 定：后端的每个节点都用得了内核的连接池才用 `NativeRepository`，结论按事件循环记着。
- `ctx.repo` 不拿着事务缓存，只记着是哪一份：每个连接都留着最近一次调用的 ctx，拿着的话，空闲的连接各占一份读过的行。
- `upsert()` 返回的对象只管 `async with`：留了 `insert`、`row_data`、`clean_data`、`repo`，只能读；`UpsertContext` 别的属性（`index_name`、
  `query_value` 等）没有，它们没写进文档，仓库里也没人用。
- 内核不经过 `BackendClient.range_read_`、`get_many_array_`、`get`、`range_count_`。要在读索引和取行之间插入并发、数读了几次库的测试，用
  `tests/fixtures/redis_tap.py` 在网络层做，两种实现都能测。

### 6.5 什么时候退回 Python

`raw_clustering`；`rediss://`、`unix://`；事件循环不支持 `add_reader`（Windows 上 `asyncio.run` 默认的 Proactor）；URL 里有内核不认识的选项。按客户端
判定，第一次用到时打一条日志，说明走没走内核、不走的原因。

## 7. 测试

- **两种实现都跑现有测试**：`HETU_NATIVE=1` 和 `HETU_NATIVE=0` 各跑一遍全量，CI 上也是。
- **差分测试**：随机生成输入或操作序列，两边都做，比结果、比异常类型、比 payload。随机种子固定，失败时能照种子重放。每个模块都要有。
- **内存错误**：`bash scripts/native_asan.sh [pytest 参数]`，在 Linux 容器里带 ASan、UBSan、标准库断言编一份，跑 C++ 相关的测试，不能有报告。
- **泄漏**：循环跑几万次，看引用计数和内存不涨。
- **测内部实现的用例**：内核版的 repo 不经过客户端的读方法，拦它们模拟副本落后、数读了几次库，拦了也白拦，断言「没读过」的还会空过。优先改成从网
  络上拦（`tests/fixtures/redis_tap.py`），两种实现都测；实在是测 Python 版内部步骤的，用例带 `python_repo` 固定用它。

## 8. 打包

- 发平台 wheel（Linux x86-64 / arm64、Windows、macOS）加 sdist；没有对应 wheel 的平台从 sdist 装，编不了就是纯 Python。
- Docker 镜像分两段构建，运行镜像里没有编译器。
- CI、发版时用 `HETU_NATIVE_BUILD=1`：编译失败就失败，不悄悄发出没有内核的包。

## 9. 风险

- **内存错误会让整个 worker 崩掉**，Python 里同样的失误只是一条异常。靠 ASan、差分测试和小而清楚的所有权规则压低；出了问题可以用
  `HETU_NATIVE=0` 立刻退回去。
- **两份实现会走样**。以后改事务语义要两边一起改；差分测试和两遍全量会当场发现漏改的。
- **依赖 numpy 的 C 结构**（`PyVoidScalarObject` 等）：都是 numpy 2 公开的 ABI，按 2.0 的目标版本编译。

## 10. 结果

四层都已实现。`benchmark/server/app.py` 里的 System 每次调用占多少 CPU（µs，进程内直接调、不经过 WebSocket；Linux、单进程、32 个
调用同时在途、Redis 保持忙碌，四轮取最好的）：

| System 做的事 | 纯 Python | C++ 内核 | 倍数 |
|---|---|---|---|
| 按 id 读一行（`just_get`） | 76 | 19 | 4.0 |
| `upsert` 一行（`upsert`） | 296 | 42 | 7.0 |
| 两张表各 `upsert` 一行（`exchange_data`） | 540 | 74 | 7.3 |
| `range` 50 行、改 2 行（`range50_update2`） | 1207 | 117 | 10.3 |

剩下的时间里 C++ 只占几个百分点，其余是系统调用、`SystemCaller` 等 Python 框架和 System 自己的代码。再往下省要精简框架，不在这次范围内。

验证过的：Windows、Linux 上两种实现的全量测试；内存检查；和 Python 版逐步比对的随机事务约 4.8 万个，零差异；4 个 worker 的真服务器边压边
杀 Redis 连接，数据全对；两位没参与编写的审查者各审一遍，意见已处理。

没有验证的：macOS、arm64 的实机；CI 和发版流程在 GitHub 上实际跑一遍；发布到 PyPI。

Python 版里发现、没有改的：`get_by_id`、`count` 迟到的结果会写进重试之后的新缓存（§6.3），测试里标了 `xfail(strict)`。
