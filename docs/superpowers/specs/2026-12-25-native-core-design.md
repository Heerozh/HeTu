# C++ 内核 — 设计

- 日期：2026-12-25
- 分支：`feat/native-core`（基于 dev `e99a7d12`）
- 状态：已实现，等合并。结果见 §9

## 1. 要做什么

把事务路径搬进一个 C++ 写的 Python 扩展 `hetu._native`：行对象、`ctx.repo`、事务缓存、索引编码、提交组装、Redis 收发。
System、asyncio、WebSocket、订阅、命令行都留在 Python，worker 仍是进程。

原型实测（worker 忙时，一次读两行、写两行的 System 占多少 CPU）：现在约 700 µs，换掉内核后 23～39 µs。

**不做的**：跨请求合批、多线程、C++ 写的 System。

**用户代码不用改**。公开 API、返回值的类型、异常、Redis 里存的字节都不变，新旧版本的 worker 可以同时连着一个库跑。

开发时 Python 版留着当标准答案，两边逐步比对到零差异；2026-12-26 定：不留两份，内核改成必需，旧的 Python 实现删掉。

## 2. 原则

1. **事务逻辑只有 C++ 这一份**，所有后端都用它。Python 里留三样：公开方法的签名和文档、少见写法的参数换算、报错的文案。
2. **热路径 C++，冷路径 Python**。常见写法全程在 C++ 里跑完；碰到少见的写法、会报错的参数，C++ 在动手之前就「拒收」，交给 Python 核对、报错，或者
   换算成 C++ 收的条件再交回来。换算用的 `range_normalize_` 等函数，订阅、非事务的读也在用。
3. **不改 Redis 上做的事**。命令的种类、条数、发给哪个节点都和原来一样（AGENTS.md：master 的 CPU 是瓶颈）。
4. **结果未知的提交不重发**。提交脚本整条发出去之后断线、超时，抛出去；没发完就断了的肯定没执行，可以换条连接再发。

和原来的 Python 版比，行为有意改了几处：

- 同一个事务的几个协程交错时（`asyncio.gather`），读的结果以返回那一刻为准：读的期间别的协程做的 insert、update、delete 都算。原来改过
  的行交回的是旧内容，接着 `update` 会盖掉别人的修改；读到的行被删掉了就少给，`get` 会返回 None，"没有就插入"的写法会多插一行；
- 字段类型写成 Python 对象（枚举、`list`）的，定义组件时就报错（§5.1）；
- 查的值放不进列里（整数列查 1.5、超过列宽的字符串、超出 int64 的 id）：没有行会等于它，直接是读空，不登记读空记录。`upsert` 锚定这样的值要新
  建行时报 `ValueError`：存进去就不是它了，下次照样查不到、又去插入；
- 查 `None` 一律报 `ValueError`。原来浮点列会当成查 NaN；区间的上界写 `None`（`level=(3, None)`）会当成只查 3，写的人多半是想要 3 以上。

另外修了三处原来就有的错，是用朴素模型（§6）随机比对时找到的，用例在 `tests/test_backend_same_id.py`：

- **unique 会放过已被占用的值**：同一个事务里在别的表删了一行，它的 id 又恰好和占着这个值的行相同，提交成功，从此有两行同值。提交脚本按行 id 豁免本次
  删掉的行，没管是哪张表；现在只按（索引，member）认本次要移走的；
- **`range` / `get` 漏行**：事务 `insert` 的 id 库里已经有了（没先读过），库里那行占掉了 `limit` 的名额。它在读完之后被别的事务删掉、区间里又插进
  另一行的话，行数没变、主键也不冲突，会带着漏行的结果提交成功。现在不够就再读一次，提交时先确认那个 id 不在库里、再核对行数。还在库里就报
  主键冲突：原来按那行占着的 unique 值读空、又写入这个值时，会判成竞态，重试多少次都一样；
- **按 NaN 查不到**：浮点列是 NaN 的行，改了别的列之后，NaN 和自己不相等，当成挪了位置。现在和提交时一样按编码比。本事务插入、改成
  NaN 的行，`range` 查得到、`get` 查不到，现在一样。

## 3. 分层

| 层 | 文件（`native/src/`） | 换掉的 Python 代码 |
|---|---|---|
| L0 行与编码 | `schema.*`、`records.cpp`、`codec.cpp` | `np.record` 的字段读写、`rows_decode_`、`index_value_bytes_list_` |
| L1 事务缓存 | `session.*`，给 Python 的方法在 `session_object.cpp` | `IdentityMap` |
| L2 提交组装 | `commit.*` | `build_commit_payload_` 加 msgpack 打包 |
| L3 Redis 收发 | `aio.*`、`resp.*`、`net.*`、`commands.*` | `hgetall_many_`、`zrange_bylex_`、`commit_script_` 等在 redis-py 上的收发 |
| L4 `ctx.repo` | `query.*`、`repo.cpp` | `SessionRepository` 的读写方法、`UpsertContext` |

Python 侧：`hetu/native.py` 加载、核对版本，`hetu/_native.pyi` 是接口，`redis/native.py` 建连接、握手。

## 4. 公共约定

- C++20，CPython C API，不引入绑定库。写法看 `common.hpp` 开头：`Ref` 管所有权，内部出错抛 `PyError`，入口包 `guarded()`。
- 要在 MSVC、GCC、Clang 上都能编，`/W3`、`-Wall -Wextra` 下没有警告。不用 `long`（Windows 上是 32 位）。
- 只在事件循环线程、持有 GIL 时跑，不加锁。
- 热路径上不建临时的 Python 对象：字段名、关键字用驻留的 str 比指针，比不上再按内容比。
- 用户能看到的文案仍在 Python 里、包 `_()`；C++ 里只写内部错误。
- 注释写「为什么」，用中文，和仓库现有的风格一致。
- Python 侧新文件照 AGENTS.md：88 列、公开 API 中英双语 docstring。

## 5. 各模块

### 5.1 L0：组件定义、行、编码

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
字节拷行，还会乱了它们的引用计数。现在定义组件时就报错。旧库里已经有的，迁移时照样能加载旧 schema，用 numpy 解码。

编码规则（可排序字节、member、组前缀、频道 token）照 `base.py`、`redis_model.py`。少见的类型（float16、复数、时间）和不规范的文本退回 Python
转换，不在 C++ 里模仿 numpy。

### 5.2 L3：收发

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

操作也可以转而等一个 Python 的可等待对象（`Op::await_on`），等价于协程里的 `await o`：取消、`throw()`、`close()` 都先交给它，它抛的异常就是这次操
作的异常。没有内核连接池的后端靠它读库（§5.4）。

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

**接线**：`RedisBackendClient` 的读写方法里，有 `Pool` 就用它，否则走 redis-py。`Pool` 在第一次用到时按当前事件循环建。两个池并存，上限都是
`max_connections`；redis-py 的那个只剩少量命令在用，平时只占几条。

**内核连不了的**：`raw_clustering`；`rediss://`、`unix://`；事件循环不支持 `add_reader`（Windows 上 `asyncio.run` 默认的 Proactor）；URL 里有它不认
识的选项。这些客户端的收发全走 redis-py，事务逻辑仍是 C++。第一次用到时打一条日志，说明走哪边、为什么。

### 5.3 L1、L2：事务缓存、提交组装

`core.SessionCore` 就是 `session.idmap`。每张表的行放在一块连续内存里，没改过的行和数据库态共用一格，第一次 `update` 才分开；按 id、按 unique 值找
行，行多了才建散列表。记些什么、为什么记，写在 `session.hpp` 开头。

`build_commit()` 返回 `(keys, 打包好的 payload, seq_rows)`，payload 的格式见 `commit_v2.lua`，检查的先后为什么这样排见 `commit.cpp` 开头。

每次重试 `Session.clean()` 会换一份新的缓存。上一次尝试里没收尾的读（`gather` 里别的协程）回来时要写进旧的那份，不能写进新的：读从头到尾拿着开始
时的那份。

### 5.4 L4：`ctx.repo`

`SessionRepository(core.Repo)` 是唯一的实现，公开方法直接就是 C++ 的，类上的 Python 声明（`@in_core`）只为文档和类型检查。

- C++ 收：一个关键字、有索引的字段、类型对得上的标量值；`range` 的 `字段=(下界, 上界)`，加 `limit` / `desc` / `phantom_check`；对应的位置参数写
  法；复合索引给全分组列的。值怎么换算成索引区间在 `query.hpp`，它也负责判断收不收。
- 其余写法（`_group`、要转换类型的值、不合法的参数）交给 `get_slow_` 等：核对、报错，或者换算成「索引名、排序键的闭区间、填好分组值的一行」，再调
  `get_at_` 等方法。
- 写入能不能做由 C++ 判定，不能的带着原因调 `refuse_write_`，由它抛出翻译好的错。
- 和协程一样，第一次被 await 时才开始做事，事务的状态以那一刻为准。
- 一次 `range` 从查索引、取行到登记观察，只叫醒 Task 一次，全在一条连接上。本事务改过这个索引的叫醒两次：收到索引先回到 Task，合并了本事务的改动、截
  到 `limit`，再去取行。
- 结果以交回去的那一刻为准。行都取回来之后，期间又写过这张表的，按那时的改动再合并一次，缺了没取过的行才从头再读；各行的内容也到这时才从
  缓存里拿。
- 选节点的规则照 `Session.master_or_servant`；`only_master`、`master_weight` 照旧。
- `ctx.repo` 不拿着事务缓存，只记着是哪一份：每个连接都留着最近一次调用的 ctx，拿着的话，空闲的连接各占一份读过的行。

**读库有两条路**，读之前调一次 `client.read_pool_()` 决定：

- 返回连接池：直接在上面收发，不经过客户端的任何读方法；
- 返回 None（SQLite，和 §5.2 说的内核连不了的）：依次 await 客户端的 `zrange_bylex_`（查索引）、`hgetall_many_`（取行）、`zlexcount_`（计数）。
  发什么、合并、登记观察和前一条路是同一份代码。

## 6. 测试

- **现有的事务测试**在所有后端上跑，它们只看用户看得到的行为。
- **标准答案**。Python 版删掉之后，靠它比对的测试换成两样，删之前都和它对过：
  - 朴素模型（`tests/fixtures/txn_model.py`）：用最直白的写法重新写一遍「事务应该是什么结果」，随机事务和它比，种子要多少有多少。改事务语义时
    要跟着改它；
  - 录下来的答案（`tests/data/`）：发了哪些命令、payload 的内容，固定的一批用例和它比。有意改了行为时重新录。
- **交错**：同一事务的两个协程、别的事务同时在写，读到的是哪一刻的库没有约定，不能逐步比。只要提交成功，就要排得出一个先后，照着在提交那一刻的
  库上做一遍，每一步看到的都一样（`test_siblings_have_an_order`）。
- **拦读库**：有内核连接池的在网络上拦（`tests/fixtures/redis_tap.py`）；要在各后端都拦的，用 `client_reads` 让 Redis 客户端当作没有连接池，再拦
  那三个读方法。
- **内存错误**：`bash scripts/native_asan.sh [pytest 参数]`，在 Linux 容器里带 ASan、UBSan、标准库断言编一份，跑 C++ 相关的测试，不能有报告。
- **泄漏**：循环跑几万次，看引用计数和内存不涨。

## 7. 打包

- 发平台 wheel（Linux x86-64 / arm64，glibc 和 musl 都有；Windows x86-64；macOS Apple 芯片）加 sdist。别的平台从 sdist 装，要有 C++20 编译器。
- 编译失败就是安装失败。加载不了、和源码对不上（拉了新代码没重新编译），一导入就报错，说清楚怎么办。
- Docker 镜像分两段构建，运行镜像里没有编译器。

## 8. 风险

- **内存错误会让整个 worker 崩掉**，Python 里同样的失误只是一条异常。靠 ASan、随机比对和小而清楚的所有权规则压低。
- **没有退路**。原来可以用环境变量退回 Python 版，现在出了问题只能回滚版本。
- **依赖 numpy 的 C 结构**（`PyVoidScalarObject` 等）：都是 numpy 2 公开的 ABI，按 2.0 的目标版本编译。

## 9. 结果

每次调用占多少 CPU（µs；`benchmark/server/app.py` 里的 System，进程内直接调、不经过 WebSocket；Linux、单进程、32 个调用同时在途、Redis 保持忙碌，
四轮取最好的）：

| System 做的事 | 原来的 Python 版 | C++ 内核 | 倍数 |
|---|---|---|---|
| 按 id 读一行（`just_get`） | 76 | 19 | 4.0 |
| `upsert` 一行（`upsert`） | 296 | 42 | 7.0 |
| 两张表各 `upsert` 一行（`exchange_data`） | 540 | 74 | 7.3 |
| `range` 50 行、改 2 行（`range50_update2`） | 1207 | 117 | 10.3 |

剩下的时间里 C++ 只占几个百分点，其余是系统调用、`SystemCaller` 等 Python 框架和 System 自己的代码。再往下省要精简框架，不在这次范围内。

没有验证的：macOS、arm64 的实机；CI 和发版流程在 GitHub 上实际跑一遍；发布到 PyPI。
