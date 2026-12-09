# SessionRepository.count：只数不读 — 设计稿

- 日期：2026-12-09
- 状态：已实现，PR #266（指向 dev）。实施记录见 §13；一路独立审查之后的修改见 §14。与用户确认的几项：
  - `phantom_check`、`_group` 只收关键字（§3.1）；
  - `hetu count` 命令行、`Table.servant_count` 这次不做（§8）；
  - 审查后：位置参数写法里多给的 kwargs 当分组值，range 一起改；range 原有的读空记录问题另开 PR（§14）。
- 基线：dev `36572fd0`，分支 `feat/repo-count`
- 影响范围：
  - `hetu/data/backend/repo.py`：`SessionRepository.count`，并从 `range` 抽出参数解析；
  - `hetu/data/backend/idmap.py`：`RangeObservation.count`、去重键；
  - `hetu/data/backend/base.py`：`BackendClient.range_count_`；
  - `hetu/data/backend/redis_model.py`：`range_count_`、CNT 期望值、`_drop_covered`；
  - `hetu/data/backend/redis/client.py`、`hetu/data/backend/sqlite/client.py`：`zlexcount_` 原语；
  - `hetu/local.py`：`LocalApp.count`；
  - master 读守门的三份清单、文档（zh / en）、随包 skill、测试。
- **不改**：
  - 线协议与两个客户端 SDK、订阅；
  - 提交脚本（`commit_v2.lua`、`sqlite/commit.py`），CNT 原样复用；
  - `range` 的行为、索引编码。

## 1. 背景

排行榜要显示"我的排名"：名次 = 分数比我高的人数 + 1。现在只能用 `range(limit=-1)` 把区间里的行全读出来再数。名次越靠后读得越多：每一行都要取一次；事务提交时，每一行还要在 master 上校验一次版本。

索引本来就是 lex zset，用 `ZLEXCOUNT` 数区间是 O(log N)：跳表编码如此；不超过 128 个 member 时是 listpack 编码，复杂度 O(N)，但 N 很小。提交脚本的 CNT 检查已经在用它（`commit_v2.lua` 的 CNT 分支），SQLite 的 store 也有 `zlexcount`（`hetu/data/backend/sqlite/store.py:649`）。

## 2. 目标与非目标

目标：

- `ctx.repo[Comp].count(...) -> int`：数索引区间里有几行，不读行。区间写法、分组值、参数校验和报错都与 `range` 一致。
- 事务语义与 `range` 对齐：结果算上本事务自己的增删改；`phantom_check=True` 时登记一条观察，提交时校验数目。
- 读走 `master_or_servant`，不新增 master 读，不加 PUBLISH。
- Redis、SQLite 两个后端都实现。
- `LocalApp`（Sandbox 和 `hetu shell` 用）加 `count`。headless 的 `s[Comp]` 就是 `SessionRepository`，自动可用。

非目标（理由见 §8）：

- 客户端 SDK 与协议、订阅；
- `hetu count` 命令行和 `Table.servant_count`；
- 一次调用数多个组；
- 按 id 打破并列的"唯一名次"。

## 3. 接口

### 3.1 签名

```python
async def count(
    self,
    index_name: str | None = None,
    _left: IndexScalar | None = None,
    _right: IndexScalar | None = None,
    *,
    phantom_check: bool = True,
    _group: Mapping[str, Any] | None = None,
    **kwargs: tuple[IndexScalar, IndexScalar] | IndexScalar,
) -> int:
```

照 `range` 的签名去掉 `limit`、`desc`。

**`phantom_check` 和 `_group` 只收关键字（已确认）。** 如果照搬 `range` 的参数位置，`phantom_check` 会从第 6 个位置参数挪到第 4 个。从 `range` 改过来的 `count("score", lo, hi, 10)` 会把 10 当成 `phantom_check`（真值），悄悄吃掉，不报错。只收关键字后，这样写会直接报 `TypeError`。`count("score", lo, hi)` 和 kwargs 写法不受影响。

### 3.2 区间写法

和 `range` 完全一样，由同一段代码解析（§4.1）：

- 两种写法：
  - kwargs：恰好一个 `字段=(下界, 上界)`，其余 kwarg 是复合索引的分组值；
  - 位置参数：`index_name, _left, _right`，分组值用 `_group` 给，或者直接写成 kwarg，如
    `count("level", 1, 10, zone=3)`（审查后改，见 §14）。
- 区间：
  - 默认闭区间，字符串边界可以加 `(` / `[` 前缀；
  - 数值字段可以传 ±inf；
  - 整数越界钳到类型极值，小数边界向区间内取整。
- `_right` 省略即点查：数这一个值上有几行。
- 复合索引要给出全部分组列；单列索引不能给分组值。
- 以下情况抛的异常和消息与 `range` 相同：下界大于上界、字符串字段给数字边界、索引不存在等。
- 空区间返回 0，不访问数据库。例如两端都是开区间且值相同，或整数列的区间里没有整数。

### 3.3 返回值

Python `int`，数的是本事务眼里的数据（§5）。

提交序号列（`commit_seq`）的索引有个例外，与 `range` 相同：本事务 insert 的行还没有号，不在这个索引上，所以数不到。

## 4. 实现

### 4.1 参数解析：从 range 抽出来

`range` 开头的参数处理（`hetu/data/backend/repo.py:580` 起）抽成一个内部方法，`range` 和 `count` 共用：

- 把 kwargs 拆成区间和分组值；
- 检查 `index_name` 是否存在；
- 调 `resolve_group_` 规范化分组值。

报错消息里的方法名作为参数传入（"range 的 kwargs 写法…" / "count 的 kwargs 写法…"）。`range` 的行为不变。

### 4.2 后端：range_count_

`BackendClient` 加一个内部方法：

```python
async def range_count_(
    self, table_ref, index_name, left, right, *, group=None
) -> tuple[int, RangeObservation]:
```

由 `RedisModelClient` 实现，两个后端共用：

1. 调 `zrange_args_(table_ref, index_name, left, right, False, group)`：规范化区间，得到要读的 zset key（复合索引是这一组的 key）。参数不合法会在这里抛异常，和 range 是同一处。
2. 空区间返回 0，不访问数据库；否则 `n = await self.zlexcount_(key, lo, hi)`。
3. 构造观察：`RangeObservation(index_name, ids=[], bounds=(lo, hi), members=[], query=(lo[1:], hi[1:]), key=key, count=n)`。

两个子类各加一个原语 `zlexcount_(key, lo, hi) -> Awaitable[int]`：

- Redis：直接交出 `self.aio.zlexcount(...)` 的 awaitable，同 `zrange_bylex_`；
- SQLite：`self.run_(SQLiteStore.zlexcount, ...)`。它用 `count(*)` 扫整个区间，开发后端不考虑性能。

ZLEXCOUNT 在 redis-py 的 `READ_COMMANDS` 里。cluster 模式下，servant 会和 ZRANGE 一样把它发到副本。

### 4.3 SessionRepository.count

```python
index_name, left, right, group, group_values = ...  # §4.1 的共用解析
client = self._session.master_or_servant
n, obs = await client.range_count_(ref, index_name, left, right, group=group)
# unique 列点查读空：登记"观察到不存在"，同 _range_read
# 本事务改动的修正（§5）
if phantom_check:
    idmap.add_range_observation(ref, obs)
return result
```

- 一次 count 只访问一个节点、一次往返。
- unique 列点查（如 `name=("x", "x")`）在库里数到 0、且 `phantom_check` 开着时，登记"观察到不存在"（`mark_absent`），做法和 `_range_read` 一样。这样之后撞上 unique 约束时判竞态，而不是 `UniqueViolation`。`phantom_check=False` 时不登记（审查后改，原稿是不管开没开都登记，原因见 §14）。
- 观察的 `point` 留空（None），不参与 `_implied_by_unique`（§6.2）。
- docstring 中英双语。要写明：
  - 提交时只校验数目；
  - 同分同名次的并列规则；
  - 提交序号列的例外；
  - `phantom_check=False` 时可能有偏差（§5）。

## 5. 本事务改动的修正

结果按下式算：

> 库里的数
> − 本事务删掉或改走的库里行中，原值落在区间里的行数
> + 本事务 insert 或 update 进来的行中，当前值落在区间里的行数

两项都用现成的 `LocalIndex`（`idmap.local_index`）算：

- 减项：`moved_between(lo, hi, ...)`；
- 加项：`len(placed_between(lo, hi, ...))`。

区间用观察里的 `query`，排序键与 range 相同（`client.index_sort_keys_`）。update 过但这一列没变的行，以及改回原值的行，两项都不计，按库里的数算。

- **要精确，不能用 `_moved_in_range`。** 本事务删改的行不超过 16 行时，它故意全部算上（`hetu/data/backend/repo.py:853`），只是为了多读几行索引；count 要的是准确的数。
- **修正在读库之后算。**
  - 读库期间，同一事务的别的协程可能写了这张表（`asyncio.gather`）。结果会算上这些写入，相当于它们先执行。
  - range 是在读库之前算，因为要据此决定多读几行。两种做法都对应某个顺序执行，都对。
- **结果不小于 0。**
  - range 是按库里实际读到的 id，拿掉本事务删改的行（`hetu/data/backend/repo.py:768`）；count 只能按缓存里的原值做减法。
  - 缓存里的行可能来自较新的节点，而 count 打到了落后的副本：副本里还没有这一行，或者还是旧值。这时减法会少算，极端情况下是负数。所以结果取 `max(0, …)`。
  - `phantom_check=True` 时，提交会发现这类偏差。有删改，事务就一定会提交：
    - 删改的行有 VER 校验，提交时库里还是读到的那个版本、在原值上；
    - CNT 再校验库里的数没变。
    - 两者合起来，说明提交那一刻的结果就是返回的数（§6.1）。
  - `phantom_check=False` 时不做校验。结果是"某个节点某一刻的数，加上本事务的改动"，副本落后时可能有偏差，文档写明。
  - 只读 System 没有本事务的改动，不受影响。
  - 之前提过用 ZMSCORE 在同一节点确认原 member 在不在，不采用。如果节点上那一行是旧值、旧值也在区间里，ZMSCORE 查不到原 member，就不会减，结果反而多算；而这时 master 上的数和副本一样，CNT 也发现不了。

## 6. 提交时的校验

### 6.1 语义：只校验数目

`range` 防幻读靠两样东西合起来：

- CNT 校验区间里的行数没变；
- VER 校验读到的每一行没被改过。

所以能保证"区间里还是那些行"。count 不读行，只有 CNT：一行出、一行进，数目不变，就能通过。

这对 count 是对的，因为它观察到的只是一个数：

- 提交脚本在写入之前，原子地做完全部检查。提交那一刻数目没变，这次读就可以当作发生在提交那一刻。
- 再加上本事务自己的改动（删改的行有 VER），返回的数就是提交那一刻的正确结果。

所以 docstring 和文档要写"数目变了才算冲突"，不能照抄 range 的"区间变了"。

### 6.2 观察：RangeObservation 加 count

`RangeObservation`（`hetu/data/backend/idmap.py:37`）加一个字段 `count: int | None = None`：

- count 读的观察：值是库里数到的原始数（修正之前），`ids`、`members` 为空；
- range 的观察：照旧是 None。

现在代码把 `ids` / `members` 当成"区间里的全部内容"，有 4 处要按 `count` 分支：

| 位置 | 不改的后果 |
|---|---|
| `_range_checks` 的 CNT 期望值 `len(obs.ids)`（`hetu/data/backend/redis_model.py:1160`） | 期望值永远是 0：只要 count > 0，事务每次提交都冲突，重试也一样 |
| `add_range_observation` 的去重键（`hetu/data/backend/idmap.py:652`） | 键里没有数目：同一区间 count 两次、数不同，会被并成一条；count 和同区间读空的 range 会撞键，后登记的那条被吞掉 |
| `_drop_covered` / `_covers`（`hetu/data/backend/redis_model.py:1167`） | 靠 members 判断包含：range 读空、count 读到 n>0 时，其中一条会被当成"被覆盖"丢掉（详见表下） |
| `_implied_by_unique`（`hetu/data/backend/idmap.py:862`） | 按 `len(obs.ids)` 判断"命中一行"还是"读空"。给 count 观察填了 `point` 的话，会被当成读空，可能省掉不该省的 CNT |

`_drop_covered` 那一行的后果：两次读之间有并发写、提交前又改回原样时，前后两次读互相矛盾，却不会被发现。现在两条 range 观察之间的同类情况两条都保留，一定能发现。

改法：

- CNT 期望值：`obs.count if obs.count is not None else len(obs.ids)`。必须是库里的原始数：提交脚本在写入之前检查，如果存成修正后的数，本事务有改动落在区间里时，每次重试都会冲突。
- 去重键加上 `obs.count`。
- `_drop_covered` 只在 range 观察之间比较。count 观察原样保留，各发一条 CNT：
  - 它不能当覆盖方：它只保证数目，不保证是哪些行；
  - 当被覆盖方时，本来可以由覆盖它的完整读推出来，但为省一条 CNT 多写一套判断不值得。
- `inconsistent_range` 和取行一致性核对（`_range_checks` 前半段）对 count 观察天然是空操作（没有 `missing`、`ids`），不用改。

提交脚本（`commit_v2.lua`、`hetu/data/backend/sqlite/commit.py`）的 CNT 不用改。

### 6.3 只读 System 不校验

`Session.commit()` 只在有脏数据时才提交（`hetu/data/backend/session.py:168`）。所以只读 System 登记的观察都不会被校验，range 也一样。

每次 count 都重新随机选节点，几个组分开数，加起来不是同一时刻的数：

- 玩家正好换阵营，可能被算两次或漏掉；
- 自己那一行和 count 读自不同副本时，可能把自己也算进"比我高"里。

展示用可以接受，文档写明。要按名次做决定（比如发奖励），就在写数据的 System 里数，提交时统一校验。

### 6.4 热区间

"(我的分数, +inf)"在活跃游戏里是热区间：有人的分数越过我，CNT 就会失败。如果在会提交的 System 里算名次只是为了展示或记日志，应关掉 `phantom_check`。文档写明。

## 7. 守门与周边

- **master 读守门的三份清单都加上 `"range_count_"`**：
  - `tests/test_arch_master_reads.py:25` 的 `READ_METHODS`；
  - `tools/master_read_audit.py:33` 的 `READ_METHODS`；
  - `tests/fixtures/read_counts.py` 的 `RANGE_METHODS`。

  这几份都是手工维护的清单。漏加不会有测试报错，守门对 count 就失效了。
- **LocalApp.count**（`hetu/local.py`）：照 `LocalApp.range` 包一层。Sandbox 是它的子类，一并可用。
- **headless**：`s[Comp]` 就是 `SessionRepository`，不用改。它默认 `only_master=True`（`hetu/headless.py:383`），读的是 master，和它的 get / range 一样。
- **i18n**：新的报错消息包进 `_()`，`.po` 不手动改。
- **docs/api** 不提交。

## 8. 不在本次范围的事，以及理由

- **客户端 SDK、协议、订阅**：count 只在服务端用。
- **`hetu count` 命令行、`Table.servant_count`（已确认这次不做）**：要多一个公开的非事务后端方法、一个子命令，以及对应的文档和测试。有需要另做。`hetu shell` 里可以直接用 `app.count`。
- **一次调用数多个组**：
  - 全服名次照需求，用各组 count 相加，可以 `asyncio.gather` 并发；
  - 合进一个调用，要发明"多个分组值"的写法，而 `faction=[1, 2]` 会被 `_is_bounds` 当成区间（`hetu/data/backend/repo.py:67`），有歧义；
  - 一致性也不会更好：各组本来就各自是一个 zset。
- **全服、阵营两种名次都要**：
  - 同一个字段只能有一个索引（索引以字段名命名），不能既按阵营分组、又有全局索引；
  - 复合索引也不支持跨组扫描；
  - 两种都要的话，另加一列（或另一个组件）建单列索引，代价是每次改分数多写一个 zset。

  这是应用的建模选择，文档里提一句。
- **并列与唯一名次**：`count(>) + 1` 是"1224"式名次，同分同名次。区间按值给，写不出"同分里 id 比我小的"。要让先达到的人排在前面，就把时间编进分数（一列 int64）。文档写明。
- **浮点分数的 NaN**：索引编码里，NaN 排在 +0 和最小正规数之间（约 1.1e-308 处），所以 `count(score > 0)` 会把 NaN 也算进去。这是既有行为，改编码要迁移索引，不在本次范围。文档建议写入时拦掉 NaN。

## 9. 文档

en 和 zh 在同一个提交里手工改，提交前对每对文件跑 `scripts.translate_new_content.check_translation`，不单独改 zh。

- `advanced.md`：在"查不到就插入"之后、"binlog 式同步"之前，加一节"只数不读：`count`"：
  - 写法和复杂度：区间写法同 range；ZLEXCOUNT 是 O(log N)，不会随名次靠后变慢。
  - 排行榜例子：
    - 我的排名 = `count(score > 我的分数) + 1`；
    - 数值字段的"大于"写成 `score=(f"({my_score}", np.inf)`，整数也可以写 `my_score + 1`；
    - 复合索引按阵营分组时，把各组的 count 相加；
    - 同分同名次。
  - 事务语义：
    - 算上本事务的改动，提交时只校验数目；
    - 只读 System 不校验，分组相加的不是同一时刻的数；
    - 热区间建议关掉 `phantom_check`；
    - `phantom_check=False` 时，副本落后可能有偏差。
- `concepts.md` 复合索引那一条（`docs/en/concepts.md:75`）：补一句"数区间里有几行用 `count()`；跨组的数，把各组的 count 相加"。
- `_index.md` 的"事务冲突与重试"：在 range 那条之后加一条，说明 `count()` 提交时只校验数目。
- 随包的 `hetu/skills/building-on-hetu/SKILL.md`：Composite index 那一条补上 `count(level=(10, 20), zone=3)`。

## 10. 测试计划

新建 `tests/test_backend_count.py`，默认跑全部后端；TDD 时用 `HETU_TEST_BACKENDS=redis` 或 `sqlite`。

区间写法与报错：

- 单列索引：
  - 闭区间、`(` 开区间、±inf；
  - 点查：`_right` 省略，以及 `lo == hi`；
  - 空区间返回 0，且不访问数据库；
  - int8 列（`Item.used`）上 `(0, 1000)` 钳到 127；
  - float 列（`Item.model`）。
- 复合索引（`Slot.level`，按 `zone` 分组）：
  - 组内计数；
  - 以下情况抛的异常类型与 range 相同：漏给分组值、单列索引给了分组值、kwargs 给了两个区间、下界大于上界、字符串列给数字边界。
- kwargs 写法与位置参数写法结果相同。

与 range 比对（核心）：在同一事务状态下，断言 `count(q) == len(range(q, limit=-1))`。

- 查询覆盖：单列索引、复合索引、提交序号列。
- 事务状态覆盖：
  - 本事务 insert 的行在区间内、在区间外；
  - update 进区间、出区间、在区间内改值；
  - delete 区间内的行；
  - 复合索引改分组列（行换组）；
  - insert 之后又 delete；update 之后改回原值；
  - 提交序号列：本事务 insert 的行数不到。

提交校验：

- count 之后，别的事务插进区间，本事务写一行再提交：RaceCondition。
- 一行出、一行进（数目不变）：提交成功。
- `phantom_check=False`：别的事务插进区间，不冲突。
- 本事务的行落在区间里，count 之后提交：不冲突（守住"CNT 存原始数"）。
- 守住 `_drop_covered`：同一区间先 range 读空；别的事务插入一行；再 count，读到 1；别的事务再删掉这行；本事务提交：RaceCondition。
- 守住去重键：同一区间 count 两次读到不同的数，提交前数又改回：RaceCondition。
- unique 列点查 count 为 0（`phantom_check` 开着）；别的事务插入同值；本事务再 get 这个值得到 None、再插入同值：RaceCondition，而不是 UniqueViolation。`phantom_check=False` 时什么都不登记，之后 get 照常读库（审查后改，见 §14）。
- 只读事务退出时不访问 master。
- 结果不小于 0：本事务读进区间里唯一的一行；别的事务删掉它；本事务再删、再 count：返回 0；提交时 RaceCondition。

单元测试（放在 `tests/test_backend_client.py` 一带）：

- `_range_checks` 为 count 观察发的 CNT，期望值是 `obs.count`；
- `_drop_covered` 不丢 count 观察；
- 去重键能区分数目。

守门与周边：

- `tests/test_master_read_budget.py::test_plain_transaction_read_never_touches_master` 里加一次 count，master 读仍为 0。
- `test_audit_plugin_wraps_every_backend_read_method` 会自动覆盖新加进清单的 `range_count_`。
- Sandbox（`tests/test_testing_sandbox.py`，仿 `test_sandbox_range`）：`sb.count` 的位置参数写法与 kwargs 写法。

## 11. 分步与提交计划

1. 观察：`RangeObservation.count`、去重键、CNT 期望值、`_drop_covered`，加单元测试。只动提交路径，range 已有的测试要全部通过。
2. 后端：`range_count_`、两个 `zlexcount_` 原语、三份守门清单。
3. `SessionRepository.count`：从 range 抽出参数解析，实现修正和观察登记，加 `test_backend_count.py`。
4. `LocalApp.count` 与 Sandbox 测试。
5. 文档：en / zh 的 advanced、concepts、_index，以及 SKILL.md。

PR 指向 dev。

## 12. 风险

- 第 1 步改的是 range 也会走的提交路径（去重键、`_drop_covered`、CNT 期望值）。count 观察与 range 观察分开处理，range 观察的行为不变，由现有的防幻读测试守住。
- 从 range 抽出参数解析后，报错消息里的方法名改为参数传入。现有测试有断言中文消息的，要确认照常通过。

## 13. 实施记录

基于 dev `36572fd0`，按 §11 分五个提交：

| 步骤 | 提交 | 内容 |
|---|---|---|
| 1 | `bd4f19cf` | `RangeObservation.count`；CNT 期望值、去重键、`_drop_covered`、`_implied_by_unique` 按它分支 |
| 2 | `39911359` | `range_count_`、两个 `zlexcount_` 原语、三份 master 读守门清单 |
| 3 | `0ea97b4a` | `SessionRepository.count`，以及从 range 抽出的 `_range_query` |
| 4 | `da5e6d33` | `LocalApp.count`（Sandbox 和 `hetu shell` 里的 `app.count`） |
| 5 | `caf8aac7` | 文档（en / zh）、随包 skill |

和本稿的出入：

- `RangeObservation` 多了一个只读属性 `expected_rows`：count 观察是 `count`，range 观察是 `len(ids)`。CNT 的期望值用它。
- `_implied_by_unique` 除了靠 `point` 为 None，还显式排除 count 观察。以后有人给 count 观察填了 `point`，也不会被当成读空。
- range 的那条 kwargs 报错改成带 `{method}` 的消息，msgid 变了。`.po` 按约定在发版时由 CI 同步。
- `hetu shell` 没有把 `count` 预置成裸名字，和 range 一样用 `app.count`，banner 和帮助文字不变。

验证：

- 测试：
  - 新文件 `tests/test_backend_count.py`，13 个用例；
  - `tests/test_backend_client.py` 加了 `test_count_observation_checks`、`test_range_count_matches_range`；
  - `tests/test_master_read_budget.py`、`tests/test_testing_sandbox.py` 各加一处。
- 变异检查：对 10 处关键实现各做一个变异，每个都有测试失败。变异的地方是 CNT 期望值、去重键、`_drop_covered`、`_implied_by_unique`、`mark_absent`、钳到 0、moved / placed 两项修正、观察登记、报错里的方法名。
- 全套测试：四个后端（redis、valkey、redis_cluster、sqlite）`pytest -n 8 tests/`，4290 passed、6 skipped，没有失败。
- `gen_api_docs.py` 能跑通，`count` 出现在 `docs/api/system.md` 和 `docs/api/local.md`。按约定没有提交 docs/api。
- 本分支改过的文件 ruff 无报错。仓库里另有两处原有的 ruff 报错，CI 不跑 ruff，没有动：
  - `hetu/data/backend/sqlite/commit.py` 的 SIM102；
  - `tests/test_testing_sandbox.py` 的 RET501。

## 14. 审查后的修改（一路独立审查）

审查结论：没有高危问题。确认了 3 条低危问题，其中 2 条是 range 原有的；另有 4 处文档不准，以及几个测试缺口。逐条核实后分四个提交：

| 提交 | 内容 |
|---|---|
| `6413cfeb` | fix(range)：位置参数写法里多给的 kwargs 当分组值 |
| `ad4b3268` | fix(count)：只在 phantom_check 时登记"观察到不存在" |
| `da0cbcd4` | test(count)：补审查指出的测试缺口 |
| `66d805db` | docs(count)：NaN 的位置、只读 System 的自算、phantom_check=False 的旧数（中英） |

改了：

- **count 只在 `phantom_check=True` 时登记"观察到不存在"**（审查第 1 条 count 这一侧）。后来 range 的修复让 get 补登记那次读空的观察，count 又恢复成不看 phantom_check 都登记，见 `2026-12-09-absent-record-check-design.md` §3.3。
  - 原来不看 phantom_check：`count(phantom_check=False)` 在 unique 值上数到 0 后，同一事务里 get 这个值会直接返回 None，提交时也没有任何校验。别的事务这期间插入了这个值，本事务照样提交。
  - 现在 `phantom_check=False` 时什么都不登记，docstring 和文档里"什么都不登记、不校验"的说法才成立。
- **位置参数写法里多给的 kwargs 当分组值**（审查第 3 条）。这是 range 原有的问题，与用户确认后在共用的 `_range_query` 里一起改：
  - 复合索引上 `range("level", 1, 10, zone=3)` / `count(...)` 现在能用了；
  - 单列索引上多给的 kwargs 报 ValueError，原来是静默丢掉、数的是整个区间；
  - 分组值写成 kwarg 又给了 `_group`，报 ValueError。

  range 的行为随之改变：原来被静默忽略的写法会报错。仓库里没有这样的调用。
- **文档**：
  - NaN 的位置写准：排在最小的那些正数之间，约 1.1e-308 处，原来写的"0 的紧上方"不准；
  - 只读 System 一条补上：自己那一行和 count 来自不同副本时，会把自己算进"比我高"里，名次至少低一位；
  - phantom_check=False 一条补上：数出来的可能是旧的；
  - SKILL.md 的 CRUD 列表加上 count。
- **测试**：
  - count 读空后，两种 phantom_check 下后续 get 的行为；
  - 副本滞后、少数一行时，提交由 CNT 判竞态（用 patch 模拟）；
  - 浮点 NaN 的位置；
  - 提交序号列上没有号的行换组；
  - 只读事务确实登记了观察；
  - Sandbox 透传 phantom_check；
  - 位置参数多给 kwargs 时的报错，以及复合索引上的写法。

没改：

- **range 原有的同一个问题**：`range(phantom_check=False)` 读空后，get 会返回过期的 None。与用户确认另开 PR 修。已修，见 `2026-12-09-absent-record-check-design.md`。
  - 思路：get 走读空记录返回 None 时，只信有提交校验撑着的记录，其余去读库；phantom_check=False 的读空记录仍用来把 unique 冲突判成竞态。
  - `get(index, value, **kwargs)` 的位置参数写法同样会丢掉多给的 kwargs，到时一并看。
- **审查第 2 条**：本事务盲插一个库里已有的 id 时，count 比 range 多 1。count 只能假定 insert 的行不在库里；range 读到同 id 的库里行会把它拿掉。
  - 这样的事务提交时主键冲突，注定失败。
  - 只有在 phantom_check=False、且提交前那一行恰好被别人删掉时，错的数才会随提交成功。
  - 要修就得读库，不值得，也不写进用户文档。
- **空区间也登记观察**，提交时白做一次 ZLEXCOUNT：和 range 一致，开销可以忽略。
- **索引里残留了行已不在的 member** 时，count 照数，CNT 也照样通过（range 会报 InconsistentRangeRead）。这是数据已经损坏的场景，count 不读行，发现不了。
- **Redis Cluster 下 count 走副本**：redis-py 的 READ_COMMANDS 里有 ZLEXCOUNT，和 ZRANGE 走同一条路由。测试集群没有副本，测不到，只能靠读源码确认。

验证：

- 全套测试：四个后端 `pytest -n 8 tests/`，4298 passed、6 skipped，没有失败。
- 变异检查加到 12 个（新增：不看 phantom_check 都登记读空、位置参数写法照旧丢掉 kwargs），每个都有测试失败。
- 前两个提交各自导出成树，在 SQLite 上单独跑 `test_backend_count.py`、`test_testing_sandbox.py`，都通过。
- 中英 advanced 的 `check_translation` 通过。
