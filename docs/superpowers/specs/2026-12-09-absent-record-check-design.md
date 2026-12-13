# get 靠读空记录返回的 None 在提交时校验 — 设计稿

- 日期：2026-12-09
- 状态：方案已与用户确认（补登记观察；count 恢复登记；get 的位置参数写法一起改），已实现，实施记录见 §10；PR #267（指向 dev），一路独立审查之后的修改见 §11；合并后发现的回归及修复见 §12。
- 基线：dev `5e04d12b`（#266 合并之后），分支 `fix/get-absent-check`
- 影响范围：
  - `hetu/data/backend/idmap.py`：读空记录带上那次读空的区间观察；
  - `hetu/data/backend/repo.py`：get 走读空记录时补登记观察；count 在 phantom_check=False 时也登记读空记录；get 的位置参数写法；
  - docstring（`get`、`range`、`count`、`RaceCondition`）、注释、文档（en / zh 的 advanced）、测试。
- **不改**：提交脚本（`commit_v2.lua`、`sqlite/commit.py`），CNT 原样复用；线协议与客户端 SDK；索引编码。

## 1. 背景

读空记录（`IdentityMap._absent`，代码里也叫 negative observation）记的是"本事务等值查询某个主键或 unique 值，读到了不存在"。它有两个用途：

- 提交时，本事务写入这个值撞上已有的行，判 `RaceCondition`（重试），而不是 `UniqueViolation`（`get_absent_unique_fields`）；
- 给 get 当缓存：同一事务里再 get 这个值，直接返回 None，不读库（`repo.py:464-470`）。

第二个用途有个洞。`range(..., phantom_check=False)` 在 unique 列（含复合 unique 索引）点查读空时，登记读空记录，但不登记区间观察。之后同一事务 get 这个值，get 走读空记录返回 None，既不读库，也不登记任何校验。提交时没有任何检查兜着这个 None：

- 别的事务在这期间插入了这个值；
- 或者 range 读到的是落后的副本，这个值其实早就在 master 上；

两种情况下，本事务照"不存在"做的决定都会静默提交。只要副本落后就能触发，不需要并发插入。本事务自己又写了这个值时不受影响：unique 检查带着竞态标记，照样判 `RaceCondition`。

dev `5e04d12b` 上的复现（SQLite、Redis 一致）：

| 先读空 | 再读 | get 拿到 | 提交 |
|---|---|---|---|
| unique 列 `range(phantom_check=False)` | `get` | 过期的 None | 照常提交（洞） |
| 复合 unique 索引 `range(phantom_check=False)` | `get` | 过期的 None | 照常提交（洞） |
| unique 列 `range(phantom_check=True)` | `get` | None | 判竞态 |
| id 点查 `range(phantom_check=False)` | `get(id=)` / `get_by_id` | None | 判竞态 |

读到的行没有这个问题：不论 phantom_check 开不开，读过的行提交时都校验 VER（`redis_model.py:1582`）。按 id 读空也没有：提交时由 `absent_ids_to_check` 确认仍然不存在，get(id=) 靠 range 留下的读空记录返回 None 时也会补上这条检查（`repo.py:276-280`）。

## 2. 来龙去脉

读空记录出现得比所有读空校验都早，校验是后来一层层加上去的，每一层都默认读空记录背后有校验：

- 2026-06-26 `59ef0cba`：`mark_absent` 随 upsert 的 unique 处理出现，用来把 unique 冲突判成竞态。
- 2026-09-21 `a8377add`、`fb76a124`、`1a71d6c2`：unique 检查挪到提交时；range 的 unique 点查读空也登记读空记录；get 再读同一个值走读空记录。当时读空在提交时都不校验，读空记录只是提示和缓存。
- 2026-09-24 `2f0e9a0f`：range 提交时校验读过的区间（phantom_check，默认开）。get 按非 id 索引读空也登记区间观察。从这时起，get 自己读空、range(phantom_check=True) 读空，背后都有一条 CNT，读空记录"顺带"有了校验。但两者之间没有关联：range(phantom_check=False) 照样登记读空记录，只是不登记观察。
- 2026-11-09 `19b59d57`：发现按 id 读空不校验，补上提交时"仍然不存在"的检查，并且专门处理了 get(id=) 靠 range 的 id 点查留下的读空记录返回 None 的情况。unique 列这边认为"由区间观察的 CNT 校验"（`idmap.py:296-297`、`redis_model.py:1588-1590` 的注释），没注意到 get 走读空记录返回的那条路根本不经过区间观察。
- 2026-12-09 #266：count 照搬 range 的登记，审查发现同一个洞。当时让 count 只在 phantom_check=True 时登记，range 的修复留到本稿。

所以问题在于：get 信任读空记录，却不管这条记录背后有没有校验。

## 3. 修法：get 靠读空记录返回 None 时，补登记那次读空的观察

和 id 那条路的做法一样（id 靠 `mark_absent_id` 补 NX，unique 列靠补登记观察补 CNT）。

### 3.1 读空记录带上那次读空的观察

`IdentityMap._absent` 从 `{表: set[(列, 值)]}` 改成 `{表: {(列, 值): RangeObservation | None}}`，值是登记这条读空记录的那次读空的区间观察：

- `_range_read`（range、get 读库都走它）在 unique 点查读空时登记读空记录，带上这次读的观察的快照。range 关掉 phantom_check 时不登记这条观察，但读空记录里存着它的快照；
- get 在"库里读到的都是本事务改走了的行"时补登的读空记录（`repo.py:490-493`），带上 get 自己登记的那条观察；
- count 带上它的 count 观察（`count=0`），见 §3.3；
- 按 id 读空（`mark_absent_id`）不带：id 的校验是 `absent_ids_to_check` 的 NX。

读空记录存的是快照（`RangeObservation.absent_snapshot`，审查后改，见 §11）：拷一份，不受之后截断读原地收窄的影响；count 的数目观察换成等价的空区间观察（数到 0 和读空是一回事）；读到的行照抄（合并后改，见 §12）。同一个值登记多次时留第一个不为 None 的。原来这里写的是"同一个点的快照彼此等价"，对 get 那处不成立，见 §12。

新增 `IdentityMap.absent_observation(表, 列, 值)`，返回存着的观察。`observed_absent`、`get_absent_unique_fields`、`_implied_by_unique` 只看键，不受影响。

### 3.2 get 走读空记录时登记这条观察

get 的读空记录分支（`repo.py:464-470`）返回 None 之前，用 `add_range_observation` 把 `absent_observation` 拿到的观察登记上：

- **正常路径不多一条校验。** `add_range_observation` 按（索引、边界、ids、members、missing、rows_only、count）去重。读空记录来自 get 自己、或 phantom_check 开着的 range / count 时，这条观察早已登记，再登记是空操作。连续 get、get 之后 upsert（SystemLock 就是这样）提交时的 CNT 条数都不变。只有原来漏掉的情况多一条 CNT。同一个点 count 自己登记的数目观察和读空快照去重键不同，提交时两条 CNT 内容相同，`_range_checks` 只发一条（审查后加，见 §11）。
- **不多读库。** get 走读空记录仍然不打远程，docstring 里"再次 get 同一值不再查询数据库"的约定不变。
- **校验的内容**：CNT 检查这个点上（复合索引带组前缀）库里仍然没有行。本事务之后又写了这个值时，`_implied_by_unique` 照常免掉它（unique 检查带竞态标记，等价）。count 来源的读空记录存的也是空区间快照，同样能免掉（审查后改）。
- 只读事务不提交，照旧什么都不校验。

### 3.3 count 恢复登记读空记录

#266 让 count 只在 phantom_check=True 时登记读空记录，就是为了躲开这个洞。洞补上之后，count 回到和 range 一样：phantom_check=False 数到 0 也登记（带上 count 观察），保住"插入撞车判竞态"。count 的 docstring 和文档里"关掉后什么都不登记"的说法要改掉。

### 3.4 不采用的修法

- **get 只信有校验的读空记录，其余去读库**：多一次读；get 文档"再次 get 同一值不再查询数据库"在这种情况下就不成立了；还要维护"有没有校验"的标记，而 `_range_read` 并不知道调用方会不会登记观察。
- **range(phantom_check=False) 不再登记读空记录**（#266 对 count 的做法）：丢了竞态判定。在落后的副本上读空、再插入这个值，会抛不重试的 `UniqueViolation`；读写分离下副本落后很常见。11-09 的设计稿和现有用例也写明 range(phantom_check=False) "只登记"。
- **get 走读空记录时现造一条点观察**：要能去重就得和原来那条完全一样，不如直接存。

## 4. get 的位置参数写法

现在（`repo.py:413`）只要 `index_name`、`query_value` 有一个是 None，就按 kwargs 写法解析：

- 两个都给时，多给的 kwargs 被静默丢掉：`get("name", "x", owner=7)` 不管 owner；复合索引上 `get("slot", 1, owner=7)` 反而报"要同时给出分组列"；
- 只给 `index_name` 时，悄悄改用 kwargs 里的字段：`get("owner", name="x")` 查的是 name。

改成和 range、count 的 `_range_query` 一样：

- `index_name`、`query_value` 都没给，才是 kwargs 写法；
- 否则是位置参数写法，两个都要给，只给一个报 `ValueError`；
- 位置参数写法里多给的 kwargs 是复合索引的分组值，和 `_group` 不能都给（报 `ValueError`，消息与 kwargs 写法相同）；单列索引上多给的，由 `resolve_group_` 报"不是复合索引"。

仓库和文档里没有受影响的调用：`LocalApp.get`、`hetu get` 只用 kwargs 写法；引擎内部的 `UpsertContext` 用位置参数写法，两个参数都给，不受影响（审查后更正）。

## 5. 对用户的语义变化

1. range / count(phantom_check=False) 在 unique 列点查读空之后，同一事务里 get 这个值返回的 None，提交时会校验：这个值已经存在就判 `RaceCondition`。原来静默提交。
2. count(phantom_check=False) 数到 0 之后，本事务插入这个值、撞上库里已有的行：判 `RaceCondition`（#266 里是 `UniqueViolation`，#266 审查前的版本是竞态）。
3. get 的位置参数写法：可以把分组值写成 kwarg；只给 `index_name` 或只给 `query_value` 开始报错。

## 6. 文档、docstring、注释

- `get`：读空记录也可能是 range / count 的点查登记的，get 靠它返回 None 时同样在提交时校验；`_group` 参数说明加上位置参数写法可以把分组值写成 kwarg。
- `range` 的 phantom_check：unique 点查读空之后，同一事务 get 这个值照样校验。
- `count` 的 phantom_check（中英）：去掉"什么都不登记"。
- `RaceCondition`（`base.py`）：触发条件加一条"按 unique 列 get 读空过的值已经存在"。
- 注释：`idmap.py` 的 `_absent`、`_absent_ids`、`mark_absent`；`redis_model.py:1588-1590`；`repo.py` 里 `_range_read`、count 登记读空记录的地方。
- 用户文档 en / zh 的 advanced，count 一节 phantom_check=False 那一条：去掉"什么都不登记"，跑 `check_translation`。
- #266 设计稿 §14"range 原有的同一个问题"后面注明已由本稿修复。

## 7. 测试计划

- `tests/test_backend_idmap.py`：`absent_observation` 存第一个不为 None 的观察；按 id 读空没有观察；值按 np 标量和 python 值归一。
- `tests/test_backend_session_basic.py`，放在 id 版用例 `test_id_absent_from_range_point_then_get_is_checked` 旁边：
  - range / count(phantom_check=False) 在 unique 列点查读空 → 别的事务插入这个值 → get 返回 None → 只写别的行：判 `RaceCondition`；没人插入时照常提交。
  - 校验只登记一次、不多读库：连续 get；range(phantom_check=False) 之后 get 两次；range(phantom_check=True) 之后 get。分别数观察条数和远程读的次数。
- `tests/test_composite_index.py`：
  - 复合 unique（Slot.slot 按 owner 分组）同一情况判竞态；
  - get 的位置参数：分组值写成 kwarg 能查到；和 `_group` 都给、单列索引上给、只给 `index_name` 或 `query_value`，都报 `ValueError`。
- `tests/test_backend_count.py`：`test_count_unique_point_absent` 的 phantom_check=False 部分改成新语义：get 返回 None，提交判竞态；插入同值判竞态。
- 变异检查：get 不补登记、`_range_read` 不存观察、count 不存观察、count 只在 phantom_check 时登记、get 位置参数照旧丢掉 kwargs，每个变异都要有测试失败。
- 全套测试：四个后端。

## 8. 分步与提交计划

1. 设计稿（本稿）。
2. `fix(get)`：读空记录带观察、get 补登记；注释、docstring；idmap、session_basic、复合索引的用例。
3. `fix(count)`：phantom_check=False 也登记读空记录；docstring、文档（中英）、#266 设计稿的注明；count 的用例。
4. `fix(get)`：位置参数写法；docstring；用例。
5. 设计稿补实施记录。

PR 指向 dev。

## 9. 风险

- **提交多一条 CNT**（master CPU）：只在原来漏掉的情况才有。正常路径靠登记时去重、提交时按内容去重，条数不变；count 之后 upsert 同值由 unique 检查代替，不发（审查后补上，见 §11）。
- **原来能提交的事务现在会判竞态重试**：这些事务原本就建立在过期的"不存在"上，重试是对的。读写频繁的值上可能多一些重试，但 get 本来就承诺了校验。
- **get 的位置参数写法收紧**：仓库里没有受影响的调用。用户代码里的 `get("索引", 字段=值)` 会开始报错，报错信息要写明怎么改。

## 10. 实施记录

在 worktree `.claude/worktrees/get-absent-check` 里做，按 §8 分四个提交：

| 步骤 | 提交 | 内容 |
|---|---|---|
| 1 | `39e3229b` | 设计稿 |
| 2 | `6d973b80` | 读空记录带上观察（`mark_absent(..., obs)`、`absent_observation`），get 走读空记录时补登记；注释、docstring（get、range、RaceCondition）；idmap、session、复合索引的用例 |
| 3 | `17699577` | count 在 phantom_check=False 时也登记读空记录；docstring、文档（中英）、#266 设计稿的注明；count 的用例 |
| 4 | `366b875a` | get 的位置参数写法；docstring；用例 |

和本稿的出入：

- get 位置参数只给 `index_name` 或只给 `query_value` 时的报错是新消息，msgid 新增，`.po` 按约定在发版时由 CI 同步；kwargs 和 `_group` 都给时沿用 kwargs 写法的原消息，不新增。

验证：

- 变异检查 9 个，每个都有测试失败：get 不补登记、`_range_read` 不存观察、count 不存观察、count 只在 phantom_check 时登记、`mark_absent` 后来的观察覆盖先来的、get 位置参数照旧丢掉 kwargs、只给一个不报错、照旧按"有一个是 None"分支、kwargs 和 `_group` 都给不报错。
- 全套测试：四个后端（redis、valkey、redis_cluster、sqlite）`pytest -n 8 tests/`，4323 passed、6 skipped，没有失败。
- 改过的源文件 ruff、basedpyright 无报错；改过的测试文件里原有的 ruff 报错（`test_backend_idmap.py` 6 条、`test_backend_session_basic.py` 2 条）和 basedpyright 报错（`test_composite_index.py` 49 条、`test_backend_session_basic.py` 3 条、`test_backend_idmap.py` 1 条）都是改动之前就有的，新加的用例里没有。
- 中英 advanced 的 `check_translation` 通过。
- `gen_api_docs.py` 能跑通，get 的新说明出现在 `docs/api/system.md`。按约定没有提交 docs/api。

## 11. 审查后的修改（一路独立审查）

审查结论：没有高危问题。确认了 1 条中等、5 条低危问题，还有几处文档不准和几个测试缺口。逐条核实后分三个提交：

| 提交 | 内容 |
|---|---|
| `ed20f4fd` | 读空记录存快照；内容相同的 CNT 只发一条；读空观察的报错带 observed absent |
| `246e0e82` | 没带观察的读空记录不信、照常读库；upsert 的查询值是 None 时直接报错 |
| `3a0ed58c` | 文档：读空记录的来源补上 count |

改了：

- **截断读把读空记录里的观察收窄了**（中，审查 M1）。
  - 读空记录原来存的是 `_range_read` 的观察对象本身。本事务自己在这个值上的行占满 range 的 limit 时，这个对象随后被 `shrink_observation_` 原地截断到那一行为止（`bounds` 收窄，`ids` 原地删）。
  - 那一行删掉或改走之后，get 靠读空记录返回的 None 只校验到截断点：id 排在截断点之后的并发插入漏掉，事务带着过期的 None 提交。
  - phantom_check=True 在 dev 上就漏（range 自己登记的就是截断后的那条），本稿原来的修法只补了 phantom_check=False 的一半。
  - 现在读空记录存 `RangeObservation.absent_snapshot` 拷出来的快照（§3.1）。phantom_check=True 时，range 自己登记的截断观察被完整快照包含，`_drop_covered` 去掉它，CNT 仍然只有一条。
- **同一个点的 count 观察和 range 观察去重键不同，提交时多发 CNT**（低，审查 L1）。
  - 实测比 dev 多一条内容逐字节相同的 CNT：count(phantom_check=False) → range → get；range(phantom_check=False) → count → get；gather(count, get) 之后再 get。count(phantom_check=False) 数到 0 → upsert 同值时多一条 CNT（dev 上没有 CNT，多一次副本读）。
  - 快照把 count 的数目观察换成等价的空区间观察，同一个点的读空观察去重键都相同，也能由 `_implied_by_unique` 免掉：count 之后 upsert 同值既不发 CNT，也不读库。
  - `_range_checks` 按（key、lo、hi、期望行数）去重，内容相同的 CNT 只发一条。dev 上原有的同类重复（同一个区间 count 和 range 都开着 phantom_check）也一并去掉。
- **读空观察校验失败时，报错和区间读一样**（低，审查 L2）。重试日志的注释让人凭 "Range changed Item.xxx" 判断要不要给那次 range 关掉 phantom_check，而 get 补登记的观察失败时报的也是这个。快照带 `absent` 标记，报错变成 "Range changed Item.name observed absent"，前缀不变。
- **`mark_absent` 的 obs 有默认值**（低，审查 L3）：以后有人漏传，get 会直接返回不校验的 None。现在没带观察的读空记录 get 不信，照常读库。
- **`upsert(name=None)` 的报错看不懂**（低，审查 L5）：原来要到里面调 get 时才报，报的是 get 位置参数写法的错。现在 upsert 先检查，新 msgid。
- **文档**：读空记录的来源补上 count（`RaceCondition`、insert 的 docstring、`_index.md` 中英，审查 D4）；本稿 §3.1、§3.2、§4、§5、§9 里被推翻或不准的说法原地改了（审查 D2、D3、D5）。
- **测试**：
  - 截断的点查：phantom_check 开 / 关 × 删掉 / 改走；
  - 提交时实际发出的 CNT 条数：连续 get、range(phantom_check=False) 后 get、count 和 range 交替、count 后 upsert、截断的点查（发的是整个点）；
  - count(phantom_check=False) 之后 get 不读库、只登记一次；没带观察的读空记录会读库；
  - 复合索引、id 点查加上 count 来源；upsert 传 None。

没改：

- **count(phantom_check=False) 之后 get 不再读库**（审查 L4）：直接用 count 那次读的 None，副本可能落后。写事务提交时判竞态重试；只读 System 拿到的是不校验的过期 None。这和 range(phantom_check=False) 一样，符合"只读不校验"的约定。
- **asyncio.gather 交错、副本落后的用例**（审查 T6、T7）：审查实测结果正确，提交侧和并发插入等价，不另加用例。

验证：

- 变异检查加到 15 个，每个都有测试失败。新增的 6 个：range 存观察本身、提交时 CNT 不去重、count 存数目观察、去掉 observed absent、没带观察的读空记录照样信、upsert 不检查 None。
- 全套测试：四个后端 `pytest -n 8 tests/`，4375 passed、6 skipped，没有失败；前两个提交各自导出成树，单独跑过相关测试，都通过。
- 改过的源文件 ruff、basedpyright 无报错；中英 `_index.md`、advanced 的 `check_translation` 通过。

## 12. 合并后发现的回归：删掉 / 改走那一行之后 get 两次

2026-12-13 下游项目撞到，分支 `fix/get-absent-own-moved`（指向 dev）。

- **现象**：事务里删掉一行（或者 update 把它的 unique 值改走），再按这个值 get 两次，提交报 `RACE: Range changed Item.name observed absent`。每次重试都一样，System 默认重试 9999 次，事务等于卡死。只 get 一次能提交。SQLite、Redis 一致。
- **原因**：§11 的 `ed20f4fd` 把三处登记读空记录的地方都改成存 `absent_snapshot`，快照清空 ids、members，意思是"这个点上库里没有行"。
  - `_range_read`、count 两处只在库里读空时登记，没问题。
  - get 那处（§3.1 第二条）登记时，库里读到的是本事务删掉、改走的那一行，合并本事务的改动之后才读空，快照却说库里没有行。
  - 第二次 get 靠读空记录补登记这份快照。提交时那一行还在库里（本事务的删除在检查之后才执行），1 行对不上 0 行。
  - `ed20f4fd` 之前这里存的是 get 自己登记的观察本身，没有这个问题。
- **修法**：`absent_snapshot` 照抄读到的行（拷一份），不再清空。
  - 库里读空的两处本来就没有行，行为不变。
  - get 那处的快照和 get 自己登记的观察去重键相同，第二次 get 补登记是空操作。提交时 `_implied_by_unique` 按"命中一行、该行有数据库态"免掉它：那一行的 VER 加上 unique 检查保证这个值上没有别的行，name 索引上不发 CNT，和只 get 一次时一样。
  - `mark_absent` 留第一个快照的理由改成"get 返回的 None 是第一次读空得出的"：同一个点的快照现在可能不同（一次库里没有、一次读到本事务删改的行），说明两次读看到的库不同。
- 按 id 读不受影响：本事务删掉的行在缓存里，`_cached_by_id` 直接返回 None，不登记读空记录。
- **用例**：
  - `test_backend_session_basic.py`：删掉 / 改走 × 之后是否插入同值，get 两次之后提交成功，name 索引上没有 CNT；
  - `test_composite_index.py`：复合 unique 版，删掉之后 get 两次、再插入同组同值；
  - `test_backend_idmap.py`：`absent_snapshot` 照抄读到的行，而且是拷贝（原观察之后被原地收窄不影响快照）。
  - 修之前这些用例都失败，报错和下游的一致。
