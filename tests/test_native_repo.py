"""
`ctx.repo`（C++ 内核）和朴素模型（fixtures/txn_model.py）逐步比对，发给数据库的命令、提交的内容再和录下来的（tests/data）比。
两边怎么比见 fixtures/txn_fuzz.py。

- 随机的事务：对模型。种子固定，哪个种子失败了，用 `HETU_FUZZ_SEEDS=种子:种子+1` 重放；给大的范围就是长时间的模糊测试。
  Redis 上 C++ 自己收发，内存后端上是 C++ 等客户端的 Python 方法，两条路都走；内存后端上另有随便凑的组件；
- 几个协程、别的事务同时在写，读到的是哪一刻的库没有约定，不能逐步对：提交成功的，要能排出一个先后，在模型上照做一遍，结果都一样；
- 少见的写法、不合法的参数、各种来历的行，随机碰不全，另外挨个试一遍。和走哪条路没关系的，在内存后端上跑，快得多，没有 Docker 也
  能跑。

改事务的语义：先改模型，再改内核，然后重新录，见 fixtures/recorded.py。
"""

import asyncio
import copy
import itertools
import math
import os
import random
import re
from collections.abc import AsyncIterator, Callable, Iterator
from typing import Any

import numpy as np
import pytest
import redis.asyncio
from fixtures.recorded import Recording, recorded
from fixtures.redis_tap import Command, RedisTap
from fixtures.txn_fuzz import (
    INSTANCE,
    SHAPES,
    Fuzz,
    MemoryReal,
    Model,
    Real,
    RedisReal,
    agree,
    describe,
    error_text,
)
from fixtures.txn_script import (
    COMPONENTS,
    IDS,
    RANDOM_COMPONENTS,
    Comp,
    Entry,
    Op,
    Pair,
    Rare,
    Unit,
    Values,
    every_option,
    every_question,
    odd_values,
    uniques,
)

from hetu.common.snowflake_id import SnowflakeID
from hetu.data.backend import Backend, RaceCondition, Session, UniqueViolation

SnowflakeID().init(1, 0)

pytestmark = pytest.mark.filterwarnings("ignore")


def _seeds(default: int) -> range:
    start, _, stop = os.environ.get("HETU_FUZZ_SEEDS", f"0:{default}").partition(":")
    return range(int(start), int(stop))


def make_session(backend: Backend) -> Session:
    return backend.session(INSTANCE, 1)


@pytest.fixture(scope="module")
async def redis_real(ses_redis_service) -> AsyncIterator[Real]:
    """
    "副本"其实也是 master：没有复制延迟，读到的才是确定的；master_weight 是 0，读该走副本的都走副本，命令发给了谁也能比
    """
    url = ses_redis_service[0]
    tap = RedisTap()
    others = Backend({"type": "redis", "master": url})
    others.post_configure(components=[])
    backend = await tap.backend(url, master_weight=0)
    real = RedisReal(
        tap, make_session(backend), lambda: others.session(INSTANCE, 1), COMPONENTS
    )
    async with redis.asyncio.Redis.from_url(url) as real.raw:
        yield real
    await tap.close()
    await others.close()


type StartFuzz = Callable[..., Fuzz]


@pytest.fixture
def start_fuzz(monkeypatch) -> StartFuzz:
    def start(seed: int, real: Real, log: Recording | None = None, comps=COMPONENTS):
        monkeypatch.setattr(SnowflakeID(), "next_id", real.new_id)
        return Fuzz(seed, comps, real, log)

    return start


# ================================ 随机的事务 ================================


@pytest.mark.parametrize("seed", _seeds(16))
async def test_random_transactions(seed, start_fuzz, redis_real):
    await start_fuzz(seed, redis_real).run(30)


@pytest.mark.parametrize("seed", _seeds(60))
async def test_random_transactions_in_memory(seed, start_fuzz):
    """同样的事务，在不经过内核连接池的后端上"""
    await start_fuzz(seed, MemoryReal(COMPONENTS)).run(30)


@pytest.mark.parametrize("seed", _seeds(60))
async def test_random_components(seed, start_fuzz):
    """随便凑的组件：各种类型的列、各种索引都碰得到"""
    picked = random.Random(seed).sample(RANDOM_COMPONENTS, 3)
    real = MemoryReal(picked)
    await start_fuzz(seed, real, comps=dict.fromkeys(picked, 1)).run(20)


# 从前 1500 个种子里挑的：先看走到了内核里多少没走到过的分支，再看输出里有多少没见过的样子（哪种命令、哪种检查、哪种报错的
# 组合），每 KB 带来的新东西最多的先挑，到一百多 KB 为止。607、1078、2527 是补的：提交时要先核对被顶替的行
RECORDED_SEEDS = (
    96, 154, 190, 293, 375, 399, 606, 607, 886, 1078, 1147, 1227, 1346, 1431, 1438, 2527,
)  # fmt: skip


@pytest.mark.parametrize("seed", RECORDED_SEEDS)
async def test_recorded_transactions(seed, start_fuzz, redis_real):
    """同样是随机的事务，发给 Redis 的每条命令、每次提交的内容、报错的文案都和录下来的一样"""
    with recorded("native_repo_transactions", f"种子 {seed}") as log:
        await start_fuzz(seed, redis_real, log).run(10)


@pytest.mark.parametrize("seed", RECORDED_SEEDS)
async def test_recorded_transactions_in_memory(seed, start_fuzz):
    """不经过内核连接池的后端，要的东西和 Redis 上发出去的命令一样"""
    with recorded("native_repo_transactions", f"种子 {seed}") as log:
        await start_fuzz(seed, MemoryReal(COMPONENTS), log).run(10)


# ================================ 几个协程交错 ================================


def _orders(first: int, second: int) -> Iterator[list[int]]:
    """两个协程各做几步，各自的先后不变，一共有哪些穿插的次序：每一步轮到 0 还是 1"""
    for places in itertools.combinations(range(first + second), first):
        yield [int(i not in places) for i in range(first + second)]


async def _replays(model: Model, lines: list[list[Op]], seen: list[list[Any]]) -> bool:
    """有没有一个先后次序，照着在 model 现在的库上一步步做，看到的都和 seen 一样"""
    for order in _orders(*map(len, lines)):
        replay = Model()
        replay.db.tables.update(copy.deepcopy(model.db.tables))
        replay.db.numbers.update(model.db.numbers)
        await replay.session.__aenter__()
        steps = iter(zip(lines[0], seen[0])), iter(zip(lines[1], seen[1]))
        for turn in order:
            op, got = next(steps[turn])
            if agree(await replay.run(op), got):
                continue
            # get 只保证返回的那一行没变，不保证它排在同值的行最前面
            if op[2] != "get" or not (row_id := re.search(r"'id': (-?\d+)", str(got))):
                break
            again = "call", op[1], "get_by_id", (int(row_id[1]),), {}
            if await replay.run(again) != got:
                break
        else:
            return True
    return False


@pytest.mark.parametrize("seed", _seeds(40))
async def test_siblings_have_an_order(seed, start_fuzz):
    """
    两个协程用同一个事务交错着读写（asyncio.gather），别的事务也随时在写。只要提交成功，就一定有某个先后次序，照着在提交那一刻的库上一步
    步做，每一步看到的都一样
    """
    rng = random.Random(seed)
    comp = rng.choice(list(COMPONENTS))
    real = MemoryReal([comp])
    fuzz = start_fuzz(seed, real, comps={comp: 1})
    script = fuzz.script
    outsider = asyncio.Lock()
    committed = 0

    async def nap(_command: Command) -> None:
        for _ in range(rng.randrange(4)):
            await asyncio.sleep(0)
        if rng.random() < 0.1:
            async with outsider:  # 两边的库按同样的先后写
                await fuzz.both(script.others(comp))

    def step() -> Op:
        name, _comp, *args = script.sibling(comp, script.row_id(comp))
        if name == "insert" and args[0] is None:  # 自动发的 id 看谁先谁后，重放时对不上
            args[0] = script.free_id(comp)
        if name == "call":  # 关掉校验的不保证
            args = [args[0], args[1][:5], args[2] | {"phantom_check": True}]
            if args[0] not in ("range", "count"):
                del args[2]["phantom_check"]
        return name, comp, *args

    async def work(ops: list[Op], seen: list[Any]) -> None:
        for op in ops:
            for _ in range(rng.randrange(3)):
                await asyncio.sleep(0)
            seen.append(await real.run(op))

    for _ in range(25):
        await fuzz.reset()
        script.begin()
        await fuzz.begin()
        with script.plain_values():
            lines = [[step() for _ in range(rng.randint(1, 3))] for _ in range(2)]
        for command, point in itertools.product(
            ("HGETALL", "ZRANGE", "ZLEXCOUNT"), ("before", "after")
        ):
            getattr(real.tap, point)(command, nap, times=None)
        seen: list[list[Any]] = [[], []]
        await asyncio.gather(*map(work, lines, seen))
        real.tap.clear_traps()
        await fuzz.same_database()
        try:
            written = real.session.idmap.is_dirty
            await real.session.commit()
        except RaceCondition, UniqueViolation:
            written = False
        fuzz.discard()
        if written:
            committed += 1
            assert await _replays(fuzz.model, lines, seen), "\n".join(
                f"{who} {describe(op, [])}\n      {got}"
                for who, ops, results in zip("甲乙", lines, seen)
                for op, got in zip(ops, results)
            )
    assert committed


# ================================ 查询的各种写法 ================================

WHOLE: Values = {"id": (-math.inf, math.inf), "limit": -1}
"""整张表"""


def _some_rows(fuzz: Fuzz, comp: Comp) -> tuple[Values, ...]:
    """库里的几行，第一行的字符串 unique 列是数字，好拿数字去查它"""
    rows = [dict(row) for row in fuzz.script.rows[comp]]
    if comp is Unit:
        rows.sort(key=lambda row: not row["name"].isdigit())
    return tuple(rows)


@pytest.mark.parametrize("whose", ["stored", "inserted", "moved", "dropped"])
@pytest.mark.parametrize("comp", COMPONENTS, ids=lambda comp: comp.name_)
async def test_questions(comp, whose, start_fuzz):
    """
    查询的各种写法、各种不合法的参数挨个问一遍，结果和模型的一样。照着四种行来查：库里的，本事务 insert 的、挪到了别的组
    的、删掉的
    """
    fuzz = start_fuzz(0, MemoryReal(COMPONENTS))
    await fuzz.reset()
    stored, moved, dropped, *_ = _some_rows(fuzz, comp)
    values = fuzz.script.new_values(comp, clash=False)
    if comp is Unit:
        values["score"] = math.nan
    group = {Unit: "zone", Pair: "a"}.get(comp, "owner")
    moves = {group: (moved[group] + 1) % 3, "note": 77}
    if comp is Unit:
        moves["owner"] = moved["owner"] + 1
    before: list[Op] = [
        ("insert", comp, -7, values),
        ("edit", comp, moved["id"], moves),
        ("drop", comp, dropped["id"]),
    ]
    inserted = {"id": -7, "seq": 0} | values
    rows = {"stored": stored, "moved": moved | moves, "dropped": dropped}
    row = rows.get(whose, inserted)
    questions = [*every_question(comp, row, comp.indexes_), *every_option(comp, row)]
    for number, (op, _known) in enumerate(questions):
        if number % 40 == 0:  # 换一个事务，免得登记的观察越积越多
            fuzz.trace.clear()
            fuzz.discard()
            await fuzz.begin()
            for earlier in before:
                await fuzz.both(earlier)
        await fuzz.both(op)


def _show_result(fuzz: Fuzz, comp: Comp) -> Callable[[Any], str]:
    """结果写成文字，库里原样的行只写 id"""
    names = {fuzz.model.show(row): f"行 {row['id']}" for row in fuzz.script.rows[comp]}

    def show(got: Any) -> str:
        if isinstance(got, Exception):
            return error_text(got)
        if isinstance(got, list):
            return f"[{', '.join(map(show, got))}]"
        return names.get(got, got) if isinstance(got, str) else str(got)

    return show


@pytest.mark.parametrize("comp", COMPONENTS, ids=lambda comp: comp.name_)
async def test_recorded_questions(comp, start_fuzz, redis_real):
    """
    每种写法单独在一个新事务里问一遍，结果、发了什么命令、报错怎么说都和录下来的一样。录的时候，结果一样的写法归在一起
    """
    fuzz = start_fuzz(0, redis_real)
    await fuzz.reset()
    row, *_ = _some_rows(fuzz, comp)
    if comp is Unit:
        questions = [
            *every_question(comp, row, comp.indexes_),
            *every_option(comp, row),
        ]
    else:  # 只问 Unit 里没有的那几列
        rare = {Entry: ("seq",), Pair: ("a", "b"), Rare: ("heat",)}[comp]
        questions = [*every_question(comp, row, rare)]
    show = _show_result(fuzz, comp)
    outcomes: dict[tuple[str, ...], dict[str, None]] = {}
    for op, known in questions:
        redis_real.start_over()
        await redis_real.session.__aenter__()
        got = await redis_real.run(op)
        sent = redis_real.sent()
        if not known and not isinstance(got, Exception):
            sent = ["列里放不下的值，发什么命令不管"]
        what = describe(op, []).removeprefix(f"{comp.name_}.")
        outcomes.setdefault((show(got), *sent), {})[what] = None
    with recorded("native_repo_questions", comp.name_) as log:
        for row in fuzz.script.rows[comp]:
            log.step(f"行 {row['id']}：{fuzz.model.show(row)}")
        for (result, *sent), asked in outcomes.items():
            log.step(f"得到 {result}", *sent, *asked)


async def _one_transaction(fuzz: Fuzz, *ops: Op) -> None:
    fuzz.trace.clear()
    await fuzz.begin()
    for op in ops:
        await fuzz.both(op)
    await fuzz.commit()
    await fuzz.same_database()


@pytest.mark.parametrize(
    "first", ["get", "range", "count", "covered", "covered desc", "gone"]
)
@pytest.mark.parametrize(
    "comp, index",
    [(comp, index) for comp in COMPONENTS for index in uniques(comp)],
    ids=lambda value: value if isinstance(value, str) else value.name_,
)
async def test_free_value(comp, index, first, start_fuzz):
    """
    一个没人占的 unique 值，先读空一次，再用 get 读一次：第二次靠第一次留下的记录返回，不去读库。提交时照样得知道它有没有被别人
    占了，不管自己写的是不是这个值；检查和录下来的一样
    """
    fuzz = start_fuzz(0, MemoryReal(COMPONENTS))
    with recorded("native_repo_free_values", f"{comp.name_}.{index} {first}") as log:
        for ending in ("插入它", "插入它，被抢了先", "写别的，它被占了"):
            await fuzz.reset()
            log.step(f"—— {ending}")
            fuzz.log = log
            rows = fuzz.script.rows[comp]
            mine = next(i for i in IDS if i not in [row["id"] for row in rows])
            values = fuzz.script.new_values(comp, clash=False)
            if comp is Unit:
                values["name"] = "zz"  # 开头的 [ ( 对 range 有别的意思
            value = values[index]
            group = {name: values[name] for name in comp.index_groups_[index]}
            span = {index: (value, value), **group, "phantom_check": False}
            insert: Op = ("insert", comp, mine, values)
            # 倒着读的，只看到了排在自己那行后面的：来抢的行得排在前面
            thief = -1000 if first == "covered desc" else 1000
            cut = [
                insert,
                ("call", comp, "range", (), span | {"limit": 1, "desc": thief < 0}),
                ("delete", comp, mine),
            ]
            look: dict[str, list[Op]] = {
                "get": [("call", comp, "get", (), {index: value, **group})],
                "range": [("call", comp, "range", (), span)],
                "count": [("call", comp, "count", (), span)],
                # 库里是空的，结果里却有自己插入的行，只看到它为止。它又没了，后面的行也不能漏
                "covered": cut,
                "covered desc": cut,
                # 先数到了一行，它又没了：后来读空、插入都成，但数目不对了
                "gone": [
                    ("others", comp, [(1000, values)], 77),
                    ("call", comp, "count", (), span | {"phantom_check": True}),
                    ("others", comp, [(1000, None)], 78),
                ],
            }
            again = "call", comp, "get", (index, value), {"_group": group or None}
            steal = "others", comp, [(thief, values)], 77
            edit = "edit", comp, rows[0]["id"], {"note": 77}
            last = {
                "插入它": [insert],
                "插入它，被抢了先": [steal, insert],
                "写别的，它被占了": [steal, edit],
            }
            await _one_transaction(fuzz, *look[first], again, *last[ending])


async def test_empty_interval_is_not_an_empty_string(start_fuzz):
    """一段区间里没有行，不能当成值是空串的行也没有"""
    fuzz = start_fuzz(0, MemoryReal(COMPONENTS))
    await fuzz.reset()
    row = fuzz.script.rows[Unit][0]
    await _one_transaction(
        fuzz,
        ("others", Unit, [(row["id"], {"name": ""})], 77),
        ("call", Unit, "range", (), {"name": ("~", "~~")}),
        ("call", Unit, "get", (), {"name": ""}),
        ("edit", Unit, row["id"], {"note": 77}),
    )


@pytest.mark.parametrize("desc", [False, True])
async def test_replaced_rows(desc, start_fuzz):
    """
    插入了几行，id 库里都已经有了，库里那几行正好排在最前面：限行数的查询得接着往后读，读够了为止。提交时它们还在是主键冲突；被别人
    删了就能成；取行之前有一行挪了地方，还在这一段里、行数没变，也是竞态
    """
    fuzz = start_fuzz(0, MemoryReal(COMPONENTS))
    for ending in ("还在", "都删了", "都删了，还有一行挪了地方"):
        await fuzz.reset()
        rows = sorted(fuzz.script.rows[Unit], key=lambda row: row["key"], reverse=desc)
        replaced, seen = rows[:5], rows[5:10]
        read: Op = "call", Unit, "range", (), {"key": (-1000, 1000), "limit": 5}
        read[4]["desc"] = desc
        if "挪" in ending:
            keys = [row["key"] for row in seen]
            free = next(k for k in range(min(keys), max(keys)) if k not in keys)
            move = "others", Unit, [(seen[0]["id"], {"key": free})], 77
            read = "during", read, "before", "HGETALL", 0, [move]
        # 自己插入的排在最后面，这次查不到
        far = -900 if desc else 900
        ops: list[Op] = [
            (
                "insert",
                Unit,
                row["id"],
                {"key": far + i, "name": f"n{i}", "slot": 99 + i},
            )
            for i, row in enumerate(replaced)
        ]
        ops.append(read)
        if "都删了" in ending:
            ops.append(("others", Unit, [(row["id"], None) for row in replaced], 78))
        await _one_transaction(fuzz, *ops)


async def test_replaced_row_on_the_number_index(start_fuzz):
    """
    插入的行还没有号，不在提交序号列的索引上；库里 id 一样的那一行有号，也不能再查出来：它已经被顶替了
    """
    fuzz = start_fuzz(0, MemoryReal(COMPONENTS))
    await fuzz.reset()
    row = next(row for row in fuzz.script.rows[Entry] if row["seq"] > 0)
    numbers = {"seq": (-math.inf, math.inf), "owner": row["owner"], "limit": -1}
    await _one_transaction(
        fuzz,
        ("insert", Entry, row["id"], fuzz.script.new_values(Entry, clash=False)),
        ("call", Entry, "range", (), numbers),
        ("call", Entry, "get", (), {"seq": row["seq"], "owner": row["owner"]}),
        ("others", Entry, [(row["id"], None)], 77),
    )


async def test_row_vanishes_after_the_index_is_read(start_fuzz, redis_real):
    """
    unique 点查在索引里读到了一行，取行之前它被别的事务删了：返回 None，留下读空的记录。再查一次靠记录返回，提交时照样判竞态
    """
    fuzz = start_fuzz(0, redis_real)
    await fuzz.reset()
    row = fuzz.script.rows[Unit][0]
    get: Op = ("call", Unit, "get", (), {"name": row["name"]})
    steal: Op = ("others", Unit, [(row["id"], None)], 77)
    with recorded("native_repo_free_values", "取行之前没了") as fuzz.log:
        await _one_transaction(
            fuzz,
            ("during", get, "before", "HGETALL", 0, [steal]),
            get,
            ("insert", Unit, -7, fuzz.script.new_values(Unit, clash=False)),
        )


@pytest.mark.parametrize("comp", COMPONENTS, ids=lambda comp: comp.name_)
async def test_moved_and_back(comp, start_fuzz):
    """
    改走两行，查一次这个索引，再把一行改回来：它在结果里还是只有一份，提交时只核对它的版本、不写它。0.0 和 -0.0 相等，改回哪个都算
    改回来了
    """
    fuzz = start_fuzz(0, MemoryReal(COMPONENTS))
    await fuzz.reset()
    rows = fuzz.script.rows[comp]
    for index in comp.indexes_:
        if index in ("id", comp.commit_seq_):
            continue
        # 有 0 就用它。NaN 比什么都大，查不了从它开始的区间
        row = min(rows, key=lambda row: (row[index] != row[index], row[index] != 0))
        other = next(other for other in rows if other[index] != row[index])
        columns = (*comp.index_groups_[index], index)
        away, far_away = (
            {name: values[name] for name in columns}
            for values in (fuzz.script.new_values(comp, clash=False) for _ in range(2))
        )
        value = row[index]
        back = {name: row[name] for name in columns}
        if isinstance(value, float):
            back[index] = -value if value == 0 else value
        above = {str: "~", bytes: b"~"}.get(type(value), math.inf)
        span = {name: row[name] for name in columns} | {index: (value, above)}
        await _one_transaction(
            fuzz,
            ("edit", comp, row["id"], away),
            ("edit", comp, other["id"], far_away),
            ("call", comp, "get", (), {name: other[name] for name in columns}),
            ("edit", comp, row["id"], back),
            ("call", comp, "range", (), span | {"limit": -1}),
            ("call", comp, "count", (), span),
        )


@pytest.mark.parametrize("method", ["range", "count"])
async def test_phantom_check(method, start_fuzz):
    """关没关掉校验，读的时候看不出来，要到提交：每种写法都先读一次，再让别的事务往区间里加一行"""
    fuzz = start_fuzz(0, MemoryReal(COMPONENTS))
    everything = ("owner", -math.inf, math.inf)
    asked: list[tuple[tuple, Values]] = [(everything, {})]
    for given in (True, False, np.True_, np.False_, 1, 0, 0.0, "", "no", None):
        asked.append((everything, {"phantom_check": given}))
    if method == "range":
        asked += [((*everything, 10, False, given), {}) for given in (True, False)]
    for args, kwargs in asked:
        await fuzz.reset()
        await _one_transaction(
            fuzz,
            ("call", Unit, method, args, kwargs),
            ("others", Unit, [(1000, fuzz.script.new_values(Unit, clash=False))], 77),
            ("insert", Unit, -7, fuzz.script.new_values(Unit, clash=False)),
        )


# 改坏哪些字段，按行的次序。None 是去掉这个字段，字段名是空的，整行都没了
BROKEN = {
    "整行没了": [("", None)],
    "少一个字段": [("note", None)],
    "索引列和索引对不上": [("owner", "3")],
    "写成了小数": [("owner", "2.0")],
    "不是数字": [("owner", "x")],
    "带空格": [("note", " 7")],
    "超出范围": [("grade", "300")],
    "版本号改过": [("_version", "77")],
    "坏了两行": [("note", "x"), ("grade", None)],
}


@pytest.mark.parametrize("how", BROKEN)
async def test_broken_rows(how, start_fuzz, redis_real):
    """有人绕过事务把一行改坏了：读到它时报的错、发的命令和录下来的一样，读不到它的不受影响"""
    fuzz = start_fuzz(0, redis_real)
    await fuzz.reset()
    row, *rest, other = _some_rows(fuzz, Unit)
    for broken, (field, text) in zip([row, *rest], BROKEN[how]):
        key = redis_real.key(Unit, broken["id"])
        if field:
            await redis_real.poke(key, field, text)
        else:
            await redis_real.lose(key)
    one = {"owner": (row["owner"], row["owner"])}
    reads: list[Op] = [
        ("call", Unit, "get_by_id", (row["id"],), {}),
        ("call", Unit, "get", (), {"key": row["key"]}),
        ("call", Unit, "get", (), {"owner": row["owner"]}),
        ("call", Unit, "range", (), one),
        ("call", Unit, "range", (), WHOLE),
        ("call", Unit, "count", (), one),
        ("peek", Unit, {"name": row["name"]}),
        ("edit", Unit, row["id"], {"note": 9}),
        ("drop", Unit, row["id"]),
    ]
    show = _show_result(fuzz, Unit)
    with recorded("native_repo_broken_rows", how) as log:
        for number, read in enumerate(reads):
            redis_real.start_over()
            await redis_real.session.__aenter__()
            # 报过错的事务还能接着用
            edit = "edit", Unit, other["id"], {"note": 10 + number}
            for op in (read, edit, ("commit",)):
                what = describe(op, [])
                got = await redis_real.run(op)
                log.step(what, *redis_real.sent(), f"得到 {show(got)}")


# ================================ 各种来历的行 ================================


async def _each_alone(
    fuzz: Fuzz, before: list[Op], ops: dict[str, Op]
) -> dict[str, list[str]]:
    """ops 里每一步单独一个事务，都先做一遍 before，之后读一遍整张表：报了错的不能动缓存。返回 {报的错: 哪几步}"""
    refused: dict[str, list[str]] = {}
    for what, op in ops.items():
        fuzz.trace.clear()
        await fuzz.begin()
        for step in before:
            await fuzz.both(step)
        want, got = await fuzz.both(op)
        if isinstance(got, Exception):
            refused.setdefault(error_text(got, want), []).append(what)
        await fuzz.both(("call", op[1], "range", (), WHOLE))
        fuzz.discard()
    return refused


@pytest.mark.parametrize("comp", COMPONENTS, ids=lambda comp: comp.name_)
async def test_misshapen_rows(comp, start_fuzz):
    """
    交给 insert、update 的根本不是一行，是别的组件的行，或者类型一样、布局却不一样的行：布局对的收下，不对的报错、不动缓存。按这个
    组件的布局硬读的话，读到的是乱码，还会越界
    """
    fuzz = start_fuzz(0, MemoryReal(COMPONENTS))
    await fuzz.reset()
    stored = fuzz.script.rows[comp][0]
    new = {"id": -8, "_version": 0, **fuzz.script.new_values(comp, clash=False)}
    writes: dict[str, Op] = {
        f"{method} {what}，{shape}": ("put", comp, method, (), values, shape)
        for what, values in (("新行", new), ("读过的行", stored | {"note": 77}))
        for method in ("insert", "update")
        for shape in SHAPES
    }
    await _each_alone(fuzz, [("call", comp, "get_by_id", (stored["id"],), {})], writes)


@pytest.mark.parametrize("comp", COMPONENTS, ids=lambda comp: comp.name_)
async def test_writes(comp, start_fuzz):
    """
    insert、update、delete、is_unique_conflicts：各种来历的行，撞上各种来历的值，主键、版本号、提交序号不对的。报错怎么说和录下来
    的一样
    """
    fuzz = start_fuzz(0, MemoryReal(COMPONENTS))
    await fuzz.reset()
    script = fuzz.script

    def fresh(row_id: int) -> Values:
        """没人用过的一行值，和前面几次的也不撞"""
        values = {"id": row_id, "_version": 0, **script.new_values(comp, clash=False)}
        script.cast[comp].append(values)
        return values

    def unique_part(row: Values) -> Values:
        return {
            col: row[col]
            for name in uniques(comp)
            for col in (*comp.index_groups_[name], name)
        }

    # 特别大的 id 换成 float 就不是原来那个了。从后面挑，前面几行的提交序号是特意改过的
    small = (row for row in script.rows[comp][::-1] if abs(row["id"]) < 2**53)
    stored, unread, dropped, moved, raced = itertools.islice(small, 5)
    inserted, new, late, away, taken = map(fresh, (-7, -8, -9, 0, 0))
    unique = uniques(comp)[-1]
    group = {col: late[col] for col in comp.index_groups_[unique]}
    # 读空过的值，之后被别的事务占了；读过的一行，之后被别的事务改成了别的值。下一个事务开始时先还原
    intrude = "others", comp, [(-9, late), (raced["id"], unique_part(taken))], 77
    before: list[Op] = [
        ("others", comp, [(-9, None), (raced["id"], unique_part(raced))], 77),
        ("call", comp, "get_by_id", (stored["id"],), {}),
        ("insert", comp, -7, {k: v for k, v in inserted.items() if k != "id"}),
        ("drop", comp, dropped["id"]),
        ("edit", comp, moved["id"], unique_part(away)),
        ("call", comp, "get", (unique, late[unique], group or None), {}),
        ("call", comp, "get_by_id", (raced["id"],), {}),
        intrude,
    ]
    other_id = {"id": -8, "_version": 0}
    rows = {
        "新行": new,
        "新行，id 是 0": new | {"id": 0},
        "新行，版本号不是 0": new | {"_version": 1},
        "新行，撞上库里没读过的": new | unique_part(unread),
        "新行，撞上读过之后别人改成的": new | unique_part(taken),
        "自己插入的，改了": inserted | {"note": 77},
        "自己插入的，换个 id": inserted | other_id,
        "读过的，没改": stored,
        "读过的，改了": stored | {"note": 77},
        "读过的，改了版本号": stored | {"_version": 88, "note": 77},
        "读过的，unique 的列换成没人用的": stored | unique_part(new),
        "读过的，撞上自己插入的": stored | unique_part(inserted),
        "没读过的": unread | {"note": 77},
        "没读过的，换个 id": unread | other_id,
        "自己删掉的": dropped | {"note": 77},
        "自己删掉的，换个 id": dropped | other_id,
        "自己挪走的，换个 id": moved | other_id,
        "读空过、又被别人占了的，换个 id": late | other_id,
    }
    if comp is Entry:
        rows = {
            what: row | {"seq": 0} if row["id"] == -8 else row
            for what, row in rows.items()
        }
        rows["新行，带着号"] = new | {"seq": 3}
        for what, numbers in (
            ("有号的", range(1, 99)), ("没有号的", (0,)), ("号是负数的", (-3,)),
        ):  # fmt: skip
            row = next(row for row in script.rows[Entry] if row["seq"] in numbers)
            before.append(("call", Entry, "get_by_id", (row["id"],), {}))
            rows[f"{what}，改号"] = row | {"seq": 7}
            rows[f"{what}，换组"] = row | {"owner": 9}
    writes: dict[str, Op] = {
        f"{method}{args or ''} {what}": ("put", comp, method, args, values, "row")
        for what, values in rows.items()
        for method, args in (
            ("insert", ()),
            ("update", ()),
            ("is_unique_conflicts", (True,)),
            ("is_unique_conflicts", (False,)),
        )
    }
    for what, row in (
        ("读过的", stored), ("没读过的", unread), ("自己删掉的", dropped),
        ("自己插入的", inserted),
    ):  # fmt: skip
        for row_id in (row["id"], *odd_values(row["id"])):
            writes[f"delete {what} {row_id!r}"] = "delete", comp, row_id
    for what, row_id in (("新建", -8), ("读过的", stored["id"])):
        untouched = "upsert", comp, {"id": row_id}, {}, {}, False
        writes[f"upsert {what}，什么都没改"] = untouched
    await fuzz.both(intrude)
    refused = await _each_alone(fuzz, before, writes)
    with recorded("native_repo_writes", comp.name_) as log:
        for error, whats in refused.items():
            log.step(error, *whats)
