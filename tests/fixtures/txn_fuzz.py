"""
同一串操作，一边在真的后端上做，一边在朴素模型（txn_model.py）上做，逐步比对。用例在 tests/test_native_repo.py。

每一步都比看得见的：返回的行、抛哪类异常；提交时比成没成、发了哪些号；每个事务之后把库整个读出来，行、索引、计数器都要和模型里的一样。
给了录下来的答案（recorded.py）的，还比发给数据库的命令、提交的内容、报错的文案。
"""

import asyncio
import re
from collections.abc import Callable, Iterable
from typing import Any, override

import numpy as np
import redis.asyncio
from fixtures.commit_payload import FIRST_VERSIONS
from fixtures.memory_backend import MemoryBackend, MemoryStore
from fixtures.recorded import Recording
from fixtures.redis_tap import Command, RedisTap
from fixtures.txn_model import BadCall, Database, Transaction, position
from fixtures.txn_script import Comp, Op, Pair, Rare, Script, Values
from fixtures.wire_text import WireText
from numpy.lib.recfunctions import repack_fields

from hetu.data.backend import RaceCondition, Session, TableReference, UniqueViolation
from hetu.data.backend.base import (
    group_prefix_,
    index_member_,
    index_value_bytes_,
    row_group_prefix_,
    to_sortable_bytes,
)
from hetu.data.backend.redis_model import RedisModelClient
from hetu.data.rows import RowArray

INSTANCE = "fuzz"


# ================================ 两边做同样的操作 ================================


class Side:
    """
    一边：自己的会话、库，和这个事务里读到过、之后拿来改的行。真的、模型的走同一段代码：两边的 repo 用法一样，行都能
    `row["列"]` 这样读写。

    每种操作一个方法，名字和参数就是 `Script` 生成的那一串
    """

    def __init__(self, tap: RedisTap, session: Any) -> None:
        self.tap = tap
        self.session = session
        self.start_over()

    def start_over(self) -> None:
        self.session.discard()
        self.session.only_master = self.session.explicit_ids_only = False
        self.repos: dict[Comp, Any] = {}
        self.held: list[tuple[Comp, Any]] = []
        self.last_id = 10**6

    # ---- 两边不一样的 ----

    def another_transaction(self) -> Any:
        """别的事务，读写不经过 tap"""
        raise NotImplementedError

    def blank(self, comp: Comp, row_id: int | None) -> Any:
        """新建一行，都是默认值。id 为 None 就发一个"""
        raise NotImplementedError

    def show(self, row: Any) -> str:
        """一行的内容，NaN、-0.0 也分得清"""
        raise NotImplementedError

    def original(self, comp: Comp, row: Any) -> Any:
        """这一行从库里读到时的样子，自己插入的没有"""
        raise NotImplementedError

    def reshape(self, row: Any, shape: str) -> Any:
        """把一行换个样子，见 `SHAPES`"""
        raise NotImplementedError

    async def set_version(self, comp: Comp, row_id: int, version: int) -> None:
        """库里刚插入的行，版本号是随机的，换成说好的"""
        raise NotImplementedError

    async def set_number(self, comp: Comp, row_id: int, number: int) -> None:
        """绕过事务改一行的提交序号"""
        raise NotImplementedError

    # ---- 做一步 ----

    def new_id(self) -> int:
        """代替雪花号：两边各自数，建了几行、什么次序都要一样"""
        self.last_id += 1
        return self.last_id

    def repo(self, comp: Comp) -> Any:
        if comp not in self.repos:
            self.repos[comp] = self.session.using(comp)
        return self.repos[comp]

    async def run(self, op: Op) -> Any:
        """结果换成能直接比的：行换成文字，抛的异常就是结果"""
        name, *args = op
        try:
            return await getattr(self, name)(*args)
        except Exception as error:  # noqa: BLE001 比的就是抛什么
            return error

    # ---- 读 ----

    async def call(self, comp: Comp, method: str, args: tuple, kwargs: Values) -> Any:
        """get、get_by_id、range、count"""
        return self.take(comp, await getattr(self.repo(comp), method)(*args, **kwargs))

    def take(self, comp: Comp, result: Any) -> Any:
        """留下读到的行"""
        if isinstance(result, (list, np.ndarray)):
            self.held += [(comp, row) for row in result[:4]]
            return [self.show(row) for row in result]
        if result is None or isinstance(result, int):
            return result
        self.held.append((comp, result))
        return self.show(result)

    async def during(
        self, op: Op, point: str, command: str, skip: int, meanwhile: list[Op]
    ) -> list[Any]:
        """
        做 op，等到它的第 skip + 1 条 command 要发给数据库（before）、或者回复到了还没交出来（after）时，先做完
        meanwhile 里的几步：同一个事务的别的协程、别的事务，正好插在它的两次收发之间
        """
        results: list[Any] = []

        async def go_first(_command: Command) -> None:
            for other in meanwhile:
                results.append(await self.run(other))

        trap = getattr(self.tap, point)(command, go_first, skip=skip)
        result = await self.run(op)
        self.tap.drop(trap)
        return [result, *results, trap.fired]

    async def together(self, ops: list[Op]) -> list[Any]:
        """asyncio.gather 并发读"""

        async def read(comp: Comp, method: str, args: tuple, kwargs: Values) -> Any:
            try:
                return await getattr(self.repo(comp), method)(*args, **kwargs)
            except Exception as error:  # noqa: BLE001
                return error

        results = await asyncio.gather(*(read(*op[1:]) for op in ops))
        return [
            result if isinstance(result, Exception) else self.take(op[1], result)
            for op, result in zip(ops, results)
        ]

    async def peek(self, comp: Comp, kwargs: Values) -> str:
        """upsert 交出来的那一行。不写回去"""

        class Leave(Exception):
            pass

        seen = ""
        try:
            async with self.repo(comp).upsert(**kwargs) as row:
                seen = self.show(row)
                raise Leave
        except Leave:
            return seen

    # ---- 写 ----

    def new_row(self, comp: Comp, row_id: int | None, values: Values) -> Any:
        row = self.blank(comp, row_id)
        for name, value in values.items():
            row[name] = value
        return row

    async def insert(self, comp: Comp, row_id: int | None, values: Values) -> None:
        row = self.new_row(comp, row_id, values)
        await self.repo(comp).insert(row)
        self.held.append((comp, row))

    async def update(self, which: int, changes: Values | None) -> None:
        """改手里的一行。changes 为 None 是改回库里读到的样子"""
        comp, row = self.held[which]
        if changes is None:
            clean = self.original(comp, row)
            names = comp.dtypes.names or ()
            changes = {} if clean is None else {name: clean[name] for name in names}
        for name, value in changes.items():
            row[name] = value
        await self.repo(comp).update(row)

    async def scribble(self, which: int, changes: Values) -> None:
        """只改手里的行，不 update：缓存不能跟着变"""
        for name, value in changes.items():
            self.held[which][1][name] = value

    async def edit(self, comp: Comp, row_id: int, changes: Values) -> None:
        """按 id 读一行，改几列"""
        if (row := await self.repo(comp).get(id=row_id)) is not None:
            self.held.append((comp, row))
            await self.update(-1, changes)

    async def delete(self, comp: Comp, row_id: Any) -> None:
        self.repo(comp).delete(row_id)

    async def drop(self, comp: Comp, row_id: int) -> None:
        """按 id 读一行，删掉"""
        if await self.repo(comp).get(id=row_id) is not None:
            self.repo(comp).delete(row_id)

    async def upsert(
        self, comp: Comp, kwargs: Values, changes: Values, fill: Values, broken: bool
    ) -> str:
        """fill 是新建的行才填的；broken 是 async with 里面抛异常"""
        async with self.repo(comp).upsert(**kwargs) as row:
            seen = self.show(row)
            values = changes if row["_version"] else fill | changes
            for name, value in values.items():
                row[name] = value
            self.held.append((comp, row))
            if broken:
                raise RuntimeError("async with 里面出错了")
        return seen

    async def conflicts(self, comp: Comp, row_id: int, values: Values, insert: bool):
        """is_unique_conflicts。更新时在缓存里的行上改"""
        repo = self.repo(comp)
        row = None if insert else await repo.get(id=row_id)
        if row is None:
            row = self.blank(comp, row_id)
        for name, value in values.items():
            row[name] = value
        return await repo.is_unique_conflicts(row, insert)

    async def mass(self, comp: Comp, count: int, changes: Values | None) -> None:
        """删掉（changes 为 None）、改掉很多行：range 按本事务改动的多少走两条路"""
        repo = self.repo(comp)
        rows = await repo.range(id=(-np.inf, np.inf), limit=-1, phantom_check=False)
        for row in rows[:count]:
            if changes is None:
                repo.delete(int(row["id"]))
            else:
                for name, value in changes.items():
                    row[name] = value
                await repo.update(row)

    async def put(
        self, comp: Comp, method: str, args: tuple, values: Values, shape: str
    ) -> Any:
        """把一行换个样子交给 insert、update、is_unique_conflicts"""
        row = self.reshape(self.new_row(comp, None, values), shape)
        try:
            return await getattr(self.repo(comp), method)(row, *args)
        except Exception:
            if shape in WHOLE_ROWS:
                raise
            # 不是这个组件的行，报哪种错是碰巧，要紧的是报了错、没动缓存
            raise TypeError(f"不收 {shape}") from None

    async def use_master(self, only_master: bool) -> None:
        self.session.only_master = only_master

    async def commit(self) -> list[Any]:
        """发了哪些号，通知了哪些频道：{频道: 变动的行}"""
        raise NotImplementedError

    # ---- 别的事务 ----

    async def others(
        self, comp: Comp, writes: list[tuple[int, Values | None]], version: int
    ) -> None:
        """
        别的事务写库：writes 是 (id, 改哪些列 | None)，None 是删掉，没有的行就新建。新行的版本号改成 version
        """
        new = []
        other = self.another_transaction()
        await other.__aenter__()
        repo = other.using(comp)
        for row_id, values in writes:
            row = await repo.get(id=row_id)
            if values is None:
                if row is not None:
                    repo.delete(row_id)
            elif row is None:
                await repo.insert(self.new_row(comp, row_id, values))
                new.append(row_id)
            else:
                for name, value in values.items():
                    row[name] = value
                await repo.update(row)
        await other.commit()
        for row_id in new:
            await self.set_version(comp, row_id, version)


class Model(Side):
    def __init__(self) -> None:
        self.db = Database()
        tap = RedisTap()

        async def pause(point: str, command: str) -> None:
            await asyncio.sleep(0)
            await tap.run_hooks(point, Command("", 0, 0, [command.encode()]))

        super().__init__(tap, Transaction(self.db, self.new_id, pause))

    @override
    def another_transaction(self) -> Transaction:
        return Transaction(self.db, self.new_id)

    @override
    def blank(self, comp: Comp, row_id: int | None) -> Values:
        values = zip(comp.dtypes.names or (), comp.default_row_[0].item())
        return dict(values) | {"id": self.new_id() if row_id is None else row_id}

    @override
    def show(self, row: Values) -> str:
        return repr(row)

    @override
    def original(self, comp: Comp, row: Values) -> Values | None:
        return self.session.read.get((comp, row["id"]))

    @override
    def reshape(self, row: Values, shape: str) -> Values:
        if shape not in WHOLE_ROWS:
            raise BadCall("不是这个组件的行")
        return row

    @override
    async def commit(self) -> list[Any]:
        numbers = await self.session.commit()
        client, told = RedisModelClient, {}
        for comp, *what in self.session.told:
            ref = TableReference(comp, INSTANCE, 1)
            if len(what) == 1:  # 订了整张表的
                channel = client.cluster_prefix(ref) + client.TABLE_CHANNEL_SUFFIX
                told.setdefault(channel, set()).add(what[0])
            else:
                index, value = what
                data = to_sortable_bytes(comp.dtype_map_[index].type(value))
                told[client.value_channel_(client.index_key(ref, index), data)] = set()
        return [numbers, told]

    @override
    async def set_version(self, comp: Comp, row_id: int, version: int) -> None:
        self.db.tables[comp][row_id]["_version"] = version

    @override
    async def set_number(self, comp: Comp, row_id: int, number: int) -> None:
        self.db.tables[comp][row_id][comp.commit_seq_] = number

    def image(self) -> dict[str, Any]:
        """库里应该有哪些 key，各是什么。索引、计数器从行推出来"""
        found: dict[str, Any] = {}
        client = RedisModelClient
        for comp, table in self.db.tables.items():
            ref = TableReference(comp, INSTANCE, 1)
            for row in table.values():
                found[client.row_key(ref, row["id"])] = self.show(row)
                for index in comp.indexes_:
                    prefix = row_group_prefix_(comp, index, row)
                    key = client.index_zset_key_(client.index_key(ref, index), prefix)
                    found.setdefault(key, []).append(position(comp, index, row))
        for members in found.values():
            if isinstance(members, list):
                members.sort()
        for (comp, group), number in self.db.numbers.items():
            ref = TableReference(comp, INSTANCE, 1)
            prefix = group_prefix_(comp, comp.commit_seq_, group)
            key = client.seq_counter_key_(client.cluster_prefix(ref), comp, prefix)
            found[key] = b"%d" % number
        return found


# 一行的各种样子。numpy 从一个 dtype 造另一个时会把行类型一起传过去，所以列少了、重排过、换过字节序的行，类型和组件的行
# 一样，列的位置却不一样了
SHAPES: dict[str, Callable[[np.record], Any]] = {
    "row": lambda row: row,
    "read-only": lambda row: _frozen(row),
    "plain struct": lambda row: np.array(row.item(), dtype=row.dtype.descr)[()],
    "0-d array": lambda row: np.array(row),
    "one-row array": lambda row: np.array([row]),
    "two-row array": lambda row: np.array([row, row]).view(np.recarray),
    "packed": lambda row: repack_fields(row),
    "big-endian": lambda row: row.astype(row.dtype.newbyteorder(">")),
    "fewer fields": lambda row: row[["id", "_version", "note"]],
    "other order": lambda row: row[[*reversed(row.dtype.names or ())]],
    "other component": lambda row: _stranger(row),
    "tuple": lambda row: row.item(),
    "dict": lambda row: dict(zip(row.dtype.names or (), row.item())),
    "id": lambda row: int(row.id),
    "None": lambda row: None,
}
WHOLE_ROWS = ("row", "read-only", "plain struct", "0-d array", "packed")
"""布局和组件的行一样，收得下的"""


def _stranger(row: np.record) -> np.record:
    return (Rare if row.dtype == Pair.dtypes else Pair).new_row(id_=row.id)


def _frozen(row: np.record) -> np.record:
    row = row.copy()
    row.setflags(write=False)
    return row


class Real(Side):
    """真的 repo。读库、提交都经过 tap，看得见、拦得住"""

    def __init__(
        self,
        tap: RedisTap,
        session: Session,
        other_session: Callable[[], Session],
        comps: Iterable[Comp],
    ) -> None:
        super().__init__(tap, session)
        self.another_transaction = other_session  # type: ignore[method-assign]
        self.comps = {comp.name_: comp for comp in comps}
        self.wire = WireText(INSTANCE, self.comps.values())

    @override
    def blank(self, comp: Comp, row_id: int | None) -> np.record:
        return comp.new_row(id_=row_id)

    @override
    def show(self, row: np.record) -> str:
        assert isinstance(row, np.record) and row.ndim == 0
        return repr(dict(zip(row.dtype.names or (), row.item())))

    @override
    def original(self, comp: Comp, row: np.record) -> np.record | None:
        return self.session.idmap.db_row(self.repo(comp).ref, int(row["id"]))

    @override
    def reshape(self, row: np.record, shape: str) -> Any:
        return SHAPES[shape](row)

    @override
    def start_over(self) -> None:
        super().start_over()
        self.tap.log.clear()

    @override
    async def commit(self) -> list[Any]:
        before = len(self.tap.log)
        numbers = await self.session.commit()
        commands = [command.args for command in self.tap.log[before:]]
        sent = [args[-1] for args in commands if args[0] == b"EVALSHA"]
        return [numbers, self.wire.notices(sent[-1]) if sent else {}]

    @override
    def take(self, comp: Comp, result: Any) -> Any:
        if isinstance(result, (np.ndarray, np.void)):
            assert result.dtype == comp.dtypes
        assert not isinstance(result, np.ndarray) or type(result) is RowArray
        return super().take(comp, result)

    # ---- 直接动库里的数据 ----

    async def content(self) -> dict[str, dict[bytes, bytes] | list[bytes] | bytes]:
        """库里这个实例的全部内容：行、索引、计数器"""
        raise NotImplementedError

    async def flush(self) -> None:
        raise NotImplementedError

    async def stored(self, key: str) -> dict[bytes, bytes]:
        """一行原样的内容"""
        raise NotImplementedError

    async def poke(self, key: str, field: str, text: str | None) -> None:
        """改一行的一个字段，None 是去掉这个字段"""
        raise NotImplementedError

    async def lose(self, key: str) -> None:
        """只删行，索引留着"""
        raise NotImplementedError

    async def swap(self, zset: str, old: bytes, new: bytes) -> None:
        """索引里的一项换成另一项"""
        raise NotImplementedError

    def key(self, comp: Comp, row_id: int | str) -> str:
        return RedisModelClient.row_key(TableReference(comp, INSTANCE, 1), row_id)

    @override
    async def set_version(self, comp: Comp, row_id: int, version: int) -> None:
        key = self.key(comp, row_id)
        assert int((await self.stored(key))[b"_version"]) in FIRST_VERSIONS
        await self.poke(key, "_version", str(version))

    @override
    async def set_number(self, comp: Comp, row_id: int, number: int) -> None:
        seq = comp.commit_seq_
        assert seq is not None
        key = self.key(comp, row_id)
        (row,) = RedisModelClient.rows_decode_(comp, [await self.stored(key)])
        index = RedisModelClient.index_key(TableReference(comp, INSTANCE, 1), seq)
        zset = RedisModelClient.index_zset_key_(
            index, row_group_prefix_(comp, seq, row)
        )
        old = index_member_(index_value_bytes_(comp, seq, row), row_id)
        row[seq] = number
        new = index_member_(index_value_bytes_(comp, seq, row), row_id)
        await self.swap(zset, old, new)
        await self.poke(key, seq, str(number))

    async def image(self) -> dict[str, Any]:
        """库里的全部内容，写法同 `Model.image`"""
        found: dict[str, Any] = await self.content()
        for key, value in found.items():
            if isinstance(value, dict):
                comp = self.comps[key.split(":")[1]]
                (row,) = RedisModelClient.rows_decode_(comp, [value])
                found[key] = self.show(row)
        return found

    # ---- 发出去的命令 ----

    def sent(self) -> list[str]:
        """上次看过之后发给数据库的命令，一次往返一行，写法见 `WireText`"""
        trips: dict[tuple, list[list[bytes]]] = {}
        for command in self.tap.log:
            trip = command.node, command.conn, command.trip
            trips.setdefault(trip, []).append(command.args)
        self.tap.log.clear()
        lines = []
        for (node, *_trip), commands in trips.items():
            where = "master: " if node == "master" else ""
            if commands[0][0] == b"EVALSHA":
                ((_name, _sha, _count, key, packed),) = commands
                lines.append(f"{where}提交，和 {self.wire.row(key)} 同一个节点")
                lines += self.wire.payload(packed)
            else:
                lines.append(where + self.wire.commands(commands))
        return lines


class RedisReal(Real):
    raw: redis.asyncio.Redis
    """造数据、看数据用的，不经过 tap"""

    @override
    async def content(self) -> dict[str, Any]:
        keys = [key.decode() for key in await self.raw.keys(f"{INSTANCE}:*")]
        async with self.raw.pipeline(transaction=False) as pipe:
            for key in keys:
                if ":id:" in key:
                    pipe.hgetall(key)
                elif ":index:" in key:
                    pipe.zrange(key, 0, -1)
                else:
                    pipe.get(key)
            return dict(zip(keys, await pipe.execute()))

    @override
    async def flush(self) -> None:
        if keys := await self.raw.keys(f"{INSTANCE}:*"):
            await self.raw.delete(*keys)

    @override
    async def stored(self, key: str) -> dict[bytes, bytes]:
        return await self.raw.hgetall(key)

    @override
    async def poke(self, key: str, field: str, text: str | None) -> None:
        if text is None:
            await self.raw.hdel(key, field)
        else:
            await self.raw.hset(key, field, text)

    @override
    async def lose(self, key: str) -> None:
        await self.raw.delete(key)

    @override
    async def swap(self, zset: str, old: bytes, new: bytes) -> None:
        await self.raw.zrem(zset, old)
        await self.raw.zadd(zset, {new: 0})


class MemoryReal(Real):
    def __init__(self, comps: Iterable[Comp]) -> None:
        self.store = MemoryStore()
        tap = RedisTap()
        backend, others = MemoryBackend(self.store, tap), MemoryBackend(self.store)
        super().__init__(
            tap,
            backend.session(INSTANCE, 1),
            lambda: others.session(INSTANCE, 1),
            comps,
        )

    @override
    async def content(self) -> dict[str, Any]:
        rows = {
            key: {name.encode(): text for name, text in row.items()}
            for key, row in self.store.hashes.items()
        }
        indexes = {key: list(m) for key, m in self.store.zsets.items() if m}
        return rows | indexes | self.store.kv

    @override
    async def flush(self) -> None:
        self.store.hashes.clear()
        self.store.zsets.clear()
        self.store.kv.clear()

    @override
    async def stored(self, key: str) -> dict[bytes, bytes]:
        return self.store.hgetall(key)

    @override
    async def poke(self, key: str, field: str, text: str | None) -> None:
        if text is None:
            del self.store.hashes[key][field]
        else:
            self.store.hset(key, {field: text.encode()})

    @override
    async def lose(self, key: str) -> None:
        self.store.delete_row(key)

    @override
    async def swap(self, zset: str, old: bytes, new: bytes) -> None:
        assert self.store.zrem(zset, old)
        self.store.zadd(zset, new)


# ================================ 逐步比对 ================================

ARGUMENT_ERRORS = (ValueError, TypeError, OverflowError, AssertionError)


def _agree(want: Any, got: Any) -> bool:
    """want 是模型说的，got 是真的"""
    match want, got:
        case BadCall(), Exception():
            return isinstance(got, ARGUMENT_ERRORS)
        case UniqueViolation(), UniqueViolation():
            # 模型给的是撞了的全部几列，同时撞了几列时先报哪一列不一定
            named = re.search(r"row\.(\w+) |\b\w+\.(\w+)\S* id=", str(got))
            assert named is not None, got
            return (named[1] or named[2]) in want.args
        case RaceCondition(), RaceCondition():
            return True
        case Exception(), _:
            return type(want) is type(got)
        case list(), list():
            return len(want) == len(got) and all(map(_agree, want, got))
        case (set() as columns, bool() as is_race), tuple():
            return got[1] == is_race and got[0] in (columns or {None})
        case _:
            return type(want) is type(got) and want == got


def describe(op: Op, held: list[tuple[Comp, Any]]) -> str:
    """一步操作写成一行。held 是手里的行"""
    match op:
        case "call", comp, method, args, kwargs:
            return f"{comp.name_}.{method}({_arguments(args, kwargs)})"
        case "peek", comp, kwargs:
            return f"{comp.name_}.upsert({_arguments((), kwargs)})"
        case "during", inner, point, command, skip, meanwhile:
            when = f"第 {skip + 1} 条 " if skip else ""
            when += f"{command} {'之前' if point == 'before' else '之后'}"
            others = "；".join(describe(other, held) for other in meanwhile)
            return f"{describe(inner, held)}  {when}插进：{others}"
        case "together", ops:
            return f"同时：{'；'.join(describe(other, held) for other in ops)}"
        case "others", comp, writes, _version:
            done = [
                f"删 {row_id}" if values is None else f"写 {row_id} {_show(values)}"
                for row_id, values in writes
            ]
            return f"别的事务 {comp.name_}：{'；'.join(done)}"
        case ("insert" | "edit" as name, comp, row_id, values):
            return f"{name} {comp.name_} {row_id}：{_show(values)}"
        case ("update" | "scribble" as name, which, changes):
            comp, row = held[which]
            what = "改回原样" if changes is None else _show(changes)
            return f"{name} {comp.name_} {row['id']}：{what}"
        case "upsert", comp, kwargs, changes, fill, broken:
            text = f"upsert {comp.name_}({_arguments((), kwargs)})：{_show(changes)}"
            text += f"；新建的还有 {_show(fill)}"
            return text + "；中途抛异常" * broken
    name, *args = op
    return " ".join([name, *map(_show, args)])


def _arguments(args: tuple, kwargs: Values) -> str:
    """调用时括号里的样子"""

    def show(value: Any) -> str:
        if not isinstance(value, dict):
            return _show(value)
        items = (f"{key!r}: {_show(item)}" for key, item in value.items())
        return f"{{{', '.join(items)}}}"

    named = (f"{key}={show(value)}" for key, value in kwargs.items())
    return ", ".join([*map(show, args), *named])


def _show(value: Any) -> str:
    if isinstance(value, type):
        return value.name_ if hasattr(value, "name_") else value.__name__
    if isinstance(value, dict):
        return " ".join(f"{key}={_show(item)}" for key, item in value.items()) or "{}"
    if isinstance(value, (list, tuple)):
        return "(" + ", ".join(map(_show, value)) + ")"
    if (
        type(value) is int
        and abs(value) >= 2**63
        and abs(value) & (abs(value) - 1) == 0
    ):
        return f"{'-' * (value < 0)}2**{abs(value).bit_length() - 1}"
    return repr(value)


def error_text(error: Exception, want: Any = None) -> str:
    """want 是模型说的。同时撞了几列时先报哪一列不一定，写成 ?"""
    message = str(error).replace(f"{INSTANCE}:", "")
    if isinstance(want, UniqueViolation) and len(set(want.args)) > 1:
        message = re.sub(r"row\.\w+", "row.?", message)
    return f"{type(error).__name__}: {message}"


class Fuzz:
    """跑一个种子。给了 log 的，还和录下来的比"""

    def __init__(
        self, seed: int, comps: dict[Comp, int], real: Real, log: Recording | None
    ) -> None:
        self.seed = seed
        self.comps = comps
        self.model = Model()
        self.real = real
        self.log = log
        self.sides = (self.model, real)
        real.start_over()
        # 录下来的只查列里放得下的值：放不下的，没有行会等于它，发什么命令没有约定
        odd = 0 if log else 1
        self.script = Script(seed, comps, self.model.session, self.model.held, odd)
        self.trace: list[str] = []
        self.transaction = self.step = 0

    async def run(self, transactions: int) -> None:
        for number in range(transactions):
            self.transaction, self.step = number + 1, 0
            self.trace.clear()
            if number % 10 == 0:
                await self.reset()
            await self.run_transaction()

    async def reset(self) -> None:
        """两边都换成同一批新数据。这一步不录"""
        log, self.log = self.log, None
        self.model.db.tables.clear()
        self.model.db.numbers.clear()
        await self.real.flush()
        for comp in self.comps:
            await self.both(self.script.new_table(comp))
            if comp.commit_seq_:
                # 有几行没有号：加提交序号列之前就有的历史行
                old = sorted(row["id"] for row in self.script.rows[comp][:3])
                for row_id, number in zip(old, (-3, 0, 0)):
                    await self.both(("set_number", comp, row_id, number))
        await self.same_database()
        self.real.sent()
        self.log = log

    async def begin(self) -> None:
        for side in self.sides:
            side.held.clear()
            await side.session.__aenter__()

    def discard(self) -> None:
        for side in self.sides:
            side.session.discard()

    async def run_transaction(self) -> None:
        script = self.script
        script.begin()
        keep_repos = script.chance(0.5)
        only_master, explicit_ids = script.chance(0.3), script.chance(0.1)
        for side in self.sides:
            if not keep_repos:  # 不清的话，用的是上一个事务里取的 repo
                side.repos.clear()
            side.session.only_master = only_master
            side.session.explicit_ids_only = explicit_ids
        if self.log:
            title = f"—— 第 {self.transaction} 个事务"
            title += "，只读 master" * only_master + "，id 都要自己给" * explicit_ids
            self.log.step(title)
        await self.begin()
        for self.step in range(1, script.rng.randint(3, 16)):
            await self.both(script.step())
        if script.chance(0.6) and (spoil := script.spoil()):
            await self.both(spoil)
        if script.chance(0.1):
            self.discard()
        else:
            await self.commit()
        await self.same_database()
        if script.chance(0.1):  # 事务结束之后接着用，两边都要报错
            with script.plain_values():
                await self.both(script.read(next(iter(self.comps))))

    async def both(self, op: Op) -> tuple[Any, Any]:
        """两边各做一遍 op，比结果"""
        self.trace.append(describe(op, self.model.held))
        want, got = [await side.run(op) for side in self.sides]
        if self.log:
            self.record(op, want, got)
        if not _agree(want, got):
            self.fail("结果对不上", want, got)
        if self.model.last_id != self.real.last_id:
            self.fail("新建的行的 id 对不上", self.model.last_id, self.real.last_id)
        return want, got

    def record(self, op: Op, want: Any, got: Any) -> None:
        """
        这一步发了什么命令、怎么报的错。说不准的不录：并发读里哪条先发出去，之后行进缓存的先后也就说不准了；
        is_unique_conflicts 先查哪一列
        """
        assert self.log is not None
        sent = self.real.sent()
        lines = sent if self.script.ordered and op[0] != "conflicts" else []
        wants, gots = (r if isinstance(r, list) else [r] for r in (want, got))
        lines += [
            error_text(result, expected)
            for result, expected in zip(gots, wants)
            if isinstance(result, Exception)
        ]
        self.log.step(self.trace[-1], *lines)

    async def commit(self) -> None:
        await self.both(("commit",))
        self.discard()
        # 刚插入的行版本号是随机的，两边改成一样，之后读到的才一样
        for comp, table in self.model.db.tables.items():
            for row in table.values():
                if row["_version"] == 0:
                    version = next(self.script.versions)
                    for side in self.sides:
                        await side.set_version(comp, row["id"], version)

    async def same_database(self) -> None:
        want, got = self.model.image(), await self.real.image()
        for key in sorted(want.keys() | got.keys()):
            if want.get(key) != got.get(key):
                self.fail(f"库里的 {key!r} 对不上", want.get(key), got.get(key))
        for comp, rows in self.script.rows.items():
            rows[:] = [dict(row) for row in self.model.db.tables[comp].values()]

    def fail(self, what: str, want: Any, got: Any) -> None:
        where = f"第 {self.transaction} 个事务第 {self.step} 步"
        lines = [f"种子 {self.seed} {where}，{what}"]
        lines += [f"  {i:3} {step}" for i, step in enumerate(self.trace, 1)]
        lines += [f"模型：{want!r}", f"真的：{got!r}"]
        raise AssertionError("\n".join(lines))
