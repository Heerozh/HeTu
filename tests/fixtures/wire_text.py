"""
把发给 Redis 的命令、提交的 payload 写成看得懂的文字，给录下来的答案（recorded.py）用。

不丢东西：每个 key、区间的端、索引项都解开成组件、列、值，再编回去核对，对得上才写成短的，对不上就照原样写字节。所以文字一样，发出去的
就一样。只有新行的版本号写成 ?，它是随机的。写法：

    HGETALL Unit 5 7                             一次往返里的两条
    ZRANGE Unit.slot[1] (3 .. 9] desc limit 2    zone=1 那一组里，3 < slot <= 9，倒着读
    VER Unit 5=3 7=1                             这两行还是这两个版本
    CNT Unit.owner [1 .. 2#7] = 3                从 owner=1 到 owner=2、id=7 那一行为止，还是 3 行
    ZADD Unit 7: owner 2, slot[1] 5              id=7 的行加进这几个索引
"""

import math
import re
from collections.abc import Iterable
from typing import Any

import msgpack
import numpy as np
from fixtures.commit_payload import FIRST_VERSIONS, pack_payload, unpack_payload

from hetu.data import BaseComponent
from hetu.data.backend import TableReference
from hetu.data.backend.base import (
    GROUP_TERMINATOR,
    ROW_ID_TOKEN_LEN,
    from_sortable_bytes,
    group_prefix_,
    index_member_,
    index_value_bytes_,
    member_row_id_,
    member_value_,
    row_id_token_,
    to_sortable_bytes,
)
from hetu.data.backend.redis_model import RedisModelClient

type Comp = type[BaseComponent]

_NAN = to_sortable_bytes(np.float64(math.nan))


def _word(value: bytes | str) -> str:
    """一个值。规规矩矩的直接写，别的写成 repr"""
    if isinstance(value, bytes):
        try:
            value = value.decode()
        except UnicodeDecodeError:
            return repr(value)
    return value if re.fullmatch(r"[\w.+-]+", value) else repr(value)


def _pairs(args: list[bytes]) -> str:
    """HSET 的 列 值 列 值……"""
    fields = {
        name.decode(): _word(value)
        for name, value in zip(args[::2], args[1::2], strict=True)
    }
    if "id" in fields:  # 整行都写的是新行
        assert int(fields["_version"]) in FIRST_VERSIONS
        fields["_version"] = "?"
    return " ".join(f"{name}={value}" for name, value in fields.items())


def _join(entries: Iterable[tuple[str, str]], between: str) -> list[str]:
    """(开头, 内容) 一项一行。开头一样、又挨着的写在一行里"""
    lines: list[str] = []
    last = ""
    for head, text in entries:
        if head and head == last:
            lines[-1] += between + text
        else:
            lines.append(f"{head} {text}" if head else text)
        last = head
    return lines


class WireText:
    """一个实例、1 号簇里的这些组件"""

    def __init__(self, instance: str, comps: Iterable[Comp]) -> None:
        self.refs = {comp.name_: TableReference(comp, instance, 1) for comp in comps}
        self.prefix = re.compile(
            re.escape(instance) + r":(\w+):\{CLU1\}(:.*)", re.DOTALL
        )

    # ---- key 和索引项 ----

    def table(self, key: bytes) -> tuple[Comp, str]:
        """key → (哪个组件, 剩下的部分)"""
        found = self.prefix.fullmatch(key.decode())
        assert found is not None, key
        return self.refs[found[1]].comp_cls, found[2]

    def row(self, key: bytes) -> str:
        comp, rest = self.table(key)
        kind, row_id = rest[1:].split(":")
        assert kind == "id"
        return f"{comp.name_} {row_id}"

    def index(self, key: bytes, prefix: bytes) -> tuple[Comp, str, str]:
        """索引的 key → (组件, 索引, 组件.索引[分组值…])。prefix 是组前缀，从索引项里来"""
        comp, rest = self.table(key)
        kind, index = rest[1:].split(":")[:2]
        client = RedisModelClient
        ref = self.refs[comp.name_]
        assert (
            client.index_zset_key_(client.index_key(ref, index), prefix) == key.decode()
        )
        assert kind == "index"
        columns = comp.index_groups_[index]
        group = _split(comp, columns, prefix)
        assert group_prefix_(comp, index, group) == prefix
        text = f"[{', '.join(map(repr, group))}]" if group else ""
        return comp, index, f"{comp.name_}.{index}{text}"

    def entry(self, key: bytes, data: bytes) -> tuple[Comp, str, str, str]:
        """索引 key 和索引项里的值段 → (组件, 索引, 索引的写法, 值的写法)"""
        comp, rest = self.table(key)
        index = rest[1:].split(":")[1]
        columns = (*comp.index_groups_[index], index)
        values = _split(comp, columns, data)
        assert index_value_bytes_(comp, index, dict(zip(columns, values))) == data
        prefix = group_prefix_(comp, index, values[:-1])
        return *self.index(key, prefix), repr(values[-1])

    def bound(self, key: bytes, bound: bytes, upper: bool) -> tuple[str, str]:
        """区间的一端 → (索引的写法, 这一端的写法)"""
        assert bound[:1] == b"["
        data = bound[1:]
        if data.endswith((b"\x00", b"\x00\xff")):
            after = data.endswith(b"\xff")  # 排在这个值的所有行后面，不然是前面
            *_, index, value = self.entry(key, data[: -2 if after else -1])
            closed = after == upper
        else:
            closed, row_id = True, member_row_id_(data)
            *_, index, value = self.entry(key, member_value_(data))
            value = f"{value}#{row_id}"
        if upper:
            return index, value + ("]" if closed else ")")
        return index, ("[" if closed else "(") + value

    def span(self, key: bytes, low: bytes, high: bytes) -> str:
        index, start = self.bound(key, low, upper=False)
        same, end = self.bound(key, high, upper=True)
        assert index == same
        return f"{index} {start} .. {end}"

    # ---- 命令 ----

    def commands(self, commands: list[list[bytes]]) -> str:
        """一次往返里发出去的读库的命令"""
        return "; ".join(_join(map(self.command, commands), " "))

    def command(self, args: list[bytes]) -> tuple[str, str]:
        name, key, *rest = args
        match name.decode(), rest:
            case "HGETALL", []:
                comp_name, row_id = self.row(key).split()
                return f"HGETALL {comp_name}", row_id
            case "ZLEXCOUNT", [low, high]:
                return "", f"ZLEXCOUNT {self.span(key, low, high)}"
            case "ZRANGE", [start, stop, b"BYLEX", *options]:
                desc = options[:1] == [b"REV"]
                limit, offset, count = options[desc:]
                assert (limit, offset) == (b"LIMIT", b"0")
                low, high = (stop, start) if desc else (start, stop)
                span = self.span(key, low, high)
                return "", f"ZRANGE {span}{' desc' * desc} limit {int(count)}"
        return "", " ".join(map(repr, args))

    # ---- 提交 ----

    def payload(self, packed: bytes) -> list[str]:
        """提交的内容，一项一行"""
        parts = unpack_payload(packed)
        assert pack_payload(parts) == packed  # 长度、整数各有几种写法，都该用最短的那种
        checks, pushes, deleted, tables, channels, *numbers = parts
        assert numbers != [[]]  # 没有号要发时没有最后一段
        lines = _join(map(self.check, checks), " ")
        # 同一行连着加进、移出几个索引的，写在一行里
        lines += _join(map(self.push, pushes), ", ")
        if deleted:
            assert set(deleted.values()) == {True}
            ids = [member_row_id_(token) for token in deleted]
            assert [row_id_token_(row_id) for row_id in ids] == [*deleted]
            lines.append(f"deleted {' '.join(map(str, ids))}")
        for channel, message in tables:
            comp, rest = self.table(channel)
            assert rest == RedisModelClient.TABLE_CHANNEL_SUFFIX
            ids = msgpack.unpackb(message, raw=True)
            lines.append(f"PUBLISH {comp.name_} {' '.join(map(_word, ids))}")
        lines += [f"PUBLISH {self.channel(channel)}" for channel in channels]
        for key, count in numbers[0] if numbers else ():
            lines.append(f"INCRBY {self.counter(key)} {count}")
        return lines

    def notices(self, packed: bytes) -> dict[str, set[int]]:
        """提交的内容里主动发的通知：{频道: 变动的行}。按值订阅的频道只叫醒，不带内容"""
        _checks, _pushes, _deleted, tables, channels, *_numbers = unpack_payload(packed)
        found: dict[str, set[int]] = {channel.decode(): set() for channel in channels}
        for channel, ids in tables:
            found[channel.decode()] = set(map(int, unpack_payload(ids)))
        assert len(found) == len(tables) + len(channels)  # 一个频道只发一次
        return found

    def check(self, check: list[Any]) -> tuple[str, str]:
        match check:
            case [b"VER", key, version]:
                comp_name, row_id = self.row(key).split()
                return f"VER {comp_name}", f"{row_id}={version.decode()}"
            case [b"NX", key, code, label]:
                return "", f"NX {self.row(key)} {code.decode()} {label.decode()!r}"
            case [b"UNIQ", key, start, stop, code, label]:
                *_, index, value = self.entry(key, start[1:-1])
                assert [start, stop] == [
                    b"[" + start[1:-1] + end for end in (b"\x00", b"\x00\xff")
                ]
                text = f"UNIQ {index} {value} {code.decode()} {label.decode()!r}"
                return "", text
            case [b"CNT", key, low, high, int(count), label]:
                span = self.span(key, low, high)
                return "", f"CNT {span} = {count} {label.decode()!r}"
        raise AssertionError(check)

    def push(self, push: list[Any]) -> tuple[str, str]:
        match push:
            case [b"ZADD", key, b"0", member] | [b"ZREM", key, member]:
                comp, _index, index, value = self.entry(key, member_value_(member))
                row_id = member_row_id_(member)
                assert index_member_(member_value_(member), row_id) == member
                head = f"{push[0].decode()} {comp.name_} {row_id}:"
                return head, f"{index.removeprefix(comp.name_ + '.')} {value}"
            case [b"HSET", key, *fields]:
                return "", f"HSET {self.row(key)} {_pairs(fields)}"
            case [b"DEL", key]:
                return "", f"DEL {self.row(key)}"
            case [b"HSETSEQ", int(slot), zset, prefix, token, key, *fields]:
                comp, _index, index = self.index(zset, prefix)
                row_id = member_row_id_(token)
                assert len(token) == ROW_ID_TOKEN_LEN
                assert self.row(key) == f"{comp.name_} {row_id}"
                text = f"HSET {self.row(key)} {_pairs(fields)}"
                return "", f"{text} 发第 {slot} 组的号，加进 {index}"
        raise AssertionError(push)

    def channel(self, channel: bytes) -> str:
        """值频道，名字是索引 key 加上值的编码"""
        comp, rest = self.table(channel)
        _kind, index, token = rest[1:].split(":")
        ref = self.refs[comp.name_]
        key = RedisModelClient.index_key(ref, index).encode()
        if re.fullmatch("([0-9a-f]{2})*", token):
            data = bytes.fromhex(token)
            if RedisModelClient.value_channel_(key.decode(), data) == channel.decode():
                return " ".join(self.entry(key, data)[2:])
        return f"{comp.name_}.{index} {token}"  # 太长的值，名字里是摘要

    def counter(self, key: bytes) -> str:
        """提交序号列一个组的计数器"""
        comp, rest = self.table(key)
        kind, index, *group = rest[1:].split(":")
        assert kind == "seq" and index == comp.commit_seq_
        prefix = bytes.fromhex(group[1]) if group else b""
        ref = self.refs[comp.name_]
        cluster = RedisModelClient.cluster_prefix(ref)
        same = RedisModelClient.seq_counter_key_(cluster, comp, prefix)
        assert same == key.decode()
        values = _split(comp, comp.index_groups_[index], prefix)
        return f"{comp.name_}.{index}{list(values) if group else ''}"


def _split(comp: Comp, columns: tuple[str, ...], data: bytes) -> tuple:
    """索引里一串值的编码 → 各列的值。最后一列后面没有终止符"""
    values = []
    for number, name in enumerate(columns):
        dtype = comp.dtype_map_[name]
        last = number == len(columns) - 1 and GROUP_TERMINATOR not in data
        if last:
            part, data = data, b""
        elif dtype.kind in "US":
            part, _, data = data.partition(GROUP_TERMINATOR)
        else:
            part, data = data[:8], data[8:]
        if dtype.kind == "f" and part == _NAN:  # 它的编码解不回来
            values.append(math.nan)
        else:
            values.append(from_sortable_bytes(dtype, part).item())
    return tuple(values)
