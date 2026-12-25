"""
提交脚本的输入 payload：`[checks, pushes, deleted, table_pubs, value_chans, seq_allocs]`，没有号要发时没有最后一段，
格式见 redis/commit_v2.lua。看一个事务会发什么，从它的缓存组装出来；测提交脚本本身，自己拼一份
"""

from typing import Any

import msgpack

FIRST_VERSIONS = range(1, 2**24 + 1)
"""新插入的行，版本号从这里面随机取，不从 1 开始：同一个 id 删掉又插回来时，读过旧行的事务才不会把新行当成旧行"""


def pack_payload(payload: Any) -> bytes:
    """打包成提交脚本收的样子，表频道的消息也是这样打包的。str 和 bytes 打包出来一样"""
    return msgpack.packb(payload, use_bin_type=False)  # type: ignore[return-value]


def unpack_payload(packed: bytes) -> list[Any]:
    """解开。字符串一律是 bytes：索引 member 不是合法的 UTF-8"""
    return msgpack.unpackb(packed, raw=True)


def build_commit(idmap: Any) -> tuple[list[str], list[Any], list[Any]]:
    """事务缓存 idmap 现在提交的话，发给提交脚本的 (keys, 解开的 payload)，以及要发号的行"""
    built = idmap.build_commit()
    assert built is not None, "没有要提交的改动"
    keys, packed, seq_rows = built
    return keys, unpack_payload(packed), seq_rows


def commit_payload(idmap: Any) -> list[Any]:
    """同上，只要 payload"""
    return build_commit(idmap)[1]
