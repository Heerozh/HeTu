"""
看得见发了哪些读库命令的后端：不管 repo 是哪种实现、连的是哪种数据库，都能数出一次操作读了几次索引、取了几行、用了几次往返
"""

import itertools
from collections.abc import AsyncIterator
from typing import cast

import pytest
from fixtures.redis_tap import Command, CommandLog, RedisTap

from hetu.data.backend import Backend
from hetu.data.backend.redis_model import RedisModelClient
from hetu.data.backend.sqlite import SQLiteBackendClient


def _record_calls(log: CommandLog, node: str, client: RedisModelClient) -> None:
    """包住客户端最底下几个读行、读索引的方法，每次调用记成 Redis 上同样的命令"""
    trips = itertools.count(1)
    get, hgetall_many = client.get, client.hgetall_many_
    zrange, zlexcount = client.zrange_bylex_, client.zlexcount_

    def note(*commands: tuple) -> None:
        trip = next(trips)
        for command in commands:
            args = [a if isinstance(a, bytes) else str(a).encode() for a in command]
            log.log.append(Command(node, 0, trip, args))

    def get_(ref, row_id, *args, **kwargs):
        note(("HGETALL", client.row_key(ref, row_id)))
        return get(ref, row_id, *args, **kwargs)

    def hgetall_many_(ref, row_ids):
        note(*(("HGETALL", client.row_key(ref, row_id)) for row_id in row_ids))
        return hgetall_many(ref, row_ids)

    def zrange_bylex_(key, left, right, desc, limit):
        by = ("BYLEX", "REV") if desc else ("BYLEX",)
        note(("ZRANGE", key, left, right, *by, "LIMIT", 0, limit))
        return zrange(key, left, right, desc, limit)

    def zlexcount_(key, low, high):
        note(("ZLEXCOUNT", key, low, high))
        return zlexcount(key, low, high)

    vars(client).update(
        hgetall_many_=hgetall_many_, zrange_bylex_=zrange_bylex_, zlexcount_=zlexcount_
    )
    if isinstance(client, SQLiteBackendClient):  # Redis 的 get 走的也是 hgetall_many_
        vars(client).update(get=get_)


@pytest.fixture
async def watched_backend(
    backend_name, mod_backend_config
) -> AsyncIterator[tuple[Backend, CommandLog]]:
    """
    (后端, 它发出去的读库命令)。连的库和 `mod_auto_backend` 的是同一个。

    Redis、Valkey 从网络上看，repo 是哪种实现都一样。SQLite 没有网络，原生集群的客户端会绕开代理自己去连各个节点，但这两种
    后端只走 Python 版的 repo，包住客户端的方法就数得到
    """
    if backend_name in ("redis", "valkey"):
        tap = RedisTap()
        master, (servant,) = (
            mod_backend_config["master"],
            mod_backend_config["servants"],
        )
        yield await tap.backend(master, servant), tap
        await tap.close()
        return
    backend = Backend(mod_backend_config)
    backend.post_configure(components=[])
    log = CommandLog()
    for node, client in (("master", backend.master), ("servant", backend.servant)):
        _record_calls(log, node, cast(RedisModelClient, client))
    yield backend, log
    await backend.close()
