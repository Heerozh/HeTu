"""
统计一次操作里后端客户端的读调用次数，master 与 servant 分开计。

用于 master 读预算断言：本项目的设计约束是"能不读 master 的就不读 master"，普通事务读走
`Backend.master_or_servant` 加权随机，只有少数明确的例外才直接指定 master。预算测试请用
`master_weight: 0` 的配置建 backend，让加权随机永远选不中 master，这样 master 上剩下的读
一定是代码显式指定的，计数才是确定的（见 test_master_read_budget.py）。
"""

from collections.abc import Callable
from contextlib import ExitStack
from contextvars import ContextVar
from unittest.mock import patch

from hetu.data.backend import Backend

# ctx.repo 每次读之前取一次连接池，有的话在内核里直接收发，不经过别的方法：不管要几次往返，算一次
POOL_METHOD = "read_pool_"
# 没有连接池时（原生集群），ctx.repo 取行走 hgetall_many_。get_many_array_ 是客户端的 range 取行用的，
# seq_* 是提交序号列给库外消费方的读
READ_METHODS = (
    "hgetall_many_",
    "get",
    "get_many",
    "get_many_array_",
    "seq_head",
    "seq_head_many",
    "seq_read",
)
# 没有连接池时，ctx.repo 查索引走 zrange_bylex_，计数走 zlexcount_
RANGE_METHODS = ("zrange_bylex_", "zlexcount_", "range", "range_index_")

# 正在一个数过的读方法里：里面再调的读方法不重复数
_inside_read = ContextVar("inside_read", default=False)


def count_reads(
    stack: ExitStack,
    backend: Backend,
    *,
    include_range: bool = False,
) -> Callable[[], dict[str, int]]:
    """
    包住 backend 的 master 与各 servant 的读方法，返回 counts()：调用它得到当前计数，
    key 为 `master` / `servant`。include_range=True 时把索引读也算进去。
    """
    counts = {"master": 0, "servant": 0}

    def wrap(client, node: str) -> None:
        def counted(original):
            async def read(*args, **kwargs):
                if _inside_read.get():
                    return await original(*args, **kwargs)
                counts[node] += 1
                token = _inside_read.set(True)
                try:
                    return await original(*args, **kwargs)
                finally:
                    _inside_read.reset(token)

            return read

        def counted_pool(original):
            def read_pool_():
                pool = original()
                counts[node] += pool is not None
                return pool

            return read_pool_

        for name in READ_METHODS + (RANGE_METHODS if include_range else ()):
            wrapper = counted(getattr(client, name))
            stack.enter_context(patch.object(client, name, new=wrapper))
        wrapper = counted_pool(getattr(client, POOL_METHOD))
        stack.enter_context(patch.object(client, POOL_METHOD, new=wrapper))

    wrap(backend.master, "master")
    for servant in backend._servants:  # type: ignore[reportPrivateUsage]
        wrap(servant, "servant")
    return lambda: dict(counts)
