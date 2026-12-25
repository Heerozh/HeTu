"""
pytest 插件：审计"绕过 master_or_servant 负载均衡、直接落到 master 上的读"。

本项目的设计约束是**能不读 master 的就不读 master**（见 CLAUDE.md）：普通读走
`Backend.master_or_servant` 加权随机摊到副本上，只有少数明确的例外才直接指定 master。
`tests/test_arch_master_reads.py`（源码清单）与 `tests/test_master_read_budget.py`
（几条典型路径的次数预算）平时守着这条线；这个脚本用来**摸底**：跑一遍测试，把实际落到
master 上的读按调用点聚合出来，看有没有计划外的来源。改动读路径之后值得跑一次。

用法（从仓库根目录，`tools` 不是包，靠 PYTHONPATH 让 pytest 找到它）：

    HETU_TEST_BACKENDS=redis PYTHONPATH=tools uv run pytest tests/ -q -p master_read_audit

结果默认写到 master_reads.txt，可用 HETU_AUDIT_OUT 改路径。

原理两步：
1. 把 `Backend.master_or_servant` 钉死在 servant 上（等价 `master_weight: 0`），于是 master
   客户端上还发生的读一定是代码显式指定的，不会和负载均衡撞上的混在一起；
2. 给 `BackendClient` 整棵子类树上定义的读方法打点（读方法可能定义在中间基类，也可能在具体
   后端上），只记 `is_servant=False` 的调用，按调用点聚合。读方法里再调别的读方法只记最外层。

注意：第 1 步会让"写完立刻读"的测试读不到自己刚写的数据（副本还没同步），所以审计这一趟
**会有测试失败，是预期的**——只看报告，别拿这趟的红绿做结论。
"""

import collections
import contextvars
import importlib
import os
import random
import traceback

READ_METHODS = (
    "get",
    "get_many",
    "get_many_array_",
    "range",
    "range_index_",
    "seq_head",
    "seq_head_many",
    "seq_read",
    # 最底下的几个。客户端没有内核连接池时，ctx.repo 直接用前三个
    "zrange_bylex_",
    "hgetall_many_",
    "zlexcount_",
    "kv_get_many_",
)
# ctx.repo 每次读之前取一次连接池，有的话在内核里直接收发，不经过上面这些方法：不管要几次往返，记一次。不是协程函数
POOL_METHOD = "read_pool_"
COUNTS: collections.Counter = collections.Counter()
# 正在一个被记过的读方法里：里面再调的读方法不重复记
_INSIDE_READ = contextvars.ContextVar("inside_read", default=False)

# 这些是读路径自己的中转帧，调用点要继续往上找
_INTERNAL = (
    "backend/session.py",
    "backend/repo.py",
    "backend/redis_model.py",
)


def _call_site() -> str:
    """取第一个不在读路径内部的帧，连同它上面两层，拼成可读的调用点"""
    frames = [
        f
        for f in traceback.extract_stack()[:-2]
        if ("hetu" in f.filename or "tests" in f.filename)
        and "master_read_audit" not in f.filename
    ]
    picked = []
    for f in reversed(frames):
        rel = "/".join(f.filename.replace("\\", "/").split("/")[-2:])
        picked.append(f"{rel}:{f.lineno} {f.name}")
        if not any(part in rel for part in _INTERNAL):
            break
    return " <- ".join(picked[-3:][::-1])


def _client_classes() -> list[type]:
    """BackendClient 与它的全部子类（不止直接子类：具体后端挂在 RedisModelClient 这类中间基类下）"""
    from hetu.data.backend.base import BackendClient, BackendClientFactory

    # 内置后端按 alias 懒加载，先 import 进来才在子类树上
    for module in BackendClientFactory._BUILTIN_MODULES.values():
        importlib.import_module(module)
    found, pending = [], [BackendClient]
    while pending:
        cls = pending.pop()
        if cls not in found:
            found.append(cls)
            pending.extend(cls.__subclasses__())
    return found


def pytest_configure(config):
    from hetu.data.backend import Backend

    def master_or_servant(self):
        return random.choice(self._servants)

    Backend.master_or_servant = property(master_or_servant)

    for cls in _client_classes():
        for name in (*READ_METHODS, POOL_METHOD):
            # 只包这个类自己定义的：继承来的由定义它的那个类包
            orig = vars(cls).get(name)
            if orig is None or getattr(orig, "_audited", False):
                continue

            def make(orig=orig, name=name):
                async def wrapper(self, *a, **kw):
                    if _INSIDE_READ.get():
                        return await orig(self, *a, **kw)
                    if not self.is_servant:
                        COUNTS[(name, _call_site())] += 1
                    token = _INSIDE_READ.set(True)
                    try:
                        return await orig(self, *a, **kw)
                    finally:
                        _INSIDE_READ.reset(token)

                def pool_wrapper(self):
                    pool = orig(self)
                    if pool is not None and not self.is_servant:
                        COUNTS[(name, _call_site())] += 1
                    return pool

                chosen = pool_wrapper if name == POOL_METHOD else wrapper
                chosen._audited = True
                return chosen

            setattr(cls, name, make())


def pytest_sessionfinish(session, exitstatus):
    out = os.environ.get("HETU_AUDIT_OUT", "master_reads.txt")
    lines = [f"{n:>6}  {meth:<24} {site}" for (meth, site), n in COUNTS.most_common()]
    total = sum(COUNTS.values())
    with open(out, "w", encoding="utf-8") as f:
        f.write(f"master 上的读调用总数: {total}\n\n" + "\n".join(lines) + "\n")
    print(f"\n[audit] master 读 {total} 次，明细写入 {out}")
