"""
测试用的事件循环。生产在 Linux / macOS 上跑 uvloop（hetu start 用它），本机（Windows）测试跑的是
标准事件循环，两者的 API 并不完全一样。

Windows 上默认的是 ProactorEventLoop，生产用的却是 selector 事件循环（见 aiohttp_app.new_event_loop）。
C++ 内核的收发要 add_reader，Proactor 没有，测试跑在它上面就悄悄退回 redis-py 了，所以这里固定用 selector 的。
"""

import asyncio


class UvloopSignatureLoop(asyncio.SelectorEventLoop):
    """
    create_task 的签名与 uvloop 一致、只收 name / context 的标准事件循环。3.14 起标准循环的
    create_task 还收 eager_start 等参数，uvloop 0.22 不收（TypeError）：这类用法在标准循环上跑得
    好好的，上了生产的 uvloop 才出错。conftest 让所有异步用例都跑在它上面，本机就能发现
    """

    def create_task(self, coro, *, name=None, context=None):  # type: ignore[override]
        return super().create_task(coro, name=name, context=context)
