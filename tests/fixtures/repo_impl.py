"""
在 `ctx.repo` 读库的时机上动手脚：模拟副本落后、断线，或者在两次读之间插进别的写入。

客户端有内核连接池时（单机 Redis、代理），`ctx.repo` 在 C++ 里直接收发，不经过客户端的任何方法，只能从网络上拦
（redis_tap.py）。没有的时候（SQLite、原生集群……）读库只经过客户端的三个方法：

- `zrange_bylex_(idx_key, b_left, b_right, desc, limit)` 查索引；
- `hgetall_many_(table_ref, row_ids)` 取行，按 id 读一行也是它；
- `zlexcount_(idx_key, lo, hi)` 计数。

用例带上 `client_reads`，Redis 的客户端也当作没有连接池，就能在这三个方法上拦，同一个用例各个后端都能跑。
"""

import contextlib
import copy
from collections.abc import Awaitable, Callable, Iterator
from typing import Any, cast
from unittest.mock import patch

import pytest

from hetu.data.backend import Backend, Session, SessionRepository
from hetu.data.backend.idmap import IdentityMap
from hetu.data.backend.redis import RedisBackendClient
from hetu.data.backend.redis_model import RedisModelClient
from hetu.native import core


def use_client_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    """从现在起，`ctx.repo` 的读都经过客户端的三个方法，见模块说明"""
    for name in ("native_pool_", "read_pool_"):
        monkeypatch.setattr(RedisBackendClient, name, lambda self: None)
    # 后端按事件循环记住了用哪种 repo，可能是只会找连接池读的那种
    monkeypatch.setattr(
        Session, "using", lambda self, comp_cls: SessionRepository(self, comp_cls)
    )


@pytest.fixture
def client_reads(monkeypatch):
    """整个用例里 `ctx.repo` 的读都经过客户端的三个方法，见模块说明"""
    use_client_reads(monkeypatch)


@contextlib.contextmanager
def before_row_fetch(
    backend: Backend, hook: Callable[[], Awaitable[object]]
) -> Iterator[None]:
    """
    master 下一次取行（`hgetall_many_`）之前先等 hook() 做完。只拦一次，hook 自己的读照常。

    range、按索引的 get 是先查索引再取行，hook 正好插在这两步中间；按 id 读的 hook 在查过事务缓存之后。用例要带
    `client_reads`，被拦的 session 要 only_master
    """
    master = cast(RedisModelClient, backend.master)
    fetch = master.hgetall_many_
    fired = False

    async def hgetall_many_(*args):
        nonlocal fired
        if not fired:
            fired = True
            await hook()
        return await fetch(*args)

    with patch.object(master, "hgetall_many_", new=hgetall_many_):
        yield
    assert fired, "没有取过行，用例没测到想测的"


def shadow_client(
    client: RedisModelClient, **methods: Callable[..., Any]
) -> RedisModelClient:
    """
    client 的替身：methods 里给的方法换掉，别的照旧，client 自己不动。

    是拷一份，不是用 `__getattr__` 转发：转发过去的方法里再调 `self.hgetall_many_`，调到的还是没换的那个
    """
    shadow = copy.copy(client)
    vars(shadow).update(methods)
    return shadow


def wrap_session_client(
    monkeypatch: pytest.MonkeyPatch,
    wrap: Callable[[RedisModelClient], RedisModelClient],
) -> None:
    """
    事务里的读改用 wrap(选中的客户端)，一般是它的 `shadow_client`。只管事务：订阅、顶号核查这些直接用客户端的读照常。
    用例要带 `client_reads`
    """
    chosen = Session.master_or_servant
    monkeypatch.setattr(
        Session,
        "master_or_servant",
        property(lambda self: wrap(chosen.fget(self))),  # type: ignore[union-attr]
    )


# ==== 只有 tests/test_native_*.py 在用：把两种实现放在一起比 ====

NATIVE = core is not None
"""这个进程里 `Session.using()` 给的应该是内核版的 repo"""


def check_implementation(session: Session, comp_cls) -> None:
    """有内核时被测的必须是内核版的 repo，免得悄悄测成了 Python 版还以为测过内核了"""
    if NATIVE:
        from hetu.data.backend.native_repo import NativeRepository

        assert isinstance(session.using(comp_cls), NativeRepository)


class PythonSession(Session):
    """逻辑、事务缓存都固定用纯 Python 的事务，给差分测试当标准答案。收发另外由后端决定，见 `python_url`"""

    def __init__(self, *args):
        super().__init__(*args)
        self.clean()

    def clean(self):
        super().clean()
        self._idmap = IdentityMap()

    def using(self, comp_cls):
        return SessionRepository(self, comp_cls)


def python_url(url: str) -> str:
    """
    加上一个内核不认识的选项，用这个 url 的客户端就整个走 redis-py（见内核的设计稿 §6.5）。0 本来就是默认值，
    对 redis-py 没有影响
    """
    return url + "?health_check_interval=0"


def use_python_repo(monkeypatch: pytest.MonkeyPatch) -> None:
    """从现在起 `Session.using()` 给的都是 Python 版的 repo"""
    monkeypatch.setattr(
        Session, "using", lambda self, comp_cls: SessionRepository(self, comp_cls)
    )


@pytest.fixture
def python_repo(monkeypatch):
    """整个用例都用 Python 版的 repo"""
    use_python_repo(monkeypatch)
