"""
repo 有两种实现：纯 Python 的 `SessionRepository`，和 C++ 内核的。平时 `Session.using()` 给哪种由有没有内核决定，
这里是要指定其中一种时用的。
"""

import importlib.util

import pytest

from hetu.data.backend import Session, SessionRepository
from hetu.data.backend.idmap import IdentityMap
from hetu.native import core

NATIVE = (
    core is not None
    and importlib.util.find_spec("hetu.data.backend.native_repo") is not None
)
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
    """
    从现在起 `Session.using()` 给的都是 Python 版的 repo。

    给要拦截 repo 内部步骤的用例用：换掉客户端的读方法（`get`、`range_read_`、`get_many_array_`……）来模拟副本
    落后、断线，或者在两次读之间插进别的写入。内核版的 repo 在 C++ 里读库，不经过这些方法，拦了也白拦。事务本身在
    这些时机上对不对，test_native_repo_races.py 从网络上拦，两种实现都测
    """
    monkeypatch.setattr(
        Session, "using", lambda self, comp_cls: SessionRepository(self, comp_cls)
    )


@pytest.fixture
def python_repo(monkeypatch):
    """整个用例都用 Python 版的 repo，原因见 `use_python_repo`"""
    use_python_repo(monkeypatch)
