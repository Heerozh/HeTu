#  """
#  @author: Heerozh (Zhang Jianhao)
#  @copyright: Copyright 2024, Heerozh. All rights reserved.
#  @license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
#  @email: heeroz@gmail.com
#  """

import asyncio
import pytest
import numpy as np
import threading
import time
from hetu.common.snowflake_id import SnowflakeID
from hetu.data.backend import Backend

SnowflakeID().init(1, 0)


# 当前文件不能有其他地方用mod_auto_backend，否则会冲突
@pytest.fixture
def mod_auto_backend():
    pytest.skip("mod_auto_backend 已在本文件禁用")


async def test_volatile_table_flush(auto_backend, new_component_env):
    backend = auto_backend("flush_test")

    from hetu.data import define_component, property_field, BaseComponent
    from hetu.data.backend import TableReference, RaceCondition

    @define_component(namespace="pytest", volatile=True)
    class TempData(BaseComponent):
        value: np.int64 = property_field(0, unique=True)

    temp_table = TableReference(TempData, "test", 1)
    table_maint = backend.get_table_maintenance()
    try:
        table_maint.create_table(temp_table)
    except RaceCondition:
        table_maint.flush(temp_table, force=True)

    async with backend.session("test", 1) as session:
        repo = session.using(TempData)
        for i in range(25):
            row = TempData.new_row()
            row.value = i
            await repo.insert(row)

    async with backend.session("test", 1) as session:
        session.only_master = True  # 由于刚插入，可能replica还没同步
        repo = session.using(TempData)
        assert len(await repo.range("id", -np.inf, +np.inf, limit=999)) == 25

    table_maint.flush(temp_table)

    async with backend.session("test", 1) as session:
        session.only_master = True  # 可能replica还没同步
        repo = session.using(TempData)
        assert len(await repo.range("id", -np.inf, +np.inf, limit=999)) == 0


async def test_reconnect(auto_backend, mod_item_model):
    # 因为要用不同的连接flush，所以只能用function scope的auto_backend
    # 且当前文件不能有其他地方用mod_auto_backend，否则会冲突
    from hetu.data.backend import TableReference, RaceCondition

    backend: Backend = auto_backend("flush_test")

    temp_table = TableReference(mod_item_model, "test", 1)
    table_maint = backend.get_table_maintenance()
    try:
        table_maint.create_table(temp_table)
    except RaceCondition:
        table_maint.flush(temp_table, force=True)

    # 初始化测试数据
    row = None
    async with backend.session("test", 1) as session:
        repo = session.using(mod_item_model)
        for i in range(25):
            row = mod_item_model.new_row()
            row.time = i  # 防止unique冲突
            row.name = f"Item_{i}"  # 防止unique冲突
            await repo.insert(row)
    # 等待replica同步
    await backend.wait_for_synced()

    # 测试保存(断开连接）后再读回来
    async with backend.session("test", 1) as session:
        repo = session.using(mod_item_model)
        row = await repo.get(id=row.id)  # type: ignore
        repo.delete(row.id)  # type: ignore
    async with backend.session("test", 1) as session:
        repo = session.using(mod_item_model)
        size = len(await repo.range("id", -np.inf, +np.inf, limit=999))

    # 测试连接关闭
    await backend.close()  # 不close不能重建backend_component_table
    await backend.close()  # 再次close不该报错
    with pytest.raises(ConnectionError):
        backend.post_configure()
    with pytest.raises(ConnectionError):
        await backend.wait_for_synced()
    with pytest.raises(ConnectionError):
        backend.get_mq_client()

    # 重新初始化table和连接后再试
    backend = None  # type: ignore
    table_maint = None
    backend2 = auto_backend("load_test")

    table_maint2 = backend2.get_table_maintenance()
    try:
        table_maint2.create_table(temp_table)
    except RaceCondition:
        pass

    async with backend2.session("test", 1) as session:
        repo = session.using(mod_item_model)
        assert len(await repo.range("id", -np.inf, +np.inf, limit=999)) == size


async def test_get_lock_blocks_until_release(auto_backend):
    backend = auto_backend("lock_test")
    maint1 = backend.get_table_maintenance()
    maint2 = backend.get_table_maintenance()

    holder_ready = threading.Event()
    holder_release = threading.Event()
    waiter_done = threading.Event()
    errors: list[BaseException] = []
    elapsed: dict[str, float] = {}

    def holder():
        try:
            with maint1.get_lock():
                holder_ready.set()
                holder_release.wait(timeout=3.0)
        except BaseException as exc:  # pragma: no cover - debug only
            errors.append(exc)
            holder_ready.set()

    def waiter():
        started = time.perf_counter()
        try:
            with maint2.get_lock():
                elapsed["seconds"] = time.perf_counter() - started
        except BaseException as exc:  # pragma: no cover - debug only
            errors.append(exc)
        finally:
            waiter_done.set()

    t_holder = threading.Thread(target=holder, daemon=True)
    t_waiter = threading.Thread(target=waiter, daemon=True)
    t_holder.start()

    assert holder_ready.wait(timeout=3.0)
    t_waiter.start()
    time.sleep(0.2)
    assert not waiter_done.is_set(), "锁未释放前，第二个get_lock不应拿到锁"

    holder_release.set()
    t_holder.join(timeout=3.0)
    t_waiter.join(timeout=3.0)
    assert not errors, f"线程执行出现异常: {errors!r}"
    assert waiter_done.is_set()
    assert elapsed["seconds"] >= 0.15


async def test_get_lock_renews_while_held(auto_backend):
    """
    迁移、重建索引持锁的时间超过维护锁的过期时间：持有期间后台续期，锁一直是自己的，别的进程拿
    不到，释放时不报错。不续期的话，大表迁移 / 重建跑过 5 分钟锁就过期了，别人能拿到，释放时报错
    """
    backend = auto_backend("lock_renew")
    holder = backend.get_table_maintenance().get_lock()
    holder.timeout = 1.0
    acquired = threading.Event()
    errors: list[BaseException] = []

    def waiter():
        try:
            with backend.get_table_maintenance().get_lock():
                acquired.set()
        except BaseException as exc:  # noqa: BLE001  线程里的任何错误都带回主线程报告
            errors.append(exc)

    with holder:
        t_waiter = threading.Thread(target=waiter, daemon=True)
        t_waiter.start()
        await asyncio.sleep(2.5)  # 持锁时间是过期时间的 2.5 倍
        assert not acquired.is_set(), "持锁期间锁过期了，别的进程拿到了锁"
    t_waiter.join(timeout=3.0)
    assert not errors, f"线程执行出现异常: {errors!r}"
    assert acquired.is_set()
    # 释放之后续期线程都停了
    assert not [t for t in threading.enumerate() if t.name == holder.RENEW_THREAD_NAME]


async def test_get_lock_expires_when_holder_stops_renewing(auto_backend, monkeypatch):
    """持有的进程死了、不再续期：过期后别人能拿到；原持有者释放时报错，也不会删掉别人的锁"""
    backend = auto_backend("lock_expire")
    stuck = backend.get_table_maintenance().get_lock()
    stuck.timeout = 0.3
    # 续期什么也不做，等同于持有的进程已经死了
    monkeypatch.setattr(stuck, "renew_", lambda token, timeout: True)
    stuck.__enter__()
    await asyncio.sleep(0.5)
    # 别人拿到了锁；原持有者释放失败，退出 with 时别人照常释放（锁没被误删）
    with (
        backend.get_table_maintenance().get_lock(),
        pytest.raises(RuntimeError, match="无法释放"),
    ):
        stuck.__exit__(None, None, None)


def test_maintenance_lock_renew_failures(caplog):
    """
    续期出错（比如暂时连不上）下一轮再试，锁还是自己的；续期发现锁已经不是自己的，打 error、
    不再续期，释放时报错
    """
    import logging

    from hetu.data.backend.base import MaintenanceLock

    class FakeLock(MaintenanceLock):
        """锁的状态放在内存里，不会自己过期"""

        def __init__(self):
            super().__init__("fake:lock", timeout=0.3)
            self.owner: bytes | None = None
            self.renews = 0
            self.fail_renews = 0

        def try_acquire_(self, token, timeout):
            if self.owner is not None:
                return False
            self.owner = token
            return True

        def renew_(self, token, timeout):
            self.renews += 1
            if self.fail_renews:
                self.fail_renews -= 1
                raise ConnectionError("连不上")
            return self.owner == token

        def release_(self, token):
            if self.owner != token:
                return False
            self.owner = None
            return True

    def wait_until(cond):
        deadline = time.monotonic() + 5.0
        while not cond():
            assert time.monotonic() < deadline, "等待超时"
            time.sleep(0.01)

    caplog.set_level(logging.WARNING, logger="HeTu.root")
    lock = FakeLock()
    lock.fail_renews = 2
    with lock:
        wait_until(lambda: lock.renews >= 3)  # 前两次出错，第三次续上
        assert not lock.lost
    assert lock.owner is None
    assert "续期失败，将重试" in caplog.text

    renews_when_lost = None
    with pytest.raises(RuntimeError, match="无法释放"), lock:
        lock.owner = b"someone else"  # 锁被别人拿走了
        wait_until(lambda: lock.lost)
        renews_when_lost = lock.renews
        time.sleep(0.3)
    # 断言放在 with 外面：写在里面的话，失败会被释放时的 RuntimeError 盖掉
    assert lock.lost
    assert lock.renews == renews_when_lost, "发现锁丢了之后还在续期"
    assert "已经不是本进程的了" in caplog.text
