"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

# 内置后端（redis / sqlite）不在此 eager import：BackendClientFactory 按 alias 懒加载，
# 这样 `import hetu` 不会把用不到的后端一起拖进来（headless 进程只想认识其中一种）。
from .base import (
    BackendClient,
    BackendClientFactory,
    CommitSeqDiverged,
    InconsistentRangeRead,
    MQClient,
    RaceCondition,
    RowFormat,
    SeqReadResult,
    TableMaintenance,
    UniqueViolation,
)
from .repo import SessionRepository
from .session import Session
from .table import Table, TableReference

__all__ = [
    "Backend",
    "BackendClient",
    "CommitSeqDiverged",
    "InconsistentRangeRead",
    "MQClient",
    "RaceCondition",
    "RowFormat",
    "SeqReadResult",
    "Session",
    "SessionRepository",
    "Table",
    "TableReference",
    "UniqueViolation",
]


import asyncio
import random
from collections.abc import Iterable
from typing import TYPE_CHECKING

from ...native import core

if TYPE_CHECKING:
    from ..component import BaseComponent
    from ..sub import SubscriptionHub


class Backend:
    """
    管理master, servants连接。
    """

    # repository_cls_ 的结论，和下结论时的事件循环
    _repository_cls: type[SessionRepository] = SessionRepository
    _repository_loop: asyncio.AbstractEventLoop | None = None

    def __init__(self, config: dict):
        """
        从配置字典初始化Backend，创建master和servants连接。
        config为配置BACKENDS[i]内容。
        """
        # 除去特定key以外的配置
        extra_config = {
            k: v
            for k, v in config.items()
            if k not in {"type", "master", "servants", "master_weight"}
        }
        client_cls = BackendClientFactory.client_class(config["type"])
        client_cls.check_config_(config)

        # 如果未填写servants，则将master也作为servant使用(为了api统一)。拷贝一份，不改调用方的配置
        servants_urls = list(config.get("servants") or [])
        if not servants_urls:
            servants_urls.append(config["master"])

        # 连接数据库
        self._master = client_cls(config["master"], False, **extra_config)
        self._servants = [
            client_cls(servant, True, **extra_config) for servant in servants_urls
        ]

        # master_weight表示选中的权重，每台副本数据库权重固定为1.0
        #   如果master任务不繁重，理论上提高此值可以降低事务冲突概率，因为从副本读取的值可能落后。
        #   反之降低此值减少主数据库读取负载，但提高冲突概率，也许反而会增加master负载。
        self._master_weight = config.get("master_weight", 1.0)
        self._all_clients = self._servants + [self._master]
        self._total_weight = len(self._servants) + self._master_weight
        # 本进程在这个 backend 上的 worker 级订阅器（见 `SubscriptionHub.of`）：第一次建订阅门面时
        # 懒建，随本对象关闭
        self.sub_hub_: SubscriptionHub | None = None

    async def close(self):
        # 先关订阅器：它的处理循环和 MQClient 还在用下面这些连接
        if (hub := self.sub_hub_) is not None:
            self.sub_hub_ = None
            await hub.close()
        await self._master.close()
        for servant in self._servants:
            await servant.close()

    def post_configure(
        self,
        components: Iterable[type[BaseComponent]] | None = None,
        *,
        servants: bool = True,
    ) -> None:
        """
        对数据库做的配置工作放在这，可以做些减少运维压力的工作，或是需要项目加载完成后才能做的初始化工作。
        此项在服务器完全加载完毕后才会执行，在测试环境中，也是最后调用。

        components: 要做 schema 检查的组件列表。None（服务器默认）表示取
        `SystemClusters` 里所有被 System 引用的组件；不跑 System 的进程（headless
        client、Sandbox、测试）显式传入自己关心的组件即可，无需构建簇。
        servants: 是否也配置 servant 一侧（Redis 为订阅打开 keyspace 通知，逐节点
        CONFIG GET / SET）。不订阅任何东西的进程（hetu call / shell）传 False。
        """
        components = list(components) if components is not None else None
        self._master.post_configure(components)
        if not servants:
            return
        for servant in self._servants:
            servant.post_configure(components)

    async def wait_for_synced(self) -> None:
        """
        sleep等待各个savants数据库和master数据库的数据完成数据同步。防止后续事务获取不到数据。
        只判断调用时间点前的数据，后续新增的数据不做判断，不会出现长时间等待的问题。
        只在性能无关的地方用（测试、维护工具）：每次都要轮询 master 的 INFO，副本约每秒才报一次偏移。
        """
        synced, checkpoint = await self._master.is_synced(None)
        while not synced:
            await asyncio.sleep(0.1)
            synced, __ = await self._master.is_synced(checkpoint)

    @property
    def master(self) -> BackendClient:
        """返回主数据库连接"""
        return self._master

    @property
    def servant(self) -> BackendClient:
        """返回一个从数据库连接，随机选择。如果没有从数据库，则返回主数据库。"""
        return random.choice(self._servants)

    @property
    def master_or_servant(self) -> BackendClient:
        """
        返回主数据库连接或一个从数据库连接，随机选择。
        """
        # 从数据库的权重都是 1，落在它们后面的是主数据库。每次读都要选，random.choices 要慢五六倍
        i = int(random.random() * self._total_weight)
        return self._servants[i] if i < len(self._servants) else self._master

    def get_table_maintenance(self) -> TableMaintenance:
        """
        获取表维护对象，根据不同后端类型返回不同的实现。
        """
        return self._master.get_table_maintenance()

    def get_mq_client(self) -> MQClient:
        """
        获取消息队列连接：一个本地队列，挂在每个 servant 的通知接收器上。订阅的频道按哈希分到各
        servant（每个 MQClient 随机加盐，同一频道在不同 worker 落在不同 servant 上），某个 servant
        订阅失败或断线时换到别的 servant 重订、补读（见 `HubMQClient`）。
        Returns an MQClient spanning every servant: channels are spread over them and moved
        away from a servant whose subscription fails or whose connection is lost.
        """
        first, *rest = self._servants
        return first.get_mq_client(*rest)

    def repository_cls_(self) -> type[SessionRepository]:
        """
        内部方法：`Session.using` 用哪个类。每个节点都用得了 C++ 内核的连接池时是 `NativeRepository`，
        否则是 `SessionRepository`。用不用得了和事件循环有关，换了循环要重新看
        """
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return SessionRepository
        if loop is not self._repository_loop:
            self._repository_cls = SessionRepository
            if core is not None and all(
                client.native_pool_() is not None for client in self._all_clients
            ):
                from .native_repo import NativeRepository

                self._repository_cls = NativeRepository
            self._repository_loop = loop
        return self._repository_cls

    def session(self, instance: str, cluster_id: int) -> Session:
        """
        创建一个Session对象，负责缓存数据修改，并最终提交事务到数据库。
        """
        return Session(self, instance, cluster_id)
