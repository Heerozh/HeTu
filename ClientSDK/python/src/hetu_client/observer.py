"""
观察钩子：给压测工具统计用。

Observer hooks for load-testing tools.
"""

from __future__ import annotations


class Observer:
    """
    方法全部可选，缺省什么也不做。在发送路径和读循环上同步调用，要便宜；抛出的异常只记日志。

    - ``kind``：``rpc`` / ``rpcs`` / ``sub`` / ``unsub`` / ``raw``；``target``：System 名或组件名。
    - ``outcome``：``ok`` / ``rejected`` / ``failed`` / ``null``（订阅回了 None）/ ``late``（等的一方
      已经超时或取消）。
    - ``seconds`` 从写 socket 之前量到回复解码完；``nbytes`` 是线上的字节数。

    All methods are optional no-ops, called synchronously on the send path and in the
    reader loop: keep them cheap. Exceptions they raise are only logged.
    """

    def on_sent(self, kind: str, target: str, nbytes: int) -> None:
        pass

    def on_replied(
        self, kind: str, target: str, outcome: str, seconds: float, nbytes: int
    ) -> None:
        pass

    def on_synced(self, target: str, seconds: float) -> None:
        pass

    def on_pushed(self, component: str, sub_id: str, rows: int, nbytes: int) -> None:
        pass

    def on_closed(self, code: int) -> None:
        pass
