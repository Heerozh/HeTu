"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

import logging
from typing import Any, override

import msgspec

from ...common.helper import brief
from .pipeline import JSONType, MessageProcessLayer

logger = logging.getLogger("HeTu.root")
replay = logging.getLogger("HeTu.replay")


class JSONBinaryLayer(MessageProcessLayer, alias="jsonb"):
    """
    把list/dict转换为byte的类
    """

    def __init__(self):
        super().__init__()
        self.msg_encoder = msgspec.msgpack.Encoder()
        self.msg_decoder = msgspec.msgpack.Decoder()
        self.buffer = bytearray()

    def is_handshake_required(self) -> bool:
        """
        是否需要在连接时进行握手
        """
        return False

    @override
    def handshake(self, message: bytes) -> tuple[Any, bytes]:
        """
        连接前握手工作，例如协商参数等。
        返回的第一个值会保存在连接中，贯穿之后的encode/decode调用。
        返回的第二个值会发送给对端。
        """
        return None, b""

    @override
    def encode(self, layer_ctx: Any, message: JSONType | bytes) -> JSONType | bytes:
        """
        对消息进行正向处理
        """
        assert type(message) in (list, dict), (
            "jsonb正向处理的message必须是list或dict类型"
        )

        try:
            self.msg_encoder.encode_into(message, self.buffer)
            return bytes(self.buffer)
        except Exception as e:
            self.encode_failed_(message, e)
            raise

    @override
    def decode(self, layer_ctx: Any, message: JSONType | bytes) -> JSONType | bytes:
        """
        对消息进行逆向处理
        """
        assert type(message) is bytes, "jsonb逆向处理的message必须是bytes类型"

        try:
            return self.msg_decoder.decode(message)
        except Exception as e:
            self.decode_failed_(message, e)
            raise

    @override
    def native_step_(self, layer_ctx: Any) -> tuple[Any, ...]:
        if type(self) is not JSONBinaryLayer:
            return super().native_step_(layer_ctx)
        return (
            "msgpack",
            self.msg_encoder.encode,
            self.msg_decoder.decode,
            self.encode_failed_,
            self.decode_failed_,
        )

    def encode_failed_(self, message: Any, e: Exception) -> None:
        logger.error(
            f"❌ [📡Pipeline] [JsonB层]  JSONB序列化失败，消息：{brief(message)}，异常：{type(e).__name__}:{e}",
            exc_info=e,
        )

    def decode_failed_(self, message: Any, e: Exception) -> None:
        logger.error(
            f"❌ [📡Pipeline] [JsonB层]  JSONB反序列化失败，消息：{brief(message)}，异常：{type(e).__name__}:{e}",
            exc_info=e,
        )
