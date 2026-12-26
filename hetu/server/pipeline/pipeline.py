"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

import logging
from typing import Any, ClassVar

from ...common.helper import brief
from ...common.singleton import Singleton
from ...i18n import _
from ...native import core

logger = logging.getLogger("HeTu.root")
replay = logging.getLogger("HeTu.replay")

JSONType = dict[str, Any] | list[Any]
PipeContext = list[Any]


class DecodedTooLarge(ValueError):
    """
    报文解压后超过了上限（`MessagePipeline.max_decoded_size`）。按非法报文断开连接。

    A message grew past the size limit while being decoded.
    """


class MessageProcessLayerFactory:
    _registry: ClassVar[dict[str, type[MessageProcessLayer]]] = {}

    @staticmethod
    def register(alias: str, client_cls: type[MessageProcessLayer]) -> None:
        MessageProcessLayerFactory._registry[alias.lower()] = client_cls

    @staticmethod
    def create(**kwargs) -> MessageProcessLayer:
        alias = kwargs.pop("type").lower()
        if alias not in MessageProcessLayerFactory._registry:
            raise NotImplementedError(
                _("{alias} MessageProcessLayer未实现").format(alias=alias)
            )
        return MessageProcessLayerFactory._registry[alias](**kwargs)


class MessageProcessLayer:
    def __init_subclass__(cls, **kwargs):
        """让继承子类自动注册alias"""
        super().__init_subclass__()
        assert "alias" in kwargs, _(
            "{cls_name} MessageProcessLayer子类必须指定alias参数"
        ).format(cls_name=cls.__name__)
        MessageProcessLayerFactory.register(kwargs["alias"], cls)

    def __init__(self, **kwargs: Any):
        self._parent: MessagePipeline = None  # type: ignore
        self._layer_idx = -1

    def on_attach(self, parent: MessagePipeline, layer_idx: int):
        self._parent = parent
        self._layer_idx = layer_idx

    @property
    def output_cap(self) -> int | None:
        """
        decode 最多该解出多少字节，None 是不限。会让内容变大的层（解压）要传给解压器，到了就停：几百 KB 的一帧能解出
        几百 MB，先全部解出来再量就晚了。它比上限多 1，管道据此认出超了的。

        How many bytes `decode` needs to produce at most (None: unlimited).
        """
        limit = self._parent.max_decoded_size if self._parent is not None else None
        return None if limit is None else limit + 1

    def is_handshake_required(self) -> bool:
        """
        是否需要在连接时进行握手
        """
        return True

    def handshake(self, message: bytes) -> tuple[Any, bytes]:
        """
        连接前握手工作，例如协商参数等。
        返回的第一个值会保存在连接中，贯穿之后的encode/decode调用。
        返回的第二个值会发送给对端。
        """
        raise NotImplementedError()

    def encode(self, layer_ctx: Any, message: JSONType | bytes) -> JSONType | bytes:
        """
        对消息进行正向处理
        """
        raise NotImplementedError()

    def decode(self, layer_ctx: Any, message: JSONType | bytes) -> JSONType | bytes:
        """
        对消息进行逆向处理
        """
        raise NotImplementedError()

    def native_step_(self, layer_ctx: Any) -> tuple[Any, ...]:
        """
        C++ 内核（`core.Codec`）怎么跑这一层：第一项是种类，后面是直接调的函数，各种类要给什么见
        native/src/pipeline.cpp 的 `Codec::parse`。

        缺省是调这一层自己的 encode / decode，自定义的层不用管它。内置的 jsonb、zlib、crypto 给出底下的库函数，省掉这两
        层 Python 调用；继承它们再改写的子类要走缺省的，否则改写的方法就被绕过去了。
        """
        return ("python", self.encode, self.decode, layer_ctx)


class MessagePipeline:
    """
    消息流层叠处理类。

    这里的layer有些需要全局初始化，有些需要连接初始化
    比如zstd的训练就是全局字典
    ecdh的密钥交换是连接初始化
    """

    def __init__(self) -> None:
        self._layers: list[MessageProcessLayer] = []
        self._disabled: list[bool] = []
        # 收到的报文每解一层之后最多多少字节，None 是不限。服务端按 WEBSOCKET_MAX_SIZE 设
        self.max_decoded_size: int | None = None

    def add_layer(self, layer: MessageProcessLayer):
        """
        添加一层流处理组件，例如压缩或加密组件。
        """
        self._layers.append(layer)
        self._disabled.append(False)
        layer.on_attach(self, len(self._layers) - 1)

    def disable_layer(self, idx: int):
        """
        禁用指定索引的层：收发都跳过它，也不参与握手（客户端不发它的握手消息）。
        要在连接握手之前调用。
        """
        self._disabled[idx] = True

    def clean(self):
        """
        清除所有层，重置管道
        """
        self._layers.clear()
        self._disabled.clear()
        self.max_decoded_size = None

    @property
    def num_layers(self) -> int:
        return len(self._layers)

    @property
    def num_handshake_layers(self) -> int:
        """参与握手的层数（禁用层不算），也就是客户端握手消息应有的条数"""
        return sum(
            1
            for layer, disabled in zip(self._layers, self._disabled)
            if not disabled and layer.is_handshake_required()
        )

    def handshake(self, client_messages: list[bytes]) -> tuple[PipeContext, bytes]:
        """
        通过客户端发来的握手消息，完成所有层的握手工作。
        返回握手后的上下文；以及要发送给客户端的握手消息。
        """
        # logger.info(f"🔧 [📡Pipeline] 握手开始 {client_messages} ")
        pipe_ctx: PipeContext = []
        reply_messages = []
        handshake_index = 0
        for i, layer in enumerate(self._layers):
            # 禁用层不参与握手，但 pipe_ctx 仍按层下标对齐（占一个 None）：
            # encode / decode 都按层下标取 ctx
            if not self._disabled[i] and layer.is_handshake_required():
                ctx, reply = layer.handshake(client_messages[handshake_index])
                pipe_ctx.append(ctx)
                reply_messages.append(reply)
                handshake_index += 1
            else:
                pipe_ctx.append(None)

        logger.info(_("🔧 [📡Pipeline] 握手完成 {pipe_ctx}").format(pipe_ctx=pipe_ctx))
        return pipe_ctx, self.encode(None, reply_messages)

    def encode(
        self, pipe_ctx: PipeContext | None, message: JSONType, until=-1
    ) -> bytes:
        """
        对消息进行正向处理，可以传入until参数表示只处理到哪层
        """
        ctx = None
        encoded: JSONType | bytes = message
        for i, layer in enumerate(self._layers):
            if self._disabled[i]:
                continue
            if 0 < until < i:
                break
            if pipe_ctx is not None:
                ctx = pipe_ctx[i]
            encoded = layer.encode(ctx, encoded)
        assert type(encoded) is bytes
        return encoded

    def decode(self, pipe_ctx: PipeContext | None, message: bytes) -> JSONType:
        """
        对消息进行逆向处理。解某一层之后超过 max_decoded_size 就抛 DecodedTooLarge
        """
        ctx = None
        limit = self.max_decoded_size
        decoded: JSONType | bytes = message
        for i in reversed(range(len(self._layers))):
            if self._disabled[i]:
                continue
            if pipe_ctx is not None:
                ctx = pipe_ctx[i]
            decoded = self._layers[i].decode(ctx, decoded)
            if limit is not None and type(decoded) is bytes and len(decoded) > limit:
                raise DecodedTooLarge(
                    f"message is larger than {limit} bytes after decoding"
                )
        assert isinstance(decoded, (dict, list)), _(
            "最终解码结果必须是JSON类型, 但实际得到: {decoded}"
        ).format(decoded=brief(decoded))
        return decoded

    def codec(self, pipe_ctx: PipeContext) -> core.Codec:
        """
        握完手的连接用它收发，和 `encode` / `decode` 一样，由 C++ 内核来跑。交给它之后，这条连接就不能再调
        `encode` / `decode` 了：压缩的流、加密的计数器两边各走各的，会错开。

        The native codec of one connection. Use it instead of `encode` / `decode` once
        the handshake is done.
        """
        steps = [
            layer.native_step_(ctx)
            for layer, disabled, ctx in zip(
                self._layers, self._disabled, pipe_ctx, strict=True
            )
            if not disabled
        ]
        return core.Codec(steps, self.max_decoded_size)


class ServerMessagePipeline(MessagePipeline, metaclass=Singleton):
    """
    服务器端的消息流层叠处理类，单例模式。
    """
