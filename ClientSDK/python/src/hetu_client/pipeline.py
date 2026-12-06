"""
客户端一侧的消息管线：jsonb（msgpack）、zlib、crypto 三层，对应服务端的 ``hetu/server/pipeline``。

线格式见设计稿 docs/superpowers/specs/2026-12-06-python-client-sdk-design.md §4.1。改这里要和服务端的
层、C# SDK 的 ``Pipeline.cs`` / ``*Layer.cs`` 同一个提交改。

Client side of the message pipeline (jsonb / zlib / crypto), matching the server's
``hetu/server/pipeline`` byte for byte.
"""

from __future__ import annotations

import hashlib
import hmac
import os
import zlib
from collections.abc import Iterable, Mapping
from typing import Any

import msgspec
from cryptography.hazmat.primitives.asymmetric.x25519 import (
    X25519PrivateKey,
    X25519PublicKey,
)
from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305

from .errors import HandshakeError


class ClientLayer:
    """
    客户端一侧的层。一条连接一份实例，握手得到的状态存在实例里。握手之前 ``encode`` / ``decode``
    原样放行（同服务端 ctx 为 None 时），所以握手帧只经过不握手的层（jsonb）。

    One instance per connection; handshake state lives in the instance. Before the
    handshake, encode / decode pass data through unchanged.
    """

    handshake_required: bool = True

    def client_hello(self) -> bytes:
        """握手时发给服务端的这一层的 hello。The hello sent for this layer."""
        return b""

    def client_handshake(self, reply: bytes) -> None:
        """收到服务端这一层的回复，完成握手。Finish the handshake with the reply."""

    def encode(self, data: Any) -> Any:
        raise NotImplementedError

    def decode(self, data: Any) -> Any:
        raise NotImplementedError


class JsonbLayer(ClientLayer):
    """list / dict ↔ msgpack，同服务端的 ``JSONBinaryLayer``（msgspec，缺省设置）。"""

    handshake_required = False

    def __init__(self) -> None:
        self._encoder = msgspec.msgpack.Encoder()
        self._decoder = msgspec.msgpack.Decoder()

    def encode(self, data: Any) -> bytes:
        return self._encoder.encode(data)

    def decode(self, data: Any) -> Any:
        return self._decoder.decode(data)


class ZlibLayer(ClientLayer):
    """
    流式 zlib，同服务端的 ``ZlibLayer``：hello 为空表示用服务端的字典，服务端在回复里发来字典。每条消息
    ``compress`` 之后 ``flush(Z_SYNC_FLUSH)``，两个方向各是一条连续的流。
    """

    def __init__(self, level: int = 1, wbits: int = zlib.MAX_WBITS) -> None:
        self.level = level
        self.wbits = wbits
        self._compressor: Any = None
        self._decompressor: Any = None

    def client_hello(self) -> bytes:
        return b""

    def client_handshake(self, reply: bytes) -> None:
        self._compressor = zlib.compressobj(
            self.level, zlib.DEFLATED, self.wbits, zdict=reply
        )
        self._decompressor = zlib.decompressobj(self.wbits, zdict=reply)

    def encode(self, data: Any) -> Any:
        if self._compressor is None:
            return data
        return self._compressor.compress(data) + self._compressor.flush(
            zlib.Z_SYNC_FLUSH
        )

    def decode(self, data: Any) -> Any:
        if self._decompressor is None:
            return data
        return self._decompressor.decompress(data)


class CryptoLayer(ClientLayer):
    """
    X25519 协商 + ChaCha20-Poly1305，同服务端的 ``CryptoLayer``。

    hello：给了 auth_key 时是 92 字节的签名版（``H2A1`` + 公钥 32 + 时间戳 8（同 C# 填 0）+ 随机数 16 +
    前 60 字节的 HMAC-SHA256），否则是旧格式的 32 字节公钥。会话密钥是 X25519 共享点的 BLAKE2b-256；nonce
    不上线路：方向字节（客户端发 0xff、服务端发 0x00）+ 11 字节大端计数，每个方向从 1 开始。
    """

    SIGNED_HELLO_MAGIC = b"H2A1"
    NONCE_SIZE = 12
    TAG_SIZE = 16

    def __init__(self, auth_key: str | bytes | None = None) -> None:
        if isinstance(auth_key, str):
            auth_key = auth_key.encode("utf-8")
        self._auth_key = auth_key or None
        self._private: X25519PrivateKey | None = None
        self._cipher: ChaCha20Poly1305 | None = None
        self._send_nonce = 0
        self._recv_nonce = 0

    def client_hello(self) -> bytes:
        self._private = X25519PrivateKey.generate()
        public = self._private.public_key().public_bytes_raw()
        if self._auth_key is None:
            return public
        # 同 C# 的 CryptoLayer.BuildSignedHello：时间戳 8 字节填 0、随机数 16 字节
        payload = self.SIGNED_HELLO_MAGIC + public + bytes(8) + os.urandom(16)
        return payload + hmac.new(self._auth_key, payload, hashlib.sha256).digest()

    def client_handshake(self, reply: bytes) -> None:
        if self._private is None:
            raise HandshakeError("crypto layer: client_hello was not sent")
        try:
            shared = self._private.exchange(X25519PublicKey.from_public_bytes(reply))
        except ValueError as e:
            raise HandshakeError(f"crypto layer: bad server public key: {e}") from e
        self._private = None
        key = hashlib.blake2b(shared, digest_size=32).digest()
        self._cipher = ChaCha20Poly1305(key)

    def encode(self, data: Any) -> Any:
        if self._cipher is None:
            return data
        self._send_nonce += 1
        nonce = b"\xff" + self._send_nonce.to_bytes(self.NONCE_SIZE - 1, "big")
        return self._cipher.encrypt(nonce, data, None)

    def decode(self, data: Any) -> Any:
        if self._cipher is None:
            return data
        if len(data) < self.TAG_SIZE:
            raise ValueError(f"crypto layer: frame too short ({len(data)} bytes)")
        self._recv_nonce += 1
        nonce = b"\x00" + self._recv_nonce.to_bytes(self.NONCE_SIZE - 1, "big")
        return self._cipher.decrypt(nonce, data, None)


class ClientPipeline:
    """
    一条连接的管线：层的种类和顺序必须和服务端的 ``PACKET_LAYERS`` 一致。

    The pipeline of one connection; layers must match the server's ``PACKET_LAYERS``.
    """

    def __init__(self, layers: Iterable[ClientLayer]) -> None:
        self.layers = list(layers)

    @property
    def num_handshake_layers(self) -> int:
        return sum(1 for layer in self.layers if layer.handshake_required)

    def hello(self) -> bytes:
        """第一帧：各握手层的 hello 按层的顺序排成列表。The first frame."""
        hellos = [
            layer.client_hello() for layer in self.layers if layer.handshake_required
        ]
        return self.encode(hellos)

    def handshake(self, reply_frame: bytes) -> None:
        """
        用服务端的握手回复完成各层的握手。条数不对（服务端拒绝时回空列表）抛 ``HandshakeError``。

        Finish every layer's handshake; raises HandshakeError on a mismatched reply.
        """
        try:
            reply = self.decode(reply_frame)
        except Exception as e:  # 回复来自服务端，解不开都算握手失败
            raise HandshakeError(f"undecodable handshake reply: {e}") from e
        if not isinstance(reply, list) or len(reply) != self.num_handshake_layers:
            raise HandshakeError(
                "server rejected the handshake "
                "(PACKET_LAYERS or auth_key does not match the server)"
            )
        replies = iter(reply)
        for layer in self.layers:
            if layer.handshake_required:
                msg = next(replies)
                if not isinstance(msg, bytes):
                    raise HandshakeError(f"bad handshake reply item: {msg!r:.100}")
                layer.client_handshake(msg)

    def encode(self, message: Any) -> bytes:
        data = message
        for layer in self.layers:
            data = layer.encode(data)
        return data

    def decode(self, frame: bytes) -> Any:
        data: Any = frame
        for layer in reversed(self.layers):
            data = layer.decode(data)
        return data


def default_layers(auth_key: str | bytes | None = None) -> list[ClientLayer]:
    """
    和服务端默认 ``PACKET_LAYERS`` 相同的三层：jsonb、zlib、crypto。

    The same three layers as the server's default ``PACKET_LAYERS``.
    """
    return [JsonbLayer(), ZlibLayer(), CryptoLayer(auth_key)]


def layers_from_config(
    packet_layers: Iterable[Mapping[str, Any]], auth_key: str | bytes | None = None
) -> list[ClientLayer]:
    """
    照服务端 ``config.yml`` 的 ``PACKET_LAYERS``（已解析的列表）建层。``auth_key`` 给了就盖过配置里的。
    首期只认 jsonb / zlib / crypto。

    Build layers from the server's (already loaded) ``PACKET_LAYERS``.
    """
    layers: list[ClientLayer] = []
    for cfg in packet_layers:
        kind = str(cfg["type"]).lower()
        if kind == "jsonb":
            layers.append(JsonbLayer())
        elif kind == "zlib":
            layers.append(
                ZlibLayer(
                    level=int(cfg.get("level", 1)),
                    wbits=int(cfg.get("wbits", zlib.MAX_WBITS)),
                )
            )
        elif kind == "crypto":
            layers.append(
                CryptoLayer(auth_key if auth_key is not None else cfg.get("auth_key"))
            )
        else:
            raise NotImplementedError(
                f"hetu_client 只支持 jsonb / zlib / crypto 层，不支持 {kind}"
            )
    return layers
