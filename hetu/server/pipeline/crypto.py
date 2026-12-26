"""
@author: Heerozh (Zhang Jianhao)
@copyright: Copyright 2024, Heerozh. All rights reserved.
@license: Apache2.0 可用作商业项目，再随便找个角落提及用到了此项目 :D
@email: heeroz@gmail.com
"""

import hashlib
import hmac
import logging
from dataclasses import dataclass, field
from typing import Any, override

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.asymmetric.x25519 import (
    X25519PrivateKey,
    X25519PublicKey,
)
from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305

from ...i18n import _
from .pipeline import JSONType, MessageProcessLayer

logger = logging.getLogger("HeTu.root")
replay = logging.getLogger("HeTu.replay")


class CryptoLayer(MessageProcessLayer, alias="crypto"):
    """
    加密层
    使用 ECDH (Curve25519) 协商密钥，使用 ChaCha20-Poly1305-IETF 进行加密通讯。
    """

    # ChaCha20-Poly1305-IETF 用 96-bit (12 bytes) nonce
    NONCE_SIZE = 12
    # 认证标签，加在密文后面
    TAG_SIZE = 16
    LEGACY_HELLO_SIZE = 32
    SIGNED_HELLO_MAGIC = b"H2A1"
    SIGNED_HELLO_SIZE = 92

    @dataclass
    class CryptoContext:
        session_key: bytes
        server_side: bool
        send_nonce: int
        recv_nonce: int
        _cipher: ChaCha20Poly1305 = field(init=False, repr=False, compare=False)

        def __post_init__(self):
            # 每连接复用一个原生 AEAD 对象，不必每个小包都重新装载密钥。
            self._cipher = ChaCha20Poly1305(self.session_key)

        def __repr__(self) -> str:
            return f"CryptoContext('{self.session_key.hex()[:8]}...')"

    class HandshakeError(ValueError):
        """
        握手失败异常。str() 故意保持含糊（"unknown protocol"），避免向客户端/扫描器泄漏
        失败原因；diagnostic 字段携带详细原因，仅供 server 本地日志使用（不发给客户端）。

        Handshake failure. str() stays vague on purpose so no reason leaks to the
        client/scanner; `diagnostic` carries the detailed reason for the
        server-side log only.
        """

        def __init__(self, diagnostic: str):
            super().__init__("unknown protocol")
            self.diagnostic = diagnostic

    @staticmethod
    def mask_auth_key(auth_key: str | bytes | None) -> str:
        """
        脱敏展示 auth_key：保留首尾真实字符、中间打码，便于在日志中辨识、跨服务器对比
        密钥是否一致，又不泄漏完整值。过短（<8）的密钥整体打码，以免露首尾即暴露大半内容。

        Mask an auth_key, keeping a few real head/tail chars for identification and
        cross-server comparison without leaking the full value. Keys shorter than 8
        chars are fully masked so head/tail don't expose most of the content.
        """
        if not auth_key:
            return ""
        if isinstance(auth_key, bytes):
            auth_key = auth_key.decode("utf-8", errors="replace")
        n = len(auth_key)
        if n < 8:
            return "*" * n
        edge = min(4, (n - 4) // 2)
        return auth_key[:edge] + "*" * (n - 2 * edge) + auth_key[-edge:]

    def __init__(self, auth_key: str | bytes | None = None):
        super().__init__()
        if isinstance(auth_key, str):
            auth_key = auth_key.encode("utf-8")
        self._auth_key = auth_key or None

    def _parse_client_public_key(self, message: bytes) -> bytes:
        if len(message) == self.LEGACY_HELLO_SIZE:
            if self._auth_key is not None:
                raise self.HandshakeError(
                    _(
                        "客户端发送未签名握手包，但服务器配置了 auth_key"
                        "（客户端可能未配置 auth_key）"
                    )
                )
            return message

        if (
            len(message) == self.SIGNED_HELLO_SIZE
            and message[:4] == self.SIGNED_HELLO_MAGIC
        ):
            payload = message[:-32]
            signature = message[-32:]
            client_public_key = message[4:36]
            if self._auth_key is not None:
                expected = hmac.new(self._auth_key, payload, hashlib.sha256).digest()
                if not hmac.compare_digest(signature, expected):
                    raise self.HandshakeError(
                        _("握手签名不匹配，客户端 auth_key 与服务器不一致")
                    )
            return client_public_key

        raise self.HandshakeError(
            _("无法识别的握手包格式（非 HeTu 客户端 / 协议版本不符）")
        )

    @staticmethod
    def _derive_session_key(private_key: X25519PrivateKey, peer_public: bytes) -> bytes:
        # 1. ECDH: 计算共享点 (Shared Point)
        # 在数学上，ECDH 本质上就是标量乘法 (Scalar Multiplication)。
        # 对端给的是全零等小阶点时共享点恒为零，exchange() 会抛 ValueError 拒绝
        shared_point = private_key.exchange(
            X25519PublicKey.from_public_bytes(peer_public)
        )

        # 2. KDF: 派生会话密钥 (Session Key)
        # 直接使用共享点作为密钥并不总是安全的（虽然Curve25519通常可以），
        # 推荐使用 Hash 函数通过共享点派生出会话密钥。这里使用 Blake2b。
        return hashlib.blake2b(shared_point, digest_size=32).digest()

    def client_handshake(self, client_pvt: bytes, server_pub: bytes) -> CryptoContext:
        """
        客户端握手辅助函数。
        """
        session_key = self._derive_session_key(
            X25519PrivateKey.from_private_bytes(client_pvt), server_pub
        )
        return self.CryptoContext(session_key, False, 0, 0)

    @override
    def handshake(self, message: bytes) -> tuple[Any, bytes]:
        """
        连接前握手工作。
        预期 message 为客户端的 Public Key (32 bytes)。
        返回的第一个值(SessionKey)会保存在连接中，贯穿之后的encode/decode调用。
        返回的第二个值(ServerPublicKey)会发送给客户端。
        """
        try:
            if not message:
                raise ValueError("unknown protocol")

            client_public_key = self._parse_client_public_key(message)

            # 生成服务端临时密钥对 (Ephemeral Key Pair)，与客户端公钥派生会话密钥
            private_key = X25519PrivateKey.generate()
            session_key = self._derive_session_key(private_key, client_public_key)

            # 返回 Session Key 作为 Context，以及服务端的公钥给客户端
            ctx = self.CryptoContext(session_key, True, 0, 0)
            return ctx, private_key.public_key().public_bytes_raw()

        except self.HandshakeError as e:
            logger.warning(
                _(
                    "⚠️ [📡Pipeline] [Crypto层] 握手失败: {diag} (本机 auth_key: {key})"
                ).format(
                    diag=e.diagnostic,
                    key=self.mask_auth_key(self._auth_key) or _("未设置"),
                )
            )
            raise
        except Exception as e:
            logger.warning(_("⚠️ [📡Pipeline] [Crypto层] 握手异常: {err}").format(err=e))
            raise

    @override
    def encode(
        self, layer_ctx: CryptoContext | None, message: JSONType | bytes
    ) -> JSONType | bytes:
        """
        发送消息时调用：加密
        输入: 明文 bytes（通常是压缩后的数据）。
        输出: Ciphertext + Tag；nonce 由双方按方向独立递增，不上线路。

        Encrypt compressed bytes with an implicit, direction-specific nonce.
        """
        # 如果没有握手成功或者不需要加密，layer_ctx 为空
        if not layer_ctx:
            return message

        assert isinstance(message, bytes), "CryptoLayer只能加密bytes类型数据"

        # 每个 key 下 nonce 唯一；方向前缀隔离客户端和服务端的计数器。
        layer_ctx.send_nonce += 1
        sign = b"\x00" if layer_ctx.server_side else b"\xff"
        nonce = sign + layer_ctx.send_nonce.to_bytes(
            self.NONCE_SIZE - 1, byteorder="big"
        )
        return layer_ctx._cipher.encrypt(nonce, message, None)

    @override
    def decode(
        self, layer_ctx: CryptoContext | None, message: JSONType | bytes
    ) -> JSONType | bytes:
        """
        接收消息时调用：解密
        输入: Ciphertext + Tag；nonce 由本地接收计数器重建。
        输出: 验证认证标签后的明文 bytes。

        Authenticate and decrypt bytes using the implicit receive nonce.
        """
        if not layer_ctx:
            return message

        assert isinstance(message, bytes), "CryptoLayer只能解密bytes类型数据"

        # 空消息也有 16 字节认证标签；截断帧不消耗 nonce。
        if len(message) < self.TAG_SIZE:
            e = ValueError(self._too_short(message))
            self.decode_failed_(message, e)
            raise e

        layer_ctx.recv_nonce += 1
        sign = b"\xff" if layer_ctx.server_side else b"\x00"
        nonce = sign + layer_ctx.recv_nonce.to_bytes(
            self.NONCE_SIZE - 1, byteorder="big"
        )
        try:
            return layer_ctx._cipher.decrypt(nonce, message, None)
        except InvalidTag as e:
            self.decode_failed_(message, e)
            raise

    @override
    def native_step_(self, layer_ctx: Any) -> tuple[Any, ...]:
        if type(self) is not CryptoLayer or not layer_ctx:
            return super().native_step_(layer_ctx)
        return (
            "crypto",
            layer_ctx._cipher.encrypt,
            layer_ctx._cipher.decrypt,
            layer_ctx.server_side,
            layer_ctx.send_nonce,
            layer_ctx.recv_nonce,
            self.decode_failed_,
        )

    @staticmethod
    def _too_short(message: bytes) -> str:
        return _("解密失败：数据长度不足 (len={length})，可能非加密数据或截断").format(
            length=len(message)
        )

    def decode_failed_(self, message: bytes, e: Exception) -> None:
        if len(message) < self.TAG_SIZE:
            logger.warning(
                _("⚠️ [📡Pipeline] [Crypto层] {err_msg}").format(
                    err_msg=self._too_short(message)
                )
            )
            return
        # 严重安全警告：解密/验证失败意味着数据可能被篡改或密钥不匹配。
        # InvalidTag 没有消息，原因写异常名，否则日志里的原因是空的
        logger.error(
            _("❌ [📡Pipeline] [Crypto层] 解密验证失败，断开连接。原因: {err}").format(
                err=type(e).__name__
            )
        )
