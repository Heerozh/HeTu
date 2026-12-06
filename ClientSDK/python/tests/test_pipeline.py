"""
客户端一侧的层（不连服务器、不 import hetu）：hello 的格式、握手回复的校验、握手前后的编解码。和服务端的层
能不能互通由 HeTu 的 tests/test_client_sdk_pipeline.py 对跑。
"""

import hashlib
import hmac
import subprocess
import sys

import msgspec
import pytest
from cryptography.hazmat.primitives.asymmetric.x25519 import (
    X25519PrivateKey,
    X25519PublicKey,
)
from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305
from hetu_client import (
    ClientPipeline,
    CryptoLayer,
    HandshakeError,
    JsonbLayer,
    ZlibLayer,
    default_layers,
)


def test_import_does_not_pull_in_the_server():
    code = (
        "import sys, hetu_client; print('hetu' in sys.modules, 'numpy' in sys.modules)"
    )
    out = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=True
    )
    assert out.stdout.split() == ["False", "False"]


def test_unsigned_hello_is_the_raw_public_key():
    hello = CryptoLayer().client_hello()
    assert len(hello) == 32


def test_signed_hello_layout():
    hello = CryptoLayer("secret").client_hello()
    assert len(hello) == 92
    assert hello[:4] == b"H2A1"
    assert hello[36:44] == bytes(8)  # 时间戳：同 C# 填 0
    payload, signature = hello[:-32], hello[-32:]
    assert signature == hmac.new(b"secret", payload, hashlib.sha256).digest()


def test_hello_frame_is_plain_msgpack_of_handshake_layers():
    pipe = ClientPipeline(default_layers())
    hellos = msgspec.msgpack.decode(pipe.hello())
    assert hellos[0] == b""  # zlib：用服务端的字典
    assert len(hellos) == 2 and len(hellos[1]) == 32


def test_handshake_reply_must_match_layer_count():
    pipe = ClientPipeline(default_layers())
    pipe.hello()
    with pytest.raises(HandshakeError):
        pipe.handshake(msgspec.msgpack.encode([]))  # 服务端拒绝时回空列表


def test_handshake_rejects_a_bad_public_key():
    pipe = ClientPipeline(default_layers())
    pipe.hello()
    with pytest.raises(HandshakeError):
        pipe.handshake(msgspec.msgpack.encode([b"dict", b"too short"]))


def test_layers_pass_through_before_handshake():
    pipe = ClientPipeline(default_layers())
    frame = pipe.encode(["x", 1])
    assert msgspec.msgpack.decode(frame) == ["x", 1]


def test_jsonb_only_pipeline_has_no_handshake():
    pipe = ClientPipeline([JsonbLayer()])
    assert pipe.num_handshake_layers == 0
    assert msgspec.msgpack.decode(pipe.hello()) == []
    pipe.handshake(msgspec.msgpack.encode([]))
    assert pipe.decode(pipe.encode(["rpc", "a", 1])) == ["rpc", "a", 1]


def test_crypto_and_zlib_after_handshake_round_trip_with_a_mirror_peer():
    """
    客户端自己对拍：拿另一组客户端层扮演对端（方向字节反过来），验证握手之后的流式压缩、加密能连续往返。
    真正和服务端的层互通在 HeTu 的交叉测试里
    """
    client = CryptoLayer()
    hello = client.client_hello()
    server_private = X25519PrivateKey.generate()
    client.client_handshake(server_private.public_key().public_bytes_raw())
    shared = server_private.exchange(X25519PublicKey.from_public_bytes(hello))
    peer = ChaCha20Poly1305(hashlib.blake2b(shared, digest_size=32).digest())
    for i in range(1, 4):
        frame = client.encode(b"hello %d" % i)
        nonce = b"\xff" + i.to_bytes(11, "big")
        assert peer.decrypt(nonce, frame, None) == b"hello %d" % i
        back = peer.encrypt(b"\x00" + i.to_bytes(11, "big"), b"back %d" % i, None)
        assert client.decode(back) == b"back %d" % i

    zc, zs = ZlibLayer(), ZlibLayer()
    zc.client_handshake(b"updt\nowner")
    zs.client_handshake(b"updt\nowner")
    for i in range(50):
        data = msgspec.msgpack.encode(["updt", "owner", i])
        assert zs.decode(zc.encode(data)) == data


def test_crypto_rejects_truncated_frames():
    client = CryptoLayer()
    client.client_hello()
    client.client_handshake(X25519PrivateKey.generate().public_key().public_bytes_raw())
    with pytest.raises(ValueError):
        client.decode(b"short")
