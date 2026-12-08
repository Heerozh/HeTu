"""
Python 客户端（hetu_client，ClientSDK/python）的管线层与服务端的层互通：握手的几种 auth_key 组合、两个方向的
一串帧、签名版 hello 的布局。设计稿 docs/superpowers/specs/2026-12-06-python-client-sdk-design.md §9.2。
"""

import hetu_client
import pytest

from hetu.server import pipeline


def _server(auth_key: str | None = None) -> pipeline.MessagePipeline:
    """服务端默认的三层（不用单例 ServerMessagePipeline，每个用例一份）"""
    server = pipeline.MessagePipeline()
    server.add_layer(pipeline.JSONBinaryLayer())
    server.add_layer(pipeline.ZlibLayer())
    server.add_layer(pipeline.CryptoLayer(auth_key))
    return server


def _handshake(server: pipeline.MessagePipeline, client: hetu_client.ClientPipeline):
    """走一遍握手（同 websocket.py 的顺序），返回服务端的 pipe_ctx"""
    hello = server.decode(None, client.hello())
    assert isinstance(hello, list)
    ctx, reply = server.handshake(hello)
    client.handshake(reply)
    return ctx


@pytest.mark.parametrize(
    ("server_key", "client_key"),
    [("secret", "secret"), (None, None), (None, "secret")],
    ids=["same-key", "no-key", "server-without-key"],
)
def test_handshake_and_frames_both_directions(server_key, client_key):
    server = _server(server_key)
    client = hetu_client.ClientPipeline(hetu_client.default_layers(client_key))
    ctx = _handshake(server, client)
    # 一串帧：加密的 nonce 和 zlib 的流都要连续
    for i in range(200):
        up = ["rpc", "sys", i, {"k": "v" * (i % 7)}, b"\x00\x01"]
        assert server.decode(ctx, client.encode(up)) == up
        down = ["updt", "Comp.id[1:None:1][:1]", {i: {"id": i, "x": 1.5}}]
        assert client.decode(server.encode(ctx, down)) == down


@pytest.mark.parametrize(
    ("server_key", "client_key"),
    [("secret", "wrong"), ("secret", None)],
    ids=["wrong-key", "unsigned-hello"],
)
def test_server_rejects_mismatched_auth_key(server_key, client_key):
    server = _server(server_key)
    client = hetu_client.ClientPipeline(hetu_client.default_layers(client_key))
    hello = server.decode(None, client.hello())
    assert isinstance(hello, list)
    with pytest.raises(pipeline.CryptoLayer.HandshakeError):
        server.handshake(hello)


def test_client_treats_empty_reply_as_rejected():
    """服务端握手失败时回空列表再断开（websocket.py），客户端要认成握手失败"""
    server = _server()
    client = hetu_client.ClientPipeline(hetu_client.default_layers())
    client.hello()
    with pytest.raises(hetu_client.HandshakeError):
        client.handshake(server.encode(None, []))


def test_signed_hello_layout_matches_the_server_parser():
    """签名版 hello：H2A1 + 公钥 32 + 时间戳 8（同 C# 填 0）+ 随机数 16 + HMAC 32"""
    hello = hetu_client.CryptoLayer("secret").client_hello()
    assert len(hello) == pipeline.CryptoLayer.SIGNED_HELLO_SIZE
    assert hello[:4] == pipeline.CryptoLayer.SIGNED_HELLO_MAGIC
    assert hello[36:44] == bytes(8)
    server_layer = pipeline.CryptoLayer("secret")
    assert server_layer._parse_client_public_key(hello) == hello[4:36]


def test_layers_from_config_builds_the_same_stack():
    layers = hetu_client.layers_from_config(
        [{"type": "jsonb"}, {"type": "zlib", "level": 1}, {"type": "crypto"}],
        auth_key="k",
    )
    assert [type(layer) for layer in layers] == [
        hetu_client.JsonbLayer,
        hetu_client.ZlibLayer,
        hetu_client.CryptoLayer,
    ]
    server = _server("k")
    client = hetu_client.ClientPipeline(layers)
    ctx = _handshake(server, client)
    assert server.decode(ctx, client.encode(["rpc", "x"])) == ["rpc", "x"]


def test_layers_from_config_rejects_unsupported_layers():
    with pytest.raises(NotImplementedError):
        hetu_client.layers_from_config([{"type": "zstd"}])
