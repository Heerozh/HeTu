"""
C++ 内核的消息管道 core.Codec：和 Python 各层（hetu/server/pipeline）编出来的一个字节都不差，出的错、记的日志也一样。

同一份握手结果建两套状态，一套给 Python 的管道、一套给内核，发同样的消息比对。压缩是流式的，前面发过什么会影响后面的字节，
所以每次都连着发一串。
"""

import gc
import logging
import os
import random
import sys
import zlib
from compression import zstd
from typing import Any

import msgspec
import pytest
from cryptography.exceptions import InvalidTag

from hetu.native import core
from hetu.server.pipeline import (
    BrotliLayer,
    CryptoLayer,
    DecodedTooLarge,
    JSONBinaryLayer,
    MessagePipeline,
    MessageProcessLayer,
    ZlibLayer,
    ZstdLayer,
)

KEY = bytes(range(32))


class _Reversed(MessageProcessLayer, alias="test-reversed"):
    """用户自己写的层：内核不认得，要调它的 encode / decode"""

    def handshake(self, message):
        return {"n": 0}, b""

    def encode(self, layer_ctx, message):
        layer_ctx["n"] += 1
        return message[::-1] + bytes([layer_ctx["n"] % 256])

    def decode(self, layer_ctx, message):
        return message[-2::-1]


class _ShoutingZlib(ZlibLayer, alias="test-shouting-zlib"):
    """继承内置的层再改写：改写的方法不能被绕过"""

    def encode(self, layer_ctx, message):
        return b"!" + super().encode(layer_ctx, message)

    def decode(self, layer_ctx, message):
        assert message[:1] == b"!"
        return super().decode(layer_ctx, message[1:])


class _PlainJson(JSONBinaryLayer, alias="test-plain-json"):
    def encode(self, layer_ctx, message):
        return msgspec.json.encode(message)

    def decode(self, layer_ctx, message):
        return msgspec.json.decode(message)


class _NoCrypto(CryptoLayer, alias="test-no-crypto"):
    def encode(self, layer_ctx, message):
        return message

    def decode(self, layer_ctx, message):
        return message


STACKS: dict[str, list[type[MessageProcessLayer]]] = {
    "jsonb": [JSONBinaryLayer],
    "jsonb-zlib": [JSONBinaryLayer, ZlibLayer],
    "jsonb-crypto": [JSONBinaryLayer, CryptoLayer],
    "默认三层": [JSONBinaryLayer, ZlibLayer, CryptoLayer],
    "先加密再压缩": [JSONBinaryLayer, CryptoLayer, ZlibLayer],
    "zstd": [JSONBinaryLayer, ZstdLayer, CryptoLayer],
    "brotli": [JSONBinaryLayer, BrotliLayer, CryptoLayer],
    "自定义的层": [JSONBinaryLayer, _Reversed, ZlibLayer, CryptoLayer],
    "改写过的 zlib": [JSONBinaryLayer, _ShoutingZlib, CryptoLayer],
    "改写过的 jsonb": [_PlainJson, ZlibLayer],
    "改写过的 crypto": [JSONBinaryLayer, _NoCrypto],
}
stacks = pytest.mark.parametrize("stack", STACKS.values(), ids=STACKS.keys())


def _pipe(stack: list[type[MessageProcessLayer]]) -> MessagePipeline:
    pipe = MessagePipeline()
    for cls in stack:
        pipe.add_layer(cls())
    return pipe


def _context(pipe: MessagePipeline, server_side: bool = True) -> list[Any]:
    """一条连接的状态。每次都用同样的密钥、字典，所以两份状态编出来的字节一样"""
    ctx: list[Any] = []
    for layer in pipe._layers:
        if isinstance(layer, CryptoLayer):
            ctx.append(CryptoLayer.CryptoContext(KEY, server_side, 0, 0))
        elif isinstance(layer, ZstdLayer):
            samples = [
                msgspec.msgpack.encode(_message(random.Random(i))) for i in range(500)
            ]
            ctx.append(layer.handshake(zstd.train_dict(samples, 1024).dict_content)[0])
        elif layer.is_handshake_required():
            ctx.append(layer.handshake(b"")[0])
        else:
            ctx.append(None)
    return ctx


def _message(rng: random.Random, depth: int = 0) -> list[Any]:
    """随机的一条消息，形状像真的：短的居多，偶尔有大的"""

    def value(level: int) -> Any:
        kind = rng.randrange(9 if level < 3 else 6)
        if kind == 0:
            return rng.choice(
                (0, 1, -1, 127, 128, -33, 2**31, 2**63 - 1, -(2**63), 2**64 - 1)
            )
        if kind == 1:
            return rng.choice((0.0, -1.5, 1e300, float("inf")))
        if kind == 2:
            return rng.choice((None, True, False))
        if kind in (3, 4):
            return "".join(rng.choices("abc名字é\U0001f600 ", k=rng.randrange(40)))
        if kind == 5:
            return rng.randbytes(rng.choice((0, 3, 60, 5000 if level < 2 else 20)))
        if kind == 6:
            return {
                str(rng.randrange(1000)): value(level + 1)
                for _ in range(rng.randrange(6))
            }
        return [value(level + 1) for _ in range(rng.randrange(6))]

    return [
        rng.choice(("rpc", "updt", "rsp")),
        *(value(depth) for _ in range(rng.randrange(5))),
    ]


# ============ 和 Python 的管道一样 ============


@stacks
def test_same_bytes_as_python(stack):
    pipe = _pipe(stack)
    python_ctx, codec = _context(pipe), pipe.codec(_context(pipe))
    rng = random.Random(1)
    for _ in range(300):
        message = _message(rng)
        assert codec.encode(message) == pipe.encode(python_ctx, message)


@stacks
def test_decodes_what_python_encodes(stack):
    """对端发来的能解开；收、发两个方向各走各的流和计数器，交错着来也不乱"""
    pipe = _pipe(stack)
    peer, codec = _context(pipe, server_side=False), pipe.codec(_context(pipe))
    python_ctx = _context(pipe)
    rng = random.Random(2)
    for _ in range(300):
        frame = pipe.encode(peer, _message(rng))
        assert codec.decode(frame) == pipe.decode(python_ctx, frame)
        if rng.random() < 0.5:
            message = ["rsp", rng.randrange(1000), "名字"]
            assert pipe.decode(peer, codec.encode(message)) == message


def test_matches_client_sdk():
    """和 Python 客户端 SDK 的管道对发：那是照同一份协议写的另一份实现"""
    sdk = pytest.importorskip("hetu_client")  # 测 wheel 时没装它
    server = _pipe(STACKS["默认三层"])
    client = sdk.ClientPipeline(sdk.default_layers())
    hello = server.decode(None, client.hello())
    assert isinstance(hello, list)
    pipe_ctx, reply = server.handshake(hello)
    client.handshake(reply)
    codec = server.codec(pipe_ctx)
    rng = random.Random(3)
    for _ in range(200):
        message = _message(rng)
        assert codec.decode(client.encode(message)) == message
        assert client.decode(codec.encode(message)) == message


def test_large_message():
    """压缩对象把一条消息分几截给出来的时候，也拼得对"""
    pipe = _pipe(STACKS["默认三层"])
    python_ctx, codec = _context(pipe), pipe.codec(_context(pipe))
    for size in (100, 20_000, 300_000, 5, 1_000_000):
        message = ["updt", os.urandom(size), "x" * size]
        assert codec.encode(message) == pipe.encode(python_ctx, message)


def test_disabled_layer_is_skipped():
    pipe = _pipe(STACKS["默认三层"])
    pipe.disable_layer(1)
    codec = pipe.codec([None, None, CryptoLayer.CryptoContext(KEY, True, 0, 0)])
    peer = [None, None, CryptoLayer.CryptoContext(KEY, False, 0, 0)]
    assert pipe.decode(peer, codec.encode(["rsp", "ok"])) == ["rsp", "ok"]
    assert codec.decode(pipe.encode(peer, ["rpc", "x"])) == ["rpc", "x"]


def test_continues_from_the_counters_in_the_context():
    """握手之后、交给内核之前已经发过几条的，计数器接着走"""
    pipe = _pipe(STACKS["jsonb-crypto"])
    ctx, peer = _context(pipe), _context(pipe, server_side=False)
    for i in range(3):
        assert pipe.decode(peer, pipe.encode(ctx, [i])) == [i]
    assert pipe.decode(ctx, pipe.encode(peer, ["a"])) == ["a"]
    codec = pipe.codec(ctx)
    assert pipe.decode(peer, codec.encode(["b"])) == ["b"]
    assert codec.decode(pipe.encode(peer, ["c"])) == ["c"]


# ============ 出错 ============


def _outcome(caplog, f) -> tuple:
    """(异常的类型、内容, 记的日志)"""
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="HeTu.root"):
        try:
            f()
        except Exception as e:  # noqa: BLE001 就是要比抛的是什么
            error = type(e), str(e)
        else:
            error = None
    return error, [(r.levelname, r.getMessage()) for r in caplog.records]


@pytest.mark.parametrize(
    ("label", "spoil"),
    [
        ("改了密文", lambda f: bytes([f[0] ^ 1]) + f[1:]),
        ("改了标签", lambda f: f[:-1] + bytes([f[-1] ^ 1])),
        ("截断", lambda f: f[:-1]),
        ("短得放不下标签", lambda f: f[:7]),
        ("空的", lambda f: b""),
        ("不是加密的数据", lambda f: b"not a hetu message"),
    ],
)
def test_bad_ciphertext(caplog, label, spoil):
    """和 Python 的管道抛一样的异常、记一样的日志。短得放不下标签的，内核不单独判，异常不同"""
    pipe = _pipe(STACKS["默认三层"])
    frame = spoil(pipe.encode(_context(pipe, server_side=False), ["rpc", "x"]))
    codec, ctx = pipe.codec(_context(pipe)), _context(pipe)
    native = _outcome(caplog, lambda: codec.decode(frame))
    python = _outcome(caplog, lambda: pipe.decode(ctx, frame))
    assert native[1] == python[1] != []
    assert native[0] is not None and python[0] is not None
    if len(frame) >= 16:
        assert native[0] == python[0]
        assert native[0][0] is InvalidTag


def test_bad_deflate_stream(caplog):
    pipe = _pipe(STACKS["jsonb-zlib"])
    codec, ctx = pipe.codec(_context(pipe)), _context(pipe)
    native = _outcome(caplog, lambda: codec.decode(b"garbage"))
    assert native == _outcome(caplog, lambda: pipe.decode(ctx, b"garbage"))
    assert native[0][0] is zlib.error and "解压失败" in native[1][0][1]


def test_bad_msgpack(caplog):
    pipe = _pipe(STACKS["jsonb"])
    codec = pipe.codec([None])
    native = _outcome(caplog, lambda: codec.decode(b"\xc1"))
    assert native == _outcome(caplog, lambda: pipe.decode([None], b"\xc1"))
    assert (
        native[0][0] is msgspec.DecodeError and "JSONB反序列化失败" in native[1][0][1]
    )


def test_unserializable_reply(caplog):
    """返回了 msgpack 编不了的东西：抛错、记日志；压缩和加密都还没开始，之后的消息照发"""
    pipe = _pipe(STACKS["默认三层"])
    codec, ctx = pipe.codec(_context(pipe)), _context(pipe)
    message = ["rsp", object()]
    native = _outcome(caplog, lambda: codec.encode(message))
    assert native == _outcome(caplog, lambda: pipe.encode(ctx, message))
    assert native[0][0] is TypeError and "JSONB序列化失败" in native[1][0][1]
    assert codec.encode(["rsp", 1]) == pipe.encode(ctx, ["rsp", 1])


def test_replayed_frame_is_rejected():
    pipe = _pipe(STACKS["jsonb-crypto"])
    codec, peer = pipe.codec(_context(pipe)), _context(pipe, server_side=False)
    frame = pipe.encode(peer, ["rpc"])
    assert codec.decode(frame) == ["rpc"]
    with pytest.raises(InvalidTag):
        codec.decode(frame)


@pytest.mark.parametrize("name", ["默认三层", "zstd", "brotli"])
def test_decoded_size_is_capped(name):
    """上限同 MessagePipeline.max_decoded_size：刚好的能收，多一个字节就拒"""
    pipe = _pipe(STACKS[name])
    pipe.max_decoded_size = limit = 100_000
    codec, peer = pipe.codec(_context(pipe)), _context(pipe, server_side=False)

    def message(size: int) -> list[str]:
        text = "x" * (size - 6)
        assert len(msgspec.msgpack.encode([text])) == size
        return [text]

    for size in (limit, 70_000, limit):
        assert codec.decode(pipe.encode(peer, message(size))) == message(size)
    with pytest.raises(DecodedTooLarge):
        codec.decode(pipe.encode(peer, message(limit + 1)))


def test_decoded_size_is_capped_for_any_layer():
    """自定义的层不知道有上限，在它解完之后查"""

    class Repeat(MessageProcessLayer, alias="test-repeat-native"):
        def is_handshake_required(self):
            return False

        def decode(self, layer_ctx, message):
            return message * 1000

    pipe = _pipe([JSONBinaryLayer, Repeat])
    pipe.max_decoded_size = 500
    with pytest.raises(DecodedTooLarge):
        pipe.codec([None, None]).decode(b"\x90")


def test_layer_that_returns_the_wrong_type():
    """自定义的层返回的不是 bytes：报错，不能照着内存地址去读"""

    class Broken(MessageProcessLayer, alias="test-broken"):
        def is_handshake_required(self):
            return False

        def encode(self, layer_ctx, message):
            return "not bytes"

    pipe = _pipe([JSONBinaryLayer, Broken])
    with pytest.raises(TypeError, match="must return bytes"):
        pipe.codec([None, None]).encode(["rsp"])


@pytest.mark.parametrize(
    "steps",
    [
        [()],
        [("msgpack", 1)],
        [("zlib", 1, 2, 3)],
        [("nope", 1, 2, 3)],
        [("crypto", 1, 2, True, -1, 0, None)],
        [["msgpack", 1, 2, 3, 4]],
        [(1, 2, 3)],
        5,
    ],
)
def test_malformed_steps_are_refused(steps):
    with pytest.raises((TypeError, ValueError, OverflowError)):
        core.Codec(steps)


# ============ 内存 ============


def test_no_leaks():
    """反复编解码、反复出错，对象个数不涨，消息的引用计数不变"""
    pipe = _pipe(STACKS["默认三层"])
    message = ["rsp", {"a": [1, 2.5, "名字"]}]
    logging.disable(logging.CRITICAL)
    try:
        codec, peer = pipe.codec(_context(pipe)), _context(pipe, server_side=False)

        def once():
            codec.encode(message)
            codec.decode(pipe.encode(peer, message))
            with pytest.raises(TypeError):
                codec.encode([object()])
            with pytest.raises(InvalidTag):
                pipe.codec(_context(pipe)).decode(b"\0" * 40)

        for _ in range(50):
            once()
        gc.collect()
        objects, refs = len(gc.get_objects()), sys.getrefcount(message)
        for _ in range(500):
            once()
        gc.collect()
        assert sys.getrefcount(message) == refs
        assert len(gc.get_objects()) - objects < 50
    finally:
        logging.disable(logging.NOTSET)


def test_codec_can_be_collected():
    """层的状态里又引用着 Codec 的，也收得掉"""

    class Holder(_Reversed, alias="test-holder"):
        pass

    pipe = _pipe([JSONBinaryLayer, Holder])
    ctx = _context(pipe)

    class Probe:
        alive = 0

        def __init__(self):
            Probe.alive += 1

        def __del__(self):
            Probe.alive -= 1

    ctx[1]["probe"] = Probe()
    codec = pipe.codec(ctx)
    codec.encode(["x"])
    del codec, ctx
    gc.collect()
    assert Probe.alive == 0
