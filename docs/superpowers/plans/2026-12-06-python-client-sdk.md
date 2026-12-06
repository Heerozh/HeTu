# HeTu Python 客户端 SDK（`ClientSDK/python`）Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在 `HeTu/ClientSDK/python/` 新建独立包 `hetudb-client`（导入名 `hetu_client`）：客户端一侧的 jsonb / zlib / crypto
层，加上语义对齐 C# `HeTuClientBase` 的连接层（调用、等推送的调用、三种订阅、关闭码、压测钩子）；接进 HeTu 的 uv
workspace、测试和 CI，换掉 HeTu 与游戏仓库里的手写客户端。

**Architecture:** 包只依赖 aiohttp / msgspec / cryptography，不 import hetu。`pipeline.py` 是客户端一侧的层（握手前原样
放行，握手后流式压缩 + 加密）；`client.py` 的 `HeTuClient` 一条连接一个读任务，发送在一把锁里，回复按顺序对应、超时
不撤位置；`subscription.py` 是共享核心 + 句柄，有 sub 在途时不发 unsub。服务端代码不改，互通由 HeTu `tests/` 里的交叉
测试和端到端测试保证。

**Tech Stack:** Python 3.14、asyncio、aiohttp 3.14（WebSocket 客户端）、msgspec（msgpack）、cryptography（X25519 /
ChaCha20-Poly1305）；测试用 pytest + pytest-asyncio 和 HeTu 的 `ServerHarness`。

**配套 spec:** `docs/superpowers/specs/2026-12-06-python-client-sdk-design.md`

## 环境与前置

- 仓库 `HeTu`，分支 `feat/python-client-sdk`（spec 已经提交在上面）。命令都在 HeTu 根目录跑，除非注明。
- `uv sync` 装好 dev 组。端到端测试的 Redis 后端要 Docker；只跑 SQLite 用 `HETU_TEST_BACKENDS=sqlite`。
- **代码都跑过一遍。** 2026-12-06 在 HeTu 的一个分离 worktree 里照本计划做了 Task 1–5、7–9，文件放在真实位置、
  用计划里的命令跑：
  - 客户端单元测试 50 条、交叉测试 9 条、端到端 8 条 × Redis / SQLite，全过；HeTu 全套（`uv run pytest -n 8 tests/`，含 harness 的迁移）4130 passed、6 skipped，约 4 分钟；
  - harness 换成 `hetu_client` 前后，用到它的 7 个测试文件都是 158 条全过；
  - 4 个 benchmark 迁移后 ruff、basedpyright 无报错，`sub_budget_ws.py` 在专用 Redis 上冒烟通过；Task 8 的 benchmark
    跑过（数在 Task 8）；
  - CI 的改动验了 YAML 能解析，并在新 venv 里用 pip 照 CI 的顺序装过一遍；
  - Task 11 的 `bots.py` 只做了 ruff、basedpyright 和导入检查，**没在真实栈上跑过**；
  - 新文件都过了 ruff（HeTu 的配置）和 basedpyright。

  照抄即可。执行时仍然先放测试、看到红，再放实现（每个 Task 写了红的时候报什么）。
- 全仓库的 ruff / basedpyright 原本就有报错（2026-12-06：basedpyright 336 条，ruff 65 条可修、14 个文件没格式化），
  所以检查只针对本计划动过的文件，别对整个仓库跑 `ruff format .`。
- 在真实布局里 ruff 把 `hetu_client` 算第三方，它和 pytest、aiohttp 排在同一组 import 里。本计划的代码已经是这样排的。
- 每个 Task 末尾提交一次，提交信息沿用仓库的格式（`feat(client-sdk): …`），结尾带 `Co-Authored-By` 行。
- Task 11 在游戏仓库 `ssw_re_server` 里做，单独提交。

## File Structure

| 文件 | 职责 |
|---|---|
| `ClientSDK/python/pyproject.toml` | 包元数据（`hetudb-client` 0.1.0）、依赖、pytest 配置 |
| `ClientSDK/python/README.md` | 安装、最小例子、和服务端配置怎么对上 |
| `ClientSDK/python/CLAUDE.md` | 协议同步的规矩、测试怎么跑 |
| `ClientSDK/python/src/hetu_client/__init__.py` | 公开 API |
| `ClientSDK/python/src/hetu_client/errors.py` | 异常、`CloseCode`、`is_terminal` |
| `ClientSDK/python/src/hetu_client/observer.py` | 压测钩子 `Observer` |
| `ClientSDK/python/src/hetu_client/pipeline.py` | 客户端一侧的层、`ClientPipeline`、`default_layers`、`layers_from_config` |
| `ClientSDK/python/src/hetu_client/subscription.py` | 本地校验、查询键、核心与句柄、订阅表（退订时机） |
| `ClientSDK/python/src/hetu_client/client.py` | `Transport`、`AiohttpTransport`、`HeTuClient`、`connect` |
| `ClientSDK/python/tests/fakes.py` | 假传输（测试扮演服务端）、记录事件的 Observer |
| `ClientSDK/python/tests/test_pipeline.py` | 层的单元测试，含"不 import hetu"的守门 |
| `ClientSDK/python/tests/test_calls.py` | 调用 |
| `ClientSDK/python/tests/test_subscriptions.py` | 订阅 |
| `ClientSDK/python/tests/test_connect.py` | `connect()`：HTTP 拒绝、握手中途断开、超时、共用 session 名额满了 |
| `tests/fixtures/server_harness.py` | **修改**：加 `client(path, routine)`；`_ClientSession` 的握手换成 `hetu_client` |
| `tests/test_client_sdk_pipeline.py` | 客户端的层对服务端的层 |
| `tests/test_client_sdk_ws.py` | 端到端（Redis / SQLite） |
| `pyproject.toml`（HeTu 根） | **修改**：workspace 成员、dev 组、uv sources |
| `benchmark/pyproject.toml` | **修改**：依赖 `hetudb-client` |
| `benchmark/ya_hetu_rpc.py`、`connect_storm.py`、`sub_budget_ws.py`、`sub_scenarios_ws.py` | **修改**：握手和编解码换成 `ClientPipeline` |
| `benchmark/client_sdk_app.py`、`benchmark/client_sdk_cost.py`、`benchmark/client_sdk_cost_result.md` | 客户端开销的 benchmark |
| `.github/workflows/ci.yml` | **修改**：先装客户端包（两个 job），跑它的测试 |
| `docs/zh/python-client.md`、`docs/en/python-client.md` | 文档页；`unity-client.md`、`advanced.md` 的 prev / next 跟着改 |
| `hetu/llms.txt`、`hetu/skills/hetu-python-client/SKILL.md`、`AGENTS.md` | 索引、skill、仓库规矩 |

---

### Task 1: 包骨架，接进 HeTu 的 uv workspace

**Files:**
- Create: `ClientSDK/python/pyproject.toml`
- Create: `ClientSDK/python/README.md`（占位，Task 10 写全）
- Create: `ClientSDK/python/src/hetu_client/__init__.py`（临时，Task 2 换掉）
- Modify: `pyproject.toml`（HeTu 根）

- [x] **Step 1: 写 `ClientSDK/python/pyproject.toml`**

```toml
[build-system]
requires = ["setuptools>=80"]
build-backend = "setuptools.build_meta"

[project]
name = "hetudb-client"
version = "0.1.0"
description = "河图（HeTu）的 Python 客户端：asyncio + aiohttp，一个进程开多条连接"
readme = "README.md"
requires-python = ">=3.14"
license = "Apache-2.0"
authors = [{ name = "Zhang Jianhao", email = "heeroz@gmail.com" }]
# 版本下限同 hetudb：客户端的依赖是服务端依赖的子集
dependencies = [
    "aiohttp~=3.14",
    "cryptography>=45.0.1",
    "msgspec>=0.20.0",
]

[tool.setuptools.packages.find]
where = ["src"]

[tool.pytest.ini_options]
testpaths = ["tests"]
asyncio_mode = "auto"
asyncio_default_fixture_loop_scope = "function"
asyncio_default_test_loop_scope = "function"
```

- [x] **Step 2: 写占位的 `ClientSDK/python/README.md`**（`readme` 指着它，没有它装不上）

```markdown
# hetudb-client

河图（HeTu）的 Python 客户端。
```

- [x] **Step 3: 写临时的 `ClientSDK/python/src/hetu_client/__init__.py`**

```python
"""
河图（HeTu）的 Python 客户端：asyncio + aiohttp，一个进程开多条连接。

HeTu Python client (asyncio + aiohttp). See README.md.
"""
```

- [x] **Step 4: 改 HeTu 根 `pyproject.toml`**

`[tool.uv.workspace]` 加成员：

```toml
[tool.uv.workspace]
members = ["benchmark", "ClientSDK/python"]
```

`[dependency-groups]` 的 `dev` 里按字母序加一行（放在 `"griffe>=1.0",` 之后）：

```toml
    # Python 客户端 SDK（ClientSDK/python）：交叉测试、端到端测试与 benchmark 用，hetudb 本身不依赖它
    "hetudb-client",
```

`[tool.uv.sources]` 在 `autolang = …` 之后加一行：

```toml
hetudb-client = { workspace = true }
```

- [x] **Step 5: 装上并确认能导入**

Run: `uv lock && uv sync && uv run python -c "import hetu_client; print(hetu_client.__file__)"`
Expected: `uv lock` 打出 `Added hetudb-client v0.1.0`，最后打印 `…/ClientSDK/python/src/hetu_client/__init__.py`

- [x] **Step 6: 提交**

```bash
git add ClientSDK/python pyproject.toml uv.lock
git commit -m "build(client-sdk): ClientSDK/python 包骨架（hetudb-client），接进 uv workspace 与 dev 组"
```

---

### Task 2: 客户端一侧的层（`errors.py`、`pipeline.py`）

**Files:**
- Create: `ClientSDK/python/tests/test_pipeline.py`
- Create: `ClientSDK/python/src/hetu_client/errors.py`
- Create: `ClientSDK/python/src/hetu_client/pipeline.py`
- Modify: `ClientSDK/python/src/hetu_client/__init__.py`（这一步的版本只导出 errors 与 pipeline）

- [x] **Step 1: 写测试 `ClientSDK/python/tests/test_pipeline.py`**

```python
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
```

- [x] **Step 2: 跑，确认失败**

Run: `uv run pytest -c ClientSDK/python/pyproject.toml ClientSDK/python/tests -q`
Expected: 收集时报错 `ImportError: cannot import name 'ClientPipeline' from 'hetu_client'`

- [x] **Step 3: 写 `ClientSDK/python/src/hetu_client/errors.py`**

```python
"""
异常与 WebSocket close 码。

Exceptions and WebSocket close codes.
"""

from __future__ import annotations

from typing import Any


class CloseCode:
    """
    WebSocket close 码，同 C# SDK 的 ``HeTuCloseCode``（服务端见 ``hetu/endpoint/connection.py``）。

    WebSocket close codes, same as ``HeTuCloseCode`` of the C# SDK.
    """

    NORMAL = 1000
    GOING_AWAY = 1001  # 服务端关服排空
    ABNORMAL = 1006  # 没收到 close 帧就断了
    INTERNAL_ERROR = 1011  # 服务端出错，可以退避重连
    KICKED = 4001  # 被顶号，不要自动重连
    REJECTED = 4002  # 请求被拒（客户端越界），不要自动重连


def is_terminal(code: int | None) -> bool:
    """
    是不是终态的 close 码：4000–4999 都由河图定义为终态，不应自动重连。

    Whether the close code is terminal (4000–4999): do not reconnect automatically.
    """
    return code is not None and 4000 <= code <= 4999


class HeTuError(Exception):
    """本包所有异常的基类。Base class of all exceptions in this package."""


class HandshakeError(HeTuError):
    """
    握手失败：服务端拒绝（层不一致、auth_key 不一致）、回复格式不对，或者握手完成前连接就断了。

    The handshake failed: rejected by the server, malformed reply, or closed early.
    """

    def __init__(self, message: str, close_code: int | None = None):
        super().__init__(message)
        self.close_code = close_code


class ConnectRefused(HandshakeError):
    """
    升级 WebSocket 之前被 HTTP 拒绝，比如 429：同一 IP 的匿名连接数或短连接额度用完。

    The HTTP upgrade was refused (e.g. 429: too many anonymous / short connections).
    """

    def __init__(self, status: int, retry_after: float | None = None):
        super().__init__(f"server refused the WebSocket upgrade: HTTP {status}")
        self.status = status
        self.retry_after = retry_after


class ConnectionClosed(HeTuError):
    """
    连接已断开。``code`` 是 close 码（没收到 close 帧时是 1006）。

    The connection is closed. ``code`` is the close code (1006 without a close frame).
    """

    def __init__(self, code: int | None, reason: str = ""):
        super().__init__(f"connection closed: {code} {reason}".rstrip())
        self.code = code
        self.reason = reason

    @property
    def terminal(self) -> bool:
        return is_terminal(self.code)

    @property
    def kicked(self) -> bool:
        return self.code == CloseCode.KICKED

    @property
    def rejected(self) -> bool:
        return self.code == CloseCode.REJECTED


class CallRejected(HeTuError):
    """
    调用被服务端软拒绝（rej 帧，比如限频 ``RATE_LIMITED``、守卫的 ``ClientReject``），连接保持。

    The call was rejected by a server guard (rej frame); the connection stays open.
    """

    def __init__(self, system: str, code: str):
        super().__init__(f"{system} rejected by server: {code}")
        self.system = system
        self.code = code


class CallFailed(HeTuError):
    """
    System 在服务端执行失败（err 帧）。只在服务端 DEBUG 模式下出现；release 模式服务端直接断开。

    The System failed on the server (err frame, DEBUG servers only).
    """

    def __init__(self, system: str, reason: str | None):
        super().__init__(f"{system} failed on server: {reason}")
        self.system = system
        self.reason = reason


class SubscribeFailed(HeTuError):
    """
    订阅被服务端判为非法（DEBUG 模式下的 ``["sub", "fail", ...]``；release 模式服务端直接断开）。

    The subscription was rejected as illegal (DEBUG servers only).
    """

    def __init__(self, component: str, info: Any):
        super().__init__(f"subscribe {component} failed on server: {info}")
        self.component = component
        self.info = info
```

- [x] **Step 4: 写 `ClientSDK/python/src/hetu_client/pipeline.py`**

```python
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
```

- [x] **Step 5: 这一步的 `__init__.py`（Task 4 换成完整版）**

```python
"""
河图（HeTu）的 Python 客户端：asyncio + aiohttp，一个进程开多条连接。

HeTu Python client (asyncio + aiohttp). See README.md.
"""

from .errors import (
    CallFailed,
    CallRejected,
    CloseCode,
    ConnectionClosed,
    ConnectRefused,
    HandshakeError,
    HeTuError,
    SubscribeFailed,
    is_terminal,
)
from .pipeline import (
    ClientLayer,
    ClientPipeline,
    CryptoLayer,
    JsonbLayer,
    ZlibLayer,
    default_layers,
    layers_from_config,
)

__all__ = [
    "CallFailed",
    "CallRejected",
    "ClientLayer",
    "ClientPipeline",
    "CloseCode",
    "ConnectRefused",
    "ConnectionClosed",
    "CryptoLayer",
    "HandshakeError",
    "HeTuError",
    "JsonbLayer",
    "SubscribeFailed",
    "ZlibLayer",
    "default_layers",
    "is_terminal",
    "layers_from_config",
]
```

- [x] **Step 6: 跑，确认通过**

Run: `uv run pytest -c ClientSDK/python/pyproject.toml ClientSDK/python/tests -q`
Expected: `10 passed`

- [x] **Step 7: 检查**

Run: `uv run ruff format ClientSDK/python && uv run ruff check ClientSDK/python && uv run basedpyright ClientSDK/python`
Expected: 无报错

- [x] **Step 8: 提交**

```bash
git add ClientSDK/python
git commit -m "feat(client-sdk): 客户端一侧的 jsonb / zlib / crypto 层与 ClientPipeline，签名 hello 布局同 C#"
```

---

### Task 3: 交叉测试：客户端的层对服务端的层

**Files:**
- Create: `tests/test_client_sdk_pipeline.py`

- [x] **Step 1: 写 `tests/test_client_sdk_pipeline.py`**

```python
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
```

- [x] **Step 2: 跑**

Run: `uv run pytest tests/test_client_sdk_pipeline.py -q`
Expected: `9 passed`。这是两份实现对跑，Task 2 写对了就直接过；不过说明客户端的层和服务端不一致，以服务端为准改
客户端。

- [x] **Step 3: 提交**

```bash
git add tests/test_client_sdk_pipeline.py
git commit -m "test(client-sdk): 客户端的层对服务端的层——三种 auth_key 组合握手、两个方向各 200 帧"
```

---

### Task 4: 连接层（`observer.py`、`subscription.py`、`client.py`）

**Files:**
- Create: `ClientSDK/python/tests/fakes.py`
- Create: `ClientSDK/python/tests/test_calls.py`
- Create: `ClientSDK/python/tests/test_subscriptions.py`
- Create: `ClientSDK/python/tests/test_connect.py`
- Create: `ClientSDK/python/src/hetu_client/observer.py`
- Create: `ClientSDK/python/src/hetu_client/subscription.py`
- Create: `ClientSDK/python/src/hetu_client/client.py`
- Modify: `ClientSDK/python/src/hetu_client/__init__.py`（完整版）

连接层和订阅放在一个 Task 里：读循环收到 `sub` 回复时就要在订阅表里登记（之后的推送紧跟着就可能到），两边分不开。

- [x] **Step 1: 写假传输 `ClientSDK/python/tests/fakes.py`**

```python
"""
单元测试用的假传输：只有 jsonb 一层的管线（没有握手层），测试代码扮演服务端，按脚本发帧。

Fake transport for unit tests: the test plays the server.
"""

from __future__ import annotations

import asyncio
from typing import Any

import msgspec
from hetu_client import ClientPipeline, HeTuClient, JsonbLayer, Observer


class FakeTransport:
    def __init__(self) -> None:
        self.sent: list[bytes] = []
        self._incoming: asyncio.Queue[bytes | str | None] = asyncio.Queue()
        self.close_code: int | None = None
        self.close_reason = ""
        self.closed_by_client: int | None = None
        self.sent_event = asyncio.Event()

    # Transport 协议
    async def send(self, data: bytes) -> None:
        if self.close_code is not None:
            raise ConnectionResetError("closed")
        self.sent.append(data)
        self.sent_event.set()

    async def receive(self) -> bytes | str | None:
        return await self._incoming.get()

    async def close(self, code: int = 1000) -> None:
        if self.close_code is None:
            self.close_code = code
            self.closed_by_client = code
            self._incoming.put_nowait(None)

    # 测试扮演服务端
    def push(self, message: list) -> None:
        self._incoming.put_nowait(msgspec.msgpack.encode(message))

    def push_text(self, text: str) -> None:
        self._incoming.put_nowait(text)

    def server_close(self, code: int, reason: str = "") -> None:
        self.close_code = code
        self.close_reason = reason
        self._incoming.put_nowait(None)

    def messages(self) -> list[Any]:
        return [msgspec.msgpack.decode(f) for f in self.sent]

    async def wait_sent(self, count: int) -> list[Any]:
        """等客户端一共发出 count 条，返回全部（已解码）"""
        while len(self.sent) < count:
            self.sent_event.clear()
            await asyncio.wait_for(self.sent_event.wait(), 5)
        return self.messages()


class RecordingObserver(Observer):
    def __init__(self) -> None:
        self.events: list[tuple] = []

    def on_sent(self, kind, target, nbytes):
        self.events.append(("sent", kind, target))

    def on_replied(self, kind, target, outcome, seconds, nbytes):
        self.events.append(("replied", kind, target, outcome))

    def on_synced(self, target, seconds):
        self.events.append(("synced", target))

    def on_pushed(self, component, sub_id, rows, nbytes):
        self.events.append(("pushed", component, sub_id, rows))

    def on_closed(self, code):
        self.events.append(("closed", code))


def make_client(observer: Observer | None = None) -> tuple[HeTuClient, FakeTransport]:
    transport = FakeTransport()
    client = HeTuClient.from_transport(
        transport, ClientPipeline([JsonbLayer()]), observer=observer
    )
    return client, transport


async def settle() -> None:
    """让读循环处理完已经排进来的帧"""
    for _ in range(5):
        await asyncio.sleep(0)
```

- [x] **Step 2: 写调用的测试 `ClientSDK/python/tests/test_calls.py`**

```python
"""调用：回复按顺序对应、rej / err、等推送的调用、超时不撤位置、断开收尾。"""

import asyncio

import hetu_client
import pytest
from fakes import RecordingObserver, make_client, settle
from hetu_client import CallFailed, CallRejected, ConnectionClosed


async def test_replies_match_requests_in_order():
    obs = RecordingObserver()
    client, t = make_client(obs)
    a = asyncio.create_task(client.call_system("a", 1))
    b = asyncio.create_task(client.call_system("b", 2))
    c = asyncio.create_task(client.call_system("c", 3))
    assert await t.wait_sent(3) == [["rpc", "a", 1], ["rpc", "b", 2], ["rpc", "c", 3]]
    t.push(["rsp", {"v": "A"}])
    t.push(["rej", "b", "RATE_LIMITED"])
    t.push(["err", "c", "boom"])
    assert await a == {"v": "A"}
    with pytest.raises(CallRejected) as rej:
        await b
    assert (rej.value.system, rej.value.code) == ("b", "RATE_LIMITED")
    with pytest.raises(CallFailed) as err:
        await c
    assert err.value.reason == "boom"
    assert ("replied", "rpc", "b", "rejected") in obs.events
    assert ("replied", "rpc", "c", "failed") in obs.events


async def test_timeout_keeps_the_slot_and_drops_the_late_reply():
    obs = RecordingObserver()
    client, t = make_client(obs)
    with pytest.raises(TimeoutError):
        await client.call_system("slow", timeout=0.05)
    b = asyncio.create_task(client.call_system("b"))
    await t.wait_sent(2)
    t.push(["rsp", "for slow"])
    t.push(["rsp", "for b"])
    assert await b == "for b"
    assert ("replied", "rpc", "slow", "late") in obs.events


async def test_unencodable_args_raise_without_taking_a_slot():
    client, t = make_client()
    with pytest.raises(TypeError):
        await client.call_system(
            "x", object()
        )  # msgspec 编码不了任意对象（numpy 标量也不行）
    b = asyncio.create_task(client.call_system("b"))
    await t.wait_sent(1)
    t.push(["rsp", "ok"])
    assert await b == "ok"


async def test_await_push_waits_for_both_rsp_and_sync_in_any_order():
    obs = RecordingObserver()
    client, t = make_client(obs)
    first = asyncio.create_task(client.call_system_await_push("build", 7))
    second = asyncio.create_task(client.call_system_await_push("build", 8))
    msgs = await t.wait_sent(2)
    assert msgs == [["rpcs", 1, "build", 7], ["rpcs", 2, "build", 8]]
    # 第一个：rsp 先到，sync 后到
    t.push(["rsp", "r1"])
    await settle()
    assert not first.done()
    t.push(["sync", 1])
    assert await first == "r1"
    # 第二个：sync 先到
    t.push(["sync", 2])
    await settle()
    assert not second.done()
    t.push(["rsp", "r2"])
    assert await second == "r2"
    assert ("synced", "build") in obs.events


async def test_await_push_rejected_fails_at_once():
    client, t = make_client()
    task = asyncio.create_task(client.call_system_await_push("guarded", -1))
    await t.wait_sent(1)
    t.push(["rej", "guarded", "NEGATIVE"])
    with pytest.raises(CallRejected):
        await task


async def test_close_completes_answered_push_calls_and_fails_the_rest():
    client, t = make_client()
    answered = asyncio.create_task(client.call_system_await_push("a"))
    pending = asyncio.create_task(client.call_system_await_push("b"))
    plain = asyncio.create_task(client.call_system("c"))
    await t.wait_sent(3)
    t.push(["rsp", "ra"])  # a 收到了回复，还没等到 sync
    await settle()
    t.server_close(1011, "internal error")
    assert await answered == "ra"
    with pytest.raises(ConnectionClosed) as e1:
        await pending
    with pytest.raises(ConnectionClosed) as e2:
        await plain
    assert e1.value.code == e2.value.code == 1011
    assert await client.wait_closed() == 1011
    assert client.closed and client.close_reason == "internal error"


async def test_calls_after_close_raise_connection_closed():
    client, t = make_client()
    t.server_close(4001, "kicked")
    await client.wait_closed()
    with pytest.raises(ConnectionClosed) as e:
        await client.call_system("x")
    assert e.value.kicked and e.value.terminal


async def test_text_frames_are_ignored():
    client, t = make_client()
    task = asyncio.create_task(client.call_system("x"))
    await t.wait_sent(1)
    t.push_text("👋 Welcome to HeTu Database!")
    t.push(["rsp", "ok"])
    assert await task == "ok"


async def test_reply_without_request_closes_the_connection():
    client, t = make_client()
    t.push(["rsp", "nobody asked"])
    assert await client.wait_closed() == hetu_client.CloseCode.ABNORMAL
    assert "reply without a request" in client.close_reason


async def test_send_raw_returns_the_raw_reply():
    client, t = make_client()
    task = asyncio.create_task(
        client.send_raw(["sub", "Connection", "get", "id", 0], expect_reply=True)
    )
    await t.wait_sent(1)
    t.push(["sub", None, None])
    assert await task == ["sub", None, None]


async def test_counters_and_close_hook():
    obs = RecordingObserver()
    client, t = make_client(obs)
    task = asyncio.create_task(client.call_system("x"))
    await t.wait_sent(1)
    t.push(["rsp", "ok"])
    await task
    await client.close()
    assert client.frames_sent == 1 and client.frames_received == 1
    assert client.bytes_sent > 0 and client.bytes_received > 0
    assert obs.events[-1] == ("closed", 1000)
    assert t.closed_by_client == 1000
```

- [x] **Step 3: 写订阅的测试 `ClientSDK/python/tests/test_subscriptions.py`**

```python
"""订阅：本地数据与事件、共享核心与计数、退订的时机、迟到的回复、本地校验。"""

import asyncio

import pytest
from fakes import RecordingObserver, make_client, settle
from hetu_client import ConnectionClosed, SubscribeFailed

ROW_SUB = "Item.id[5:None:1][:1]"
RANGE_SUB = "Item.owner[1:1:1][:10]"


def row(id_, **kw):
    return {"id": id_, **kw}


async def watch_row(client, t, sent_before, reply, *args):
    task = asyncio.create_task(client.watch_row(*args))
    await t.wait_sent(sent_before + 1)
    t.push(reply)
    return await task


async def test_row_subscription_data_and_events():
    obs = RecordingObserver()
    client, t = make_client(obs)
    sub = await watch_row(
        client, t, 0, ["sub", ROW_SUB, row(5, v=1)], "Item", "owner", 1
    )
    assert t.messages()[0] == ["sub", "Item", "get", "owner", 1]
    assert (sub.sub_id, sub.row_id, sub.data) == (ROW_SUB, 5, row(5, v=1))
    seen = []
    sub.on_update(lambda h: seen.append(("update", h.data["v"])))
    sub.on_delete(lambda h: seen.append(("delete", h.data["v"])))
    t.push(["updt", ROW_SUB, {5: row(5, v=2)}])
    t.push(["updt", ROW_SUB, {5: None}])
    await settle()
    assert seen == [("update", 2), ("delete", 2)]  # 删除回调里还能读到删除前的值
    assert sub.data is None
    assert ("pushed", "Item", ROW_SUB, 1) in obs.events


async def test_watch_row_without_match_returns_none():
    client, t = make_client()
    assert (
        await watch_row(client, t, 0, ["sub", None, None], "Item", "owner", 9) is None
    )


async def test_range_subscription_rows_and_events():
    client, t = make_client()
    task = asyncio.create_task(client.watch_range("Item", "owner", 1, 1, 10))
    assert (await t.wait_sent(1))[0] == [
        "sub", "Item", "range", "owner", 1, 1, 10, False, True,
    ]  # fmt: skip
    t.push(["sub", RANGE_SUB, [row(1, v=1), row(2, v=2)]])
    sub = await task
    assert sub is not None
    assert set(sub.rows) == {1, 2}
    seen = []
    sub.on_insert(lambda h, rid, r: seen.append(("insert", rid)))
    sub.on_update(lambda h, rid, r: seen.append(("update", rid)))
    sub.on_delete(lambda h, rid: seen.append(("delete", rid, rid in h.rows)))
    t.push(["updt", RANGE_SUB, {3: row(3), 1: row(1, v=9), 2: None, 99: None}])
    await settle()
    assert seen == [("insert", 3), ("update", 1), ("delete", 2, True)]
    assert set(sub.rows) == {1, 3}


async def test_range_without_force_and_empty_returns_none():
    client, t = make_client()
    task = asyncio.create_task(
        client.watch_range("Item", "owner", 1, 1, 10, force=False)
    )
    await t.wait_sent(1)
    t.push(["sub", None, []])
    assert await task is None


async def test_same_query_shares_one_core_and_unsubscribes_with_the_last_handle():
    client, t = make_client()
    a = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5)], "Item", "id", 5)
    b = await client.watch_row("Item", "id", 5)  # 不再发 sub
    assert b is not None
    assert len(t.sent) == 1 and a is not b and b.data is a.data
    a.dispose()
    await settle()
    assert len(t.sent) == 1  # 还有 b
    t.push(["updt", ROW_SUB, {5: row(5, v=3)}])
    await settle()
    assert b.data == row(5, v=3)
    b.dispose()
    assert (await t.wait_sent(2))[1] == ["unsub", ROW_SUB]


async def test_watch_by_other_index_merges_into_the_existing_core_by_reply_sub_id():
    client, t = make_client()
    by_id = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5)], "Item", "id", 5)
    by_owner = await watch_row(
        client, t, 1, ["sub", ROW_SUB, row(5)], "Item", "owner", 1
    )
    assert by_owner.sub_id == by_id.sub_id
    by_id.dispose()
    await settle()
    assert len(t.sent) == 2  # 同一个服务端订阅还有句柄
    # 之后再按 owner 订：别名直接命中，不再发 sub
    again = await client.watch_row("Item", "owner", 1)
    assert again is not None
    assert len(t.sent) == 2
    by_owner.dispose()
    again.dispose()
    assert (await t.wait_sent(3))[2] == ["unsub", ROW_SUB]


async def test_unsub_waits_while_a_sub_is_in_flight():
    client, t = make_client()
    a = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5)], "Item", "id", 5)
    pending = asyncio.create_task(client.watch_range("Item", "owner", 1, 1, 10))
    await t.wait_sent(2)
    a.dispose()
    await settle()
    assert len(t.sent) == 2  # 有 sub 在途：退订挂起
    t.push(["sub", RANGE_SUB, []])
    await pending
    assert (await t.wait_sent(3))[2] == ["unsub", ROW_SUB]


async def test_parked_unsub_is_dropped_when_the_sub_id_is_registered_again():
    client, t = make_client()
    a = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5)], "Item", "id", 5)
    pending = asyncio.create_task(client.watch_row("Item", "owner", 1))
    await t.wait_sent(2)
    a.dispose()  # 在途的 sub 会落到同一行上
    await settle()
    t.push(["sub", ROW_SUB, row(5)])
    b = await pending
    assert b is not None
    await settle()
    assert len(t.sent) == 2  # 退订作废
    t.push(["updt", ROW_SUB, {5: row(5, v=7)}])
    await settle()
    assert b.data == row(5, v=7)


async def test_late_sub_reply_is_unsubscribed():
    obs = RecordingObserver()
    client, t = make_client(obs)
    with pytest.raises(TimeoutError):
        await client.watch_row("Item", "id", 5, timeout=0.05)
    t.push(["sub", ROW_SUB, row(5)])
    assert (await t.wait_sent(2))[1] == ["unsub", ROW_SUB]
    assert ("replied", "sub", "Item", "late") in obs.events


async def test_wait_for_returns_when_predicate_holds():
    client, t = make_client()
    sub = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5, v=1)], "Item", "id", 5)
    waiting = asyncio.create_task(sub.wait_for(lambda r: r is not None and r["v"] >= 3))
    t.push(["updt", ROW_SUB, {5: row(5, v=2)}])
    await settle()
    assert not waiting.done()
    t.push(["updt", ROW_SUB, {5: row(5, v=3)}])
    await asyncio.wait_for(waiting, 1)
    with pytest.raises(TimeoutError):
        await sub.wait_for(lambda r: False, timeout=0.05)


async def test_wait_for_raises_when_connection_closes():
    client, t = make_client()
    sub = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5)], "Item", "id", 5)
    waiting = asyncio.create_task(sub.wait_for(lambda r: False))
    await settle()
    t.server_close(1001)
    with pytest.raises(ConnectionClosed):
        await asyncio.wait_for(waiting, 1)
    assert sub.closed and sub.data == row(5)  # 留着最后的数据


async def test_callback_errors_do_not_affect_other_handles():
    client, t = make_client()
    a = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5)], "Item", "id", 5)
    b = await client.watch_row("Item", "id", 5)
    assert b is not None
    seen = []
    a.on_update(lambda h: 1 / 0)
    b.on_update(lambda h: seen.append(h.data["v"] if h.data else None))
    t.push(["updt", ROW_SUB, {5: row(5, v=1)}])
    t.push(["updt", ROW_SUB, {5: row(5, v=2)}])
    await settle()
    assert seen == [1, 2]


@pytest.mark.parametrize("limit", [0, -1, True, 1.5, "10"])
async def test_bad_limit_raises_before_sending(limit):
    client, t = make_client()
    with pytest.raises((TypeError, ValueError)):
        await client.watch_range("Item", "owner", 1, 1, limit)
    assert t.sent == []


@pytest.mark.parametrize(
    "group", [{1: "a"}, {"k": 1.5}, {"k": [1]}, {"k": None}, {"k": float("nan")}]
)
async def test_bad_group_raises_before_sending(group):
    client, t = make_client()
    with pytest.raises((TypeError, ValueError)):
        await client.watch_range("Item", "score", 0, 9, 10, group=group)
    assert t.sent == []


async def test_group_is_copied_and_sent_last():
    client, t = make_client()
    group = {"zone": 2, "kind": "a"}
    task = asyncio.create_task(
        client.watch_range("Item", "score", 0, 9, 10, group=group)
    )
    msg = (await t.wait_sent(1))[0]
    group["zone"] = 3
    assert msg[-1] == {"kind": "a", "zone": 2}
    t.push(["sub", "Item.score[0:9:1][:10]{kind='a',zone=2}", []])
    assert await task is not None


async def test_debug_sub_fail_raises():
    client, t = make_client()
    task = asyncio.create_task(client.watch_table("Item"))
    await t.wait_sent(1)
    t.push(
        ["sub", "fail", [{"id": 0, "info": "DEBUG MODE: server rejected the request."}]]
    )
    with pytest.raises(SubscribeFailed):
        await task


async def test_close_drops_parked_unsubs_and_keeps_data():
    client, t = make_client()
    a = await watch_row(client, t, 0, ["sub", ROW_SUB, row(5)], "Item", "id", 5)
    asyncio.create_task(client.watch_range("Item", "owner", 1, 1, 10))
    await t.wait_sent(2)
    a.dispose()
    t.server_close(1006)
    await client.wait_closed()
    await settle()
    assert len(t.sent) == 2
```

- [x] **Step 4: 写 `connect()` 的测试 `ClientSDK/python/tests/test_connect.py`**

对端是本地的 aiohttp 服务器，只做 WebSocket 升级。最后一条钉的是 aiohttp 的一个坑：共用的 `ClientSession` 缺省最多
100 条连接，WebSocket 也占名额，满了之后 `ws_connect` 只是干等（2026-12-06 在 aiohttp 3.14.5 上实测第 101 条卡住）。
`connect` 超时时要在消息里点明，不然压测时看着像服务端的问题。

```python
"""
connect() 本身：HTTP 拒绝、握手中途断开、超时。对端是本地的 aiohttp 服务器（只做 WebSocket 升级，不是 HeTu），
真服务器上的握手由 HeTu 的端到端测试覆盖。
"""

import socket
from collections.abc import AsyncIterator, Awaitable, Callable

import aiohttp
import hetu_client
import pytest
from aiohttp import web

Handler = Callable[[web.Request], Awaitable[web.StreamResponse]]


@pytest.fixture
async def serve() -> AsyncIterator[Callable[[Handler], Awaitable[str]]]:
    """serve(handler) 起一个本地服务器，返回 ws://127.0.0.1:<端口>/hetu/test"""
    runners: list[web.AppRunner] = []

    async def start(handler: Handler) -> str:
        app = web.Application()
        app.router.add_get("/hetu/test", handler)
        runner = web.AppRunner(app)
        await runner.setup()
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        await web.SockSite(runner, sock).start()
        runners.append(runner)
        return f"ws://127.0.0.1:{sock.getsockname()[1]}/hetu/test"

    yield start
    for runner in runners:
        await runner.cleanup()


async def _accept(request: web.Request) -> web.WebSocketResponse:
    """接受升级，收到什么都不回"""
    ws = web.WebSocketResponse()
    await ws.prepare(request)
    async for _ in ws:
        pass
    return ws


async def test_refused_upgrade_reports_status_and_retry_after(serve):
    async def refuse(request: web.Request) -> web.Response:
        return web.Response(status=429, headers={"Retry-After": "7"})

    url = await serve(refuse)
    with pytest.raises(hetu_client.ConnectRefused) as refused:
        await hetu_client.connect(url)
    assert refused.value.status == 429
    assert refused.value.retry_after == 7.0


async def test_server_closing_during_handshake_is_a_handshake_error(serve):
    async def reject(request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive()  # hello
        await ws.close(code=4002)
        return ws

    url = await serve(reject)
    with pytest.raises(hetu_client.HandshakeError) as failed:
        await hetu_client.connect(url)
    assert failed.value.close_code == 4002


async def test_silent_server_times_out(serve):
    url = await serve(_accept)
    with pytest.raises(TimeoutError):
        await hetu_client.connect(url, connect_timeout=0.3)


async def test_timeout_on_a_full_shared_session_names_the_pool_limit(serve):
    url = await serve(_accept)
    connector = aiohttp.TCPConnector(limit=1)
    async with aiohttp.ClientSession(connector=connector) as http:
        first = await http.ws_connect(url)  # 占满唯一的名额
        with pytest.raises(TimeoutError, match=r"limit=0"):
            await hetu_client.connect(url, session=http, connect_timeout=0.3)
        await first.close()
```

- [x] **Step 5: 跑，确认失败**

Run: `uv run pytest -c ClientSDK/python/pyproject.toml ClientSDK/python/tests -q`
Expected: 收集时报 2 个 `ImportError: cannot import name 'HeTuClient' from 'hetu_client'`（`test_calls.py`、
`test_subscriptions.py` 都 import `fakes`），整轮中断

- [x] **Step 6: 写 `ClientSDK/python/src/hetu_client/observer.py`**

```python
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
```

- [x] **Step 7: 写 `ClientSDK/python/src/hetu_client/subscription.py`**

```python
"""
订阅：共享核心 + 句柄，对齐 C# SDK 的 ``Subscription.cs``。

同一连接上的同一个服务端订阅（按服务端回复的 sub_id）只有一个核心，核心持有本地数据；每次 watch 返回一个新
句柄，最后一个句柄放掉时才退订。服务端对同一连接上的重复订阅不计数、一次 unsub 就撤，所以计数只能在客户端做。

Subscriptions: one shared core per server subscription, one handle per watch call.
"""

from __future__ import annotations

import asyncio
import logging
import math
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any

from .errors import ConnectionClosed

if TYPE_CHECKING:
    from .client import HeTuClient

logger = logging.getLogger("hetu_client")

Row = dict[str, Any]


# ---------------------------------------------------------------- 本地校验与查询键


def check_limit(limit: Any) -> int:
    """range 的 limit 必须是 ≥ 1 的 int（bool 不算）：类型不对抛 TypeError、小于 1 抛 ValueError（不然服务端以 4002 断开）。上限由服务端判"""
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise TypeError(f"limit 必须是 int，不能是 {limit!r}")
    if limit < 1:
        raise ValueError(f"limit 至少为 1，不能是 {limit!r}")
    return limit


def copy_group(group: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """
    复合索引的分组值：键是 str，值是 int / bool / 整数值的 float / str / bytes（同 C# 的 CopyGroup）。
    None 和空字典都返回 None；返回按键排好的拷贝，调用方事后改字典不影响已经发出去的订阅。
    """
    if not group:
        return None
    out: dict[str, Any] = {}
    for key in sorted(group):
        value = group[key]
        if not isinstance(key, str):
            raise TypeError(f"group 的键必须是 str：{key!r}")
        if isinstance(value, float):
            if not (math.isfinite(value) and value.is_integer()):
                raise ValueError(f"group 的浮点值必须是整数值：{key}={value!r}")
        elif not isinstance(value, (int, str, bytes)):
            raise TypeError(f"group 的值类型不支持：{key}={value!r}")
        out[key] = bytes(value) if isinstance(value, bytes) else value
    return out


def _tag(value: Any) -> tuple[str, Any]:
    """查询键里的一个值：带上类型，保证不同类型的值不会撞成同一个键（只要求单射）"""
    return type(value).__name__, value


def _group_tag(group: Mapping[str, Any] | None) -> tuple:
    return () if not group else tuple((k, _tag(v)) for k, v in group.items())


def row_key(component: str, index: str, value: Any, group) -> tuple:
    return "get", component, index, _tag(value), _group_tag(group)


def range_key(component, index, left, right, limit, desc, group) -> tuple:
    return (
        "range", component, index, _tag(left), _tag(right), limit, bool(desc),
        _group_tag(group),
    )  # fmt: skip


def table_key(component: str) -> tuple:
    return "table", component


# ---------------------------------------------------------------- 核心


class _Core:
    """一个服务端订阅：本地数据、句柄列表、变化通知。"""

    def __init__(self, client: HeTuClient, component: str, sub_id: str) -> None:
        self.client = client
        self.component = component
        self.sub_id = sub_id
        self.handles: list[_Handle] = []
        self.closed = False  # 连接断了，或者最后一个句柄放掉了
        self._changed = asyncio.get_running_loop().create_future()

    # 句柄管理
    def attach(self) -> _Handle:
        raise NotImplementedError

    def detach(self, handle: _Handle) -> None:
        if handle in self.handles:
            self.handles.remove(handle)
        if not self.handles and not self.closed:
            self.closed = True
            self._notify()
            self.client._subs.release(self)

    # 变化通知（wait_for 用）
    def _notify(self) -> None:
        fut, self._changed = self._changed, asyncio.get_running_loop().create_future()
        if not fut.done():
            fut.set_result(None)

    async def changed(self) -> None:
        await asyncio.shield(self._changed)

    def close(self) -> None:
        """连接断了：停止更新，句柄留着最后的数据"""
        if not self.closed:
            self.closed = True
            self._notify()

    def apply(self, updates: Mapping[int, Row | None]) -> None:
        raise NotImplementedError

    def _fire(self, attr: str, *args: Any) -> None:
        for handle in list(self.handles):
            for cb in list(getattr(handle, attr)):
                try:
                    cb(handle, *args)
                except Exception:  # 回调出错不影响别的句柄和后续推送
                    logger.exception("[hetu_client] %s 回调出错：%s", attr, self.sub_id)


class RowCore(_Core):
    def __init__(self, client, component, sub_id, row: Row) -> None:
        super().__init__(client, component, sub_id)
        self.data: Row | None = row
        self.row_id = int(row["id"])

    def attach(self) -> RowSubscription:
        handle = RowSubscription(self)
        self.handles.append(handle)
        return handle

    def apply(self, updates: Mapping[int, Row | None]) -> None:
        if self.closed:
            return
        for row in updates.values():
            if row is None:
                if self.data is None:
                    continue
                self._fire("_on_delete")  # 回调里还能读到删除前的 data
                self.data = None
            else:
                self.data = row
                self._fire("_on_update")
        self._notify()


class IndexCore(_Core):
    def __init__(self, client, component, sub_id, rows: list[Row]) -> None:
        super().__init__(client, component, sub_id)
        self.rows: dict[int, Row] = {int(r["id"]): r for r in rows}

    def attach(self) -> IndexSubscription:
        handle = IndexSubscription(self)
        self.handles.append(handle)
        return handle

    def apply(self, updates: Mapping[int, Row | None]) -> None:
        if self.closed:
            return
        for row_id, row in updates.items():
            row_id = int(row_id)
            if row is None:
                if row_id not in self.rows:
                    continue
                self._fire("_on_delete", row_id)  # 回调里还能读到删除前的行
                del self.rows[row_id]
            elif row_id in self.rows:
                self.rows[row_id] = row
                self._fire("_on_update", row_id, row)
            else:
                self.rows[row_id] = row
                self._fire("_on_insert", row_id, row)
        self._notify()


# ---------------------------------------------------------------- 句柄


class _Handle:
    def __init__(self, core: _Core) -> None:
        self._core = core
        self.disposed = False

    @property
    def sub_id(self) -> str:
        return self._core.sub_id

    @property
    def component(self) -> str:
        return self._core.component

    @property
    def closed(self) -> bool:
        """放掉了，或者连接断了：不再更新"""
        return self.disposed or self._core.closed

    def dispose(self) -> None:
        """
        放掉这个句柄；同一订阅的最后一个句柄放掉时退订。可以重复调用。

        Release this handle; the subscription is dropped with its last handle.
        """
        if not self.disposed:
            self.disposed = True
            self._core.detach(self)

    def __enter__(self):
        return self

    def __exit__(self, *exc: object) -> None:
        self.dispose()

    @staticmethod
    def _register(callbacks: list, cb: Callable) -> Callable[[], None]:
        callbacks.append(cb)

        def remove() -> None:
            if cb in callbacks:
                callbacks.remove(cb)

        return remove

    def _view(self) -> Any:
        raise NotImplementedError

    async def wait_for(
        self, predicate: Callable[[Any], bool], timeout: float | None = None
    ) -> None:
        """
        调用时和之后每次本地数据变化时检查一次 ``predicate(数据)``，成立就返回；超时抛 ``TimeoutError``，
        连接断了抛 ``ConnectionClosed``。

        Wait until ``predicate(data)`` holds, checking now and after every change.
        """
        async with asyncio.timeout(timeout):
            while not predicate(self._view()):
                if self._core.closed:
                    client = self._core.client
                    raise ConnectionClosed(client.close_code, client.close_reason)
                await self._core.changed()


class RowSubscription(_Handle):
    """
    行订阅的句柄：``data`` 是这一行（删了是 None），``row_id`` 是这一行的 id。

    Handle of a row subscription.
    """

    _core: RowCore

    def __init__(self, core: RowCore) -> None:
        super().__init__(core)
        self._on_update: list[Callable] = []
        self._on_delete: list[Callable] = []

    @property
    def data(self) -> Row | None:
        return self._core.data

    @property
    def row_id(self) -> int:
        return self._core.row_id

    def on_update(self, cb: Callable[[RowSubscription], None]) -> Callable[[], None]:
        """行变了（含新值）时调 ``cb(句柄)``。返回取消函数。"""
        return self._register(self._on_update, cb)

    def on_delete(self, cb: Callable[[RowSubscription], None]) -> Callable[[], None]:
        """行删了时调 ``cb(句柄)``，回调里 ``data`` 还是删除前的值。返回取消函数。"""
        return self._register(self._on_delete, cb)

    def _view(self) -> Row | None:
        return self._core.data


class IndexSubscription(_Handle):
    """
    范围订阅、整表订阅的句柄：``rows`` 是 {行 id: 行}。

    Handle of a range or table subscription.
    """

    _core: IndexCore

    def __init__(self, core: IndexCore) -> None:
        super().__init__(core)
        self._on_insert: list[Callable] = []
        self._on_update: list[Callable] = []
        self._on_delete: list[Callable] = []

    @property
    def rows(self) -> dict[int, Row]:
        return self._core.rows

    def on_insert(
        self, cb: Callable[[IndexSubscription, int, Row], None]
    ) -> Callable[[], None]:
        """有行进入（新建或移入范围）时调 ``cb(句柄, 行 id, 行)``。返回取消函数。"""
        return self._register(self._on_insert, cb)

    def on_update(
        self, cb: Callable[[IndexSubscription, int, Row], None]
    ) -> Callable[[], None]:
        """已有的行变了时调 ``cb(句柄, 行 id, 行)``。返回取消函数。"""
        return self._register(self._on_update, cb)

    def on_delete(
        self, cb: Callable[[IndexSubscription, int], None]
    ) -> Callable[[], None]:
        """有行删除或移出范围时调 ``cb(句柄, 行 id)``，回调里 ``rows`` 还有这一行。返回取消函数。"""
        return self._register(self._on_delete, cb)

    def _view(self) -> dict[int, Row]:
        return self._core.rows


# ---------------------------------------------------------------- 订阅表


class SubscriptionTable:
    """
    一条连接的订阅表：sub_id → 核心、客户端查询键 → sub_id 的别名、在途的 sub 数、待发的退订。

    退订的规矩：有 sub 在途时不发 unsub（不按 id 的 watch_row 可能正落在要撤的订阅上），等在途的全部回来，
    再看这个 sub_id 有没有被新的核心登记：有就丢掉这次退订，没有才发。检查放在真正发送的那一刻（发送锁
    里），之前的任何时刻判断都可能被之后发出的 sub 推翻。
    """

    def __init__(self, client: HeTuClient) -> None:
        self._client = client
        self.cores: dict[str, _Core] = {}
        self.aliases: dict[tuple, str] = {}
        self.in_flight = 0
        self._unsubs: dict[str, str] = {}  # 待发的退订：sub_id → 组件名
        self._flushing = False

    def lookup(self, key: tuple) -> _Core | None:
        sub_id = self.aliases.get(key)
        core = self.cores.get(sub_id) if sub_id is not None else None
        if core is None or core.closed:
            return None
        return core

    def on_reply(self, key: tuple, kind: str, component: str, msg: list, wanted: bool):
        """
        sub 的回复（读循环里同步调用）。登记在这里做：之后的推送紧跟着就可能到。``wanted`` 为假是等的一方
        已经超时或取消：不建句柄，没人用的服务端订阅退订掉。返回句柄或 None。
        """
        sub_id, data = msg[1], msg[2]
        if sub_id is None:
            return None
        core = self.cores.get(sub_id)
        if core is None or core.closed:
            if not wanted:
                # 服务端为这次请求建了订阅，却没人要：退订
                self.unsubscribe_soon(sub_id, component)
                return None
            if kind == "row":
                core = RowCore(self._client, component, sub_id, data)
            else:
                core = IndexCore(self._client, component, sub_id, data)
            self.cores[sub_id] = core
            # 同一个 sub_id 又登记上了：之前排着的退订作废
            self._unsubs.pop(sub_id, None)
        self.aliases[key] = sub_id
        return core.attach() if wanted else None

    def release(self, core: _Core) -> None:
        """核心的最后一个句柄放掉了：撤登记、退订（只在这个 sub_id 登记的还是它时）"""
        if self.cores.get(core.sub_id) is not core:
            return
        del self.cores[core.sub_id]
        for key in [k for k, v in self.aliases.items() if v == core.sub_id]:
            del self.aliases[key]
        self.unsubscribe_soon(core.sub_id, core.component)

    def unsubscribe_soon(self, sub_id: str, component: str) -> None:
        if self._client.closed:
            return
        self._unsubs[sub_id] = component
        self._schedule_flush()

    def sub_settled(self) -> None:
        """一个 sub 回来了（或者等它的连接断了）：没有在途的了就发排着的退订"""
        self.in_flight -= 1
        if self.in_flight == 0 and self._unsubs:
            self._schedule_flush()

    def _schedule_flush(self) -> None:
        if not self._flushing:
            self._flushing = True
            asyncio.get_running_loop().create_task(self._flush())

    async def _flush(self) -> None:
        try:
            await self._client._send_unsubs(self)
        finally:
            self._flushing = False
        # 发送期间又排进来的退订：没有在途的 sub 就接着发（有在途的等 sub_settled 再叫）
        if self._unsubs and self.in_flight == 0 and not self._client.closed:
            self._schedule_flush()

    def take_unsubs(self) -> list[tuple[str, str]]:
        """在发送锁里调：没有在途的 sub 时取走该发的退订（被重新登记的丢掉）"""
        if self.in_flight > 0:
            return []
        out = [(s, c) for s, c in self._unsubs.items() if s not in self.cores]
        self._unsubs.clear()
        return out

    def on_update(self, sub_id: str, updates: Mapping[int, Row | None]) -> _Core | None:
        core = self.cores.get(sub_id)
        if core is not None:
            core.apply(updates)
        return core

    def close_all(self) -> None:
        for core in self.cores.values():
            core.close()
        self._unsubs.clear()
        self.in_flight = 0
```

- [x] **Step 8: 写 `ClientSDK/python/src/hetu_client/client.py`**

```python
"""
连接层：一条 WebSocket 连接上的握手、调用、订阅、推送，语义对齐 C# SDK 的 ``HeTuClientBase``。

协议见设计稿 docs/superpowers/specs/2026-12-06-python-client-sdk-design.md §4，行为见 §6、§7。

Connection layer: handshake, calls, subscriptions and pushes on one WebSocket.
"""

from __future__ import annotations

import asyncio
import collections
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol, Self

import aiohttp

from .errors import (
    CallFailed,
    CallRejected,
    CloseCode,
    ConnectionClosed,
    ConnectRefused,
    HandshakeError,
    SubscribeFailed,
)
from .observer import Observer
from .pipeline import ClientLayer, ClientPipeline, default_layers
from .subscription import (
    IndexSubscription,
    RowSubscription,
    SubscriptionTable,
    check_limit,
    copy_group,
    range_key,
    row_key,
    table_key,
)

logger = logging.getLogger("hetu_client")

SYNC_ID_MAX = 2**31 - 1


class Transport(Protocol):
    """
    已经建立的 WebSocket。``receive`` 返回 bytes（二进制帧）、str（文本帧）或 None（连接已断）。

    An established WebSocket; ``receive`` returns bytes, str, or None once closed.
    """

    async def send(self, data: bytes) -> None: ...
    async def receive(self) -> bytes | str | None: ...
    async def close(self, code: int = CloseCode.NORMAL) -> None: ...
    @property
    def close_code(self) -> int | None: ...
    @property
    def close_reason(self) -> str: ...


class AiohttpTransport:
    """aiohttp 的 WebSocket 客户端。``own_session`` 是本连接自己建的 ClientSession，close 时一起关。"""

    def __init__(
        self,
        ws: aiohttp.ClientWebSocketResponse,
        own_session: aiohttp.ClientSession | None = None,
    ) -> None:
        self._ws = ws
        self._own_session = own_session
        self._reason = ""

    async def send(self, data: bytes) -> None:
        await self._ws.send_bytes(data)

    async def receive(self) -> bytes | str | None:
        msg = await self._ws.receive()
        if msg.type is aiohttp.WSMsgType.BINARY:
            return msg.data
        if msg.type is aiohttp.WSMsgType.TEXT:
            return msg.data
        if msg.type is aiohttp.WSMsgType.CLOSE:
            self._reason = str(msg.extra or "")
        return None  # CLOSE / CLOSING / CLOSED / ERROR

    async def close(self, code: int = CloseCode.NORMAL) -> None:
        try:
            await self._ws.close(code=code)
        finally:
            if self._own_session is not None:
                await self._own_session.close()

    @property
    def close_code(self) -> int | None:
        return self._ws.close_code

    @property
    def close_reason(self) -> str:
        return self._reason


@dataclass(eq=False)
class _Waiter:
    """回复队列里的一个位置。回复没有请求 id，按发送顺序对应；超时、取消都不撤位置（§6.2）"""

    kind: str
    target: str
    future: asyncio.Future
    sent_at: float = 0.0
    # 订阅：(查询键, "row" / "index")
    sub: tuple[tuple, str] | None = None
    # 等推送的调用
    push: _PushCall | None = None


@dataclass(eq=False)
class _PushCall:
    """等推送的调用（rpcs）：rsp 与 sync 都到了才完成，谁先到都行"""

    sync_id: int
    system: str
    future: asyncio.Future
    sent_at: float = 0.0
    response: Any = None
    rsp_arrived: bool = False
    synced: bool = False


class HeTuClient:
    """
    一条连接。用 :func:`connect` 建；``from_transport`` 给测试和自定义传输用（传输要已握手完）。

    One connection. Create it with :func:`connect`.
    """

    def __init__(
        self,
        transport: Transport,
        pipeline: ClientPipeline,
        *,
        observer: Observer | None = None,
        name: str | None = None,
    ) -> None:
        self._transport = transport
        self._pipe = pipeline
        self._observer = observer or Observer()
        self.name = name
        self._loop = asyncio.get_running_loop()
        self._send_lock = asyncio.Lock()
        self._replies: collections.deque[_Waiter] = collections.deque()
        self._push_calls: dict[int, _PushCall] = {}
        self._sync_seq = 0
        self._subs = SubscriptionTable(self)
        self._closed = self._loop.create_future()
        self._reader: asyncio.Task | None = None
        self.close_code: int | None = None
        self.close_reason = ""
        self.frames_sent = 0
        self.bytes_sent = 0
        self.frames_received = 0
        self.bytes_received = 0

    @classmethod
    def from_transport(
        cls,
        transport: Transport,
        pipeline: ClientPipeline,
        *,
        observer: Observer | None = None,
        name: str | None = None,
    ) -> HeTuClient:
        """用已握手的传输建连接并开始读。Build a client on a handshaken transport."""
        client = cls(transport, pipeline, observer=observer, name=name)
        client._reader = client._loop.create_task(
            client._read_loop(), name=f"hetu_client.reader:{name or id(client)}"
        )
        return client

    # ------------------------------------------------------------ 状态

    @property
    def closed(self) -> bool:
        return self.close_code is not None

    async def wait_closed(self) -> int:
        """等到连接断开，返回 close 码。Wait until closed; returns the close code."""
        return await asyncio.shield(self._closed)

    async def close(self) -> None:
        """主动关闭（1000），等读循环收尾。可以重复调用。Close and wait for teardown."""
        try:
            await self._transport.close(CloseCode.NORMAL)
        except Exception:  # 关闭时 socket 已坏，收尾照样做
            logger.debug("[hetu_client] close 出错", exc_info=True)
        if self._reader is not None:
            await asyncio.wait([self._reader])
        self._finish(CloseCode.NORMAL, "")

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    # ------------------------------------------------------------ 调用

    async def call_system(self, system: str, *args: Any, timeout: float | None = None):
        """
        调用 System / Endpoint，返回回复的内容。rej → ``CallRejected``，err → ``CallFailed``，
        断开 → ``ConnectionClosed``，超时 → ``TimeoutError``（位置不撤，迟到的回复丢掉）。

        Call a System / Endpoint and return its response payload.
        """
        waiter = await self._request("rpc", system, ["rpc", system, *args])
        return await self._wait(waiter.future, timeout)

    async def call_system_await_push(
        self, system: str, *args: Any, timeout: float | None = None
    ):
        """
        等推送的调用（rpcs）：返回时，这次调用引起的、本连接订阅的推送都已经合并进本地数据。断开时已收到
        回复的按成功返回（提交确定发生了）。

        Like call_system, but returns only after the pushes the call caused arrived.
        """
        self._sync_seq = 1 if self._sync_seq >= SYNC_ID_MAX else self._sync_seq + 1
        call = _PushCall(self._sync_seq, system, self._loop.create_future())
        await self._request(
            "rpcs", system, ["rpcs", call.sync_id, system, *args], push=call
        )
        return await self._wait(call.future, timeout)

    async def send_raw(
        self, message: list, *, expect_reply: bool, timeout: float | None = None
    ) -> Any:
        """
        原样发一条消息，绕过本地校验，只给测试和排查用。``expect_reply`` 为真时按顺序等一条回复并原样返回。

        Send a raw message (tests / debugging only).
        """
        target = str(message[1]) if len(message) > 1 else ""
        if not expect_reply:
            await self._request("raw", target, message, reply=False)
            return None
        waiter = await self._request("raw", target, message)
        return await self._wait(waiter.future, timeout)

    # ------------------------------------------------------------ 订阅

    async def watch_row(
        self,
        component: str,
        index: str,
        value: Any,
        *,
        group: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> RowSubscription | None:
        """
        订阅 ``index == value`` 的第一行，之后盯这一行的 id。没有匹配返回 None（之后建出来也不会自动订上）。

        Watch the first row matching ``index == value``; None if there is none.
        """
        group = copy_group(group)
        key = row_key(component, index, value, group)
        message = ["sub", component, "get", index, value]
        if group:
            message.append(group)
        return await self._watch(key, "row", component, message, timeout)

    async def watch_range(
        self,
        component: str,
        index: str,
        left: Any,
        right: Any,
        limit: int,
        *,
        desc: bool = False,
        force: bool = True,
        group: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> IndexSubscription | None:
        """
        订阅索引区间。``force`` 为假且当前为空时返回 None。

        Watch an index range; None if empty and ``force`` is false.
        """
        check_limit(limit)
        group = copy_group(group)
        key = range_key(component, index, left, right, limit, desc, group)
        message = ["sub", component, "range", index, left, right, limit, desc, force]
        if group:
            message.append(group)
        return await self._watch(key, "index", component, message, timeout)

    async def watch_table(
        self, component: str, *, timeout: float | None = None
    ) -> IndexSubscription | None:
        """
        订阅整张表（组件要声明 ``table_sub=True``）。没权限、没声明、超行数返回 None。

        Watch a whole table (the component must declare ``table_sub=True``).
        """
        message = ["sub", component, "table"]
        return await self._watch(
            table_key(component), "index", component, message, timeout
        )

    async def _watch(self, key, kind, component, message, timeout) -> Any:
        core = self._subs.lookup(key)
        if core is not None:
            return core.attach()
        waiter = await self._request("sub", component, message, sub=(key, kind))
        try:
            return await self._wait(waiter.future, timeout)
        except TimeoutError, asyncio.CancelledError:
            # 回复刚到、任务就被取消：句柄已经建了，没人拿得到，放掉
            fut = waiter.future
            if fut.done() and not fut.cancelled() and fut.exception() is None:
                handle = fut.result()
                if handle is not None:
                    handle.dispose()
            raise

    # ------------------------------------------------------------ 发送

    async def _request(
        self,
        kind: str,
        target: str,
        message: list,
        *,
        sub: tuple[tuple, str] | None = None,
        push: _PushCall | None = None,
        reply: bool = True,
    ) -> _Waiter:
        """
        编码、登记、写 socket，三步在发送锁里做：加密的 nonce 和 zlib 的流都在编码时前进，帧必须按编码的
        顺序上线路；登记在写之前，回复才不会比登记先到。编码失败直接抛，不占位置
        """
        async with self._send_lock:
            if self.closed:
                raise ConnectionClosed(self.close_code, self.close_reason)
            frame = self._pipe.encode(message)
            waiter = _Waiter(
                kind, target, self._loop.create_future(), sub=sub, push=push
            )
            waiter.sent_at = self._loop.time()
            if reply:
                self._replies.append(waiter)
            if sub is not None:
                self._subs.in_flight += 1
            if push is not None:
                push.sent_at = waiter.sent_at
                self._push_calls[push.sync_id] = push
            await self._send_frame(frame, kind, target)
        return waiter

    async def _send_frame(self, frame: bytes, kind: str, target: str) -> None:
        try:
            await self._transport.send(frame)
        except Exception as e:
            # 写不出去只能是连接在断：队列里的等待者由读循环收尾
            raise ConnectionClosed(
                self._transport.close_code or CloseCode.ABNORMAL, str(e)
            ) from e
        self.frames_sent += 1
        self.bytes_sent += len(frame)
        self._notify("on_sent", kind, target, len(frame))

    async def _send_unsubs(self, table: SubscriptionTable) -> None:
        """订阅表叫的：在发送锁里取走该发的退订再发（有 sub 在途时取不到）"""
        async with self._send_lock:
            if self.closed:
                return
            for sub_id, component in table.take_unsubs():
                frame = self._pipe.encode(["unsub", sub_id])
                try:
                    await self._send_frame(frame, "unsub", component)
                except ConnectionClosed:
                    return

    @staticmethod
    async def _wait(fut: asyncio.Future, timeout: float | None) -> Any:
        if timeout is None:
            return await fut
        async with asyncio.timeout(timeout):
            return await fut

    # ------------------------------------------------------------ 接收

    async def _read_loop(self) -> None:
        code: int | None = None
        reason = ""
        try:
            while True:
                raw = await self._transport.receive()
                if raw is None:
                    break
                if isinstance(raw, str):
                    continue  # 只有 motd 会回文本帧
                self.frames_received += 1
                self.bytes_received += len(raw)
                self._dispatch(self._pipe.decode(raw), len(raw))
        except asyncio.CancelledError:
            raise
        except Exception as e:  # 解不开（流不同步、被篡改）、服务端乱回：断开
            code, reason = CloseCode.ABNORMAL, f"{type(e).__name__}: {e}"
            logger.exception("[hetu_client] 读循环出错，断开：%s", reason)
        finally:
            if code is None:
                code = self._transport.close_code or CloseCode.ABNORMAL
                reason = self._transport.close_reason
            self._finish(code, reason)
            # 服务端断开的也关一下：释放自己建的 ClientSession。已经关了的什么也不做
            try:
                await self._transport.close(CloseCode.NORMAL)
            except Exception:
                logger.debug("[hetu_client] 收尾关闭出错", exc_info=True)

    def _dispatch(self, msg: Any, nbytes: int) -> None:
        if not isinstance(msg, list) or not msg:
            raise ValueError(f"unexpected message: {msg!r:.100}")
        kind = msg[0]
        if kind == "updt":
            core = self._subs.on_update(msg[1], msg[2])
            if core is not None:
                self._notify("on_pushed", core.component, msg[1], len(msg[2]), nbytes)
        elif kind == "sync":
            self._on_sync(msg[1])
        elif kind in ("rsp", "rej", "err", "sub"):
            if not self._replies:
                raise ValueError(f"reply without a request: {msg!r:.100}")
            self._on_reply(self._replies.popleft(), msg, nbytes)
        else:
            logger.warning("[hetu_client] 不认识的消息：%r", msg[:2])

    def _on_reply(self, waiter: _Waiter, msg: list, nbytes: int) -> None:
        seconds = self._loop.time() - waiter.sent_at
        # 等的一方已经超时或取消（等推送的调用等的是 push.future）
        late = (waiter.push.future if waiter.push else waiter.future).cancelled()
        kind = msg[0]
        if waiter.kind == "raw":
            outcome = "ok"
            self._resolve(waiter.future, result=msg)
        elif waiter.kind == "sub":
            assert waiter.sub is not None
            key, sub_kind = waiter.sub
            self._subs.sub_settled()
            if kind != "sub":
                raise ValueError(f"expected a sub reply, got {msg!r:.100}")
            if msg[1] == "fail":
                outcome = "failed"
                self._resolve(waiter.future, exc=SubscribeFailed(waiter.target, msg[2]))
            else:
                handle = self._subs.on_reply(
                    key, sub_kind, waiter.target, msg, not late
                )
                outcome = "ok" if msg[1] is not None else "null"
                self._resolve(waiter.future, result=handle)
        else:
            outcome, result, exc = self._call_result(waiter.target, msg)
            if waiter.push is not None:
                self._on_push_reply(waiter.push, outcome, result, exc)
            else:
                self._resolve(waiter.future, result=result, exc=exc)
        self._notify(
            "on_replied", waiter.kind, waiter.target, "late" if late else outcome,
            seconds, nbytes,
        )  # fmt: skip

    @staticmethod
    def _call_result(system: str, msg: list) -> tuple[str, Any, Exception | None]:
        kind = msg[0]
        if kind == "rsp":
            return "ok", msg[1] if len(msg) > 1 else None, None
        if kind == "rej":
            code = msg[2] if len(msg) > 2 else "REJECTED"
            return "rejected", None, CallRejected(system, code)
        if kind == "err":
            return "failed", None, CallFailed(system, msg[2] if len(msg) > 2 else None)
        raise ValueError(f"expected a call reply, got {msg!r:.100}")

    def _on_push_reply(self, call: _PushCall, outcome, result, exc) -> None:
        if exc is not None:
            # rej / err：没有提交，服务端不发 sync
            self._push_calls.pop(call.sync_id, None)
            self._resolve(call.future, exc=exc)
            return
        call.response = result
        call.rsp_arrived = True
        if call.synced:
            self._complete_push(call)

    def _on_sync(self, sync_id: Any) -> None:
        call = self._push_calls.get(sync_id) if isinstance(sync_id, int) else None
        if call is None:
            return  # 已因 rej / err 结束
        call.synced = True
        self._notify("on_synced", call.system, self._loop.time() - call.sent_at)
        if call.rsp_arrived:
            self._complete_push(call)

    def _complete_push(self, call: _PushCall) -> None:
        if self._push_calls.get(call.sync_id) is call:
            del self._push_calls[call.sync_id]
        self._resolve(call.future, result=call.response)

    @staticmethod
    def _resolve(
        fut: asyncio.Future, *, result: Any = None, exc: Exception | None = None
    ):
        if fut.done():
            return  # 等的一方已经超时或取消
        if exc is not None:
            fut.set_exception(exc)
        else:
            fut.set_result(result)

    def _finish(self, code: int, reason: str) -> None:
        """连接断了（只做一次）：收尾所有等待者、订阅"""
        if self.close_code is not None:
            return
        self.close_code = code
        self.close_reason = reason
        # 已收到 rsp 的等推送调用按成功完成：提交确定发生了
        for call in list(self._push_calls.values()):
            if call.rsp_arrived:
                self._resolve(call.future, result=call.response)
            else:
                self._resolve(call.future, exc=ConnectionClosed(code, reason))
        self._push_calls.clear()
        while self._replies:
            waiter = self._replies.popleft()
            if waiter.push is None:
                self._resolve(waiter.future, exc=ConnectionClosed(code, reason))
        self._subs.close_all()
        if not self._closed.done():
            self._closed.set_result(code)
        self._notify("on_closed", code)

    def _notify(self, hook: str, *args: Any) -> None:
        try:
            getattr(self._observer, hook)(*args)
        except Exception:  # 钩子出错不影响连接
            logger.exception("[hetu_client] observer.%s 出错", hook)


# ---------------------------------------------------------------- 建连接


class _Connecting:
    """:func:`connect` 的返回值：既能 await，也能 async with（同 aiohttp 的 ws_connect）"""

    def __init__(self, coro_factory: Callable[[], Any]) -> None:
        self._factory = coro_factory
        self._client: HeTuClient | None = None

    def __await__(self):
        return self._factory().__await__()

    async def __aenter__(self) -> HeTuClient:
        client = await self._factory()
        self._client = client
        return client

    async def __aexit__(self, *exc: object) -> None:
        if self._client is not None:
            await self._client.close()


def connect(
    url: str,
    *,
    auth_key: str | bytes | None = None,
    layers: list[ClientLayer] | None = None,
    observer: Observer | None = None,
    session: aiohttp.ClientSession | None = None,
    headers: Mapping[str, str] | None = None,
    connect_timeout: float | None = 30.0,
    name: str | None = None,
) -> _Connecting:
    """
    连到 ``url``（``ws://host:port/hetu/<instance>``）并握手。``layers`` 缺省是
    ``default_layers(auth_key)``，给了就用它。HTTP 拒绝 → ``ConnectRefused``，握手失败 →
    ``HandshakeError``，超时 → ``TimeoutError``。

    ``session`` 是多条连接共用的 ``aiohttp.ClientSession``。aiohttp 缺省每个 session 最多 100 条
    连接，WebSocket 也占名额，满了之后新的连接一直等到超时：开很多连接时用
    ``aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0))``。

    Connect to ``url`` and handshake. A shared ``session`` should use
    ``aiohttp.TCPConnector(limit=0)``: aiohttp caps a session at 100 connections by default,
    WebSockets included, and further connects wait until they time out.
    """

    async def open_() -> HeTuClient:
        own = session is None
        http = aiohttp.ClientSession() if own else session
        assert http is not None
        ws: aiohttp.ClientWebSocketResponse | None = None
        try:
            async with asyncio.timeout(connect_timeout):
                try:
                    ws = await http.ws_connect(
                        url,
                        headers=headers,
                        compress=0,
                        max_msg_size=0,
                        autoping=True,
                    )
                except aiohttp.WSServerHandshakeError as e:
                    raise ConnectRefused(e.status, _retry_after(e.headers)) from e
                transport = AiohttpTransport(ws, http if own else None)
                pipe = ClientPipeline(
                    layers if layers is not None else default_layers(auth_key)
                )
                await transport.send(pipe.hello())
                reply = await transport.receive()
                if not isinstance(reply, bytes):
                    raise HandshakeError(
                        "connection closed during handshake", transport.close_code
                    )
                pipe.handshake(reply)
        except BaseException as e:
            if ws is not None:
                await ws.close()
            if own:
                await http.close()
            limit = http.connector.limit if http.connector is not None else 0
            if isinstance(e, TimeoutError) and not own and limit:
                # 共用 session 的连接名额满了时 ws_connect 只是干等，超时看不出原因
                raise TimeoutError(
                    f"connect timed out; the shared ClientSession allows at most {limit} "
                    "connections (WebSockets count too): use "
                    "aiohttp.TCPConnector(limit=0) for many connections"
                ) from e
            raise
        return HeTuClient.from_transport(transport, pipe, observer=observer, name=name)

    return _Connecting(open_)


def _retry_after(headers: Any) -> float | None:
    try:
        value = headers.get("Retry-After") if headers else None
        return float(value) if value is not None else None
    except TypeError, ValueError:
        return None
```

- [x] **Step 9: 换成完整的 `__init__.py`**

```python
"""
河图（HeTu）的 Python 客户端：asyncio + aiohttp，一个进程开多条连接。

HeTu Python client (asyncio + aiohttp). See README.md.
"""

from .client import AiohttpTransport, HeTuClient, Transport, connect
from .errors import (
    CallFailed,
    CallRejected,
    CloseCode,
    ConnectionClosed,
    ConnectRefused,
    HandshakeError,
    HeTuError,
    SubscribeFailed,
    is_terminal,
)
from .observer import Observer
from .pipeline import (
    ClientLayer,
    ClientPipeline,
    CryptoLayer,
    JsonbLayer,
    ZlibLayer,
    default_layers,
    layers_from_config,
)
from .subscription import IndexSubscription, RowSubscription

__all__ = [
    "AiohttpTransport",
    "CallFailed",
    "CallRejected",
    "ClientLayer",
    "ClientPipeline",
    "CloseCode",
    "ConnectRefused",
    "ConnectionClosed",
    "CryptoLayer",
    "HandshakeError",
    "HeTuClient",
    "HeTuError",
    "IndexSubscription",
    "JsonbLayer",
    "Observer",
    "RowSubscription",
    "SubscribeFailed",
    "Transport",
    "ZlibLayer",
    "connect",
    "default_layers",
    "is_terminal",
    "layers_from_config",
]
```

- [x] **Step 10: 跑，确认通过**

Run: `uv run pytest -c ClientSDK/python/pyproject.toml ClientSDK/python/tests -q`
Expected: `50 passed`

- [x] **Step 11: 检查**

Run: `uv run ruff format ClientSDK/python && uv run ruff check ClientSDK/python && uv run basedpyright ClientSDK/python`
Expected: 无报错

- [x] **Step 12: 提交**

```bash
git add ClientSDK/python
git commit -m "feat(client-sdk): 连接层——调用 / 等推送的调用 / 三种订阅，回复按序对应、超时不撤位置、有 sub 在途不发 unsub"
```

---

### Task 5: harness 的 `client()` 与端到端测试

**Files:**
- Modify: `tests/fixtures/server_harness.py`（`ServerHarness` 加 `client` 方法）
- Create: `tests/test_client_sdk_ws.py`

- [x] **Step 1: `ServerHarness` 加 `client`，放在 `websocket()` 之后、`request()` 之前**

```python
    def client(self, path: str, routine: Callable[[str], Awaitable[Any]]) -> Any:
        """
        起服，用 `routine(url)` 跑客户端逻辑，再停服，返回 routine 的返回值。url 是
        `ws://127.0.0.1:<端口><path>`：给自带客户端的测试用（如 Python 客户端 SDK 的 hetu_client）。
        routine 的异常、超时同 `websocket()`：等服务停下之后原样抛给测试
        """
        errors: list[BaseException] = []

        async def body(host: str) -> Any:
            try:
                async with asyncio.timeout(self.routine_timeout):
                    return await routine(f"ws://{host}{path}")
            except _PASS_THROUGH:
                raise
            except BaseException as e:  # noqa: BLE001 留到服务停下之后原样抛给测试
                errors.append(e)
                return None

        result = self._run(body)
        if errors:
            raise errors[0]
        return result

```

`client()` 不吞任何异常，方法说明里写了；模块说明第 3 条（routine 抛的 `ConnectionClosedOK` 被吞掉）只说 `websocket()`，
不用改。

- [x] **Step 2: 写 `tests/test_client_sdk_ws.py`**

```python
"""
Python 客户端（hetu_client，ClientSDK/python）对真服务器的端到端测试：ServerHarness + tests/app.py，Redis 与
SQLite 各跑一遍（可用 HETU_TEST_BACKENDS 过滤）。设计稿
docs/superpowers/specs/2026-12-06-python-client-sdk-design.md §9.2。

每个用例用不同的 uid：Redis 是整个会话共用的容器，用例之间的行不清。tests/app.py 的 System 返回普通值时
服务端只回 "ok"（只有 ResponseToClient 才回内容），数值都从订阅的本地数据里看。
"""

import asyncio
import logging
import os
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any

import aiohttp
import hetu_client
import pytest
from fixtures.backends import ALL_BACKENDS, backend_config_by_name
from fixtures.server_harness import ServerHarness, routine_timeout_for

from hetu import webext
from hetu.endpoint.definer import EndpointDefines
from hetu.safelogging.default import DEFAULT_LOGGING_CONFIG
from hetu.system import SystemClusters

# 独立 instance：全局 System 注册表在会话内会累积，和别的模块的 instance 同名会撞 cluster_mismatch
INSTANCE = "client_sdk"
PATH = f"/hetu/{INSTANCE}"
# 同 C# SDK 的 HeTuClientBase.TrySendProbe（tests/test_sdk_probe_contract.py 从服务端一侧钉着）
PROBE = ["sub", "Connection", "get", "id", 0]


@contextmanager
def _preserve_loggers() -> Iterator[None]:
    """建 harness 会 dictConfig(LOGGING)，退出时把改过的 logger 恢复原样（同 test_headless_ws）"""
    names = (None, "HeTu.root", "HeTu.replay")
    saved = {}
    for name in names:
        lg = logging.getLogger(name)
        saved[name] = (lg.level, lg.propagate, list(lg.handlers))
    try:
        yield
    finally:
        for name, (level, propagate, handlers) in saved.items():
            lg = logging.getLogger(name)
            lg.setLevel(level)
            lg.propagate = propagate
            lg.handlers[:] = handlers


@pytest.fixture(params=["redis", "sqlite"])
def make_server(request, tmp_path) -> Iterator[Callable[..., ServerHarness]]:
    """返回 make(**配置覆盖)：每次建一个新的 harness。sqlite 每个用例一个新库"""
    backend_name = request.param
    if backend_name not in ALL_BACKENDS:
        pytest.skip(f"HETU_TEST_BACKENDS 未包含 {backend_name}")
    if backend_name == "sqlite":
        backend = {"type": "sqlite", "master": f"sqlite:///{tmp_path / 'sdk.db'}"}
    else:
        backend = backend_config_by_name(backend_name, request)
    app_file = os.path.join(os.path.dirname(__file__), "app.py")

    def make(*, auth_key: str | None = None, **overrides: Any) -> ServerHarness:
        SystemClusters()._clear()
        EndpointDefines()._clear()
        webext.clear()
        crypto: dict[str, Any] = {"type": "crypto"}
        if auth_key:
            crypto["auth_key"] = auth_key
        config = {
            "APP_FILE": app_file,
            "NAMESPACE": "pytest",
            "INSTANCES": [INSTANCE],
            "LISTEN": "127.0.0.1:0",
            "PACKET_LAYERS": [{"type": "jsonb"}, {"type": "zlib"}, crypto],
            "BACKENDS": {"main": backend},
            "LOGGING": DEFAULT_LOGGING_CONFIG,
            "DEBUG": False,
            "WORKER_NUM": 1,
        }
        config.update(overrides)
        return ServerHarness(config, routine_timeout_for(request.node))

    with _preserve_loggers():
        try:
            yield make
        finally:
            webext.clear()


def _values(sub: hetu_client.IndexSubscription) -> list[int]:
    return [row["value"] for row in sub.rows.values()]


@pytest.mark.timeout(60)
def test_login_call_and_subscriptions(make_server):
    async def routine(url: str) -> None:
        async with hetu_client.connect(url) as c:
            assert await c.call_system("login", 101) == {"id": 101}
            sub = await c.watch_range("RLSComp", "owner", 101, 101, 1)
            assert sub is not None and sub.rows == {}
            assert await c.call_system("add_rls_comp_value", 5) == "ok"
            await sub.wait_for(lambda rows: _values(sub) == [105], timeout=5)
            # 等推送的调用：返回时本地数据已经更新
            await c.call_system_await_push("add_rls_comp_value", 1)
            assert _values(sub) == [106]
            row = await c.watch_row("RLSComp", "owner", 101)
            assert row is not None and row.data is not None
            assert row.data["value"] == 106
            assert await c.watch_row("RLSComp", "owner", 999) is None
            assert c.frames_received > 0 and c.bytes_received > 0

    make_server().client(PATH, routine)


@pytest.mark.timeout(60)
def test_rejects_and_release_failures(make_server):
    async def routine(url: str) -> None:
        async with hetu_client.connect(url) as c:
            await c.call_system("login", 102)
            await c.call_system("rate_limited_add", 1)
            with pytest.raises(hetu_client.CallRejected) as rej:
                await c.call_system("rate_limited_add", 1)
            assert rej.value.code == "RATE_LIMITED"
            with pytest.raises(hetu_client.CallRejected) as rej:
                await c.call_system("guarded_add", -1)
            assert rej.value.code == "NEGATIVE"
            # release 模式：System 抛异常，服务端以 1011 断开
            with pytest.raises(hetu_client.ConnectionClosed) as closed:
                await c.call_system("crashing_system")
            assert closed.value.code == hetu_client.CloseCode.INTERNAL_ERROR
        async with hetu_client.connect(url) as c:
            with pytest.raises(hetu_client.ConnectionClosed) as closed:
                await c.call_system("no_such_system")
            assert closed.value.rejected and closed.value.terminal

    make_server().client(PATH, routine)


@pytest.mark.timeout(60)
def test_debug_server_sends_err_frames(make_server):
    async def routine(url: str) -> None:
        async with hetu_client.connect(url) as c:
            await c.call_system("login", 103)
            with pytest.raises(hetu_client.CallFailed) as failed:
                await c.call_system("crashing_system")
            assert "boom for test" in str(failed.value.reason)
            assert await c.call_system("add_rls_comp_value", 1) == "ok"  # 连接还在

    make_server(DEBUG=True).client(PATH, routine)


@pytest.mark.timeout(60)
def test_table_subscription_and_probe(make_server):
    async def routine(url: str) -> None:
        async with hetu_client.connect(url) as c:
            await c.call_system("login", 104)
            names = await c.watch_table("PublicNames")
            assert names is not None
            await c.call_system("set_public_name", 104, "Carol")
            await names.wait_for(
                lambda rows: any(r["name"] == "Carol" for r in rows.values()), timeout=5
            )
            await c.call_system("set_public_name", 104, "")  # 空名字 = 删除
            await names.wait_for(
                lambda rows: all(r["owner"] != 104 for r in rows.values()), timeout=5
            )
            assert await c.watch_table("RLSComp") is None  # 没声明 table_sub
            assert await c.send_raw(PROBE, expect_reply=True) == ["sub", None, None]
            assert await c.call_system("add_rls_comp_value", 1) == "ok"  # 探活不断连接

    make_server().client(PATH, routine)


@pytest.mark.timeout(60)
def test_second_login_kicks_the_first_connection(make_server):
    async def routine(url: str) -> int:
        first = await hetu_client.connect(url)
        await first.call_system("login", 105)
        async with hetu_client.connect(url) as second:
            await second.call_system("login", 105)  # tests/app.py 的 login 缺省顶号
            code = await asyncio.wait_for(first.wait_closed(), 20)
        await first.close()
        return code

    assert make_server().client(PATH, routine) == hetu_client.CloseCode.KICKED


@pytest.mark.timeout(60)
def test_auth_key_handshake(make_server):
    async def routine(url: str) -> None:
        async with hetu_client.connect(url, auth_key="secret") as c:
            assert await c.call_system("login", 106) == {"id": 106}
        with pytest.raises(hetu_client.HandshakeError):
            await hetu_client.connect(url, auth_key="wrong")
        with pytest.raises(hetu_client.HandshakeError):
            await hetu_client.connect(url)  # 未签名的旧格式

    make_server(auth_key="secret").client(PATH, routine)


@pytest.mark.timeout(60)
def test_anonymous_limit_refuses_the_upgrade(make_server):
    # 回环地址不受限：经 PROXIES_COUNT + X-Forwarded-For 装成外部 IP（同 test_short_connection_limit）
    fake_ip = {"X-Forwarded-For": "198.51.100.9"}

    async def routine(url: str) -> None:
        async with hetu_client.connect(url, headers=fake_ip):
            with pytest.raises(hetu_client.ConnectRefused) as refused:
                await hetu_client.connect(url, headers=fake_ip)
            assert refused.value.status == 429

    make_server(MAX_ANONYMOUS_CONNECTION_BY_IP=1, PROXIES_COUNT=1).client(PATH, routine)


@pytest.mark.timeout(120)
def test_many_connections_in_one_loop(make_server):
    """一个事件循环、一个共用的 ClientSession 开 120 条：超过 aiohttp 缺省的 100 条名额，要 limit=0"""

    async def routine(url: str) -> None:
        connector = aiohttp.TCPConnector(limit=0)
        async with aiohttp.ClientSession(connector=connector) as http:

            async def one(uid: int) -> None:
                c = await hetu_client.connect(url, session=http)
                await c.call_system("login", uid)
                sub = await c.watch_range("RLSComp", "owner", uid, uid, 1)
                assert sub is not None
                await c.call_system_await_push("add_rls_comp_value", 1)
                assert _values(sub) == [101]
                await c.close()

            await asyncio.gather(*(one(uid) for uid in range(1000, 1120)))

    make_server().client(PATH, routine)
```

- [x] **Step 3: 跑（Redis 与 SQLite）**

Run: `uv run pytest tests/test_client_sdk_ws.py -q`
Expected: `16 passed`（8 条 × 2 个后端，约 6 秒）。没有 Docker 时
`HETU_TEST_BACKENDS=sqlite uv run pytest tests/test_client_sdk_ws.py -q`，`8 passed, 8 skipped`

- [x] **Step 4: 检查**

Run: `uv run ruff format --check tests/test_client_sdk_pipeline.py tests/test_client_sdk_ws.py tests/fixtures/server_harness.py && uv run ruff check tests/test_client_sdk_pipeline.py tests/test_client_sdk_ws.py tests/fixtures/server_harness.py && uv run basedpyright tests/test_client_sdk_pipeline.py tests/test_client_sdk_ws.py tests/fixtures/server_harness.py`
Expected: 无报错

- [x] **Step 5: 提交**

```bash
git add tests/fixtures/server_harness.py tests/test_client_sdk_ws.py
git commit -m "test(client-sdk): 端到端——登录、调用、三种订阅、rej / err、1011 / 4002 / 4001、auth_key、429、120 条并发，Redis 与 SQLite 各一遍"
```

---

### Task 6: 对照 C# 的用例清单

**Files:**
- Modify: `ClientSDK/python/tests/*.py`、`tests/test_client_sdk_ws.py`（补漏的用例）
- Modify: 本计划文末的「实施记录」（对照表）

C# 连接层的用例逐条过一遍：适用的找到对应的 Python 用例（没有就补），不适用的写明原因。Unity 的在
`ClientSDK/unity/cn.hetudb.clientsdk/Tests/Editor/`，headless 的在 `ClientSDK/csharp/HeTu.Client.Tests/`：

| C# 用例 | 条数 | 范围 |
|---|---|---|
| `SubscriptionHandleTest.cs` | 25 | 全部 |
| `CallSystemAwaitPushTest.cs`、headless 的 `CallSystemAwaitPushTests.cs` | 15 + 15 | 全部 |
| `CallRejectTest.cs`、headless 的 `CallRejectTests.cs` | 4 + 4 | 全部 |
| `CompositeIndexGroupTest.cs` | 26 | 分组值的校验与拷贝；查询键只要求单射，格式不必和 C# 一样 |
| `ConnectionSemanticsTest.cs`、`SubscriptionTest.cs` | 2、15 | 不涉及恢复（Restore / Rebind / Stale）的部分 |
| headless 的 `HeadlessHeTuClientTests.cs` | 12 | 不涉及泵线程 / 调用方线程的部分（连接、关闭码、编码失败、本地校验、分组拷贝） |
| headless 的 `AwaitPushIntegrationTests.cs` | 6 | 对真服务器，返回之前推送已到：私有 / 共享、行 / 区间、进出区间、别的连接改的；补进端到端 |
| `ProbeTest.cs` | 7 | 首期只验服务端契约（Task 5 已有），探活本身属第二期 |
| `SessionClientBaseTest*.cs` | 153 | 第二期，不在本计划 |
| `FrameTimerQueueTest`、`FutureTest`、`LoggerTest`、headless 的 `SerialExecutorTests`、`WebSocketTransportTests` | 9、22、10、2、3 | 不适用：C# 自己的基础设施 |

- [x] **Step 1: 列出 C# 用例名**

Run: `grep -hE -A2 '^\s*\[(Test|UnityTest|TestCase)' ClientSDK/unity/cn.hetudb.clientsdk/Tests/Editor/SubscriptionHandleTest.cs | grep -oE 'public [^(]+' | sort -u`
（其余文件同理）

- [x] **Step 2: 逐条对照，在「实施记录」里写成三列表格：C# 用例 → Python 用例 / 不适用的原因**

已知会落到"语言差异、不适用"的几类：R3 的 `Observable` 相关（Python 版是回调 + `wait_for`）、`[MustDisposeResource]` /
终结器的泄漏告警（Python 版不做）、Unity 主线程 / 泵线程（Python 版只有事件循环）。

- [x] **Step 3: 补漏的用例**：单元的补进 `ClientSDK/python/tests/`，对真服务器的补进 `tests/test_client_sdk_ws.py`。每补一条
先跑到红（或者确认它本来就该过、过了），要改代码的再改到绿

Run: `uv run pytest -c ClientSDK/python/pyproject.toml ClientSDK/python/tests -q && uv run pytest tests/test_client_sdk_ws.py -q`
Expected: 全过

- [x] **Step 4: 提交**

```bash
git add ClientSDK/python/tests tests/test_client_sdk_ws.py docs/superpowers/plans/2026-12-06-python-client-sdk.md
git commit -m "test(client-sdk): 对照 C# 连接层用例补齐，对照表记进实施计划"
```

---

### Task 7: 换掉 HeTu 里的手写客户端

**Files:**
- Modify: `tests/fixtures/server_harness.py`（`_ClientSession.connect`）
- Modify: `benchmark/pyproject.toml`
- Modify: `benchmark/ya_hetu_rpc.py`、`benchmark/connect_storm.py`、`benchmark/sub_budget_ws.py`、`benchmark/sub_scenarios_ws.py`

**注意**：`hetu_client` 的层把状态（zlib 流、nonce）存在层实例里，一条连接一份管线；服务端的层把状态存在 ctx 里、层实例
可以共用。`sub_scenarios_ws.py` 原来全进程共用一份管线（模块级 `_PIPE`），换过来之后每条连接新建。

下面的 diff 都是在 worktree 里改完、过了检查之后生成的。可以存成文件 `git apply`；对不上（那几个文件在这之后又改过）
就照 diff 手改。

- [x] **Step 1: 先跑一遍用到 harness 的测试，记下条数**

Run: `uv run pytest -n 8 -q tests/test_websocket.py tests/test_sdk_probe_contract.py tests/test_short_connection_limit.py tests/test_range_limit_cap.py tests/test_headless_ws.py tests/test_listen_backlog.py tests/test_webext.py`
Expected: 全过（2026-12-06 是 `158 passed`）

- [x] **Step 2: harness 的握手换成 `hetu_client`**

```diff
--- a/tests/fixtures/server_harness.py
+++ b/tests/fixtures/server_harness.py
@@ -28,10 +28,9 @@
 from typing import Any, cast
 
 import aiohttp
-from nacl.public import PrivateKey
+from hetu_client import ClientPipeline, default_layers
 from websockets.exceptions import ConnectionClosedOK
 
-from hetu.server import pipeline
 from hetu.server.adapters import aiohttp_app
 from hetu.server.config import listen_backlog
 
@@ -97,36 +96,17 @@
         do_send = ws.send
         do_recv = ws.recv
 
-        client_pipe = pipeline.MessagePipeline()
-        client_pipe.add_layer(pipeline.JSONBinaryLayer())
-        client_pipe.add_layer(pipeline.ZlibLayer())
-        crypto_layer = pipeline.CryptoLayer()
-        client_pipe.add_layer(crypto_layer)
-        pipe_ctx = None
-        logger.debug(f"客户端pipe {id(crypto_layer)}")
-
-        async def do_handshake():
-            nonlocal pipe_ctx
-            # 生成密钥对
-            private_key = PrivateKey.generate()
-            public_key = private_key.public_key
-            handshake_msg = [b""] * client_pipe.num_handshake_layers
-            handshake_msg[-1] = public_key.encode()
-            # 握手
-            await do_send(client_pipe.encode(None, handshake_msg))
-            data = cast(bytes, await do_recv())
-            message = client_pipe.decode(None, data)
-            assert type(message) is list
-            ctx, _msg = client_pipe.handshake(message)
-            ctx[-1] = crypto_layer.client_handshake(private_key.encode(), message[-1])
-            pipe_ctx = ctx
+        # 客户端一侧用 Python 客户端 SDK 的层（ClientSDK/python）：和服务端的层是两份实现，顺带对跑。
+        # 不带 auth_key，发未签名的旧格式 hello，同原来
+        client_pipe = ClientPipeline(default_layers())
+        logger.debug(f"客户端pipe {id(client_pipe)}")
 
         async def send(data, *, fragment_size=None):
             logger.debug(
-                f"[{id(crypto_layer)}] > Sent: {data} [{len(repr(data))} bytes]"
+                f"[{id(client_pipe)}] > Sent: {data} [{len(repr(data))} bytes]"
             )
             result.client_sent.append(data)
-            encoded = client_pipe.encode(pipe_ctx, data)
+            encoded = client_pipe.encode(data)
             if fragment_size is None:
                 await do_send(encoded)
             else:
@@ -140,10 +120,9 @@
 
         async def recv():
             data = cast(bytes, await do_recv())
-            message = client_pipe.decode(pipe_ctx, data)
+            message = client_pipe.decode(data)
             logger.debug(
-                f"[{id(crypto_layer)}] < Received: {message} "
-                f"[{len(repr(message))} bytes]"
+                f"[{id(client_pipe)}] < Received: {message} [{len(repr(message))} bytes]"
             )
             result.client_received.append(message)
             return message
@@ -151,7 +130,8 @@
         def clear_recv():
             result.client_received.clear()
 
-        await do_handshake()
+        await do_send(client_pipe.hello())
+        client_pipe.handshake(cast(bytes, await do_recv()))
 
         ws.send = send
         ws.recv = recv
```

- [x] **Step 3: 再跑同一组测试**

Run: 同 Step 1
Expected: 条数和 Step 1 一样、全过

- [x] **Step 4: 4 个 benchmark 与 `benchmark/pyproject.toml`**

```diff
diff --git a/benchmark/connect_storm.py b/benchmark/connect_storm.py
index 4ebf878e..9192fbea 100644
--- a/benchmark/connect_storm.py
+++ b/benchmark/connect_storm.py
@@ -199,11 +199,9 @@ def wait_file(path: Path, timeout: float):
 
 async def client_main(args):
     import websockets
-    from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey
+    from hetu_client import ClientPipeline, default_layers
     from websockets.exceptions import InvalidStatus
 
-    from hetu.server import pipeline
-
     port = args.caddy_port if args.caddy else args.port
     url = f"ws://127.0.0.1:{port}/hetu/bench"
     out = args.output
@@ -227,27 +225,19 @@ async def client_main(args):
             max_size=None,
         )
         try:
-            pipe = pipeline.MessagePipeline()
-            pipe.add_layer(pipeline.JSONBinaryLayer())
-            pipe.add_layer(pipeline.ZlibLayer())
-            crypto = pipeline.CryptoLayer()
-            pipe.add_layer(crypto)
-            key = X25519PrivateKey.generate()
-            msg = [b""] * pipe.num_handshake_layers
-            msg[-1] = key.public_key().public_bytes_raw()
-            await ws.send(pipe.encode(None, msg))
-            reply = cast(list[bytes], pipe.decode(None, cast(bytes, await ws.recv())))
-            ctx, _ = pipe.handshake(reply)
-            ctx[-1] = crypto.client_handshake(key.private_bytes_raw(), reply[-1])
+            # 握手：jsonb + zlib + crypto，用 Python 客户端 SDK 的层（hetu_client 的层带连接状态，一条连接一份）
+            pipe = ClientPipeline(default_layers())
+            await ws.send(pipe.hello())
+            pipe.handshake(cast(bytes, await ws.recv()))
         except BaseException:
             await ws.close()
             raise
-        return ws, pipe, ctx
+        return ws, pipe
 
     async def call(conn):
-        ws, pipe, ctx = conn
-        await ws.send(pipe.encode(ctx, ["rpc", "hello_world"]))
-        reply = cast(list, pipe.decode(ctx, cast(bytes, await ws.recv())))
+        ws, pipe = conn
+        await ws.send(pipe.encode(["rpc", "hello_world"]))
+        reply = cast(list, pipe.decode(cast(bytes, await ws.recv())))
         assert reply[1] == ["世界收到"], reply
 
     def describe(e: Exception) -> tuple[str, bool]:
@@ -341,7 +331,7 @@ async def client_main(args):
         {"lat": lats, "errors": steady_errors, "trickle_errors": trickle_errors},
     )
     await await_file(out / "close.json")
-    for ws, _pipe, _ctx in conns + extra:
+    for ws, _pipe in conns + extra:
         await ws.close()
 
 
diff --git a/benchmark/pyproject.toml b/benchmark/pyproject.toml
index 762ede8a..823218e9 100644
--- a/benchmark/pyproject.toml
+++ b/benchmark/pyproject.toml
@@ -9,8 +9,10 @@ dependencies = [
     "socketify",
     "ya",
     "hetudb",
+    "hetudb-client",
 ]
 
 [tool.uv.sources]
 ya = { git = "https://github.com/Heerozh/ya.git" }
-hetudb = { workspace = true }
\ No newline at end of file
+hetudb = { workspace = true }
+hetudb-client = { workspace = true }
diff --git a/benchmark/sub_budget_ws.py b/benchmark/sub_budget_ws.py
index 1cf76f9b..775855f0 100644
--- a/benchmark/sub_budget_ws.py
+++ b/benchmark/sub_budget_ws.py
@@ -35,9 +35,7 @@ from typing import Any
 import psutil
 import sub_budget as base
 import websockets.asyncio.client
-from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey
-
-from hetu.server import pipeline
+from hetu_client import ClientPipeline, default_layers
 
 # ---------------------------------------------------------------------------
 # 客户端进程
@@ -76,34 +74,24 @@ async def _client_main(url, zones, limit, ready, stop, window, result_q):
         ws = await websockets.asyncio.client.connect(
             url, max_size=None, open_timeout=60
         )
-        pipe = pipeline.MessagePipeline()
-        pipe.add_layer(pipeline.JSONBinaryLayer())
-        pipe.add_layer(pipeline.ZlibLayer())
-        crypto = pipeline.CryptoLayer()
-        pipe.add_layer(crypto)
-        # 握手（与 tests/test_websocket.py 一致）
-        pvt = X25519PrivateKey.generate()
-        hs = [b""] * pipe.num_handshake_layers
-        hs[-1] = pvt.public_key().public_bytes_raw()
-        await ws.send(pipe.encode(None, hs))
-        reply = pipe.decode(None, _bytes(await ws.recv()))
-        assert isinstance(reply, list)
-        ctx, _ = pipe.handshake(reply)
-        ctx[-1] = crypto.client_handshake(pvt.private_bytes_raw(), reply[-1])
+        # 握手：jsonb + zlib + crypto，用 Python 客户端 SDK 的层（hetu_client 的层带连接状态，一条连接一份）
+        pipe = ClientPipeline(default_layers())
+        await ws.send(pipe.hello())
+        pipe.handshake(_bytes(await ws.recv()))
         # 订阅本 zone 的全部 S 行
         await ws.send(
             pipe.encode(
-                ctx, ["sub", "Actor", "range", "zone", zone, None, limit, False, True]
+                ["sub", "Actor", "range", "zone", zone, None, limit, False, True]
             )
         )
-        msg = pipe.decode(ctx, _bytes(await ws.recv()))
+        msg = pipe.decode(_bytes(await ws.recv()))
         assert isinstance(msg, list) and msg[0] == "sub", msg
         assert len(msg[2]) == limit, msg[:2]
         with ready.get_lock():
             ready.value += 1
         try:
             async for raw in ws:
-                msg = pipe.decode(ctx, _bytes(raw))
+                msg = pipe.decode(_bytes(raw))
                 if not isinstance(msg, list) or msg[0] != "updt":
                     continue
                 now = time.time()
diff --git a/benchmark/sub_scenarios_ws.py b/benchmark/sub_scenarios_ws.py
index 4e4bd6c4..cda62778 100644
--- a/benchmark/sub_scenarios_ws.py
+++ b/benchmark/sub_scenarios_ws.py
@@ -76,15 +76,12 @@ import psutil
 import redis
 import sub_scenarios_app as app
 import websockets.asyncio.client
-from cryptography.hazmat.primitives.asymmetric.x25519 import (
-    X25519PrivateKey,
-)
+from hetu_client import ClientPipeline, default_layers
 
 from hetu.common.snowflake_id import SnowflakeID
 from hetu.data.backend import Backend, RaceCondition, RowFormat
 from hetu.data.component import ComponentDefines
 from hetu.manager import ComponentTableManager
-from hetu.server import pipeline
 from hetu.system import SystemClusters
 
 HERE = os.path.dirname(os.path.abspath(__file__))
@@ -355,37 +352,18 @@ def _bytes(data: str | bytes) -> bytes:
     return data.encode() if isinstance(data, str) else data
 
 
-_PIPE: Any = None
-
-
-def _pipeline():
-    """每个进程一套 pipeline 层：层实例不带连接状态（服务端也是各连接共用），省得每条连接重建"""
-    global _PIPE
-    if _PIPE is None:
-        pipe = pipeline.MessagePipeline()
-        pipe.add_layer(pipeline.JSONBinaryLayer())
-        pipe.add_layer(pipeline.ZlibLayer())
-        crypto = pipeline.CryptoLayer()
-        pipe.add_layer(crypto)
-        _PIPE = (pipe, crypto)
-    return _PIPE
-
-
 async def ws_connect(url: str):
-    """连上并握手（同 tests/test_websocket.py），返回 (ws, pipeline, ctx)"""
+    """
+    连上并握手，返回 (ws, pipeline)。握手和编解码用 Python 客户端 SDK 的层（jsonb + zlib + crypto）：
+    hetu_client 的层带连接状态（zlib 流、nonce），一条连接一份
+    """
     ws = await websockets.asyncio.client.connect(
         url, max_size=None, open_timeout=120, ping_interval=None
     )
-    pipe, crypto = _pipeline()
-    pvt = X25519PrivateKey.generate()
-    hs = [b""] * pipe.num_handshake_layers
-    hs[-1] = pvt.public_key().public_bytes_raw()
-    await ws.send(pipe.encode(None, hs))
-    reply = pipe.decode(None, _bytes(await ws.recv()))
-    assert isinstance(reply, list)
-    ctx, _ = pipe.handshake(reply)
-    ctx[-1] = crypto.client_handshake(pvt.private_bytes_raw(), reply[-1])
-    return ws, pipe, ctx
+    pipe = ClientPipeline(default_layers())
+    await ws.send(pipe.hello())
+    pipe.handshake(_bytes(await ws.recv()))
+    return ws, pipe
 
 
 class Caller:
@@ -409,7 +387,7 @@ class Caller:
         self.pending: dict[int, dict[str, Any]] = {}
         self.records: list[dict[str, Any]] = []
 
-    async def run(self, ws, pipe, ctx) -> None:
+    async def run(self, ws, pipe) -> None:
         rng = random.Random(self.uid)
         loop = asyncio.get_running_loop()
         next_t = 0.0
@@ -447,7 +425,7 @@ class Caller:
                 req = ["rpcs", n, "rpcs_write", n, rid, self.chat]
             else:
                 req = ["rpc", "rpcs_write", n, rid, self.chat]
-            await ws.send(pipe.encode(ctx, req))
+            await ws.send(pipe.encode(req))
             try:
                 await asyncio.wait_for(done, 10)
             except TimeoutError:
@@ -541,9 +519,9 @@ async def _client_main(args, uids, url, ready, ctrl):
         caller = None
         item_sub = None
         async with sem:
-            ws, pipe, ctx = await ws_connect(url)
-            await ws.send(pipe.encode(ctx, ["rpc", "login", uid]))
-            msg = pipe.decode(ctx, _bytes(await ws.recv()))
+            ws, pipe = await ws_connect(url)
+            await ws.send(pipe.encode(["rpc", "login", uid]))
+            msg = pipe.decode(_bytes(await ws.recv()))
             assert isinstance(msg, list) and msg[0] == "rsp", msg
             if chat:
                 req = [
@@ -558,29 +536,29 @@ async def _client_main(args, uids, url, ready, ctrl):
                 ]
             else:
                 req = ["sub", "Item", "range", "owner", uid, None, args.limit, False]
-            await ws.send(pipe.encode(ctx, [*req, True]))
-            msg = pipe.decode(ctx, _bytes(await ws.recv()))
+            await ws.send(pipe.encode([*req, True]))
+            msg = pipe.decode(_bytes(await ws.recv()))
             assert isinstance(msg, list) and msg[0] == "sub", msg[:2]
             state = states[uid] = {int(r["id"]) for r in msg[2]}
             if args.rpcs_rate > 0 and uid <= args.rpcs_conns:
                 caller = Caller(args, uid, calls_on)
                 if chat:  # chat 场景另订自己的物品，调用改的是它
                     req = ["sub", "Item", "range", "owner", uid, None, 10, False, True]
-                    await ws.send(pipe.encode(ctx, req))
-                    msg = pipe.decode(ctx, _bytes(await ws.recv()))
+                    await ws.send(pipe.encode(req))
+                    msg = pipe.decode(_bytes(await ws.recv()))
                     assert isinstance(msg, list) and msg[0] == "sub", msg[:2]
                     item_sub = msg[1]
                     caller.items = {int(r["id"]) for r in msg[2]}
                 else:
                     caller.items = state
                 callers.append(caller)
-                caller_tasks.append(asyncio.create_task(caller.run(ws, pipe, ctx)))
+                caller_tasks.append(asyncio.create_task(caller.run(ws, pipe)))
             with ready.get_lock():
                 ready.value += 1
         mine = f"r{uid}:"
         try:
             async for raw in ws:
-                msg = pipe.decode(ctx, _bytes(raw))
+                msg = pipe.decode(_bytes(raw))
                 if not isinstance(msg, list):
                     continue
                 if msg[0] != "updt":
@@ -692,7 +670,7 @@ async def _probe_main(args, url, ctrl):
     """
     rng = random.Random(20261115)
     setup_registry()
-    ws, pipe, ctx = await ws_connect(url)
+    ws, pipe = await ws_connect(url)
     rtts: list[tuple[float, float]] = []
     running = True
     want = asyncio.Event()
@@ -701,9 +679,9 @@ async def _probe_main(args, url, ctrl):
     request: list[Any] = []
 
     async def rpc(payload: list) -> Any:
-        await ws.send(pipe.encode(ctx, ["rpc", *payload]))
+        await ws.send(pipe.encode(["rpc", *payload]))
         while True:
-            msg = pipe.decode(ctx, _bytes(await ws.recv()))
+            msg = pipe.decode(_bytes(await ws.recv()))
             if isinstance(msg, list) and msg[0] == "rsp":
                 return msg[1]
 
diff --git a/benchmark/ya_hetu_rpc.py b/benchmark/ya_hetu_rpc.py
index cba58952..ccdcf9b7 100644
--- a/benchmark/ya_hetu_rpc.py
+++ b/benchmark/ya_hetu_rpc.py
@@ -6,9 +6,7 @@ import string
 
 import msgspec
 import websockets
-from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey
-
-from hetu.server import pipeline
+from hetu_client import ClientPipeline, default_layers
 
 msg_encoder = msgspec.msgpack.Encoder()
 msg_decoder = msgspec.msgpack.Decoder()
@@ -47,37 +45,22 @@ def _bytes(data: str | bytes) -> bytes:
 async def connection():
     ws = await websockets.connect(HETU_URL)
 
-    # 设置管道
-    client_pipe = pipeline.MessagePipeline()
-    client_pipe.add_layer(pipeline.JSONBinaryLayer())
-    client_pipe.add_layer(pipeline.ZlibLayer())
-    crypto_layer = pipeline.CryptoLayer()
-    client_pipe.add_layer(crypto_layer)
-    # 握手（与 tests/test_websocket.py 一致）
-    private_key = X25519PrivateKey.generate()
-    handshake_msg = [b""] * client_pipe.num_handshake_layers
-    handshake_msg[-1] = private_key.public_key().public_bytes_raw()
-    await ws.send(client_pipe.encode(None, handshake_msg))
-    peer_handshake = client_pipe.decode(None, _bytes(await ws.recv()))
-    assert isinstance(peer_handshake, list)
-    ctx, _ = client_pipe.handshake(peer_handshake)
-    ctx[-1] = crypto_layer.client_handshake(
-        private_key.private_bytes_raw(), peer_handshake[-1]
-    )
-
-    pipe_ctx = ctx
+    # 握手：jsonb + zlib + crypto，用 Python 客户端 SDK 的层（hetu_client 的层带连接状态，一条连接一份）
+    client_pipe = ClientPipeline(default_layers())
+    await ws.send(client_pipe.hello())
+    client_pipe.handshake(_bytes(await ws.recv()))
 
-    yield ws, client_pipe, pipe_ctx
+    yield ws, client_pipe
     await ws.close()
 
 
 async def rpc(connection, message):
-    websocket, client_pipe, pipe_ctx = connection
+    websocket, client_pipe = connection
     # 为了测试准确的性能，采用call-response模式
-    await websocket.send(client_pipe.encode(pipe_ctx, message))
+    await websocket.send(client_pipe.encode(message))
     # 统计事务冲突率
     received = await websocket.recv()
-    received = client_pipe.decode(pipe_ctx, received)
+    received = client_pipe.decode(_bytes(received))
     return received[1]
 
 
```

Run: `uv lock && uv sync`

- [x] **Step 5: 检查有没有漏改**

Run: `uv run ruff check benchmark/ya_hetu_rpc.py benchmark/connect_storm.py benchmark/sub_budget_ws.py benchmark/sub_scenarios_ws.py && uv run ruff format --check benchmark/ya_hetu_rpc.py benchmark/connect_storm.py benchmark/sub_budget_ws.py benchmark/sub_scenarios_ws.py && uv run basedpyright benchmark/ya_hetu_rpc.py benchmark/connect_storm.py benchmark/sub_budget_ws.py benchmark/sub_scenarios_ws.py`
Expected: 无报错（漏改的三元组解包、`ctx` 参数都会被 basedpyright 报出来）

Run: `grep -rn "client_handshake(" --include='*.py' tests benchmark | grep -v "^tests/test_pipeline.py"`
Expected: 没有输出（`tests/test_pipeline.py` 测的是服务端的层本身，保留）

- [x] **Step 6: 冒烟**

`sub_budget_ws.py` 会 FLUSHALL 它连的 Redis：起一对专用容器，**别指向 dev 的 Redis**。

```bash
docker run -d --rm --name pysdk-smoke-master --network host redis:latest \
    redis-server --port 23400 --save "" --appendonly no
docker run -d --rm --name pysdk-smoke-replica --network host redis:latest \
    redis-server --port 23401 --save "" --appendonly no --replicaof 127.0.0.1 23400 \
    --notify-keyspace-events ghzK
cd benchmark && uv run python sub_budget_ws.py --conns 8 --zones 2 --limit 10 --writes 50 --duration 3; cd ..
docker stop pysdk-smoke-master pysdk-smoke-replica
```

Expected: 正常打出结果表（2026-12-06：`subscribe_s` 0.2、`delivered_ps` 141、`lat_p50_ms` 104.5），退出码 0。

`connect_storm.py`、`sub_scenarios_ws.py`、`ya_hetu_rpc.py` 照各自模块说明里的用法，用最小参数各跑一次；跑不了的（要 Caddy、
要别的组件）在 PR 说明里写明没跑。

- [x] **Step 7: 提交**

```bash
git add tests/fixtures/server_harness.py benchmark uv.lock
git commit -m "refactor(client-sdk): harness 与 4 个 benchmark 的手写握手换成 hetu_client 的 ClientPipeline"
```

---

### Task 8: 客户端开销的 benchmark

**Files:**
- Create: `benchmark/client_sdk_app.py`
- Create: `benchmark/client_sdk_cost.py`
- Create: `benchmark/client_sdk_cost_result.md`

脚本自己用 `hetu start` 起服务端（一个 worker，SQLite，库在临时目录），一个进程开 N 条连接，量 spec §9.4 的两样：
客户端每帧推送的 CPU、建连速率。收到的行数要等于"改了的行数 × 订阅者数"（`row_ratio` = 1.0），不等说明有丢失，那一轮
作废。服务端会把一次 bump 的几行拆成几帧发，所以按帧数核对不准，按行核对。

- [x] **Step 1: 写服务端应用 `benchmark/client_sdk_app.py`**

```python
"""
client_sdk_cost.py 用的服务端应用：Tick 表按 zone 分组。每条连接登录后订一个 zone；bump 一次改一个 zone 的全部行，
订这个 zone 的每条连接收一帧推送。
"""

import numpy as np

import hetu

NAMESPACE = "client_sdk_bench"


@hetu.define_component(namespace=NAMESPACE, permission=hetu.Permission.EVERYBODY)
class Tick(hetu.BaseComponent):
    # point_sub：订 zone == v 的连接只被这个 zone 的变化叫醒
    zone: np.int32 = hetu.property_field(0, point_sub=True, client_query="point")
    value: np.int64 = hetu.property_field(0)


@hetu.define_endpoint(namespace=NAMESPACE, permission=hetu.Permission.EVERYBODY)
async def login(ctx: hetu.EndpointContext, user_id):
    await hetu.elevate(ctx, user_id, True)
    # 压测：去掉收发限额。写入方一秒几百次调用、订阅方一秒几十帧推送，按默认限额都会被 4002 断开
    ctx.client_limits = []
    ctx.server_limits = []
    return hetu.ResponseToClient({"id": ctx.caller})


@hetu.define_system(
    namespace=NAMESPACE, components=(Tick,), permission=hetu.Permission.USER
)
async def seed(ctx: hetu.SystemContext, zone, per_zone):
    for _ in range(per_zone):
        row = Tick.new_row()
        row.zone = zone
        await ctx.repo[Tick].insert(row)


@hetu.define_system(
    namespace=NAMESPACE, components=(Tick,), permission=hetu.Permission.USER
)
async def bump(ctx: hetu.SystemContext, zone, per_zone):
    for row in await ctx.repo[Tick].range(zone=(zone, zone), limit=per_zone):
        row.value += 1
        await ctx.repo[Tick].update(row)
```

- [x] **Step 2: 写 `benchmark/client_sdk_cost.py`**

```python
"""
Python 客户端 SDK（hetu_client）自身的开销：一个进程开 N 条连接，量

1. 客户端每收一帧推送花多少 CPU：aiohttp 收帧、解密、解压、解码、合并进订阅、事件循环，全算上；
2. 连接 + 握手 + 登录 + 订阅，每秒能建多少条。

服务端用 `hetu start` 起一个 worker（SQLite 库建在临时目录里），应用是 client_sdk_app.py：每条连接登录后订
一个 zone（Tick.zone == z，每个 zone --per-zone 行）；写入方另开一条连接按 --rate 调 bump，轮流改各 zone 的
全部行，订这个 zone 的连接各收一帧推送。客户端的 CPU 用 time.process_time()（本进程全部线程，含写入方那条
连接，量很小），除以收到的推送帧数。服务端和客户端在同一台机器上抢 CPU，Linux 上可以用 --client-cpus /
--server-cpus 分开绑核。

设计稿 docs/superpowers/specs/2026-12-06-python-client-sdk-design.md §9.4，结果记在 client_sdk_cost_result.md。

用法：
    uv run python benchmark/client_sdk_cost.py --conns 1000 --zones 100 --rate 100 --seconds 20
"""

import argparse
import asyncio
import json
import os
import platform
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import aiohttp
import hetu_client

HERE = Path(__file__).resolve().parent


class PushCounter(hetu_client.Observer):
    """全部订阅连接共用：数推送的帧、行、字节"""

    def __init__(self) -> None:
        self.frames = 0
        self.rows = 0
        self.bytes = 0

    def on_pushed(self, component: str, sub_id: str, rows: int, nbytes: int) -> None:
        self.frames += 1
        self.rows += rows
        self.bytes += nbytes


def parse_cpus(text: str | None) -> set[int] | None:
    return {int(c) for c in text.split(",")} if text else None


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def start_server(args, port: int, workdir: Path) -> subprocess.Popen:
    cmd = [
        sys.executable, "-m", "hetu", "start",
        "--app-file", str(HERE / "client_sdk_app.py"),
        "--namespace", "client_sdk_bench",
        "--instance", "bench",
        "--port", str(port),
        "--workers", "1",
        "--db", f"sqlite:///{workdir / 'bench.db'}",
    ]  # fmt: skip
    if args.server_cpus:  # taskset 绑核，之后起的 worker 子进程跟着继承
        cmd = ["taskset", "-c", args.server_cpus, *cmd]
    log = (workdir / "server.log").open("w")
    # 新会话：收尾时整组发信号，worker 子进程一起停
    return subprocess.Popen(
        cmd, cwd=workdir, stdout=log, stderr=subprocess.STDOUT, start_new_session=True
    )


def stop_server(proc: subprocess.Popen) -> None:
    for sig, wait in ((signal.SIGTERM, 15), (signal.SIGKILL, 5)):
        try:
            os.killpg(proc.pid, sig)
        except ProcessLookupError:
            return
        try:
            proc.wait(wait)
            return
        except subprocess.TimeoutExpired:
            continue


async def wait_ready(
    url: str, http: aiohttp.ClientSession, timeout: float = 60
) -> None:
    """连得上、握得了手才算起好了"""
    deadline = time.monotonic() + timeout
    while True:
        try:
            client = await hetu_client.connect(url, session=http, connect_timeout=5)
        except OSError, hetu_client.HandshakeError, TimeoutError:
            if time.monotonic() > deadline:
                raise
            await asyncio.sleep(0.2)
            continue
        await client.close()
        return


async def wait_quiet(
    counter: PushCounter, quiet: float = 1.0, limit: float = 30
) -> float:
    """等推送停下来（quiet 秒没有新帧），返回等了多久"""
    start = last_change = time.perf_counter()
    seen = counter.frames
    while time.perf_counter() - last_change < quiet:
        await asyncio.sleep(0.1)
        if counter.frames != seen:
            seen, last_change = counter.frames, time.perf_counter()
        if time.perf_counter() - start > limit:
            break
    return time.perf_counter() - start


async def run(args, url: str) -> dict:
    counter = PushCounter()
    # 共用一个 session：aiohttp 缺省每个 session 最多 100 条连接（WebSocket 也算），要 limit=0
    connector = aiohttp.TCPConnector(limit=0)
    async with aiohttp.ClientSession(connector=connector) as http:
        await wait_ready(url, http)
        writer = await hetu_client.connect(url, session=http)
        await writer.call_system("login", 1)
        for zone in range(args.zones):
            await writer.call_system("seed", zone, args.per_zone)

        sem = asyncio.Semaphore(args.concurrency)

        async def open_one(i: int) -> hetu_client.HeTuClient:
            async with sem:
                client = await hetu_client.connect(url, session=http, observer=counter)
                await client.call_system("login", 1000 + i)
                zone = i % args.zones
                sub = await client.watch_range(
                    "Tick", "zone", zone, zone, args.per_zone
                )
                assert sub is not None and len(sub.rows) == args.per_zone
                return client

        t0 = time.perf_counter()
        clients = await asyncio.gather(*(open_one(i) for i in range(args.conns)))
        connect_s = time.perf_counter() - t0

        # 推送：写入方串行调 bump（等回复），按 --rate 排点
        frames0, rows0, bytes0 = counter.frames, counter.rows, counter.bytes
        cpu0, wall0 = time.process_time(), time.perf_counter()
        bumps = 0
        next_at = wall0
        while time.perf_counter() - wall0 < args.seconds:
            await writer.call_system("bump", bumps % args.zones, args.per_zone)
            bumps += 1
            next_at += 1.0 / args.rate
            await asyncio.sleep(max(0.0, next_at - time.perf_counter()))
        send_s = time.perf_counter() - wall0
        drain_s = await wait_quiet(counter)
        cpu_s = time.process_time() - cpu0
        frames = counter.frames - frames0
        # bump 第 b 次改 zone b % zones 的全部行，订这个 zone 的每条连接都要收到这些行（服务端可能拆成几帧）
        subs = [
            args.conns // args.zones + (z < args.conns % args.zones)
            for z in range(args.zones)
        ]
        expected_rows = sum(subs[b % args.zones] for b in range(bumps)) * args.per_zone
        rows = counter.rows - rows0

        for client in clients:
            await client.close()
        await writer.close()

    return {
        "conns": args.conns,
        "zones": args.zones,
        "per_zone": args.per_zone,
        "concurrency": args.concurrency,
        "connect_s": round(connect_s, 3),
        "connects_per_s": round(args.conns / connect_s, 1),
        "bumps": bumps,
        "bumps_per_s": round(bumps / send_s, 1),
        "push_frames": frames,
        "row_ratio": round(rows / expected_rows, 4) if expected_rows else None,
        "rows_per_frame": round(rows / frames, 2) if frames else None,
        "bytes_per_frame": round((counter.bytes - bytes0) / frames, 1)
        if frames
        else None,
        "frames_per_s": round(frames / (send_s + drain_s), 1),
        "client_cpu_s": round(cpu_s, 3),
        "client_us_per_frame": round(cpu_s / frames * 1e6, 2) if frames else None,
        "drain_s": round(drain_s, 2),
        "python": platform.python_version(),
        "aiohttp": aiohttp.__version__,
        "machine": platform.processor() or platform.machine(),
    }


def main() -> None:
    ap = argparse.ArgumentParser(
        description="Python 客户端 SDK 自身的开销：每帧推送的 CPU、建连速率"
    )
    ap.add_argument("--conns", type=int, default=1000)
    ap.add_argument("--zones", type=int, default=100)
    ap.add_argument("--per-zone", type=int, default=10)
    ap.add_argument("--rate", type=float, default=100, help="bump 次数 / 秒")
    ap.add_argument("--seconds", type=float, default=20)
    ap.add_argument("--concurrency", type=int, default=50, help="同时在建的连接数")
    ap.add_argument("--client-cpus", help="客户端进程绑的核，如 2,3（Linux）")
    ap.add_argument("--server-cpus", help="服务端进程绑的核，如 0（Linux）")
    args = ap.parse_args()

    if cpus := parse_cpus(args.client_cpus):
        os.sched_setaffinity(0, cpus)
    port = free_port()
    with tempfile.TemporaryDirectory(prefix="hetu_client_sdk_cost_") as tmp:
        proc = start_server(args, port, Path(tmp))
        try:
            result = asyncio.run(run(args, f"ws://127.0.0.1:{port}/hetu/bench"))
        except BaseException:
            print((Path(tmp) / "server.log").read_text()[-3000:], file=sys.stderr)
            raise
        finally:
            stop_server(proc)
    print(json.dumps(result, ensure_ascii=False))
    print(
        f"{result['conns']} 条连接：建连 {result['connects_per_s']} 条/秒；"
        f"推送 {result['frames_per_s']} 帧/秒，客户端每帧 {result['client_us_per_frame']} µs CPU，"
        f"收到的行 / 应收 {result['row_ratio']}"
    )


if __name__ == "__main__":
    main()
```

- [x] **Step 3: 检查**

Run: `uv run ruff format --check benchmark/client_sdk_app.py benchmark/client_sdk_cost.py && uv run ruff check benchmark/client_sdk_app.py benchmark/client_sdk_cost.py && uv run basedpyright benchmark/client_sdk_app.py benchmark/client_sdk_cost.py`
Expected: 无报错

- [x] **Step 4: 跑三档**（绑核按机器改；混合架构的笔记本绑两个不同的 P 核）

```bash
uv run python benchmark/client_sdk_cost.py --conns 100 --zones 10 --rate 50 --client-cpus 2 --server-cpus 0
uv run python benchmark/client_sdk_cost.py --conns 1000 --zones 100 --rate 100 --client-cpus 2 --server-cpus 0
uv run python benchmark/client_sdk_cost.py --conns 1000 --zones 100 --rate 400 --client-cpus 2 --server-cpus 0
```

每档最后一行是摘要，`row_ratio` 必须是 1.0。2026-12-06 原型实测（16 线程笔记本，Python 3.14.10、aiohttp 3.14.5）：

| 连接 | zone | bump/秒 | 建连/秒 | 推送帧/秒 | 每帧行数 | 客户端每帧 CPU |
|---|---|---|---|---|---|---|
| 100 | 10 | 50 | 1277 | 453 | 8.9 | 42.4 µs |
| 1000 | 100 | 100 | 872 | 997 | 9.46 | 40.0 µs |
| 1000 | 100 | 400 | 854 | 3851 | 9.8 | 33.7 µs |

（第一档那次只跑了 5 秒。）纯解码（解密 + 解压 + msgpack）每帧只有 1.3–3.3 µs，其余是 aiohttp 收帧、事件循环、合并。

- [x] **Step 5: 写 `benchmark/client_sdk_cost_result.md`**

```markdown
# Python 客户端 SDK 的开销（client_sdk_cost.py）

机器：<CPU 型号、核数>；Python <版本>、aiohttp <版本>；客户端绑 CPU <n>、服务端绑 CPU <n>（一个 worker，SQLite）。

| 连接 | zone | bump/秒 | 建连/秒 | 推送帧/秒 | 每帧行数 | 客户端每帧 CPU | row_ratio |
|---|---|---|---|---|---|---|---|
| 100 | 10 | 50 | | | | | |
| 1000 | 100 | 100 | | | | | |
| 1000 | 100 | 400 | | | | | |

- 每帧 CPU 含 aiohttp 收帧、解密、解压、解码、合并进订阅、事件循环；纯解码只占其中一小部分。
- 建连含连接、握手（两边各一次 X25519）、登录、订阅，同时在建 50 条（`--concurrency`）。
- 结论：一个核按这个开销能收多少帧 / 秒；压测时瓶颈在哪一边。
```

表里填 Step 4 的数，结论按实测写。

- [x] **Step 6: 提交**

```bash
git add benchmark/client_sdk_app.py benchmark/client_sdk_cost.py benchmark/client_sdk_cost_result.md
git commit -m "bench(client-sdk): 客户端每帧推送的 CPU 与建连速率"
```

---

### Task 9: CI

**Files:**
- Modify: `.github/workflows/ci.yml`

dev 组里的 `hetudb-client` 是 uv workspace 成员，pip 不认 `[tool.uv.sources]`：`pip install --group dev` 之前不先从路径
装上它，pip 就会去 PyPI 找同名的包。`run` 和 `api-docs-drift` 两个 job 都装 dev 组，两处都要改。

- [x] **Step 1: 改 `.github/workflows/ci.yml`**

```diff
diff --git a/.github/workflows/ci.yml b/.github/workflows/ci.yml
index aecfe5df..d8abf54a 100644
--- a/.github/workflows/ci.yml
+++ b/.github/workflows/ci.yml
@@ -28,8 +28,12 @@ jobs:
         uses: actions/setup-python@v6
         with:
           python-version: "3.14"
+      # dev 组里的 hetudb-client 是 uv workspace 成员，pip 不认 uv 的 sources：先从路径装上，
+      # 下一步装 dev 组时它已满足，pip 就不会去 PyPI 找同名的包
       - name: Install dependencies
-        run: pip install -e .
+        run: |
+          pip install -e .
+          pip install -e ClientSDK/python
       - name: Install pytest
         run: pip install --group dev
       - name: Run tests and collect coverage
@@ -39,6 +43,9 @@ jobs:
           echo "PYTHONPATH=$PYTHONPATH"
           mkdir -p ./logs
           pytest -n 4 --cov-config=.coveragerc --cov=hetu tests/ ${{ env.CODECOV_ATS_TESTS }}
+      # Python 客户端 SDK 自己的单元测试：用它自己的 pytest 配置（根配置的 norecursedirs 排除了 ClientSDK）
+      - name: Run client SDK tests
+        run: pytest -c ClientSDK/python/pyproject.toml ClientSDK/python/tests
       - name: Upload coverage to Codecov
         uses: codecov/codecov-action@v5
         with:
@@ -64,6 +71,7 @@ jobs:
       - name: Install dependencies
         run: |
           pip install -e .
+          pip install -e ClientSDK/python
           pip install --group dev
       - name: Regenerate API docs
         run: python scripts/gen_api_docs.py
```

- [x] **Step 2: 验证**

Run: `uv run python -c "import yaml; d = yaml.safe_load(open('.github/workflows/ci.yml')); print([s['name'] for s in d['jobs']['run']['steps']])"`
Expected: 列表里 `Run client SDK tests` 紧跟在 `Run tests and collect coverage` 之后

pip 的安装顺序可以在本地用一个新 venv 照着走一遍（2026-12-06 用 pip 26.3 验过：第二步 `--no-index` 也装得上，说明不碰
PyPI）：

```bash
uv venv --python 3.14 --seed /tmp/pipcheck
/tmp/pipcheck/bin/pip install -e ClientSDK/python
mkdir -p /tmp/pipcheck/proj && cd /tmp/pipcheck/proj
printf '[project]\nname = "x"\nversion = "0"\n\n[dependency-groups]\ndev = ["hetudb-client"]\n' > pyproject.toml
/tmp/pipcheck/bin/pip install --no-index --group dev   # 只有一个 hetudb-client 的 dev 组
```

- [x] **Step 3: 提交**

```bash
git add .github/workflows/ci.yml
git commit -m "ci(client-sdk): 装 dev 组之前先装 ClientSDK/python，跑它的单元测试"
```

---

### Task 10: 文档与 skill

**Files:**
- Modify: `ClientSDK/python/README.md`（写全）
- Create: `ClientSDK/python/CLAUDE.md`
- Create: `docs/zh/python-client.md`、`docs/en/python-client.md`
- Modify: `docs/zh/unity-client.md`、`docs/en/unity-client.md`、`docs/zh/advanced.md`、`docs/en/advanced.md`（front matter 的 prev / next）
- Modify: `hetu/llms.txt`
- Create: `hetu/skills/hetu-python-client/SKILL.md`
- Modify: `AGENTS.md`

- [x] **Step 1: `ClientSDK/python/README.md`**

````markdown
# hetudb-client

河图（HeTu）的 Python 客户端：asyncio + aiohttp，一个进程开多条连接。用于压测机器人、工具脚本和测试。语义同 Unity /
C# SDK 的连接层（`HeTuClientBase`）；首期没有自动重连（会话层）。

## 安装

在 HeTu 仓库里已经是 uv workspace 成员。别的项目用路径依赖：

```toml
[project]
dependencies = ["hetudb-client"]

[tool.uv.sources]
hetudb-client = { path = "../HeTu/ClientSDK/python", editable = true }
```

## 用法

```python
import asyncio

import hetu_client


async def main():
    async with hetu_client.connect("ws://127.0.0.1:2466/hetu/server1", auth_key="secret") as c:
        await c.call_system("login", 7)
        rows = await c.watch_range("Item", "owner", 7, 7, 50)
        await c.call_system_await_push("pick_up", 42)  # 返回时，这次调用引起的推送已经到了
        print(rows.rows)


asyncio.run(main())
```

- 层的种类和顺序要和服务端 `config.yml` 的 `PACKET_LAYERS` 一致。缺省是 jsonb、zlib、crypto（同服务端缺省）；服务端配了
  别的，用 `layers_from_config(...)` 或自己传 `layers=`。首期只支持这三层。
- 服务端 crypto 层配了 `auth_key` 时，`connect(..., auth_key=...)` 必填。
- System 返回 `ResponseToClient` 时，`call_system` 拿到它的内容；返回别的时拿到 `"ok"`。
- 订阅句柄用完 `dispose()`。同一条连接上的同一个订阅共用一份数据，最后一个句柄放掉才退订。
- 异常：`CallRejected`（rej，连接保持）、`CallFailed`（只在服务端 DEBUG 下）、`ConnectionClosed`（看 `code`：4001 被顶号、
  4002 被拒是终态，别自动重连）、`HandshakeError` / `ConnectRefused`（HTTP 429 等）、`TimeoutError`。TCP 连不上、DNS
  解析失败是 aiohttp 的异常（`OSError` 的子类），原样抛出。
- 参数要能被 msgpack 编码：numpy 标量先转成 `int` / `float`。

## 一个进程开很多连接

```python
import aiohttp
import hetu_client

connector = aiohttp.TCPConnector(limit=0)
async with aiohttp.ClientSession(connector=connector) as http:
    clients = [await hetu_client.connect(url, session=http) for _ in range(1000)]
```

共用的 `ClientSession` 一定要 `limit=0`：aiohttp 缺省每个 session 最多 100 条连接，WebSocket 也占名额，满了之后新连接
一直等到超时。不传 `session` 时每条连接自己建一个。

压测钩子：`connect(..., observer=...)` 传一个 `hetu_client.Observer` 的子类（每次发送、回复、推送、断开各回调一次）；
`frames_sent / bytes_sent / frames_received / bytes_received` 是总量。

协议和行为的完整说明见 HeTu 的 `docs/superpowers/specs/2026-12-06-python-client-sdk-design.md`，文档见
`docs/zh/python-client.md`。
````

- [x] **Step 2: `ClientSDK/python/CLAUDE.md`**

````markdown
# CLAUDE.md

本目录是河图的 Python 客户端 SDK（发行包 `hetudb-client`，导入名 `hetu_client`）。

## 规矩

- **协议和服务端同一个提交改。** `src/hetu_client/pipeline.py` 和服务端的 `hetu/server/pipeline/` 逐字节对应（握手、
  编解码），`client.py` 的消息约定和 `hetu/server/receiver.py`、`websocket.py` 一致。服务端改了，这里和 C# SDK 一起改；
  HeTu 根目录的 `tests/test_client_sdk_pipeline.py`、`tests/test_client_sdk_ws.py` 会当场红。
- 不 import `hetu`（`tests/test_pipeline.py` 守着），依赖只有 aiohttp、msgspec、cryptography。
- 语义对齐 C# 的 `HeTuClientBase`（`ClientSDK/unity/CLAUDE.md` 有总结）：回复按顺序对应、超时不撤位置、共享核心 +
  句柄、有 sub 在途时不发 unsub。改这些规则之前先看 C# 那边为什么这么做。
- 公开 API 的 docstring 中英双语。

## 测试

```bash
uv run pytest -c ClientSDK/python/pyproject.toml ClientSDK/python/tests    # 单元测试，不连服务器
uv run pytest tests/test_client_sdk_pipeline.py tests/test_client_sdk_ws.py  # 交叉 + 端到端（Redis 要 Docker）
```

在 HeTu 根目录跑。根目录的 pytest 配置排除了 `ClientSDK`，单元测试要用 `-c` 指向本包的配置。
````

- [x] **Step 3: 文档页 `docs/zh/python-client.md` 与 `docs/en/python-client.md`**

front matter（英文版的 title / description 用英文）：

```yaml
---
title: "Python 客户端 SDK"
description: "用 Python 连 HeTu 服务器：一个进程开多条连接的 asyncio 客户端，给压测机器人、工具脚本和测试用。"
type: docs
weight: 36
prev: unity-client
next: advanced
---
```

两种语言的 `unity-client.md` 把 `next: advanced` 改成 `next: python-client`，`advanced.md` 把 `prev: unity-client` 改成
`prev: python-client`。

正文结构照 `unity-client.md`，例子用 README 那几段：

1. 安装（路径依赖）；
2. 连接与握手：层要和 `PACKET_LAYERS` 对上、`auth_key`、`async with`；
3. 调用：三种结果、`ResponseToClient` 与 `"ok"`、等推送的调用、`timeout`（超时不撤回复队列的位置）；
4. 订阅：`watch_row` / `watch_range` / `watch_table`，`rows` / `data`、事件回调、`wait_for`、`force`、`dispose` 与共用；
5. 断开与关闭码：哪些是终态（4000–4999）、`wait_closed`；
6. 一个进程开很多连接：共用 session 与 `limit=0`；
7. 压测钩子；
8. 首期没有的：自动重连（会话层）、brotli / zstd 层。

- [x] **Step 4: `hetu/llms.txt` 的 `## Client SDK` 下，Unity 那一条之后加一条**

```markdown
- [Python Client SDK](https://raw.githubusercontent.com/Heerozh/HeTu/main/docs/en/python-client.md): `hetudb-client`（`ClientSDK/python`，导入名 `hetu_client`）：asyncio + aiohttp，一个进程开多条连接，给压测机器人、工具脚本和测试用；`connect`、`call_system` / `call_system_await_push`、`watch_row` / `watch_range` / `watch_table`、关闭码与异常、`Observer` 压测钩子；共用 `ClientSession` 要 `TCPConnector(limit=0)`
```

- [x] **Step 5: skill `hetu/skills/hetu-python-client/SKILL.md`**

格式同 `hetu/skills/hetu-csharp-client/SKILL.md`（英文）。frontmatter：

```yaml
---
name: hetu-python-client
description: Use when writing a Python client for a HeTu (河图) server — load-test bots, tool scripts or tests that connect over WebSocket with hetu_client (connect, call_system, watch_row / watch_range), open many connections in one process, or hook an Observer for latency and traffic stats.
---
```

正文：连接（层与 `auth_key`）、调用与三种异常、订阅与 `dispose` / `wait_for`、关闭码里哪些别重连、`Observer`，以及这几个坑：

- System 返回普通值时回 `"ok"`，只有 `ResponseToClient` 才回内容；
- `watch_row` 没有匹配返回 None，之后建出来也不会自动订上；要订可能还没建的行，用 `force=True` 的单值 `watch_range`；
- 共用 `ClientSession` 要 `TCPConnector(limit=0)`，不然第 101 条连接卡到超时；
- 同一 IP 的匿名连接数上限、收发限额超了是 429 / 4002，SDK 不替你限速；
- numpy 标量要先转成 `int` / `float`。

`pyproject.toml` 的 package-data 已经含 `skills/*/*`，不用改。

- [x] **Step 6: `AGENTS.md`**

- Data Flow 图第一行 `Client (Unity/JS/C#)` 改成 `Client (Unity/JS/C#/Python)`；
- `## Module Map` 的表格之后加一段：

```markdown
客户端 SDK 不在 `hetu/` 里：Unity / C# 在 `ClientSDK/unity/`（headless 版在 `ClientSDK/csharp/`），Python 在
`ClientSDK/python/`（独立包 `hetudb-client`，见它的 CLAUDE.md）。
```

- `## Rule` 末尾加一条：

```markdown
- 改 `hetu/server/pipeline/` 的握手 / 编解码，或 `receiver.py` / `websocket.py` 的消息约定时，C#（`ClientSDK/unity`）和
  Python（`ClientSDK/python`）两个客户端 SDK 同一个提交跟着改；`tests/test_client_sdk_*.py` 会当场红。
```

- [x] **Step 7: 提交**

```bash
git add ClientSDK/python/README.md ClientSDK/python/CLAUDE.md docs/zh docs/en hetu/llms.txt hetu/skills/hetu-python-client AGENTS.md
git commit -m "docs(client-sdk): README、CLAUDE.md、中英文文档页、skill，AGENTS.md 写明协议改动两个 SDK 一起改"
```

---

### Task 11（游戏仓库 `ssw_re_server`）: grindsim 机器人换成 `hetu_client`

**Files:**
- Modify: `tools/grindsim/pyproject.toml`
- Modify: `tools/grindsim/src/grindsim/stack/bots.py`
- Modify: `uv.lock`

在游戏仓库开分支做，单独提交。路径依赖指向本机的 `../HeTu`，HeTu 那边要已经有 `ClientSDK/python`（Task 1–4）。

改法要点（diff 在 Step 3）：

- 删掉手写的 `Conn`（握手、读循环、按序对应回复）。观战连接 `spectate()` 走战斗网关的另一套协议，不动。
- `Stats` 继承 `hetu_client.Observer`，推送帧数、收到的字节由钩子数；非正常断开（不是 1000 / 1001）由 `on_closed` 记进
  `closed`，同原来读循环记的异常。
- RPC 延迟**照旧在机器人里**围着 `call_system` 计时（`rpc()`）：rej 也算拿到了回复，超时、断开往外抛、不记，和原来手写
  的连接一样，之前几轮压测的数能直接比。被 rej 时 `order_errors` 记 `"<System>: <code>"`；原来记的是 System 名（rej 帧的
  第二个元素），只有这一处读数的含义变了。
- 订阅改用 `watch_range`（`desc=False`、`force=True`，同原来的 `sub`），句柄不留，连接关了才退订。
- 全部 Round 连接共用一个 `aiohttp.ClientSession(connector=TCPConnector(limit=0))`。

- [x] **Step 1: 开分支，看一眼工作区**

```bash
git switch -c feat/grindsim-hetu-client
git status --short
```

`uv.lock` 要是本来就有没提交的改动，先弄清楚是什么；Step 6 提交时 `uv.lock` 里只能有这次的改动。

- [x] **Step 2: 依赖**

`tools/grindsim/pyproject.toml`：`dependencies` 加 `"hetudb-client",`（按字母序，放在 `"numpy>=2.5.5",` 之前）；
`[tool.uv.sources]` 加一行（同仓库里 `hetudb` 的写法）：

```toml
hetudb-client = { path = "../../../HeTu/ClientSDK/python", editable = true }
```

Run: `uv lock && uv sync`
Expected: 装上 `hetudb-client`

- [x] **Step 3: `bots.py`**

```diff
--- a/tools/grindsim/src/grindsim/stack/bots.py
+++ b/tools/grindsim/src/grindsim/stack/bots.py
@@ -1,7 +1,7 @@
 """机器人：一个玩家一条 Round 连接 + 一条观战连接，登录、订阅、下令都照真客户端。
 
 全部玩家登录、订阅完才开打：写 `ready.<i>`，等 `go`。结束时写 `bots.<i>.json`。订阅表抄自客户端的各个 Watch（`Round/Fleets/FleetWatch.cs` 等），
-只是不解析推送的内容，只数帧和字节；观战帧不解码。
+只是不解析推送的内容，只数帧和字节；观战帧不解码。Round 连接用 HeTu 的 Python 客户端 SDK（hetu_client）。
 """
 
 from __future__ import annotations
@@ -9,8 +9,6 @@
 import argparse
 import asyncio
 import collections
-import hashlib
-import hmac
 import json
 import os
 import random
@@ -19,14 +17,15 @@
 from pathlib import Path
 from typing import Any
 
+import aiohttp
+import hetu_client
 import msgpack
-from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey
-from hetu.server import pipeline
 from ssw_shared.items import ITEM_SCAN_LIMIT
 from ssw_shared.ticket import sign_ticket
 from websockets.asyncio.client import connect
 
 LOGINS_AT_ONCE = 8
+CALL_TIMEOUT_S = 60.0
 STEADY_AFTER_S = 45.0  # 开场全员同时下令之后才算稳态延迟
 # limit 都不能超过 round config.yml 的 MAX_RANGE_LIMIT：超了服务端按非法操作断开（4002），不是截断。
 # Item / Fitting 同客户端的 ItemWatch：vault.item_watch_limit（= ITEM_SCAN_LIMIT）与 vault.components（出厂 200）
@@ -48,7 +47,9 @@
 )
 
 
-class Stats:
+class Stats(hetu_client.Observer):
+    """一个机器人进程的统计。推送帧数、收到的字节由 hetu_client 的钩子数（全部连接共用一个）"""
+
     def __init__(self) -> None:
         self.rpc: dict[str, list[float]] = collections.defaultdict(list)
         self.steady: dict[str, list[float]] = collections.defaultdict(list)  # 开场之后
@@ -60,69 +61,46 @@
         self.spec_bytes = 0
         self.closed: collections.Counter = collections.Counter()
 
+    def record(self, name: str, seconds: float) -> None:
+        self.rpc[name].append(seconds)
+        if self.steady_after and time.monotonic() > self.steady_after:
+            self.steady[name].append(seconds)
+
+    def on_replied(
+        self, kind: str, target: str, outcome: str, seconds: float, nbytes: int
+    ) -> None:
+        self.bytes += nbytes
+
+    def on_pushed(self, component: str, sub_id: str, rows: int, nbytes: int) -> None:
+        self.frames += 1
+        self.bytes += nbytes
+
+    def on_closed(self, code: int) -> None:
+        # 同原来读循环记的异常断开：正常关闭（1000 / 1001）不记
+        if code not in (1000, 1001):
+            self.closed[f"ConnectionClosed {code}"] += 1
+
+
+async def rpc(client: hetu_client.HeTuClient, s: Stats, name: str, *args: Any) -> Any:
+    """
+    调一次 System，记从发出到拿到回复的时间。同原来手写的连接：rej 也算拿到了回复（记进 errors，返回
+    None），超时、断开往外抛、不记
+    """
+    t0 = time.perf_counter()
+    try:
+        got = await client.call_system(name, *args, timeout=CALL_TIMEOUT_S)
+    except hetu_client.CallRejected as e:
+        s.errors[f"{name}: {e.code}"] += 1
+        got = None
+    s.record(name, time.perf_counter() - t0)
+    return got
 
-class Conn:
-    """一条 HeTu WebSocket：jsonb + zlib + crypto，同 Round 的 PACKET_LAYERS。"""
-
-    def __init__(self, ws: Any, stats: Stats) -> None:
-        self.ws = ws
-        self.stats = stats
-        self.pending: collections.deque = collections.deque()
-        self.pipe = pipeline.MessagePipeline()
-        self.pipe.add_layer(pipeline.JSONBinaryLayer())
-        self.pipe.add_layer(pipeline.ZlibLayer(level=1))
-        self.crypto = pipeline.CryptoLayer()
-        self.pipe.add_layer(self.crypto)
-        self.ctx: Any = None
-
-    async def handshake(self, auth_key: str) -> None:
-        private = X25519PrivateKey.generate()
-        hello = b"H2A1" + private.public_key().public_bytes_raw() + os.urandom(24)
-        hello += hmac.new(auth_key.encode(), hello, hashlib.sha256).digest()
-        msg: list = [b""] * self.pipe.num_handshake_layers
-        msg[-1] = hello
-        await self.ws.send(self.pipe.encode(None, msg))
-        peer = self.pipe.decode(None, await self.ws.recv())
-        ctx, _ = self.pipe.handshake(peer)
-        ctx[-1] = self.crypto.client_handshake(private.private_bytes_raw(), peer[-1])
-        self.ctx = ctx
-
-    async def reader(self) -> None:
-        """RPC 和订阅的回复按发送次序回来；`updt` 是推送。"""
-        try:
-            async for raw in self.ws:
-                self.stats.bytes += len(raw)
-                msg = self.pipe.decode(self.ctx, raw)
-                if msg[0] == "updt":
-                    self.stats.frames += 1
-                elif self.pending:
-                    fut = self.pending.popleft()
-                    if not fut.done():
-                        fut.set_result(msg)
-        except Exception as e:  # noqa: BLE001  # 只记原因
-            self.stats.closed[type(e).__name__] += 1
-        finally:
-            for fut in self.pending:
-                if not fut.done():
-                    fut.set_exception(ConnectionError("连接断了"))
-
-    async def call(self, msg: list, timeout: float = 60.0) -> Any:
-        fut = asyncio.get_running_loop().create_future()
-        self.pending.append(fut)
-        await self.ws.send(self.pipe.encode(self.ctx, msg))
-        return await asyncio.wait_for(fut, timeout)
-
-    async def rpc(self, name: str, *args: Any) -> Any:
-        t0 = time.perf_counter()
-        got = await self.call(["rpc", name, *args])
-        dt = time.perf_counter() - t0
-        self.stats.rpc[name].append(dt)
-        if self.stats.steady_after and time.monotonic() > self.stats.steady_after:
-            self.stats.steady[name].append(dt)
-        return got[1]
 
-    async def sub(self, comp: str, index: str, value: Any, limit: int) -> None:
-        await self.call(["sub", comp, "range", index, value, value, limit, False, True])
+async def watch(
+    client: hetu_client.HeTuClient, comp: str, index: str, value: Any, limit: int
+) -> None:
+    """同客户端的 WatchRange：value 单值的 range。句柄不留，连接关了才退订"""
+    await client.watch_range(comp, index, value, value, limit, timeout=CALL_TIMEOUT_S)
 
 
 async def spectate(
@@ -142,13 +120,20 @@
 
 
 async def orders(
-    conn: Conn, p: dict, cfg: Any, s: Stats, rng: random.Random, stop
+    client: hetu_client.HeTuClient,
+    p: dict,
+    cfg: Any,
+    s: Stats,
+    rng: random.Random,
+    stop,
 ) -> None:
     """先把全部舰队钉给对手，之后按 APM 重下（同 fieldbench 的操作流）。"""
 
     async def order(fid: int, enemy: int) -> None:
-        got = await conn.rpc("fleet_order", fid, "attack_target", {"fleet": enemy})
-        if not (isinstance(got, dict) and got.get("ok")):
+        got = await rpc(
+            client, s, "fleet_order", fid, "attack_target", {"fleet": enemy}
+        )
+        if got is not None and not (isinstance(got, dict) and got.get("ok")):
             err = got.get("error") if isinstance(got, dict) else got
             s.errors[str(err)] += 1
 
@@ -163,41 +148,49 @@
             await order(fid, enemy)
             await asyncio.sleep(gap)
         else:
-            await conn.rpc("battle_ticket")  # 不下令也要保活（闲置 2 分钟算断线）
+            await rpc(client, s, "battle_ticket")  # 不下令也要保活（闲置 2 分钟算断线）
             await asyncio.sleep(30.0)
 
 
 async def bot(
-    p: dict, cfg: Any, s: Stats, gate: asyncio.Semaphore, up: list, go, stop
+    p: dict,
+    cfg: Any,
+    s: Stats,
+    http: aiohttp.ClientSession,
+    gate: asyncio.Semaphore,
+    up: list,
+    go,
+    stop,
 ) -> None:
     uid = int(p["uid"])
     rng = random.Random(uid)
     try:
         async with gate:
-            ws = await connect(
-                cfg.round_url, compression=None, max_size=None, open_timeout=120
+            # 握手同 Round 的 PACKET_LAYERS（jsonb + zlib + crypto），auth_key 签 hello
+            client = await hetu_client.connect(
+                cfg.round_url,
+                auth_key=cfg.secret,
+                session=http,
+                observer=s,
+                connect_timeout=120.0,
             )
-            conn = Conn(ws, s)
-            await conn.handshake(cfg.secret)
-            task = asyncio.create_task(conn.reader())
             token = sign_ticket(cfg.secret, uid=uid, instance=cfg.instance, ttl=7200.0)
-            got = await conn.rpc("login", token)
-            assert got.get("ok"), got
+            got = await rpc(client, s, "login", token)
+            assert isinstance(got, dict) and got.get("ok"), got
             for comp, limit in OWNED:
-                await conn.sub(comp, "owner", uid, limit)
+                await watch(client, comp, "owner", uid, limit)
             if not os.environ.get("STACK_NO_SIM_SUB"):
-                await conn.sub("BattleSim", "system_id", cfg.system, 1)
-            await conn.sub("PlanetPublic", "system_id", cfg.system, 32)
+                await watch(client, "BattleSim", "system_id", cfg.system, 1)
+            await watch(client, "PlanetPublic", "system_id", cfg.system, 32)
         up.append(uid)
         await go.wait()
-        tasks = [orders(conn, p, cfg, s, rng, stop)]
+        tasks = [orders(client, p, cfg, s, rng, stop)]
         if cfg.spectate:
             tasks.append(
                 spectate(cfg.battle_url, got["battle"]["ticket"], cfg.system, s, stop)
             )
         await asyncio.gather(*tasks)
-        await ws.close()
-        await task
+        await client.close()
     except Exception as e:  # noqa: BLE001  # 记下来，别的机器人接着跑
         s.closed[f"{type(e).__name__}: {str(e)[:60]}"] += 1
 
@@ -211,7 +204,12 @@
     asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
     up: list = []
     gate = asyncio.Semaphore(LOGINS_AT_ONCE)
-    tasks = [asyncio.create_task(bot(p, cfg, s, gate, up, go, stop)) for p in mine]
+    # Round 连接共用一个 ClientSession。aiohttp 缺省一个 session 最多 100 条连接（WebSocket 也算），
+    # 超出的连接一直等到超时：limit=0 不设上限
+    http = aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0))
+    tasks = [
+        asyncio.create_task(bot(p, cfg, s, http, gate, up, go, stop)) for p in mine
+    ]
     while len(up) + sum(s.closed.values()) < len(mine):
         await asyncio.sleep(0.2)
     (cfg.work / f"ready.{cfg.index}").write_text(str(len(up)), "utf-8")
```

- [x] **Step 4: 检查**

Run: `uv run ruff check tools/grindsim/src/grindsim/stack/bots.py && uv run ruff format tools/grindsim/src/grindsim/stack/bots.py`
Expected: 无报错，文件不再被改。本仓库的规矩是改完跑 `uv run ruff check .` / `uv run ruff format .`，但仓库里原本就有
别的文件没过（2026-12-06：57 条可修、1 个文件没格式化），那些不在这个提交里动

Run: `uv run basedpyright tools/grindsim/src/grindsim/stack/bots.py`
Expected: 只剩 `spectate()` 里原有的 2 条（`msgpack.packb` 的返回值标注是 `bytes | None`）。改之前是 5 条，`Conn`
那 3 条跟着删掉了

Run: `uv run pytest tools/grindsim/tests/test_grindsim_stack_bots.py -q`
Expected: `1 passed`

- [x] **Step 5: 真实栈冒烟**（要 Docker，用 dev-classic 的世界：先 `uv run dev` 生成过）

```bash
uv run python -m grindsim.stack.run --work /tmp/stack-sdk --players 20 --seconds 90 --bot-procs 2 > /tmp/stack-sdk.log 2>&1
tail -80 /tmp/stack-sdk.log
```

Expected（结尾打印的汇总 JSON）：`bots_up` = 20；`closed` 是 `{}`；`login.n` = 20；`steady_rpc` 里有 `fleet_order`
（稳态从开打 45 秒后算起）；`order_errors` 没有新冒出来的种类。`push.frames_per_s_per_bot` 和换之前同参数跑的一轮
（`git stash` 之后再跑一次）在同一个量级。输出写文件、别接管道（README：孤儿进程握着管道时 `timeout` 不管用）。

- [x] **Step 6: 提交（游戏仓库）**

```bash
git add tools/grindsim/pyproject.toml tools/grindsim/src/grindsim/stack/bots.py uv.lock
git commit -m "refactor(grindsim): 真实栈机器人换成 HeTu 的 Python 客户端 SDK（hetu_client），去掉手写握手"
```

---

### Task 12: 全量验证与收尾

- [x] **Step 1: HeTu 全套**

Run: `uv run pytest -n 8 tests/ && uv run pytest -c ClientSDK/python/pyproject.toml ClientSDK/python/tests`
Expected: 全过。并行时订阅推送一类时序敏感的用例偶尔会抖（AGENTS.md），用 `--lf` 重跑确认

- [x] **Step 2: 本计划动过的文件过检查**

```bash
FILES="ClientSDK/python tests/test_client_sdk_pipeline.py tests/test_client_sdk_ws.py tests/fixtures/server_harness.py benchmark/client_sdk_app.py benchmark/client_sdk_cost.py benchmark/ya_hetu_rpc.py benchmark/connect_storm.py benchmark/sub_budget_ws.py benchmark/sub_scenarios_ws.py"
uv run ruff check $FILES && uv run ruff format --check $FILES && uv run basedpyright $FILES
```

Expected: 无报错

- [x] **Step 3: spec 收尾**：状态行改成「已实现」，§15 验收标准逐条注明结果，benchmark 的实测数写进 §9.4

- [x] **Step 4: 在下面的「实施记录」里记下每个 Task 的提交号、偏离计划的地方，提交**

```bash
git add docs/superpowers
git commit -m "docs(client-sdk): spec 改为已实现，实施记录"
```

## 实施记录

### 提交

| Task | 提交 | 偏离计划 |
|---|---|---|
| 1 | ccb0cbd8 | 无。`uv sync` 顺带把本地 venv 里落后于锁文件的 ruff、tornado 对齐到锁定的版本（锁文件只多了 hetudb-client） |
| 2 | f78c8778 | 无 |
| 3 | 282a4684 | 无 |
| 4 | 8055fcb3 | 无 |
| 5 | 9b3b3a84 | 无 |
| 6 | aff5f393 | 对照时查出 5 处和 C# 不一致，改了实现（下一节）；单元测试 50 → 108 条，端到端 8 → 9 条（× 2 个后端） |
| 7 | f5d125af | 无。harness 那组 158 → 158 passed；冒烟四个都跑了：`sub_budget_ws`（subscribe_s 0.2、delivered_ps 140、lat_p50_ms 104.9）、`connect_storm`（20 条全连上、稳态 0 错误）、`sub_scenarios_ws` 的 item（含 rpcs）与 chat（0 错误、无缺行）、`ya_hetu_rpc` 的 hello_world 与 get_then_update。`connect_storm` 要 `--workers` ≥ 2（单 worker 时服务器不起子进程，脚本里找 worker 的断言不成立，原本如此）。计划外查到的手写握手见下节 |
| 8 | 18cbe66f | 实测和原型几乎一样（每帧 33.2–42.8 µs、建连 857–1097 条/秒，row_ratio 都是 1.0）。和服务端每帧的开销（sub_scenarios_result.md：17–19 µs）一比，客户端收一帧大约贵一倍，spec §9.4 "压测时瓶颈在服务端"的说法不对，改正，结果文档的结论照实测写 |
| 9 | 514b82f5 | 无。照 Step 2 用全新的 pip venv 走了一遍安装顺序（dev 组 `--no-index` 装得上），并在那个 venv 里跑 CI 的测试命令：108 passed |
| 10 | 12b6f0c7 | README 多一条本地校验（Task 6 改的规则）；`hetu/skills/building-on-hetu/SKILL.md` 加了指向新 skill 和文档页的两处（计划没列，不加的话总索引里找不到 Python 客户端）；AGENTS.md 的数据流图第一行变长，下面几行整体右移 7 列保持对齐；Rule 末尾的新条目前加了"协议约束："引导句，免得落在 Redis 那组条目下面 |
| 11 | 游戏仓库 b78b11b5（seed 修复）、33a27d28；HeTu 47f05d2c（SDK 修复） | 真实栈冒烟查出两处：① 游戏仓库 `stack/seed.py` 核对免战调 `LocalApp.call_system` 没加 `raw=True`，普通返回值被换成 `"ok"`，seed 一律报"在免战"，真实栈从 11-23 加核对起就跑不起来（单独提交）；② SDK 主动 `close()` 被报成 1006（aiohttp 先让卡着的 receive 返回、那时还没有 close 码），机器人的 `closed` 因此记了 1006。HeTu 修复单独提交（`_closing` 标记 + 假传输照 aiohttp 的顺序关闭 + 端到端用例），spec §6.4 写明 |
| 12 | 本提交 | README、两个文档页、skill 里超过 88 列的例子改写了一遍：ruff 会格式化 markdown 里的 Python 代码块（计划的检查范围 `ClientSDK/python` 含 README），硬折出来的写法难看，改成本来就在 88 列以内的写法。HeTu 全套 4134 passed、6 skipped（`uv run pytest -n 8 tests/`，约 4 分钟）；客户端单元测试 108 passed；本计划动过的文件 ruff / basedpyright 无报错。spec 改为已实现，§15 逐条写了结果 |

### Task 7：计划外查到的手写握手（收尾时定为不迁）

- `tests/test_supervisor.py` 的 `_call`、`tests/test_server_signals.py` 的 `_login`、`tests/test_discovery_registry.py` 的
  `connect_and_handshake`：借服务端的 `MessagePipeline` + `JSONBinaryLayer` 做只有 jsonb 层的握手。它们测的是服务端
  的生命周期（supervisor、关服信号、服务发现），要拿裸的 ws 看断开码。计划的盘点漏了；换成 hetu_client 要连带改调用
  处的收发和断开码断言（共 9 处调用）。收尾时评估后定为不迁，理由见 spec §10；评估时顺带实测了服务器被 SIGKILL /
  SIGINT 时 SDK 报的断开码（spec §6.4）。
- `benchmark/ya_hetu_pubsub.py`：不握手，发的还是旧的 `query` 订阅，早就连不上现在的服务器，和这次无关。

### 收尾后：登录延迟变高的排查

Task 11 冒烟里新版机器人的登录延迟比换之前高。排查结论写在 spec §10：不是 SDK 慢，时间全在服务端排队；新版机器人
import 更轻，两个进程几乎同时起跑，16 个登录一起到，旧版两个进程常常错开十几到几十毫秒；共用监听 socket 让同时到的
连接大半落进同一个 worker，又放大了一层。排查用的是带测量的 `bots.py` 副本（把登录拆成写出前 / 写出到回复解码 /
之后，加事件循环卡顿监视）、运行时用 `ss -tnp` 采样每条连接属于哪个 worker、按 `perf_counter`（全系统的
CLOCK_MONOTONIC）把两个进程的时刻对齐；都没进仓库。

### 收尾后：PR #257 的 CI

- 第一次 CI（`pytest -n 4 --cov=hetu tests/`）挂了 `test_many_connections_in_one_loop[sqlite]`：第 1004 号连接的
  `call_system_await_push` 返回时，它的区间订阅还是空的；Redis 那一遍和本机都过。本机绑一个核、同核再放占满 CPU
  的进程、开覆盖率都没复现出来（120 条连接 0.75–1.2 秒跑完）。等推送是尽力而为：设计稿
  `2026-10-10-rpcs-sync` §6 写明通知晚于栅栏才进队列时 sync 可能先于推送。这个用例让服务端和 120 个客户端挤在
  一个事件循环里，`RLSComp.owner` 没声明 `point_sub`，每次写入叫醒全部 120 个订阅重读；SQLite 的通知靠轮询，
  栅栏只等固定的 g，按 §6 推断是轮询晚于栅栏（没直接验证）。用例测的是连接数，改成限时等推送到达；返回时已经
  合并的保证由 `test_await_push_events_fire_before_return` 测。`call_system_await_push` 的 docstring 和 skill
  补上"尽力而为"（中英文档页本来就有）。
- 同一份 CI 日志里还有一条 `Future exception was never retrieved: ConnectionClosed(1006)`（用例失败后拆连接时）：
  写 socket 失败时调用方直接拿到异常，登记的等待者留在回复队列里，读循环收尾时往它的 future 塞了异常、没人取。
  改成写失败时撤掉这个 future（位置照旧留着），单元测试 `test_send_failure_leaves_no_unretrieved_exception`
  守着（改之前红）。

### Task 6：对照 C# 改的行为

1. 分组值的键不能是空串、不能含 `=`（不可能是列名）；数要放得进 64 位整数（−2^63 ≤ x < 2^64）。之前照样发出去，
   服务端按分组值不合法以 4002 断开。
2. 按 `id` 订阅带分组值，本地就抛 ValueError。之前发出去，服务端以 4002 断开（`按 id 订阅不能给分组值`）。
3. 查询键里的数不分类型：`True` 与 `1`、`3` 与 `3.0`、`-0.0` 与 `0` 是同一个键。之前按类型名区分，数据没错（回复按
   sub_id 归并），只是多发一次订阅。
4. 分组值收 bytearray / memoryview（拷成 bytes），同 C# 收 `byte[]`。
5. 握手的两帧算进 `frames_* / bytes_*`：C# 的 `ReceivedFrames` 也算握手回复，第二期的探活靠它。

另外 spec §6.3 改正了"单列查询的键能拼得和服务端 sub_id 一样"的旧说法（实现用的是自己的元组键），§6.6 写明计数
含握手的两帧。

### Task 6：C# 用例对照表

Unity 的在 `ClientSDK/unity/cn.hetudb.clientsdk/Tests/Editor/`，headless 的在 `ClientSDK/csharp/HeTu.Client.Tests/`。
Python 一列里 `calls::` / `subs::` / `connect::` 指 `ClientSDK/python/tests/` 下的 `test_calls.py` /
`test_subscriptions.py` / `test_connect.py`，`ws::` 指 `tests/test_client_sdk_ws.py`。

共 112 条（Unity 与 headless 同名的两份算一条）：76 条有对应的 Python 用例，24 条属第二期（会话层的重连、恢复、
Rebind、探活），12 条不适用。

**SubscriptionHandleTest.cs**（25）

| C# 用例 | Python 用例 | 说明 |
|---|---|---|
| WatchRow_SameRowTwice_EachCallerGetsOwnHandle | subs::test_same_query_shares_one_core_and_unsubscribes_with_the_last_handle | |
| WatchRow_DisposeOneHandle_OtherKeepsUpdating | 同上 | |
| WatchRow_DisposeLastHandle_SendsSingleUnsub | 同上；subs::test_disposed_handle_stops_only_its_own_events | 重复 dispose 也只发一次 |
| WatchRow_DisposedHandle_CompletesOnlyItsOwnSubject | subs::test_disposed_handle_stops_only_its_own_events | Subject 完成对应句柄 `closed`、不再回调 |
| WatchRow_ByOtherIndex_ResolvingToWatchedRow_GetsOwnHandle | subs::test_watch_by_other_index_merges_into_the_existing_core_by_reply_sub_id | |
| WatchRow_HandlerThrows_OtherHandleStillNotified | subs::test_callback_errors_do_not_affect_other_handles | |
| WatchRange_DisposeOneHandle_OtherKeepsReceivingRowChanges | subs::test_one_index_handle_disposed_the_other_keeps_updating[range] | |
| WatchRange_LaterHandle_SeesCurrentRowsAndCanObserveThem | subs::test_later_range_handle_sees_the_current_rows | C# 的 ObserveAdd 订阅时重放已有的行；Python 读 `rows`，事件只报之后的变化 |
| WatchRange_TwoInFlight_ShareOneRemote | subs::test_identical_watches_in_flight_share_one_core | |
| WatchRange_ServerSubIdFormattedDifferently_SecondWatchNotSent | subs::test_one_index_handle_disposed_the_other_keeps_updating | 第二次不发 sub；Python 不预测服务端的 sub_id，不受格式影响 |
| WatchRange_UnsubscribeDropsKeyMapping | subs::test_unsubscribe_drops_the_key_mapping | |
| WatchTable_DisposeOneHandle_OtherKeepsUpdating | subs::test_one_index_handle_disposed_the_other_keeps_updating[table] | |
| HandleFromPreviousConnection_DisposeKeepsNewSubscription | — | 第二期（重连）。首期一个 HeTuClient 就是一条连接；断开后放掉句柄什么也不发见 subs::test_close_drops_parked_unsubs_and_keeps_data |
| Dispose_UserDisposableThrows_StillReleasesHandle | — | 不适用：句柄不挂调用方的 IDisposable（注册回调返回取消函数） |
| RowRestore_LastHandleDisposedInFlight_DropsAndUnsubscribes | — | 第二期（恢复订阅） |
| RangeRestore_LastHandleDisposedInFlight_DropsAndUnsubscribes | — | 第二期 |
| RowRestore_SameSubIdAlreadyWatchedByRawClient_HandlesKeepUpdating | — | 第二期 |
| RangeRestore_ReplyFindsCoreFromEarlierRawWatch_HandlesKeepUpdating | — | 第二期 |
| UnsubWhileSubInFlight_ReplyLandsOnSameSubscription_KeepsIt | subs::test_parked_unsub_is_dropped_when_the_sub_id_is_registered_again | |
| UnsubWhileSubInFlight_ReplyLandsElsewhere_SendsUnsubAfterReply | subs::test_unsub_waits_while_a_sub_is_in_flight | |
| UnsubWhileSubInFlight_NullReply_SendsUnsubAfterReply | subs::test_unsub_waits_for_a_null_reply_too | |
| TwoRangesInFlight_FirstDisposedOnArrival_SecondStillSubscribed | subs::test_first_of_two_in_flight_disposed_on_arrival_keeps_the_second | |
| PendingUnsub_ReplyLandsThenDisposedInCallback_SendsOnce | subs::test_parked_unsub_and_a_dispose_on_arrival_send_one_unsub | "回调里 Dispose"对应等到回复的任务马上 dispose |
| PendingUnsub_DroppedWhenConnectionCloses | subs::test_close_drops_parked_unsubs_and_keeps_data | |
| CallInFlight_DoesNotDelayUnsub | subs::test_call_in_flight_does_not_delay_unsub | |

**CallSystemAwaitPushTest.cs 与 headless 的 CallSystemAwaitPushTests.cs**（15 + 15，同名）

| C# 用例 | Python 用例 | 说明 |
|---|---|---|
| AwaitPush_SendsRpcsWithIncrementingIds | calls::test_await_push_ids_count_up_per_connection_and_wrap | 还验了到 2^31−1 之后回到 1 |
| AwaitPush_CompletesOnlyAfterSync | calls::test_await_push_waits_for_both_rsp_and_sync_in_any_order | |
| AwaitPush_SyncBeforeRsp_CompletesWhenRspArrives | 同上 | |
| AwaitPush_PlainCallsStayFifoAligned | calls::test_plain_calls_complete_while_a_push_call_waits_for_sync | |
| AwaitPush_Rejected_CompletesImmediately_LaterSyncIgnored | calls::test_await_push_rej_or_err_fails_at_once[rej] | |
| AwaitPush_Failed_CompletesImmediately | calls::test_await_push_rej_or_err_fails_at_once[err] | |
| AwaitPush_UnknownSyncIsIgnored | calls::test_await_push_rej_or_err_fails_at_once | 推一个没人等的 sync 99 |
| AwaitPush_ClosedAfterRsp_CompletesAfterOnClosed | calls::test_answered_push_call_completes_after_on_closed | asyncio 把续体排在收尾之后，天然成立 |
| AwaitPush_ReentrantCloseInCompletion_CompletesEachOnce | calls::test_close_inside_a_completed_push_call_completes_each_once | |
| AwaitPush_EncodeFailure_LeavesNothingPending | calls::test_await_push_encode_failure_leaves_nothing_pending | |
| AwaitPush_ReportsAnsweredWhenRspArrives | calls::test_await_push_is_reported_answered_on_rsp_before_sync | C# 的 onAnswered 给会话层用（第二期）；首期对应 rsp 到时的 `on_replied` |
| AwaitPush_ClosedBeforeRsp_IsNotSuccess | calls::test_close_completes_answered_push_calls_and_fails_the_rest | |
| AwaitPush_CloseAfterRsp_Completes | 同上 | |
| AwaitPush_IdsRestartAfterReconnect | calls::test_await_push_ids_count_up_per_connection_and_wrap | 新连接从 1 数起 |
| SyncFrame_IsDecodedAsStandardMessage | calls::test_await_push_waits_for_both_rsp_and_sync_in_any_order | sync 帧和别的消息走同一条解码 |

**CallRejectTest.cs 与 headless 的 CallRejectTests.cs**（4 + 4，同名）

| C# 用例 | Python 用例 | 说明 |
|---|---|---|
| RejFrame_FiresOnCallRejected_AndRejectedOutcome | calls::test_replies_match_requests_in_order | |
| NormalRsp_AfterReject_StaysFifoAligned | 同上 | |
| ErrFrame_FiresFailedOutcome_WithReason_AndNullResponse | 同上 | |
| NormalRsp_AfterErr_StaysFifoAligned | 同上 | |

**CompositeIndexGroupTest.cs**（26）

| C# 用例 | Python 用例 | 说明 |
|---|---|---|
| MakeSubId_NoGroup_KeepsSingleColumnFormat | — | 不适用：C# 预测服务端 sub_id 的格式；Python 的查询键只要求不撞 |
| MakeSubId_WithGroup_StartsWithMarkerThenSingleColumnFormat | — | 同上 |
| MakeSubId_WithGroup_FormatIsPinned | — | 同上 |
| MakeSubId_StringVsBytes_Differ | subs::test_group_key_tells_types_apart | |
| MakeSubId_SeparatorsInsideStringValues_Differ | subs::test_group_key_tells_key_sets_and_pairings_apart | |
| MakeSubId_ValuesOfDifferentTypes_NeverCollide | subs::test_group_key_tells_types_apart | 同一组值 |
| MakeSubId_DifferentKeySetsOrPairings_NeverCollide | subs::test_group_key_tells_key_sets_and_pairings_apart | |
| MakeSubId_SameValueInDifferentNumericTypes_SameKey | subs::test_group_key_ignores_numeric_type_and_order | **改了实现** |
| MakeSubId_InsertionOrder_DoesNotMatter | 同上 | |
| MakeSubId_GroupNumbers_UseInvariantCulture | — | 不适用：Python 不按区域设置格式化数 |
| WatchRange_InvalidGroup_ThrowsWithoutSending | subs::test_bad_group_raises_before_sending[*-range] | **改了实现**；C# 的 char、枚举没有对应（IntEnum / StrEnum 就是 int / str） |
| WatchRow_InvalidGroup_ThrowsWithoutSending | subs::test_bad_group_raises_before_sending[*-row] | 同上 |
| WatchRange_NonPositiveLimit_ThrowsWithoutSending | subs::test_bad_limit_raises_before_sending | |
| IdIndexWithGroup_Throws | subs::test_id_index_with_a_group_raises_and_an_empty_group_is_plain | **改了实现** |
| IdIndexWithEmptyGroup_IsAPlainIdWatch | 同上 | |
| WatchRange_WhitelistedValueTypes_AreSentAsGiven | subs::test_whitelisted_group_values_are_sent_as_given | **改了实现**（bytearray） |
| WatchRange_Payload_AppendsGroupOnlyWhenGiven | subs::test_group_is_copied_and_sent_last、test_range_subscription_rows_and_events | 没给时报文末尾不带 |
| WatchRow_Payload_AppendsGroupOnlyWhenGiven | subs::test_row_group_is_sent_last_only_when_given | |
| DictOverloads_ForwardGroup | — | 不适用：Python 只有一套 API（行就是 dict） |
| WatchRange_SameGroup_SharesCoreThroughAlias | subs::test_same_group_shares_the_core_and_a_plain_query_does_not | |
| WatchRange_GroupAndSingleColumnQueries_DoNotShare | 同上 | |
| WatchRange_CallerMutatesGroupAfterCall_SubscriptionKeepsOriginal | subs::test_group_is_copied_and_sent_last | |
| Session_GroupRange_SharesThroughAliasAndRestoresWithGroup | — | 第二期 |
| Session_GroupWatchBeforeReady_SendsGroupAsOfTheCall | — | 第二期 |
| Session_GroupRow_RestoresByIdWithoutGroup | — | 第二期 |
| Session_InvalidGroup_ThrowsWithoutQueueing | — | 第二期 |

**ConnectionSemanticsTest.cs**（2）

| C# 用例 | Python 用例 | 说明 |
|---|---|---|
| CallSystem_DuringHandshake_FailsInsteadOfQueueing | — | 不适用：`connect` 握完手才返回 HeTuClient，握手中拿不到连接对象 |
| ServerCloseCode_IsExposedToOnClosed | calls::test_counters_and_close_hook、test_answered_push_call_completes_after_on_closed | |

**SubscriptionTest.cs**（15）

| C# 用例 | Python 用例 | 说明 |
|---|---|---|
| RowSubscription_Rebind_FiresOnUpdateWithNewData | — | 第二期（重连后 Rebind），下同 |
| RowSubscription_Rebind_PushesNewValueToSubject | — | 第二期 |
| RowSubscription_Rebind_FiresOnUpdateBeforeOnResynced | — | 第二期 |
| IndexSubscription_Rebind_NotifiesRemovedRows | — | 第二期 |
| IndexSubscription_Rebind_NotifiesAddedRows | — | 第二期 |
| IndexSubscription_Rebind_NotifiesPersistingRows | — | 第二期 |
| IndexSubscription_Rebind_FiresOnResyncedAfterDiff | — | 第二期 |
| IndexSubscription_RowChurn_DoesNotGrowDisposeBag | subs::test_range_subscription_rows_and_events | 没有逐行 Subject；删掉的行直接从 `rows` 移除 |
| IndexSubscription_RowDelete_DisposesPerRowSubject | — | 不适用：没有逐行 Subject |
| UpdateFanOut_DoesNotAllocate | — | 不适用：C# 的分配测试 |
| IndexSubscription_PerRowSubjects_CreatedOnlyWhenObserved | — | 不适用：没有逐行 Subject |
| IndexSubscription_OnDelete_CanStillObserveRow | subs::test_range_subscription_rows_and_events | 删除回调里还读得到这一行 |
| IndexSubscription_Dispose_DisposesAllRemainingPerRowSubjects | — | 不适用：没有逐行 Subject |
| RowSubscription_Rebind_AfterDispose_IsNoop | — | 第二期 |
| IndexSubscription_Rebind_AfterDispose_IsNoop | — | 第二期 |

**headless 的 HeadlessHeTuClientTests.cs**（12，其中一条两个参数）

| C# 用例 | Python 用例 | 说明 |
|---|---|---|
| MultipleInstances_NoSingleton_ConstructAndDispose | ws::test_many_connections_in_one_loop | 没有单例 |
| Connect_ToRefusedPort_TaskFaults | connect::test_refused_port_raises_os_error | |
| WaitClosedAsync_WhenNotConnected_CompletesImmediately | calls::test_after_close_calls_and_watches_raise_and_close_again_is_fine | 没有"没连上"的客户端对象，对应断开之后 `wait_closed` 立刻返回 |
| Close_OnFreshClient_DoesNotThrow | 同上 | 重复 `close` |
| CallSystem_EncodeFailure_FaultsTask | calls::test_unencodable_args_raise_without_taking_a_slot | |
| CallSystemAwaitPush_WhenNotConnected_IsCanceled | calls::test_after_close_calls_and_watches_raise_and_close_again_is_fine | 断开后抛 `ConnectionClosed`，不是取消 |
| SubscriptionDispose_FromCallerThread_RunsOnPump | — | 不适用：没有泵线程 |
| WatchWithInvalidGroup_ThrowsOnCallerThread | subs::test_bad_group_raises_before_sending | |
| WatchRangeWithNonPositiveLimit_ThrowsOnCallerThread（2） | subs::test_bad_limit_raises_before_sending | |
| WatchRange_WithGroup_CopiedBeforePostingToPump | subs::test_group_is_copied_and_sent_last | |
| WatchRow_WithGroup_CopiedBeforePostingToPump | subs::test_group_is_copied_and_sent_last、test_row_group_is_sent_last_only_when_given | 行和区间共用 `copy_group` |

**headless 的 AwaitPushIntegrationTests.cs**（6，对真服务器）：全部对应 ws::test_await_push_events_fire_before_return 的 6 段
（私有行改值、共享行改值、私有区间进行、共享区间进行、共享区间出去再回来、别的连接先订着同一查询）。

**ProbeTest.cs**（7）

| C# 用例 | Python 用例 | 说明 |
|---|---|---|
| TrySendProbe_SubscribesConnectionIdZero_CompletesOnNullReply | — | 第二期；服务端契约见 ws::test_table_subscription_and_probe |
| TrySendProbe_UnexpectedSubscription_IsUnsubscribed | — | 第二期 |
| TrySendProbe_NotConnected_ReturnsFalseWithoutCallback | — | 第二期 |
| TrySendProbe_CanceledWhenClosed | — | 第二期 |
| ReceivedFrames_CountsEveryFrameIncludingHandshake | connect::test_handshake_frames_count_toward_the_totals | **改了实现** |
| TrySendCallSystem_NotConnected_ReturnsFalseWithoutCallback | — | 第二期（会话层不抛异常的发送） |
| TrySendCallSystem_LocalCallbackThrows_StillReportsSent | — | 第二期 |
