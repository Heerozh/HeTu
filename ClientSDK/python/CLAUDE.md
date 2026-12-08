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
