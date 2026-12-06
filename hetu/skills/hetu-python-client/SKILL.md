---
name: hetu-python-client
description: Use when writing a Python client for a HeTu (河图) server — load-test bots, tool scripts or tests that connect over WebSocket with hetu_client (connect, call_system, watch_row / watch_range), open many connections in one process, or hook an Observer for latency and traffic stats.
---

# HeTu Python Client (`hetu_client`)

`hetu_client` (distribution `hetudb-client`, source `ClientSDK/python/` in the HeTu repo) is an asyncio + aiohttp
client: one process, many connections. It is for load-test bots, tool scripts and tests — not game clients. Semantics
match the C# SDK's connection layer (`HeTuClientBase`): replies matched in request order, shared subscription cores
with per-watch handles. There is **no session layer** yet: no auto-reconnect, no subscription restore. For the server
side (Components / Systems / permissions) see [[building-on-hetu]]; for the Unity client see [[hetu-csharp-client]].

When unsure of an API, read the source under `ClientSDK/python/src/hetu_client/` (`client.py`, `subscription.py`)
or the docs page `docs/en/python-client.md`.

## Connect

```python
import hetu_client

url = "ws://127.0.0.1:2466/hetu/server1"
async with hetu_client.connect(url, auth_key="secret") as c:
    me = await c.call_system("login", 7)
```

- `connect` returns after the handshake; use `async with` or `c = await connect(...)` + `await c.close()`.
- **Layers must match the server's `PACKET_LAYERS`** (kinds and order). Default is jsonb, zlib, crypto (the server
  default). Otherwise `layers=hetu_client.layers_from_config(packet_layers)` or an explicit list. brotli / zstd are not
  supported.
- `auth_key` is required when the server's crypto layer has one (`--authkey`); a mismatch → `HandshakeError`.
- HTTP refusal (e.g. 429) → `ConnectRefused` (`status`, `retry_after`); handshake failure → `HandshakeError`;
  `connect_timeout` (30 s) → `TimeoutError`; TCP / DNS errors are aiohttp's `OSError` subclasses.

## Calls

```python
result = await c.call_system("buy", item_id, timeout=5)
# returns after the pushes the call caused were merged into the local data
await c.call_system_await_push("buy", item_id)
```

- Result is the `ResponseToClient(...)` content, otherwise `"ok"`.
- `CallRejected` (rej frame: `RATE_LIMITED`, a guard's `ClientReject`; `.code`; connection stays open) ·
  `CallFailed` (err frame, DEBUG servers only — release servers disconnect) · `ConnectionClosed` (`.code`).
- `timeout` only stops waiting: the request was sent and still runs; its late reply keeps its FIFO slot and is dropped.
- `call_system_await_push`: read watched rows right after it returns (e.g. "is the balance updated?"). About one push
  interval (~100 ms) slower than `call_system`. A drop after the reply still returns success. Best effort, like
  subscriptions: under heavy server load a push can still land after it returns, so don't build correctness on it.

## Subscriptions

```python
row = await c.watch_row("Gold", "owner", me)  # RowSubscription | None
# IndexSubscription; force=True (the default) keeps it even while empty
items = await c.watch_range("Item", "owner", me, me, 100)
# also on_update(sub, row_id, r) and on_delete(sub, row_id)
items.on_insert(lambda sub, row_id, r: ...)
await items.wait_for(lambda rows: len(rows) >= 3, timeout=10)
items.dispose()  # or `with items:`
```

- Local data: `RowSubscription.data` (dict, `None` once deleted), `.row_id`; `IndexSubscription.rows`
  (`{row id: row}`). Row callbacks get the handle: `on_update(sub)`, `on_delete(sub)`.
- Callbacks run synchronously in the reader loop — never block; `asyncio.create_task` slow work. Their exceptions are
  logged and swallowed. Registering returns a cancel function.
- `wait_for(predicate, timeout)` checks now and after every local change; raises `TimeoutError` / `ConnectionClosed`.
  Use it instead of polling ("the build finished", "the balance is enough").
- **Every watch returns a new handle; dispose each one.** Same query on one connection = one shared core; the last
  dispose sends the unsub. After a disconnect handles keep their last data, `closed` is true, nothing updates.
- `watch_table(component)` needs `table_sub=True` on the server; `None` if not allowed or too many rows.
- Local validation (raises before sending, otherwise the server closes with 4002): `limit` is an int ≥ 1; `group`
  values are int / bool / integral float (within 64-bit) / str / bytes, keys non-empty without `=`; no `group` on `id`.

## Close codes

`code = await c.wait_closed()`. **4000–4999 are terminal** (`hetu_client.is_terminal(code)`, or
`ConnectionClosed.terminal / .kicked / .rejected`): 4001 kicked (same account logged in elsewhere — reconnecting kicks
the other one), 4002 rejected (unknown System, no permission, bad message, over the rate limits). Don't auto-reconnect
on those. 1001 (server draining), 1006 (network loss) and 1011 (server error) can be retried with backoff.

## Observer (load-test stats)

```python
class Stats(hetu_client.Observer):
    def on_replied(self, kind, target, outcome, seconds, nbytes): ...


c = await hetu_client.connect(url, observer=Stats())
```

Optional methods: `on_sent(kind, target, nbytes)`, `on_replied(kind, target, outcome, seconds, nbytes)` (`outcome`:
`ok` / `rejected` / `failed` / `null` / `late`), `on_synced(target, seconds)`, `on_pushed(component, sub_id, rows,
nbytes)`, `on_closed(code)`. Called synchronously — keep them cheap. Totals without a hook: `frames_sent`,
`bytes_sent`, `frames_received`, `bytes_received` (handshake frames included).

## Gotchas

- A System that returns a plain value replies `"ok"`; only `ResponseToClient(...)` sends content back.
- `watch_row` with no match returns `None`, and a row created later is **not** picked up. To watch a row that may not
  exist yet, use a single-value `watch_range(component, index, v, v, 1)` (`force=True` by default).
- A shared `aiohttp.ClientSession` **must** use `aiohttp.TCPConnector(limit=0)`: aiohttp caps a session at 100
  connections (WebSockets included), and the 101st `connect` hangs until it times out.
- The server caps anonymous connections per IP and message rates (HTTP 429 / close 4002); the SDK does not rate-limit
  for you. Loopback is exempt from the anonymous connection cap.
- Arguments must be msgpack-encodable: convert numpy scalars to `int` / `float` first (otherwise `TypeError`).
- In push-heavy load tests a client frame costs about twice the server's (~33–43 µs vs ~17–19 µs CPU): give the bots
  about twice the server's worker cores, and watch the bot processes' CPU so you measure the server, not the bots.
