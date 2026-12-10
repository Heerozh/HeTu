---
title: "Python Client SDK"
description: "Connecting to a HeTu server from Python: an asyncio client that opens many connections in one process, for load-test bots, tool scripts and tests."
type: docs
weight: 36
prev: unity-client
next: advanced
---

The Python SDK (distribution `hetudb-client`, import name `hetu_client`) connects to a HeTu server with asyncio + aiohttp,
and one process can hold hundreds or thousands of connections. It is meant for load-test bots, tool scripts and tests,
not for game clients. Its semantics match the connection layer of the [Unity SDK](unity-client.md) (`HeTuClient`):
calling `Systems`, watching rows and ranges, replies matched in request order, and one shared copy of data per
subscription. There is no session layer yet: a dropped connection is not reconnected and subscriptions are not restored
(see [Not in this release](#not-in-this-release)).

This page assumes you have read [Concepts](concepts.md); `Components`, `Systems` and subscriptions are not explained
again.

## Install

Python 3.14 or newer. Inside the HeTu repository it is already a uv workspace member; other projects use a path
dependency:

```toml
[project]
dependencies = ["hetudb-client"]

[tool.uv.sources]
hetudb-client = { path = "../HeTu/ClientSDK/python", editable = true }
```

It depends only on aiohttp, msgspec and cryptography, and never imports `hetu`.

## Connect and handshake

```python
import asyncio

import hetu_client


async def main():
    url = "ws://127.0.0.1:2466/hetu/server1"
    async with hetu_client.connect(url, auth_key="secret") as c:
        await c.call_system("login", 7)
        items = await c.watch_range("Item", "owner", 7, 7, 50)
        # when this returns, the pushes the call caused have arrived
        await c.call_system_await_push("pick_up", 42)
        print(items.rows)


asyncio.run(main())
```

- **URL format**: `ws://<host>:<port>/hetu/<instance>`, where `<instance>` matches one of `INSTANCES` in the server's
  `config.yml` (or `--instance`). Behind a reverse proxy that terminates TLS, use `wss://...`.
- **`connect` returns after the handshake.** Either `c = await hetu_client.connect(...)` and `await c.close()` when done,
  or `async with` as above, which closes on exit.
- **Layers must match the server.** Messages go through the layers configured in `PACKET_LAYERS` of the server's
  `config.yml`, same kinds in the same order. The default is jsonb, zlib, crypto, the same as the server's default. If
  the server is configured differently, build the layers with `hetu_client.layers_from_config(packet_layers)` (pass the
  already-loaded `PACKET_LAYERS` list) or pass `layers=[hetu_client.JsonbLayer(), ...]` yourself. Only these three
  layers are supported in this release.
- **`auth_key`** is required when the server's crypto layer has an `auth_key` (or the server runs with `--authkey`); the
  handshake is signed with it. If the keys differ the server refuses the handshake and you get `HandshakeError`.
- **When the connection fails**: an HTTP refusal of the WebSocket upgrade (for example 429: too many anonymous
  connections from one IP) raises `ConnectRefused`, with `status` and the server's `retry_after` in seconds; a failed
  handshake, or a connection that drops before the handshake completes, raises `HandshakeError`; exceeding
  `connect_timeout` (30 s by default) raises `TimeoutError`; TCP and DNS failures are aiohttp's own exceptions
  (subclasses of `OSError`), raised as they are.
- `headers=` adds HTTP headers to the upgrade request; `name=` names the connection, and the name shows up in the reader
  task's name for debugging.

## Calling `Systems`

```python
result = await c.call_system("buy", item_id)  # wait for the reply
await c.call_system("move_to", x, z, timeout=5)  # wait at most 5 seconds
```

- **What you get back**: when the `System` returns `ResponseToClient(...)`, its content; anything else (including
  `None`) gives `"ok"`.
- **Three kinds of failure**:
  - `CallRejected`: a soft rejection by the server (rej frame), such as `RATE_LIMITED` from rate limiting or a guard's
    `ClientReject`. `code` holds the reason; the connection stays open.
  - `CallFailed`: the `System` failed on the server (err frame). Only DEBUG servers send it; release servers close the
    connection instead.
  - `ConnectionClosed`: the connection closed before the reply arrived; `code` is the close code.
- **Replies match requests in order.** The server replies in request order and the SDK hands the replies out in the
  same order, so many concurrent calls on one connection are fine.
- **`timeout` does not take the request back.** A timeout only stops this `await` (raising `TimeoutError`); the request
  has been sent and the server still runs it. When the reply arrives it still takes its place in the queue and is then
  dropped, so later calls never get someone else's reply.
- **Arguments must be msgpack-encodable**: anything that is not (numpy scalars, arbitrary objects) raises `TypeError`
  at once, and nothing is sent. Convert numpy scalars to `int` / `float` first.

**Calls that wait for pushes.** The reply to `call_system` is sent right after the server commits, while the
subscription pushes caused by the write arrive about one push interval (100 ms by default) later, so reading watched
data right after the call returns the old values. To read the new values, use `call_system_await_push`: when it returns,
the pushes this call caused for this connection's subscriptions have been merged into the local data.

```python
gold = await c.watch_row("Gold", "owner", me)
await c.call_system_await_push("buy", item_id)
print(gold.data["value"])  # already the value after the purchase
```

It waits about one push interval longer than `call_system`, without holding up other calls and pushes on the same
connection. If the connection closes after the reply arrived it returns successfully (the commit has definitely
happened); before the reply it raises `ConnectionClosed`. Like subscriptions themselves it is best effort: under heavy
server load a push can still arrive after it returns. When pushes are backlogged by the server's push budget
(`SERVER_SEND_LIMITS`), it returns only after the backlog has gone out.

## Subscriptions

| API | Returns | Use case |
|---|---|---|
| `watch_row(component, index, value, *, group=None)` | `RowSubscription`, or `None` when no row matches | one row by a unique key: your own health, your own wallet |
| `watch_range(component, index, left, right, limit, *, desc=False, force=True, group=None)` | `IndexSubscription` | a window over an index: your items, nearby players, a top-N leaderboard |
| `watch_table(component)` | `IndexSubscription`, or `None` when not allowed | a whole table; the component must declare `table_sub=True` |

All three take `timeout=` with the same meaning as for calls.

**Local data and events**

- `RowSubscription.data` is the row (a dict, `None` once deleted) and `row_id` its id; `IndexSubscription.rows` is
  `{row id: row}`. Rows are the dicts the server pushes, keyed by column name.
- Row subscriptions have `on_update(cb)` and `on_delete(cb)`, whose callbacks receive the handle. Range and table
  subscriptions have `on_insert(cb)` and `on_update(cb)`, whose callbacks receive `(handle, row id, row)`, and
  `on_delete(cb)`, which receives `(handle, row id)`; inside a delete callback `rows` still has the row. Registering
  returns a function that cancels the registration.
- Callbacks run synchronously in the reader loop and must not block; start slow work with `asyncio.create_task`. An
  exception raised by a callback is only logged and affects neither other callbacks nor later pushes.
- `await sub.wait_for(predicate, timeout=None)` checks `predicate(data)` now and after every change to the local data
  (`data` for row subscriptions, `rows` for range subscriptions) and returns once it holds; it raises `TimeoutError` on
  timeout and `ConnectionClosed` if the connection closes. Bots use it to wait for "the build finished" or "the balance
  is enough" without polling.

```python
items = await c.watch_range("Item", "owner", me, me, 100)
items.on_insert(lambda sub, row_id, row: print("got", row["name"]))
await c.call_system("craft", "sword")
await items.wait_for(
    lambda rows: any(r["name"] == "sword" for r in rows.values()), timeout=10
)
```

**Query rules**

- **`watch_row` watches the row that matched at the time.** For an index other than `id`, the server watches the first
  matching row and then follows that row's id, even if the row stops matching; with no match it returns `None`, and a
  row created later is not picked up. To watch a row that may not exist yet, use a single-value `watch_range`
  (`left == right`) with `force=True`.
- **`force`**: with `force=True` (the default) `watch_range` keeps the subscription even when no row is in range, so rows
  that enter it later are still pushed; with `force=False` and no rows it returns `None`.
- **The server decides which indexes you may query**: an index other than `id` must be opened on the server with
  `client_query` (see [Concepts · What clients may query](concepts.md#what-clients-may-query)). A disallowed query
  returns `None` and the connection stays open; the reason is only in the server log. `id` allows point queries only.
- **`limit`** must be an int ≥ 1, otherwise `TypeError` / `ValueError` is raised at once and nothing is sent; above the
  server's `MAX_RANGE_LIMIT` (200 by default) the server closes the connection with 4002.
- **Composite indexes are watched one group at a time**: for a composite index declared with
  `property_field(groupby=...)`, pass the values of every group-by column as `group={"zone": 3}` (see
  [Unity client · Watching a group of a composite index](unity-client.md#watching-a-group-of-a-composite-index)). Values
  must be int, bool, an integral float (both within 64-bit integers), str or bytes, and keys must be non-empty and
  must not contain `=`; a `group` on `id` is not allowed. Any of these raises `TypeError` / `ValueError` at once and
  nothing is sent. A misspelled group column, or a value that doesn't fit the column type, can't be seen by the
  client, and the server closes the connection with 4002. The dict is copied, so changing it after the call doesn't
  affect the subscription.

**Lifecycle**

- **`dispose()` when done.** Every watch returns a new handle; the same subscription on one connection shares one copy of
  the data, and it is unsubscribed when its last handle is disposed. A handle is also a context manager (`with sub:`)
  that disposes on exit. After disposing, `closed` is true and no callbacks run; disposing twice is harmless.
- After the connection closes, handles keep their last data, `closed` is true and nothing updates (subscriptions are
  not restored in this release).
- Pushes are best-effort eventual consistency: under normal load they arrive within 100–200 ms of the change; leave
  decisions that need strong consistency to a server `System`.

## Disconnects and close codes

```python
code = await c.wait_closed()  # wait until closed, returns the close code
if hetu_client.is_terminal(code):
    ...  # 4000–4999: do not reconnect automatically
```

| Close code | Constant | Meaning | Reconnect? |
|---|---|---|---|
| 1000 | `CloseCode.NORMAL` | normal close, including your own `close()` | — |
| 1001 | `CloseCode.GOING_AWAY` | the server is draining for shutdown | yes, later or to another node |
| 1006 | `CloseCode.ABNORMAL` | closed without a close frame (network loss) | yes, with backoff |
| 1011 | `CloseCode.INTERNAL_ERROR` | internal server error | yes, with backoff |
| 4001 | `CloseCode.KICKED` | kicked: the same account logged in on another connection | no, reconnecting would kick the other one |
| 4002 | `CloseCode.REJECTED` | request rejected: unknown `System`, no permission, malformed message, sending over the rate limit, … | no, the same call gets you closed again |

- All of 4000–4999 are terminal (`hetu_client.is_terminal(code)`); `ConnectionClosed` has `terminal`, `kicked` and
  `rejected` properties for direct checks.
- When the connection closes, every call still waiting raises `ConnectionClosed` (except await-push calls that already
  got their reply), and so do later calls and watches. `c.closed`, `c.close_code` and `c.close_reason` describe the
  closed connection.
- `close()` can be called more than once; `wait_closed()` returns at once after the connection has closed.

## Many connections in one process

```python
import aiohttp
import hetu_client

connector = aiohttp.TCPConnector(limit=0)
async with aiohttp.ClientSession(connector=connector) as http:
    clients = [await hetu_client.connect(url, session=http) for _ in range(1000)]
```

- A shared `ClientSession` must use `TCPConnector(limit=0)`: by default aiohttp caps a session at 100 connections,
  WebSockets included, and the 101st connection waits until it times out (the SDK names the limit in the timeout
  message). Without `session`, every connection creates its own.
- Connecting includes the handshake (one X25519 on each side) and login; one core opens about 850–1100 connections per
  second with 50 in flight. Open connections concurrently with `asyncio.gather` and a semaphore to cap how many are in
  flight.
- The server caps anonymous connections per IP and the rate of messages a client sends; exceeding them gets HTTP 429
  (`ConnectRefused`) or a 4002 close. Pushes over the server's send budget only slow down, they don't close the
  connection. The SDK does not rate-limit for you. Loopback addresses are exempt from the anonymous connection cap.
- The client spends about 33–43 µs of CPU per push frame received, so one core receives roughly 23–30k frames per
  second (`benchmark/client_sdk_cost_result.md`). In push-heavy load tests, receiving a frame costs the client about
  twice what pushing it costs the server, so give the bots about twice as many cores as the server's workers.

## Load-test hooks

Pass a subclass of `hetu_client.Observer` as `connect(..., observer=...)`; every method is optional:

```python
from collections import Counter

import hetu_client


class Stats(hetu_client.Observer):
    def __init__(self):
        self.latency = []
        self.outcomes = Counter()

    def on_replied(self, kind, target, outcome, seconds, nbytes):
        self.latency.append(seconds)
        self.outcomes[target, outcome] += 1
```

| Method | Called when |
|---|---|
| `on_sent(kind, target, nbytes)` | a message is sent. `kind` is `rpc` / `rpcs` / `sub` / `unsub` / `raw`; `target` is the `System` or component name |
| `on_replied(kind, target, outcome, seconds, nbytes)` | a reply arrives. `outcome` is `ok` / `rejected` / `failed` / `null` (the subscription returned None) / `late` (the waiter had already timed out or been cancelled); `seconds` runs from just before the socket write to the decoded reply |
| `on_synced(target, seconds)` | an await-push call got its pushes |
| `on_pushed(component, sub_id, rows, nbytes)` | a subscription push arrives |
| `on_closed(code)` | the connection closes |

Hooks run synchronously on the send path and in the reader loop, so keep them cheap; exceptions they raise are only
logged. `nbytes` counts bytes on the wire. Totals are available without a hook: `c.frames_sent`, `c.bytes_sent`,
`c.frames_received` and `c.bytes_received`, which include the two handshake frames.

## Not in this release

- **Automatic reconnect (the session layer)**: no reconnect, no re-login and no subscription restore after a drop; when
  needed, `connect`, log in and watch again yourself. The equivalent of the Unity SDK's `HeTuSessionClient` (automatic
  reconnect, subscription restore, unknown call outcomes, liveness probes) comes in a later phase.
- **brotli / zstd layers**: a server configured with these compression layers can't be reached;
  `layers_from_config` raises `NotImplementedError`.

## Where to next

- **[Unity client](unity-client.md)** — the game client speaking the same protocol, with more detail on subscriptions
  and close codes.
- **[Advanced](advanced.md)** — `System` copies, scheduled future calls, raw `Endpoints`, custom pipeline layers and
  other engine internals.
- The SDK's source and README live in `ClientSDK/python/` in the repository.
