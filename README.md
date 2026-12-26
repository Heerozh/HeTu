[![codecov](https://codecov.io/github/Heerozh/HeTu/graph/badge.svg?token=YFPF963NB0)](https://codecov.io/github/Heerozh/HeTu)
[![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/Heerozh/HeTu)

English | [简体中文](README.zh-CN.md)

> [!NOTE]
> In closed beta: currently being developed and used in-house.

# 🌌 HeTu (河图)

HeTu is an auto-scaling, high-performance game server engine. It follows the modern
"data-driven development" paradigm, but is built for high-frequency RPC and stateful
in-memory computation.

90% of the code is hand-written the old-fashioned way, and all of it is carefully
designed.

- High productivity: a transparent 2-tier model. Write your logic directly, without
  worrying about the database, transactions or thread conflicts.
- Python: easy to write logic, use the whole AI and data-science ecosystem, and be ready 
  for what comes next.
- High performance: C++ core architecture + Redis backend,
  Database operations are roughly 10x faster than Supabase and similar platforms.
- Stateful: other platforms in this space focus only on data. HeTu focuses on stateful
  computation over long-lived connections.
- Unity client SDK: C# Reactive support and simple calls. It is reactive by nature
  because the server pushes changes, so views stay decoupled from business logic.

See [Benchmarks](#-benchmarks) below for performance numbers.

## Schema as API

HeTu exposes the database's read-only interface to game clients. Through the SDK,
clients can safely subscribe with get/range queries under RLS (row-level security).
Subscribed data syncs automatically. Database write callbacks drive the sync, so there
is no polling, and updates arrive in under 1 ms.

Only server-side logic can write data. Clients call it via RPC. It works like stored
procedures, but is much easier to write.

## Free and Open Source

Contributions are welcome. For commercial use, just credit HeTu in your Credits.

## 🔰 Quick Example

<img src="https://github.com/Heerozh/HeTu/blob/media/exsample.png" width="609.5" height="345.5"/>

A simple chat room. Server code:

```Python
# Define a Component: like a database table, its attributes are the columns
@hetu.define_component(namespace="Chat", permission=hetu.Permission.EVERYBODY)
class ChatMessage(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0, index=True)
    text: str = hetu.property_field("", dtype="U256")
    # client_query: clients may range-query by it (by default only id point queries)
    created_at_ms: np.int64 = hetu.property_field(0, index=True, client_query="range")


# Define a System: clients call it via RPC; it can run game logic or write to the database
@hetu.define_system(
    namespace="Chat", components=(ChatMessage,), permission=hetu.Permission.USER
)
async def user_chat(ctx: hetu.SystemContext, text: str):
    assert ctx.caller, "call user_login first"
    row = ChatMessage.new_row()
    row.owner = ctx.caller
    row.text = text
    row.created_at_ms = int(time.time() * 1000)
    await ctx.repo[ChatMessage].insert(row)
```

Client code:

```csharp
// UI members: a send button and a chat list
private ListView _messageList;
private Button _composerSend;

// Send:
_composerSend.clicked += () => {  
    _ = HeTuClient.Instance.CallSystem("user_chat", text); 
}

// Chat list: subscribe to server pushes and update the UI automatically
_messageList.itemsSource = _messages;

// Latest 200 messages (desc: newest created_at_ms first)
var messageSub = await HeTuClient.Instance.WatchRange<ChatMessage>(
    "created_at_ms", 0, long.MaxValue, 200, desc: true);
messageSub.AddTo(gameObject); // Bind to the lifetime: unsubscribes when the GameObject is destroyed
messageSub.ObserveAdd()  // Listen for new messages; the initial rows are emitted first (newest to oldest)
    .Subscribe(msg =>
    {
        // Insert by id so the list stays ordered from oldest to newest
        var i = _messages.FindIndex(m => m.ID > msg.ID);
        _messages.Insert(i < 0 ? _messages.Count : i, msg);
        _messageList.Rebuild();
        _messageList.ScrollToItem(_messages.Count - 1);
    })
    .AddTo(ref messageSub.DisposeBag);

```

See the full example: [examples/chat/server/src/app.py](examples/chat/server/src/app.py)

#### Start the server

See [Installation](#%EF%B8%8F-installation) for details:

```bash
cd examples/chat/server
# The demo uses an SQLite test database, so it starts as-is
uv run hetu start --config=./config.yml
```

## 📊 Benchmarks

### Setup:

|                  |                    Server type |                                          Settings |
|:-----------------|-------------------------------:|--------------------------------------------------:|
| HeTu             |               cs.c9ae.16xlarge |  32 cores / 64 threads, defaults, --workers=76 |
| Redis 7.0        | redis.shard.with.proxy.small.ce | Lowest tier, single AZ, 4 nodes, read/write split |
| Benchmark client |                          Local |      cli: uv run ya ya_hetu_rpc.py -n 1200 -t 1.1 |

### Results:

- hello world: serialize and return "hello world".
- get + update: one Component, read and write one random row, 30k-row table.
- get*2 + update*2: same as above, done twice.
- get: one Component, read one random row, 30k-row table.

CPS (calls per second):

| Time           | hello world(Calls) | get + update(Calls) | get*2 + update*2(Calls) | get(Calls) |
|:---------------|-------------------:|--------------------:|------------------------:|-----------:|
| Avg (per sec)  |          1,200,929 |              90,776 |                  54,260 |    422,817 |
| CPU load       |                98% |                 88% |                     78% |        98% |
| Redis load     |                 0% |                 97% |                     90% |        41% |

- _These tests use a single Component and are limited by the master's write I/O.
  Multiple Components (if loosely coupled) can scale out through Redis Cluster._

### Single-connection performance:

Run with `-n 1 -p 1`: single-threaded, synchronous and blocking, so it mainly measures RTT:

| Time          | hello world(Calls) | get + update(Calls) | get*2 + update*2(Calls) | get(Calls) |
|:--------------|-------------------:|--------------------:|------------------------:|-----------:|
| Avg (per sec) |             29,921 |               1,498 |                     827 |      5,704 |
| K90 RTT(ms)   |               0.03 |                0.69 |                    1.33 |       0.18 |

### About Python performance

The core architecture is C++, and Python is mainly used for game logic and takes up very little space. The final throughput and RTT are limited by the backend Redis architecture.

HeTu itself is distributed and scalable. And is extremely good at Redis read-write separation architecture and keeping data consistent.

If Master Redis performance reaches a bottleneck, it also supports Redis Cluster to allow you to support a large amount of game logic.

### Native computation

Component data is already a NumPy C struct. So you can use cffi (an FFI modeled on
LuaJIT's) to call C/Rust code at very low cost:

```python
from cffi import FFI

ffi = FFI()
ffi.cdef("""
    void process(char* data, size_t n); // cast char* to Position* on the C side
""")
c_lib = ffi.dlopen("lib.so")

# Get an array of Position
pos_repo = ctx.repo[Position]
rows = await pos_repo.range("x", pos.x - 10, pos.x + 10)
c_lib.process(ffi.from_buffer("char[]", rows), len(rows))  # zero-copy, passes a pointer
for row in rows:
    await pos_repo.update(row)
```

Note that C code is not always faster than NumPy (NumPy uses SIMD), for example in a
batch computation like this:
`rows.x[rows.x >= 10] -= 10`

## ⚙️ Installation

For development, we recommend installing with the uv package manager. On Windows, run:

```bash
winget install --id=astral-sh.uv -e
```

Create your project directory and initialize uv in it (Python `3.14` or newer is required):

```shell
uv init --python "3.14"
```

uv now manages your project, much like npm. Add HeTu to your project's dependencies:

```shell
uv add hetudb
```

Start HeTu:

```bash
uv run hetu start --app-file=./app.py --namespace=ssw --instance=server_name
```

See `hetu start --help` for other options. For example, you can start with
`hetu start --config ./config.yml`. The config template is in
hetu/CONFIG_TEMPLATE.yml.

## 🎉 Production Deployment

### Docker deployment

Official docker image: https://hub.docker.com/r/heerozh/hetu

Copy your project into `/app` mount point.

Docker lets you use HeTu's ability to start and stop instances freely. You can keep one
always-on server on a yearly plan and run everything else on discounted spot
(preemptible) instances. A reverse proxy then load-balances the connections.

Containers usually cost about 20% in performance, so you may prefer `uv run python -O -m hetu start --config=./config.yml` for always-on servers.

### Redis deployment

Redis only needs persistence enabled. We recommend a master plus multiple read-only
replicas on separate machines. All data subscriptions can then be served by replicas,
which greatly reduces load on the master.

HeTu only uses basic Redis features, so it works with Redis forks such as Valkey and
Aliyun Tair. Redis Proxy and Redis Cluster are also supported.

### Load balancing

In production, put a Caddy gateway in front of HeTu (automatic HTTPS, load balancing).
The reference deployment is multiple machines in the cloud: one fixed gateway machine,
HeTu in an autoscaling group (spot instances are fine) on the host network with
`DISCOVERY` on. Each node registers itself in Redis once it is serving and withdraws
before it stops; `hetu dns` on the gateway serves the registry to Caddy's built-in
dynamic upstreams (`dynamic a`), so scaling needs no config changes, no scripts and no
cloud credentials. Game clients need to reconnect automatically (`HeTuSessionClient`
in the official SDK does). See the [operations guide](docs/en/operations.md).

## ⚙️ Client SDK Installation

### Unity SDK

The HeTu Unity SDK is built on async/await. It supports Unity 2022 and later on all
platforms, including WebGL. It depends on UnityWebSocket and UniTask, and the SDK's
installer can install them for you.

To import the client SDK in Unity, open "Window" -> "Package Manager" -> "+" ->
"Add package from git URL"

<img src="https://github.com/Heerozh/HeTu/blob/media/sdk1.png" width="306.5" height="156.5"/>
<img src="https://github.com/Heerozh/HeTu/blob/media/sdk2.png" width="208.5" height="162.5"/>

Then enter the package URL:
`https://github.com/Heerozh/HeTu.git?path=/ClientSDK/unity/cn.hetudb.clientsdk`

Then follow the setup wizard and install the dependencies it lists.

If your project already depends on UniTask, remove one of the two copies.

> [!NOTE]
> On Unity 6 and later, the SDK uses Unity's native async library and won't ask you to
> install UniTask.

### .NET SDK

There is no dedicated .NET SDK yet. The core of the Unity SDK does not depend on Unity,
so you can extract it.

## 📚 Documentation

See the [HeTu Documentation](https://hetudb.vercel.app/) for full documentation.

## 🗯 Discussion

Head over to [GitHub Discussions](https://github.com/Heerozh/HeTu/discussions).

## ⚖️ Code Style

Code is checked with basedPyright and PyCharm and formatted with Ruff.

# ©️ Copyright & Thanks

Copyright (C) 2023-2025, by Zhang Jianhao (heeroz@gmail.com), All rights reserved.
