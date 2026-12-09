---
title: "HeTu Documentation"
description: "A high-performance, distributed game-server engine built on ECS and Redis."
type: docs
next: getting-started
sidebar:
  open: true
---

HeTu (河图) is a high-performance, multi-process, distributed game-server
engine. It uses the **Entity-Component-System (ECS)** pattern, stores state in
**Redis**, and exposes that state to game clients over **WebSocket** as a
subscribable, row-level-permissioned database.

```mermaid
graph TD
;
    subgraph "HeTu"
        DB1["Message Queue"];
        DB2["Logic (System)"];
    end
    Client["Game Client"] <-- Subscription stream --> DB1;
    Client -- RPC --> DB2;
    subgraph "Database"
        DB1 <-- Read - only subscribe --> Replica;
        DB2 -- Read/write transaction --> Master;
    end
```

## Why HeTu?

- **2-Tier development model.** Write game logic directly against typed
  components — no separate database layer, no ORM, no transaction plumbing.
- **Stateful long-lived connections.** Unlike Backend-as-a-Service products
  that focus on stateless CRUD, HeTu is built for in-memory game state with
  millisecond-scale push updates.
- **Redis throughput.** Roughly 10x the write throughput of typical
  BaaS-on-Postgres stacks; see the benchmarks in the project README.
- **Reactive Unity client.** The C# SDK ships with subscription objects that
  drive UI updates without polling.

## A 30-second example

Server (Python):

```python
import time

import hetu
import numpy as np


@hetu.define_component(namespace="Chat", permission=hetu.Permission.EVERYBODY)
class ChatMessage(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0, index=True)
    text: str = hetu.property_field("", dtype="U256")
    # client_query: lets clients run range queries on it (by default only id point queries)
    created_at_ms: np.int64 = hetu.property_field(0, index=True, client_query="range")


@hetu.define_system(
    namespace="Chat",
    components=(ChatMessage,),
    permission=hetu.Permission.USER,
    retry=99,
)
async def user_chat(ctx: hetu.SystemContext, text: str):
    row = ChatMessage.new_row()
    row.owner = ctx.caller
    row.text = text
    row.created_at_ms = int(time.time() * 1000)
    await ctx.repo[ChatMessage].insert(row)
```

Client (Unity / C#):

```csharp
await HeTuClient.Instance.CallSystem("user_chat", "Hello world");

// The latest 200 messages (desc: newest created_at_ms first);
// the initial rows arrive newest first
var sub = await HeTuClient.Instance.WatchRange<ChatMessage>(
    "created_at_ms", 0, long.MaxValue, 200, desc: true);
sub.AddTo(gameObject); 
sub.ObserveAdd().Subscribe(msg => Render(msg));
```

That's the entire wire: a typed table, an RPC entry point, and a reactive
subscription. No schema migrations, no API gateway, no message broker.

## Core concept: transactions

### Guarantees

* HeTu guarantees that a client's `System` calls execute in the order the
  client issued them; every call from a given client runs inside the same
  coroutine.
    - In other words, each player's own logic runs single-threaded, and the
      client's call order is never broken.
    - `async` / `await` does not break this guarantee — when an `await`
      suspends, control can only switch to coroutines belonging to *other*
      connections.
    - This also guarantees `System` calls are never dropped (unless the
      retry budget is exhausted or server crashed).

### Transaction conflicts and retries

* Writes inside a `System` may hit a transaction conflict; setting `retry > 0`
  reruns the `System` automatically.
    - Transactions use optimistic version locking and commit when the
      `System` function returns.
    - Any row that was read, or that is about to be written, raises a
      conflict if another process/coroutine changes it underneath. Rows the
      transaction only *read* count too: commit verifies their versions, so a
      transaction is never built on a stale read.
        - The ranges a transaction read with `range()` are checked at commit too:
          another System *adding* a row into the queried range (a phantom),
          deleting a returned row, or moving one out of the range all raise a
          conflict — and so does having read from a replica that hadn't caught up
          yet. So "`range`, insert if missing, update if found" is safe (see
          [Insert if missing](advanced.md#insert-if-missing-two-ways)). A truncated
          read (as many rows as `limit`) only guards the first `limit` rows it
          saw, so read the whole range (`limit=-1`) when checking whether
          something exists. For busy ranges where the logic doesn't depend on
          "nothing else is in the range", pass `phantom_check=False` to skip the
          range check and avoid pointless retries.
        - `count()` (how many rows a range holds, without reading them) is
          checked at commit too, but only the number: rows moving in and out
          without changing it are not a conflict.
        - Unique conflicts are checked at commit: if this transaction `get`-observed
          the value as absent (e.g. the anchor field of an `upsert`, or an equality
          `range` or `count`), the conflict counts as a race and is retried;
          otherwise it fails with `UniqueViolation` and is not retried. To branch
          on "already exists" inside a transaction, or to derive a unique value
          from a scan before writing it, `get` the value first.
    - Any external or persistent side effect — updating `ctx` globals,
      writing to a file, sending a network call — must happen **after** the
      transaction commits. Otherwise the transaction may be discarded while
      those side effects have already taken hold. Use the explicit
      `ctx.session_commit()` to commit early; on conflict it raises, so any
      code below it will not execute.
    - Use `ctx.race_count` to tell which retry attempt the current run is.
* How to reduce transaction conflicts
    - The slower a `System` runs, the higher its conflict probability. If you
      need heavy computation inside a `System`, consider using `Endpoint` for more
      granular control.
    - Watch the slow log; only dig in if conflicts pile up.

## Where to next

- **[Getting Started](getting-started.md)** — install HeTu and run your first
  server in under 10 minutes.
- **[Tutorial: Chat Room](tutorial/chat-room.md)** — build the example above
  end-to-end.
- **[Concepts](concepts.md)** — the ECS model, subscriptions, permissions, and
  the transaction guarantees you get.
- **[Advanced](advanced.md)** — System copies, scheduled future calls,
  raw Endpoints, lifecycle hooks, and custom pipeline layers.
- **[Operations](operations.md)** — production deployment, Redis topology,
  and load balancing.
- **[API Reference](api/)** — auto-generated from source docstrings.

## Status

HeTu is currently in **closed beta**
