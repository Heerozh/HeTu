---
name: building-on-hetu
description: Use when building or extending a game server / realtime backend on the HeTu (河图) engine — writing Components, Systems or Endpoints in app.py, wiring a Unity/C# client's RPC and subscriptions, configuring backends, or deploying with the hetu CLI. An index into HeTu's model, public API and source; follow the links for specifics.
---

# Building on HeTu

HeTu (河图) is an ECS game-server engine: state lives in **Components** (typed
tables, backed by NumPy structured arrays, stored in Redis), logic lives in
**Systems** (async functions that run inside an optimistic transaction), and
clients talk to it over **WebSocket** — calling Systems by RPC and subscribing
to row/index changes that are pushed back live. Permissions are row-level.

This skill is an **index**: it lists what exists and where to look. Read the
linked docs and the installed `hetu` source for details — when unsure of an
API, open the file rather than guessing.

## Public API (`import hetu`)

Everything an app touches is exported at the top level:

| Symbol                                                                               | Role                                                     |
|--------------------------------------------------------------------------------------|----------------------------------------------------------|
| `@define_component(namespace=, permission=, backend=, volatile=)`                    | Declare a typed table                                    |
| `property_field(default, dtype=, index=, unique=, point_sub=, hidden=, groupby=, commit_seq=, client_query=)` | Declare a column                 |
| `BaseComponent`                                                                      | Base class for a component; `.new_row()`, `.new_rows(n)` |
| `@define_system(namespace=, components=, permission=, depends=, retry=, call_lock=)` | Declare a transactional RPC                              |
| `@define_endpoint(namespace=, permission=)`                                          | Declare a raw (non-transactional) RPC                    |
| `SystemContext` / `EndpointContext`                                                  | The `ctx` passed into your function                      |
| `Permission`                                                                         | `EVERYBODY` / `USER` / `OWNER` / `RLS` / `GM` / `ADMIN`  |
| `elevate(ctx, user_id, ...)`                                                         | Promote a connection to authenticated                    |
| `poke(ctx, *user_ids)`                                                               | Make those users' live connections run your `on_poke`    |
| `ResponseToClient(data)`                                                             | Wrap a return value to send back to the client           |

## Minimal shape

```python
import hetu
import numpy as np


@hetu.define_component(namespace="Game", permission=hetu.Permission.EVERYBODY)
class Player(hetu.BaseComponent):
    # clients may only look up their own row by owner
    owner: np.int64 = hetu.property_field(0, unique=True, client_query="caller")
    name: str = hetu.property_field("", dtype="U32")  # strings are fixed-width!


@hetu.define_system(
    namespace="Game", components=(Player,), permission=hetu.Permission.USER
)
async def rename(ctx: hetu.SystemContext, name: str):
    async with ctx.repo[Player].upsert(owner=ctx.caller) as row:
        row.name = name
```

`hetu init` scaffolds this layout (`src/app.py` plus a package whose
`component/` and `system/` modules auto-register). The generated files are
working examples — read them first.

## Concepts, one line each

- **Component** — a typed table. Strings are **fixed-width** (`dtype="U256"`)
  and truncate; there are **no nulls** (every column has a default). `index=True`
  builds a sorted index for `range()`; `unique=True` adds a uniqueness check.
  Field names must not shadow NumPy row attributes: `size`, `item`, `shape`,
  `data`, … are rejected at definition (`row.size` would read NumPy's `size`),
  so use `bag_size`, `item_id`.
- **Composite index** — `level = property_field(0, groupby="zone")` is ordered
  by `level` within each `zone`; queries must give every group-by column:
  `range(level=(10, 20), zone=3)`, `get(name="x", zone=3)`,
  `upsert(name="x", zone=3)`, `count(level=(10, 20), zone=3)`. `count` returns
  how many rows a range holds without reading them (O(log N)): a leaderboard
  rank is `count(score=(f"({mine}", np.inf), zone=z) + 1`, and a rank across
  groups adds up each group's count. With `unique=True` it is unique within a
  group — use it instead of a concatenated `f"{a}:{b}"` unique key. Group-by
  columns: int / str / bytes only. Clients subscribe with a `group` argument; each group
  is its own zset, so a group subscription only wakes on that group's writes —
  no `point_sub` needed (it is ignored on composite indexes).
- **Commit sequence** — `seq: np.int64 = property_field(0, commit_seq=True,
  groupby="owner")` is numbered by the commit script: per group from 1,
  consecutive, in commit order, only for commits that succeed (retries and
  failures consume nothing). Leave it 0 on insert and never update it; a row
  that has a number cannot change group. Inside the transaction it stays 0 and
  uncommitted rows don't show up on that index. To get the numbers a writer's
  rows received, commit early: `seqs = await ctx.session_commit()` →
  `seqs[Comp][row.id]` (`{component class: {row id: number}}`, keyed like
  `ctx.repo`); code after the early commit runs outside the transaction and is
  not retried, and the row object's `seq` stays 0. The automatic commit after
  the System returns doesn't return numbers. Headless writers call
  `await s.commit()`, keyed by the class the repo was opened with
  (`client.table(name).comp_cls` for components declared by name). For
  binlog-style consumers read
  `range(seq=(cursor + 1, np.inf), owner=..., phantom_check=False)` and, when
  numbers are missing before `row.seq`, read that span once with
  `range(seq=(expected, row.seq - 1), owner=..., limit=-1)` (range check on)
  before skipping it (see Advanced "Binlog-style syncing"); never derive the
  next number yourself. Consumers outside the database (headless, cursor in a
  snapshot file) use `tbl.servant_seq_read(cursor, limit, group={...},
  after_id=cursor_row_id)` → `(rows, blocked)`: gaps are confirmed from one
  node's index snapshot, unreadable rows block instead of being skipped, and a
  reused number / missing cursor row / duplicate raises `CommitSeqDiverged`;
  `servant_seq_head(_many)` reads how far a group has got (alerts only, never
  to advance the cursor). Trim only rows strictly below every consumer's
  **persisted** cursor, after checking the cursor row is still the recorded
  one. Don't infer gaps from `servant_range` results.
- **Volatile components** — `@define_component(volatile=True)` marks a table as
  transient: `hetu upgrade` may **wipe** it, and it permits fast non-transactional
  `direct_set` writes. Use for runtime-only state (connections, sessions, leases,
  ephemeral leaderboards) or caches whose source of truth is elsewhere. **Never**
  for player data, currency, or anything that must survive a deploy. (→ `advanced.md`)
- **System** — an async function in a transaction. Declare *every* table it
  touches in `components=`; Systems sharing a Component land in the same
  **co-location cluster** (the unit of isolation and sharding — avoid "hub"
  tables touched by everything). CRUD through `ctx.repo[Component]`: `get`,
  `range`, `count`, `upsert`, `insert`, `update`, `delete`. Compose other
  Systems in the **same** transaction via `depends=` +
  `ctx.depend["name"](ctx, ...)`.
- **System copies / component duplicates (`:tag` sharding)** — the escape hatch
  for a hub Component that drags everything into one cluster. Append a `:tag` in
  `depends=` (`depends=("remove:ItemOrder",)`, invoked via
  `ctx.depend["remove:ItemOrder"]`): the engine duplicates the Component into a
  **separate physical sibling table** (`Order:ItemOrder`, same schema / index /
  permission) and registers a copy of the System bound to it, in its own isolated
  cluster — not generic namespacing, each copy is a real table. The System's own
  `depends=` graph is copied under the same tag too. Resolve a copy at
  load time with `Component.duplicate(namespace, tag)`, enumerate with
  `get_duplicates()`. Built-in `create_future_call:scheduler` is the canonical
  example. (→ `advanced.md`)
- **RaceCondition / retry** — commit uses optimistic version checks; on conflict
  the engine re-runs the System from the top (`retry=`, default high). So System
  bodies must be **safe to re-run**; do external / non-idempotent side effects
  only *after* commit (or after `await ctx.session_commit()`).
- **Endpoint** — a raw RPC with **no** transaction. Use only for non-DB work, or
  to call several Systems that each commit independently (`ctx.systems.call(...)`).
- **Permissions** — a System's `permission=` only gates who may call it.
  `OWNER` / `RLS` (Component-only; `RLS` needs `rls_compare=`) filter rows on
  **subscriptions** only: inside a System, `ctx.repo` reads and writes any row
  and `ResponseToClient` data is not filtered, so check the caller yourself
  (e.g. channel membership before returning chat history).
  `elevate(ctx, user_id)` is how a login System authenticates a connection.
  `ctx.user_data` (which `RLS` reads on every push) only changes in that
  connection's own calls: when someone else changes a user's membership, commit,
  then `await hetu.poke(ctx, user_id)` so each of their connections runs your
  `on_poke` System (as itself) to refresh it.
  `GM` (System/Endpoint-only) lets logged-in connections whose `ctx.group`
  starts with `"gm"` (and admins) call it; GMs otherwise read data like players.
  `ADMIN` is root-level for back-office tools only: never put a game-client
  connection (GM accounts included) in the `admin` group; in-game management
  always uses `GM`.
- **Hidden columns** — `property_field(..., hidden=True)` keeps a column out of
  every subscription push (admins included; writes touching only hidden columns
  push nothing), and clients may not subscribe by it. Systems still read/write
  it, and `ResponseToClient` data is not filtered.
- **Client queries are closed by default** — clients may only point-query `id`,
  plus the judgment column and unique indexes of `eq`-checked `OWNER` / `RLS`
  components (`owner` of `OWNER` only for the caller's own value). Open other
  indexes with `property_field(..., client_query="point" | "range" | "caller")`;
  `id` never allows ranges, so "latest N" needs an indexed timestamp column with
  `client_query="range"`. Disallowed queries return null to the client and log a
  server warning. Not part of the schema (no `hetu upgrade`); the field must
  already be indexed. On `OWNER` / `RLS` components, opening `range` on another
  index means filter-after-read (other users' rows still use up `limit`); sort
  your own rows with a composite index grouped by the judgment column instead.
- **Subscriptions** — clients `select` one row (by unique key) or `range` over an
  indexed column; the server pushes deltas via Redis pub/sub, permission-filtered.
  No polling.
- **`ctx`** — `ctx.caller` (user id, `0` if anonymous), `ctx.user_data` (per-
  connection dict), `ctx.timestamp`, `ctx.race_count`. See `system/context.py`.
- **Row ids** — every row has an int64 `id` from SnowflakeID; never assign it
  yourself. Use `new_row()` / `new_rows(n)`.

## Testing Systems & Endpoints

`hetu.testing.Sandbox` runs your app **in-process on a temp SQLite file** — unit-test
Systems and Endpoints with no Docker/Redis needed. (→ `testing/__init__.py`)

```python
import app  # your module with the @define_* decorators
from hetu.testing import Sandbox, sandbox_fixture, CallRejected, ConnectionClosed

sandbox = sandbox_fixture("Game", app)  # a pytest fixture (put in conftest.py)


async def test_rename(sandbox):
    await sandbox.call(
        "rename", "Alice", caller=1001
    )  # full Endpoint path, as user 1001
    assert (await sandbox.get("Player", owner=1001)).name == "Alice"
```

Two ways to invoke your code:

- **`call(name, *args, caller=0, group="", user_data=None)`** — the **client path**. Runs
  the full Endpoint pipeline: connection → permission/arg checks → guards → your
  `@define_endpoint`
  (or a System's auto-generated endpoint). `caller != 0` first `elevate`s a fresh
  connection (simulates a logged-in client); `group="gm"` / `"admin"` simulates a GM /
  admin connection (`ctx.group`, checked by `Permission.GM` / `ADMIN`). Returns what
  the client SDK actually receives
  (msgpack round-tripped). A guard soft-reject raises **`CallRejected`** (assert
  `.code`); an illegal call (bad permission/args, unknown endpoint, or the endpoint
  raised) raises **`ConnectionClosed`**. Each call is a fresh connection (no cross-call
  guard/rate-limit state — `@rate_limit` counting is HeTu's job, test it in
  integration).
- **`call_system(name, *args, caller=0, raw=False)`** — **bypasses the Endpoint layer**,
  runs a System directly (trusted internal call, no permission/guard/login) in a real
  transaction (auto-retries on `RaceCondition`). Default returns the client payload (
  same
  msgpack round-trip — a raw `np.int64` raises here as on the wire, `int()` it first; a
  `tuple` comes back as a `list`). Pass **`raw=True`** for the System's untouched return
  value (assert internal / nested-call results).
- **`get(Comp, **key)`** / **`range(Comp, index, lo, hi, limit=)`** read rows back
  directly (no RLS filtering); **`insert`/`upsert`** seed rows; **`flush()`** wipes all
  tables between tests.
- One app/namespace per process; a `call_system` target must reference ≥1 Component.

## Debugging a running game (`hetu call` / `get` / `range` / `shell`)

These run **in your process against the configured backend** (no server needed;
works on the SQLite dev DB). Writes use the same commit path as Systems, so online
clients get pushes. Config: `--config`, else `$HETU_CONFIG`, else `./config.yml`.
(→ `docs/en/operations.md` "Debugging from the command line", `local.py`, `cli/`)

```bash
hetu call --list                     # Systems: params, permission, components, doc line
hetu get --list                      # components, fields, which are indexed
hetu call add_gold 1001 500          # ADMIN/GM/internal Systems run as admin by default
hetu call --as 1001 buy_item 3 2     # USER Systems REQUIRE --as <uid> (exit 2 otherwise)
hetu call add_gold 1001 500 --dry-run          # run, don't commit; see `writes`
hetu call send_mail --args-file args.json      # args as a JSON array (- = stdin)
hetu get Player owner=1001           # one row by id / indexed field (no app import)
hetu get Item template=3 owner=1001  # composite index: field + every group-by column
hetu range Item owner 1001 --limit 50 --master # read master right after a write
hetu range Rank level 10 20 --group zone=3     # composite index: --group per group-by column
hetu shell -c "await call_system('add_gold', 1001, 5); show(await get('Player', owner=1001))"
```

- stdout is **one JSON line**: `ok`, `result` (raw return), `client` (what the SDK
  would get; `wire_error` if it can't be serialized — e.g. a raw `np.int64`),
  `retries`, `writes` (rows each commit inserted/updated/deleted), `warnings`,
  `target`; on failure `error_type`, `error`, `traceback`. Exit codes: 0 ok, 1 your
  code raised / timed out, 2 usage (args, identity, unknown name), 3 environment
  (no config/table, schema differs from code, writes forbidden).
- Args are JSON-parsed, falling back to strings (`str`-annotated params stay strings);
  JSON-looking args that fail to parse are rejected — use `--args-file` on
  PowerShell. Put args starting with `-` after `--`.
- It runs **your local code**: passing here does not mean the server reloaded it.
  No connection: `ctx.request` is None, `elevate` fails; give login-time
  `ctx.user_data` with `--user-data`. `hetu shell` exposes the same API as
  `Sandbox` (`call_system`, `get`, `must_get`, `insert`, `upsert`, plus `app.range`
  and `show()`); `call` is reserved for the future Endpoint path.
- Never creates or migrates tables. `CLI_ALLOW_WRITE: false` in a config limits the
  CLI to reads and `--dry-run`; every call/shell run is audited to `CLI_AUDIT_LOG`.

## Non-server processes (`hetu.headless`)

A **trusted internal process that is not a HeTu app** (a standalone battle sim, a
worker that only reads a command table and writes a report table) uses
`hetu.headless` to touch component tables directly. (→ `headless.py`, `advanced.md`)

```python
client = await hetu.headless.connect(
    backend_cfg, instance="region-1", components=[BattleCommand, "BattleReport"]
)
rows = await client.table(BattleCommand).servant_range(
    "created_at", since, float("inf"), limit=4096
)
async with client.session("BattleReport") as s:  # s[Comp] is a SessionRepository
    async with s["BattleReport"].upsert(
        id=-report_key
    ) as row:  # explicit id — headless never mints ids
        row.kind = 1
await client.close()
```

Non-transactional reads on `client.table(...)`: `servant_get` / `servant_range` /
`servant_get_many`, plus `servant_seq_head` / `servant_seq_head_many` /
`servant_seq_read` for consuming a `commit_seq` command table in order without gaps
(see the Commit sequence bullet above).

Writes go through the same `Session.commit()` path as Systems, so client
subscriptions fire identically. It reads cluster ids/schemas from the server's table
meta (tables must already exist; a mismatching local class raises `SchemaMismatch`),
does **no** permission/RLS checks, and does not initialise SnowflakeID: `insert`
needs `new_row(id_=...)` with a non-zero (by convention negative) id, and `upsert`
only creates rows when anchored on `id=`. Components in one `session(...)` must be in
one cluster; tables no System references go in `namespace="core"`. Call
`client.check_schema()` periodically and restart after `hetu upgrade`.

## Client (Unity / C#)

`hetu build` generates typed C# component classes from your definitions. The
client uses `HeTuClient.Instance` (one raw socket) or, preferred,
`HeTuSessionClient.Instance` (auto-reconnect + subscription replay):
`CallSystem(name, args...)` (or `CallSystemAwaitPush`, which returns only after
the subscription pushes the call caused have arrived), `WatchRow<T>(index, value)`,
`WatchRange<T>(index, lo, hi, limit)` (`limit` is 1..`MAX_RANGE_LIMIT`, 200 by
default; outside that the server closes the connection). Subscriptions hold a server resource and
**must be disposed** (`sub.AddTo(gameObject)`). See `unity-client.md`.
`ADMIN`-permission Components are **skipped** by codegen (no C# class emitted) —
they're server-only. A GM tool that needs one can still subscribe **untyped**
via the `DictComponent` overload and casting yourself; no generated type required.

Load-test bots, tool scripts and tests in Python use `hetu_client` instead
(`ClientSDK/python`, docs `python-client.md`, skill [[hetu-python-client]]): same
protocol and call / watch semantics, many connections per process, no auto-reconnect.

## CLI

`hetu init` (scaffold) · `hetu start --config=config.yml` (run) · `hetu upgrade`
(migrate schema — run before deploying any Component change) · `hetu build`
(regenerate the client SDK after any Component change) · `hetu call` / `get` /
`range` / `shell` (debug: call Systems, read rows — see above).

## Where to read more

- **Docs**: https://github.com/Heerozh/HeTu/tree/main/docs/en —
  `getting-started.md`, `tutorial/chat-room.md`, `concepts.md`,
  `unity-client.md`, `python-client.md`, `advanced.md`, `operations.md` (or the site
  https://hetudb.vercel.app/).
- **`hetu/llms.txt`** — a link index shipped inside the installed package.
- **Engine source** — open it to read an API instead of guessing. Locate with
  `python -c "import hetu,pathlib;print(pathlib.Path(hetu.__file__).parent)"`,
  then read: `data/component.py` (components & fields), `system/definer.py`
  (Systems & clusters), `system/context.py` (`ctx` + repo), `endpoint/`
  (Endpoints, `elevate`), `data/backend/` (`SessionRepository` CRUD),
  `testing/__init__.py` (`Sandbox` unit-test helper), `local.py` (`LocalApp`, the
  in-process runtime behind `hetu call` / `shell` and `Sandbox`), `headless.py`
  (table client for non-server processes), `CONFIG_TEMPLATE.yml` (every config key).
- **Advanced** (`advanced.md`): scheduled `FutureCalls`, `call_lock` idempotency,
  the `on_disconnect` / `on_poke` hooks (`hetu.poke`), per-connection limits, NumPy
  patterns over `range()` results, custom pipeline layers.
