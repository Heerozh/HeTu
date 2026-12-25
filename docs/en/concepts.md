---
title: "Concepts"
description: "HeTu's ECS model, subscription system, permissions, and transaction guarantees."
type: docs
weight: 30
prev: tutorial/chat-room
next: unity-client
---

This page explains the mental model behind HeTu so you can reason about
performance, transactions, and security yourself instead of guessing.

## ECS in one paragraph

HeTu uses the Entity-Component-System pattern in its own form,
not the data-mapper sense the term has acquired in some web frameworks.
**`Entities`** are implicit — every row carries an int64 `id` and that is the
entity. **`Components`** are typed tables (one per logical kind of data).
**`Systems`** are async functions that operate on those tables inside a
transaction. There is no inheritance, no per-row methods, and no central
"world" object. State lives in Redis (or SQLite in development); systems are
stateless.

## Components

A `Component` is a typed table backed by NumPy structured arrays. You declare
it with `@define_component` and one `property_field()` per column:

```python
@hetu.define_component(namespace="Chat", permission=hetu.Permission.EVERYBODY)
class ChatMessage(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0, index=True)
    text: str = hetu.property_field("", dtype="U256")
```

A few invariants that surprise new users:

- **Strings are fixed-width.** `dtype="U256"` is a 256-character UTF-32 column;
  longer values are silently truncated on assignment. This is the cost of
  NumPy C-struct like storage. Query values are not truncated, so the original
  value no longer finds the row (`get` returns None, `range` is empty), and
  `upsert` raises `ValueError` when it would create a row whose anchor value
  does not fit. Check the length of strings that come from clients (names,
  order ids and the like) with `MyComp.str_max_len("name")` before storing or
  querying them, and reject the ones that are too long.
- **Columns hold numbers, strings or bytes only.** A column annotated as `list`,
  `dict` or any other Python class is rejected when the component is defined.
  Give an enum a numeric type:
  `kind: ItemKind = hetu.property_field(ItemKind.SWORD, dtype=np.int8)`. You
  read back an integer, which compares directly to the members of an `IntEnum`.
- **Bytes columns are fixed-width too, and drop trailing `\x00`.**
  `dtype="S16"` is a 16-byte column: longer values are truncated as well (UTF-8
  text may be cut in the middle of a character and then fail to decode, so
  keep text in str columns), and shorter ones are padded with `\x00`, so
  trailing `\x00` bytes are dropped as padding (embedded ones are kept). `b"ab\x00"` reads back as `b"ab"` and is
  the same value as `b"ab"` for queries and uniqueness. A trailing `"\x00"` in
  a str column behaves the same way. Do not store binary data that may end in
  `\x00` (little-endian packed integers, msgpack, hashes, UUID bytes) as is:
  pad fixed-length values back with `.ljust(16, b"\x00")` after reading, store
  variable-length ones as hex or base64, and keep numbers in integer columns.
- **No nulls.** Every column has a default; you cannot tell whether a value
  was "set" or "still default". If you need optional data, split it into a
  separate Component and join via `owner`.
- **SQLite is for development only.** The SQLite backend emulates Redis's
  behavior on a local database file (index ordering, commit checks and
  subscription notifications all match Redis), so there is nothing to install
  and it is easy to debug, but it is not built for performance; use Redis in
  production.
- **One index type, two flavors.** Indexes are always sorted sets supporting
  `range()` queries and subscriptions (what client subscriptions may query is
  opened separately, see [What clients may query](#what-clients-may-query)).
  `unique=True` is the same sorted index
  plus a uniqueness check at commit, and it implicitly turns on `index=True`.
  `point_sub=True` declares that the index supports efficient point
  subscriptions (see [Subscriptions](#subscriptions)); it also implies
  `index=True`. Rows sharing a value are ordered by `id` ascending; snowflake
  ids grow with creation time (up to clock skew between servers), so
  `range("owner", 5, desc=True, limit=N)` returns the N most recently inserted
  rows for that value.
- **Composite indexes: ordered within a group.** Add `groupby="zone"` to a
  field to get an index grouped by `zone` and ordered by that field within each
  group; the index keeps the field's name:
  `level = property_field(0, groupby="zone")`. Queries must give every
  group-by column by equality, e.g. `range(level=(10, 20), zone=3)` or
  `get(name="abc", zone=3)`; only that group's rows are read, and the phantom
  check at commit only covers that group. With `unique=True` it is unique within
  a group, and different groups may share a value. Group-by columns must be
  integer, str or bytes fields; they can be updated, and the index entry moves
  to the new group. Giving only some of the group-by columns, a range over a
  group-by column, or a scan across groups is not supported; to count across
  groups (say, a player's server-wide rank), add up each group's `count()`,
  see [Counting without reading](advanced.md#counting-without-reading-count).
  Give string
  group-by columns enough width: an over-long value is truncated when it is
  written, so values sharing the first N characters land in the same group,
  and a group value longer than the column in a query or `upsert` raises
  `ValueError` instead of reading another group. Prefer integer ids for
  group-by columns where you can. Each group is stored as its own zset: with a
  few rows or more per group this takes less memory than one big index, while
  tiny groups (one or two rows) with long
  string group values can take up to 1.5–3.7× as much. Older HeTu versions
  cannot read the schema of a component that uses `groupby`, so do not run old
  and new versions against the same database while upgrading.
- **Commit sequence columns: numbered at commit.**
  `seq: np.int64 = property_field(0, commit_seq=True, groupby="owner")`
  declares a column numbered by the commit script, only after every check has
  passed: each group (the whole table without `groupby`) is numbered from 1,
  consecutively and in commit order, and conflicting, retried or failed
  transactions consume no numbers. Numbers only grow; deleting a row does not
  give its number back. Reading number k on one node means 1..k-1 (unless
  deleted) are readable there too, which suits binlog-style syncing; see
  "Binlog-style syncing" in [Advanced](advanced.md) for the consumer side.
    - The column is written by the commit script only: it must be 0 on insert,
      cannot be updated, and a row that already has a number cannot change its
      group-by columns. It must be `np.int64` with default 0, cannot be
      `unique` (numbering already keeps it unique within the group), there is
      at most one per component, and it cannot be another index's group-by
      column.
    - Inside the transaction it stays 0 after insert, and those rows do not
      show up on this index (they do by id and on other indexes); rows read
      back after commit, and pushed by subscriptions, carry the real number. A
      stored 0 (or a negative value) means "no number", e.g. existing rows when
      the column is added to a table that already has data.
    - Numbers can be reused: a failover that lost the last commits, a primary
      restarted from AOF / RDB after a crash, or restoring the whole database
      from a backup rolls back both data and numbers; a volatile table is
      cleared at every maintenance and starts over from 1; after importing only
      rows, or deleting a counter by hand, run `hetu upgrade` once to
      recalibrate.
    - Don't mix old and new versions. Older servers, `LocalApp`, and headless
      clients that connect by component name fail on a schema that uses
      `commit_seq` and refuse to start; but **an older headless client that
      connects with a component class does not fail**: it keeps writing rows
      without a number (0), which consumers never see. Upgrade headless clients
      before turning `commit_seq` on.
- **`namespace=` is just a label.** Any string works. A running server binds
  to exactly one namespace at startup (`--namespace`) and only its `Systems`
  and `Endpoints` are loaded; `Components` from any namespace come along for the
  ride if those `Systems` reference them. To host multiple namespaces, start
  multiple servers.
    - The exception is `namespace="global"`: its `Systems` and `Endpoints`
      are loaded into every namespace, for code shared across projects.
      `define_endpoint` defaults to `global` when `namespace` is omitted
      (`define_system` defaults to `default`). A global definition can't share
      a name with one of the namespace's own (`Systems` with `Systems`;
      `Endpoints` with `Endpoints`, counting the `Endpoint` that a `System`
      with a `permission` generates): startup fails if one does.

## Systems

A `System` is an async function decorated with `@define_system`. It declares
which `Components` it touches via `components=(...)`, and runs inside a
transaction:

```python
@hetu.define_system(
    namespace="Chat", components=(ChatMessage,), permission=hetu.Permission.USER
)
async def user_chat(ctx: hetu.SystemContext, text: str):
    row = ChatMessage.new_row()
    row.owner = ctx.caller
    row.text = text
    await ctx.repo[ChatMessage].insert(row)
```

The `ctx` argument carries the transaction (`ctx.repo[Component]`), the
caller's id (`ctx.caller`), per-connection state (`ctx.user_data`), and a
handle for calling other `Systems` (`ctx.depend["other_system"]`).

### System Clusters — the unit of isolation

The `components=` declaration is not just a hint; the engine groups `Systems`
into **co-location clusters** based on overlap. Two `Systems` whose
`components=` sets share at least one `Component` live in the same cluster.
`Systems` in different clusters never conflict and run in parallel; `Systems`
in the same cluster contend for the same set of rows.

```mermaid
---
title: Cluster example
---
graph TD;
    subgraph "Cluster 1"
        System_A --> Component1;
        System_B --> Component1;
    end
    subgraph "Cluster 2"
        System_D --> Component3;
        System_D --> Component2;
        System_C --> Component2;
    end
```

Practical consequence: declare `components=` accurately,
including extra `Components` may slow down systems.

### Calling another `System` with `depends`

A `System` can call other `Systems` and have them run **inside the same
transaction**. Declare the call up front in `depends=`, then invoke it
through `ctx.depend[...]`:

```python
@hetu.define_system(namespace="Shop", components=(Stock,))
async def add_stock(ctx, owner, qty):
    async with ctx.repo[Stock].upsert(owner=owner) as s:
        s.value += qty


@hetu.define_system(
    namespace="Shop",
    components=(Order,),
    depends=(add_stock,),
    permission=hetu.Permission.USER,
)
async def pay(ctx, order_id):
    async with ctx.repo[Order].upsert(id=order_id) as o:
        o.paid = True
        await ctx.depend["add_stock"](ctx, o.owner, o.qty)
    return hetu.ResponseToClient("ok")
```

What this buys you, and what it costs:

- **One Session, one commit.** The child `System` reads/writes through the
  same `ctx.repo[...]`, so either everything commits or `RaceCondition`
  retries the whole call from the parent's top. Reads in the transaction
  (`get`, `range`) see the rows it has already written but not yet committed,
  so if both parent and child grant an item "only when none is found", the
  call still grants just one.
- **Components inherit.** The parent transparently gains access to the
  child's declared Components — you don't need to repeat them in the
  parent's `components=`.
- **Return value passes through.** Whatever the child returns is what
  `await ctx.depend[...]()` returns. `ResponseToClient` only matters at the
  outermost `System` (the one the client RPC'd into).
- **Cluster merge.** All `Systems` linked by `depends` end up in the same
  co-location cluster as if their `components=` were unioned. This is the
  price of the shared transaction; plan your dependency graph accordingly.
- **Must be declared.** Calling a `System` that isn't in `depends=` raises at
  runtime — there is no implicit cross-`System` call.

This is the right tool for composing transactional logic. It is the wrong
tool for "I just want to reuse some code" — for that, write a plain async
helper that takes `ctx` and call it directly.

### `RaceCondition` and automatic retry

HeTu uses optimistic concurrency. Every Session keeps an `IdentityMap` of the
rows it read or wrote. On commit, the engine checks each row's version against
Redis, every range the Session read with `range` (a row added into such a range
counts as a change), and that every row the Session looked up by id and found
missing (`get(id=)`, `get_by_id`) is still missing. If anything changed
underneath, the commit aborts with `RaceCondition`
and the engine **automatically re-runs the `System` from the top**, up to
`retry=` times (default 9999).

Two implications:

- Your `System` body must be **safe to re-run**. Don't send an HTTP request
  from inside a `System` unless that request is idempotent.
- Long-running `Systems` are more likely to lose the race. Keep them short;
  push slow work into a separate `Endpoint` that doesn't hold the transaction.

## Endpoints (advanced)

`Endpoints` are the underlying RPC primitive; `Systems` are `Endpoints` with a
transactional body. You only need to write a raw `Endpoint` when:

- You want to call **multiple** `Systems` from a single client RPC, with each
  `System` committing independently.
- You want to do work that doesn't touch `Components` at all (validation,
  fan-out to external services).

```python
@hetu.define_endpoint(namespace="Chat", permission=hetu.Permission.USER)
async def whoami(ctx: hetu.EndpointContext):
    return hetu.ResponseToClient({"id": ctx.caller})
```

**Caveat:** `Systems` called through an `Endpoint` do **not** share a transaction.
Each commits on its own. If you need atomicity across multiple `Components`,
declare a single `System` that lists all of them in `components=` instead.

## Subscriptions

Clients ask the server for live row data with three operations:

- **`select(Component, key=value)`** — one row, looked up by a unique key.
- **`range(Component, index, low, high, limit)`** — a sorted slice over an
  index, refreshed on every change.
- **`table(Component)`** — the whole table: every row you are allowed to see
  up front, then per-row deltas.

Behind the scenes the `SubscriptionBroker` watches Redis pub/sub for row
changes, filters them by the client's permission level, and pushes deltas
back over the websocket. Pushes are batched every `1/UPDATE_FREQUENCY`
(100 ms by default), so a change usually reaches the client within 100–200 ms.

Subscriptions are checked against the same permission system as `Systems`, so a
client cannot subscribe to data it isn't allowed to see. Which indexes a client
may query, and how, is set by `client_query` declarations on the component; by
default only point queries on `id` (see
[What clients may query](#what-clients-may-query)).

**Subscriptions are best-effort and eventually consistent.** Under normal load
a client gets the latest data in about 99% of cases; when Redis is overloaded
(replica replication lag above ~100 ms), a client may keep stale data until
that row changes again. A notification only says "this row changed" and carries
no content, so the server re-reads the row from a random replica, which is not
necessarily the node that sent the notification. After every notification (and
after a subscription becomes active or pub/sub reconnects) the server reads
again at least one batching interval later; as long as replica lag stays within
that interval, what it reads is the latest value. Make decisions that need
strong consistency (spending currency, granting rewards, validation) inside a
`System` — write transactions are guarded by optimistic locking — rather than
relying on the subscription data a client holds.

**If you need subscription data right after a call, wait for its pushes.** A
`System` call's reply goes out right after the commit, about one batching
interval ahead of the pushes it causes. When the client sends `rpcs`
(`CallSystemAwaitPush` in the SDK), the server replies as usual and drops a
fence into the worker's subscription engine; once every change notification
received before the fence has been processed and pushed, it sends a
`["sync", id]` frame, and the SDK completes the call only then. No master
reads and no extra replica reads; the cost is that the call completes about one
batching interval later.

**Pushes have a send budget.** How fast a connection receives pushes is limited
by `SERVER_SEND_LIMITS` (each push frame takes a token; see the operations
guide). When the budget runs short, pushes keep merging on the server and
subscriptions take turns: the connection is never closed, pushes just slow
down. A commit that changes several subscriptions may then reach the client
piece by piece, some time apart, and an awaited-push call completes only after
the backlog has gone out.

**Identical queries are shared within a worker.** Subscriptions that are not
filtered by row-level security — components with `EVERYBODY` or `USER`
permission, or a caller that is an admin — are shared per query inside a worker:
connections that subscribe to the same query join one subscription, the server
reads and compares each change once, and a connection that subscribes later gets
the current result without touching the database. Public queries such as a
server-wide chat (thousands of players watching "the latest N messages"),
announcements or leaderboards therefore cost the same reads no matter how many
players watch them; what remains per connection is encoding and sending the
push. Subscriptions on `OWNER` / `RLS` components are filtered per connection
and are not shared, so their cost grows with the number of players.

What wakes a `range` up depends on the shape of the query. A **point query**
(`high` omitted, or `low == high` — `owner=me`, `zone=z`) on an index declared
with `point_sub=True` listens to the channel of that one index value and is only
notified when a row enters or leaves that value (insert, delete, or a row's
field changing to/from it). An **interval query**, and a point query on an index
without `point_sub`, listens to the whole index and is woken by any change to
any value of that index, re-running its comparison on the server (the server
logs a warning once when a point query lands here; `id` cannot declare
`point_sub`, so watch a single row by id with `select`). So for hot indexes such as
"every player watches their own inventory", declare `point_sub=True` and write
a point query — other players picking up items will not touch you:

```python
@hetu.define_component(namespace="Game", permission=hetu.Permission.OWNER)
class Item(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0, point_sub=True)
    qty: np.int32 = hetu.property_field(1)
```

The cost of `point_sub`: every time a row *enters* a value (an insert, or the
field changing to that value) the commit sends one extra notification (a Redis
PUBLISH, which is replicated to every replica). Rows leaving a value need no
notification — the subscriber already watches that row. Declare it only on
indexes that are actually point-subscribed.

A `range` on a composite (`groupby`) index always stays within one group and
must carry the group values (the `group` parameter in the client SDK). Each
group of a composite index is stored as its own zset, and a subscription
listens to that group only: it wakes up when rows enter or leave the group, or
when a row in the group changes the indexed field, and writes to other groups
never wake it. These notifications are produced by each replica as it applies
the writes, so the commit sends no extra PUBLISH: composite indexes do not need
`point_sub` (it is ignored with a warning), and even an index whose field
changes very often — such as scores ranked per season — is cheap to subscribe
to.

### When to use a table subscription

`select` and `range` subscribe to one Redis channel **per row** on the server,
so a big result set means many channels, which is slow and eats into the
per-connection quota. A client `range` covers at most `MAX_RANGE_LIMIT` rows
(200 by default); a `limit` above that, or below 1, is treated as an illegal
request and the connection is closed. A table subscription takes a
different route: on commit, the engine publishes one extra table-level
notification per modified table carrying the list of changed `row_id`s, and a
table subscription listens to that single channel — it counts as one
subscription regardless of how many rows the table has.

Public (not RLS-filtered) `select` and `range` subscriptions are shared within
a worker, so those per-row channels are subscribed once per worker, not once
per connection; for a public table of up to `MAX_RANGE_LIMIT` rows, a `range`
over the whole table (after opening `client_query="range"` on some index) is
usually enough. Table subscriptions are mainly for larger
tables, and for RLS-filtered tables where every connection sees its own slice.

That notification costs a Redis PUBLISH (replicated to every replica) on every
commit, so it is only sent for components declared with `table_sub=True`;
table subscriptions on other components are rejected:

```python
@hetu.define_component(
    namespace="Game", permission=hetu.Permission.EVERYBODY, table_sub=True
)
class PlayerName(hetu.BaseComponent):
    owner: np.int64 = hetu.property_field(0, unique=True)
    name: str = hetu.property_field("", dtype="U16")
```

The trade-off is that the subscriber is notified about **every** write to
that table (the server filters by RLS before pushing), so it only fits tables
that are "many rows, small rows, rarely change" — all player names, the guild
list, public config. Keep using `range` for hot tables (positions, HP). The
server refuses tables larger than `MAX_TABLE_SUBSCRIPTION_ROWS` (100k by
default); the per-connection count is capped by `MAX_TABLE_SUBSCRIPTION`.

A table subscription reacts to RLS both ways (a `range` does so only for rows
inside its queried range): a row that loses permission is pushed as deleted, a
row that gains it is pushed as added.

## Permissions

Every `Component` and every `System` carries a `permission=` level; `OWNER` and
`RLS` are for `Components` only, `GM` is for `Systems` only:

| Level       | Meaning                                                                                                                                                                                                 |
|-------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `EVERYBODY` | Any websocket connection, including pre-`elevate`. Useful for chat history, lobby lists, anything public.                                                                                               |
| `USER`      | Connection must have called `elevate(ctx, user_id)` first (by server). Standard "logged in" gate.                                                                                                       |
| `OWNER`     | Same as USER plus an automatic row filter `row.owner == ctx.caller` on subscriptions. Use for personal inventory, private messages.                                                                     |
| `RLS`       | Raw RLS filter. Declare `rls_compare=(operator, component_field, context_field)` on the `Component` to use a non-`owner` filter (for example, "rows whose `guild_id` matches the caller's `guild_id`"). |
| `GM`        | `Systems` only: logged-in connections whose `ctx.group` starts with `"gm"` (and admins) may call it. GMs read data like players (RLS applies, `ADMIN` `Components` are off-limits).                     |
| `ADMIN`     | Only admin connections (`ctx.group` starting with `"admin"`) may call the `System` or subscribe to the `Component`. For a server-internal `System`, use `permission=None`.                              |

`ADMIN` is a root-level permission for back-office tools (ops dashboards,
data-repair scripts and the like): its subscriptions skip RLS, and it can
subscribe to engine-internal tables such as `Connection` as well as anything the
app marks `ADMIN`. Never put a game-client connection in the admin group, not
even a GM's: if such an account leaks, it can see every player's data and call
every `ADMIN` `System`. In-game management (GM commands, customer-service tools
and so on) always uses `GM`.

`OWNER` and `RLS` only take effect on subscriptions (`select` / `range` / table
subscriptions): the server checks every row against the caller (admin
connections are not filtered) and never pushes rows the caller may not see.
Reads and writes through `ctx.repo` inside a `System` are **not** checked
against row-level permissions — a `System` with `permission=USER` can read and
modify anyone's rows of a `permission=OWNER` `Component`, and whatever it
returns through `ResponseToClient` is not filtered either. A `System`'s
permission only decides who may call it. This is by design: trades, guild
settlements and the like have to read and write other players' rows.

So before a `System` returns data to the client, or modifies someone else's rows
based on arguments from the client, it has to check that the caller is allowed
to. For example, a `System` that fetches a channel's message history should
first confirm that `ctx.caller` is a member of that channel, then read and
return the messages.

To hide a column from clients (server-internal state, secret roles and the
like), declare `hidden=True` on the field:

```python
@hetu.define_component(namespace="Game", permission=hetu.Permission.EVERYBODY)
class Player(hetu.BaseComponent):
    name: str = hetu.property_field("", dtype="U32")
    role: str = hetu.property_field("", dtype="U16", index=True, hidden=True)
```

Rows pushed by subscriptions (`select` / `range` / table subscriptions) never
carry `hidden` columns, for admin connections too, and a write that only
changes `hidden` columns is not pushed at all, since the client could not see
the difference. Clients cannot subscribe by a `hidden` column either: even
without its values, a query condition such as a `range` on `role` equal to
`"werewolf"` would reveal it, so a `hidden` field cannot declare `point_sub`.
The same goes for a composite index whose group-by column is `hidden`: clients
cannot subscribe to it by group.
Like row-level permissions, `hidden` only applies to subscriptions: `Systems`
read and write it as usual, and data returned through `ResponseToClient` is not
filtered; classes generated by `hetu build` leave the column out. Changing
`hidden` requires `hetu upgrade`, just like changing permissions (only the
schema version is updated, no data is moved).

### What clients may query

Client subscriptions (`select` / `range`) may only use indexes that are opened
for them, and almost everything is closed by default:

- **Open for point queries by default:** `id` of every component; and on RLS
  components whose check is equality (`OWNER` always is), the judgment column
  and `unique` indexes, where `owner` of an `OWNER` component only allows the
  caller's own value. RLS components with any other check (say
  `rls_compare=("le", ...)`) only open `id`: the rows a client can see spread
  over many judgment values, so point queries one value at a time would list
  them all.
- **Every other index is closed**; open it with `client_query` on
  `property_field`:
    - `"point"`: point queries, i.e. `select`, or a `range` with `high` omitted
      or `low == high`;
    - `"range"`: point and range queries, at most `MAX_RANGE_LIMIT` rows each;
    - `"caller"`: point queries for the caller only: the value must equal the
      logged-in user id (`ctx.caller`).

```python
@hetu.define_component(namespace="Game", permission=hetu.Permission.EVERYBODY)
class Room(hetu.BaseComponent):
    # Room code: only clients that know the code can find the room
    code: str = hetu.property_field("", dtype="U32", unique=True, client_query="point")
    # Leaderboard
    score: np.int32 = hetu.property_field(0, index=True, client_query="range")
    # Find the rooms you opened, but not other people's
    owner: np.int64 = hetu.property_field(0, index=True, client_query="caller")
    # Not declared: clients cannot query by it
    zone: np.int32 = hetu.property_field(0, index=True)
```

Closed by default to stop enumeration: on a public table a range query needs no
guessing, it can page from the smallest value to the largest and list the whole
table; point queries on guessable values (auto-increment account ids, small
grid cell numbers) can walk through every value too, and rate limits only slow
that down. So open only what you need. For "only clients that know the code can
find it", open point queries only and make the value a random token (generate
it in a `System` with something like `secrets.token_hex(16)`).

- **`id` never allows range queries**: that would list the whole table. To fetch
  the latest N rows, open `"range"` on an indexed timestamp column (such as
  `created_at_ms`) and query it with `desc`. Ids are snowflake ids (millisecond
  timestamp + worker id + sequence): guessable, not secrets. Real secrets do not
  belong in public tables.
- **Disallowed queries**: the client gets null, as if it had no table
  permission (`WatchRange` gets null even with `force=true`, not an empty
  subscription), and the connection stays open; the server logs a warning
  naming the component, the index, the kind of query and the declaration to
  add. Keep an eye on the server log while developing the client.
- **Defaults cannot be closed**: a declaration overrides the default, but only
  with another kind of query; use `"caller"` to make it stricter.
- **Default point queries leak timing**: when a row is found but not visible,
  the server runs a subscription setup (subscribe, read the row, unsubscribe)
  before replying, so the reply is slower than when nothing matches; with a few
  tries a client can tell whether a value has a row, e.g. whether an email is
  registered. `owner` of an `OWNER` component only allows your own id, so it is
  not affected; mark sensitive `unique` columns (emails, phone numbers)
  `hidden`, or move them to an `ADMIN` component.
- **Table subscriptions ignore `client_query`**: a component declared with
  `table_sub=True` can still be subscribed as a whole, giving every row the
  client can see.
- **Opening `"range"` on another index of an RLS component is allowed**, but
  such queries filter after reading: `limit` counts rows before filtering, so
  other users' rows still use up the window and you may get nothing back; while
  subscribed, a row inserted by someone else can push one of your rows out of
  the window and the client sees it deleted; and your own row can be used as a
  probe to find out other users' index values. To sort your own rows by another
  field, use a composite index grouped by the judgment column, such as
  `slot = property_field(0, groupby="owner", client_query="range")`, and give
  your own id as the group value.
- `client_query` is only an access rule at the subscription entry, not part of
  the schema, so changing it needs no `hetu upgrade`. The field must already be
  indexed (it does not create an index), cannot be `hidden`, and `"caller"`
  needs an integer field. Admin connections are not restricted; reads and
  writes in `Systems` are not affected.

## Transactions

Every `System` call opens a `Session`. A Session holds an `IdentityMap` (the set
of rows touched), routes reads and writes through `SessionRepository` per
`Component`, and commits all writes atomically at the end. If two Sessions
conflict on a row, the second to commit raises `RaceCondition` and the engine
retries.

There is no need `BEGIN` / `COMMIT` — `Systems` are the transaction boundary.
If you need multiple steps that share a transaction, put them in one `System` or
use [`depends`](#calling-another-system-with-depends).
If you need early commit,
use [session_commit](advanced.md#early-session_commit--session_discard)

## Where to next

- **[Operations](operations.md)** — production deployment, Redis topology,
  load balancing.
- **[API Reference](api/)** — generated reference for every public symbol.
