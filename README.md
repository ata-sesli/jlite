# JLite

JLite is a programmable distributed storage orchestration layer for Zova.
The fixed stack is Go, Zova, and NATS JetStream. The first distribution
strategy is owner–standby. See the [implementation plan](IMPLEMENTATION_PLAN.md).

**Experimental Zova 2.0 integration.** A fixed owner can serve local writes
and replicate asynchronously to read-only standbys through JetStream.
Writes default to local commit. Each namespace can require publication, standby
receipt or standby application. Standby reads can lag unless given a token.
Managed owners support cooperative retirement, planned switchover, and
promotion after revocation, either operator-triggered or automatic. All are
experimental. Automatic failover is off unless a node enables it. Distributed
transactions under fixed ownership are experimental and not production-ready.

Use a fresh data directory. The controller rejects older protocol versions,
and the writer rejects incompatible namespace schemas. Keep existing data
separate. There is no automatic migration.

## Build and test

The Linux build pins Go **1.27.1** and Zig **0.17.0**. The Go v2 bindings
and C ABI come from the same [Zova commit](https://github.com/ata-sesli/zova/commit/88b643f0dc537f7a4a9ce569315770db56b96f90)
(**2.0.0-alpha.1**, format 16). The NATS Go client is **1.54.0** and the
test server is **2.15.0**.

For local development, install Go 1.27.1, Zig 0.17.x, curl and a C compiler.

```sh
sh scripts/setup-zova.sh
sh scripts/go.sh build -o .local/jlite ./cmd/jlite
sh scripts/go.sh test -race -count=1 -v ./...
sh scripts/go.sh vet ./...
```

Package `jlite` holds the configuration, requests, results and errors, with no
Zova or NATS dependency. Package `jlite/cluster` opens runtimes and nodes and
runs replication, placement, switchover and transactions. The Zova storage
engine is internal.

Setup verifies the source archive checksum and builds the native library
under `.local`. The Go wrapper selects that library and its matching headers.
The controller uses plain WAL for its single database. Namespace databases
require CWAL. Revalidate the integration against stable Zova 2.0 before
relying on its guarantees.

### Supported platforms

Linux/amd64 on Fedora 45, through the Podman development image, is the only
tested platform. There the full race suite passes, including native
replication of CWAL namespaces. macOS and Windows are untested.

Two tests are opt-in. `TestFailureDiskExhaustion` needs a small dedicated
filesystem, such as `--mount type=tmpfs,destination=/full,tmpfs-size=128m`
in Podman, named by `JLITE_FULL_DISK=/full`. `TestBenchmarkMatrix` runs the
benchmark matrix in [benchmarks/native.md](benchmarks/native.md) when
`JLITE_BENCHMARK_OUTPUT` names its results file.

## Run locally

Start the built-in owner with a private data directory and Unix socket.

```sh
.local/jlite serve --node owner --data .local/data --socket .local/control.sock
```

From a second terminal, write a record, read it, and inspect the namespace.

```sh
.local/jlite ctl --socket .local/control.sock put request-1 greeting hello
.local/jlite ctl --socket .local/control.sock get greeting
.local/jlite ctl --socket .local/control.sock status
```

Values in JSON read responses are base64-encoded bytes. Press Ctrl-C in the
server terminal to drain admitted writes and close storage.

### Metrics

`Runtime.Metrics()` returns the node's counters since it opened and each
hosted namespace's current figures; `ctl metrics` prints them as JSON.
`serve --metrics-addr 127.0.0.1:9464` also serves them at `/metrics` in the
Prometheus text format. The endpoint has no authentication, so bind it to a
trusted address. Every series carries a `node` label; per-namespace series
add `namespace` and `role`.

| Area | Series |
|---|---|
| Writes | `jlite_writes_total{result}`, `jlite_write_replays_total`, `jlite_writes_forwarded_total`, `jlite_write_conflicts_total`, `jlite_write_conflict_retries_total`, `jlite_write_seconds` |
| Replication | `jlite_producer_lag_bytes`, `jlite_publication_lag`, `jlite_standby_received_lag{standby}`, `jlite_standby_applied_lag{standby}` |
| Storage | `jlite_disk_bytes`, `jlite_free_bytes`, `jlite_retained_history_bytes`, `jlite_transport_bytes` |
| Bootstrap | `jlite_bootstraps_total`, `jlite_bootstrap_bytes_total`, `jlite_bootstrap_seconds`, `jlite_bootstrap_verification_failures_total` |
| Transactions | `jlite_transaction_prepare_seconds`, `jlite_transaction_decision_seconds`, `jlite_transactions_total{outcome}`, `jlite_transaction_unresolved_participants` |
| Change tracking | `jlite_tracking_consumer_lag{table}`, `jlite_tracking_retained_bytes{table}`, `jlite_tracking_expired{table}` |
| Ownership | `jlite_ownership_epoch`, `jlite_ownership_changes_total{kind}`, `jlite_promotion_seconds` |
| Recovery | `jlite_open_seconds`, `jlite_standby_catch_up_seconds`, `jlite_rebootstraps_total`, `jlite_namespace_ready` |

Durations are summaries (`_sum`, `_count`) with a `_max` gauge. Lags are in
commits, measured on the owner against its published position: the history
head for publication lag, and each standby's last report for received and
applied lag. A standby reports no lag of its own. Writes count where the
owner answered them; a node that forwards a write counts it only as
forwarded. Promotion time is the successor's takeover after a switchover or
revocation, not the time since the old owner stopped. Catch-up time runs from
a standby's start to its first pass with nothing left to apply. The counters
restart with the process.

The Podman demo uses an isolated local container and a persistent volume.

```sh
sh scripts/podman-demo.sh build
sh scripts/podman-demo.sh up
sh scripts/podman-demo.sh status
sh scripts/podman-demo.sh ctl put request-1 greeting hello
sh scripts/podman-demo.sh ctl get greeting
sh scripts/podman-demo.sh stop
```

### Three-node Podman cluster

`scripts/cluster.sh` runs a managed three-node cluster in rootless Podman on
one host, for occasional distributed qualification rather than every change.
Nodes `a`, `b` and `c` each run in a container next to their own NATS server,
`nats-a`, `nats-b` and `nats-c`, which form one JetStream cluster over TLS
with a private CA. Node X and `nats-X` share the network `jlite-site-X`, and
the servers route over `jlite-core`. Each node is limited to `NODE_CPUS`
(default 1) and `NODE_MEMORY` (default `1g`); `NODE_CPUSET="2 3 4"` pins the
nodes and `NODE_LIMITS` adds `podman run` flags, such as
`--device-write-bps /dev/sda:50mb`. CPU set and I/O limits need the `cpuset`
and `io` controllers delegated to the user.

```sh
sh scripts/cluster.sh build                 # jlite and nats-server into .local/cluster/bin
sh scripts/cluster.sh up                    # owner a, standbys b and c of project:alpha
sh scripts/cluster.sh status
sh scripts/cluster.sh ctl a put request-1 greeting hello
sh scripts/cluster.sh ctl b get greeting 1
sh scripts/cluster.sh kill a                # also stop, start: a b c nats-a nats-b nats-c
sh scripts/cluster.sh isolate b             # cut site b off the other brokers
sh scripts/cluster.sh cut b                 # cut node b off its broker
sh scripts/cluster.sh heal b
sh scripts/cluster.sh down                  # keep volumes; reset also removes them
```

`up` provisions the control stream with three replicas through
`jlite provision-control --config FILE --node NAME`, which switchover, promotion and
transactions need. Nodes serve with `--failover-after 10s` (`FAILOVER_AFTER`),
so a nominated standby takes over a crashed or isolated owner.

## Namespaces and recovery

Supply a JSON file with `serve --config cluster.json --node a` for multiple
namespaces. Include the data and socket paths as in the example above.

```json
{
  "nodes": ["a"],
  "namespaces": [
    {"namespace": "project:alpha", "owner": "a"},
    {"namespace": "project:beta", "owner": "a", "policy": {"read": "owner"}}
  ],
  "limits": {"max_request_bytes": 131072, "batch_wait": "1ms"}
}
```

`batch_wait` defaults to zero: the writer commits the writes already queued
at once. A positive wait collects more writes into each batch before
committing.

Use `ctl namespaces` to inspect the assignments and `ctl --namespace project:alpha`
before a namespace-specific command. The current policy defaults are
`owner-standby` placement with zero standbys, local reads and writes, and
`recovery: none`. Startup rejects unsupported policies.

The controller records the node identity, accepted configuration, local revision,
and pending, opened, or blocked namespace work in `node/control.zova`.
Owners use `namespaces/<namespace>/main.zova`. Standby sets live in private
generation directories under their namespace. Keep the controller and namespace
directories together. A missing initialized owner database blocks that namespace.
After correcting a failed open, retry it with
`ctl --namespace project:alpha retry-open`. This leaves healthy namespaces running.

### Bound stores and relational tables

A namespace can declare bound stores and relational tables. The declared
stores and tables are the namespace's first schema (version 0);
`Runtime.AddStores` and `Runtime.RemoveStores` add and remove stores and
`Runtime.ChangeSchema` changes tables later (see Online maintenance). At version 0, reopening with different tables
fails with `ErrIdentityMismatch`; after a change, the namespace's own schema
applies whatever tables the declaration lists. The declared stores must be the
stores the namespace was created with, also after some of them were
removed, or opening fails.

```json
{"namespace": "project:alpha", "owner": "a",
 "stores": [{"role": "vector", "name": "default"}, {"role": "object", "name": "media"}],
 "tables": [{"name": "users", "primary_key": ["id"], "columns": [
   {"name": "id", "type": "integer"}, {"name": "name", "type": "text", "not_null": true},
   {"name": "avatar", "type": "blob"}]}]}
```

Store roles are `object`, `vector` and `graph`, at most 30 per namespace. Store
files sit beside `main.zova` as `main.<role>.<name>.zova`, and each store member
keeps its own request results and progress (see Objects, Vectors and Graphs
below). Tables live in the main member. Column types are `integer`, `real`,
`text` and `blob`.

A row mutation sets `Table` and `Row`, JSON cells by column name: numbers for
`integer` and `real`, strings for `text`, base64 strings for `blob`, and `null`.
`insert` fails with `ErrRowExists` when the key is present, `update` fails with
`ErrRowNotFound` when it is missing, `upsert` inserts or updates the given
columns, and `delete` removes the row by key. A rejected request commits none of
its mutations and does not stop the rest of its batch. Read one row with
`ReadRequest{Table, PrimaryKey}`; `ReadResult.Row` holds its cells.

Query a table with `ReadRequest{Table, Where, After, Limit}`. `Where` holds
JSON cells by column name and matches rows equal in every one (`null` matches
NULL). Rows come in primary-key order, at most `Limit` (up to 1,000) and about
`MaxRequestBytes` of cells, in `ReadResult.Rows`. `More` reports rows beyond
the page; pass the last row's key columns as `After` for the next page. A query
runs on one snapshot, on the owner or a standby. Queries are not SQL: there is
no ordering, projection, join or range filter.

### Objects

Object mutations name an object store in `Store` (empty means `default`) and
a content address in `Key`: the lowercase hex SHA-256 that `jlite.ObjectID`
returns. `object_put` stores `Value` as a whole object. Larger objects are
uploaded as `object_chunk` writes, each chunk at most 64 KiB and
`MaxValueBytes`, followed by one `object_assemble` that lists the chunk
addresses and sizes in order. Assembly verifies every chunk and the whole
object's hash; a missing chunk or a wrong hash rejects the write with
`ErrInvalidRequest` and stores nothing. `object_delete` removes an object; a
missing one is not an error. Storing content that is already present succeeds.

`jlite.ObjectRequests(namespace, store, requestID, data, limits)` builds these
writes within the limits and returns the object's id. Send them in order, each
retried unchanged until it succeeds. `jlite.ObjectStream` does the same from an
`io.Reader`, sending each write through a callback as it reads, so an upload
never holds the whole object. With the default limits one assembly covers
about 90 MiB. Chunks of an upload that is never assembled stay stored until
`object_chunk_delete` removes them; it removes only chunks no object uses.

A write changes one member: the main database or one store. Each store has its
own batching writer, on its own handle, and its own request ledger, so store
writes commit concurrently with main writes and with other stores. A store
write's `Sequence` and request epoch count that store's writes only; take
them from `NodeStatus.Stores`, not `RequestEpoch`. Drain, switchover and
promotion cover every store writer, and a standby replicates store files like
main.

Read an object with `ReadRequest{Store, Object, Offset, Length}`. It returns up
to `Length` bytes (zero: up to `MaxValueBytes`) in `Value`, and the object's
size in `Object.Size`. With `Manifest: true` it returns the chunk list
instead. Owners and standbys serve object reads like record reads;
`MinSequence` refers to the store's sequence.

### Vectors

Vector mutations name a vector store in `Store` and a collection in
`Collection`. `vector_collection_create` sets `Dimensions` and `Metric`
(`cosine`, `l2` or `dot`); creating it again with the same options succeeds,
with other options it is rejected. `vector_put` stores or replaces `Vector`, a
list of float32 values, as vector `Key`. `vector_delete` and
`vector_collection_delete` succeed when nothing is there.

`ReadRequest{Store, Collection, Key}` returns one vector in `Vector`.
`ReadRequest{Store, Collection, Vector, Limit}` runs an exact search and
returns the `Limit` nearest in `Matches`, lowest distance first. Both report
the collection in `Collection`. With the default limits a search returns at
most 157 matches.

`Runtime.SearchVectors(ctx, requests, limit)` runs one search per namespace,
up to 16, each as `Read` serves it, and merges the results: the `limit`
nearest by distance, then namespace and id. The collections must have the same
dimensions and metric; a namespace without the collection contributes nothing.
Any failed search fails the whole search.

### Graphs

Graph mutations name a graph store in `Store` and a graph in `Graph`. Graph
names, node kinds and edge types use ASCII letters, digits and `_ . : -`.
`graph_node_put` stores node `Key` with `Kind`. `graph_edge_put` adds an edge
from node `Key` to node `To` with `EdgeType`; both nodes must exist. Deleting a
node also deletes its edges. Creating an existing graph or edge, and deleting a
missing graph, node or edge, succeed.

`ReadRequest{Store, Graph, Key}` returns the node in `Nodes`. With `Direction`
(`out` or `in`) and `Limit` it returns the node's neighbours; with `Depth` (up
to 32) and `Limit` it walks from the node, each step with its `Depth` and the
node it came `From`. `EdgeType` restricts either to one edge type.

### From the command line

`ctl write FILE` sends a `WriteRequest`, `ctl read FILE` a `ReadRequest`, and
`ctl search LIMIT FILE` a federated vector search: a JSON array of
`ReadRequest`s, one per namespace. `ctl schema` prints the namespace's current
schema, `ctl change-schema FILE` applies a table list and `ctl add-stores
FILE` and `ctl remove-stores FILE` add and remove stores named by a JSON array
of `{"role", "name"}` (see Online maintenance). `-` reads the file from stdin. A write or read without a
namespace uses `--namespace`, or the node's only namespace. Write requests and
table lists use the snake_case fields shown above; read requests use the Go
field names, as `ReadResult` prints them. Values and blob cells are base64.

```sh
echo '{"request_id":"u1","mutations":[{"operation":"insert","table":"users","row":{"id":1,"name":"Ada"}}]}' |
  jlite ctl --namespace project:alpha write -
echo '{"Table":"users","Where":{"name":"Ada"},"Limit":10}' | jlite ctl --namespace project:alpha read -
echo '[{"Namespace":"project:alpha","Store":"default","Collection":"docs","Vector":[1,0],"Limit":5}]' |
  jlite ctl search 5 -
```

## Experimental owner and standby

Use a dedicated authenticated JetStream account for the cluster. Set
`JLITE_NATS_URL`, `JLITE_NATS_USER`, and `JLITE_NATS_PASSWORD` in each service's
environment with separate credentials. Use `tls://` outside loopback. Credentials
stay out of the cluster file and controller. Go callers set `NodeOptions.Broker`
on the result of `cluster.DefaultNodeOptions()` and use `cluster.OpenRuntime`.

Save this shared assignment as `cluster.json`.

```json
{
  "nodes": ["a", "b"],
  "namespaces": [
    {"namespace": "project:alpha", "owner": "a", "replicas": ["b"]}
  ]
}
```

Start the owner first. Run the second command in the standby's environment.
Use separate persistent data directories and sockets.

```sh
.local/jlite serve --config cluster.json --node a --data .local/a --socket .local/a.sock
.local/jlite serve --config cluster.json --node b --data .local/b --socket .local/b.sock
```

For a fresh namespace, the first write returns sequence 1. Use the returned
sequence as the last argument to wait for local application on the standby.

```sh
.local/jlite ctl --socket .local/a.sock put request-1 greeting hello
.local/jlite ctl --socket .local/b.sock get greeting 1
.local/jlite ctl --socket .local/b.sock status
```

### Managed standby placement

Leave `cluster_id` out for static assignments. To experiment with live changes,
start with a dedicated JetStream account, fresh directories and the same seed
file on every node. For example, start `a` and then `b` as above with this file.

```json
{
  "cluster_id": "east",
  "nodes": ["a", "b"],
  "namespaces": [{"namespace": "project:alpha", "owner": "a"}]
}
```

The node list is an allowlist. Each node registers a random identity persisted
in its controller. A second directory cannot claim an existing name. Never
clone a controller or run two copies of a node. Keep the seed unchanged,
including the original replica lists, policies, limits and ordering. The
owner initializes each namespace once. Subsequent placement comes from
JetStream. Managed owners maintain native history even with zero standbys.

Run these commands against the owner. Set `REV` to the `placement.revision`
returned by the first command. Use the new revision from the addition as
`NEXT` when removing the standby.

```sh
.local/jlite ctl --socket .local/a.sock --namespace project:alpha placement
.local/jlite ctl --socket .local/a.sock --namespace project:alpha add-standby b "$REV"
.local/jlite ctl --socket .local/b.sock namespaces
.local/jlite ctl --socket .local/a.sock --namespace project:alpha remove-standby b "$NEXT"
```

Go callers use `Runtime.Placement`, `AddStandby` and `RemoveStandby`. A change
requires the current revision. After a conflict, timeout or lost reply, check
`placement` before deciding whether another change is needed. The owner drains
and reopens just the affected namespace during a change. Requests can fail
briefly. Use the original request identity when retrying a write.

A successful change records desired membership. Nodes reconcile at startup
and whenever the control stream stores a placement record, with a one-second
fallback. Check `AssignmentRevision`, `Ready`, `PlacementError`
and the owner's `Standbys` reports for local progress. Use a token wait to
verify catch-up. Only reports for the current revision count. Removal must
preserve the configured acknowledgement count. Removed nodes stop serving
the namespace and retain their local files for possible rejoining. Revoke
broker access separately when retiring a node.

Managed data requests check JetStream at admission and fail if authority
cannot be verified. Controller Zova records the accepted assignment and
pending work. A restart reads current authority before resuming. A missing
or replaced control stream blocks an initialized controller. This experiment
assumes trusted operators, a single owner process and a dedicated account.
It provides no ownership transfer, promotion or distributed fencing.

### Ownership epochs and planned retirement

Managed placements include `owner_identity` and `ownership_epoch`. The first
grant uses the owner's registration sequence in the pinned JetStream control
stream. Its scope is one namespace and one registered owner. A membership
edit advances `revision` while preserving that grant. A terminal revocation
advances the ownership epoch once. No operation issues a successor grant.

Pass `--ownership-epoch` to `get`, `put` or `delete` to reject a different
grant. The Go field is `OwnershipEpoch` on `ReadRequest` and `WriteRequest`.
Zero selects the current grant at admission. Keep `--request-epoch` separate.
That value belongs to the retry identity and must stay fixed on retries.
Use fresh managed directories and a dedicated account for this experiment.
Older managed assignments without identity and epoch are rejected. There
is no automatic migration. Static replication keeps its original epoch.

| Owner command | Effect |
|---|---|
| `nominate-standby b REV` | Record a candidate after the registered standby reports receipt and application through a sampled native owner token. |
| `withdraw-standby b REV` | Remove the nomination while keeping the standby assigned. Required before removing a candidate. |
| `drain` | Stop new writes on the whole local runtime and wait for accepted work, including pending batches and durability waits. With `--namespace`, stop and wait for that namespace only; the runtime's other namespaces keep serving. |
| `fence-owner REV` | Permanently revoke the drained local owner's grant for this namespace. **This leaves the namespace offline.** |
| `revoke-owner REV` | Revoke the owner's grant from any managed node, without the owner's cooperation. **This leaves the namespace offline.** See [authority confirmation](#authority-confirmation-and-revocation). |
| `switchover b REV` | Hand the drained local owner's grant to nominated standby `b`. See [ownership transfer](#ownership-transfer). |
| `promote REV` | On a nominated standby, take over a revoked namespace from its confirmed cut. See [ownership transfer](#ownership-transfer). |

Use `ctl --socket .local/a.sock --namespace project:alpha` before each
namespace command. Replace `REV` with the current `placement.revision`.
Run `ctl --socket .local/a.sock drain` without a namespace to drain the whole
runtime. `fence-owner` and `switchover` accept either drain. Go callers use
`Runtime.NominateStandby`, `WithdrawStandby`, `Drain`, `DrainNamespace`,
`FenceOwner`, `RevokeOwner`, `Switchover` and `Promote`.

The `candidates` list records each nominated registration and its sampled
`applied_token`. This evidence can become stale on the very next write.
Nomination grants no promotion rights. It does not change acknowledgement
counts or establish safety with outstanding transaction votes or resolutions.

Drain keeps reads and replication running. A timeout during draining leaves
write admission closed. Retry the drain to wait for completion. Restarting
ends a process-local drain unless the namespace was fenced. A drained
namespace also refuses membership changes and index builds; after its owner
is fenced, the runtime forwards the namespace's writes like any other it does
not own.

**Use fencing only for permanent retirement in a disposable cluster.**
After a successful drain, the owner checks the revision and waits for
publication progress through its final native token. It closes the writer
and records the revocation intent in controller Zova before the conditional
JetStream update. Once recorded, the intent survives restart even if the
command returns an error. Recovery can retry only against the original
grant and revision. Inspect `placement` for the resulting `fence_token`.
There is no unfence, transfer or promotion command.

Only a reachable, cooperating owner can run this procedure. It also ends
the owner's authority chain at the drained cut. An isolated owner can still
commit a previously admitted write locally, but it cannot confirm it. Neither
a timeout nor a higher epoch proves that a remote writer has stopped. Protect
the original controller directory and its lock. Copies, rollback of durable
storage and programs that bypass JLite are outside this experiment.

### Authority confirmation and revocation

A managed owner confirms its local commits before it acknowledges a write or
publishes an envelope. Each confirmation is a record on
`jlite.v3.control.authority.<namespace>` in the control stream. It names the
owner, its registration identity, the ownership epoch, the native commit token
and the request sequence. The stream stores it only if the subject's last
record is still the one the owner built on, so the subject holds one chain.
Concurrent batches share a confirmation. A record whose reply was lost is
resent unchanged and is found again by its message ID or as the chain head.

A write result reports three separate facts:

| Fact | Evidence |
|---|---|
| Local commit | Nonzero `Sequence` and `CommitToken` |
| Authoritative confirmation | `Confirmed` is true |
| Durability acknowledgement | `Acknowledged` names the namespace policy that was met |

The policy wait starts after confirmation, and both share one timeout
(default 3 seconds). `ErrUnconfirmed` means the commit is local and its
confirmation outcome is unknown, for example when the owner cannot reach the
broker. Retry the same request. `ErrOwnerRevoked` means the grant was revoked
before this commit was confirmed. That commit stays in the owner's database
but is never published or acknowledged. A revoked owner refuses every later
write, including retries of confirmed requests. A commit token at or below
the placement's `fence_token` was confirmed.
Owner status reports `Confirmed`, the last confirmed native position, and
`Revoked`.

`revoke-owner REV` (Go: `Runtime.RevokeOwner`) works from any managed node,
including while the owner is unreachable. It appends a terminal revoke record
to the chain. It then updates the placement with `revoked`, the last
confirmed cut as `fence_token` (empty if nothing was confirmed) and the next
ownership epoch. A repeated or concurrent call returns the same placement.
An owner that reads its revoke record refuses writes and reads for the
namespace and does not reopen it. A revoked owner holding a prepared
transaction keeps the hold and the native prepare. Nothing resolves them
until a successor exists. The coordinator decides abort, and the other
participants resolve and release their holds.

**Revocation is acknowledgement fencing, not storage fencing.** Once
`RevokeOwner` returns, the old owner can no longer obtain a confirmation, so
no later write succeeds. An isolated owner can still commit admitted work
locally until it observes the revocation. It does not fence reads per
request either: until then, it can serve its local snapshot, including
unconfirmed commits. There is no unrevoke. `promote` builds a successor from
the confirmed cut, which excludes that work; see
[ownership transfer](#ownership-transfer).

### Consistency and acknowledgement policies

Set `policy` on each namespace. For example, these two assignments can share
one runtime and controller.

```json
{
  "nodes": ["a", "b"],
  "namespaces": [
    {"namespace": "orders", "owner": "a", "replicas": ["b"],
     "policy": {"read": "at_least", "write": "applied", "required_standbys": 1, "timeout_ms": 3000}},
    {"namespace": "events", "owner": "a", "replicas": ["b"],
     "policy": {"read": "local", "write": "published"}}
  ]
}
```

In managed mode, every policy first waits for
[authority confirmation](#authority-confirmation-and-revocation).

| Write policy | When JLite returns success |
|---|---|
| `local` (default) | The owner committed the transaction. |
| `published` | The owner confirmed the complete envelope in its file-backed JetStream stream and recorded publication progress. |
| `replicated` | The requested number of assigned standbys reported native receipt through the commit token. |
| `applied` | The requested number reported application through the token. |

For `replicated` and `applied`, set `required_standbys` to a positive count
within the current replica list. Any distinct assigned standbys can satisfy it.
An offline node never lowers that count. All nonlocal policies require a
replicated namespace. Their wait starts after commit and defaults to 3 seconds.
Set `timeout_ms` to 1–60000 to override it. A shorter client deadline wins.

Read mode `local` serves the local snapshot. `owner` requires the caller to
contact the assigned owner. Either accepts an optional minimum token. Mode
`at_least` requires a token on every read and a replicated namespace. The Go
API exposes `WriteResult.CommitToken`, `ReadRequest.CommitToken`, and
`Runtime.WaitReceived` / `Runtime.WaitApplied` on standbys. A token is an opaque
base64url string from a write to the same namespace and history. Receipt alone
does not make the data readable. `Get` checks immediately and `Read` waits
until both the token and any minimum application sequence are satisfied.

Use the `write.CommitToken` from the first command as `TOKEN` in the others.

```sh
.local/jlite ctl --socket .local/a.sock --namespace orders put order-1 key value
.local/jlite ctl --socket .local/b.sock --namespace orders wait-received "$TOKEN"
.local/jlite ctl --socket .local/b.sock --namespace orders wait-applied "$TOKEN"
.local/jlite ctl --socket .local/b.sock --namespace orders --token "$TOKEN" get key
```

The CLI waits up to 3 seconds for reads and standby waits. A different or
retired history returns `ErrObsoleteHistory`. Owner status includes per-node
`Standbys` reports. `SkippedThrough` marks a bootstrap boundary below which
publication of individual envelopes cannot be inferred.

### Request forwarding

A node with a broker connection accepts requests for any namespace. A write
on a standby or on a node that hosts no copy goes to the current owner: the
assignment's owner in static configuration, the authoritative placement when
managed. Reads go to the owner only when the node hosts no copy, or under the
`owner` read policy. The request keeps its identity, so retrying it on any
node returns the original commit. A request without an ownership epoch is
bound to the owner's current epoch, and an owner that has lost the namespace
rejects it with `ErrOwnershipEpoch`. Errors keep their kind across the
forward, so `errors.Is` works as for a local call.

`ErrOwnerUnreachable` means the request never reached the owner and did not
execute. Any other failure of the forward, such as a timeout, leaves the
outcome unknown: retry with the same request. A request without a deadline
gets the broker request timeout plus the namespace's durability timeout.

### Retrying writes

A nonzero `WriteResult.Sequence` confirms a local commit even when the call
also returns an error. The CLI preserves the write result in its error response
and exits unsuccessfully. On `ErrDurabilityTimeout`, `Acknowledged` remains
`local` and a remote outcome can still arrive. `ErrTokenUnavailable` means
token retrieval failed after commit. Retry the same operation to recover the
original sequence and a potentially later token covering that commit. A
bootstrap that skipped an envelope cannot satisfy its `published` wait.

Each namespace retains the last 65,536 request results independently of
bootstrap and stream retention. Use the owner's status field `RequestEpoch`
for **new** requests (`--request-epoch` on the CLI, initially 0). It advances
every 65,536 accepted writes. Keep the original epoch on every retry, even
across restarts. A retained retry returns the original sequence. An expired or
future identity returns `ErrRequestEpoch`. Changing the epoch creates a new
identity and can execute the operation again.

These modes are experimental. JetStream confirmation depends on broker storage,
sync and replication settings. Standby evidence assumes trusted node credentials,
correct ACLs and a fixed owner. The tests do not qualify power-loss survival,
automatic promotion or stable Zova 2.0 guarantees.

### Broker permissions

Use separate authenticated principals. JLite relies on broker ACLs to bind an
acknowledgement to its sender. Configure the grants per namespace and history.
JLite does not install ACLs.

- Each node needs stream info, message get and subscription access to its own
  `_JLITE_REPLY.<node>.>` inbox.
- Only the owner creates the three streams, updates the bootstrap manifest,
  purges covered bootstrap and envelope prefixes, deletes an envelope stream
  holding a message it did not publish, deletes the three streams of the
  history it took over as a successor, and publishes to
  `jlite.v3.bootstrap.<namespace>.<history>` and
  `jlite.v3.replication.<namespace>.<history>`.
- A standby publishes only to `jlite.v3.ack.<namespace>.<history>.<node>` with
  its own node ID. An account with just the old read permissions cannot report
  progress. Never grant a standby another node's acknowledgement subject.
- The replication streams republish the headers of each stored message under
  `_JLITE_NOTIFY.`, so nodes wake on new data instead of polling. The owner
  subscribes to `_JLITE_NOTIFY.jlite.v3.ack.<namespace>.<history>.*` and a
  standby to `_JLITE_NOTIFY.jlite.v3.replication.<namespace>.<history>`.

Every node with a broker connection subscribes to its own
`jlite.v3.rpc.<node>` and needs to answer requests on it (NATS
`allow_responses`). Grant publish on `jlite.v3.rpc.*` only to cluster nodes:
a forwarded request has the same authority as a client request on the owner.

Managed nodes also need info and message get for `JLITEV3_CONTROL`,
publish access to their own `jlite.v3.control.node.<node>`, and subscribe
access to `_JLITE_NOTIFY.jlite.v3.control.assignment.*`. The control stream
republishes the headers of each placement record there, and nodes reconcile
placements when one arrives instead of polling. Only the fixed
owner of a namespace and the nodes trusted to revoke it may publish
`jlite.v3.control.assignment.<namespace>` and
`jlite.v3.control.authority.<namespace>`. The stream orders records on these
subjects but does not authenticate their contents.
Let a trusted initial node create the control stream. Deny ordinary nodes
permission to delete, purge or reconfigure it. The stream keeps the latest
record per subject on disk. Registration identifies a node across restarts
and does not establish liveness or promotion eligibility.

### Recovery and retention

The owner records native received and applied positions separately. Reports
drive retention and the configured standby acknowledgement policy.
A namespace supports up to 30 standbys, leaving two native registrations for
overlapping bootstrap exports.

| Resource | Development budget |
|---|---|
| Zova producer copy lag | 128 MiB |
| Zova retained history | 512 MiB |
| Envelope stream | 1 GiB, rejects new data at capacity |
| Bootstrap stream | 1 GiB at first, grows to hold two exports |
| Acknowledgement stream | 1 MiB, latest message per subject |
| One envelope | 64 MiB |

Native limits apply backpressure at transaction boundaries. Allow disk space for
whole history segments, in-flight work, staging and two generations. An
oversized envelope blocks replication. A bootstrap export has no size limit:
the broker needs room for two of them during a refresh, and a standby accepts
one up to half its free disk space, since the download and its extracted copy
coexist. A standby short of space reports it and retries. Resolve capacity problems before retrying writes
with the same request ID.

An online export normally starts at 256 MiB of envelope backlog, or 128 MiB
when every standby has caught up. Go callers can lower the first threshold
with `NodeOptions.RefreshBytes`. The owner verifies the new upload and advertises
its cut and cursor before pruning old frames. A returning standby behind that
cursor verifies a replacement set, switches generations through controller
Zova and resumes from the cut. Its old reader remains available during staging.

A successor deletes the envelope, bootstrap and acknowledgement streams of the
history it took over once it opens as owner, since standbys of that lineage
install its new history instead. The delete is best effort; a broker that
denies it leaves the streams and their storage reservations in place.

Transport failures retry automatically, including a standby starting before the
owner. A lost envelope stream can be rebuilt from a fresh export. An unexpected
replacement, a different database or an invalid native history blocks replication.
Investigate the original owner and controller before recovery. JLite never
remints the history, and promotes a standby on its own only with automatic
failover enabled.

A foreign or out-of-turn message in the envelope stream is never applied. The
owner deletes a stream holding one and rebuilds it from a fresh export, which
standbys install. If the broker loses its data, a static owner rebuilds every
stream; a managed cluster loses its control stream too and refuses writes
until it is restored. On a full disk the owner's writer fails stop: free
space, then close and reopen it. The refresh export needs room for a full copy
of the namespace.

Check `LastError` for replication problems. `Ready` refers to local availability.
Compare `BootstrapCut`, `Published`, `Received` and `Applied` only within the same
`HistoryID`. They are envelope positions, separate from `LocalSequence`.
Owner status includes `CopyLagBytes` and `RetainedBytes`. Every status
includes `DiskBytes`, the size of the namespace's database set (main, stores,
their WAL files and the replication history), and `FreeBytes`, the space its
file system has left.

### Online maintenance

`Runtime.BuildIndex(ctx, namespace, IndexSpec{Name, Table, Columns, Unique})`
builds an index on a declared table while writes continue. It runs on the
owner, on its own handle, in short batches that each hold main's write lock
for about 40 ms; standbys receive the batches through replication. It
returns when the index is complete. A canceled context, a drain or a close
stops it between batches and leaves it resumable: call `BuildIndex` again
with the same spec, on the same owner or on a successor after switchover. The
same spec for a completed index succeeds at once; another definition of the
name fails with `ErrIndexConflict`. A unique index over duplicate keys fails
with `ErrIndexDuplicate` and leaves nothing. `Runtime.CancelIndexBuild`
removes an unfinished build, including one running on this runtime, whose
`BuildIndex` then fails with `ErrIndexCancelled`. It never drops a completed
index.

`Runtime.Indexes(namespace)` lists the indexes of declared tables and every
unfinished build, with its state and batch count, on the owner or a standby.
While this runtime runs a build it also reports the build's progress.
Table queries use these indexes like any SQLite index.

`Runtime.Backup(ctx, namespace, destination)` copies the namespace's database
set at one snapshot to a new `.zova` path, on the owner or a standby, on its
own handle. It never overwrites a file. The result names the request sequence
the copy holds, and each store's. Each store is copied into its own file
beside the destination, `<stem>.<kind>s.<name>.zova` (for example
`alpha.objects.media.zova`), with its request ledger, even when every store
is named `default`. Keep those files with the backup. The copy has no
replication history.

To restore a backup, declare a namespace the cluster has not used, with the
backup's stores, and set `restore` in its owner's configuration to the
backup's absolute path on that node:

```json
{"namespace": "project:alpha-restored", "owner": "a", "replicas": ["b"],
 "stores": [{"role": "object", "name": "media"}], "tables": [...],
 "restore": "/backups/alpha.zova"}
```

When the owner creates the namespace, it copies the backup in instead of
starting empty. The namespace keeps the backup's records, rows, objects,
schema, request results and sequence, and takes its new name and a new
database identity. A request's identity includes its namespace, so
retrying a request from before the backup under the new name fails with
`ErrRequestConflict` instead of writing again. Replication then starts as for
any new namespace, and standbys bootstrap from the owner. The namespace must
declare the stores the backup's namespace was created with; stores added
later come with the backup. The tables follow the same rule as reopening: at schema
version 0 they must match the backup's. A mismatch leaves the namespace
offline; an interrupted restore starts over on the next open. Once the
namespace exists, `restore` is ignored. Like `tracking`, it is read only from
the owner's own configuration.

`Runtime.ChangeSchema(ctx, namespace, tables)` moves a namespace on its owner
to `tables`, the complete table list after the change. A table or column
keeps the data of the one with its name, or of the one its `from` names;
tables and columns the list leaves out are dropped with their data and
indexes.

```json
[{"name": "people", "from": "users", "primary_key": ["id"], "columns": [
  {"name": "id", "type": "integer"},
  {"name": "full_name", "from": "name", "type": "text", "not_null": true},
  {"name": "score", "type": "text"}]}]
```

Renames and nullable columns appended to a table change it in place. Any
other change to a table copies its rows into a table of the new shape and
recreates its indexes on the columns that remain. That covers dropping,
reordering or retyping columns, changing `not_null`, and changing the
primary key. A retyped value converts with SQLite's `CAST` and must convert
back unchanged, so `"12"` becomes `12` but `"Ada"` cannot. The change fails
with `ErrSchemaConflict`, and nothing changes, when:

- rows do not fit, for example a `null` in a new `not_null` column, a
  duplicate key, or a new key column on a table that has rows;
- a rename is ambiguous, or names a table or column that does not exist;
- an index build on a table to be dropped or reshaped is unfinished.

The DDL and the next schema version commit in one transaction on main and
reach standbys through replication. The owner, standbys, table reads, change
subscriptions and transaction participants all use the namespace's current
schema; a table read takes the schema from its own snapshot. A tracked table
that is dropped, renamed or reshaped loses its change history, and its
subscribers get a reset when it is tracked again (see Change subscriptions).
A write queued for a dropped table or column is rejected.

The call returns like a write, after confirmation and the acknowledgement
policy; the current tables return the current version and change nothing. A
pending distributed transaction on the namespace delays the change until it
resolves. `Runtime.Schema(namespace)` (CLI `schema`) returns the current
schema on the owner or a standby, and `NodeStatus.SchemaVersion` its
version. `ctl change-schema FILE` takes the table list as JSON. The
configuration keeps the tables the namespace was created with. A
transaction whose rows do not fit a participant's schema aborts.

`Runtime.AddStores(ctx, namespace, stores)` (CLI `add-stores FILE`) binds
stores to a namespace on its owner. Each new store gets a file beside main,
and its request ledger commits with the next schema version in one
transaction on main. Stores the namespace already has are skipped, so a
retry changes nothing; at most 30 stores fit. The call returns like a schema
change. On a replicated namespace the stores join the history at the owner's
next cut, and standbys add them as they apply it, without a new bootstrap. A
bind waits for a bootstrap export the owner is writing. The configuration
keeps the stores the namespace was created with.

`Runtime.RemoveStores(ctx, namespace, stores)` (CLI `remove-stores FILE`)
removes stores and their data, also while the namespace replicates (Zova
88b643f). The store's writer finishes its accepted writes, the owner unbinds
the store, then commits the next schema version without it; stores the
namespace lacks are skipped. Writes and reads naming a removed store fail
with `ErrInvalidRequest`, and its request ledger goes with it. Zova leaves the
owner's file in place while handles may hold it; the owner deletes it the
next time it opens the namespace. A store added back starts empty. On a
replicated namespace the owner's next cut ends the store's stream, standbys
delete their copies as they apply it, and adding the same store back fails
until that cut. A standby that has applied the removal fails reads naming
the store at once, also with a minimum sequence; one that has not yet
applied a store's later re-adding does the same, so retry such a read. A call that fails after the unbind leaves
the store taking no writes until it is retried.

## Phase 7 transaction qualification

Transactions are experimental and not production-ready. They run under fixed
ownership: every participant keeps its owner, and unplanned promotion stays
disabled. `Runtime.ProvisionTransactions` creates the decision stream once per
cluster. Managed runtimes then run a transaction worker that drives prepare,
resolution and recovery.

`Runtime.Transact` takes a caller-chosen ID of 32 lowercase hex characters and
one bounded mutation batch per namespace across 2–16 namespaces. It returns
once the decision is durable; participants apply it afterwards. Retrying the
same ID resumes the transaction. Reusing it for different content fails with
`ErrRequestConflict`. If the context ends before a decision, `Transact` records
an abort unless a commit is already recorded. If the coordinator process
restarts first, the transaction aborts, even when the caller retries.
`TransactionStatus` reads the outcome, and `Complete` reports that every
participant resolved it. A namespace admits one outstanding transaction.
Mutations are records and rows of the main database; store mutations are
rejected. A row that cannot apply, such as a duplicate insert, aborts the
whole transaction.
Readers can observe different namespaces at different stages of resolution.

```sh
jlite ctl provision-transactions
jlite ctl transact request.json   # or - for stdin; a missing id is generated
jlite ctl transaction 0123456789abcdef0123456789abcdef
```

The request is `{"id": "...", "writes": [{"namespace": "...", "mutations":
[...]}]}`. Mutations use the `WriteRequest` format, so `value` is base64.

The tests require three replicas for both the control stream and the dedicated
JetStream decision stream `JLITEV3_DECISIONS`. The default development control
stream remains single-replica. Conditional appends to `jlite.v3.decision.<xid>` pin
participants, placement revisions and coordinator authority before prepare.
Takeover requires the expected revision. Only the recorded decision authorizes
resolution. If either stream disappears or changes identity, prepared work stays
held. Controller Zova persists the stream binding, namespace holds, recovery
cursor and retry keys. Each retry reads the authoritative record again. The
stream republishes the headers of each stored record to
`_JLITE_NOTIFY.jlite.v3.decision.<xid>`; coordinators and participants
subscribe to it and step on each record instead of polling.

A hold blocks ordinary writes, membership changes and public owner retirement.
Prepare and resolution require the namespace acknowledgement
policy and receipt by every pinned candidate on the same history. Each counted
vote and resolution also needs confirmation on the owner's authority chain,
even with no pinned candidate, so it lies within any later revocation's cut.
Once its
own resolution is recorded, a participant forgets the native outcome and
releases its hold, without waiting for the other participants (C5).

Before deciding, the coordinator checks each pinned placement. If a newer
placement revision exists, for example after `RevokeOwner`, the
transaction can never commit, so the coordinator decides abort. Revocation
aborts only while no decision exists. A recorded commit stays: healthy
participants apply it, and the revoked participant keeps its hold offline. The
transaction stays incomplete until that namespace has an owner again;
atomicity takes priority over availability.

The decision stream keeps only the latest revision of each transaction.
Mutation payloads disappear once the completion record replaces them. That
record stays as a tombstone, so an XID is never reused. Use only disposable
test data and trusted publishers.

Before reopening a managed writer, JLite checks native outstanding prepares
against the local hold, including the XID, installation, database, history
and placement revision. An orphan prepare blocks reopening. Recover the
matching controller and authoritative decision before resolving the hold.

Phase 7 tests run three brokers in one process. The ownership transfer tests
below also exercise broker processes with separate storage directories on one
host.

## Ownership transfer

Both transfers are experimental. Every node in `nodes` must run this version.
The placement record carries the successor's grant: the terminal record's
revision, the previous owner, the new history and the cut it starts from. A
successor is a regular owner. It can change its standbys, hand off again, be
revoked and serve distributed transactions.

**Planned switchover.** `switchover b REV` (Go: `Runtime.Switchover`) runs on
the owner after `drain`, of the runtime or of the namespace. It checks the final native cut against the namespace
policy, every nominated standby's receipt and the target's application. It
persists its local fence, then records the target and next epoch in the
placement with a conditional update. An ordinary `fence-owner` names no
successor.

The target promotes itself when it reads that terminal record, at startup or
on its next reconcile. It rechecks its registration, the standby generation,
history and positions, and records the generation in controller Zova before
native promotion. It then enables a new history and publishes the successor
placement with a conditional update, so each terminal record yields at most
one successor. An interrupted promotion resumes on restart. A failure leaves
the namespace offline on that node; `retry-open` retries it. Remaining
standbys install a fresh bootstrap from the new history. Bootstrap, envelope
and acknowledgement streams for a successor require three replicas. The
handoff is refused if removing the target from the standby list would break
the namespace policy.

**Moving a namespace.** To move one namespace from `a` to `b` while `a`'s
other namespaces keep serving, run against `a` with `--namespace`:
`add-standby b REV` (unless `b` is already a standby), wait until `b`
applies a recent token, `nominate-standby b REV`, `drain`, then
`switchover b REV`, retrying on `ErrStandbyBehind` until `b` applies the
final cut. Writes to that namespace fail with `ErrDraining` from the drain
until `b` promotes. `a` becomes a retired owner: it stops hosting the
namespace and forwards its requests to `b`.

**Promotion after revocation.** `promote REV` (Go: `Runtime.Promote`) runs on
a nominated standby after `revoke-owner`, with the revoked record's revision.
The standby must hold exactly the revoked `fence_token`: received and applied
at that position on the same history. It then names itself in the revoked
record and promotes as above. The conditional update admits one successor. A
standby that is behind gets `ErrStandbyBehind`. A namespace that was never
confirmed has no cut and cannot be promoted.

This is authoritative history fencing, not storage fencing. An isolated owner
can still commit locally after revocation. That work was never confirmed, so
it was never acknowledged, published or counted as a vote. The successor
forks a new history at the cut, and the old lineage's envelopes and epoch are
rejected. The stale commits stay only in the revoked owner's local file.

**Automatic failover.** A node started with `NodeOptions.FailoverAfter` (CLI:
`serve --failover-after 10s`) revokes and replaces an owner on its own. Each
nominated candidate pings the owner over the broker. When the broker reports
no node serving the owner's subject for `FailoverAfter`, a candidate that has
received and applied the owner's last confirmed commit calls `RevokeOwner`
and then `Promote`. A candidate short of that commit waits, because it could
not promote and another candidate may hold it. The conditional placement
updates admit one successor when several candidates act at once; the others
follow it as standbys. A revoked namespace without a successor, for example
after a restart between the two steps or an operator's `revoke-owner`, is
promoted the same way. A ping timeout or the candidate's own lost broker
connection never counts as an absent owner. An owner that lost its broker
connection but keeps running is replaced like a stopped one; its later local
commits stay outside the successor's history. Prepared transactions block
failover as they block revocation. `jlite_ownership_changes_total` counts
takeovers with `kind="failover"`.

**Retired owners.** A node whose grant was fenced or revoked never serves
that lineage again, even after restart. Once a successor exists, it detaches
and forwards requests. Requests carrying an older ownership epoch fail with
`ErrOwnershipEpoch`.

**Rejoining.** A retired owner rejoins as a standby when a later owner adds
it: `add-standby NODE REV` (Go: `AddStandby`). On its next reconcile the node
moves its old copy, with any commit past the cut, to
`DIR/retired/<namespace>.<time>`, forgets the old lineage's owner state, and
bootstraps from the current owner like a new standby. The copy is kept for
inspection; jlite never reads it again. A node still holding a prepared
transaction of that namespace keeps its copy and stays offline. To move a
namespace back, nominate the rejoined standby and switch over as above.

**Prepared transactions.** A planned switchover with one outstanding prepared
participant requires the target to be the sole nominated candidate and the
decision to be durable. The successor checks the original vote, resolves the
same XID before enabling its new history, and records the resolution under
its grant after remaining standbys receive the covering cut. While the
placement carries that participant, writes, membership changes, switchover
and revocation wait. Undecided work, missing evidence and prepared transfers
needing individual publication block the handoff. A prepared participant
inside a revoked cut blocks promotion; the namespace stays offline.

The tests cover repeated handoffs, membership changes on a successor,
revocation of an isolated successor that keeps committing locally, competing
nominees, a partitioned successor, interrupted promotions, an abrupt exit
after promotion, and simultaneous loss and restart of three broker processes.
They run on one Fedora host. They do not establish multi-host durability,
power-loss survival or physical fencing of an unreachable owner. Automatic
failover is off by default and qualified only by `TestAutomaticFailover`.
Production use waits for qualification and stable Zova 2.0.

## Change subscriptions

Experimental, managed clusters only. An assignment lists the tables whose net
changes its owner publishes. `""` names the keyed records. Tracking is read from the owner's own
configuration each time it opens the namespace, so changing it needs no
placement update. Zero budgets select 100000 keys and 64 MiB of retained
history.

```json
{"namespace": "project:alpha", "owner": "a", "tables": [...],
 "tracking": [{"table": ""}, {"table": "users", "max_keys": 50000}]}
```

Provision the change stream once per cluster with `provision-changes` (Go:
`Runtime.ProvisionChanges`). It has the control stream's replica count and
discards the oldest batches past its size limit (1 GiB by default).

The owner reads pages of net changes from Zova, one snapshot each. It waits
until that snapshot is confirmed on the authority chain, then appends the
batch to `jlite.v3.changes.<namespace>.<table>` (`_records` for keyed records)
on the condition that it follows the previous batch of that subject. Only then
does it acknowledge the page natively. A batch holds each changed key once, at
its latest change, with its row as of the snapshot or a deletion. Records carry
`key` and `value`; table rows carry `primary_key` and `row` cells as in
mutations. Zova tracks net changes, not every intermediate mutation.

`Runtime.Subscribe` (CLI `changes NAME [TABLE]`, which applies one batch)
opens a durable subscription. `Next` returns one batch at a time, and `Ack`
records it as applied. A batch with `reset` set asks the subscriber to discard
what it built, read the table again, then apply that batch and the ones after
it. A subscription's first batch is a reset. Later resets come from the
publisher when its history expired past a budget, and from the subscription
itself when the batch before the delivered one was discarded from the stream.
`Unsubscribe` (CLI `unsubscribe`) removes the subscription.

Tracking names tables of the namespace's current schema. A tracked table
that `ChangeSchema` drops, renames or reshapes loses its history. The
publisher tracks a reshaped table again and resets its subscribers. A
renamed table is tracked again only once the configuration names its new
name; until then `NodeStatus.Tracking` reports the old name as missing.

A switchover or promotion carries the tracking state in the database. The
successor continues from the last published batch without a reset. A
revoked owner's commits past its cut are never confirmed, so they are never
published. `NodeStatus.Tracking` reports each table's head, published and
acknowledged revisions, retained and reclaimable history, expiry and last
error.

## Local guarantees

- A write commits its ordered mutations, sequence, and retry metadata in one
  transaction. Cancellation after admission can leave the outcome unknown.
- Retry with the original namespace, request epoch, ID and payload. A
  conflicting payload fails within the retry window.
- Admission bounds pending operations and bytes. The writer batches requests
  up to the configured operation, byte, and time limits. A batch declares the
  members it writes, so writers of other members are not excluded.
- Reads use read-only handles and never wait for a batch or its commit.
- When Zova reports `Busy`, `Conflict` or replication backpressure, nothing
  commits and the writer stays healthy. A conflicting batch is retried whole a
  bounded number of times; otherwise retry the same request.
- A minimum sequence on a read waits for local progress. Status reports local
  readiness only. Managed revocation fences acknowledgements, not storage.
  Automatic failover detects an owner only by its absence from the broker.

## Transport development

Run `sh scripts/go.sh test -v -count=1 -run '^TestNative' ./cluster` to exercise the
producer, source restart, bootstrap, opaque envelopes, and read-only standby
verification. The tests use both in-process delivery and isolated JetStream
streams. They distinguish native receipt from application and check recovery
after reopening a standby with pending envelopes.

Protocol v3 binds an empty envelope stream to the exported history and cut
before publication. A broker acknowledgement advances publication progress
only. Zova reports standby progress separately.

[Historical measurements](benchmarks/README.md) describe the retired prototype.
