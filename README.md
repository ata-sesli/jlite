# JLite

JLite runs many Zova databases as one replicated storage system, coordinated
through NATS JetStream. Each node runs its own NATS server inside the JLite
process, so there is no separate broker to deploy.

Each namespace is one Zova database set with a single owner that takes its
writes. The owner replicates to read-only standbys through JetStream, and
ownership can move between nodes without losing confirmed writes. JLite adds
the parts Zova leaves to the application: placement, durability policies,
request forwarding, retries, ownership transfer, failover, cross-namespace
transactions and snapshot reads, and change feeds.

> **Experimental.** JLite targets Zova **2.0.0-alpha.1** and has no stable
> release. Everything beyond a single local owner is experimental and not
> qualified for production. Each release may change the on-disk layout and
> the protocol without migration: use a fresh data directory.

## Contents

- [Build](#build)
- [Quick start](#quick-start)
- [How JLite works](#how-jlite-works)
- [What a namespace stores](#what-a-namespace-stores)
- [Replication](#replication)
- [Ownership](#ownership)
- [Transactions](#transactions)
- [Snapshot reads](#snapshot-reads)
- [Change subscriptions](#change-subscriptions)
- [Online maintenance](#online-maintenance)
- [Observability](#observability)
- [Configuration](#configuration)
- [CLI](#cli)
- [External NATS servers](#external-nats-servers)
- [Storage and retention](#storage-and-retention)
- [Current boundaries](#current-boundaries)
- [Testing](#testing)

## Build

JLite builds from source. There are no published binaries, and the Go module
path is `jlite`, so other modules use it through a `replace` directive.

| Requirement | Version |
|---|---|
| Go | 1.27.1 |
| Zig | 0.17.x, to build the Zova C library |
| C compiler, curl | any recent |
| Zova | commit [`88b643f`](https://github.com/ata-sesli/zova/commit/88b643f0dc537f7a4a9ce569315770db56b96f90) (2.0.0-alpha.1, format 16) |
| NATS | server 2.15.0 and Go client 1.54.0, built in as Go modules |

```sh
sh scripts/setup-zova.sh                       # fetch, verify and build Zova into .local
sh scripts/go.sh build -o .local/jlite ./cmd/jlite
```

`setup-zova.sh` checks the source archive's checksum. `scripts/go.sh` wraps
`go` with the cgo flags and build tag that select that library; use it for
every build and test.

Linux/amd64 on Fedora, through the Podman development image, is the only
tested platform. macOS and Windows are untested.

## Quick start

Start a single owner with the built-in demo namespace, `project:alpha`:

```sh
.local/jlite serve --node owner --data .local/data --socket .local/control.sock
```

From a second terminal, write a record, read it and inspect the namespace:

```sh
.local/jlite ctl --socket .local/control.sock put request-1 greeting hello
.local/jlite ctl --socket .local/control.sock get greeting
.local/jlite ctl --socket .local/control.sock status
```

Read responses are JSON, with values as base64 bytes. Ctrl-C in the server
terminal finishes admitted writes and closes storage.

The same flow from Go, inside this repository:

```go
cfg := jlite.Config{
	NodeID:     "a",
	Nodes:      []string{"a"},
	Namespaces: []jlite.Assignment{{Namespace: "project:alpha", Owner: "a"}},
	Limits:     jlite.DefaultLimits(),
}
rt, err := cluster.OpenRuntime("data", cfg, cluster.DefaultNodeOptions())
if err != nil {
	log.Fatal(err)
}
defer rt.Close()

ctx := context.Background()
w, err := rt.Write(ctx, jlite.WriteRequest{
	Namespace: "project:alpha",
	RequestID: "request-1",
	Mutations: []jlite.Mutation{{Operation: jlite.Put, Key: "greeting", Value: []byte("hello")}},
})
if err != nil {
	log.Fatal(err)
}
r, err := rt.Read(ctx, jlite.ReadRequest{Namespace: "project:alpha", Key: "greeting"})
if err != nil {
	log.Fatal(err)
}
fmt.Println(w.Sequence, string(r.Value)) // 1 hello
```

Package `jlite` holds configuration, requests, results and errors, with no
Zova or NATS dependency. Package `jlite/cluster` runs nodes and hosts every
namespace a configuration assigns to them. `OpenRuntime` runs a node on its own
or on an external broker, and `OpenEmbedded` a node of a cluster with its own
NATS server.

For a replicated setup, see [Replication](#replication). For a disposable
cluster, use one of the Podman scripts:

```sh
sh scripts/podman-demo.sh build && sh scripts/podman-demo.sh up   # one container
sh scripts/cluster.sh build && sh scripts/cluster.sh up           # three nodes
```

## How JLite works

```mermaid
flowchart LR
    Client["Client or ctl"]
    subgraph A["Node a"]
        RA["Runtime"]
        OA["Owner: project:alpha<br/>Zova database set"]
    end
    subgraph B["Node b"]
        RB["Runtime"]
        SB["Standby: project:alpha<br/>read-only copy"]
    end
    subgraph JS["JetStream, run by the nodes' own NATS servers"]
        Control["Control stream<br/>placement, authority"]
        Streams["Per-history streams<br/>bootstrap, envelopes, acks"]
    end

    Client --> RA
    Client --> RB
    RB -. "forwards writes" .-> RA
    RA --> OA
    RB --> SB
    OA -- "publishes" --> Streams
    Streams -- "installs and applies" --> SB
    SB -- "reports progress" --> Streams
    RA <--> Control
    RB <--> Control
```

- **Namespace.** One Zova database set: a main database plus optional bound
  stores. It has one owner and up to 30 standbys.
- **Runtime.** One process per node. It hosts the node's namespaces, keeps its
  state in a controller database (`node/control.zova`) and forwards requests
  for namespaces it doesn't own.
- **NATS server.** Part of each node's process. The nodes' servers form one
  JetStream cluster that keeps the streams, by default three copies of each,
  and carries requests between nodes. An
  [external NATS deployment](#external-nats-servers) can take its place.
- **Owner.** Batches writes and commits them to Zova. Zova cuts each commit
  into a native replication envelope, which the owner publishes to the
  namespace's envelope stream.
- **Standby.** Installs a bootstrap export, then receives and applies
  envelopes in order. It serves reads at or behind the owner.
- **History.** Each namespace's replication lineage. A new owner after a
  failure starts a new history at a confirmed cut. Positions and tokens are
  comparable only within one history.
- **Control stream.** In a managed cluster, the authoritative placement,
  ownership epochs and the owner's authority chain live in JetStream, under
  conditional updates.

A cluster runs in one of two modes:

- **Static.** The configuration file fixes owners and standbys. Nothing
  changes at runtime.
- **Managed.** A configuration with `cluster_id` seeds the placement once.
  After that, placement comes from the control stream and changes through
  the API or CLI: standbys, nomination, switchover, revocation and
  promotion.

## What a namespace stores

A write is one `WriteRequest`: a request ID, a namespace and an ordered list
of mutations, all committed in one transaction. Each mutation goes to the main
database or to one bound store.

| Kind | Mutations | Reads |
|---|---|---|
| Records | `put`, `delete` | by `Key` |
| Tables | `insert`, `update`, `upsert`, `delete` | by primary key, or a filtered page |
| Objects | `object_put`, `object_chunk`, `object_assemble`, `object_delete`, `object_chunk_delete` | byte ranges or the chunk manifest |
| Vectors | `vector_collection_create`, `vector_put`, `vector_delete`, `vector_collection_delete` | by key, or exact nearest-neighbour search |
| Graphs | `graph_create`, `graph_node_put`, `graph_edge_put`, their deletes | node, neighbours, or a walk up to depth 32 |

Default limits: keys up to 256 bytes, values up to 64 KiB, and requests up to
128 KiB encoded. Batches hold up to 500 operations and 1 MiB.

### Tables

Declare tables and stores on the namespace. They form its first schema,
version 0.

```json
{"namespace": "project:alpha", "owner": "a",
 "stores": [{"role": "vector", "name": "default"}, {"role": "object", "name": "media"}],
 "tables": [{"name": "users", "primary_key": ["id"], "columns": [
   {"name": "id", "type": "integer"}, {"name": "name", "type": "text", "not_null": true},
   {"name": "avatar", "type": "blob"}]}]}
```

Column types are `integer`, `real`, `text` and `blob`. A row mutation sets
`table` and `row`, with cells by column name: JSON numbers, strings, base64
for blobs, or `null`.

- `insert` fails with `ErrRowExists` if the key is present.
- `update` fails with `ErrRowNotFound` if it is missing.
- `upsert` inserts, or updates the given columns.
- `delete` removes the row by key.

A rejected request commits none of its mutations and doesn't stop the rest of
its batch.

`ReadRequest{Table, PrimaryKey}` reads one row. `ReadRequest{Table, Limit}`
with any of the fields below returns a page of rows:

- `Where` matches rows equal in every listed column; `null` matches NULL.
- `Range` bounds columns: `{"score": {"from": 10, "to": 20}}` keeps
  `10 <= score < 20`. Either bound may be left out. NULL is in no range.
- `OrderBy` sorts by one column, then the primary key; without it, rows come
  in primary-key order. `Descending` reverses both. NULL sorts first
  ascending and last descending.
- `Limit` is at most 1,000.
- `More` reports a next page. Pass the last row's primary key as `After`,
  plus its `OrderBy` column when that is not a key column.

A query reads one snapshot, on the owner or a standby. A range or order on a
column without an index scans the table. It is not SQL: there is no
projection, join or aggregate.

### Objects

An object store addresses objects by the lowercase hex SHA-256 that
`jlite.ObjectID` returns. Small objects are one `object_put`. Larger ones are
`object_chunk` writes of at most 64 KiB, then one `object_assemble`, which
verifies every chunk and the whole hash. `jlite.ObjectRequests` builds those
writes. `jlite.ObjectStream` sends them from an `io.Reader` without holding
the object. With the default limits, one assembly covers about 90 MiB.

`ReadRequest{Store, Object, Offset, Length}` reads a byte range.
`Manifest: true` returns the chunk list instead. Chunks that were never
assembled stay stored until `object_chunk_delete` removes them.

### Vectors

`vector_collection_create` sets `dimensions` and a `metric`: `cosine`, `l2` or
`dot`. `vector_put` stores a float32 vector under a key.
`ReadRequest{Store, Collection, Vector, Limit}` runs an exact search and
returns the nearest first, at most 157 with the default limits.
`Runtime.SearchVectors` searches up to 16 namespaces and merges the results.

### Graphs

`graph_node_put` stores a node with a `kind`. `graph_edge_put` adds an edge
with an `edge_type`; both nodes must exist. Deleting a node deletes its edges.
A read returns a node, its neighbours (`Direction` `out` or `in`), or a walk up
to `Depth` 32. `EdgeType` restricts either one to one edge type.

### Stores and concurrency

Store roles are `object`, `vector` and `graph`, with at most 30 stores per
namespace. Each store is its own file beside `main.zova`, with its own
batching writer, request ledger and sequence. Store writes therefore commit
concurrently with main writes and with other stores. Take a store's request
epoch from `NodeStatus.Stores`, not from `RequestEpoch`.

### Writes across main and stores

One `WriteRequest` may change main and several stores of its namespace, for
example a document's row, its object and its vector. All its mutations commit
together or none does, and one rejected mutation rejects them all.

- The request is recorded once: in main when it writes main, otherwise in the
  first store it writes, ordered by role (`graph`, `object`, `vector`) and then
  by name. Its `RequestEpoch` and its result's `Sequence` are that member's.
- While it commits, other writes to the same main and stores wait. Span them
  only where you need the write to be atomic.
- Such a commit changes several files, which adds a crash risk: see
  [Current boundaries](#current-boundaries).

## Replication

### Three nodes

Every node reads the same cluster file. `addresses` says where the nodes'
embedded NATS servers reach each other. These three run on one machine:

```json
{
  "nodes": ["a", "b", "c"],
  "addresses": {"a": "localhost:6222", "b": "localhost:6223", "c": "localhost:6224"},
  "namespaces": [
    {"namespace": "project:alpha", "owner": "a", "replicas": ["b"]}
  ]
}
```

```sh
export JLITE_CLUSTER_PASSWORD=...           # the same for all nodes
.local/jlite serve --config cluster.json --node a --data .local/a --socket .local/a.sock
.local/jlite serve --config cluster.json --node b --data .local/b --socket .local/b.sock
.local/jlite serve --config cluster.json --node c --data .local/c --socket .local/c.sock
```

The owner's first write returns sequence 1. Pass it to the standby's `get` to
wait until the standby has applied that write:

```sh
.local/jlite ctl --socket .local/a.sock put request-1 greeting hello
.local/jlite ctl --socket .local/b.sock get greeting 1
```

The standby starts from a bootstrap export and then follows the envelope
stream. Node `c` holds no copy, but any node accepts any request. Writes go to
the owner. A read uses the node's own copy; it goes to the owner when the node
holds none or the read policy is `owner`, or
[to a standby](#reads-from-a-node-without-a-copy) if you allow that.

### Connecting the nodes

- **Password.** `JLITE_CLUSTER_PASSWORD` admits a node's server to the others.
  Give every node the same one. It is never read from the cluster file.
- **TLS.** Required unless every address is on loopback. Give each node
  `--tls-cert`, `--tls-key` and `--tls-ca`. Both ends of a connection present
  their certificate, so it must name the node's host in `addresses` and allow
  server and client use. The files are read at startup only.
- **Port.** Only the port in the node's address must be reachable, and only
  from the other nodes. Clients can't use the NATS server.
- **Number of nodes.** Run one node, or three and more. A cluster needs most of
  its nodes: three survive the loss of one, while two stop when either is down.
- **First start.** A managed cluster of three or more nodes starts serving once
  three are up. Later starts need most of them. `serve` waits and says so.

The server keeps its streams in `nats/` in the node's data directory and
flushes every message to disk before confirming it. `--max-store BYTES` limits
its size; by default NATS decides from the free disk space.

Every node is fully trusted: one that has the password, and a certificate if TLS
is on, can read and write all streams. To give nodes separate rights, use
[external NATS servers](#external-nats-servers).

Go callers pass `cluster.ServerOptions` to `cluster.OpenEmbedded`.

### Durability and read policies

Set `policy` per namespace:

```json
{"namespace": "orders", "owner": "a", "replicas": ["b"],
 "policy": {"read": "at_least", "write": "applied", "required_standbys": 1, "timeout_ms": 3000}}
```

| Write policy | A write succeeds when |
|---|---|
| `local` (default) | the owner committed it |
| `published` | its envelope is stored in the file-backed JetStream stream |
| `replicated` | `required_standbys` standbys received it |
| `applied` | `required_standbys` standbys applied it |

The wait defaults to 3 seconds; `timeout_ms` sets 1–60,000. A failed or
offline standby never lowers the required count.

In a managed cluster, `ctl change-policy FILE REV` on the owner replaces the
policy while the cluster runs ([Ownership](#ownership)). `FILE` holds the
`policy` object above; fields you leave out get their defaults.

| Read policy | Behaviour |
|---|---|
| `local` (default) | serve the local snapshot |
| `owner` | read from the owner |
| `at_least` | require a commit token on every read |

Every write returns a `CommitToken`. A read given that token waits until the
local copy includes the write. On a standby, `WaitReceived` and `WaitApplied`
wait for receipt and application separately (CLI: `wait-received` and
`wait-applied`).

A preset is a short name for some of these settings:

| `preset` | Stands for | Meaning |
|---|---|---|
| `read-heavy` | `write: local`, `read: local`, `read_from: any` | reads spread over standbys and [can be old](#reads-from-a-node-without-a-copy) |
| `balanced` | `write: replicated`, `required_standbys: 1`, `read: local`, `read_from: owner` | an acknowledged write is on a second node |

`{"preset": "balanced", "timeout_ms": 9000}` is a complete policy. You can add
fields a preset leaves open, but not contradict one it sets. jlite stores the
explicit fields, so `ctl placement` never shows a preset's name.

### Reads from a node without a copy

`read_from` in the policy selects who answers them:

| `read_from` | Behaviour |
|---|---|
| `owner` (default) | always the owner |
| `any` | a standby if one is suitable, else the owner |

With `any`, the node picks the standby with the least lag, and spreads reads
over those that are equally close. It learns the lag from the replies to its own
requests, so an estimate can be up to five seconds old. If the standby is down,
lags behind the token or no longer holds the namespace, the node asks the owner
once within the same deadline and avoids that standby for five seconds.

**`any` gives up the order between reads.** Two reads without a token can reach
different standbys, so the second can return older data than the first. There is
no upper limit on the lag either: a single standby is used however far it is
behind. Pass a `CommitToken` when a read must see a write; the read then goes
only to a standby known to have it, otherwise to the owner. A read with
`MinSequence` always goes to the owner.

`any` can't be combined with the `owner` read policy.

### Write results and retries

A write result reports three facts separately:

| Fact | Evidence |
|---|---|
| Committed locally | nonzero `Sequence` and `CommitToken` |
| Confirmed by the authority chain (managed) | `Confirmed` is true |
| Met the durability policy | `Acknowledged` names the policy |

A nonzero `Sequence` means the write committed, even when the call also
returns an error. On a timeout or an unknown outcome, retry the **same**
request: the same namespace, request ID, request epoch and payload. A
retained retry returns the original result without writing again.

Each namespace keeps the last 65,536 request results. Use the owner's
`RequestEpoch` for new requests (`--request-epoch` on the CLI). It advances
every 65,536 writes. Keep a request's original epoch on every retry. An
expired or future identity fails with `ErrRequestEpoch`.

`ErrUnconfirmed` means the write committed locally but its confirmation is
unknown, for example while the owner can't reach the broker. Retry it.
`ErrOwnerUnreachable` from a forwarded request means it never ran. When Zova
reports `Busy`, a conflict or replication backpressure, nothing committed;
retry the same request.

### Three-node Podman cluster

`scripts/cluster.sh` runs a three-node cluster in rootless Podman: nodes `a`,
`b` and `c`, one container each, connected over TLS and serving with
`--failover-after 10s`. Use it for distributed testing, not for every change.

```sh
sh scripts/cluster.sh up                    # owner a, standbys b and c of project:alpha
sh scripts/cluster.sh ctl a put request-1 greeting hello
sh scripts/cluster.sh kill a                # also stop, start; isolate, heal for partitions
sh scripts/cluster.sh down                  # keep volumes; reset also removes them
```

`scripts/qualify-cluster.sh` runs failure scenarios on a fresh cluster each
and checks what clients and the successor see. It needs `jq`.

| Scenario | Fault | Expected |
|---|---|---|
| `crash` | Kill owner `a` while a client sends writes that span main and stores | A standby takes over with every acknowledged write, each of them whole; `a` rejoins as a standby |
| `partition` | Cut `a` off the other two | `a` acknowledges nothing; a standby takes over; `a`'s unconfirmed write appears nowhere after healing |
| `netem` | Delay, jitter and loss on every link between nodes (`NETEM`) | Writes succeed and the owner stays |
| `stall` | Throttle `a`'s disk writes until its commits hang. Runs only when named: other programs that write to the same filesystem hang too | A standby takes over although `a` still answers |
| `transaction` | Kill `a` with a transaction on main and every store prepared: after a recorded commit, before a decision, and as a coordinator nobody replaces | The commit is applied by the successor; undecided transactions abort; `a` rejoins |

```sh
sh scripts/qualify-cluster.sh               # all but stall; or name some: crash stall
```

## Ownership

Ownership changes need a managed cluster: add `cluster_id` to the
configuration, and start every node with the same seed file and fresh
directories.

```json
{"cluster_id": "east", "nodes": ["a", "b", "c"],
 "addresses": {"a": "a.example:6222", "b": "b.example:6222", "c": "c.example:6222"},
 "namespaces": [{"namespace": "project:alpha", "owner": "a"}]}
```

The node list is an allowlist. Each node registers a random identity in its
controller. Never clone a controller or run two copies of a node. Keep the
seed file unchanged after the first start, except for `addresses`; later
placement comes from
JetStream, and so do [created](#creating-a-namespace) and
[deleted](#deleting-a-namespace) namespaces.

Every change takes the current placement revision, from `ctl placement` or
`Runtime.Placement`. After a conflict, timeout or lost reply, read the
placement again before deciding whether to retry.

| Command (`ctl --namespace NS …`) | Go | Effect |
|---|---|---|
| `add-standby NODE REV` | `AddStandby` | Add a standby |
| `remove-standby NODE REV` | `RemoveStandby` | Remove a standby; it keeps its files |
| `nominate-standby NODE REV` | `NominateStandby` | Make a caught-up standby a candidate owner |
| `withdraw-standby NODE REV` | `WithdrawStandby` | Remove the nomination |
| `change-policy FILE REV` | `ChangePolicy` | Replace the durability and read policy |
| `delete-namespace REV` | `DeleteNamespace` | Delete the namespace. **It can't be undone.** |
| `drain` | `Drain`, `DrainNamespace` | Stop new writes and finish accepted ones |
| `switchover NODE REV` | `Switchover` | Hand a drained owner's namespace to a nominated standby |
| `fence-owner REV` | `FenceOwner` | Retire a drained owner permanently. **The namespace goes offline.** |
| `revoke-owner REV` | `RevokeOwner` | Revoke the owner from any node, without its cooperation. **The namespace goes offline.** |
| `promote REV` | `Promote` | On a nominated standby, take over a revoked namespace |

Adding or removing a standby and changing the policy briefly close the
namespace on its owner. Commits in progress finish first. A write that is still
waiting for standbys returns `ErrNodeClosed` with its `Sequence`; retry it with
the same request ID, and it follows the new policy. `change-policy` refuses a
policy that needs more standbys than the namespace has. The policy in the
control stream then replaces the seed file's, also after a restart, a switchover
or a failover.

### Creating a namespace

`ctl create-namespace FILE` on the intended owner, or `Runtime.CreateNamespace`,
adds a namespace while the cluster runs. `FILE` holds one entry in the form of
the seed file's `namespaces`:

```json
{"namespace": "notes", "owner": "a", "replicas": ["b"],
 "tables": [{"name": "users", "primary_key": ["id"], "columns": [{"name": "id", "type": "integer"}]}]}
```

The call returns the placement once the owner serves the namespace. Every other
node learns of it from the control stream, also one that was offline. Don't add
it to the seed file.

- The owner and the replicas must be nodes of the seed file, and the name must
  not be one of its namespaces.
- After a timeout or a crash, run the same command again: it resumes the create,
  or returns the namespace it made. If the name is taken, the call returns
  `ErrPlacementConflict` with the placement that holds it.
- `tracking` is part of the namespace here, so every later owner publishes the
  same changes. For a seed namespace each owner reads it from its own file.
- `restore` names a [backup](#online-maintenance) on the owner.
- [External NATS servers](#external-nats-servers) must already permit the
  namespace's subjects; JLite can't grant them. If only the
  data subjects are missing, the call fails after up to a minute but the
  namespace exists. It stays blocked until you grant them.

### Deleting a namespace

`ctl delete-namespace REV` on the owner, or `Runtime.DeleteNamespace`, takes a
namespace away for good, whether it comes from the seed file or was created
later. Commits in progress finish first. After that, every node refuses the
namespace with `ErrNamespaceDeleted`; the other namespaces keep serving.

- **The name can't be used again**, not even after a restart with the same seed
  file. An offline node could otherwise take the new namespace for the old one.
- **The data isn't erased.** Each node moves its copy to `DIR/retired/`, an
  offline one when it returns. Remove the files yourself once you don't need
  them. The owner deletes the namespace's three replication streams.
- Changes not yet published are lost. Published batches stay readable until the
  change stream discards them.
- A transaction that has prepared the namespace blocks the delete with
  `ErrTxHeld`; retry once it completes. One that hasn't prepared yet aborts.
- A fenced or revoked namespace has no owner that could delete it. Promote a
  standby first.
- After a timeout or a crash, run the same command again. If a step fails after
  the delete is recorded, such as a broker that refuses to delete the streams,
  the call returns the error with the placement marked `deleted`. The namespace
  is gone all the same, and the owner repeats the step.

### Authority and fencing

A managed owner confirms its commits on an authority chain in the control
stream before it acknowledges a write or publishes it. Revocation appends a
terminal record to that chain and moves the placement to the next ownership
epoch, with the last confirmed commit as its `fence_token`.

This is **history fencing, not storage fencing**. An isolated owner can still
commit locally until it sees the revocation, and it can serve those commits
to local reads. It can never confirm them, though, so they are never
acknowledged, published or counted as transaction votes. A successor starts a
new history at the confirmed cut, and the old owner's extra commits stay only
in its own file. `ErrOwnerRevoked` reports a write that was committed but
never confirmed.

### Moving a namespace

Run these against the owner, `a`, with `--namespace`:

1. `add-standby b REV`, unless `b` is already a standby.
2. Wait until `b` applies a recent token.
3. `nominate-standby b REV`.
4. `drain`.
5. `switchover b REV`. Retry on `ErrStandbyBehind` until `b` applies the final
   cut.

Writes fail with `ErrDraining` until `b` promotes itself. The old owner then
forwards the namespace's requests to `b`. Its other namespaces keep serving
throughout.

### Failover

`revoke-owner` followed by `promote` on a nominated standby replaces an
unreachable owner. The standby must have applied exactly the revoked
`fence_token`.

`serve --failover-after 10s` (Go: `NodeOptions.FailoverAfter`) does this
automatically. A nominated candidate pings the owner over the broker. If no
node has served the owner's subject for that long, or the owner reports that
it has been unable to commit for that long, a candidate holding the last
confirmed commit revokes and promotes. An owner is unable to commit while its
writer is stuck in one commit (a hung disk, for example), or once Zova refuses
to open its database for good after a crash. Conditional updates admit one successor when several candidates act
at once. A ping timeout, or the candidate losing its own broker connection,
never counts as an absent owner. Waiting for the writer lock, during an
export for example, never counts as a stall. Automatic failover is off by
default.

A node that has just been promoted holds requests until it has opened the
namespace as owner, up to the request's deadline, rather than refusing them.

Transactions the lost owner had prepared don't block the takeover. Before it
serves requests, the successor applies those with a recorded commit and aborts
the rest.

A retired owner never serves its old lineage again. `add-standby` brings it
back as a standby: it moves its old copy to `DIR/retired/` and bootstraps
from the current owner. If the old copy still holds a prepared transaction, the
node waits until that transaction's outcome is recorded.

## Transactions

`Runtime.Transact` commits one bounded mutation batch per namespace, across 2–16
namespaces, atomically. Transactions need a three-replica control stream and
decision stream (`ProvisionTransactions`, once per cluster).

```sh
jlite ctl provision-transactions
jlite ctl transact request.json      # {"id": "...", "writes": [{"namespace": "...", "mutations": [...]}]}
jlite ctl transaction 0123456789abcdef0123456789abcdef
jlite ctl await-transaction 0123456789abcdef0123456789abcdef
```

The ID is 32 lowercase hex characters, chosen by the caller. Retrying an ID
resumes its transaction. `Transact` returns once the decision is durable, and
participants apply it afterwards, so readers can see namespaces at different
stages.

To read back what a transaction wrote, call `AwaitTransaction`. It returns
once every participant has applied the commit, and its result carries a commit
token per namespace (`tokens`). A read of a namespace with its token waits
until the namespace includes the transaction, on the owner or a standby, as
after an ordinary write. Separate reads don't form one snapshot; use a
[snapshot read](#snapshot-reads) to see several namespaces at one moment.

Each namespace's batch may change the main database, bound stores, or both. The
transaction holds every member it changes until it completes: those members
refuse ordinary writes (`ErrTxHeld`), while the namespace's other members keep
accepting them. Adding and removing stores is refused while any member is held.

A namespace can hold up to eight transactions at once, as long as no two change
the same member. If one of a transaction's members is already held or has an
ordinary write in progress, the namespace votes no and the transaction aborts;
retry it with a new ID. A member can stay held for a moment after its
transaction is reported complete. To keep a namespace writable during
transactions, put the transactional data in its own store.

If an owner is revoked before the decision, the transaction aborts. A recorded
commit stays, and the namespace's next owner applies it before serving
requests. It also completes transactions the lost owner coordinated.

If the node coordinating a transaction disappears before recording a decision,
a participant records an abort, which frees the held members. It does so once
the broker has reported the coordinator absent for the broker request timeout
(`RequestTimeout`, 5 seconds by default). A coordinator that is only slow or
silent isn't treated as absent. If it did record a commit just before, that
commit stands, because the abort is refused.

## Snapshot reads

`Runtime.ReadSnapshot` reads several namespaces as they were at one moment
between the call and its return. A transfer between two accounts in different
namespaces shows in both or in neither.

```go
results, err := node.ReadSnapshot(ctx, []jlite.ReadRequest{
	{Namespace: "accounts:eu", Key: "alice"},
	{Namespace: "accounts:us", Key: "bob"},
})
```

```sh
jlite ctl read-snapshot reads.json   # [{"Namespace": "accounts:eu", "Key": "alice"}, ...]
```

Results come in the order of the reads, which may be of any kind. One call takes
up to 64 reads of up to 16 namespaces; both limits are provisional.

- A transaction is visible in every namespace read or in none, and a write that
  began after another had finished never shows without it. A transaction counts
  as finished once it is applied, so pass the tokens of `AwaitTransaction` to
  include one.
- Everything returned is confirmed.
- Every namespace's owner serves its reads, whatever the read policy says. Each
  must be reachable. Standbys can't serve snapshot reads.
- The guarantee covers one call. A write based on its results isn't protected
  against changes made since.

The call reads every namespace, then asks each owner whether the main database
and stores it read are unchanged. If something changed, it reads that namespace
again. It also waits for a transaction that only some of the namespaces have
applied. When the context ends first, it returns `ErrSnapshotConflict`; without a
deadline, it stops after the broker request timeout. Members that are written
all the time therefore make snapshot reads slow or fail.

While leadership of the control stream moves, a broker that was the leader can
answer for a short time with old records. A snapshot read that asks it can accept
an owner that was just replaced, and miss writes its successor confirmed. Single
reads that go to an owner have the same limit.

## Change subscriptions

In a managed cluster, an owner can publish the net changes of chosen tables to
a change stream. `""` names the keyed records.

```json
{"namespace": "project:alpha", "owner": "a", "tables": [...],
 "tracking": [{"table": ""}, {"table": "users", "max_keys": 50000}]}
```

Provision the stream once with `provision-changes` (Go: `ProvisionChanges`).
`Runtime.Subscribe` opens a durable subscription. `Next` returns one batch,
which holds each changed key once with its latest row or a deletion, and
`Ack` records it as applied. A batch with `reset` set asks the subscriber to
rebuild from the table. The first batch is always a reset. Changes are
published only after the owner confirms them, and a successor continues the
feed without a reset.

## Online maintenance

These run while the namespace keeps serving writes.

| Task | Go | CLI |
|---|---|---|
| Build or cancel an index | `BuildIndex`, `CancelIndexBuild`, `Indexes` | — |
| Change tables | `ChangeSchema`, `Schema` | `change-schema FILE`, `schema` |
| Add or remove stores | `AddStores`, `RemoveStores` | `add-stores FILE`, `remove-stores FILE` |
| Back up | `Backup` | — |

- **Indexes.** Build in short batches on the owner and reach standbys through
  replication. An interrupted build resumes when called again, also on a
  successor.
- **Schema changes.** Take the complete table list after the change. Tables
  and columns can be renamed with `from`. A shape change copies the rows, and
  values convert with SQLite's `CAST`, which must round-trip. A change that
  rows don't fit fails with `ErrSchemaConflict` and changes nothing.
- **Stores.** Join a replicated namespace at the owner's next cut, without a
  new bootstrap. Removing a store deletes its data.
- **Backups.** Copy the database set at one snapshot to new `.zova` files,
  each store beside the main file. To restore, declare a new namespace with
  the backup's stores and set `"restore": "/abs/path/backup.zova"` in its
  owner's configuration. It keeps the data, schema, request results and
  sequence, under a new name and database identity.

## Observability

`ctl status` (Go: `Status`) reports a namespace's role, readiness, positions
and last error:

- `LastError` shows replication problems. `Ready` is local availability only.
- `BootstrapCut`, `Published`, `Received` and `Applied` are envelope
  positions, comparable only within one `HistoryID`. `LocalSequence` counts
  writes.
- `DiskBytes` and `FreeBytes` are the namespace's storage use and the free
  space left on its file system.

`ctl metrics` (Go: `Metrics`) prints counters as JSON.
`serve --metrics-addr 127.0.0.1:9464` serves them at `/metrics` in the
Prometheus text format. That endpoint has no authentication, so bind it to a
trusted address. Every series has a `node` label, and per-namespace series add
`namespace` and `role`.

| Area | Series |
|---|---|
| Writes | `jlite_writes_total{result}`, `jlite_write_replays_total`, `jlite_writes_forwarded_total`, `jlite_write_conflicts_total`, `jlite_write_conflict_retries_total`, `jlite_write_seconds` |
| Reads | `jlite_reads_total{target}` (`local`, `standby` or `owner`), `jlite_read_fallbacks_total`, `jlite_snapshot_reads_total{result}` (`succeeded` or `conflict`), `jlite_snapshot_read_retries_total` |
| Replication | `jlite_producer_lag_bytes`, `jlite_publication_lag`, `jlite_standby_received_lag{standby}`, `jlite_standby_applied_lag{standby}` |
| Storage | `jlite_disk_bytes`, `jlite_free_bytes`, `jlite_retained_history_bytes`, `jlite_transport_bytes` |
| Bootstrap | `jlite_bootstraps_total`, `jlite_bootstrap_bytes_total`, `jlite_bootstrap_seconds`, `jlite_bootstrap_verification_failures_total` |
| Transactions | `jlite_transaction_prepare_seconds`, `jlite_transaction_decision_seconds`, `jlite_transactions_total{outcome}`, `jlite_transaction_unresolved_participants` |
| Change tracking | `jlite_tracking_consumer_lag{table}`, `jlite_tracking_retained_bytes{table}`, `jlite_tracking_expired{table}` |
| Ownership | `jlite_ownership_epoch`, `jlite_ownership_changes_total{kind}`, `jlite_promotion_seconds` |
| Recovery | `jlite_open_seconds`, `jlite_standby_catch_up_seconds`, `jlite_rebootstraps_total`, `jlite_namespace_ready` |

Durations are summaries (`_sum`, `_count`) with a `_max` gauge. Lags are in
commits, measured on the owner. Counters restart with the process.

## Configuration

`serve --config FILE --node NAME` reads one JSON file shared by every node.
Unknown fields are rejected.

| Field | Meaning |
|---|---|
| `nodes` | Allowed node names |
| `addresses` | `host:port` of each node's embedded NATS server; needed with two or more nodes, unless they use external servers |
| `cluster_id` | Opt in to managed placement; omit for a static cluster |
| `namespaces[].namespace`, `owner`, `replicas` | Placement: owner and standbys |
| `namespaces[].policy` | `preset`, `read`, `read_from`, `write`, `required_standbys`, `timeout_ms`; the initial policy in a managed cluster |
| `namespaces[].stores`, `tables` | The initial schema |
| `namespaces[].tracking` | Tables whose changes the owner publishes |
| `namespaces[].restore` | A backup to create the namespace from |
| `limits` | `max_key_bytes`, `max_value_bytes`, `max_request_bytes`, `max_batch_operations`, `max_batch_bytes`, `batch_wait` |

`batch_wait` defaults to zero, which commits whatever writes are queued. A
positive wait collects more writes per batch. `tracking` and `restore` are
read only from the owner's own configuration.

Each node keeps its controller in `node/control.zova` and each namespace under
`namespaces/<namespace>/`. Keep them together. If a namespace fails to open,
the others keep running; fix the cause and run `ctl --namespace NS
retry-open`.

## CLI

```text
jlite serve [--config FILE] [--node NAME] [--data DIR] [--socket PATH]
            [--metrics-addr ADDR] [--failover-after DURATION]
            [--tls-cert FILE --tls-key FILE --tls-ca FILE] [--max-store BYTES]
jlite provision-control --config FILE --node NAME
jlite ctl [--socket PATH] [--namespace NS] COMMAND
```

| Group | `ctl` commands |
|---|---|
| Records | `put REQUEST-ID KEY VALUE`, `delete REQUEST-ID KEY`, `get KEY [MIN-SEQUENCE]` |
| Requests | `write FILE`, `read FILE`, `read-snapshot FILE`, `search LIMIT FILE` (`-` reads stdin) |
| Waits | `wait-received TOKEN`, `wait-applied TOKEN` |
| Inspection | `namespaces`, `status`, `metrics`, `placement`, `schema` |
| Placement | `add-standby`, `remove-standby`, `nominate-standby`, `withdraw-standby`, `change-policy FILE REV`, `create-namespace FILE`, `delete-namespace REV` |
| Ownership | `drain`, `switchover`, `fence-owner`, `revoke-owner`, `promote` |
| Maintenance | `retry-open`, `change-schema FILE`, `add-stores FILE`, `remove-stores FILE` |
| Transactions | `provision-transactions`, `transact FILE`, `transaction ID`, `await-transaction ID` |
| Changes | `provision-changes`, `changes SUBSCRIPTION [TABLE]`, `unsubscribe SUBSCRIPTION [TABLE]` |

`get` takes `--token` and `--ownership-epoch`; `put` and `delete` take
`--request-epoch` and `--ownership-epoch`. Write files use the snake_case
JSON fields shown above. Read files use the Go field names, as `ReadResult`
prints them. Values and blob cells are base64. The CLI waits up to 3 seconds
for reads and standby waits.

```sh
echo '{"request_id":"u1","mutations":[{"operation":"insert","table":"users","row":{"id":1,"name":"Ada"}}]}' |
  jlite ctl --namespace project:alpha write -
echo '{"Table":"users","Where":{"name":"Ada"},"Limit":10}' | jlite ctl --namespace project:alpha read -
```

## External NATS servers

A node uses NATS servers you run yourself when `JLITE_NATS_URL` is set, together
with `JLITE_NATS_USER` and `JLITE_NATS_PASSWORD`. It then starts no server of
its own and ignores `addresses` and the TLS flags. Go callers set
`NodeOptions.Broker` and call `OpenRuntime`. Choose this to share an existing
NATS deployment, or to limit what each node may do.

- Use a dedicated, authenticated JetStream account, and `tls://` outside
  loopback.
- Transactions, switchover and failover need a control stream with three
  replicas. Create it before the first node starts:
  `jlite provision-control --config FILE --node NAME`, as a principal allowed to
  create streams. Embedded servers do this themselves.
- The repository's failure drills no longer cover this mode. The race suite
  still does.

JLite relies on broker ACLs to tell nodes apart, and it doesn't install them.
Give each node its own principal and scope its grants per namespace and
history:

- **Every node.** Stream info, message get, and subscribe to its own
  `_JLITE_REPLY.<node>.>` inbox. It also answers requests on
  `jlite.v3.rpc.<node>` (NATS `allow_responses`). Grant publish on
  `jlite.v3.rpc.*` only to cluster nodes, since a forwarded request carries
  the client's authority.
- **The owner of a history.** Creates, updates, purges and deletes its three
  streams. Publishes to `jlite.v3.bootstrap.<namespace>.<history>` and
  `jlite.v3.replication.<namespace>.<history>`.
- **A standby.** Publishes only to
  `jlite.v3.ack.<namespace>.<history>.<node>` with its own node name. Never
  grant it another node's subject.
- **Notifications.** Streams republish headers under `_JLITE_NOTIFY.`, so
  nodes wake on new data instead of polling. The owner subscribes to
  `_JLITE_NOTIFY.jlite.v3.ack.<namespace>.<history>.*`, and a standby to
  `_JLITE_NOTIFY.jlite.v3.replication.<namespace>.<history>`.
- **Managed clusters.** Nodes read `JLITEV3_CONTROL`, publish their own
  `jlite.v3.control.node.<node>`, and subscribe to
  `_JLITE_NOTIFY.jlite.v3.control.assignment.*`. Only a namespace's owner and
  the nodes trusted to revoke it may publish its
  `jlite.v3.control.assignment.<namespace>` and
  `jlite.v3.control.authority.<namespace>`. Let one trusted node create the
  control stream, and deny the others delete, purge and reconfigure. A
  namespace created at runtime needs its grants before the create.

## Storage and retention

| Resource | Development budget |
|---|---|
| Zova producer copy lag | 128 MiB |
| Zova retained history | 512 MiB |
| Envelope stream | 1 GiB; rejects new data when full |
| Bootstrap stream | 1 GiB at first; grows to hold two exports |
| Acknowledgement stream | 1 MiB, latest message per subject |
| One envelope | 64 MiB |

The limits apply backpressure at transaction boundaries. When envelopes pile
up, the owner exports a fresh bootstrap. That normally happens at 256 MiB of
backlog, or 128 MiB once every standby has caught up; Go callers can lower it
with `NodeOptions.RefreshBytes`. A standby too far behind installs the new
export.

Plan disk space for:

- **The owner:** a full copy of the namespace during an export, plus its
  archive.
- **Every NATS server,** embedded or external: room for two exports of each
  namespace at once. Embedded servers share the node's disk.
- **A standby:** a bootstrap up to half its free disk space, because the
  download and its extracted copy coexist. A standby short of space reports
  it and retries.

An oversized envelope blocks replication. On a full disk the owner's writer
stops; free space, then reopen the namespace.

Transport failures retry on their own. A lost envelope stream is rebuilt from
a fresh export, and messages that don't belong to the history are never
applied. An unexpected stream replacement, a different database or an invalid
history blocks replication instead. JLite never creates a replacement history
on its own, and promotes a standby only with automatic failover enabled. If
the broker loses its data, a static owner rebuilds its streams. A managed
cluster also loses its control stream and refuses writes until it is
restored.

## Current boundaries

- **Not production-ready.** Replication, ownership changes, transactions and
  change feeds are experimental. They were tested on one Fedora host, with
  separate containers, networks and disk limits per node. That testing
  establishes neither multi-host durability, power-loss survival nor stable
  Zova 2.0 guarantees.
- **No storage fencing.** Revocation stops a stale owner's writes from
  becoming authoritative. It can't stop the owner from committing to its own
  file or serving reads from it.
- **Failure detection is limited.** Automatic failover replaces an owner that
  is absent from the broker or whose commit has hung. A whole process that
  hangs freezes its NATS server too, and is noticed only once the other nodes
  drop their connections to it.
- **Failover can stay out.** If an owner dies in the short time between
  confirming a commit and publishing it to the standbys, no standby has that
  commit. None takes over, and no error says so. The namespace waits until its
  owner is back.
- **Trust model.** Nodes, operators and broker principals are trusted, and
  embedded servers don't tell nodes apart. The control stream orders records
  but doesn't authenticate their contents.
- **One writer per namespace.** No multi-owner writes.
- **Snapshot reads** need every owner and can fail under constant writes. They
  can accept a replaced owner while control stream leadership moves.
- **Transactions** admit one outstanding transaction per member (main or a
  store), and up to eight per namespace. One that changes several members closes
  all of them to ordinary writes until it completes. An undecided transaction
  waits while its coordinator hangs with its broker connection open. A planned
  switchover that carries a prepared transaction can't be followed by a failover
  until that transaction completes.
- **Writes across main and stores** carry a crash risk that other writes don't.
  If the process dies inside such a commit, Zova can in rare cases be unable to
  prove that undoing it is safe, and then refuses to open the namespace for
  good. Automatic failover replaces such an owner; without it, revoke the
  owner and promote a standby, or restore a backup. `TestFailureSpanningCommitKill`
  killed an owner 1,000 times while it committed such writes: no acknowledged
  write was lost, none was torn, and Zova refused no namespace. The risk is
  therefore small but not zero. That test didn't cover power loss, or
  transactions that change several members of a namespace.
- **Queries** filter, bound and order one table, not SQL.
- **No migration.** Older protocol versions and incompatible schemas are
  rejected. Start from fresh directories.

## Testing

```sh
sh scripts/go.sh vet ./...
sh scripts/go.sh test -race -count=1 ./...
```

The race suite starts its own JetStream servers, including three-broker
clusters for qualification tests, and takes about fifteen minutes. Two tests are
opt-in, and one has a longer form:

- `TestFailureDiskExhaustion` needs a small dedicated file system, named by
  `JLITE_FULL_DISK` (for example a 128 MiB tmpfs mounted at `/full`).
- `TestBenchmarkMatrix` writes the benchmark matrix in
  [benchmarks/native.md](benchmarks/native.md) to the file named by
  `JLITE_BENCHMARK_OUTPUT`.
- `TestFailureSpanningCommitKill` kills an owner 10 times per case, or as often
  as `JLITE_CRASH_KILLS` says.

[CHECKLIST.md](CHECKLIST.md) tracks what is implemented and qualified, and
[IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md) describes the design and the
remaining phases.
