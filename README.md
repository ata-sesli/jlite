# JLite

JLite is a programmable distributed storage orchestration layer for Zova.
The fixed stack is Go, Zova, and NATS JetStream. The first planned distribution
strategy is owner–standby. See the [implementation plan](IMPLEMENTATION_PLAN.md).

**Experimental Zova 2.0 integration.** A static owner can serve local writes
and replicate asynchronously to read-only standbys through JetStream.
A successful write confirms only the local commit. Standby reads can lag.
There is no promotion, fencing, failover, or distributed transaction support.

Use a fresh data directory. The controller rejects older protocol versions,
and the writer rejects incompatible namespace schemas. Keep existing data
separate. There is no automatic migration.

## Build and test

The Linux build pins Go **1.27.1** and Zig **0.17.0**. The Go v2 bindings
and C ABI come from the same [Zova Gate A commit](https://github.com/ata-sesli/zova/commit/0de0b5600889015807edb0defbcd086589630dce)
(**2.0.0-alpha.1**, format 16). The NATS Go client is **1.54.0** and the
test server is **2.15.0**.

For local development, install Go 1.27.1, Zig 0.17.x, curl and a C compiler.

```sh
sh scripts/setup-zova.sh
sh scripts/go.sh build -o .local/jlite ./cmd/jlite
sh scripts/go.sh test -race -count=1 -v ./...
sh scripts/go.sh vet ./...
```

Setup verifies the source archive checksum and builds the native library
under `.local`. The Go wrapper selects that library and its matching headers.
The controller uses plain WAL for its single database. Namespace databases
require CWAL. Revalidate the integration against stable Zova 2.0 before
relying on its guarantees.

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

The Podman demo uses an isolated local container and a persistent volume.

```sh
sh scripts/podman-demo.sh build
sh scripts/podman-demo.sh up
sh scripts/podman-demo.sh status
sh scripts/podman-demo.sh ctl put request-1 greeting hello
sh scripts/podman-demo.sh ctl get greeting
sh scripts/podman-demo.sh stop
```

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
  "limits": {"max_request_bytes": 131072, "batch_wait": "10ms"}
}
```

Use `ctl namespaces` to inspect the assignments and `ctl --namespace project:alpha`
before a namespace-specific command. The current policy defaults are
`owner-standby` placement with zero standbys, local reads and writes, and
`recovery: none`. Startup rejects unsupported policies.

The controller records the node identity, accepted configuration, local revision,
and pending, opened, or blocked namespace work in `node/control.zova`.
Each namespace uses `namespaces/<namespace>/main.zova`. Keep these paths
together. A missing previously initialized database blocks that namespace.
After correcting a failed open, retry it with
`ctl --namespace project:alpha retry-open`. This leaves healthy namespaces running.

## Experimental owner and standby

Use a dedicated authenticated JetStream account for the cluster. Set
`JLITE_NATS_URL`, `JLITE_NATS_USER`, and `JLITE_NATS_PASSWORD` in each service's
environment with separate credentials. Use `tls://` outside loopback. Credentials
stay out of the cluster file and controller. Go callers set `NodeOptions.Broker`
on the result of `DefaultNodeOptions()` and use `OpenRuntime`.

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

Configure broker permissions per namespace. Both nodes need stream info
and message get requests for their streams and subscriptions to their own
`_JLITE_REPLY.<node>.>` inboxes. Only the owner should create the two streams
and publish to `jlite.v3.bootstrap.<namespace>.<history>` and
`jlite.v3.replication.<namespace>.<history>`. Keep stream deletion, purge,
and configuration changes restricted. The service does not install broker ACLs.

The initial export is limited to 256 MiB and individual envelopes to 64 MiB.
The owner creates two file-backed streams with a 1 GiB limit each and rejects
new data at capacity. This experiment keeps the initial bootstrap and pins
native history at its cut. It has no automatic pruning, retention acknowledgements,
or rebootstrap. A full stream stalls publication and native retention pressure
can eventually stop writes. Use bounded development workloads.

Startup needs the broker. If a standby starts before its bootstrap is available,
use `retry-open` after the owner is ready. Running nodes reconnect after broker
outages. Check `LastError` for replication problems. `Ready` reports local
availability. Compare `Published`, `Received`, and `Applied` only within one
`HistoryID`. These are native envelope positions, separate from `LocalSequence`.

## Local guarantees

- A write commits its ordered mutations, sequence, and retry metadata in one
  transaction. Cancellation after admission can leave the outcome unknown.
- Retry with the same namespace, request ID, and payload to recover the result.
  Reusing an ID with a different payload fails. Retry metadata currently grows
  with the number of distinct request IDs.
- Admission bounds pending operations and bytes. The writer batches requests
  up to the configured operation, byte, and time limits.
- A minimum sequence on a read waits for local progress. Status reports local
  readiness only. No distributed fencing or failover is enabled.

## Transport development

Run `sh scripts/go.sh test -v -count=1 -run '^TestNative' .` to exercise the
producer, source restart, bootstrap, opaque envelopes, and read-only standby
verification. The tests use both in-process delivery and isolated JetStream
streams. They distinguish native receipt from application and check recovery
after reopening a standby with pending envelopes.

Protocol v3 binds an empty envelope stream to the exported history and cut
before publication. A broker acknowledgement advances publication progress
only. Zova reports standby progress separately.

[Historical measurements](benchmarks/README.md) describe the retired prototype.
