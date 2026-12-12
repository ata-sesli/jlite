# JLite

JLite is a programmable distributed storage orchestration layer for Zova.
The fixed stack is Go, Zova, and NATS JetStream. The first planned distribution
strategy is owner–standby. See the [implementation plan](IMPLEMENTATION_PLAN.md).

**Pre-alpha status — local owners only.** The runtime persists independent
namespaces and controller state. It rejects hosted assignments with standbys.
Local commits are never queued for publication. Native Zova replication,
standby reads, and distributed durability are unavailable.

Use a fresh data directory. The controller rejects older protocol versions,
and the writer rejects incompatible namespace schemas. Keep existing data
separate. There is no automatic migration.

## Build and test

Pinned dependencies are Go **1.27.1**, Zova Go/C ABI **1.1.0**, NATS Go client
**1.54.0**, and test NATS server **2.15.0**.

For a native macOS build, install Go 1.27.1 and a C compiler, then run:

```sh
sh scripts/setup-zova.sh
sh scripts/go.sh build -o .local/jlite ./cmd/jlite
sh scripts/go.sh test -race -count=1 -v ./...
sh scripts/go.sh vet ./...
```

The scripts verify the native Zova archive and supply cgo include/library paths.
The Linux Containerfile also supplies the isolated Zig 0.16 stack-probe
symbol needed to link Zova's release archive. Go and Zig stay in the build stage.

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

Protocol v3 tests use isolated JetStream servers, opaque binary fixtures, and
temporary directories. They cover scoped permissions, fragmentation, verified
publication retries, controller checkpoints, and directory staging. The runtime
does not publish native envelopes or install standbys.

[Historical measurements](benchmarks/README.md) describe the retired prototype.
