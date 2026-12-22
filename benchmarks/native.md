# Native replication benchmark matrix

The December 20, 2026 Fedora run measured all 15 rows of the Phase 12
benchmark matrix on native Zova replication: 48 samples, three per case, all
converged. These are single-host measurements of the current code. They
compare configurations on one machine and are not performance targets. Row 16
was added on December 22, 2026 and measured alone on the same host, with Zova
88b643f.

Evidence for this run:

- [Raw per-sample JSON](results/native.json), and [row 16](results/spanning.json)
- [Fedora/Podman environment](results/native-environment.json)
- [Source checksums](results/native-source.sha256)

The harness is `TestBenchmarkMatrix` in
[cluster/benchmark_matrix_test.go](../cluster/benchmark_matrix_test.go). It is opt-in:

```sh
JLITE_BENCHMARK_OUTPUT=native.json sh scripts/go.sh test -count=1 -timeout=1800s -run TestBenchmarkMatrix -v ./cluster
```

`JLITE_BENCHMARK_ROWS=4,14` selects rows. Run it without the race detector.

## Workload and controls

The host was Fedora 45, Linux/amd64, Intel Core i7-6700HQ at 2.60 GHz with
eight logical CPUs and about 11.6 GiB RAM, running the rootless Podman
development image without CPU or memory limits. This is a shared laptop-class
host. Storage was btrfs.

Every sample starts from fresh databases and a fresh embedded NATS 2.15.0
server with file storage and `SyncAlways`, over authenticated loopback. Zova
is 66438e5 with CWAL. Writer limits are the defaults, with no batch
collection wait (`BatchWait` 0). The native refresh threshold is the
default.

Unless a row says otherwise, a sample warms up with 16 writes, then 8
closed-loop callers send 512 requests. Each request is one `put` of a
256-byte value under a distinct key. Latency is per request, from call to
return, using nearest-rank percentiles. Each number below is the median of
the three samples.

"Published" runs from the first request until the owner has published the
last write. "Replicated" runs until every running standby has applied it.

## Results

| Row | Case | Requests/s (range) | P50 / P95 / P99 ms | Published s | Replicated s |
|---|---|---|---|---|---|
| 1 | Standalone Zova | 10,192 (9,427–11,550) | 0.12 / 1.33 / 1.55 | | |
| 2 | JLite local namespace | 7,368 (7,033–7,539) | 0.99 / 1.89 / 2.30 | | |
| 3 | Replicating owner, standby stopped | 4,977 (4,924–5,132) | 1.25 / 2.78 / 12.41 | 0.13 | |
| 4 | Owner with one standby | 4,892 (4,373–5,490) | 1.30 / 2.80 / 11.35 | 0.12 | 0.12 |
| 5 | Owner with three standbys | 4,389 (4,324–4,463) | 1.31 / 2.97 / 12.32 | 0.17 | 0.17 |
| 6 | Synchronous received, one standby | 156 (156–157) | 51.10 / 53.04 / 56.20 | 3.27 | 3.28 |
| 7 | Synchronous applied, one standby | 156 (156–157) | 51.10 / 53.37 / 54.47 | 3.28 | 3.28 |
| 8 | Cross-namespace transactions | 14.1 (11.5–20.0) | 61.2 / 94.7 / 98.5 | | |
| 9 | Objects, 256 KiB | 67 (65–67) | 56.5 / 74.1 / 86.0 | 1.01 | 1.02 |
| 10 | Vectors, 16 × 128 dims | 323 (320–328) | 23.5 / 35.1 / 37.1 | 1.63 | 1.64 |
| 11 | Graph, 8 nodes + 8 edges | 207 (197–211) | 37.4 / 59.2 / 73.5 | 2.51 | 2.53 |
| 12 | Standby restart under writes | 3,658 (3,549–3,755) | 1.62 / 4.23 / 13.51 | 0.60 | 0.60 |
| 13 | Online backup under writes | 3,856 (3,493–4,005) | 1.57 / 3.74 / 14.15 | 0.55 | 0.56 |
| 14 | Reads under writes | 2,986 (2,971–3,129) | 1.87 / 5.55 / 19.31 | 0.19 | 0.19 |
| 15 | Same member | 2,591 (2,434–2,726) | 2.83 / 5.09 / 6.67 | | |
| 15 | Disjoint members | 5,416 (4,948–5,461) | 1.29 / 2.84 / 4.94 | | |
| 16 | Four members, one spanning write | 1,257 (1,195–1,282) | 5.27 / 15.22 / 16.47 | 0.45 | 0.46 |
| 16 | Four members, separate writes | 1,113 (1,111–1,130) | 4.40 / 35.57 / 39.63 | 0.50 | 0.51 |

### Row notes

1. One Zova transaction per request, `INSERT … ON CONFLICT` into a keyed
   table, serialized by a mutex as a single writer. No request ledger and no
   batching.
2. A namespace without replicas or a broker. The writer commits the writes
   already queued as one batch without waiting for more.
3. The namespace names a standby that is never started.
4. One running standby. Its envelope stream republishes a notification of
   each stored message, which wakes the standby.
5. Three running standbys.
6. and 7. `write: replicated` and `write: applied` with one required standby.
   Each write waits for the standby's acknowledgement, which the owner
   receives as a notification. Zova's producer keeps cuts at least its
   minimum cut interval apart (default 50 ms, settable from 1 ms with
   `min_cut_interval_ms` or `--min-cut-interval`), and commits within one
   interval share an envelope. An idle producer cuts at once; a commit soon
   after the previous cut waits at most the rest of the interval, about half
   of it on average under steady load.
8. Each transaction writes one record in each of two namespaces owned by
   different nodes. Three brokers replicate the control and decision streams.
   A namespace stays held until its participant resolves, and a held
   participant votes no, so transactions over the same namespaces run one at
   a time: 1 caller and 64 requests. A request lasts until both participants
   release their holds. Coordinators and participants step on decision-stream
   notifications. The coordinator's decision (`Transact` returning) took a
   median P50 of 49 ms (P95 83, P99 88); the rest is resolution.
9. 4 callers and 64 objects, each 256 KiB, uploaded as chunk writes and an
   assemble: 16.7 MiB/s.
10. One collection created first; 16 vectors of 128 dimensions per request:
    about 5,170 vectors/s.
11. One graph created first; per request, 8 nodes and a ring of 8 edges:
    about 3,310 elements/s.
12. 2,048 requests. The standby stops after a quarter of them and restarts
    0.13 s later at half. Recovery, from restart until it applied every write
    committed before the restart, took 0.29 s.
13. 2,048 requests. An online `Backup` starts after a quarter of them. It took
    24 ms while 113 writes completed.
14. While the owner takes writes, two readers per node read warm-up records
    with `Get`. Read latency in ms, idle then under writes:

    | Node | Idle P50 / P95 / P99 | Under writes P50 / P95 / P99 | Reads under writes |
    |---|---|---|---|
    | Owner | 0.051 / 0.071 / 0.083 | 0.053 / 0.097 / 0.229 | 5,205 |
    | Standby | 0.094 / 0.125 / 0.144 | 0.098 / 0.165 / 1.187 | 2,542 |

    Standby reads use a read-only pool and run in parallel. Applying an
    envelope excludes reads, which likely accounts for the standby's P99
    under writes. Row 14's write throughput is lower than row 4's while the
    readers run on the same host.
15. A local namespace with four object stores, each its own member with its
    own writer. Callers put 256-byte objects either all into one store or
    spread over the four. Disjoint members gave about twice the throughput
    and lower latency.
16. One standby. Each request puts a record, a 256-byte object, a vector of two
    dimensions and a graph node, in main and three stores: either in one write
    that commits all four atomically, or in four writes that the caller sends
    in turn. Latency covers all four. The spanning write had about 13% more
    throughput and less than half the P95 latency; its P50 was about 20%
    higher.

Rows 12 and 13 run four times as many requests as row 4, so their throughput
is not directly comparable with it.

## Scope

This measures one host over loopback with single-node brokers (three for row
8) and recoverable disks. It does not measure TLS across machines, network
latency or partitions, power loss, large datasets, or mixed production
traffic. The failure tests cover crashes and exhaustion separately. The run
used default settings; nothing was tuned for it.
