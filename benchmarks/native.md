# Native replication benchmark matrix

The December 20, 2026 Fedora run measured all 15 rows of the Phase 12
benchmark matrix on native Zova replication: 48 samples, three per case, all
converged. These are single-host measurements of the current code. They
compare configurations on one machine and are not performance targets.

Evidence for this run:

- [Raw per-sample JSON](results/native.json)
- [Fedora/Podman environment](results/native-environment.json)
- [Source checksums](results/native-source.sha256)

The harness is `TestBenchmarkMatrix` in
[benchmark_matrix_test.go](../benchmark_matrix_test.go). It is opt-in:

```sh
JLITE_BENCHMARK_OUTPUT=native.json sh scripts/go.sh test -count=1 -timeout=1800s -run TestBenchmarkMatrix -v .
```

`JLITE_BENCHMARK_ROWS=4,14` selects rows. Run it without the race detector.

## Workload and controls

The host was Fedora 45, Linux/amd64, Intel Core i7-6700HQ at 2.60 GHz with
eight logical CPUs and about 11.6 GiB RAM, running the rootless Podman
development image without CPU or memory limits. This is a shared laptop-class
host. Storage was btrfs.

Every sample starts from fresh databases and a fresh embedded NATS 2.15.0
server with file storage and `SyncAlways`, over authenticated loopback. Zova
is 66438e5 with CWAL. Writer limits are the defaults, including the 10 ms
batch collection window (`BatchWait`). The native refresh threshold is the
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
| 1 | Standalone Zova | 10,336 (10,229–10,430) | 0.14 / 1.33 / 1.52 | | |
| 2 | JLite local namespace | 730 (723–731) | 10.92 / 11.25 / 11.38 | | |
| 3 | Replicating owner, standby stopped | 715 (714–716) | 11.08 / 11.77 / 12.22 | 0.82 | |
| 4 | Owner with one standby | 715 (709–718) | 11.05 / 11.83 / 12.03 | 0.82 | 0.84 |
| 5 | Owner with three standbys | 710 (708–710) | 11.16 / 11.93 / 12.19 | 0.83 | 0.90 |
| 6 | Synchronous received, one standby | 15 (15–15) | 528.6 / 532.3 / 542.2 | 33.74 | 33.74 |
| 7 | Synchronous applied, one standby | 15 (15–15) | 519.0 / 520.4 / 523.8 | 33.21 | 33.21 |
| 8 | Cross-namespace transactions | 2.5 (2.4–2.5) | 400.4 / 419.7 / 501.5 | | |
| 9 | Objects, 256 KiB | 37 (35–37) | 103.8 / 141.9 / 142.1 | 1.86 | 1.95 |
| 10 | Vectors, 16 × 128 dims | 265 (249–266) | 29.4 / 35.7 / 46.4 | 2.04 | 2.09 |
| 11 | Graph, 8 nodes + 8 edges | 177 (177–181) | 42.6 / 62.5 / 69.8 | 3.00 | 3.11 |
| 12 | Standby restart under writes | 603 (601–604) | 13.09 / 15.46 / 16.83 | 3.51 | 3.55 |
| 13 | Online backup under writes | 608 (601–609) | 13.10 / 15.42 / 16.58 | 3.47 | 3.53 |
| 14 | Reads under writes | 718 (718–719) | 11.12 / 11.46 / 12.15 | 0.82 | 0.85 |
| 15 | Same member | 501 (492–515) | 15.74 / 19.36 / 20.16 | | |
| 15 | Disjoint members | 611 (607–612) | 12.99 / 14.29 / 14.78 | | |

### Row notes

1. One Zova transaction per request, `INSERT … ON CONFLICT` into a keyed
   table, serialized by a mutex as a single writer. No request ledger and no
   batching.
2. A namespace without replicas or a broker. With 8 closed-loop callers each
   batch waits out the 10 ms collection window, so throughput is about 8
   writes per 11 ms. Rows 2–5 and 14 are bound by this window, not by storage
   or publication.
3. The namespace names a standby that is never started.
4. One running standby.
5. Three running standbys.
6. and 7. `write: replicated` and `write: applied` with one required standby.
   Each write waits for the standby's acknowledgement, and the owner collects
   acknowledgements at most every 500 ms (`replicationLink.collect`). The
   batch of 8 callers therefore completes about once per 520 ms. This
   interval, not the standby, bounds synchronous durability.
8. Each transaction writes one record in each of two namespaces owned by
   different nodes. Three brokers replicate the control and decision streams.
   A namespace stays held until its participant resolves, and a held
   participant votes no, so transactions over the same namespaces run one at
   a time: 1 caller and 64 requests. A request lasts until both participants
   release their holds. The coordinator's decision (`Transact` returning)
   took a median P50 of 174 ms (P95 242, P99 260); the rest is resolution.
9. 4 callers and 64 objects, each 256 KiB, uploaded as chunk writes and an
   assemble: 9.1 MiB/s.
10. One collection created first; 16 vectors of 128 dimensions per request:
    about 4,250 vectors/s.
11. One graph created first; per request, 8 nodes and a ring of 8 edges:
    about 2,830 elements/s.
12. 2,048 requests. The standby stops after a quarter of them and restarts
    0.86 s later at half. Recovery, from restart until it applied every write
    committed before the restart, took 1.70 s.
13. 2,048 requests. An online `Backup` starts after a quarter of them. It took
    37 ms while 24 writes completed.
14. While the owner takes writes, two readers per node read warm-up records
    with `Get`. Read latency in ms, idle then under writes:

    | Node | Idle P50 / P95 / P99 | Under writes P50 / P95 / P99 | Reads under writes |
    |---|---|---|---|
    | Owner | 0.053 / 0.063 / 0.077 | 0.048 / 0.068 / 0.080 | 30,296 |
    | Standby | 0.089 / 1.221 / 1.439 | 0.088 / 1.165 / 1.261 | 8,620 |

    Writes do not raise read latency on either node. Standby reads have a
    roughly 1.2 ms tail even when idle. Its cause was not investigated.
15. A local namespace with four object stores, each its own member with its
    own writer. Callers put 256-byte objects either all into one store or
    spread over the four. Disjoint members gave 22% more throughput and lower
    latency. Both stay bound by the collection window.

Rows 12 and 13 run four times as many requests as row 4, so their throughput
is not directly comparable with it.

## Scope

This measures one host over loopback with single-node brokers (three for row
8) and recoverable disks. It does not measure TLS across machines, network
latency or partitions, power loss, large datasets, or mixed production
traffic. The failure tests cover crashes and exhaustion separately. No
runtime change was made to obtain these results.
