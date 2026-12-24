# JLite remaining work

Tracks the parts of [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md) that are
not finished. Phases 2, 4 and 5 have no open items and are left out. Tick an
item when its code and tests are on `main`.

## Phase 0 — Clean foundation

- [x] Run the suite on each supported platform and record that
  replication-capable CWAL works there. Fedora 45 (Linux/amd64, Podman)
  passes the full race suite with native replication, recorded in the README
  under "Supported platforms". Fedora only until macOS or Windows is
  requested.

## Phase 1 — Local namespace engine

- [x] Create and bind named bound stores with each namespace.
- [x] Keep request bookkeeping in every member.
- [x] Config-declared relational tables with insert, upsert, update, delete and
  read by primary key.
- [x] Serve reads from read-only handles.
- [x] Declare the writer's footprint with `BeginPreparable`.
- [x] Keep the writer healthy on `Busy`, `Conflict` and backpressure; retry a
  conflicting batch whole.
- [x] Run one batching writer per store member (Phase 10: object stores).
- [x] Measure read latency under writes and same-member versus disjoint-member
  writers (Phase 12 benchmarks 14 and 15). [benchmarks/native.md](benchmarks/native.md).

## Phase 3 — Distributed transport

- [x] Forward writes and reads from any node to the current owner over
  `jlite.v3.rpc.<node>`.
- [x] Reject forwarded requests that reach a stale owner, following the
  ownership epoch.
- [x] Document broker permissions for the RPC subjects.
- [x] Reconnect the forwarding connection after a broker restart.
- [ ] Run a three-node cluster on separate hosts and recover from network and
  broker interruptions.
  `scripts/cluster.sh` runs the cluster in Podman on one host with per-node
  limits; it took over a crashed owner and an isolated owner site there, which
  is not separate-host qualification.

## Phase 6 — Cluster control plane

- [x] Block or reconcile changes to the promotable standby set while prepare
  votes or resolutions are open (conditions C2 and C3).
- [x] Revoke an unreachable owner's authority: a conditional confirmation chain
  on `jlite.v3.control.authority.<namespace>`, `RevokeOwner` and
  `revoke-owner`, leaving the namespace offline.
- Storage fencing of an unreachable owner is not pursued. Until it observes
  the revocation, an isolated owner can still commit admitted work locally and
  serve reads, including unconfirmed commits. Phase 8 excludes that work from
  successor history instead.

## Phase 7 — Distributed transactions

- [x] Experimental public transaction API on `Runtime`, the CLI and the
  request format, with a managed transaction worker. Not production-ready.
- [x] Reclaim decisions after the owner acknowledges the resolution and every
  promotable standby has received it (condition C5).
- [x] Decide abort when a prepared participant's grant is revoked before the
  decision.
- [x] Separate the fixed-ownership transaction gate from the unplanned
  failover gate.
- [x] Count a vote or resolution only after authority confirmation, including
  namespaces with no pinned standby.
- [x] Revocation tests before prepare, after prepare, during decision
  recording and after commit.
- [x] Read-your-writes after a transaction: `AwaitTransaction` (and
  `ctl await-transaction`) returns a commit token per namespace once every
  participant applied the commit. `TestTransactionTokens`.
- [ ] Production qualification: durability at each acknowledgement level, safe
  promotable membership changes, decision storage on independent failure
  domains and stable Zova 2.0.

Store transactions, stage A (one store per transaction write; main stays
writable):

- [x] Request: a transaction write targets main or one bound store; `Validate`
  refuses mixed members, and a participant votes no on a store it lacks.
- [x] Participant prepares on the store's writer with scope `Writes: [store]`
  only, no read members; request bookkeeping in the store's ledger; nothing
  reads or writes main.
- [x] Resolution runs on the same store writer.
- [x] `txHold` and `PreparedTransfer` record the held member; `checkPrepared`
  checks it.
- [x] Admission per member: only the held member refuses writes; tracking
  pauses only on a held main; `ChangeSchema` checks main; `AddStores` and
  `RemoveStores` refuse while any member is held.
- [x] Switchover, `resolvePromoted` and the promoted node restore the hold on
  the recorded member; a store commit leaves main's sequence alone.
- [x] Tests: `TestStoreTransaction` (main writable beside a prepared store
  transaction, across an owner restart; held store refuses; unknown store
  votes no); `TestSuccessorPrepared` store variants (commit and abort through
  switchover); the mixed-member refusal in `TestVectorStore`.

Store transactions, stage B (several transactions on disjoint members of one
namespace):

- [x] Holds per namespace and member, up to Zova's eight hold slots: one
  controller row lists them; `checkPrepared` matches every prepared XID.
- [x] `Placement.Prepared` as a list; the switchover cut check matches its
  length; promotion and confirmation handle each transfer.
- [x] Tests: `TestConcurrentMemberTransactions` (two transactions on disjoint
  members prepare and resolve concurrently, across an owner restart; a held
  member votes no); `TestSuccessorPrepared` `both/*`; `TestMayHold` (held
  and exhausted members).

## Phase 8 — Ownership transfer and failover

- [x] Public planned switchover through `Runtime` and the CLI. Experimental.
- [x] Record the successor grant in the placement record, so a successor is a
  regular owner: repeated handoffs, membership changes and revocation.
- [x] Revoke a successor grant.
- [x] Operator-triggered unplanned promotion (`Runtime.Promote`, `promote`)
  from the revoked `fence_token` cut. Experimental. `TestPromotionLineage`
  shows that commits an isolated, revoked owner makes past the cut stay out of
  the successor's history and that retired owners do not rejoin.
- [x] Automatic failover (`NodeOptions.FailoverAfter`, `serve
  --failover-after`): a nominated candidate that holds the confirmed cut
  revokes an owner absent from the broker and promotes itself. Experimental,
  off by default. `TestAutomaticFailover` covers a present owner, one
  candidate, and two competing candidates.
- [x] Failover of an owner whose writer is stuck in one commit while it stays
  on the broker; a busy owner is not replaced. `TestFailoverStalledOwner`,
  `scripts/qualify-cluster.sh stall`. A candidate whose remaining standbys
  could not meet the policy does not revoke. `TestFailoverKeepsPolicy`.
- [x] Promote a namespace whose lost owner had prepared transactions: the
  successor lists them on its promoted copy, gets a durable decision for each
  (abort without one) and resolves them before serving. It then records the
  resolutions and completes transactions the lost owner coordinated, also
  after a second failover. `TestFailoverPreparedTransaction`,
  `TestFailoverPreparedStore`, `TestFailoverPreparedTwice`.
- [x] Let a lost owner that still holds a prepared transaction rejoin as a
  standby once the transaction's outcome is recorded; its old copy moves to
  `retired/`. `TestFailoverPreparedRejoin`, `TestFailoverPreparedTransaction`.
- [x] Abort an undecided transaction whose coordinator is absent from the
  broker and has no successor. A silent coordinator is not absent, and a
  recorded commit stands. `TestTransactionLostCoordinator`.
- [x] Container drill: kill an owner with a transaction prepared, as a
  participant and as the coordinator. `scripts/qualify-cluster.sh transaction`,
  an occasional check.
- [x] Reads across namespaces at one point in time: `Runtime.ReadSnapshot` and
  `ctl read-snapshot`. "Cross-namespace snapshot reads" in
  `IMPLEMENTATION_PLAN.md`, `cluster/snapshot_test.go` and
  `TestSnapshotUnderFailures`.
- [x] Show that the snapshot tests notice a broken check: six variants, each with
  one part of the check removed or misplaced, all fail a test. Two went unnoticed
  until `TestSnapshotAppliedDuringCheck` and a revocation that only the chain
  shows (`TestSnapshotLostOwner`) were added.
- [x] Transaction workers receive the notifications they wait on
  (`TestTransactionNotifications`). The subscription always failed, so they
  worked on their timers alone.
- [x] Adding and removing stores of a replicated namespace no longer gets stuck.
  Handles kept a claim on a removed store's file, which refused the next removal
  for good (`TestRemoveStoresWhileRead`, `TestRemoveStoresReplicatedWhileRead`).
- [ ] Zova 2.0.0-alpha.1: an unbind that leaves changes in a store's log damages the set.
  `checkpointDeparted` checkpoints through a connection that has read nothing,
  which SQLite reports as done without copying. jlite refuses such a removal with
  Busy. Report it, and lift the refusal once Zova is fixed.
- [ ] Measure snapshot retries and latency against the write rate (benchmark row
  17). The result decides whether owners pause writers for a snapshot.
- [ ] Test a snapshot whose owner restarts between the rounds with a transaction
  unresolved.
- [ ] Before stable: verify ownership for snapshot reads with a check that a
  deposed control stream leader cannot pass. The first implementation reads the
  placement and authority records, which such a leader can answer with old
  data while leadership moves.
- [ ] Multi-host qualification of switchover and promotion, and validation
  against stable Zova 2.0.

## Phase 9 — Change tracking and subscriptions

- [x] Configure tracked tables per assignment (`tracking`, owner-local) and
  register the owner's native consumer.
- [x] Read snapshot-consistent change pages and publish them only after their
  snapshot is confirmed.
- [x] Publish changes to the provisioned `JLITEV3_CHANGES` stream on
  `jlite.v3.changes.<namespace>.<table>` (`_records` for keyed records).
- [x] Acknowledge native progress only after durable publication.
- [x] Deduplicate uncertain publications: each batch is appended
  conditionally after the last one on its subject.
- [x] Handle expired consumers: the publisher resets, and subscribers are told
  to reinitialize after a reset or a discarded batch.
- [x] Expose retained and reclaimable storage (`NodeStatus.Tracking`).
- [x] Enforce tracking budgets (`max_keys`, `max_bytes`).
- [x] Move the tracking consumer with ownership: switchover and promotion
  continue the sequence without a reset. `TestPromotionLineage` shows that
  an isolated, revoked owner's commits never reach the change stream.
- [x] Durable subscriptions (`Runtime.Subscribe`, CLI `changes`). Experimental.
- [ ] Multi-host qualification of publication and subscriptions, and
  validation against stable Zova 2.0.

## Phase 10 — Rich distributed storage

- [x] Objects: upload (whole puts, or content-addressed chunks plus a verified
  assembly), range reads, manifests, deletes, standby reads.
  `TestObjectStoreWrites`, `TestStoresSwitchover`.
- [x] Objects: streaming uploads from a reader as replicated chunk writes
  (`ObjectStream`), and cleanup of loose chunks (`object_chunk_delete`).
  `TestObjectStreamAndChunkCleanup`. Zova's local `ObjectWriter` is not used:
  every chunk goes through the request ledger.
- [x] Vectors: collections, inserts and updates, exact search on any replica,
  federated search with bounded merging. `TestVectorStore`,
  `TestFederatedVectorSearch`, `TestStoresSwitchover`.
- [x] Graphs: nodes and edges, neighbour queries, bounded traversal on a
  standby. `TestGraphStore`, `TestStoresSwitchover`.
- [x] Relational: controlled table queries (equality filters, key order,
  paging, bounded pages) and cross-namespace row mutations through
  `Transact`. `TestTableQuery`, `TestTransactionAPI`.
- [x] Table queries with column ranges and one order column, ascending or
  descending, paged by a cursor of the order column and primary key.
  `TestTableRangeAndOrder`.
- [x] CLI commands for store writes, store reads, queries and federated
  search: `ctl write`, `ctl read`, `ctl search`, plus `ctl schema` and
  `ctl change-schema`. `TestControlRowsStoresSearchAndSchema`.
- [x] One batching writer and request ledger per store; writes to different
  stores commit concurrently. `TestStoreWriterCommitsBesideMain`.
- [ ] Multi-host qualification of store writers and object replication.

## Phase 11 — Online maintenance and rebalancing

- [x] Coordinate online index builds and observe progress. `BuildIndex`,
  `Indexes`. `TestIndexBuild`.
- [x] Resume interrupted index operations and cancel maintenance safely:
  resume on the same owner or a successor after switchover; a drain stops
  builds. `TestIndexBuild`, `TestIndexSwitchover`.
- [x] Coordinate database backups on the owner or a standby. `Backup`.
  `TestIndexBuild`, `TestIndexSwitchover`.
- [x] Restore a backup into a cluster as a new namespace: `restore` in the
  owner's configuration seeds the namespace when it is created; standbys
  bootstrap from it. `TestRestoreCreatesNamespace`,
  `TestRestoreRejectsMismatchedBackups`, `TestRestoreIntoCluster`.
- [x] Backups keep store request ledgers when every store is named `default`,
  so such backups can be restored: backup and restore copy each store into
  its own file (Zova's `StoreFiles`, from Zova 66438e5).
  `TestRestoreDefaultStores`, `TestIndexSwitchover`.
- [x] Move namespaces between nodes without draining the whole runtime:
  `DrainNamespace` (`ctl --namespace NS drain`) satisfies `Switchover` and
  `FenceOwner`; the runtime's other namespaces keep serving.
  `TestNamespaceMove`.
- [x] A retired or revoked owner rejoins as a standby when a later owner adds
  it: its copy moves to `retired/` and it bootstraps like a new standby; a
  node holding an undecided prepared transaction stays offline until the
  outcome is recorded.
  `TestNamespaceMove` (move away and back), `TestPromotionLineage`.
- [x] Monitor storage capacity: `DiskBytes` and `FreeBytes` in `NodeStatus`.
- [x] Coordinate schema-version transitions: `ChangeSchema` adds tables and
  nullable columns in one replicated commit with the next schema version;
  owner, standbys, change subscriptions and transaction participants read
  the live schema. `TestChangeSchema`, `TestRuntimeReplicatesStoresAndRows`,
  `TestIndexSwitchover`, `TestChangeSubscription`, `TestTransactionAPI`.
- [x] Non-additive schema changes: drop, rename and retype tables and
  columns, change keys and `not_null`; reshaped tables are rebuilt with
  their indexes, tracked ones are untracked and reset, and table reads take
  the schema from their snapshot. `TestChangeSchema`, `TestIndexSwitchover`,
  `TestChangeSubscription`.
- [x] Add stores to a namespace, also while it replicates (Zova
  80de7fc): `Runtime.AddStores` and `ctl add-stores`; standbys add them
  with the history, and reopen and restore take the namespace's own
  stores. `TestAddStores`, `TestAddStoresReplicated`.
- [x] Remove stores, also while the namespace replicates (Zova 88b643f):
  `Runtime.RemoveStores` and `ctl remove-stores`; the owner unbinds, then
  commits the next schema version, and standbys delete their copies with
  the history. Reopen checks the stores the namespace was created with.
  `TestRemoveStores`, `TestRemoveStoresReplicated`.

## Phase 12 — Observability and qualification

- [x] Metrics: writes, replication, storage, bootstrap, transactions, change
  tracking, ownership, recovery. `Runtime.Metrics`, `ctl metrics`,
  `serve --metrics-addr` (Prometheus text). `TestMetrics`,
  `TestTransactionAPI`, `TestNamespaceMove`, the CLI socket test.
- [x] Failure test: disk exhaustion. `TestFailureDiskExhaustion`, opt-in with
  a small dedicated filesystem (`JLITE_FULL_DISK`).
- [x] Failure test: out-of-order envelope delivery.
  `TestFailureOutOfOrderEnvelope`.
- [x] Failure test: broker data loss. `TestFailureBrokerDataLoss`,
  `TestFailureManagedBrokerDataLoss`.
- [x] Failure test: network partition between nodes. Single host, separate
  containers and networks: `scripts/qualify-cluster.sh partition`. Also
  `crash`, `netem` (delay, jitter, loss) and `stall` (hung disk); all four
  passed on Fedora on 2026-12-21.
- [x] A successor's first write no longer stalls for a minute when a broker
  leaves a stream request unanswered. `TestUnansweredStreamRequest`; in 12
  `partition` runs on 2026-12-22 it took 0 to 24 seconds.
- [x] Failure test: expired change-tracking consumer.
  `TestFailureExpiredTrackingConsumerAcrossRestart`.
- [x] Rerun all 15 benchmark rows on native replication.
  `TestBenchmarkMatrix`, [benchmarks/native.md](benchmarks/native.md).

## Phase 13 — Spanning writes, namespace lifecycle, read routing and presets

Design: "Phase 13" in `IMPLEMENTATION_PLAN.md`. All of it is implemented. The
drills `crash`, `partition` and `transaction` of `scripts/qualify-cluster.sh`
passed on one Fedora host on 2026-12-23, at `c857925`.

- [x] Writes across members in the engine: one request changes main and stores
  atomically. `writer_span_test.go`.
- [x] Writes across members in a cluster: replication, forwarding and
  switchover (`TestSpanningWriteReplication`), failover of a stalled commit
  (`TestFailoverStalledOwner`), the `crash` drill, and benchmark row 16.
- [x] Kill test: 1,000 kills on 2026-12-22, half of them on a replicating owner.
  All 50,016 acknowledged writes were there and whole, and Zova refused no
  set. `TestFailureSpanningCommitKill` with `JLITE_CRASH_KILLS=500`.
- [x] Fail over an owner whose set Zova refuses to open.
  `TestFailoverRefusedOwner`, `TestRefusedSetReportedAsStalled`.
- [x] Transactions whose writes span members of a namespace: restart
  (`TestSpanningTransaction`), switchover (`TestSuccessorPrepared/span`),
  failover (`TestFailoverPreparedSpan`) and the `transaction` drill.
- [x] Change a namespace's policy at runtime: under concurrent writes and across
  a restart (`TestChangePolicy`), a switchover and a failover
  (`TestChangePolicySuccessors`), and for forwarded requests
  (`TestForwardFollowsPolicy`).
- [x] Create a namespace at runtime: use from every node, a node offline during the
  create and a restart of all (`TestCreateNamespace`), two owners racing for a
  name (`TestCreateNamespaceRace`), a crash between the record and the files
  (`TestCreateNamespaceInterrupted`), a missing broker permission
  (`TestCreateNamespaceDenied`), and a transaction, a subscription and a failover
  (`TestCreatedNamespaceFailover`).
- [x] Delete a namespace at runtime: under writes, with a standby offline, of a
  seed namespace, and across a restart of all (`TestDeleteNamespace`), a crash
  after each step (`TestDeleteNamespaceInterrupted`), a broker that refuses to
  delete the streams (`TestDeleteNamespaceDenied`), and transactions that hold,
  name or inherited the namespace (`TestDeleteNamespacePrepared`,
  `TestDeleteNamespaceInherited`).
- [x] Choose a standby for forwarded reads by replication lag: reads spread over
  two standbys, a lagging one avoided, token reads never older than their write,
  one fallback for a stopped standby, and only the owner by default
  (`TestReadFromStandbys`), a standby that never answers
  (`TestReadFromSilentStandby`), standbys removed and added during reads
  (`TestReadFromStandbysDuringChange`), and a new history
  (`TestReadRoutesNewHistory`).
- [x] Policy presets `read-heavy` and `balanced`: expansion, conflicts, unknown
  names and too few standbys (`TestPolicyPresets`), and the same seed and stored
  record as the explicit fields (`TestPolicyPreset`).

## Phase 14 — Embedded NATS

Design: "Phase 14" in `IMPLEMENTATION_PLAN.md`.

- [x] Three nodes form a JetStream cluster without a separate broker: TLS in both
  directions, a control stream with three replicas, one node down and back, and a
  restart of all (`TestEmbeddedCluster`), and as processes
  (`TestEmbeddedService`).
- [x] A single managed node (`TestEmbeddedSingleNode`); a node that waits for its
  peers, or meets one with another password or authority
  (`TestEmbeddedWaitsForPeers`); refused options (`TestEmbeddedOptions`).
- [x] A node stops within seconds while its peers' names cannot be looked up
  (`TestEmbeddedStopDuringLookup`). The NATS server waits up to a minute for such
  a lookup, so the last containers to stop used to be killed.
- [x] Three self-contained containers, and the `crash`, `partition`, `netem` and
  `transaction` drills of `scripts/qualify-cluster.sh` on them.
- [ ] The `stall` drill on the self-contained containers. It runs only when named,
  because other programs on the same filesystem hang with it.
- [x] Build the image in `deploy/podman/Containerfile`. The drills mount the binary
  instead. Built with Zova 2.0.0-alpha.1 on December 24, 2026; a container from
  it stored and read a record.
- [x] External servers keep passing the race suite.
- [x] A standby no longer stops applying for a minute when the node that leads its
  acknowledgement stream goes away and leaves its report unanswered
  (`TestUnansweredReport`).
- [ ] An owner's bootstrap refresh has the same exposure: a publish, stream update
  or purge that gets no reply holds the owner's replication step, and with it
  confirmations, for up to a minute. Not seen in a test.
- [x] A transaction record that gets no reply is sent again after five seconds. It
  used to hold the transaction until its deadline
  (`TestTransactionUnansweredRecord`).
- [ ] Decide what to do when an owner dies after the authority chain confirmed a
  commit and before the commit's envelope was published. No standby holds that
  commit, so none takes over, and nothing reports why. Seen once in a crash
  drill. The order of the two steps is older than the embedded server. Options:
  report it as a status error; let a standby take over without the commit, which
  loses a commit that readers may have seen; publish before confirming.
  Reproduced on December 24, 2026: confirmed cut 28, standby at 27, no takeover in
  25 s. The share of time an owner has such a commit grows with the write rate:
  0.5% at 1 write/s, 6.5% at 10, about 30% at 50, about 75% at 200, 99% at 900.
  `TestSnapshotUnderFailures` lets the owner return and cuts it off again.
  Recommended: publish before confirming, and let standbys hold a commit back
  until the authority chain confirms it. That changes the replication order.
- [ ] Reload certificates without a restart.
- [ ] Add and remove nodes at runtime.
