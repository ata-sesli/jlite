# JLite implementation plan for Zova 2.0

**Target** — Stable Zova 2.0.0

**Status** — Approved and frozen

**Stack** — Go, Zova 2.0, and NATS JetStream

The approved scope covers one concrete strategy, owner–standby. Keep **v0.4** as the first major engineering checkpoint. Implement the existing phases without adding strategies, speculative abstractions, or features. Phase 13 is the one extension: writes across members, namespace changes at runtime, replica choice for reads, and policy presets.

**Implementation update — 2026-12-12.** The v2 replication implementation was removed before native replication was available. This supersedes the original removal sequence in section 8. The experimental runtime uses the [Zova Gate A revision](https://github.com/ata-sesli/zova/issues/369) for local namespaces and static owner–standby operation. It transfers a native bootstrap and opaque envelopes through authenticated JetStream. Controller Zova stores the history binding and transfer checkpoints. Reads on standbys see applied data. Writes default to local commit. The Phase 4 experiment adds native acknowledgements, bounded history, online bootstrap refresh and automatic recovery of expired standbys. Phase 5 adds experimental per-namespace acknowledgements, token reads and a bounded retry window. Phase 6 adds opt-in managed standby placement under a fixed owner. Stable qualification and distributed correctness gates remain open.

Use fresh development storage. The runtime rejects incompatible controller and namespace formats and provides no in-place upgrade. Bootstrap existing compatible state from a consistent export. There is no historical JLite log to replay. The experimental integration does not qualify the stable-release milestones.

The [Zova 2.0 tracking issue](https://github.com/ata-sesli/zova/issues/307) and [implementation roadmap](https://github.com/ata-sesli/zova/blob/b3278f064cb1d6324c9c745946b3c23e0858aedf/experiments/2.0-feasibility/reports/zova-2.0-implementation-roadmap.md) document planning assumptions. Before relying on any assumed Zova API or guarantee, revalidate it against the completed stable 2.0 release, including the Go bindings, native ABI, supported platforms, and storage and recovery behavior.

**Qualification gates** — Before enabling a capability, document passing evidence for each guarantee it depends on. Cover effective fencing, promotion eligibility, durability at each acknowledgment level, safe changes to promotable membership while votes or resolutions are outstanding, and a single authoritative transaction decision across retries and coordinator takeover. Keep the dependent capability disabled until its gates pass.

## 1. Project vision

JLite is a **programmable distributed storage orchestration layer for Zova**. Applications define how each namespace is placed, replicated, read, written, and recovered. JLite coordinates those choices across nodes while preserving local access to independent Zova databases.

JLite should provide distributed namespace placement, local-first access, physical replication, configurable consistency and durability, distributed transactions, ownership transfer, change subscriptions, synchronization, recovery, and operational visibility.

The JOAT Lite approach fixes the infrastructure stack at Go, Zova, and NATS JetStream. Distribution behavior belongs to the namespace strategy. The first implementation delivers one strategy, owner–standby, with configurable policies.

| Component | Responsibilities |
|---|---|
| Zova | Persistent controller database, namespace data, local transactions, cross-file atomicity, local concurrency, replication history, standby recovery, prepared transactions, and logical change tracking |
| NATS and JetStream | Request routing between processes, durable messaging, shared coordination records, and authoritative distributed decisions |
| JLite | Placement, ownership, request routing, replication orchestration, consistency policies, transaction coordination, fencing, failover, and distributed recovery |

## 2. Assumed Zova 2.0 capabilities

| Zova capability | Relevant issues | JLite application |
|---|---|---|
| CWAL by default | [#307](https://github.com/ata-sesli/zova/issues/307) | Atomic local storage |
| Named bound stores | [#308](https://github.com/ata-sesli/zova/issues/308), [#309](https://github.com/ata-sesli/zova/issues/309) | Rich namespace storage |
| Multi-writer CWAL | [#314](https://github.com/ata-sesli/zova/issues/314), [#315](https://github.com/ata-sesli/zova/issues/315) | Concurrent local writes |
| Physical replication | [#360](https://github.com/ata-sesli/zova/issues/360)–[#366](https://github.com/ata-sesli/zova/issues/366) | Complete database replication |
| Node-local replication state | [#402](https://github.com/ata-sesli/zova/issues/402) | Database identity and recovery |
| Prepared transactions | [#401](https://github.com/ata-sesli/zova/issues/401), [#410](https://github.com/ata-sesli/zova/issues/410) | Distributed atomic commit |
| Change tracking | [#404](https://github.com/ata-sesli/zova/issues/404), [#408](https://github.com/ata-sesli/zova/issues/408), [#413](https://github.com/ata-sesli/zova/issues/413) | Change subscriptions |
| Replicated prepared transactions | [#409](https://github.com/ata-sesli/zova/issues/409), [#411](https://github.com/ata-sesli/zova/issues/411), [#418](https://github.com/ata-sesli/zova/issues/418) | Failover-safe distributed transactions |
| Promotion with outstanding prepares | [#406](https://github.com/ata-sesli/zova/issues/406), [#416](https://github.com/ata-sesli/zova/issues/416) | Transaction-aware failover |
| Online index construction | [#412](https://github.com/ata-sesli/zova/issues/412), [#417](https://github.com/ata-sesli/zova/issues/417), [#419](https://github.com/ata-sesli/zova/issues/419) | Distributed schema maintenance |

## 3. System architecture

The diagram shows the first owner–standby deployment. The core resolves a namespace and its policies, dispatches operations, and reconciles desired and observed state. The strategy determines which nodes may serve each operation and how to recover them.

```mermaid
flowchart TB
    App[Application] --> API[Client API]
    subgraph JLite
        Controller[(Controller Zova)]
        Placement <--> Controller
        Coordinator <--> Controller
        Recovery <--> Controller
        API --> Router[Request router]
        Router --> Placement[Placement manager]
        Router --> Coordinator[Transaction coordinator]
        Replication[Replication manager]
        Recovery[Recovery manager]
        Events[Change dispatcher]
    end
    subgraph NATS
        RPC[Core NATS]
        JS[JetStream]
        Metadata[Cluster metadata]
        Decisions[Transaction decisions]
    end
    subgraph NodeA[Node A]
        A1[(Users owner)]
        A2[(Products standby)]
    end
    subgraph NodeB[Node B]
        B1[(Products owner)]
        B2[(Users standby)]
    end
    subgraph NodeC[Node C]
        C1[(Users standby)]
        C2[(Products standby)]
    end
    Router --> RPC
    Placement --> Metadata
    Coordinator --> Decisions
    Replication --> JS
    Recovery --> JS
    Events --> JS
    RPC --> NodeA
    RPC --> NodeB
    RPC --> NodeC
    A1 --> JS
    B1 --> JS
    JS --> A2
    JS --> B2
    JS --> C1
    JS --> C2
```

Every JLite node runs the same software. Under the first strategy a node may own several namespaces, host standbys for others, coordinate transactions, and route requests. JetStream holds shared authority once assignments become dynamic. The authority and durability requirements in phases 6 and 7 must be verified before dependent features are enabled.

### 3.1 Namespace strategy boundaries

Resolve four decisions from the namespace definition. Keep the decisions explicit in Go and implement only the owner–standby behavior below.

| Boundary | Question for the strategy | First implementation |
|---|---|---|
| Placement | Which nodes hold data and which operations may each serve? | One writable owner and zero or more read-only standbys, assigned statically at first |
| Replication | What is distributed, in what order, and what proves progress? | One Zova set per namespace, native opaque envelopes, history-scoped received and applied positions |
| Consistency | Which targets can satisfy a read and what evidence completes a write? | Local, owner, or token-aware reads and configurable commit, publication, receipt, or application acknowledgments |
| Recovery | What state can resume, when must it be rebuilt, and how can authority transfer? | Resume native history, rebootstrap on gaps that cannot be recovered, and require fencing and eligibility checks for promotion |

Keep namespace identity, request validation, controller persistence, transport, and lifecycle management shared. Resolve routing and completion through the namespace's selected behavior. Keep owner lookup, standby counts, history positions, and promotion rules inside the operations that need them.

Validate the combination at assignment time and when policies change. For example, reject a receipt requirement that exceeds the assigned standby count. If an assigned standby later becomes unavailable, honor the configured timeout without weakening the guarantee. Future namespaces may select different compatible combinations in the same cluster. Start with concrete Go functions and configuration checks. Defer additional strategies, a registry, and plugin APIs. The presets of Phase 13 only name combinations of these settings.

## 4. Storage model

### 4.1 Namespace

A namespace is the unit of distribution policy and placement. The owner–standby strategy maps each namespace to one Zova database set.

```text
ecommerce.zova
├── relational tables
├── object stores
├── vector stores
└── graph stores
```

Zova handles atomicity across members of the set. JLite handles distribution across machines.

### 4.2 Placement

| Namespace | Node A | Node B | Node C |
|---|---|---|---|
| users | Owner | Standby | Standby |
| products | Standby | Owner | Standby |
| orders | Standby | Standby | Owner |
| analytics | Owner | — | Standby |

Start with one writable owner per namespace, zero or more read-only standbys, explicit placement, and independent replication and consistency policies. Introduce automatic placement and rebalancing later.

### 4.3 Database granularity

For owner–standby, physical replication covers the entire database set. Choose namespace boundaries to reflect placement requirements. An application requiring separate geographical placement for users and analytics should put them in separate namespaces.

### 4.4 Local storage layout

```text
data/
├── node/
│   └── control.zova
├── namespaces/
│   ├── users/
│   │   └── main.zova
│   ├── products/
│   │   └── main.zova
│   └── orders/
│       └── main.zova
└── staging/
    └── bootstraps/
```

Zova owns its member files, replication directories, node-state files, and sidecars. JLite treats each database set as an engine-managed unit.

### 4.5 Controller persistence and distributed authority

Each JLite controller uses `node/control.zova` as its persistent operational database. Record intended work and observed progress transactionally so a restarted controller can reconcile unfinished operations. Keep it separate from the namespace databases it manages.

| Location | State and authority |
|---|---|
| Controller Zova | Stable local identity, namespace definitions and policies, accepted assignment revisions, observed roles and health, publication checkpoints, bootstrap and maintenance progress, reconciliation work, subscription cursors, and pending coordinator retries |
| Namespace Zova | Application data and transactional request results. Zova owns native history, standby positions, prepared holds, participant outcomes, and tracking state. Controller copies of native progress are observations. |
| JetStream coordination records | Once placement is managed, authoritative membership, namespace assignments and policies, ownership epochs, grants and revocations, and promotable membership. For distributed transactions, authoritative coordinator identity, participant set, immutable decision, and evidence required for safe reclamation. |
| JetStream transport streams | Durable envelope delivery, bootstrap transfer, and change publication. Transport acknowledgments prove broker persistence only. |

Through v0.4, explicit static configuration supplies assignments. The controller persists and reconciles them without electing a replacement owner. With managed placement, reconcile local records against the authoritative JetStream revision before acting on a change. After an uncertain write, read back the authoritative record before retrying. A cached grant cannot renew authority, and a pending local transaction cannot establish a global decision. If authority cannot be established, block the affected operation while permitting reads that still satisfy their policy.

## 5. Internal architecture

| Subsystem | Responsibilities |
|---|---|
| Control plane | Cluster identity, node registration, namespace definitions, assignments, ownership epochs, replication policies, membership changes, and maintenance |
| Data plane | Client writes, local reads, remote forwarding, validation, idempotency, transaction execution, and admission control |
| Replication | Producer lifecycle, envelope publication, standby consumption, bootstrap distribution, acknowledgments, retention, and recovery |
| Transaction coordinator | Participant discovery, preparation, durable decisions, resolution, recovery, and reclamation |
| Change distribution | Native tracking consumers, change paging, event publication, subscription progress, and expired consumer recovery |
| Operations | Health, diagnostics, metrics, backup coordination, ownership transfer, rebalancing, and schema maintenance |

## 6. Implementation roadmap

The phases implement the owner–standby strategy. References to owners, standbys, tokens, and promotion below describe that strategy's behavior. The shared controller applies each namespace's validated policies.

### Phase 0 — Clean foundation

Establish the new JLite architecture against stable Zova 2.0.

- [ ] Adopt Zova's Go v2 module and match native libraries, headers, and bindings.
- [ ] Replace legacy dependency setup and update container builds.
- [ ] Establish supported platforms and verify replication-capable CWAL support.
- [ ] Define the new JLite protocol version.
- [ ] Establish namespace storage layout and database ownership rules.
- [ ] Initialize the controller's Zova database and persist reconciliation work separately from namespace data.
- [ ] Define the four namespace strategy boundaries and validate the initial policy combinations.
- [ ] Define startup compatibility checks.

Preserve the previous implementation in Git history. Make a clean break with the old replication protocol. Where existing owner data is needed, use Zova's supported migration facilities and validate the resulting application schema before starting a new history. Recreate standbys from native bootstraps.

**Completion criterion** — A node initializes and reopens Zova 2.0 databases, validates its runtime environment, and resumes unfinished controller work from persistent state.

### Phase 1 — Local namespace engine

Build a reliable standalone storage node before introducing distributed behavior.

- [ ] Create and open namespaces, CWAL database sets, and named bound stores.
- [ ] Support transactional writes and mutation batches.
- [ ] Preserve request idempotency and conflict detection.
- [ ] Implement bounded write admission and transaction batching.
- [ ] Serve reads from read-only handles independent of the write path.
- [ ] Keep request bookkeeping per member, so disjoint writes share no rows.
- [ ] Run one batching writer per written member and declare footprints for requests that span members. The writers exist; requests that span members are designed in Phase 13.
- [ ] Handle Zova `Conflict` by retrying the complete transaction.
- [ ] Implement graceful shutdown and recovery of interrupted local operations.

| Capability | Initial support |
|---|---|
| Key-value records | Yes |
| Relational records | Yes |
| Transactional mutation batches | Yes |
| Objects, vectors, and graphs | Subsequent extension |
| Arbitrary remote SQL | Deferred |

Use one batching writer per written member as the local scheduling choice. Each writer commits a batch of requests in one transaction, so one fsync covers the batch. Writers on disjoint members commit concurrently under multi-writer CWAL. A request spanning members declares its complete footprint at begin and never relies on OCC. Keep per-member serialization out of the public API and the distribution contract. Commit mutations, request results and per-member progress atomically. Keep application sequences independent of replication positions because one envelope may cover multiple commits.

Serve reads from read-only handles that never wait on a writer's batch or fsync. Keep per-request bookkeeping, including idempotency and sequences, in the member that the request writes, so shared metadata cannot serialize disjoint writers. On a `Conflict`, retry the complete transaction when safe.

**Phase 1 implementation status.** A namespace declares its bound stores and relational tables. Creation makes the store members, gives each its own request and progress tables, and records the declaration; a different declaration fails to reopen. Row operations are insert, upsert, update and delete by primary key, plus a read by primary key. A rejected row request commits nothing and leaves its batch healthy; in a distributed transaction it votes no. Reads use a read-only pool and never wait for a batch. The main writer declares its footprint with `BeginPreparable`. `Busy`, `Conflict` and backpressure leave the writer healthy, and a conflicting batch is retried whole. Store writers arrived with Phase 10.

**Completion criterion** — A namespace works independently under concurrent access, retries, restarts, and transaction failures.

### Phase 2 — Native physical replication

Establish replication through Zova's native engine before adding network transport.

```mermaid
flowchart LR
    Write[Local transaction] --> Source[(Source)]
    Source --> Producer[Zova producer]
    Producer --> History[Native history]
    History --> Transport[Envelope transfer]
    Transport --> Receive[Standby receive]
    Receive --> Apply[Standby apply]
    Apply --> Replica[(Read-only standby)]
```

- [ ] Enable replication on owner databases and manage producer lifecycle.
- [ ] Inspect history IDs and positions.
- [ ] Export bootstrap directories and create native standbys.
- [ ] Transfer envelopes through an in-process transport.
- [ ] Receive and apply envelopes.
- [ ] Report durable standby positions.
- [ ] Recover interrupted replication and handle history invalidation.

#### Replication invariants

1. Envelopes remain opaque.
2. Each envelope belongs to one history.
3. Delivery preserves envelope order.
4. Zova exclusively handles standby application.
5. Received and applied positions remain distinct.
6. Replication progress survives restarts.
7. An incomplete bootstrap never becomes active.

The [planned envelope format](https://github.com/ata-sesli/zova/issues/409) can contain prepared-transaction records without page changes. Transport every envelope, including those with no ordinary database mutations.

**Completion criterion** — Two local databases remain synchronized through native physical replication after interrupted delivery and process recovery.

### Phase 3 — Distributed transport

Connect independent nodes through NATS.

| Mechanism | Proposed use |
|---|---|
| Core NATS | Request/reply, routing, and transient coordination |
| JetStream streams | Durable replication and transaction records |
| JetStream KV | Candidate for cluster metadata and assignment revisions |
| JetStream Object Store | Candidate for bootstrap transport |

Validate JetStream KV against the consistency and fencing requirements before using it for ownership coordination.

#### Proposed subject hierarchy

```text
jlite.<cluster>.rpc.<node>
jlite.<cluster>.replication.<namespace>.<history>
jlite.<cluster>.ack.<namespace>.<node>
jlite.<cluster>.bootstrap.<namespace>
jlite.<cluster>.transaction.<transaction-id>
jlite.<cluster>.changes.<namespace>
jlite.<cluster>.control.<node>
```

- [ ] Authenticate node communication and enforce namespace permissions.
- [ ] Implement owner request forwarding.
- [ ] Define framing for protocol version, namespace, owner, epoch, history, envelope number, integrity information, and opaque payload.
- [ ] Support large envelope fragmentation and bounded reassembly.
- [ ] Publish envelopes in order and persist confirmed publication progress.
- [ ] Implement durable standby consumers.
- [ ] Reconcile uncertain publication outcomes.
- [ ] Recover from broker disconnections.

Persist publication checkpoints in controller Zova. Updating transport progress in the source could generate additional replicated commits and create a feedback loop. After restart, reconcile publication against confirmed JetStream data and consumption against native standby positions.

**Phase 3 implementation status.** Owner request forwarding uses Core NATS request/reply on `jlite.v3.rpc.<node>`. A node forwards a write it does not own, and a read it cannot serve, to the owner named by the configuration or the authoritative placement. The forwarded request carries the ownership epoch, so a stale owner rejects it. Errors cross the wire as codes. The forwarding connection reconnects after broker restarts. The three-node run on separate hosts remains open.

**Completion criterion** — A three-node cluster replicates database changes through JetStream and recovers after network and broker interruptions.

### Phase 4 — Bootstrap, retention, and recovery

Make replication self-recovering.

```mermaid
sequenceDiagram
    participant R as Standby
    participant O as Owner
    participant Z as Zova
    participant T as Transport
    R->>O: Request bootstrap
    O->>Z: Export registered bootstrap
    Z-->>O: Directory and history position
    O->>T: Upload bootstrap
    O->>T: Publish integrity manifest
    R->>T: Download and verify
    R->>R: Create native standby
    R->>T: Consume subsequent envelopes
    R->>O: Report received and applied progress
```

**Gate A implementation status.** The runtime journals uploads and recovery work in controller Zova. Tests exercise a process kill during a multi-frame refresh, an offline standby spanning multiple retention cycles, producer restart, lost streams and backpressure. Unexpected stream replacements and invalidated source histories fail closed. These experiments leave the stable qualification checklist below open.

- [ ] Export a consistent bootstrap while writes continue.
- [ ] Preserve registered retention positions.
- [ ] Transfer complete bootstrap directories and verify integrity and completeness.
- [ ] Install standby generations safely using isolated staging and a recoverable switch.
- [ ] Resume interrupted transfers.
- [ ] Detect unavailable history and rebootstrap expired replicas.
- [ ] Reconcile stream loss and handle invalidated replication histories.
- [ ] Enforce storage budgets.

Zova's [planned bootstrap](https://github.com/ata-sesli/zova/issues/414) includes outstanding prepared-transaction records. Preserve the complete exported artifact.

| Budget | Protects against |
|---|---|
| Producer copy lag | Producer stalls |
| Native history retention | Offline standbys |
| JetStream retention | Transport backlog |

Start with Zova's backpressure policy. Report actual native standby receipt to the source. Broker persistence alone cannot establish standby durability.

| Condition | Action |
|---|---|
| Temporary producer failure | Restart producer |
| Temporary broker outage | Retain pending history |
| Duplicate envelope | Allow native deduplication |
| Missing envelope | Recover missing history |
| Unavailable history | Rebootstrap |
| Corrupt bootstrap | Reject and retry |
| History discontinuity | Block replication and initiate controlled recovery |
| Retention limit reached | Apply configured backpressure |
| Permanently removed standby | Explicitly retire registration |

**Completion criterion** — A disconnected node can return after an extended outage, obtain a new bootstrap when needed, and converge without manual database repair.

### Phase 5 — Consistency and durability policies

Allow applications to select their guarantees.

#### Proposed read modes

| Mode | Guarantee |
|---|---|
| `local` | Read the latest locally applied state |
| `owner` | Read from the statically assigned owner, or the current fenced owner once placement is managed |
| `at_least` | Wait until a supplied commit token has been applied |

#### Proposed write modes

| Mode | Acknowledgment condition |
|---|---|
| `local` | Owner transaction committed |
| `published` | Relevant envelope durably published to JetStream |
| `replicated` | Required standbys durably received the envelope |
| `applied` | Required standbys applied the envelope |

Each synchronous policy must define which standbys count and what happens when they are unavailable. A timeout after local commit leaves remote durability uncertain. Preserve the committed outcome and let clients resolve it through the request ID.

```mermaid
sequenceDiagram
    participant C as Client
    participant O as Owner
    participant R as Replica
    C->>O: Write record
    O->>O: Commit transaction
    O-->>C: Result and commit token
    C->>R: Read at least token
    R->>R: Wait for applied position
    R-->>C: Current record
```

**Gate A implementation status.** The experimental runtime implements these policies for static assignments. A replicated namespace returns a native covering token after commit. A supplied token constrains reads to its history. The controller counts reports from distinct assigned standbys. Request epochs prevent replay after the 65,536-result retention window expires. See the [runtime guide](README.md#consistency-and-acknowledgement-policies).

| Experimental evidence | Test |
|---|---|
| Local outcome survives a token retrieval error and retry | `TestConsistencyTokenFailureAfterCommit` |
| Publication waits for the broker, then a fresh standby reads with the owner offline | `TestConsistencyPublishedBrokerOutage` |
| Native receipt precedes visibility and survives standby reopen | `TestConsistencyReceiptBeforeApply` |
| Application, mixed namespace policies, obsolete history and timeout recovery | `TestConsistencyMixedPolicies`, `TestReplicatedService` |
| One standby cannot satisfy a two-standby requirement | `TestConsistencyRequiredStandbys` |
| Expired identities fail after pruning and restart | `TestConsistencyRetryWindow` |

These development checks leave the following stable qualification checklist open. Production durability still requires validating the completed Zova release and the deployment's broker and storage failure model.

- [ ] Return native commit tokens from successful writes.
- [ ] Support token-aware replica reads.
- [ ] Implement received-position and applied-position waits.
- [ ] Implement durability timeouts and explicit obsolete-history errors.
- [ ] Expose replication progress to clients.
- [ ] Preserve idempotent retries even if token retrieval fails after commit.
- [ ] Establish a bounded request-retention policy independent of snapshots.

**Completion criterion** — Applications can choose low-latency local access, causal reads, and stronger replication acknowledgments.

### Phase 6 — Cluster control plane

Move from static configuration toward managed placement. Model cluster identity, nodes, namespaces, assignments, ownership epochs, replication policies, and maintenance operations.

```mermaid
stateDiagram-v2
    [*] --> Unassigned
    Unassigned --> Provisioning
    Provisioning --> Bootstrapping
    Bootstrapping --> CatchingUp
    CatchingUp --> Standby
    Standby --> Promoting
    Promoting --> Owner
    Owner --> Draining
    Draining --> Standby
    Standby --> Removing
    Removing --> Unassigned
```

**Gate A implementation status.** [Managed standby placement](README.md#managed-standby-placement) implements registration, conditional assignment revisions, controller reconciliation, standby changes and interrupted placement recovery. JetStream is authoritative. Controller Zova stores the stable local identity, accepted revision and pending work. A placement revision never grants ownership or promotion eligibility.

`TestManagedRegistration`, `TestManagedConditionalPlacement` and `TestManagedReconcile` cover identity and authority. `TestManagedStandbyChanges` and `TestManagedPreservePolicy` exercise membership changes. `TestManagedInterruptedPlacement` exits a process after broker acceptance and after local journaling. `TestManagedInterruptedRetirement` checks cleanup after native registration loss. `TestManagedAuthorityLoss` checks stream loss and replacement. These experiments leave the stable qualification checklist and enablement gates open.

**Planned fencing experiment — 2026-12-13.** The [runtime guide](README.md#ownership-epochs-and-planned-retirement) documents the fixed owner's grant, node-wide drain, irreversible cooperative retirement and candidate records. The durable local fence precedes publication of the revocation. A placement revision alone cannot reauthorize a retired writer.

| Development check | Evidence and limit |
|---|---|
| Epoch binding | `TestManagedOwnershipEpoch` exercises a non-default epoch, stale requests and a stale grant. Frame and acknowledgement tests check foreign epochs. |
| Drain and planned retirement | `TestManagedDrain` waits for queued work across namespaces. `TestManagedPlannedFence` checks drain and revision preconditions and restart protection. |
| Candidate membership | `TestManagedCandidateMembership` requires a recorded applied cut and explicit withdrawal. Promotion eligibility and changes with outstanding votes or resolutions remain unqualified. |
| Owner isolation | `TestManagedPartitionAfterAdmission` isolates only the owner. Admitted work still commits locally but returns `ErrUnconfirmed`. A cooperative fence from the peer is refused. |
| Competing updates | `TestManagedCompetingControllers` races two connections using the same grant and revision. Only one conflicting change succeeds. |
| Interrupted revocation | `TestManagedInterruptedFence` exits after local journaling, recovers the conditional update and rejects a replayed grant at a newer revision. |

These checks cover a cooperative process and a single development broker. They leave unreachable-owner fencing, production durability, promotion eligibility, safe promotable membership changes and authoritative transaction decisions open. Ownership transfer, automatic failover and distributed transactions remain disabled. Revalidate against stable Zova 2.0.

**Promotable membership and authority revocation — 2026-12-18.** `TestPromotableSetFrozenDuringTransaction` shows that every standby change waits while a vote or resolution is open, and that a transaction whose pinned placement changed before it prepared aborts (C2, C3).

The [authority chain](README.md#authority-confirmation-and-revocation) adds revocation of an unreachable owner. The owner appends a conditional confirmation to `jlite.v3.control.authority.<namespace>` before it acknowledges a write or publishes an envelope. Each record binds the owner, its registration identity, the ownership epoch, the native commit token and the request sequence. `RevokeOwner` appends a terminal record to the same subject, then publishes the revoked placement with the last confirmed cut and the next epoch. A write result separates the local commit, its confirmation and the policy acknowledgement. Unconfirmed commits are never published.

| Development check | Evidence |
|---|---|
| Revocation timing | `TestAuthorityRevokeBeforeCommit`, `TestAuthorityRevokeBeforeConfirmation` and `TestAuthorityRevokeAfterConfirmation` revoke before the local commit, between the commit and its confirmation, and after a stored confirmation whose reply was lost. |
| Concurrent writes | `TestAuthorityRevocationDuringTraffic` revokes under eight writers. Every success is within the revoked cut, and nothing past it is published. |
| Lost replies and stale views | `TestAuthorityLostReplyOutsideDedup` finds a stored record after deduplication. `TestAuthorityStaleHead` appends from stale heads and a foreign lineage. |
| Partition and leader loss | `TestAuthorityPartitionedOwner` revokes an isolated owner. `TestAuthorityControlLeaderLoss` kills the control stream leader of three brokers. |
| Restart and takeover races | `TestAuthorityConfirmsAcrossRestart` and `TestAuthorityInterruptedRevocation` reopen owners and complete an interrupted revocation from two concurrent nodes. |
| Prepared transactions | `TestAuthorityRevokePreparedParticipant` revokes a prepared participant. The coordinator decides abort, and the healthy participant resolves and accepts writes again. The revoked holder reopens with the namespace offline and its hold and native prepare intact. |

`TestAuthorityCostDiagnostic` (opt-in through `JLITE_AUTHORITY_DIAGNOSTIC_OUTPUT`) compares 1,024 writes against `ab45f81` on one Fedora host with a single local broker using `SyncAlways`. It covers 1 or 32 mutations per request and 1, 8 or 64 callers, with six samples per case. Median throughput moved between −10% and +15%, in both directions and within run-to-run variation on a shared host. A single conditional append measured 0.1–0.7 ms. The measurement does not cover a networked or three-replica control stream, where each confirmed batch adds a broker round trip and its replication.

This is acknowledgement fencing, not storage fencing. An isolated owner can commit admitted work locally and serve reads until it observes the revocation. Phase 8 builds a successor from the revoked cut, which excludes those commits, and allows revoking a successor.

- [ ] Register stable node identities.
- [ ] Store versioned namespace assignments and reconcile them with local state.
- [ ] Add standbys dynamically and remove them safely.
- [ ] Track promotable standby membership.
- [ ] Implement ownership epochs and reject stale ownership messages.
- [ ] Establish owner fencing.
- [ ] Recover interrupted placement changes.
- [ ] Implement graceful node draining.

#### Authority and fencing prerequisite

Use versioned JetStream coordination records with conditional updates for assignment changes. Bind each grant to the namespace, node identity, and epoch. Reject stale requests and acknowledgments. A revision check at request admission alone leaves a window for an old writer to commit after revocation.

Before transferring authority, prove the previous writer can no longer commit, including through in-flight requests, an isolated process, or a restart. For planned transfer, drain and disable the old writer and verify it cannot reopen under a stale grant. For an unreachable owner, refuse promotion unless the successor starts from an authoritative cut that excludes everything the stale owner can still commit (see Phase 8). A timeout or a higher epoch alone is insufficient.

**Enablement gates** — The two gates are separate. Distributed transactions under fixed ownership require acknowledgement fencing, authoritative confirmation of every counted vote and the authoritative decision storage specified in phase 7 (see the Phase 7 fixed-ownership gate). Unplanned promotion and automatic failover also require the Phase 8 successor cut. Verify each under partition, restart, and competing-controller tests. Keep a feature disabled if the chosen JetStream configuration or fencing mechanism cannot meet its requirements.

**Completion criterion** — A cluster can add and remove namespace replicas through durable, recoverable assignment changes.

### Phase 7 — Distributed transactions

Support atomic commitment across independently owned Zova namespaces. Zova provides durable prepared transactions. JLite coordinates the participants.

**Implementation update — 2026-12-18.** The [Phase 7 qualification harness](README.md#phase-7-transaction-qualification) exercises bounded mutation batches, conditional JetStream decisions, native prepared participants, replicated votes, explicit coordinator takeover, resolution, controller-backed recovery and local cleanup. The Go bindings and C ABI are pinned together at [ba825e6](https://github.com/ata-sesli/zova/commit/ba825e68288257c419f34fed6839ae94259a94f5). Tests cover process exits before and after the decision, competing decisions, quorum loss, stream replacement, and offline candidates during prepare and resolution.

**Reclaim and revoked participants — 2026-12-18.** Each participant forgets its native outcome and releases its hold once its own resolution is recorded. That record already requires the owner's resolution and receipt by every pinned candidate (C5). The decision stream keeps one revision per transaction. Its completion record carries no mutations and stays as a tombstone against XID reuse. Before deciding, the coordinator aborts if any pinned placement has a newer revision, so a revoked participant no longer leaves the transaction undecided. `TestTransactionParticipantReclaim` and `TestAuthorityRevokePreparedParticipant` cover both.

**Fixed-ownership gate and public API — 2026-12-18.** Distributed transactions now have their own gate, separate from unplanned failover. Under fixed ownership no participant's state is rebuilt on another node, so atomicity does not need storage fencing of a stale owner. It rests on three rules:

1. A prepare vote or resolution counts only after the owner's authority chain confirms its commit position, including on namespaces with no pinned standby. No confirmation can follow a revocation, so every counted vote lies within the revoked `fence_token` cut.
2. Revocation leads to abort only while no decision is recorded. The conditional decision append never rewrites a decision, so a durable commit stays immutable and recoverable.
3. A revoked participant keeps its hold and native prepare offline. An unavailable participant blocks completion; atomicity is never traded for availability.

| Test | Evidence |
|---|---|
| `TestFixedVoteNeedsConfirmation` | A prepare on a namespace with no pinned standby is not counted while its confirmation is held. The test fails without rule 1. |
| `TestFixedRevokeBeforePrepare` | Abort with no votes; both holds released. |
| `TestFixedRevokeAfterPrepare` | The counted vote lies within the cut. Abort; the healthy participant releases, the revoked one stays held. |
| `TestFixedRevokeDuringDecision` | A commit recorded after the revocation stands across steps, restart and an attempted abort. The healthy participant commits. |
| `TestFixedRevokeRacesDecision` | Concurrent revocation and decision. Either outcome; a commit counted only votes within the cut. |
| `TestFixedRevokeAfterCommit` | The commit stands and the record stays incomplete while the revoked participant is held. |
| `TestTransactionAPI` | Round trip, idempotent retry, conflicting ID reuse, abort at the deadline and recovery when the offline participant returns. |
| `TestTransactionTokens` | A committed transaction returns a commit token per namespace once applied; reads with those tokens wait on a paused standby; an abort returns none. |

`Runtime.Transact`, `TransactionStatus`, `AwaitTransaction`, `ProvisionTransactions`, the CLI commands and the managed transaction worker are experimental. The single-host tests above qualify them; they are not production-ready.

The checklist below tracks release qualification. Production use of distributed transactions still waits for durability at each acknowledgement level, safe promotable membership changes, authoritative decision storage on independent failure domains and stable Zova 2.0. Production use of switchover, promotion and automatic failover also waits for multi-host qualification. Automatic failover is off by default. Revalidate all assumed APIs and guarantees against stable Zova 2.0.

#### Authoritative decision storage

Use a dedicated, replicated JetStream decision store keyed by the non-reusable transaction ID. Before prepare, durably record the participant set, applicable assignment revisions, promotable membership, and coordinator authority. Use a conditional transition from undecided to exactly one immutable outcome. Fence competing coordinators with the current authority revision. Require confirmed durable persistence before sending any resolution.

After a timeout or takeover, recover the authoritative record and resume its decision. If the outcome cannot be established, preserve the holds. Controller Zova stores work to retry and observed acknowledgments. Only the JetStream record authorizes resolution. Prevent automatic expiration or eviction of unresolved records and retain decisions until C5 is satisfied. Verify these properties before enabling distributed transactions.

Relevant upstream work includes the [prepared transaction core](https://github.com/ata-sesli/zova/issues/401), [read-hold isolation](https://github.com/ata-sesli/zova/issues/403), [base identity checks](https://github.com/ata-sesli/zova/issues/405), [public API](https://github.com/ata-sesli/zova/issues/410), and [replicated coordinator contract](https://github.com/ata-sesli/zova/issues/418).

An example transaction spans three owners.

| Namespace | Owner | Operation |
|---|---|---|
| accounts | Node A | Debit customer |
| inventory | Node B | Reserve inventory |
| orders | Node C | Create order |

#### Two-phase commit

```mermaid
sequenceDiagram
    participant C as Coordinator
    participant D as Durable decision log
    participant A as Accounts
    participant B as Inventory
    participant O as Orders
    C->>D: Record transaction and participants
    par Prepare
        C->>A: Prepare
    and
        C->>B: Prepare
    and
        C->>O: Prepare
    end
    A-->>C: Durable prepared vote
    B-->>C: Durable prepared vote
    O-->>C: Durable prepared vote
    C->>D: Persist COMMIT decision
    D-->>C: Decision durable
    par Resolve
        C->>A: Commit prepared transaction
    and
        C->>B: Commit prepared transaction
    and
        C->>O: Commit prepared transaction
    end
    A-->>C: Resolved
    B-->>C: Resolved
    O-->>C: Resolved
    C->>D: Mark resolution complete
```

#### Coordinator responsibilities

- [ ] Generate globally unique, non-reusable 128-bit transaction IDs.
- [ ] Persist participant membership before preparing.
- [ ] Determine the authoritative coordinator for each transaction.
- [ ] Collect prepared votes and enforce their replication requirements.
- [ ] Record exactly one durable commit or abort decision.
- [ ] Retry resolution until all participants acknowledge.
- [ ] Recover incomplete transactions after coordinator failure.
- [ ] Reclaim decisions only when safe.

#### Mandatory correctness conditions

| Condition | JLite requirement |
|---|---|
| C1 | Count a prepare only after Zova confirms durable preparation. |
| C2 | Every promotable standby must durably receive the prepare token before counting a failover-safe vote. |
| C3 | Promote only standbys covering every outstanding prepared vote. |
| C4 | Fence previous owners and accept acknowledgments only from the current lineage. |
| C5 | Persist decisions before resolution. Forget only after current primary acknowledgment and receipt of the resolution token by every promotable standby. |
| C6 | Treat a base identity mismatch as an invariant violation requiring intervention. |

These conditions come from Zova's [Stage 3 feasibility report](https://github.com/ata-sesli/zova/blob/b3278f064cb1d6324c9c745946b3c23e0858aedf/experiments/2.0-feasibility/reports/zova-2.0-feasibility-stage3.md) and [revised decisions](https://github.com/ata-sesli/zova/blob/b3278f064cb1d6324c9c745946b3c23e0858aedf/experiments/2.0-feasibility/reports/zova-2.0-feasibility-r3-decisions.md).

```mermaid
stateDiagram-v2
    [*] --> Created
    Created --> Preparing
    Preparing --> CommitDecided: All durable votes
    Preparing --> AbortDecided: Failed vote
    CommitDecided --> Resolving
    AbortDecided --> Resolving
    Resolving --> Resolved
    Resolving --> Recovering: Participant unavailable
    Recovering --> Resolving
    Resolved --> Reclaimable: C5 satisfied
    Reclaimable --> Forgotten
```

| Event | Required behavior |
|---|---|
| Participant rejects prepare | Decide abort |
| Coordinator crashes before decision | Recover authoritative transaction state; if the coordinator stays absent from the broker and has no successor, a participant records an abort |
| Coordinator crashes after decision | Resume the recorded decision |
| Participant unavailable after commit decision | Keep retrying commit |
| Resolution acknowledgment lost | Query or retry resolution |
| Prepared participant promoted | Resolve against the eligible new owner |
| Base identity mismatch | Stop resolution and report corruption |
| Coordinator decision unavailable | Preserve outstanding prepared state |

A decided commit must never become an abort. Start with explicit, bounded transactional mutation batches. Global serializability and globally consistent cross-namespace read snapshots require additional concurrency control beyond two-phase commit.

**Completion criterion** — Cross-namespace transactions retain one authoritative outcome through coordinator crashes, owner restarts, message duplication, and eligible participant failover.

#### Store transactions

Before stage A, a participant prepared only main, and a prepared transaction
froze it: writes to main, change tracking, `AddStores`, `RemoveStores` and
`ChangeSchema` refused with `ErrTxHeld` until the transaction completed. Zova holds a
prepared transaction's whole member: a write to it returns `BUSY` at once. A
member is one SQLite file under CWAL, so Zova won't offer row or table holds.
Zova's own advice is to split independently written data into bound stores (up
to 30 per set), and to run transactions only on the stores they write. That is
the fix for the freeze, not a stopgap.

Two Zova facts shape the design:

- A prepared transaction holds the members it reads as well as those it
  writes. So a store transaction declares only its store, as a write, and no
  read members.
- `PreparedTransactions` lists XIDs only, not members. jlite records which
  member each prepared transaction holds.

**Stage A — a transaction write may target one store.** Still at most one
outstanding transaction per namespace.

1. Request. A `TransactionWrite` changes exactly one member of its namespace:
   main or one bound store. `TransactionRequest.Validate` drops the "records and
   rows, not stores" refusal. It requires every mutation of a write to name
   the same member and the store to exist in the namespace's schema.
2. Prepare on the store's writer. The participant prepares through
   `storeWriter(spec)`, under that writer's lock. Its scope is
   `Writes: [PreparedStore(kind, name)]` and nothing else. The mutations go
   through `applyStore`. The request sequence goes to the store's ledger:
   `sequence` and `advanceSequence` already route there on a store writer.
   Nothing in a store transaction may read or write main.
3. Resolve on the same store writer. Its batches serialize with the
   resolution, and its tokens cover it. Ordinary writes to main continue.
4. Hold records the member. `txHold` and `PreparedTransfer` gain the held
   member. `checkPrepared` compares Zova's installed XIDs with the recorded
   hold.
5. Admission per member. Only the held member's writer refuses writes:
   `Admit` on main, or that store's writer. Change tracking pauses only on a
   held main. `ChangeSchema` refuses only while main is held. `AddStores`
   and `RemoveStores` rewrite main's schema, so they refuse while any member
   is held.
6. Handover. Switchover, `resolvePromoted` and the promoted node
   (`runtime.open`, which marks the writer held today) restore the hold on the
   recorded member, not on main. Failover keeps refusing a namespace with a
   prepared participant; lifting that is a separate Phase 8 item.

**Stage B — several transactions on disjoint members of one namespace.** Up
to Zova's eight hold slots per set.

1. The controller hold key becomes namespace plus member, and
   `requireFree` checks the member.
2. `Placement.Prepared` becomes a list, one entry per held member. The
   switchover cut check compares `OpenPreparedRecords` with the list's length
   instead of expecting one.
3. A transaction whose member is already held votes no, as today. One that
   would exceed the hold slots votes no too.

Stage A is useful on its own. Stage B only matters when one namespace runs
concurrent transactions.

**Stage A status.** Implemented. A participant prepares on its member's
writer and records the member in its hold and in a prepared transfer; an
unknown store votes no. `TestStoreTransaction` covers main writes beside a
prepared store transaction, across an owner restart, and the no vote.
`TestSuccessorPrepared` covers a store transaction inherited through
switchover, committed and aborted.

**Stage B status.** Implemented. A namespace's holds are one controller row
listing at most one hold per member and eight in all; a transaction on a held
member, or beyond the eighth hold, votes no. `checkPrepared` matches the set's
prepared XIDs against every hold. `Placement.Prepared` is a list, one transfer
per held member: a switchover pins each, the cut must hold exactly that many
open prepared records, promotion resolves each on the promoted set, and the
successor drops each transfer from its placement as its transaction
completes. `TestConcurrentMemberTransactions` runs two transactions on
disjoint members of both namespaces at once, a third on held members that
votes no, and an owner restart with both prepared. `TestSuccessorPrepared`
`both/*` transfers two transactions with opposite decisions through one
switchover. `TestMayHold` covers the per-member and eight-hold limits.

#### Cross-namespace reads and control-record signing

- Cross-namespace snapshot reads are implemented as designed below.
- Read-your-writes across namespaces is implemented. A write returns its commit
  token, and `AwaitTransaction` returns a token per namespace once every
  participant has applied a commit (each participant's recorded resolution
  token). A read with a namespace's token waits for that namespace. That is
  causal, not a snapshot. A multi-namespace read call would only bundle these
  reads and is not planned. `TestTransactionTokens` reads with the tokens on
  a standby whose delivery is paused, and `TestStoreTransaction` reads a store
  with one.
- Signed control records wait until nodes or broker accounts aren't equally
  trusted. Until then, broker permissions are the control. Signatures protect
  content, not availability, so they wouldn't replace those permissions.

#### Cross-namespace snapshot reads

**Status: stages 1 and 2 are implemented. Stage 3 needs measurements that show
starvation, and they are still to be taken.**

**Problem.** Each namespace is read on its own. After a transaction commits,
its participants apply it at slightly different times, so a reader can see a
transfer debited in one namespace and not yet credited in another.
`AwaitTransaction` avoids this only for a caller that knows the transaction's
ID.

**Guarantee.** `ReadSnapshot` returns results that were all current at one
moment between the call and its return. It follows that:

- a transaction is visible in every namespace read or in none;
- if one write finished before another began, a result with the second also has
  the first;
- everything returned is confirmed by its namespace's authority chain.

It covers one call. Two calls can see different moments, and a write based on
the result isn't protected against changes made since. That would need
transactions that validate what they read.

**Approach: read, then check that nothing moved.** The method is the "double
collect" used for [atomic snapshots](https://en.wikipedia.org/wiki/Shared_snapshot_objects):
if a second look finds every part unchanged, all parts were current together
between the two looks.

```mermaid
sequenceDiagram
    participant R as Node serving the call
    participant A as Owner of accounts
    participant B as Owner of orders
    par Round 1: read
        R->>A: Reads
        A-->>R: Results, marks
    and
        R->>B: Reads
        B-->>R: Results, marks
    end
    Note over R,B: The snapshot's moment
    par Round 2: check
        R->>A: Unchanged since these marks?
        A-->>R: Yes, plus unresolved transactions
    and
        R->>B: Unchanged since these marks?
        B-->>R: Yes, plus unresolved transactions
    end
    Note over R: Return round 1, or retry
```

1. **Read.** One request per namespace goes to its owner, all in parallel. The
   owner runs that namespace's reads in one read transaction and returns the
   results with their *marks*: ownership epoch, database ID, schema, and the
   request sequence of each member read. Zova already shows such a transaction
   every member of a set at one commit.
2. **Check.** After every round 1 reply has arrived, each owner is asked
   whether its marks still hold. It first lists the unresolved transactions on
   the members read, and then compares the marks in a new read transaction. The
   order matters: a transaction that commits between the two steps changes a
   sequence.
3. **Confirm.** The owner also waits until its current position is confirmed,
   then reads the authority head and requires it to be its own grant's record.
4. **Decide.** The call succeeds if every mark holds and no unresolved
   transaction could be half visible. Otherwise it retries until the context's
   deadline, then returns `ErrSnapshotConflict`.

The marks use per-member sequences, not the set's commit position, so writes to
a store that isn't read don't cause a retry. Together they cover every
operation that can change a result:

| Operation | Mark that changes |
|---|---|
| Write to records, rows or a store, also object chunks and spanning writes | Sequence of each member written |
| Transaction commit | Sequence of each member written |
| `ChangeSchema`, `AddStores`, `RemoveStores` | Schema: its version only grows, so removing a store and adding it back also shows |
| Switchover, failover, rejoin | Ownership epoch |
| Restore | Database ID |
| Namespace deletion | None: the check reads the placement record, which then refuses |

An index build, change tracking and a rejected write change no result, and no
mark.

**Transactions in flight.** Unchanged marks aren't enough. Between a
transaction's first and last resolution, every namespace can be still while one
shows the transaction and another doesn't. The one that doesn't still has it
prepared, so round 2 reports each such transaction with one of two states:

| State | Meaning |
|---|---|
| `prepared` | Not applied here |
| `resolving` | The native commit or abort has started and may be visible |

The writer sets `prepared` before its vote can be recorded, `resolving` before
it calls Zova to resolve, and clears the entry after that call returns. For
each reported transaction, consider the members read that it writes:

- `prepared` in all of them: nobody had applied it, so it is invisible
  everywhere. Accept.
- Otherwise one of them may have applied it. Retry the namespaces that report
  it, after they have resolved it.
- It writes only one of the members read: no half is visible. Accept.

The controller's hold can't supply these states, because it stays until every
replica has the resolution, long after the commit is visible. The hold does
need the transaction's participants and members, which it doesn't record today,
so that the check needs no read of the decision stream.

**Why it is correct.** Take a moment after the last round 1 read and before the
first round 2 check. Every mark held at both ends and sequences only grow, so
each result was current at that moment. Suppose transaction T was visible in A
and not in B. A commit is decided only after every vote, so B had prepared T by
then. If B resolved T before listing, its sequence moved and the marks fail. If
not, B lists T. A had already applied T, so A lists it as `resolving` or not at
all, and the call retries.

**Waiting.** A retry waits on the owner's commit signal rather than polling:
round 1 names the transactions to wait for. An undecided transaction therefore
delays the read until it is decided. The abort for lost coordinators above
bounds that delay, except for a coordinator that hangs while connected.

**Busy namespaces.** Any write to a member read between the two rounds forces a
retry, so a constantly written member could starve the call. If measurements
show that it does, the last attempts ask owners to pause commits on the members
read from round 1 until round 2, for a short fixed limit. The check stays the
same, so an expired pause costs a retry and never a wrong result. The pause
also delays resolutions, and overlapping pauses could starve writers, so an
owner must space them out.

**Costs and limits.**

- Two parallel round trips to the owners, plus one authority read per
  namespace. Nothing is written to the broker or the namespaces.
- Owners only. A standby may be past or short of the moment and can't return to
  it, so naming one is refused rather than served inconsistently.
- Every namespace must have a reachable owner. A move or failover during the
  call changes the epoch and forces a retry.
- No read transaction stays open between rounds, so checkpoints aren't held up.
- The ownership check reads the control stream's leader, which has the
  limitation below. Today's single reads read the placement record the same way.

**Interface.**

```go
// ReadSnapshot runs up to 64 reads of up to 16 namespaces as of one moment.
func (r *Runtime) ReadSnapshot(ctx context.Context, reads []jlite.ReadRequest) ([]jlite.ReadResult, error)
```

A read may carry a `CommitToken`; the snapshot then includes that commit. A
transaction shows once it is applied, which can be after `Transact` returned, so
a caller that needs it passes the tokens of `AwaitTransaction`. `ctl
read-snapshot` takes the reads as a JSON file.

**Alternatives considered.**

| Alternative | Why not |
|---|---|
| Hold every member through a read-only transaction | Blocks writers on every read and adds replicated decision records |
| Global timestamps, as in [Spanner](https://pdos.csail.mit.edu/6.824/notes/l-spanner.txt) | Needs old versions of rows. Zova can't read at a past position |
| Version metadata per item, as in [RAMP](https://www.bailis.org/blog/scalable-atomic-visibility-with-ramp-transactions/) | Also needs old versions, and gives whole transactions but not one moment |
| Keep a [SQLite snapshot](https://www.sqlite.org/wal.html) open per namespace | The snapshots start at different moments, so the check is still needed, and long ones hold up checkpoints |

**Stages.**

1. *One namespace.* Run several reads in one read transaction on the owner and
   return marks. Today a table read opens its own transaction, so that moves
   to the caller.
2. *Snapshot.* Transaction states on the writer, participants in the hold, the
   check request, `ReadSnapshot`, waiting and `ctl`.
3. *Pause.* Only if stage 2's measurements show starvation.

**Tests.**

- Concurrent transfers between two namespaces while snapshots check that the
  total never changes. The same test with single reads must fail, to show that
  it can detect the problem.
- Stop one participant between a recorded commit and its native commit: the
  call waits, then sees the transaction in both namespaces.
- A transaction prepared in both and undecided: the call returns without it.
- Two ordinary writes in order, to two namespaces: never the second alone.
- A schema change, switchover, failover and owner restart between the rounds.
- An owner whose grant was revoked: never a successful result.
- Retries and latency against write rate, which decides stage 3.

**Decisions (2026-12-23).**

1. The guarantee is one moment, as stated above.
2. Only owners serve snapshot reads.
3. Ownership is checked by reading: the placement record and the authority
   head, after round 1. Its limitation, below, stays documented. A check that
   doesn't have it is a correctness requirement before stable.
4. A call covers at most 16 namespaces and 64 reads, and the reply for one
   namespace must fit in one broker message. Both limits are provisional.
5. Writers are paused only if measurements show significant starvation, and
   then for a bounded time.

**Limitation: broker leadership transitions.** The placement record and the
authority head are read from the control stream's leader without a quorum
round. A leader cut off from the other brokers can keep answering until it
notices that it lost them, while a new leader has already stored a revocation
and a successor serves. NATS 2.15.0 checks every 10 seconds whether a leader
has heard from a majority within the last 10, so this can take about 20
seconds. If the revoked owner and the node serving the call are
both on the old leader's side, the old records pass the check, and the call can
return a state that the successor has already changed. The data is confirmed
and consistent across the namespaces on that side, but it isn't current. An
append conditional on the head, or another read that needs a quorum, would
exclude this at the cost of a replicated write per namespace and call.

### Phase 8 — Ownership transfer and failover

Move writable ownership without losing required committed or prepared state.

**Qualification update — 2026-12-18.** Phase 6–7 tests exercise loss of the decision leader after commit, replacement of placement authority and loss of a local hold. The transaction harness requires three replicas for both authority streams. These checks use one process for the brokers and leave independent failure domains and production durability unqualified.

The [planned switchover experiment](README.md#ownership-transfer) now exercises one cooperative handoff through a private managed runtime. JetStream binds the successor grant to the terminal placement and new history. Controller Zova pins the revision and verified generation. The runtime reconciles remaining replicas, preserves the namespace policy and rejects the retired owner.

**Promotion core — 2026-12-18.** [Ownership transfer](README.md#ownership-transfer) is public and experimental. The successor grant moved from a separate subject into the placement record, so a successor is a regular owner: it changes membership, hands off again, can be revoked and serves transactions. Each handoff adds one to the ownership epoch. A conditional update from the terminal record's revision admits one successor per terminal record. A node whose grant was fenced or revoked never serves that lineage again; once a successor exists it detaches and forwards (Phase 11 lets a later owner add it back as a new standby).

- `Runtime.Switchover` and `switchover` hand a drained owner's grant to a nominated standby. The target promotes itself when it reads the terminal record and resumes an interrupted promotion on restart.
- `Runtime.Promote` and `promote` take over a revoked namespace. The caller must be a nominated candidate whose closed standby holds exactly the revoked `fence_token`, received and applied on the same history. It names itself in the revoked record and promotes the same way. Prepared participants inside the cut do not block it. A standby copy reports only how many there are, so the successor lists them after native promotion. It reads each decision, records an abort where there is none, and resolves them before it enables the new history and serves requests. The successor record carries no participants, so members are free at once and a second failover stays possible.
- The successor's transaction worker then rereads the decision stream. It records each inherited resolution under its own grant once every replica received it, including ones the lost owner applied but never recorded. It takes over a transaction that the lost owner coordinated.
- A lost owner that returns keeps its hold and native prepare offline. A later owner can add it back as a standby once every held transaction has a recorded decision; its copy, with the native prepare, then moves to `retired/`. It waits for the decision rather than the resolution, because the successor records the resolution only after every standby received it, and the rejoining node is one of them.
- A participant records an abort for an undecided transaction whose coordinator the broker has reported absent for the request timeout. A timeout never counts as absence. The delay is short because a wrong guess is harmless: the decision append is conditional, so an abort after a recorded commit is refused.
- While a planned successor record carries a prepared participant, writes, membership changes, switchover and revocation wait for the transaction to complete.
- Automatic failover is experimental and off by default. A node with `NodeOptions.FailoverAfter` set pings the owner over the broker. When the broker has reported no node serving the owner's subject for that long, a nominated candidate that has received and applied the owner's last confirmed commit calls `RevokeOwner`, then `Promote`. A candidate short of that commit does not revoke, nor does one whose remaining standbys could not meet the namespace policy, since `Promote` would refuse it. The placement updates admit one successor among competing candidates. A revoked namespace without a successor is promoted the same way, which also finishes a takeover interrupted between the two steps. Failure detection is broker presence plus writer progress. A ping that names the namespace is answered with how long its writer has been inside one batch commit; that time starts once the batch holds the writer lock, so waiting behind an export or a transaction step does not count. A candidate counts the owner absent from the start of a stall, so a busy owner whose commits finish is never replaced. A ping timeout or the candidate's own lost connection proves nothing, so a whole process that hangs with its broker connection open is detected only once the broker drops the connection.

| Qualification test | Evidence |
|---|---|
| `TestPlannedSwitchover` | Public switchover. The target's process exits after native promotion; on restart it finishes the promotion while opening. The retired owner detaches and its epoch is rejected on the new history. |
| `TestSuccessorInterruptedGrant` | Halt after the generation check and after enabling the new history; each restart resumes. A replayed terminal record takes the namespace offline and neither lineage serves. |
| `TestSuccessorRouting` | Resume from retirement, rebuild a follower, preserve applied acknowledgement and retry identity through a three-process broker restart. |
| `TestSuccessorPrepared` | Keep undecided work held. Recover a recorded commit or abort on the sole nominee, acknowledge resolution on the new history and clear the carried participant. |
| `TestSuccessorCompetitionAndPartition` | Select one winner, keep the returning owner detached and deny new writes when the successor loses contact with JetStream. |
| `TestAutomaticFailover` | A present owner keeps its namespace past the failover delay. After the owner is cut off from the broker, its sole nominee takes over; with two nominees exactly one does and the other follows the new history. The successor's sequence continues and only it counts a failover. Failover without a managed cluster is rejected. |
| `TestFailoverPreparedTransaction` | The owner dies before preparing, before or after its vote is recorded, after the commit is recorded, and after applying it without recording that; as coordinator or not. The standby fails over by itself, serves at once with the right sequence and completes the transaction. An interrupted promotion resumes. The old owner returns, leaves the transaction alone and rejoins as a standby. |
| `TestFailoverPreparedRejoin` | The returning owner is refused as a standby while its transaction is undecided, and rejoins once the decision is recorded, before the resolution is. |
| `TestTransactionLostCoordinator` | An absent coordinator's undecided transaction aborts and frees its members; a recorded commit stands; a coordinator whose subject is served but silent is left alone. The returning coordinator applies the recorded outcome. |
| `TestFailoverPreparedStore` | One failover resolves a commit on main and an abort on a store. |
| `TestFailoverPreparedTwice` | The first successor dies after taking the transaction over and before recording its resolution; the second successor records and completes it. |
| `TestPromotionLineage` | Four nodes. Switch over, add a standby and nominate on the successor, then isolate and revoke it while it commits locally past the cut. An unnominated standby and a stale revision cannot promote. The promoted candidate starts a new history at the cut, the stale commit stays only in the revoked owner's file, the remaining standby applies the new lineage, the revoked epoch is rejected and both retired owners stay out after restart. |

The process tests share one Fedora host. They leave multi-host durability, power-loss survival, unrestricted promotable membership changes and stable Zova validation open. Automatic failover is experimental and off by default.

#### Planned transfer

1. Stop admitting new writes on the current owner.
2. Drain active transactions.
3. Establish a final replication position.
4. Verify target standby eligibility.
5. Verify outstanding prepared transactions are covered.
6. Fence the previous owner.
7. Promote the standby.
8. Establish a new ownership epoch.
9. Enable replication for the new owner.
10. Rebuild the standby topology.
11. Resume writes.

#### Unplanned failover

Automatic promotion requires proof that the previous owner is fenced, the target has the required durable state, outstanding prepared votes are preserved, acknowledged durability guarantees hold, and the new assignment is authoritative.

**Approach — 2026-12-18.** Fence an unreachable owner through authoritative history and a safe successor cut, not by physically preventing every stale local write. The successor starts from the revoked `fence_token`, the last commit the authority chain confirmed. Anything the stale owner commits locally after that cut stays outside authoritative history. Prove each of the following before enabling unplanned promotion:

- The successor's history ends exactly at the cut and forks a new history there.
- Replication envelopes, acknowledgements, votes and resolutions from the stale lineage beyond the cut are rejected by history and epoch.
- Every counted prepare vote and resolution lies within the cut. The Phase 7 fixed-ownership gate already enforces this.
- No client received a confirmed result for work beyond the cut.
- Tests show that stale-owner activity after revocation cannot contaminate the successor's authoritative state.

Operator-triggered promotion is enabled experimentally on this basis (`TestPromotionLineage`, together with the Phase 6 authority tests and the Phase 7 fixed-ownership rules). Automatic failover adds failure detection and candidate selection on top of the same steps; it is experimental and off by default.

Zova's planned promotion mechanism moves path overrides into node-local state so a prepared hold on the main member need not block promotion. See [#402](https://github.com/ata-sesli/zova/issues/402), [#406](https://github.com/ata-sesli/zova/issues/406), and [#416](https://github.com/ata-sesli/zova/issues/416).

- [x] Implement promotion eligibility checks and planned switchover.
- [x] Enforce fencing during transfer.
- [x] Recover interrupted promotion.
- [x] Reconcile outstanding prepared transactions.
- [x] Rebootstrap followers against the new history.
- [x] Reject returning stale owners.
- [x] Promote from a revoked owner's cut on operator request.
- [x] Implement automatic failover, experimental and off by default (`TestAutomaticFailover`).
- [ ] Enable automatic failover for production only after the successor-cut proofs above and the phase 7 decision-store guarantees pass safety qualification across hosts.

**Completion criterion** — Ownership transfers safely with ordinary writes and outstanding distributed transactions.

### Phase 9 — Change tracking and subscriptions

Provide durable application-level change distribution using native change tracking. Keep the two distribution mechanisms independent.

| Property | Physical replication | Logical change tracking |
|---|---|---|
| Purpose | Database synchronization | Application integration |
| Source | Native replication history | Native tracked tables |
| Payload | Opaque envelopes | Logical net changes |
| Consumer | Zova standby | Application or service |
| Scope | Database set | Selected tracked data |
| Recovery | Native bootstrap | Consumer reinitialization |

Potential uses include cache invalidation, search index updates, materialized projections, analytics pipelines, application synchronization, and external service notifications.

- [x] Configure tracked tables and register durable consumers.
- [x] Read snapshot-consistent change pages.
- [x] Publish changes to JetStream.
- [x] Acknowledge native progress after durable publication.
- [x] Deduplicate uncertain publications.
- [x] Handle expired consumers and subscription reinitialization.
- [x] Expose retained and reclaimable storage.
- [x] Enforce tracking budgets.
- [ ] Qualify publication and subscriptions on multiple hosts and against stable Zova 2.0.

Each assignment lists its tracked tables in the owner's local configuration. The owner tracks them natively with one consumer, publishes a page only after its snapshot is confirmed on the authority chain, appends it conditionally after the previous batch of the table, and acknowledges natively only after the append. The last batch on a subject, not the native consumer, records publication progress, so a successor continues the sequence after switchover or promotion. Expiry, a new incarnation or a missing batch publishes a reset. Subscribers use durable JetStream consumers through `Runtime.Subscribe`, and a discarded batch is reported as a reset.

Zova tracks net changes. Avoid promising a complete audit trail of every intermediate mutation. See [#404](https://github.com/ata-sesli/zova/issues/404), [#408](https://github.com/ata-sesli/zova/issues/408), and [#413](https://github.com/ata-sesli/zova/issues/413).

**Completion criterion** — Applications can subscribe to durable logical changes independently of database replication.

### Phase 10 — Rich distributed storage

Expose Zova's broader capabilities through the existing replication infrastructure.

| Storage type | Planned operations |
|---|---|
| Objects | Upload, retrieval, streaming writes, content-addressed storage, range reads, manifest-aware access, and local replica reads |
| Vectors | Collection management, insertion, updates, exact similarity search, local replica search, federated search across compatible namespaces, and bounded result merging |
| Graphs | Graph creation, node and edge management, neighbor queries, bounded traversal, and local replica traversal |
| Relational data | Parameterized operations, schema-aware requests, transactional batches, controlled query execution, and cross-namespace mutations |

Each new store is a member with its own batching writer and request bookkeeping. Writes to different stores of one namespace commit concurrently.

**Phase 10 implementation status.** A write changes one member. Object writes go to their store's writer, opened on first use on its own handle after replication setup. It declares only its store in `BeginPreparable` and keeps its own request ledger and progress. Draining and closing reach every store writer, so the final cut of a drain covers store commits. Commit tokens are set-wide, so confirmation, durability waits and switchover need no store-specific path. Objects use whole puts, or 64 KiB content-addressed chunks plus an assembly that Zova verifies. `ObjectRequests` builds those writes within the request limits. `ObjectStream` uploads from a reader, and `object_chunk_delete` removes loose chunks. Vector stores hold float32 collections with exact search; `Runtime.SearchVectors` merges searches of up to 16 namespaces after checking that the collections match. Graph stores hold typed nodes and edges, read as one node, its neighbours or a bounded walk. Tables answer controlled queries: equality filters, half-open column ranges, primary-key order or one order column (ties by primary key, either direction, NULL first ascending) with keyset paging, pages bounded in rows and bytes. Cross-namespace writes use the transaction API; each namespace's batch changes main or one store (Phase 7, store transactions). Every read of a store or query runs on the owner or a standby and is bounded to fit a forwarded reply. The CLI exposes writes, reads, queries and federated search (`ctl write`, `read`, `search`). Open: multi-host qualification. Arbitrary SQL, cross-namespace graph traversal and distributed query planning stay out of scope.

Keep the replication layer independent of these storage types. Treat cross-namespace graph traversal and distributed query planning as separate future projects.

**Completion criterion** — JLite distributes Zova's principal storage types using the same physical replication infrastructure.

### Phase 11 — Online maintenance and rebalancing

Operate the cluster while applications remain active.

- [x] Coordinate online index construction and observe progress.
- [x] Resume interrupted index operations and cancel maintenance safely.
- [x] Coordinate database backups.
- [x] Move namespaces between nodes.
- [x] Add and remove replicas.
- [x] Drain nodes for maintenance.
- [x] Monitor storage capacity.
- [x] Coordinate schema-version transitions (tables and columns; not stores).

Initiate index maintenance on the owner and observe its propagation through physical replication. See [#417](https://github.com/ata-sesli/zova/issues/417) and [#419](https://github.com/ata-sesli/zova/issues/419).

**Phase 11 implementation status (maintenance).** `BuildIndex` runs Zova's online index build on the owner, on a separate handle so the build's pauses never hold the writer, for indexes declared by name, table and columns rather than SQL. Batches are ordinary commits on main and replicate physically; the build's durable state replicates with them, so a successor resumes a build its predecessor left. Builds count as writes for draining and stop between batches on a drain, a close, a revocation or a canceled context. `CancelIndexBuild` removes unfinished builds. `Indexes` reports indexes and build states on the owner or a standby. `Backup` copies the set at one snapshot through Zova's backup on a separate read-only handle; it copies each store into its own file (Zova's `StoreFiles`), so store request ledgers survive even when every store is named `default`. `NodeStatus` reports the set's size and the free space of its file system. `DrainNamespace` drains one namespace on its owner, waiting for its writes, builds and queued batches, and satisfies `Switchover` and `FenceOwner`, so a namespace moves (add standby, nominate, drain the namespace, switch over) while the runtime's other namespaces keep serving. Replicas are added and removed with `AddStandby` and `RemoveStandby` (Phase 6); `Drain` drains a whole node. `ChangeSchema` moves a namespace to a later schema version on its owner: new tables and appended nullable columns only, committed with the version in jlite_state in one transaction on main, so the change replicates physically and survives switchover; the configuration's tables are version 0. Owner, standbys, change subscriptions and transaction participants read the namespace's current schema, and a participant votes no on rows its schema does not fit. A retired or revoked owner that a later owner adds as a standby sets its copy aside under `retired/`, forgets the ended lineage's owner state in controller Zova and bootstraps from the current history, so a namespace can move away and back; the fence is forgotten last, so an interrupted rejoin repeats, and a node holding an undecided prepared transaction stays offline until the decision is recorded. `ChangeSchema` also drops, renames and retypes tables and columns: `from` names a renamed table or column, renames and appended nullable columns change a table in place, and any other change copies its rows into a table of the new shape and recreates its indexes on kept columns; retyped values must survive a `CAST` round trip, and rows that do not fit fail the change with `ErrSchemaConflict`. Tracked tables that are dropped, renamed or reshaped are untracked first (Zova tracking calls commit on their own) and tracked again by the publisher with a reset; tracking and subscriptions name tables of the current schema. Table reads take the schema from their own snapshot. A backup restores as a new namespace: `restore` in the owner's configuration names the backup, which the owner copies in through Zova's restore when it creates the namespace, switching the copy to CWAL and giving it the namespace's name, the owner and a new database identity; replication then starts as for any new namespace. A marker makes an interrupted restore start over. Restoring over an existing namespace (a rewind) is not supported. `AddStores` binds stores to a namespace on its owner, also while it replicates (Zova 80de7fc): it binds the stores, then commits their request ledgers with the next schema version in one transaction on main; the stores join the history at the next cut and standbys add them without a new bootstrap; a bind waits for the owner's bootstrap exports. Reopen and restore take the namespace's own stores; the configuration names the stores it was created with. `RemoveStores` removes stores, also while the namespace replicates (Zova 88b643f): the store's writer drains and closes, the owner unbinds the store, then commits the next schema version without it; the next cut ends the store's stream and standbys delete their copies. The stored schema records the stores the namespace was created with, which its configuration keeps declaring.

**Completion criterion** — Common maintenance and placement changes can complete without taking the entire cluster offline.

### Phase 12 — Observability and qualification

Establish operational correctness and measurable performance. Add diagnostics and failure tests throughout the preceding milestones.

#### Metrics

| Area | Measurements |
|---|---|
| Writes | Throughput, latency, conflicts, retries |
| Replication | Producer lag, publication lag, received lag, applied lag |
| Storage | Database size, retained history, transport backlog |
| Bootstrap | Transfer size, duration, verification failures |
| Transactions | Prepare latency, decision latency, unresolved participants |
| Change tracking | Consumer lag, retained bytes, expired consumers |
| Ownership | Epochs, transitions, promotion duration |
| Recovery | Restart time, catch-up time, rebootstrap frequency |

**Phase 12 implementation status (metrics).** Every row above is measured. `Runtime.Metrics` returns process-lifetime counters and duration summaries (count, sum, max) kept in a per-runtime registry, plus per-namespace gauges derived from `NodeStatus`: replication lags in commits against the owner's published position (`NodeStatus.HistoryHead` adds the history head for publication lag), storage from the set size, retained history and the owner's sampled JetStream backlog (`NodeStatus.TransportBytes`), change-tracking lag from the tracking progress, and unresolved participants from the controller's transaction holds. Write conflicts count Zova conflict refusals per batch, with internal retries separate; client retries count as ledger replays. Promotion duration is the successor's takeover; catch-up is a standby's start to its first empty apply pass. `ctl metrics` prints the snapshot and `serve --metrics-addr` exposes it in the Prometheus text format without a new dependency. The failure matrix below is partly covered.

#### Failure-testing matrix

- [ ] Owner crash during commit.
- [ ] Owner crash after successful commit.
- [ ] Producer crash.
- [ ] Publisher crash after broker persistence.
- [ ] Duplicate envelope delivery.
- [x] Out-of-order envelope delivery.
- [ ] Interrupted bootstrap.
- [x] Disk exhaustion.
- [ ] Retention exhaustion.
- [ ] Network partition.
- [ ] Broker restart.
- [x] Broker data loss.
- [ ] Standby crash between receive and apply.
- [ ] Coordinator crash before decision.
- [ ] Coordinator crash after decision.
- [ ] Participant crash after prepare.
- [ ] Promotion with outstanding prepares.
- [ ] Stale owner returning after promotion.
- [ ] Interrupted ownership transfer.
- [x] Expired change-tracking consumer.

#### Benchmark matrix

1. Standalone Zova.
2. JLite local namespace.
3. Replication-enabled owner.
4. Owner with one standby.
5. Owner with multiple standbys.
6. Synchronous received durability.
7. Synchronous applied durability.
8. Cross-namespace transactions.
9. Object-heavy replication.
10. Vector-heavy replication.
11. Graph-heavy replication.
12. Failure recovery under sustained writes.
13. Online maintenance under sustained writes.
14. Read latency under sustained writes.
15. Concurrent writers on the same member versus disjoint members.

**Phase 12 qualification status (December 20, 2026).** Single-host tests cover four more matrix rows. An envelope out of turn is never applied: the owner finds it where its next frame belongs, deletes the envelope stream and rebuilds it from a fresh export, which the standby installs (`TestFailureOutOfOrderEnvelope`). A broker that loses its data is rebuilt from a fresh export on a static placement (`TestFailureBrokerDataLoss`). A managed cluster also loses its control stream, so it refuses writes until the operator restores the stream (`TestFailureManagedBrokerDataLoss`). On a full disk, the writer refuses the failing write and fails stop. A reopened owner keeps every acknowledged write and, once space is freed, resumes; its refresh export needs room for a full copy (`TestFailureDiskExhaustion`, opt-in). A tracking consumer that expires while the owner restarts resets subscribers exactly once (`TestFailureExpiredTrackingConsumerAcrossRestart`). `TestBenchmarkMatrix` measured all 15 benchmark rows; [benchmarks/native.md](benchmarks/native.md) records the results. Replication streams, the decision stream and placement records on the control stream republish the headers of each stored message under `_JLITE_NOTIFY.`; owners, standbys, coordinators, participants and placement reconciliation subscribe instead of polling, with a one-second fallback for dropped core messages. The change publisher wakes on commits to owners with tracked tables, and schema changes and index builds wake when a transaction hold is released. The writer's default `BatchWait` is zero, and standby reads use a read-only pool. Zova's minimum cut interval (default 50 ms, settable from 1 ms with `min_cut_interval_ms` or `--min-cut-interval`) adds at most the rest of the interval to a synchronous write that commits soon after the previous cut; an idle producer cuts at once. Transactions over the same namespaces still run one at a time. On a full disk, Zova's producer reports the failed cut as `ZOVA_CANT_OPEN`. A network partition between nodes passed on one host, with each node and broker in its own container and network (`scripts/qualify-cluster.sh`, together with crash, delay and loss, and a hung disk). JetStream can leave a stream request unanswered while a new stream elects its leader, so stream lookups, creations, state reads and message reads made while opening or replicating a namespace are sent again after five seconds (`TestUnansweredStreamRequest`). After a partition, the successor still waits for the brokers to elect a leader for each of its three new streams in turn, up to about nine seconds each. No further hosts are available, so traffic between real machines is out of scope.

Use Zova's [Gate S qualification](https://github.com/ata-sesli/zova/issues/370) to inform engine requirements. Qualify JLite separately for network and distributed failures.

### Phase 13 — Spanning writes, namespace lifecycle, read routing and presets

**Status: tasks 1 to 8 are implemented, and the final check passed.** The user
chose these four items and their order on 2026-12-22, and approved the
design of writes across members with its two decisions. On 2026-12-23 the user
asked for tasks 6 and 7, which follow the recommendations listed after the
tasks, and approved the presets of task 8 as proposed.

A *member* is main (keyed records and tables) or one bound store (object,
vector or graph). A *spanning write* changes several members of one namespace.

#### Writes across members

**Problem.** A request changes one member. An application that stores a
document's row in main, its content in an object store and its embedding in a
vector store needs three requests. A crash or a refusal between them leaves a
row without its object, or a vector for a document that doesn't exist.

**Guarantee.** One `WriteRequest` may change any members of its namespace:

- All its mutations commit together or none does, also across a crash.
- A rejected mutation, such as `ErrRowExists`, leaves no change in any member.
- Retrying the same request returns its first result and writes nothing.
- Its `CommitToken` covers every member. A standby shows the write in all of
  them or in none, because one replication envelope carries the whole commit.

Unchanged: two reads are still two moments, even in one namespace, and requests
queued for different members have no order between them. `MaxRequestBytes`
(128 KiB by default) still bounds a request. For a large object, upload its
chunks first; the last request then creates the object together with its row
and vector.

**Approach.** Zova already commits a transaction over several members of a CWAL
set atomically. `BeginPreparable` takes the members it will write and reserves
only those. JLite adds a third path beside the two it has:

| Request | Path |
|---|---|
| One member | Today's batching writer of that member, unchanged |
| Several members of one namespace | New spanning writer, one native transaction |
| Several namespaces | Two-phase commit, as today |

The request format stays the same. `WriteRequest.Validate` stops refusing mixed
members, and the member set is derived from the mutations in one fixed order:
main, then stores by role and name.

**Request identity.** Each member has its own ledger of request IDs, its own
sequence and its own request epoch. A spanning request is recorded once, in its
*home member*: main if it writes main, otherwise its first store in the fixed
order.

- `RequestEpoch` in the request and `Sequence` in the result are the home
  member's. For a write that includes main, clients use `NodeStatus.RequestEpoch`
  as they do now.
- Every other member it writes advances its sequence by one without a ledger
  row, as a transaction's prepare does today (`txMutate`). Whoever compares
  sequences to detect changes, such as the snapshot read design, sees it.
- An identical retry has the same members, so it finds the same home. Reusing a
  request ID for different members with a different home isn't detected, as is
  already the case for one ID used on two members.

**The spanning writer.** One per namespace, opened on first use like a store
writer, with its own Zova handle and a view of each store it needs. It reuses
the queue, batching, savepoint, ledger and retry code of `Writer`.

1. Take the next request and any queued behind it with the *same* member set, up
   to the batch limits. A different set starts the next batch.
2. Lock the writers of those members in the fixed order. Their own commits are
   excluded, so nothing in the process competes for Zova's reservations. Writers
   of other members keep committing.
3. Check that each member still exists and hasn't failed.
4. Begin with `Writes` naming those members, apply each request in a savepoint,
   update the ledger and sequences, and commit.
5. Release admission in every member, wake waiters, then answer.

Main's schema can change only under main's lock, so a batch that includes main
uses the schema it finds there. The writer drops cached statements and store
views when the schema version moved since its last batch.

The new lock order is main, stores in the fixed order, then admission locks in
the same order. `storeMu` stays between main and the stores. A batch without
main never asks for main's lock while it holds a store's.

**Admission.** An admitted spanning request counts as pending, in operations and
bytes, in every member it writes and in the spanning writer. The counts change
together or not at all. What follows from this:

- A prepared transaction can't take a member that a queued spanning write
  needs, and a spanning write to a held member is refused with `ErrTxHeld`.
- `Drain`, `DrainNamespace`, `WaitIdle` and the pending limits work per member
  as they do now. `NodeStatus` must count each request once.
- `Stalled`, `Close` and `Status` must include the spanning writer. `Close`
  finishes its queue before it closes the store writers.
- `RemoveStores` doesn't wait for queued spanning writes, because it holds
  main's lock and they may need it. Step 3 refuses those that name the removed
  store, with nothing committed.

**Failure.** `Busy`, `Conflict` and replication backpressure commit nothing and
leave every writer healthy, as today. Any other failure stops the spanning
writer and the writers of the members it was writing, since the state of their
last commit is unknown.

**A new crash risk.** A commit over several files has a case that a commit to
one file doesn't. If the process dies inside it, Zova removes the partial commit
on the next open, but in rare cases it can't prove that this is safe and refuses
the set for good (`CommitSetNeedsRepair`, `CommitSetBroken`). Zova documents one
such case for a crash of every process using the set, which is the normal crash
of a JLite node: the lowest page written to a member had no earlier version in
its log and hadn't changed. Nothing repairs such a set.

- With a nominated standby that holds the last confirmed commit: it can take
  over, and the old owner rejoins with a new copy. Automatic failover does so
  although the restarted node answers on the broker (task 2).
- Otherwise: restore a backup. Writes made after it are lost.
- Single-member writes are not exposed, so only namespaces that use spanning
  writes take the risk.

The README must say this. The kill test below measures how often it happens in
practice; if it is not rare, the spanning writer stays off until Zova changes.

**Transactions with spanning writes (second stage).** A `TransactionWrite` may
then change several members of its namespace. The hold and the carried transfer
name a list of members instead of one:

- `txHold.Store` and `PreparedTransfer.Store` become `Members`. Two holds of a
  namespace never share a member. The limit of eight counts transactions, as
  Zova's does.
- The participant prepares and resolves on the spanning writer under the locks
  of all its members, with `Writes` naming them and no `Reads`. All or none are
  held, and a held or missing member is a no vote.
- `resolveRevoked` and `resolveTransfer` count one step of main's sequence for
  each commit whose members include main, not only for those without a store.
- A transaction that writes main and a store closes both to ordinary writes
  until it completes. The README advice to keep transactional data in its own
  store stays.

**Costs.** A spanning batch blocks ordinary commits of all its members while it
commits, and it syncs several files. Its latency is unmeasured; task 2 measures
it. Applications should span members only where they need atomicity.

**Alternatives considered.**

| Alternative | Why not |
|---|---|
| Record the request in every member it writes | One `RequestEpoch` can't match several members' epochs |
| Always record it in main | Writes that touch only stores would queue behind main |
| Run it on main's handle | Same: main stops for writes that don't touch it |
| Two-phase commit between members | Zova already commits them atomically, without a decision record |
| Undeclared members, retried on conflict | A busy member could starve it, and the plan forbids it for spanning requests |

**Decisions (approved 2026-12-22).**

1. The home member's identity: `Sequence` and `RequestEpoch` mean main's
   whenever main is written.
2. The crash risk is acceptable, limited to namespaces that use spanning
   writes, provided that the kill test supports it.

#### Implementation tasks

Constraints for every task: test first; build and test on Fedora in Podman only;
no compatibility with older data or streams; subscribe rather than poll. Each
task ends with vet, the full race suite, and its README and `CHECKLIST.md` items.

```bash
./run.sh 'cd /src && sh scripts/go.sh vet ./... && sh scripts/go.sh test -race -count=1 -timeout 30m ./...'
```

Task 1 comes first; 2 and 3 need it. Tasks 4 to 8 don't need 1 to 3. Task 5
needs the shared change flow of 4, 6 needs the catalogue of 5, and 8 needs the
setting of 7. Cross-namespace snapshot reads (Phase 7) fit after task 3, after
their decisions of 2026-12-23.

**Task 1. Spanning writes in the engine.** Outcome: a local namespace accepts
them.

- Files: `request.go`, `stores.go` (member set and home of a request);
  `internal/engine/writer.go`, `writer_stores.go`, `writer_schema.go`; new
  `internal/engine/writer_span.go`.
- First test, before any production code: on one handle with several store views,
  a savepoint rolled back inside a `BeginPreparable` transaction undoes its
  changes in main and in every store. Zova's documents don't state this for
  several members, and the design depends on it. If it fails, stop and revise.
- Tests in `internal/engine/writer_test.go` and `stores_test.go`: atomic commit
  over main, object, vector and graph; rejection in the last member leaves
  nothing; retry, changed payload and expired epoch; single-member writers
  committing at the same time; a held member; full admission in one member
  leaves the others' counts unchanged; drain, close and `WaitIdle` with queued
  spanning writes; `RemoveStores` and `ChangeSchema` racing them.
- `TestVectorStore` expects the mixed-member refusal today and changes.

*Done.* `writer_span.go` holds the spanning writer and `writer_span_test.go` its
tests. Zova undoes a savepoint in every member (`TestSavepointSpansMembers`).

**Task 2. Spanning writes in a cluster.** Outcome: they replicate, survive
failover, and their cost and crash behaviour are known.

- Files: `cluster/failover.go`, `cluster/forward.go`, `cluster/failure_test.go`,
  `cluster/stores_test.go`,
  `cluster/failover_test.go`, `cluster/benchmark_matrix_test.go`,
  `scripts/qualify-cluster.sh`, `benchmarks/native.md`, `README.md`.
- Tests: a standby never shows a part of a write while it applies; a token read
  finds every member; forwarding from another node; switchover and failover; a
  stalled spanning commit counts as stalled.
- Kill test, with the child process pattern of `startFailureProcess`: kill the
  owner at random points of spanning commits, reopen, and require each write to
  be whole or absent and each acknowledged one present. Record how many of at
  least 500 kills leave a set that Zova refuses.
- An owner whose set Zova refuses to open reports it in its answer to the
  failover ping, and a candidate replaces it as it does a stalled owner
  (`cluster/failover.go`, `forward.go`).
- `crash` drill: the client also sends spanning writes.
- Benchmark: a spanning row beside row 15, against the same data in separate
  requests.

*Done.* `TestFailureSpanningCommitKill` killed the owner 1,000 times on
2026-12-22, 500 times each for a local and a replicating namespace, with four
callers writing. All 50,016 acknowledged writes were there and whole, 109
unacknowledged ones were there whole, and Zova refused no set. If kills are
independent, that puts the rate below 0.3% per kill with 95% confidence, for
this workload. A kill ends the process only; power loss is not tested. Decision
2 therefore stands. The runtime remembers since when Zova has refused a set
(`CommitSetNeedsRepair` only) and reports it as a stall; other open failures may
pass and don't cause a failover. The tests produce the refusal with a damaged
header, because no kill produced one. Benchmark row 16 is in
`benchmarks/native.md`.

**Task 3. Spanning writes in transactions.** Outcome: the second stage above.

- Files: `ownership.go`, `transaction_api.go`; `internal/engine/writer_tx.go`,
  `writer_span.go`; `cluster/transaction_work.go`, `transaction_participant.go`,
  `transaction_api.go`, `promoted_transaction.go`, `fencing.go`, `reconcile.go`,
  `runtime.go`, `rejoin.go`, `switchover.go`, `placement.go`.
- Tests: extend `TestStoreTransaction`, `TestConcurrentMemberTransactions`,
  `TestMayHold`, `TestSuccessorPrepared` and `TestFailoverPreparedStore` with
  main plus a store, for commit and abort; two transactions that share one of
  several members, where the second aborts.
- Also run the `transaction` drill.

*Done.* `engine.TxWriter` locks, holds, prepares and resolves the members of one
transaction, on the spanning writer when there are several. `txHold` and
`PreparedTransfer` list `Members`, where the zero `StoreSpec` is main.
`rejoin.go`, `switchover.go` and `placement.go` needed no change: they act on
transactions, not on members. The new cluster tests are
`TestSpanningTransaction`, `TestSuccessorPrepared/span` and
`TestFailoverPreparedSpan`, and the drill's transaction writes main and every
store.

**Task 4. Change a policy at runtime.** Outcome: `Runtime.ChangePolicy(ctx, name,
policy, expected)` and `ctl change-policy FILE REV` on the owner of a managed
namespace. Static clusters return `ErrStaticPlacement`, as for other placement
changes.

- Files: `cluster/placement.go`, `cluster/forward.go`, `cmd/jlite/ctl.go`,
  `cmd/jlite/commands.go`.
- `changeStandby`'s sequence (check, drain, compare-and-set, apply) becomes a
  shared function that takes the edit, so both follow the same rules. Writes
  already admitted finish under the old policy.
- `checkPlacement` stops requiring the seed's policy and validates the record's
  own policy against its replicas. `forward` takes its timeout from the
  placement, not the seed.
- Tests: raise and lower durability under concurrent writes; refuse a policy the
  replicas can't meet and a stale revision; the policy survives a restart, a
  switchover and a failover.

*Done.* `changePlacement` is the shared function. As with a standby change, an
admitted write finishes its commit, but not its wait for standbys: it returns
`ErrNodeClosed` with its sequence, and its retry follows the new policy. Setting
the current policy again writes no new revision. `forward` needed the placement
that `reconcile.go` had read, so `notHosted` now carries it. The tests are in
`cluster/policy_test.go`.

**Task 5. Create a namespace at runtime.** Outcome:
`Runtime.CreateNamespace(ctx, assignment)` and `ctl create-namespace FILE`, run
on the intended owner.

- Files: `cluster/placement.go`, `reconcile.go`, `runtime.go`, `cluster.go`,
  `controller.go`, `forward.go`, `failover.go`, `authority.go`, `changes.go`,
  `subscription.go`, `maintenance.go`, `transaction_api.go`, `cmd/jlite/`.
- The seed file stays unchanged and keeps nodes, limits and the first
  namespaces. A new namespace is a first placement record, stored only if the
  subject is empty. No second record type is needed: other nodes wake on the
  assignment notifications they already subscribe to.
- Each node keeps a catalogue: the seed's namespaces plus the subjects under
  `jlite.v3.control.assignment.*`, listed at start and on each reconcile. Lookups
  through `r.cfg.Assignment` and loops over `r.cfg.Namespaces` in managed mode
  use it. An unknown name is looked up once at the broker before it is refused.
- For a namespace outside the seed, `checkPlacement` has no seed to compare
  with. It compares the schema with the record this node last accepted, and
  `validEpoch` already ties a record without a grant to its owner's registration.
- `Tracking` stays in the record of such a namespace, so a successor publishes
  changes too. `Restore` is a path on the owner, so it goes in the owner's
  controller before the record is stored, and an interrupted create resumes.
- The broker must already permit the namespace's subjects. JLite can't grant
  that, and a missing permission fails the call.
- Tests: create with replicas and use it from every node; two owners race for one
  name; crash after the record and before the files; restart of every node; a
  node offline during the create; failover, a transaction and a subscription on
  a created namespace.

*Done.* The catalogue and `CreateNamespace` are in `cluster/create.go`, the tests
in `cluster/create_test.go`. `Runtime.assignment` replaces `r.cfg.Assignment`, and
`Runtime.names` the loops over `r.cfg.Namespaces`; `cluster.go` and `forward.go`
needed no change. After a restart the catalogue starts from the records the
controller accepted, so a schema change between two records is still refused.
Repeating a create resumes it: the same assignment returns the existing
placement, anything else is `ErrPlacementConflict`. A replica needn't have
registered, as in the seed. A missing permission on the record's subject leaves
nothing behind. A missing one on the data subjects is found only when the owner
opens the namespace, so the record stays and the namespace is blocked until the
broker permits them. The owner's reconcile pass waits up to a minute for each
such attempt, as it does for a seed namespace.

**Task 6. Delete a namespace at runtime.** Outcome:
`Runtime.DeleteNamespace(ctx, name, expected)` and `ctl delete-namespace REV` on
the owner, for seed and created namespaces alike.

- Files: as task 5, plus `placement.go`, `cluster/fencing.go`,
  `cluster/rejoin.go`, `cluster/promoted_transaction.go`.
- Drain the namespace, refuse while a transaction holds it, then store a
  placement record marked deleted. That record is the point of no return; every
  later step repeats after a crash. Each host closes its copy and moves it to
  `retired/`, and the owner deletes the history's streams with `dropHistory`.
- The deleted record stays, because the control stream denies deletes. It
  overrides the seed, and the name can't be used again: an old node or stream
  could otherwise be mistaken for the new namespace.
- Requests then fail with a new `ErrNamespaceDeleted`. A transaction that names
  the namespace and isn't decided aborts, as for a revoked owner. Change batches
  already published expire normally.
- Tests: delete under writes; with a prepared transaction; with a standby that is
  offline and returns later; crash after each step; recreate is refused; other
  namespaces keep serving.

*Done.* `DeleteNamespace` and `applyDeleted` are in `cluster/delete.go`, the tests
in `cluster/delete_test.go`. The delete goes through `changePlacement`, which
closes the writer before it stores the record, so it needs no separate drain; a
namespace that is already drained can be deleted too. The `placements` row of the
local controller is written last and marks the local cleanup as finished; until
then every reconcile pass repeats it. A cleanup step that fails is
`ErrNodeBlocked`, so it can't keep the node from starting. If a successor deletes
a namespace before it recorded its share of an inherited transaction, it records
that part as resolved without a commit token: no copy is left to read
(`recordInheritedDeleted`). A fenced or revoked namespace has no owner and can't
be deleted until a standby is promoted.

**Task 7. Choose a replica for reads.** Outcome: a node without a copy can send
reads to a standby. Nodes with a copy keep reading it, and the `owner` read
policy keeps going to the owner.

- Files: `config.go`, `cluster/forward.go`, `cluster/reconcile.go`,
  `cluster/runtime.go`, `cluster/node.go`, `metrics.go`.
- New policy field `read_from`: `owner` (default, today's behaviour) or `any`.
- Replies to forwarded reads carry the server's applied position. The sending
  node remembers the last position per namespace and node, and a standby's lag is
  its distance from the highest position seen, in commits. Nothing polls. An
  entry older than five seconds counts as unknown and is tried next, which
  refreshes it.
- A read without a token goes to the standby with the least lag, ties to the one
  with fewest requests in flight from this node. A read with a token goes to a
  standby known to have it, otherwise to the owner. A read with `MinSequence`
  goes to the owner. If the standby doesn't answer, lags or no longer hosts the
  namespace, the owner is asked once within the same deadline.
- What `any` gives up: two reads without a token can reach different standbys, so
  the second can be older than the first. A client that needs order passes a
  token. The README must say so.
- Tests: reads spread over two standbys; a lagging standby is avoided; a token
  read never returns older data; a stopped standby costs one fallback; `owner`
  still reaches only the owner; a placement change during reads. Metrics count
  reads by target.

*Done.* The choice and the fallback are in `cluster/readroute.go`, the tests in
`cluster/readroute_test.go`. `forward.go`, `runtime.go` and the metrics changed;
`reconcile.go` and `node.go` needed no change. Details the plan left open:

- An owner's reply also carries the applied position of each of its standbys.
  Otherwise a client that passes a token on every read would never learn that a
  standby has it, and `read: at_least` could not use standbys at all.
- A standby's lag is taken when it answers. Comparing positions from different
  moments would send every read under writes to the standby asked last.
- The last tie goes to the standby unused for longest. A standby with an unknown
  lag gets one request at a time until it answers.
- A standby has half of the remaining time to answer and doesn't wait for a
  token's commit. Any error from it sends the read to the owner. If the owner
  then succeeds, or the standby didn't answer at all, it is avoided for five
  seconds.
- `read_from: any` with `read: owner` is refused as a contradiction.
- There is no limit on the lag: a single standby is used however far behind it is.

**Task 8. Presets.** Outcome: `"preset": "read-heavy"` in a namespace's policy
stands for explicit settings.

- Files: `config.go`, `config_file.go`, `cluster/placement.go`, `cmd/jlite/`.
- A preset is a name for policy fields and nothing more. `Normalized` expands it
  before validation, before the seed is hashed and before a record is stored, so
  records and `ctl placement` show only explicit fields. A preset combined with a
  field it sets to a different value is refused. `ChangePolicy` accepts one.
- Contents:

| Preset | `write` | `required_standbys` | `read` | `read_from` | Meaning |
|---|---|---|---|---|---|
| none | `local` | 0 | `local` | `owner` | Today's defaults |
| `read-heavy` | `local` | 0 | `local` | `any` | Reads spread over standbys and may be old |
| `balanced` | `replicated` | 1 | `local` | `owner` | An acknowledged write is on a second node |

- Tests: expansion, conflicts, too few replicas, and equal seed hashes for a
  preset and its explicit form.

*Done.* Only `config.go` changed: the cluster file, the placement record,
`ChangePolicy`, `CreateNamespace` and `ctl` all go through `Normalized` and
`ValidatePolicy`. `Normalized` can't return an error, so it leaves a policy with
an unknown or contradicted preset as it is, and `ValidatePolicy` refuses any
policy that still names one. An explicit `required_standbys` of 0 can't be told
from an omitted one, so `balanced` raises it to 1.

**Final check.** The full race suite, then `crash`, `partition` and `transaction`
of `scripts/qualify-cluster.sh`, on one Fedora host. That doesn't establish
multi-host behaviour.

*Done* on 2026-12-23 at `c857925`: the race suite and all three drills passed.
The drills don't cover changing a policy, creating or deleting a namespace, or
reads from standbys; only the race suite does.

**Decisions for tasks 6 to 8.** Tasks 6 and 7 follow the recommendations in 1 to 3.
The user approved the presets as proposed on 2026-12-23.

1. Task 6: does a deleted namespace's data move to `retired/`, for the operator
   to remove, or is it erased at once? This plan recommends `retired/`.
2. Task 6: may a deleted name never be used again? This plan recommends yes.
3. Task 7: is `owner` the right default, with `any` opt-in? This plan recommends
   yes, because `any` can return older data on a later read.
4. Task 8: are the two presets and their contents right? Yes.

**Not included.** Adding or removing nodes at runtime (the node list stays in the
seed), several owners writing one namespace, automatic placement and
rebalancing, and a framework for strategies.

**Completion criterion** — A namespace can be created, given another policy and
deleted without restarting a node; one request changes any of its members
atomically, on its own or in a transaction; and standbys can serve reads for
nodes without a copy.

### Phase 14 — Embedded NATS

**Goal** — A JLite node is one process that contains Zova and a NATS server.
Deploying a cluster needs no NATS server or container of its own. Replication,
request forwarding, transactions, authority and placement keep their protocols.

**What embedding requires.** Read from nats-server 2.15.0 and tried on Fedora:

- The server is a Go package, already pinned in `go.mod` for tests. It takes its
  options in memory and doesn't exit the process when it fails to start.
- It doesn't open its routes when it has no client listener (`DontListen`), so
  that option can't be used in a cluster. The server listens on a random
  loopback port instead.
- A stream with three replicas can be created only after the server has heard of
  three servers. One of them may be down later.
- Servers pass on each other's IP addresses. A certificate that names a host
  doesn't match those, so each server must advertise its configured address.
- The server announces neither a quorum nor a leader to a client. A starting
  node therefore asks again until it is answered.
- Its shutdown waits for lookups of the peers' names, which it can't cancel. They
  last up to a minute when no name server answers. JLite waits until the server
  has closed its streams and its listener, then two more seconds at most.

**Design.**

- `cluster.OpenEmbedded` starts the server after the controller took the
  directory's lock, and stops it after the namespaces and connections closed and
  before the lock is released. So one process at a time uses the streams in
  `DIR/nats`. `OpenRuntime` keeps the external mode, unchanged.
- The node is the server's only client, with a name and a password made up at
  each start. Peers need the shared cluster password and, outside loopback, a
  certificate from the cluster's authority, checked in both directions.
- `addresses` in the cluster file names the peers. It is not part of the
  cluster's identity, so an address can change.
- A frozen process leaves its NATS connections open, so requests to a stream it
  led get no answer until another server leads. Requests that are safe to repeat,
  transaction records among them, are sent again every five seconds.
- With three or more nodes every stream has three replicas, otherwise one. The
  first node to reach the cluster creates the control stream. The rule that a lost
  control stream is never created again still holds.
- Messages are flushed to disk before they are confirmed.
- `jlite serve` embeds the server unless `JLITE_NATS_URL` is set or the
  configuration is a static single node.

**Consequences.**

- A node and its server fail together. Losing two of three nodes stops the
  cluster; before, nodes and brokers could fail separately.
- Replication and streams share the node's disk, CPU and memory.
- Every node can read and write every stream. Separate rights per node need
  external servers.
- The failure drills run three containers and no longer cover external servers.

**Not included.** Adding or removing nodes at runtime, reloading certificates
without a restart, and node identities checked by the embedded server.

**Completion criterion** — Three JLite containers and nothing else form a cluster
that passes every failure drill and keeps its data across a restart of all.

## 7. Go project structure

The public data types sit at the root, and the implementation sits in packages that depend on it. Dependencies run one way: `jlite` ← `internal/engine` ← `internal/transfer` ← `cluster` ← `cmd/jlite`.

```text
jlite/
├── cmd/jlite/          CLI: serve, ctl and the control socket
├── cluster/            Runtime, Node, Subscription; replication, placement,
│                       authority, switchover, failover, transactions, forwarding
├── internal/
│   ├── engine/         Writer, schema and SQL, bound stores, change tracking
│   ├── transfer/       framed bootstrap and envelope transfer over JetStream,
│   │                   stream and subject names, broker connections
│   └── testkit/        configurations and broker helpers shared by tests
├── benchmarks/
├── scripts/
├── *.go                package jlite: Config, requests, results, errors,
│                       limits and validation; no Zova or NATS import
└── go.mod
```

Keep the public package small and application-oriented. Root tests are the external package `jlite_test`.

## 8. Existing JLite code disposition

| Decision | Components |
|---|---|
| Keep | Configuration validation, node identity, request validation and fingerprinting, idempotency, transaction batching, admission control, NATS connections, authentication |
| Extend | Namespace assignments and ownership management |
| Adapted for local operation | CLI, Podman demo, controller recovery, local failure tests |
| Removed before native integration | Logical change codec, SQL outbox, publisher, manual replica application, replay ledger, custom snapshots, snapshot-based pruning, and their dedicated benchmark runners |
| Retain for native integration | Protocol v3 framing, controller publication checkpoints, scoped JetStream permissions, and verified directory staging |
| Pending qualification | Native replication and standby readiness, request retention, and distributed benchmarks |

## 9. Release milestones

| Release | Scope | Deliverable |
|---|---|---|
| v0.1 | Phases 0–1 | Standalone Zova 2.0 node |
| v0.2 | Phases 2–3 | Distributed physical replication |
| v0.3 | Phase 4 | Bootstrap and automatic recovery |
| v0.4 | Phase 5 | Consistency and durability policies |
| v0.5 | Phase 6 | Managed cluster placement and fencing |
| v0.6 | Phase 7 | Distributed transactions |
| v0.7 | Phase 8 | Safe ownership transfer |
| v0.8 | Phase 9 | Durable change subscriptions |
| v0.9 | Phases 10–11 | Rich storage and online operations |
| v0.10 | Phase 13 | Spanning writes, namespace lifecycle, read routing and presets |
| v0.11 | Phase 14 | Self-contained nodes with an embedded NATS server |
| v1.0 | Phase 12 | Qualified distributed storage system |

Testing, observability, and crash recovery accompany every milestone.

## 10. Non-goals for the initial implementation

These exclusions bound the first strategy and release plan. They do not restrict future namespace strategies or require extension points for them today.

- Additional distribution strategies and a generic plugin framework.
- Active-active writes to the same namespace on independent nodes.
- Automatic conflict resolution between divergent databases.
- A custom consensus algorithm or database replication engine.
- Custom WAL parsing.
- A generic database backend abstraction.
- Globally serializable distributed SQL.
- Arbitrary distributed joins.
- Transparent global graph traversal.
- Automatic database sharding.
- Unrestricted remote SQL execution.
- Zero-downtime compatibility with the original JLite replication protocol.

## 11. Approved implementation decisions

| Decision | Approved approach |
|---|---|
| First distribution strategy | Owner–standby, with placement, replication, consistency, and recovery selected per namespace |
| Controller persistence | Dedicated Zova database for operational state and recoverable work |
| Replication unit for owner–standby | One Zova database set per namespace |
| Initial replication mechanism | Native physical replication |
| Initial owner count | One per namespace |
| Transport | NATS and JetStream, by default from a server embedded in each node; external servers are an advanced option |
| Initial write durability | Local commit |
| Initial read consistency | Local, with optional commit token |
| Retention policy | Backpressure |
| Initial placement | Static assignments |
| Initial concurrency | One batching writer per written member, multi-writer CWAL across members, and read-only handles for reads |
| Distributed commit | Two-phase commit using native prepared transactions |
| Transaction decision storage | Dedicated replicated JetStream records with verified single-decision semantics and safe retention |
| Failover | Planned transfer first. Unplanned promotion uses authoritative history fencing from the revoked cut. An operator triggers it, or a nominated candidate does after the owner has been absent from the broker for `FailoverAfter`. The successor grant lives in the placement record. A former owner never serves its ended lineage; it rejoins only as a new standby with a fresh bootstrap. Automatic failover is experimental and off by default. Fixed-ownership transactions do not wait for failover. |
| Change subscriptions | Native Zova change tracking |
| Legacy compatibility | Clean protocol break |

## 12. First engineering checkpoint

Target **v0.4** as the first major checkpoint. Deliver one working owner–standby strategy with static assignments, persistent controller Zova, independent namespace databases, native replication, durable transport, automatic synchronization, bounded retention, read-your-writes consistency, configurable write durability, and crash recovery. Verify that two namespaces can use different compatible policies without changing shared controller code.

Subsequent phases build distributed transaction coordination, safe ownership transfer, logical subscriptions, and richer storage access on that foundation.

Zova owns local database correctness and persists controller work. JetStream provides durable communication and shared coordination records. JLite owns distributed correctness, including how each namespace's strategy uses those records.
