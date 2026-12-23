package jlite

import (
	"bufio"
	"fmt"
	"io"
	"strings"
)

// Duration summarizes observed durations.
type Duration struct {
	Count        uint64
	TotalSeconds float64
	MaxSeconds   float64
}

// WriteMetrics count the writes this node handled since it opened.
type WriteMetrics struct {
	// Succeeded and Failed count writes this node answered as owner;
	// Replayed counts the successes answered from the request ledger.
	// Forwarded counts writes sent to another node's owner.
	Succeeded, Failed, Replayed, Forwarded uint64
	// Conflicts counts batches refused with a Zova write conflict after
	// ConflictRetries, the batches retried after one.
	Conflicts, ConflictRetries uint64
	// Latency covers writes this node answered as owner.
	Latency Duration
}

// ReadMetrics count the reads this node's callers sent, not those that other
// nodes forwarded to it.
type ReadMetrics struct {
	// Local counts reads of this node's own copy, Standby those a standby
	// elsewhere answered and Owner those sent to the owner. Fallbacks
	// counts the ones among Owner that a standby could not serve first.
	Local, Standby, Owner, Fallbacks uint64
	// Snapshots counts ReadSnapshot calls that succeeded and
	// SnapshotConflicts those that ended in ErrSnapshotConflict.
	// SnapshotRetries counts the further rounds of both.
	Snapshots, SnapshotConflicts, SnapshotRetries uint64
}

// BootstrapMetrics count standby bootstraps installed on this node.
type BootstrapMetrics struct {
	// Completed counts installed bootstraps; Rebootstraps counts those that
	// replaced a running standby's copy.
	Completed, Rebootstraps uint64
	// VerificationFailures counts downloads or copies that failed
	// verification. Each one requests a fresh bootstrap from the owner.
	VerificationFailures uint64
	// Bytes is the size of the installed copies.
	Bytes    uint64
	Duration Duration
}

// TransactionMetrics count distributed transactions.
type TransactionMetrics struct {
	// Committed, Aborted and Undecided count Transact calls on this node by
	// outcome; Decision is the time from the call to its durable decision.
	Committed, Aborted, Undecided uint64
	Decision                      Duration
	// Prepare is a participant's time from its local prepare to its
	// recorded vote, for the namespaces this node owns.
	Prepare Duration
	// Unresolved counts namespaces on this node holding a prepared
	// transaction.
	Unresolved int
}

// OwnershipMetrics count ownership changes this node made.
type OwnershipMetrics struct {
	// Switchovers, Fences and Revocations count successful calls on this
	// node; Promotions count namespaces this node took over as successor,
	// Rejoins the retired namespaces it rejoined as a standby, and
	// Failovers the namespaces it took over through automatic failover.
	Switchovers, Fences, Revocations, Promotions, Rejoins, Failovers uint64
	// Promotion is the successor's time to take over a namespace.
	Promotion Duration
}

// StandbyLag is a standby's lag behind its owner's published position, as
// the owner last heard it, in commits.
type StandbyLag struct {
	NodeID                  string
	ReceivedLag, AppliedLag uint64
}

// TrackingLag is a tracked table's change consumer state.
type TrackingLag struct {
	Table string
	// ConsumerLag is the revisions committed but not yet acknowledged.
	ConsumerLag, BytesRetained int64
	Expired                    bool
}

// NamespaceMetrics are a hosted namespace's current figures.
type NamespaceMetrics struct {
	Namespace, Role string
	Ready           bool
	OwnershipEpoch  uint64
	// On an owner: ProducerLagBytes are committed bytes not yet copied into
	// the replication history, PublicationLag the history's commits not yet
	// published, and Standbys each standby's lag.
	ProducerLagBytes, PublicationLag uint64
	Standbys                         []StandbyLag `json:",omitempty"`
	// DiskBytes and FreeBytes as in NodeStatus. RetainedBytes is the
	// retained replication history; TransportBytes the owner's JetStream
	// backlog.
	DiskBytes, FreeBytes, RetainedBytes, TransportBytes uint64
	Tracking                                            []TrackingLag `json:",omitempty"`
}

// Metrics is a snapshot of a runtime's counters since it opened and of its
// namespaces' current figures.
type Metrics struct {
	NodeID string
	// OpenSeconds is how long OpenRuntime took: the restart time.
	OpenSeconds  float64
	Writes       WriteMetrics
	Reads        ReadMetrics
	Bootstrap    BootstrapMetrics
	Transactions TransactionMetrics
	Ownership    OwnershipMetrics
	// CatchUp is a standby's time from its start to its first pass with
	// nothing left to apply.
	CatchUp    Duration
	Namespaces []NamespaceMetrics
}

// WritePrometheus writes m in the Prometheus text exposition format.
func (m Metrics) WritePrometheus(w io.Writer) error {
	b := bufio.NewWriter(w)
	p := promWriter{b: b, node: `node="` + escapeLabel(m.NodeID) + `"`}
	p.gauge("jlite_open_seconds", "Time OpenRuntime took.", m.OpenSeconds)

	p.counters("jlite_writes_total", "Writes this node answered as owner, by result.", "result",
		[]string{"succeeded", "failed"}, []uint64{m.Writes.Succeeded, m.Writes.Failed})
	p.counter("jlite_write_replays_total", "Successful writes answered from the request ledger.", m.Writes.Replayed)
	p.counter("jlite_writes_forwarded_total", "Writes forwarded to another node's owner.", m.Writes.Forwarded)
	p.counter("jlite_write_conflicts_total", "Write batches refused with a Zova write conflict.", m.Writes.Conflicts)
	p.counter("jlite_write_conflict_retries_total", "Write batches retried after a Zova write conflict.", m.Writes.ConflictRetries)
	p.summary("jlite_write_seconds", "Latency of writes this node answered as owner.", m.Writes.Latency)

	p.counters("jlite_reads_total", "Reads by this node's callers, by the node they went to.", "target",
		[]string{"local", "standby", "owner"}, []uint64{m.Reads.Local, m.Reads.Standby, m.Reads.Owner})
	p.counter("jlite_read_fallbacks_total", "Reads sent to the owner after a standby could not serve them.", m.Reads.Fallbacks)
	p.counters("jlite_snapshot_reads_total", "Snapshot reads by this node's callers, by result.", "result",
		[]string{"succeeded", "conflict"}, []uint64{m.Reads.Snapshots, m.Reads.SnapshotConflicts})
	p.counter("jlite_snapshot_read_retries_total", "Rounds snapshot reads repeated because something changed.", m.Reads.SnapshotRetries)

	p.counter("jlite_bootstraps_total", "Standby bootstraps installed.", m.Bootstrap.Completed)
	p.counter("jlite_rebootstraps_total", "Bootstraps that replaced a running standby's copy.", m.Bootstrap.Rebootstraps)
	p.counter("jlite_bootstrap_verification_failures_total", "Bootstrap downloads or copies that failed verification.", m.Bootstrap.VerificationFailures)
	p.counter("jlite_bootstrap_bytes_total", "Size of installed bootstrap copies.", m.Bootstrap.Bytes)
	p.summary("jlite_bootstrap_seconds", "Time to download, verify and install a bootstrap.", m.Bootstrap.Duration)

	p.counters("jlite_transactions_total", "Transact calls on this node by outcome.", "outcome",
		[]string{"committed", "aborted", "undecided"},
		[]uint64{m.Transactions.Committed, m.Transactions.Aborted, m.Transactions.Undecided})
	p.summary("jlite_transaction_decision_seconds", "Time from Transact to its durable decision.", m.Transactions.Decision)
	p.summary("jlite_transaction_prepare_seconds", "Participant time from local prepare to its recorded vote.", m.Transactions.Prepare)
	p.gauge("jlite_transaction_unresolved_participants", "Namespaces on this node holding a prepared transaction.", float64(m.Transactions.Unresolved))

	p.counters("jlite_ownership_changes_total", "Ownership changes this node made, by kind.", "kind",
		[]string{"switchover", "fence", "revocation", "promotion", "rejoin", "failover"},
		[]uint64{m.Ownership.Switchovers, m.Ownership.Fences, m.Ownership.Revocations, m.Ownership.Promotions, m.Ownership.Rejoins, m.Ownership.Failovers})
	p.summary("jlite_promotion_seconds", "Successor time to take over a namespace.", m.Ownership.Promotion)
	p.summary("jlite_standby_catch_up_seconds", "Standby time from start to its first pass with nothing left to apply.", m.CatchUp)

	type series struct {
		name, help string
		value      func(NamespaceMetrics) float64
	}
	for _, s := range []series{
		{"jlite_namespace_ready", "1 when the namespace serves requests.", func(n NamespaceMetrics) float64 { return bit(n.Ready) }},
		{"jlite_ownership_epoch", "The namespace's ownership epoch.", func(n NamespaceMetrics) float64 { return float64(n.OwnershipEpoch) }},
		{"jlite_producer_lag_bytes", "Committed bytes not yet copied into the replication history.", func(n NamespaceMetrics) float64 { return float64(n.ProducerLagBytes) }},
		{"jlite_publication_lag", "History commits not yet published.", func(n NamespaceMetrics) float64 { return float64(n.PublicationLag) }},
		{"jlite_disk_bytes", "Size of the namespace's database set.", func(n NamespaceMetrics) float64 { return float64(n.DiskBytes) }},
		{"jlite_free_bytes", "Free space on the namespace's file system.", func(n NamespaceMetrics) float64 { return float64(n.FreeBytes) }},
		{"jlite_retained_history_bytes", "Retained replication history.", func(n NamespaceMetrics) float64 { return float64(n.RetainedBytes) }},
		{"jlite_transport_bytes", "The owner's JetStream backlog.", func(n NamespaceMetrics) float64 { return float64(n.TransportBytes) }},
	} {
		p.head(s.name, s.help, "gauge")
		for _, n := range m.Namespaces {
			p.sample(s.name, n.labels(), s.value(n))
		}
	}
	p.standbys(m, "jlite_standby_received_lag", "A standby's received lag behind the owner's published position, in commits.",
		func(b StandbyLag) uint64 { return b.ReceivedLag })
	p.standbys(m, "jlite_standby_applied_lag", "A standby's applied lag behind the owner's published position, in commits.",
		func(b StandbyLag) uint64 { return b.AppliedLag })
	for _, s := range []struct {
		name, help string
		value      func(TrackingLag) float64
	}{
		{"jlite_tracking_consumer_lag", "Tracked revisions not yet acknowledged.", func(t TrackingLag) float64 { return float64(t.ConsumerLag) }},
		{"jlite_tracking_retained_bytes", "Change history retained for the consumer.", func(t TrackingLag) float64 { return float64(t.BytesRetained) }},
		{"jlite_tracking_expired", "1 when the change consumer expired.", func(t TrackingLag) float64 { return bit(t.Expired) }},
	} {
		p.head(s.name, s.help, "gauge")
		for _, n := range m.Namespaces {
			for _, t := range n.Tracking {
				p.sample(s.name, n.labels()+`,table="`+escapeLabel(t.Table)+`"`, s.value(t))
			}
		}
	}
	return b.Flush()
}

func (n NamespaceMetrics) labels() string {
	return `namespace="` + escapeLabel(n.Namespace) + `",role="` + escapeLabel(n.Role) + `"`
}

func bit(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

var labelEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

func escapeLabel(s string) string { return labelEscaper.Replace(s) }

type promWriter struct {
	b    *bufio.Writer
	node string
}

func (p promWriter) head(name, help, kind string) {
	fmt.Fprintf(p.b, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
}

func (p promWriter) sample(name, labels string, v float64) {
	if labels == "" {
		fmt.Fprintf(p.b, "%s{%s} %g\n", name, p.node, v)
		return
	}
	fmt.Fprintf(p.b, "%s{%s,%s} %g\n", name, p.node, labels, v)
}

func (p promWriter) gauge(name, help string, v float64) {
	p.head(name, help, "gauge")
	p.sample(name, "", v)
}

func (p promWriter) counter(name, help string, v uint64) {
	p.head(name, help, "counter")
	p.sample(name, "", float64(v))
}

func (p promWriter) counters(name, help, label string, keys []string, values []uint64) {
	p.head(name, help, "counter")
	for i, k := range keys {
		p.sample(name, label+`="`+k+`"`, float64(values[i]))
	}
}

func (p promWriter) summary(name, help string, d Duration) {
	p.head(name, help, "summary")
	p.sample(name+"_sum", "", d.TotalSeconds)
	p.sample(name+"_count", "", float64(d.Count))
	p.head(name+"_max", "Longest of "+strings.TrimSuffix(help, ".")+".", "gauge")
	p.sample(name+"_max", "", d.MaxSeconds)
}

func (p promWriter) standbys(m Metrics, name, help string, value func(StandbyLag) uint64) {
	p.head(name, help, "gauge")
	for _, n := range m.Namespaces {
		for _, b := range n.Standbys {
			p.sample(name, n.labels()+`,standby="`+escapeLabel(b.NodeID)+`"`, float64(value(b)))
		}
	}
}
