package cluster

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"jlite"
	"jlite/internal/engine"
)

type duration struct {
	mu sync.Mutex
	d  jlite.Duration
}

func (d *duration) since(start time.Time) {
	s := time.Since(start).Seconds()
	d.mu.Lock()
	d.d.Count++
	d.d.TotalSeconds += s
	d.d.MaxSeconds = max(d.d.MaxSeconds, s)
	d.mu.Unlock()
}

func (d *duration) get() jlite.Duration {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.d
}

// metrics is a runtime's registry. A standalone writer gets its own.
type metrics struct {
	open                                                             atomic.Int64
	succeeded, failed, forwarded                                     atomic.Uint64
	readLocal, readStandby, readOwner, readFallbacks                 atomic.Uint64
	snapshots, snapshotConflicts, snapshotRetries                    atomic.Uint64
	bootstraps, rebootstraps, verifyFailures, bootstrapBytes         atomic.Uint64
	committed, aborted, undecided                                    atomic.Uint64
	switchovers, fences, revocations, promotions, rejoins, failovers atomic.Uint64
	write, bootstrap, decision, prepare, promotion, catchUp          duration
	// writer is shared by the writers of the runtime's namespaces.
	writer engine.WriterMetrics
}

// recordWrite records a write this node answered as owner.
func (m *metrics) recordWrite(start time.Time, err error) {
	if err == nil {
		m.succeeded.Add(1)
	} else {
		m.failed.Add(1)
	}
	m.write.since(start)
}

func (m *metrics) recordTransaction(start time.Time, err error) {
	switch {
	case err == nil:
		m.committed.Add(1)
	case errors.Is(err, jlite.ErrTransactionAborted):
		m.aborted.Add(1)
	case errors.Is(err, jlite.ErrTransactionUndecided):
		m.undecided.Add(1)
	default:
		return
	}
	m.decision.since(start)
}

// Metrics returns the runtime's counters and its namespaces' figures.
func (r *Runtime) Metrics() (jlite.Metrics, error) {
	m := r.metrics
	out := jlite.Metrics{
		NodeID:      r.cfg.NodeID,
		OpenSeconds: time.Duration(m.open.Load()).Seconds(),
		Writes: jlite.WriteMetrics{Succeeded: m.succeeded.Load(), Failed: m.failed.Load(), Replayed: m.writer.Replayed.Load(), Forwarded: m.forwarded.Load(),
			Conflicts: m.writer.Conflicts.Load(), ConflictRetries: m.writer.ConflictRetries.Load(), Latency: m.write.get()},
		Reads: jlite.ReadMetrics{Local: m.readLocal.Load(), Standby: m.readStandby.Load(), Owner: m.readOwner.Load(), Fallbacks: m.readFallbacks.Load(),
			Snapshots: m.snapshots.Load(), SnapshotConflicts: m.snapshotConflicts.Load(), SnapshotRetries: m.snapshotRetries.Load()},
		Bootstrap: jlite.BootstrapMetrics{Completed: m.bootstraps.Load(), Rebootstraps: m.rebootstraps.Load(), VerificationFailures: m.verifyFailures.Load(),
			Bytes: m.bootstrapBytes.Load(), Duration: m.bootstrap.get()},
		Transactions: jlite.TransactionMetrics{Committed: m.committed.Load(), Aborted: m.aborted.Load(), Undecided: m.undecided.Load(),
			Decision: m.decision.get(), Prepare: m.prepare.get()},
		Ownership: jlite.OwnershipMetrics{Switchovers: m.switchovers.Load(), Fences: m.fences.Load(), Revocations: m.revocations.Load(),
			Promotions: m.promotions.Load(), Rejoins: m.rejoins.Load(), Failovers: m.failovers.Load(), Promotion: m.promotion.get()},
		CatchUp: m.catchUp.get(),
	}
	held, err := r.controller.holds()
	if err != nil {
		return out, err
	}
	out.Transactions.Unresolved = held
	for _, s := range r.Statuses() {
		n := jlite.NamespaceMetrics{Namespace: s.Namespace, Role: s.Role, Ready: s.Ready, OwnershipEpoch: s.OwnershipEpoch,
			ProducerLagBytes: s.CopyLagBytes, DiskBytes: s.DiskBytes, FreeBytes: s.FreeBytes, RetainedBytes: s.RetainedBytes, TransportBytes: s.TransportBytes}
		if s.Role == "owner" {
			n.PublicationLag = lag(s.HistoryHead, s.Published)
			for _, b := range s.Standbys {
				n.Standbys = append(n.Standbys, jlite.StandbyLag{NodeID: b.NodeID, ReceivedLag: lag(s.Published, b.Received), AppliedLag: lag(s.Published, b.Applied)})
			}
		}
		for _, t := range s.Tracking {
			n.Tracking = append(n.Tracking, jlite.TrackingLag{Table: t.Table, ConsumerLag: max(0, t.Head-t.Acknowledged), BytesRetained: t.BytesRetained, Expired: t.Expired != ""})
		}
		out.Namespaces = append(out.Namespaces, n)
	}
	return out, nil
}

func lag(head, position uint64) uint64 {
	if position >= head {
		return 0
	}
	return head - position
}

// holds counts the namespaces this node holds a prepared transaction for.
func (c *controller) holds() (int, error) {
	count, _, err := engine.SelectInt(c.db, "SELECT count(*) FROM transaction_work WHERE name LIKE 'hold.%'")
	return int(count), err
}
