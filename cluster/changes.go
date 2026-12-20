package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
)

const (
	changesStream = "JLITEV3_CHANGES"
	changesPrefix = "jlite.v3.changes."
	// recordsToken names the keyed records in change subjects. Declared
	// tables start with a letter.
	recordsToken = "_records"
)

// changesPaused holds publication in tests.
var changesPaused atomic.Bool

func changesSubject(namespace, table string) string {
	if table == "" {
		table = recordsToken
	}
	return changesPrefix + namespace + "." + table
}

func changesConfig(r *Runtime, replicas int, o jlite.ChangeStreamOptions) jetstream.StreamConfig {
	if o.MaxBytes <= 0 {
		o.MaxBytes = 1 << 30
	}
	return jetstream.StreamConfig{Name: changesStream, Description: clusterSeed(r.cfg), Subjects: []string{changesPrefix + ">"},
		Storage: jetstream.FileStorage, Replicas: replicas, Retention: jetstream.LimitsPolicy, Discard: jetstream.DiscardOld,
		MaxBytes: o.MaxBytes, MaxAge: o.MaxAge, DenyDelete: true, DenyPurge: true, MaxMsgSize: engine.ChangesMaxBytes}
}

// ProvisionChanges creates the change stream once per cluster, with the
// control stream's replica count.
func (r *Runtime) ProvisionChanges(ctx context.Context, o jlite.ChangeStreamOptions) error {
	if r.cluster == nil {
		return jlite.ErrStaticPlacement
	}
	control, err := r.control(ctx, false)
	if err != nil {
		return err
	}
	js, err := r.controlBroker(ctx)
	if err != nil {
		return err
	}
	_, err = js.CreateStream(ctx, changesConfig(r, control.CachedInfo().Config.Replicas, o))
	return err
}

func (r *Runtime) changes(ctx context.Context) (jetstream.JetStream, jetstream.Stream, error) {
	js, err := r.controlBroker(ctx)
	if err != nil {
		return nil, nil, err
	}
	s, err := js.Stream(ctx, changesStream)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil, nil, jlite.ErrChangesUnavailable
	}
	if err != nil {
		return nil, nil, err
	}
	if c := s.CachedInfo().Config; c.Description != clusterSeed(r.cfg) || len(c.Subjects) != 1 || c.Subjects[0] != changesPrefix+">" {
		return nil, nil, jlite.ErrStreamIdentity
	}
	return js, s, nil
}

// runChanges publishes tracked tables of every namespace this runtime owns.
func (r *Runtime) runChanges() {
	defer r.retries.Done()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-r.stop
		cancel()
	}()
	for {
		r.mu.RLock()
		nodes := make(map[string]*Node, len(r.nodes))
		for name, n := range r.nodes {
			nodes[name] = n
		}
		r.mu.RUnlock()
		// A pass wakes on a commit to any owner that tracks tables. Each
		// signal is captured before its owner publishes, so a commit in
		// between wakes the next pass. The timer retries failures and covers
		// changes that commit nothing, such as a new owner or stream.
		cases := []reflect.SelectCase{{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(r.stop)}}
		delay := time.Second
		for name, n := range nodes {
			if n.writer == nil {
				continue
			}
			changed := n.writer.Changes()
			watch, wait := r.publishNode(ctx, name, n)
			delay = min(delay, wait)
			if watch {
				cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(changed)})
			}
		}
		timer := time.NewTimer(delay)
		cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(timer.C)})
		chosen, _, _ := reflect.Select(cases)
		timer.Stop()
		if chosen == 0 {
			return
		}
	}
}

// publishNode publishes a namespace's tracked tables. It reports whether
// the namespace tracks tables, so its commits wake the publisher, and when
// to publish again without a commit: at once while pages remain, soon after
// a failure, otherwise after the fallback interval.
func (r *Runtime) publishNode(ctx context.Context, name string, n *Node) (watch bool, wait time.Duration) {
	const retry = 100 * time.Millisecond
	if n.writer == nil || n.link == nil || n.revoked() {
		return false, time.Second
	}
	a, err := r.cfg.Normalized().Assignment(name)
	if err != nil {
		return false, time.Second
	}
	// A schema change can drop, rename or untrack tables: reconcile again.
	if revision := n.writer.TrackingRevision(); !n.tracked || n.trackedRevision != revision {
		if err = n.writer.ReconcileTracking(a.Tracking); err != nil {
			n.noteTracking(jlite.TrackingProgress{LastError: "reconcile: " + err.Error()})
			return true, retry
		}
		n.tracked, n.trackedRevision = true, revision
	}
	if len(a.Tracking) == 0 {
		return false, time.Second
	}
	wait = time.Second
	progress := make([]jlite.TrackingProgress, 0, len(a.Tracking))
	js, s, streamErr := r.changes(ctx)
	schema := n.writer.LiveSchema()
	for _, spec := range a.Tracking {
		var p jlite.TrackingProgress
		err := streamErr
		if _, ok := schema.Table(spec.Table); spec.Table != "" && !ok {
			err = fmt.Errorf("table %q is not in the namespace's schema", spec.Table)
		}
		more := false
		if err == nil {
			p, more, err = r.publishTable(ctx, js, s, n, a, spec.Table)
		}
		p.Table = spec.Table
		if err != nil && !errors.Is(err, engine.ErrTrackingPaused) {
			p.LastError = err.Error()
		}
		switch {
		case err != nil:
			wait = min(wait, retry)
		case more:
			wait = 0
		}
		progress = append(progress, p)
	}
	n.noteTracking(progress...)
	return true, wait
}

// noteTracking replaces the node's reported tracking progress.
func (n *Node) noteTracking(progress ...jlite.TrackingProgress) {
	n.mu.Lock()
	n.status.Tracking = progress
	n.mu.Unlock()
}

// lastBatch reads the last published batch of a table. Its cursor is the
// publication progress; the native acknowledgement only trails it.
func lastBatch(ctx context.Context, s jetstream.Stream, namespace, table string) (jlite.ChangeBatch, error) {
	subject := changesSubject(namespace, table)
	msg, err := s.GetLastMsgForSubject(ctx, subject)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return jlite.ChangeBatch{}, nil
	}
	if err != nil {
		return jlite.ChangeBatch{}, err
	}
	b, err := decodeBatch(msg.Data, namespace, table)
	b.Sequence = msg.Sequence
	return b, err
}

func decodeBatch(data []byte, namespace, table string) (jlite.ChangeBatch, error) {
	var b jlite.ChangeBatch
	if json.Unmarshal(data, &b) != nil || b.Namespace != namespace || b.Table != table || b.Revision < 0 {
		return jlite.ChangeBatch{}, jlite.ErrStreamIdentity
	}
	return b, nil
}

// publishTable publishes pages until the table reaches its head, bounded per
// call. More reports pages left or a published batch whose native history
// the next pass releases.
func (r *Runtime) publishTable(ctx context.Context, js jetstream.JetStream, s jetstream.Stream, n *Node, a jlite.Assignment, table string) (p jlite.TrackingProgress, more bool, err error) {
	native := engine.NativeTable(table)
	for range 16 {
		last, err := lastBatch(ctx, s, a.Namespace, table)
		if err != nil {
			return p, false, err
		}
		status, err := n.writer.TrackingStatus(native)
		if err != nil {
			return p, false, err
		}
		p = progressOf(status, last)
		if changesPaused.Load() {
			return p, false, engine.ErrTrackingPaused
		}
		consumer, registered := nativeConsumer(status)
		// A consumer ahead of the last batch was registered by a reset that
		// never published; reading on would skip changes.
		reset := last.Sequence == 0 || last.Incarnation != status.Incarnation || !registered || consumer.Stale ||
			consumer.Expiry != zova.TrackingExpiryNone || consumer.Revision > last.Revision
		if !reset && consumer.Revision < last.Revision {
			// The batch is durable: release the native history it covers.
			if err = n.writer.TrackingWrite(func(db *zova.DB) error {
				return db.AcknowledgeTracking(native, engine.TrackingConsumer, last.Revision)
			}); err != nil && !errors.Is(err, engine.ErrTrackingPaused) {
				return p, false, err
			}
		}
		var next jlite.ChangeBatch
		var token string
		if !reset {
			next, token, err = n.writer.ReadChanges(table, last.Cursor)
			switch engine.ZovaStatus(err) {
			case zova.StatusTrackingExpired, zova.StatusTrackingIncarnationChanged, zova.StatusTrackingConsumerNotFound:
				reset = true
			case zova.StatusOK:
				if err != nil {
					return p, false, err
				}
			default:
				return p, false, err
			}
		}
		if reset {
			// Expired, reset or never published: register at the head and
			// tell subscribers to read the table again.
			if next, token, err = n.writer.RegisterChanges(native, status.Incarnation); err != nil {
				return p, false, err
			}
			next.Reset = true
		} else if len(next.Entries) == 0 {
			return p, false, nil
		}
		next.Namespace, next.Table, next.OwnershipEpoch, next.Previous, next.CommitToken = a.Namespace, table, n.epoch, last.Sequence, token
		if err = r.publishBatch(ctx, js, n, next); err != nil {
			return p, false, err
		}
		p.Published = next.Revision
		if next.Revision >= next.Head {
			return p, true, nil
		}
	}
	return p, true, nil
}

func nativeConsumer(s zova.TrackingStatus) (zova.TrackingConsumerStatus, bool) {
	for _, c := range s.Consumers {
		if c.Name == engine.TrackingConsumer {
			return c, true
		}
	}
	return zova.TrackingConsumerStatus{}, false
}

func progressOf(s zova.TrackingStatus, last jlite.ChangeBatch) jlite.TrackingProgress {
	p := jlite.TrackingProgress{Incarnation: s.Incarnation, Head: s.Head, RowsRetained: s.RowsRetained, BytesRetained: s.BytesRetained,
		RowsReclaimable: s.RowsReclaimable, BytesReclaimable: s.BytesReclaimable}
	if last.Incarnation == s.Incarnation {
		p.Published = last.Revision
	}
	if c, ok := nativeConsumer(s); ok {
		p.Acknowledged = c.Revision
		if c.Expiry != zova.TrackingExpiryNone {
			p.Expired = expiryName(c.Expiry)
		}
	}
	return p
}

func expiryName(e zova.TrackingExpiry) string {
	switch e {
	case zova.TrackingExpiryKeyBudget:
		return "key_budget"
	case zova.TrackingExpiryByteBudget:
		return "byte_budget"
	case zova.TrackingExpiryLagLimit:
		return "lag_limit"
	case zova.TrackingExpiryLease:
		return "lease"
	}
	return "expired"
}

// publishBatch waits until the batch's snapshot is authoritative, then
// appends it after the batch it continues. A competing or stale publisher
// fails the conditional append; the next pass rereads the stream.
func (r *Runtime) publishBatch(ctx context.Context, js jetstream.JetStream, n *Node, b jlite.ChangeBatch) error {
	if n.link.auth != nil && b.CommitToken != "" {
		pos, err := engine.DecodeToken(b.CommitToken)
		if err != nil {
			return err
		}
		wait, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = n.waitConfirmed(wait, pos)
		cancel()
		if err != nil {
			return err
		}
	}
	data, err := json.Marshal(b)
	if err != nil {
		return err
	}
	_, err = js.Publish(ctx, changesSubject(b.Namespace, b.Table), data, jetstream.WithExpectStream(changesStream),
		jetstream.WithExpectLastSequencePerSubject(b.Previous), jetstream.WithRetryAttempts(0))
	if err != nil {
		return err
	}
	// Trim retained history the owner no longer needs. Best effort.
	native := engine.NativeTable(b.Table)
	if n.writer.TrackingWrite(func(db *zova.DB) error {
		return db.AcknowledgeTracking(native, engine.TrackingConsumer, b.Revision)
	}) == nil {
		for range 4 {
			more := false
			if n.writer.TrackingWrite(func(db *zova.DB) (err error) {
				more, err = db.MaintainTracking(native)
				return err
			}) != nil || !more {
				break
			}
		}
	}
	return nil
}
