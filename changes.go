package jlite

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"sync/atomic"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	changesStream   = "JLITEV3_CHANGES"
	changesPrefix   = "jlite.v3.changes."
	changesMaxBytes = 1 << 20
	// trackingConsumer is the owner's native consumer of a tracked table.
	trackingConsumer = "jlite"
	recordsTable     = "jlite_records"
	// recordsToken names the keyed records in change subjects. Declared
	// tables start with a letter.
	recordsToken = "_records"
)

// ErrChangesUnavailable reports that the change stream was not provisioned.
var ErrChangesUnavailable = errors.New("change stream is not provisioned")

// changesPaused holds publication in tests.
var changesPaused atomic.Bool

// errTrackingPaused defers a native tracking write the writer cannot take now.
var errTrackingPaused = errors.New("tracking writes paused")

// ChangeEntry is one changed key with its state as of the batch snapshot.
// Keyed records use Key and Value; table rows use PrimaryKey and Row, with
// cells encoded as in Mutation.Row. A deleted entry carries only the key.
type ChangeEntry struct {
	Revision   int64                      `json:"revision"`
	Deleted    bool                       `json:"deleted,omitempty"`
	Key        string                     `json:"key,omitempty"`
	Value      []byte                     `json:"value,omitempty"`
	PrimaryKey map[string]json.RawMessage `json:"primary_key,omitempty"`
	Row        map[string]json.RawMessage `json:"row,omitempty"`
}

// ChangeBatch is one page of net changes read in one snapshot of the owner,
// published only after that snapshot was confirmed. It holds every change
// after the previous batch through Revision; a key appears once, at its
// latest change. Reset asks the subscriber to discard state derived from
// earlier batches, read the table again, then apply this batch and later
// ones. Applying batches over a newer read converges.
type ChangeBatch struct {
	Namespace      string        `json:"namespace"`
	Table          string        `json:"table,omitempty"`
	Incarnation    int64         `json:"incarnation"`
	Reset          bool          `json:"reset,omitempty"`
	Revision       int64         `json:"revision"`
	Head           int64         `json:"head"`
	Entries        []ChangeEntry `json:"entries,omitempty"`
	OwnershipEpoch uint64        `json:"ownership_epoch"`
	CommitToken    string        `json:"commit_token,omitempty"`
	// Previous is the stream sequence of the batch before this one.
	Previous uint64 `json:"previous"`
	// Cursor resumes the owner's native read after this batch.
	Cursor []byte `json:"cursor,omitempty"`
	// Sequence is the batch's stream sequence, set on delivery.
	Sequence uint64 `json:"-"`
}

// TrackingProgress reports one tracked table on its owner.
type TrackingProgress struct {
	Table       string
	Incarnation int64
	Head        int64
	// Published is the revision covered by the last published batch.
	Published int64
	// Acknowledged is the native consumer's revision; history after it is retained.
	Acknowledged     int64
	RowsRetained     int64
	BytesRetained    int64
	RowsReclaimable  int64
	BytesReclaimable int64
	Expired          string `json:",omitempty"`
	LastError        string `json:",omitempty"`
}

// ChangeStreamOptions bound the change stream. The oldest batches are
// discarded first; a subscriber that misses one receives a reset.
type ChangeStreamOptions struct {
	MaxBytes int64
	MaxAge   time.Duration
}

func changesSubject(namespace, table string) string {
	if table == "" {
		table = recordsToken
	}
	return changesPrefix + namespace + "." + table
}

func nativeTable(table string) string {
	if table == "" {
		return recordsTable
	}
	return table
}

func changesConfig(r *Runtime, replicas int, o ChangeStreamOptions) jetstream.StreamConfig {
	if o.MaxBytes <= 0 {
		o.MaxBytes = 1 << 30
	}
	return jetstream.StreamConfig{Name: changesStream, Description: clusterSeed(r.cfg), Subjects: []string{changesPrefix + ">"},
		Storage: jetstream.FileStorage, Replicas: replicas, Retention: jetstream.LimitsPolicy, Discard: jetstream.DiscardOld,
		MaxBytes: o.MaxBytes, MaxAge: o.MaxAge, DenyDelete: true, DenyPurge: true, MaxMsgSize: changesMaxBytes}
}

// ProvisionChanges creates the change stream once per cluster, with the
// control stream's replica count.
func (r *Runtime) ProvisionChanges(ctx context.Context, o ChangeStreamOptions) error {
	if r.cluster == nil {
		return ErrStaticPlacement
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
		return nil, nil, ErrChangesUnavailable
	}
	if err != nil {
		return nil, nil, err
	}
	if c := s.CachedInfo().Config; c.Description != clusterSeed(r.cfg) || len(c.Subjects) != 1 || c.Subjects[0] != changesPrefix+">" {
		return nil, nil, ErrStreamIdentity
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
			changed := n.writer.changes()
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
	a, err := r.cfg.normalized().assignment(name)
	if err != nil {
		return false, time.Second
	}
	// A schema change can drop, rename or untrack tables: reconcile again.
	if revision := n.writer.trackingRevision.Load(); !n.tracked || n.trackedRevision != revision {
		if err = n.writer.reconcileTracking(a); err != nil {
			n.noteTracking(TrackingProgress{LastError: "reconcile: " + err.Error()})
			return true, retry
		}
		n.tracked, n.trackedRevision = true, revision
	}
	if len(a.Tracking) == 0 {
		return false, time.Second
	}
	wait = time.Second
	progress := make([]TrackingProgress, 0, len(a.Tracking))
	js, s, streamErr := r.changes(ctx)
	schema := n.writer.liveSchema()
	for _, spec := range a.Tracking {
		var p TrackingProgress
		err := streamErr
		if _, ok := schema.table(spec.Table); spec.Table != "" && !ok {
			err = fmt.Errorf("table %q is not in the namespace's schema", spec.Table)
		}
		more := false
		if err == nil {
			p, more, err = r.publishTable(ctx, js, s, n, a, spec.Table)
		}
		p.Table = spec.Table
		if err != nil && !errors.Is(err, errTrackingPaused) {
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
func (n *Node) noteTracking(progress ...TrackingProgress) {
	n.mu.Lock()
	n.status.Tracking = progress
	n.mu.Unlock()
}

// lastBatch reads the last published batch of a table. Its cursor is the
// publication progress; the native acknowledgement only trails it.
func lastBatch(ctx context.Context, s jetstream.Stream, namespace, table string) (ChangeBatch, error) {
	subject := changesSubject(namespace, table)
	msg, err := s.GetLastMsgForSubject(ctx, subject)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return ChangeBatch{}, nil
	}
	if err != nil {
		return ChangeBatch{}, err
	}
	b, err := decodeBatch(msg.Data, namespace, table)
	b.Sequence = msg.Sequence
	return b, err
}

func decodeBatch(data []byte, namespace, table string) (ChangeBatch, error) {
	var b ChangeBatch
	if json.Unmarshal(data, &b) != nil || b.Namespace != namespace || b.Table != table || b.Revision < 0 {
		return ChangeBatch{}, ErrStreamIdentity
	}
	return b, nil
}

// publishTable publishes pages until the table reaches its head, bounded per
// call. More reports pages left or a published batch whose native history
// the next pass releases.
func (r *Runtime) publishTable(ctx context.Context, js jetstream.JetStream, s jetstream.Stream, n *Node, a Assignment, table string) (p TrackingProgress, more bool, err error) {
	native := nativeTable(table)
	for range 16 {
		last, err := lastBatch(ctx, s, a.Namespace, table)
		if err != nil {
			return p, false, err
		}
		status, err := n.writer.trackingStatus(native)
		if err != nil {
			return p, false, err
		}
		p = progressOf(status, last)
		if changesPaused.Load() {
			return p, false, errTrackingPaused
		}
		consumer, registered := nativeConsumer(status)
		// A consumer ahead of the last batch was registered by a reset that
		// never published; reading on would skip changes.
		reset := last.Sequence == 0 || last.Incarnation != status.Incarnation || !registered || consumer.Stale ||
			consumer.Expiry != zova.TrackingExpiryNone || consumer.Revision > last.Revision
		if !reset && consumer.Revision < last.Revision {
			// The batch is durable: release the native history it covers.
			if err = n.writer.trackingWrite(func(db *zova.DB) error {
				return db.AcknowledgeTracking(native, trackingConsumer, last.Revision)
			}); err != nil && !errors.Is(err, errTrackingPaused) {
				return p, false, err
			}
		}
		var next ChangeBatch
		var token string
		if !reset {
			next, token, err = n.writer.readChanges(table, last.Cursor)
			switch zovaStatus(err) {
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
			if next, token, err = n.writer.registerChanges(native, status.Incarnation); err != nil {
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
		if c.Name == trackingConsumer {
			return c, true
		}
	}
	return zova.TrackingConsumerStatus{}, false
}

func progressOf(s zova.TrackingStatus, last ChangeBatch) TrackingProgress {
	p := TrackingProgress{Incarnation: s.Incarnation, Head: s.Head, RowsRetained: s.RowsRetained, BytesRetained: s.BytesRetained,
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
func (r *Runtime) publishBatch(ctx context.Context, js jetstream.JetStream, n *Node, b ChangeBatch) error {
	if n.link.auth != nil && b.CommitToken != "" {
		pos, err := decodeToken(b.CommitToken)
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
	native := nativeTable(b.Table)
	if n.writer.trackingWrite(func(db *zova.DB) error {
		return db.AcknowledgeTracking(native, trackingConsumer, b.Revision)
	}) == nil {
		for range 4 {
			more := false
			if n.writer.trackingWrite(func(db *zova.DB) (err error) {
				more, err = db.MaintainTracking(native)
				return err
			}) != nil || !more {
				break
			}
		}
	}
	return nil
}

// trackingCall runs a native read under the writer lock.
func (w *Writer) trackingCall(fn func(*zova.DB) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.db == nil || w.closing {
		return ErrWriterClosed
	}
	if w.failed != nil {
		return w.failed
	}
	return fn(w.db)
}

// trackingWrite commits a native tracking change. It waits while the
// writer drains (its final cut must hold) or holds a carried transaction.
func (w *Writer) trackingWrite(fn func(*zova.DB) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.db == nil || w.closing {
		return ErrWriterClosed
	}
	if w.failed != nil {
		return w.failed
	}
	if w.draining || w.txHeld {
		return errTrackingPaused
	}
	if err := fn(w.db); err != nil {
		if zovaStatus(err) == zova.StatusBusy || zovaStatus(err) == zova.StatusConflict {
			return errors.Join(errTrackingPaused, err)
		}
		return err
	}
	w.signal()
	return nil
}

func (w *Writer) trackingStatus(table string) (s zova.TrackingStatus, err error) {
	err = w.trackingCall(func(db *zova.DB) error {
		s, err = db.TrackingStatus(table, false)
		return err
	})
	return s, err
}

// writerToken is the position of the writer's last commit.
func writerToken(db *zova.DB) (string, error) {
	t, err := db.CommitToken()
	if err != nil {
		return "", tokenError(err)
	}
	return base64.RawURLEncoding.EncodeToString(t[:]), nil
}

// reconcileTracking applies the local configuration to the tables of the
// namespace's current schema: track, adjust budgets and untrack. A newly
// tracked table publishes a reset first.
func (w *Writer) reconcileTracking(a Assignment) error {
	want := make(map[string]TrackingSpec, len(a.Tracking))
	for _, t := range a.Tracking {
		want[nativeTable(t.Table)] = t
	}
	candidates := []string{recordsTable}
	for _, t := range w.liveSchema().Tables {
		candidates = append(candidates, t.Name)
	}
	for _, native := range candidates {
		spec, wanted := want[native]
		budgets := zova.TrackingBudgets{Keys: spec.MaxKeys, Bytes: spec.MaxBytes}
		status, err := w.trackingStatus(native)
		switch {
		case zovaStatus(err) == zova.StatusTrackingNotTracked:
			if wanted {
				err = w.trackingWrite(func(db *zova.DB) error { return db.TrackTable(native, budgets) })
			} else {
				err = nil
			}
		case err != nil:
		case !wanted:
			err = w.trackingWrite(func(db *zova.DB) error { return db.UntrackTable(native) })
		case status.Budgets.Keys != budgets.Keys || status.Budgets.Bytes != budgets.Bytes:
			err = w.trackingWrite(func(db *zova.DB) error { return db.SetTrackingBudgets(native, budgets) })
		}
		if err != nil {
			return fmt.Errorf("%s: %w", native, err)
		}
	}
	return nil
}

// registerChanges (re)registers the owner's consumer at the head. The reset
// batch resumes after the registration.
func (w *Writer) registerChanges(native string, incarnation int64) (ChangeBatch, string, error) {
	var b ChangeBatch
	var token string
	err := w.trackingWrite(func(db *zova.DB) error {
		revision, err := db.RegisterTrackingConsumer(native, trackingConsumer, zova.TrackingConsumerOptions{})
		if err != nil {
			return err
		}
		status, err := db.TrackingStatus(native, false)
		if err != nil {
			return err
		}
		b = ChangeBatch{Incarnation: status.Incarnation, Revision: revision, Head: revision}
		token, err = writerToken(db)
		return err
	})
	return b, token, err
}

// readChanges reads one page after cursor in one snapshot and the position
// of that snapshot. Pages are capped below the stream's message size.
func (w *Writer) readChanges(table string, cursor []byte) (ChangeBatch, string, error) {
	native := nativeTable(table)
	for limit := uint32(512); ; limit /= 2 {
		var page zova.TrackingPage
		var token string
		var spec TableSpec
		err := w.trackingCall(func(db *zova.DB) (err error) {
			// The columns in force when the page is read.
			spec, _ = w.schema.table(table)
			if page, err = db.ReadTrackingPage(native, trackingConsumer, cursor, zova.TrackingReadOptions{Limit: limit}); err != nil {
				return err
			}
			token, err = writerToken(db)
			return err
		})
		if err != nil {
			return ChangeBatch{}, "", err
		}
		status, err := w.trackingStatus(native)
		if err != nil {
			return ChangeBatch{}, "", err
		}
		b := ChangeBatch{Incarnation: status.Incarnation, Revision: page.AckRevision, Head: page.Head, Cursor: page.Cursor}
		for _, e := range page.Entries {
			entry, err := changeEntry(table, spec, page.Columns, e)
			if err != nil {
				return ChangeBatch{}, "", err
			}
			b.Entries = append(b.Entries, entry)
		}
		data, err := json.Marshal(b)
		if err != nil {
			return ChangeBatch{}, "", err
		}
		if len(data) <= changesMaxBytes-64<<10 {
			return b, token, nil
		}
		if limit == 1 {
			return ChangeBatch{}, "", fmt.Errorf("%w: one change exceeds the stream message size", ErrInvalidRequest)
		}
	}
}

func changeEntry(table string, t TableSpec, columns []string, e zova.TrackingEntry) (ChangeEntry, error) {
	c := ChangeEntry{Revision: e.Revision, Deleted: e.RowState == zova.TrackingRowDeleted}
	if e.RowState != zova.TrackingRowDeleted && e.RowState != zova.TrackingRowPresent {
		return c, ErrIdentityMismatch
	}
	if table == "" {
		if len(e.Key) != 1 {
			return c, ErrIdentityMismatch
		}
		key, ok := e.Key[0].(string)
		if !ok {
			return c, ErrIdentityMismatch
		}
		c.Key = key
		if !c.Deleted {
			for i, name := range columns {
				if name == "value" {
					v, ok := e.Row[i].([]byte)
					if !ok {
						return c, ErrIdentityMismatch
					}
					c.Value = v
				}
			}
		}
		return c, nil
	}
	if len(e.Key) != len(t.PrimaryKey) {
		return c, ErrIdentityMismatch
	}
	c.PrimaryKey = make(map[string]json.RawMessage, len(t.PrimaryKey))
	for i, name := range t.PrimaryKey {
		col, _ := t.column(name)
		cell, err := cellJSON(col, e.Key[i])
		if err != nil {
			return c, err
		}
		c.PrimaryKey[name] = cell
	}
	if c.Deleted {
		return c, nil
	}
	c.Row = make(map[string]json.RawMessage, len(columns))
	for i, name := range columns {
		col, ok := t.column(name)
		if !ok {
			return c, ErrIdentityMismatch
		}
		cell, err := cellJSON(col, e.Row[i])
		if err != nil {
			return c, err
		}
		c.Row[name] = cell
	}
	return c, nil
}

// cellJSON encodes a native value as a Mutation.Row cell of its column.
func cellJSON(c ColumnSpec, v any) (json.RawMessage, error) {
	if v == nil {
		return json.RawMessage("null"), nil
	}
	switch c.Type {
	case "integer":
		if i, ok := v.(int64); ok {
			return json.RawMessage(strconv.FormatInt(i, 10)), nil
		}
	case "real":
		switch f := v.(type) {
		case float64:
			if !math.IsInf(f, 0) && !math.IsNaN(f) {
				return json.Marshal(f)
			}
		case int64:
			return json.Marshal(float64(f))
		}
	case "text":
		if s, ok := v.(string); ok {
			return json.Marshal(s)
		}
	case "blob":
		if b, ok := v.([]byte); ok {
			return json.RawMessage(`"` + base64.StdEncoding.EncodeToString(b) + `"`), nil
		}
	}
	return nil, fmt.Errorf("%w: column %q holds %T", ErrIdentityMismatch, c.Name, v)
}
