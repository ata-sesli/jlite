package engine

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

// WriterMetrics counts the writer's replayed requests and its conflicts.
type WriterMetrics struct {
	Replayed, Conflicts, ConflictRetries atomic.Uint64
}

// Writer owns one namespace database, its admission queue and the batching
// writer of the main member. Each store written gets a writer of its own, on
// its own handle with its own request ledger, that commits concurrently with
// main. Transaction calls are serialized on each write handle; reads use
// read-only handles and never wait for a batch.
type Writer struct {
	managed bool
	// mu serializes use of the handle and excludes commits.
	mu sync.Mutex
	// admitMu guards admission so Admit never waits for a commit. The
	// flags change under mu and admitMu, so either reads them; the pending
	// counts change under admitMu alone. Lock order: mu, then admitMu.
	admitMu      sync.Mutex
	txHeld       bool
	closing      bool
	draining     bool
	failed       error
	pendingCount int
	pendingBytes int
	// spanCount and spanBytes are the part of the pending counts that the
	// spanning writer also counts.
	spanCount int
	spanBytes int

	db   *zova.DB
	lock *os.File
	path string
	cfg  jlite.Config
	// stmts caches the handle's prepared statements by SQL; guarded by mu.
	stmts map[string]*zova.Stmt
	// schema is written under mu and schemaMu, and read under either.
	schema   NamespaceSchema
	schemaMu sync.RWMutex
	// trackingRevisions counts schema changes and the native tracking they
	// dropped; the change publisher reconciles tracking when it moves.
	trackingRevisions atomic.Uint64
	scope             zova.PreparableScope
	namespace         string
	options           jlite.WriterOptions
	metrics           *WriterMetrics
	queue             chan *QueuedWrite
	stop              chan struct{}
	done              chan struct{}
	closeErr          error

	// changed fires on each commit of main or a store.
	changed Broadcast

	// committing is when the batch commit in flight began, in Unix
	// nanoseconds, or zero. It is set once the batch holds mu, so time
	// spent waiting for an export or a transaction step does not count.
	committing atomic.Int64
	// holdMu guards held, a channel the next commit waits for; see
	// HoldCommits.
	holdMu sync.Mutex
	held   <-chan struct{}

	// readMu guards the reader pool: readers hold it shared while a handle
	// is checked out, so Close waits for them before closing the pool.
	readMu     sync.RWMutex
	readers    *zova.Pool
	readClosed bool

	// A store writer and the spanning writer have a parent, the main
	// member's writer. store is the member whose ledger records this
	// writer's requests, nil for main: a store writer's only store, or the
	// home member of the spanning writer's batch. Lock order: main's mu,
	// storeMu, the store writers' mu by role and name, the spanning
	// writer's mu; then the admitMu of each in the same order.
	parent  *Writer
	store   *jlite.StoreSpec
	views   map[jlite.StoreSpec]*storeView
	storeMu sync.Mutex
	stores  map[jlite.StoreSpec]*Writer
	span    *Writer

	// members are the writers of the members the spanning writer's batch
	// changes, home first; it holds their mu. Nil on other writers.
	members []*Writer
}

// conflictRetries bounds whole-batch retries after StatusConflict. A declared
// footprint never conflicts; the retry covers handles that commit optimistically.
const conflictRetries = 3

type writeOutcome struct {
	result jlite.WriteResult
	err    error
	// replay reports an answer from the request ledger.
	replay bool
}

// QueuedWrite is a write the writer admitted.
type QueuedWrite struct {
	request     jlite.WriteRequest
	fingerprint string
	bytes       int
	// members are the writers of the members a spanning write changes, in
	// lock order; nil for a write to one member.
	members []*Writer
	reply   chan writeOutcome
}

// OpenWriter creates or reopens a local owner database using Zova CWAL,
// counting into metrics, or into counters of its own when metrics is nil. A
// managed writer belongs to a replicated namespace. Its advisory lock
// coordinates jlite writers on Unix, not distributed owners or programs
// bypassing jlite. It never changes persisted ownership.
func OpenWriter(path, namespace string, cfg jlite.Config, options jlite.WriterOptions, metrics *WriterMetrics, managed bool) (*Writer, error) {
	if metrics == nil {
		metrics = &WriterMetrics{}
	}
	a, err := cfg.Assignment(namespace)
	if err != nil {
		return nil, err
	}
	if a.Owner != cfg.NodeID {
		return nil, jlite.ErrNotOwner
	}
	if options.MaxPendingOperations <= 0 || options.MaxPendingBytes < cfg.Limits.MaxRequestBytes {
		return nil, fmt.Errorf("%w: invalid writer capacities", jlite.ErrInvalidConfig)
	}
	if !managed && (len(a.Replicas) != 0 || cfg.ClusterID != "") {
		return nil, jlite.ErrReplicationUnavailable
	}
	cfg = cfg.Normalized()
	db, lock, absolute, schema, err := openWriterDB(path, namespace, cfg, NamespaceSchema{Schema: a.Schema()}, a.Restore)
	if err != nil {
		return nil, err
	}
	if !managed {
		status, err := db.ReplicationStatus()
		if status.Enabled {
			err = jlite.ErrReplicationUnavailable
		}
		if err != nil {
			return nil, errors.Join(err, db.Close(), lock.Close())
		}
	}
	if err = db.Exec("CREATE INDEX IF NOT EXISTS jlite_requests_sequence ON jlite_requests(sequence)"); err != nil {
		return nil, errors.Join(err, db.Close(), lock.Close())
	}
	w := &Writer{managed: managed, db: db, lock: lock, path: absolute, cfg: cfg, schema: schema, namespace: namespace, options: options, metrics: metrics,
		scope: zova.PreparableScope{Writes: []zova.PreparedMember{zova.PreparedMain}},
		queue: make(chan *QueuedWrite, options.MaxPendingOperations), stop: make(chan struct{}), done: make(chan struct{})}
	go w.run()
	return w, nil
}

// Write returns only after local commit, or an error. Cancellation after
// admission leaves the outcome unknown: retry the same request ID and payload.
// The caller must not modify input bytes concurrently with this call.
func (w *Writer) Write(ctx context.Context, r jlite.WriteRequest) (jlite.WriteResult, error) {
	q, err := w.Admit(ctx, r)
	if err != nil {
		return jlite.WriteResult{}, err
	}
	return q.Wait(ctx)
}

// Wait returns the admitted write's outcome, or ctx's error if ctx ends
// first. The write goes on when Wait returns early.
func (q *QueuedWrite) Wait(ctx context.Context) (jlite.WriteResult, error) {
	select {
	case reply := <-q.reply:
		return reply.result, reply.err
	case <-ctx.Done():
		return jlite.WriteResult{}, ctx.Err()
	}
}

// Admit queues r for the writer without waiting for its outcome.
func (w *Writer) Admit(ctx context.Context, r jlite.WriteRequest) (*QueuedWrite, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.Namespace != w.namespace {
		return nil, jlite.ErrUnknownNamespace
	}
	// The writer that commits r, and what it spans.
	target, members, err := w.route(r.Members())
	if err != nil {
		return nil, err
	}
	// Validation, encoding and hashing run before admitMu, so concurrent
	// callers do them in parallel and the commit only stores the fingerprint.
	fingerprint, err := r.Fingerprint(w.cfg.Limits)
	if err != nil {
		return nil, err
	}
	if err := w.LiveSchema().CheckMutations(r.Mutations); err != nil {
		return nil, err
	}
	wire, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	if len(wire) > w.cfg.Limits.MaxRequestBytes {
		return nil, jlite.ErrInvalidRequest
	}
	q := &QueuedWrite{request: r.Normalized(), fingerprint: fingerprint, bytes: len(wire), members: members, reply: make(chan writeOutcome, 1)}
	if err := target.enqueue(ctx, q); err != nil {
		return nil, err
	}
	return q, nil
}

// enqueue counts q as pending in this writer and in every member q spans, or
// in none of them, and queues it.
func (w *Writer) enqueue(ctx context.Context, q *QueuedWrite) error {
	counted := append(slices.Clone(q.members), w)
	for _, c := range counted {
		c.admitMu.Lock()
		defer c.admitMu.Unlock()
	}
	for _, c := range counted {
		if err := c.available(); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if epoch := q.request.OwnershipEpoch; !w.managed && epoch != 0 && epoch != jlite.OwnershipEpoch {
		return jlite.ErrOwnershipEpoch
	}
	for _, c := range counted {
		switch {
		case c.txHeld:
			return ErrTxHeld
		case c.draining:
			return jlite.ErrDraining
		case c.pendingCount >= c.options.MaxPendingOperations, q.bytes > c.options.MaxPendingBytes-c.pendingBytes:
			return jlite.ErrAdmissionFull
		}
	}
	for _, c := range counted {
		c.pendingCount++
		c.pendingBytes += q.bytes
		if c != w {
			c.spanCount++
			c.spanBytes += q.bytes
		}
	}
	w.queue <- q
	return nil
}

// release ends the pending count of a finished batch.
func (w *Writer) release(batch []*QueuedWrite) {
	for _, c := range append(slices.Clone(batch[0].members), w) {
		c.admitMu.Lock()
		for _, q := range batch {
			c.pendingCount--
			c.pendingBytes -= q.bytes
			if c != w {
				c.spanCount--
				c.spanBytes -= q.bytes
			}
		}
		c.admitMu.Unlock()
	}
}

func (w *Writer) available() error {
	if w.closing {
		return jlite.ErrWriterClosed
	}
	if w.failed != nil {
		return errors.Join(jlite.ErrWriterFailed, w.failed)
	}
	return nil
}

// Locked runs fn on the handle while holding the writer lock, which
// excludes commits.
func (w *Writer) Locked(fn func(db *zova.DB) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return fn(w.db)
}

// Reopen runs fn like Locked on a handle holding no cached statement, as
// Zova calls that reopen the connection, such as enabling replication,
// require.
func (w *Writer) Reopen(fn func(db *zova.DB) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.clearStmts()
	return fn(w.db)
}

// Serving runs fn like Locked, with the schema, if the writer is available.
func (w *Writer) Serving(fn func(db *zova.DB, schema NamespaceSchema) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.available(); err != nil {
		return err
	}
	return fn(w.db, w.schema)
}

// Token returns the token of the writer's last commit.
func (w *Writer) Token() (string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return WriterToken(w.db)
}

// TxHeldLocked reports whether a prepared distributed transaction holds the
// writer's member. The caller holds the writer lock through Locked or Serving.
func (w *Writer) TxHeldLocked() bool { return w.txHeld }

// TxHeld reports whether a prepared distributed transaction holds the
// writer's member.
func (w *Writer) TxHeld() bool {
	w.admitMu.Lock()
	defer w.admitMu.Unlock()
	return w.txHeld
}

// TxHeldMembers returns the writers, of main and of opened stores, whose
// member a prepared transaction holds.
func (w *Writer) TxHeldMembers() []*Writer {
	var held []*Writer
	for _, c := range append([]*Writer{w}, w.storeWriters()...) {
		if c.TxHeld() {
			held = append(held, c)
		}
	}
	return held
}

// Member returns the writer of main, or of store st when st is set. A store
// writer opens on first use, so the caller holds no writer lock.
func (w *Writer) Member(st *jlite.StoreSpec) (*Writer, error) {
	if st == nil {
		return w, nil
	}
	return w.storeWriter(*st)
}

// SetTxHeldLocked records whether a prepared transaction holds the writer's
// member. The caller holds the writer lock.
func (w *Writer) SetTxHeldLocked(held bool) {
	w.admitMu.Lock()
	w.txHeld = held
	w.admitMu.Unlock()
}

// SetTxHeld records under the lock whether a prepared transaction holds the
// writer's member.
func (w *Writer) SetTxHeld(held bool) {
	w.mu.Lock()
	w.SetTxHeldLocked(held)
	w.mu.Unlock()
}

// HoldLocked records that a prepared transaction holds the writer's member
// unless the writer drains or holds admitted writes, and reports whether it
// did. The caller holds the writer lock.
func (w *Writer) HoldLocked() bool {
	w.admitMu.Lock()
	defer w.admitMu.Unlock()
	if w.draining || w.pendingCount != 0 {
		return false
	}
	w.txHeld = true
	return true
}

// fail records the failure that stops the writer, and the writers of the
// members a spanning batch was changing, and returns it. The caller holds
// their locks.
func (w *Writer) fail(err error) error {
	for _, c := range append(slices.Clone(w.members), w) {
		c.admitMu.Lock()
		c.failed = err
		c.admitMu.Unlock()
	}
	return err
}

// Drain refuses new writes to main and its stores; queued writes still run.
func (w *Writer) Drain() {
	w.mu.Lock()
	w.setDraining()
	w.mu.Unlock()
}

// WriterStatus is the writer's part of a node's status.
type WriterStatus struct {
	State             WriterState
	Replication       zova.ReplicationStatus
	Stores            []jlite.StoreProgress
	SchemaVersion     uint64
	Draining          bool
	PendingOperations int
	PendingBytes      int
	// Failed joins the failures of main and its stores.
	Failed error
}

// Status samples the writer under its lock; replication adds Zova's
// replication status. Fields are filled even when err is set.
func (w *Writer) Status(replication bool) (s WriterStatus, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	s.State, err = ReadState(w.db)
	if replication && err == nil {
		s.Replication, err = w.db.ReplicationStatus()
	}
	if err == nil {
		s.Stores, err = ReadStoreProgress(w.db, w.schema)
	}
	s.SchemaVersion, s.Draining = w.schema.Version, w.draining
	for _, c := range w.writers() {
		c.admitMu.Lock()
		// The spanning writer counts its writes once for all their members.
		s.PendingOperations += c.pendingCount - c.spanCount
		s.PendingBytes += c.pendingBytes - c.spanBytes
		s.Failed = errors.Join(s.Failed, c.failed)
		c.admitMu.Unlock()
	}
	return s, err
}

// Stalled reports how long the longest batch commit in flight in the
// namespace has run, or zero when none is in flight. A commit that runs for
// seconds means the disk or the engine stopped making progress: batches are
// bounded, and waiting for the writer lock does not count.
func (w *Writer) Stalled() time.Duration {
	now := time.Now().UnixNano()
	var stalled time.Duration
	for _, c := range w.writers() {
		if start := c.committing.Load(); start != 0 {
			stalled = max(stalled, time.Duration(now-start))
		}
	}
	return stalled
}

// HoldCommits makes the next batch commit of main wait inside its commit
// until release is closed, for failure tests that need a stalled writer. It
// does the same to the next spanning commit, once there has been one.
func (w *Writer) HoldCommits(release <-chan struct{}) {
	w.holdMu.Lock()
	w.held = release
	w.holdMu.Unlock()
	if s := w.spanning(); s != nil {
		s.HoldCommits(release)
	}
}

// Stopped is closed once the writer stops admitting writes.
func (w *Writer) Stopped() <-chan struct{} { return w.stop }

// Quiesce stops admission and waits for accepted work to finish; Close
// still releases the handle.
func (w *Writer) Quiesce() {
	w.stopAdmission()
	<-w.done
}

// DataPath is the absolute path of the main member.
func (w *Writer) DataPath() string { return w.path }

// Name is the writer's namespace.
func (w *Writer) Name() string { return w.namespace }

// DB returns the writer's database handle for tests that inspect it. It
// bypasses the writer's lock.
func (w *Writer) DB() *zova.DB { return w.db }

func (w *Writer) stopAdmission() {
	w.mu.Lock()
	w.admitMu.Lock()
	if !w.closing {
		w.closing = true
		close(w.stop)
	}
	w.admitMu.Unlock()
	if w.parent == nil {
		for _, c := range w.writers()[1:] {
			c.stopAdmission()
		}
	}
	w.mu.Unlock()
}

// Close stops admission, drains accepted work, waits for reads and closes
// the database, readers and lock. It is safe to call more than once. No
// goroutine remains owned by the writer.
func (w *Writer) Close() error {
	w.stopAdmission()
	<-w.done
	var storeErr error
	// The spanning writer finishes its queue on the handles of its members.
	if s := w.spanning(); s != nil {
		storeErr = s.Close()
	}
	for _, c := range w.storeWriters() {
		storeErr = errors.Join(storeErr, c.Close())
	}
	w.readMu.Lock()
	var readErr error
	w.readClosed = true
	if w.readers != nil {
		readErr = w.readers.Close()
		w.readers = nil
	}
	w.readMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.db != nil {
		w.closeErr = errors.Join(storeErr, readErr, w.db.Close())
		if w.lock != nil {
			w.closeErr = errors.Join(w.closeErr, w.lock.Close())
		}
		w.db, w.lock = nil, nil
	}
	return w.closeErr
}

// Signal wakes readers waiting for a later commit.
func (w *Writer) Signal() {
	if w.parent != nil {
		w.parent.Signal()
		return
	}
	w.changed.Fire()
}

// Changes returns a channel closed by the next commit. Capture it before
// reading so an intervening commit can never leave a waiter asleep.
func (w *Writer) Changes() <-chan struct{} {
	if w.parent != nil {
		return w.parent.Changes()
	}
	return w.changed.Wait()
}

func (w *Writer) run() {
	defer close(w.done)
	var carry *QueuedWrite
	for {
		first := carry
		carry = nil
		if first == nil {
			select {
			case first = <-w.queue:
			case <-w.stop:
				select {
				case first = <-w.queue:
				default:
					return
				}
			}
		}
		batch := []*QueuedWrite{first}
		bytes := first.bytes
		// Writes queued during the previous commit join this one. A positive
		// BatchWait also waits that long for more.
		var timer *time.Timer
		var expired <-chan time.Time
		if wait := w.cfg.Limits.BatchWait; wait > 0 {
			timer = time.NewTimer(wait)
			expired = timer.C
		}
	collect:
		for len(batch) < w.cfg.Limits.MaxBatchOperations {
			var next *QueuedWrite
			select {
			case next = <-w.queue:
			default:
				if timer == nil {
					break collect
				}
				select {
				case next = <-w.queue:
				case <-expired:
					break collect
				case <-w.stop:
					break collect
				}
			}
			if next.bytes > w.cfg.Limits.MaxBatchBytes-bytes || !slices.Equal(next.members, first.members) {
				carry = next
				break collect
			}
			batch = append(batch, next)
			bytes += next.bytes
		}
		if timer != nil {
			timer.Stop()
		}
		for _, m := range first.members {
			m.mu.Lock()
		}
		w.mu.Lock()
		w.committing.Store(time.Now().UnixNano())
		w.holdMu.Lock()
		held := w.held
		w.held = nil
		w.holdMu.Unlock()
		if held != nil {
			<-held
		}
		outcomes := w.applyBatch(batch)
		w.committing.Store(0)
		// Release admission before the signal: WaitIdle reads the pending
		// count and the change channel together under admitMu.
		w.release(batch)
		w.Signal()
		for i, q := range batch {
			q.reply <- outcomes[i]
		}
		w.mu.Unlock()
		for _, m := range first.members {
			m.mu.Unlock()
		}
	}
}

func (w *Writer) applyBatch(batch []*QueuedWrite) []writeOutcome {
	outcomes := make([]writeOutcome, len(batch))
	if members := batch[0].members; members != nil {
		// Nothing has begun: a refusal leaves every writer healthy.
		if err := w.spanMembers(members); err != nil {
			for i := range outcomes {
				outcomes[i] = writeOutcome{err: err}
			}
			return outcomes
		}
	}
	err := w.failed
	for attempt := 0; err == nil; attempt++ {
		clear(outcomes)
		var clean bool
		if clean, err = w.tryBatch(batch, outcomes); err == nil {
			w.finishCommit(outcomes)
			for _, o := range outcomes {
				if o.replay && o.err == nil {
					w.metrics.Replayed.Add(1)
				}
			}
			return outcomes
		}
		// CWAL can refuse the first mutation after BEGIN succeeds.
		// Only a cleanly aborted batch is safe to retry on this handle.
		if !clean {
			w.fail(err)
			break
		}
		if ZovaStatus(err) == zova.StatusConflict {
			if attempt < conflictRetries {
				w.metrics.ConflictRetries.Add(1)
				err = nil
				continue
			}
			w.metrics.Conflicts.Add(1)
		}
		switch ZovaStatus(err) {
		case zova.StatusReplicationBackpressure, zova.StatusTrackingBackpressure, zova.StatusBusy, zova.StatusConflict:
			// Nothing committed: each request may be retried unchanged.
			for i := range outcomes {
				outcomes[i] = writeOutcome{err: err}
			}
			return outcomes
		}
		w.fail(err)
	}
	for i := range outcomes {
		outcomes[i] = writeOutcome{err: errors.Join(jlite.ErrWriterFailed, err)}
	}
	return outcomes
}

// tryBatch commits one batch in a transaction declaring the footprint of the
// members it writes, so writers of other members are not excluded. clean reports
// that no transaction remains open on the handle.
func (w *Writer) tryBatch(batch []*QueuedWrite, outcomes []writeOutcome) (clean bool, err error) {
	if err = w.db.BeginPreparable(w.scope); err != nil {
		return true, err
	}
	if err = w.mutateBatch(batch, outcomes); err == nil {
		err = w.db.Commit()
	}
	if err == nil {
		return true, nil
	}
	rollback := w.db.Rollback()
	return rollback == nil, errors.Join(err, rollback)
}

// ZovaStatus returns the status of a Zova error in err's chain, or StatusOK.
func ZovaStatus(err error) zova.Status {
	var ze *zova.Error
	if errors.As(err, &ze) {
		return ze.Status
	}
	return zova.StatusOK
}

// rejectsRequest reports errors that reject one request and leave the rest
// of its batch to commit.
func rejectsRequest(err error) bool {
	return errors.Is(err, jlite.ErrRowExists) || errors.Is(err, jlite.ErrRowNotFound) || errors.Is(err, jlite.ErrInvalidRequest)
}

// applyRequest applies one request's mutations. A request with row or store
// mutations runs in a savepoint, so a rejected one leaves no change in any
// member.
func (w *Writer) applyRequest(r jlite.WriteRequest) (rejected, err error) {
	rejectable := rejectable(r)
	if rejectable {
		if err = w.db.Savepoint("jlite_request"); err != nil {
			return nil, err
		}
	}
	for _, m := range r.Mutations {
		if err = w.apply(m); err != nil {
			if !rejectable || !rejectsRequest(err) {
				return nil, err
			}
			rejected = err
			if err = w.db.RollbackToSavepoint("jlite_request"); err != nil {
				return nil, err
			}
			break
		}
	}
	if rejectable {
		err = w.db.ReleaseSavepoint("jlite_request")
	}
	return rejected, err
}

func (w *Writer) mutateBatch(batch []*QueuedWrite, outcomes []writeOutcome) error {
	sequence, err := w.sequence(w.store)
	if err != nil {
		return err
	}
	initial, room := sequence, jlite.MaxSequence-sequence
	// The other members of a spanning batch advance with the home member.
	others := make([]uint64, len(w.members))
	for i, m := range w.members {
		if i == 0 {
			continue
		}
		if others[i], err = w.sequence(m.store); err != nil {
			return err
		}
		room = min(room, jlite.MaxSequence-others[i])
	}
	for i, q := range batch {
		r := q.request
		stored, found, err := w.findStoredWrite(r)
		if err != nil {
			return err
		}
		if found {
			outcomes[i].result, outcomes[i].err = jlite.RetryResult(r, stored, w.cfg.Limits)
			outcomes[i].replay = true
			continue
		}
		if r.RequestEpoch != sequence/jlite.RequestWindow {
			outcomes[i].err = jlite.ErrRequestEpoch
			continue
		}
		if sequence-initial == room {
			outcomes[i].err = jlite.ErrSequenceExhausted
			continue
		}
		rejected, err := w.applyRequest(r)
		if err != nil {
			return err
		}
		if rejected != nil {
			outcomes[i].err = rejected
			continue
		}
		if err := w.exec("INSERT INTO "+ledger(w.store, "jlite_requests")+" VALUES(?,?,?)", requestKey(r), q.fingerprint, int64(sequence+1)); err != nil {
			return err
		}
		sequence++
		outcomes[i].result = jlite.WriteResult{Namespace: w.namespace, Sequence: sequence}
	}
	if initial == sequence {
		return nil
	}
	for i := 1; i < len(w.members); i++ {
		if err := w.advanceSequence(w.members[i].store, others[i]+sequence-initial); err != nil {
			return err
		}
	}
	return w.advanceSequence(w.store, sequence)
}

// advanceSequence moves the ledger of the member store names, nil for main,
// to sequence and drops the results that leave its request window.
func (w *Writer) advanceSequence(store *jlite.StoreSpec, sequence uint64) error {
	if sequence > jlite.RequestWindow {
		if err := w.exec("DELETE FROM "+ledger(store, "jlite_requests")+" WHERE sequence<=?", int64(sequence-jlite.RequestWindow)); err != nil {
			return err
		}
	}
	progress := "jlite_state"
	if store != nil {
		progress = ledger(store, "jlite_progress")
	}
	return w.exec("UPDATE "+progress+" SET sequence=? WHERE singleton=1", int64(sequence))
}

// ledger names a bookkeeping table of the member store names, nil for main.
func ledger(store *jlite.StoreSpec, table string) string {
	if store == nil {
		return table
	}
	return StoreSchema(*store) + "." + table
}

// Get reads a record or row and its applied position in one SQL snapshot,
// on a read-only handle. It never waits for the batch writer.
func (w *Writer) Get(r jlite.ReadRequest) (result jlite.ReadResult, err error) {
	if r.Namespace != w.namespace {
		return result, jlite.ErrUnknownNamespace
	}
	if err := w.cfg.ValidateRead(r); err != nil {
		return result, err
	}
	err = w.read(func(db *zova.DB) error {
		if r.CommitToken != "" {
			target, err := DecodeToken(r.CommitToken)
			if err != nil {
				return err
			}
			token, err := db.CommitToken()
			if err != nil {
				return TokenError(err)
			}
			pos, err := token.Position()
			if err != nil {
				return err
			}
			if pos.HistoryID != target.HistoryID {
				return jlite.ErrObsoleteHistory
			}
			if pos.K < target.K {
				return jlite.ErrNotApplied
			}
		}
		result, err = ReadLocal(db, w.LiveSchema(), r, w.cfg.Limits)
		return err
	})
	return result, err
}

// read runs fn on a checked-out read-only handle. The pool opens on first
// use, after setup that needs the set's only handle, such as enabling
// replication, is done.
func (w *Writer) read(fn func(*zova.DB) error) error {
	w.readMu.RLock()
	opened := w.readers != nil || w.readClosed
	w.readMu.RUnlock()
	if !opened {
		w.readMu.Lock()
		var err error
		if w.readers == nil && !w.readClosed {
			w.readers, err = zova.OpenPool(w.path, zova.PoolOptions{ReadOnly: true})
		}
		w.readMu.Unlock()
		if err != nil {
			return err
		}
	}
	w.readMu.RLock()
	defer w.readMu.RUnlock()
	if w.readClosed {
		return jlite.ErrWriterClosed
	}
	return WithReader(w.readers, fn)
}

// WithReader runs fn on a handle checked out of pool.
func WithReader(pool *zova.Pool, fn func(*zova.DB) error) error {
	db, err := pool.Reader(context.Background())
	if err != nil {
		return err
	}
	return errors.Join(fn(db), db.Close())
}

// ReadLocal serves a read that ValidateRead admitted. known is the schema
// the caller last saw; a table read uses the one its snapshot holds.
func ReadLocal(db *zova.DB, known NamespaceSchema, r jlite.ReadRequest, l jlite.Limits) (jlite.ReadResult, error) {
	if st := ReadMember(r); st.Role != "" && !slices.Contains(known.Stores, st) {
		return jlite.ReadResult{}, fmt.Errorf("%w: unknown %s store %q", jlite.ErrInvalidRequest, st.Role, st.Name)
	}
	switch {
	case r.Object != "":
		return readObject(db, r, l)
	case r.Collection != "":
		return readVector(db, r)
	case r.Graph != "":
		return readGraph(db, r)
	case r.Table == "":
		return readRecord(db, r)
	}
	return readTable(db, known, r, l)
}

// readTable reads rows and the schema that names them in one read
// transaction, so a schema change committing meanwhile cannot split them.
func readTable(db *zova.DB, known NamespaceSchema, r jlite.ReadRequest, l jlite.Limits) (result jlite.ReadResult, err error) {
	if err = db.Begin(); err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, db.Rollback()) }()
	state, err := ReadState(db)
	if err != nil {
		return result, err
	}
	s := known
	if state.Schema != known.raw {
		if s, err = ParseSchema(state.Schema); err != nil {
			return result, err
		}
	}
	t, ok := s.Table(r.Table)
	if !ok {
		return result, fmt.Errorf("%w: unknown table %q", jlite.ErrInvalidRequest, r.Table)
	}
	if r.Limit != 0 {
		return queryRows(db, t, r, l)
	}
	return readRow(db, t, r)
}

func readRecord(db *zova.DB, r jlite.ReadRequest) (result jlite.ReadResult, err error) {
	s, err := PrepareSQL(db, `SELECT s.sequence,r.value,r.key IS NOT NULL FROM jlite_state s LEFT JOIN jlite_records r ON r.key=? WHERE s.singleton=1`, r.Key)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil {
		return result, err
	}
	if step != zova.StepRow {
		return result, jlite.ErrIdentityMismatch
	}
	seq, err := s.ColumnInt64(0)
	if err != nil {
		return result, err
	}
	found, err := s.ColumnInt64(2)
	if err != nil {
		return result, err
	}
	result.AppliedSequence, result.Found = uint64(seq), found == 1
	if result.Found {
		result.Value, _, err = s.ColumnBlob(1)
	}
	return result, err
}

// State returns durable progress and bounded in-memory admission usage.
func (w *Writer) State() (WriterState, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.available(); err != nil {
		return WriterState{}, err
	}
	s, err := ReadState(w.db)
	w.admitMu.Lock()
	s.PendingOperations, s.PendingBytes = w.pendingCount, w.pendingBytes
	w.admitMu.Unlock()
	return s, err
}

// Finish outside the transaction, still under the writer lock. A retry may
// get a later covering cut. It never reapplies a retained request.
func (w *Writer) finishCommit(out []writeOutcome) {
	var encoded string
	var err error
	if w.managed {
		var token zova.CommitToken
		token, err = w.db.CommitToken()
		if err == nil {
			encoded = base64.RawURLEncoding.EncodeToString(token[:])
		} else {
			err = errors.Join(jlite.ErrTokenUnavailable, TokenError(err))
		}
	}
	for i := range out {
		if out[i].err != nil {
			continue
		}
		out[i].result.Acknowledged = "local"
		out[i].result.CommitToken = encoded
		out[i].err = err
	}
}

// WaitIdle waits until neither the writer nor its stores hold an admitted
// write, failing when the writer does.
func (w *Writer) WaitIdle(ctx context.Context) error {
	for {
		w.admitMu.Lock()
		pending, changed, err := w.pendingCount, w.Changes(), w.available()
		w.admitMu.Unlock()
		if err != nil {
			return err
		}
		if pending == 0 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
	for _, c := range w.storeWriters() {
		if err := c.WaitIdle(ctx); err != nil {
			return err
		}
	}
	return nil
}

// rejectable reports whether a mutation of r can be rejected after earlier
// ones applied: rows and stores check their contents, keyed records don't.
func rejectable(r jlite.WriteRequest) bool {
	for _, m := range r.Mutations {
		if m.Table != "" || m.Member().Role != "" {
			return true
		}
	}
	return false
}
