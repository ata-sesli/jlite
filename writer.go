package jlite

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
)

var (
	ErrSequenceExhausted = errors.New("namespace sequence exhausted")
	ErrWriterClosed      = errors.New("writer is closed")
	ErrWriterFailed      = errors.New("writer failed; close and reopen before retrying")
	ErrWriterBusy        = errors.New("database already has a writer")
	ErrAdmissionFull     = errors.New("writer admission capacity exhausted")
	ErrIdentityMismatch  = errors.New("database identity or state does not match")
)

// WriterOptions bounds admitted work, including in-flight batches.
type WriterOptions struct {
	MaxPendingOperations int
	MaxPendingBytes      int
	// metrics is the runtime's registry; a standalone writer gets its own.
	metrics *metrics
}

// DefaultWriterOptions returns explicit bounded capacities.
func DefaultWriterOptions() WriterOptions {
	return WriterOptions{MaxPendingOperations: 1024, MaxPendingBytes: 4 << 20}
}

// Writer owns one namespace database, its admission queue and the batching
// writer of the main member. Each store written gets a writer of its own, on
// its own handle with its own request ledger, that commits concurrently with
// main. Transaction calls are serialized on each write handle; reads use
// read-only handles and never wait for a batch.
type Writer struct {
	txHeld  bool
	managed bool
	mu      sync.Mutex
	db      *zova.DB
	lock    *os.File
	path    string
	cfg     Config
	// schema is written under mu and schemaMu, and read under either.
	schema   namespaceSchema
	schemaMu sync.RWMutex
	// trackingRevision counts schema changes and the native tracking they
	// dropped; the change publisher reconciles tracking when it moves.
	trackingRevisions atomic.Uint64
	scope             zova.PreparableScope
	namespace         string
	options           WriterOptions
	queue             chan *queuedWrite
	stop              chan struct{}
	done              chan struct{}
	closing           bool
	draining          bool
	failed            error
	closeErr          error
	pendingCount      int
	pendingBytes      int

	// changed fires on each commit of main or a store.
	changed broadcast

	// readMu guards the reader pool: readers hold it shared while a handle
	// is checked out, so Close waits for them before closing the pool.
	readMu     sync.RWMutex
	readers    *zova.Pool
	readClosed bool

	// A store writer has a parent, the main member's writer, and writes
	// only its store. Lock order: parent mu, storeMu, store writer mu.
	parent  *Writer
	store   *StoreSpec
	objects *zova.ObjectStoreView
	vectors *zova.VectorStoreView
	graphs  *zova.GraphStoreView
	storeMu sync.Mutex
	stores  map[StoreSpec]*Writer
}

// conflictRetries bounds whole-batch retries after StatusConflict. A declared
// footprint never conflicts; the retry covers handles that commit optimistically.
const conflictRetries = 3

type writeOutcome struct {
	result WriteResult
	err    error
	// replay reports an answer from the request ledger.
	replay bool
}
type queuedWrite struct {
	request WriteRequest
	bytes   int
	reply   chan writeOutcome
}

// OpenWriter creates or reopens a local owner database using Zova CWAL.
// Its advisory lock coordinates jlite writers on Unix, not distributed owners
// or programs bypassing jlite. It never changes persisted ownership.
func OpenWriter(path, namespace string, cfg Config, options WriterOptions) (*Writer, error) {
	return openWriter(path, namespace, cfg, options, false)
}

func openWriter(path, namespace string, cfg Config, options WriterOptions, managed bool) (*Writer, error) {
	if options.metrics == nil {
		options.metrics = &metrics{}
	}
	a, err := cfg.assignment(namespace)
	if err != nil {
		return nil, err
	}
	if a.Owner != cfg.NodeID {
		return nil, ErrNotOwner
	}
	if options.MaxPendingOperations <= 0 || options.MaxPendingBytes < cfg.Limits.MaxRequestBytes {
		return nil, fmt.Errorf("%w: invalid writer capacities", ErrInvalidConfig)
	}
	if !managed && (len(a.Replicas) != 0 || cfg.ClusterID != "") {
		return nil, ErrReplicationUnavailable
	}
	cfg = cfg.normalized()
	db, lock, absolute, schema, err := openWriterDB(path, namespace, cfg, a.schema(), a.Restore)
	if err != nil {
		return nil, err
	}
	if !managed {
		status, err := db.ReplicationStatus()
		if status.Enabled {
			err = ErrReplicationUnavailable
		}
		if err != nil {
			return nil, errors.Join(err, db.Close(), lock.Close())
		}
	}
	if err = db.Exec("CREATE INDEX IF NOT EXISTS jlite_requests_sequence ON jlite_requests(sequence)"); err != nil {
		return nil, errors.Join(err, db.Close(), lock.Close())
	}
	w := &Writer{managed: managed, db: db, lock: lock, path: absolute, cfg: cfg, schema: schema, namespace: namespace, options: options,
		scope: zova.PreparableScope{Writes: []zova.PreparedMember{zova.PreparedMain}},
		queue: make(chan *queuedWrite, options.MaxPendingOperations), stop: make(chan struct{}), done: make(chan struct{})}
	go w.run()
	return w, nil
}

// Write returns only after local commit, or an error. Cancellation after
// admission leaves the outcome unknown: retry the same request ID and payload.
// The caller must not modify input bytes concurrently with this call.
func (w *Writer) Write(ctx context.Context, r WriteRequest) (WriteResult, error) {
	q, err := w.admit(ctx, r)
	if err != nil {
		return WriteResult{}, err
	}
	select {
	case reply := <-q.reply:
		return reply.result, reply.err
	case <-ctx.Done():
		return WriteResult{}, ctx.Err()
	}
}

func (w *Writer) admit(ctx context.Context, r WriteRequest) (*queuedWrite, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.Namespace != w.namespace {
		return nil, ErrUnknownNamespace
	}
	if st, ok := r.store(); ok && w.parent == nil {
		c, err := w.storeWriter(st)
		if err != nil {
			return nil, err
		}
		return c.admit(ctx, r)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.available(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !w.managed && r.OwnershipEpoch != 0 && r.OwnershipEpoch != OwnershipEpoch {
		return nil, ErrOwnershipEpoch
	}
	if w.txHeld {
		return nil, errTxHeld
	}
	if w.draining {
		return nil, ErrDraining
	}
	if w.pendingCount >= w.options.MaxPendingOperations {
		return nil, ErrAdmissionFull
	}
	if err := r.Validate(w.cfg.Limits); err != nil {
		return nil, err
	}
	if err := w.schema.checkMutations(r.Mutations); err != nil {
		return nil, err
	}
	wire, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	if len(wire) > w.cfg.Limits.MaxRequestBytes {
		return nil, ErrInvalidRequest
	}
	if len(wire) > w.options.MaxPendingBytes-w.pendingBytes {
		return nil, ErrAdmissionFull
	}
	r = r.normalized()
	q := &queuedWrite{request: r, bytes: len(wire), reply: make(chan writeOutcome, 1)}
	w.pendingCount++
	w.pendingBytes += q.bytes
	w.queue <- q
	return q, nil
}

func (w *Writer) available() error {
	if w.closing {
		return ErrWriterClosed
	}
	if w.failed != nil {
		return errors.Join(ErrWriterFailed, w.failed)
	}
	return nil
}

// locked runs fn on the handle while holding the writer lock, which
// excludes commits.
func (w *Writer) locked(fn func(db *zova.DB) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return fn(w.db)
}

// serving runs fn like locked, with the schema, if the writer is available.
func (w *Writer) serving(fn func(db *zova.DB, schema namespaceSchema) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.available(); err != nil {
		return err
	}
	return fn(w.db, w.schema)
}

// token returns the token of the writer's last commit.
func (w *Writer) token() (string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return writerToken(w.db)
}

// txHeldLocked reports whether a prepared distributed transaction holds
// main. The caller holds the writer lock through locked or serving.
func (w *Writer) txHeldLocked() bool { return w.txHeld }

// setTxHeldLocked records whether a prepared transaction holds main. The
// caller holds the writer lock.
func (w *Writer) setTxHeldLocked(held bool) { w.txHeld = held }

// setTxHeld records under the lock that a prepared transaction holds main.
func (w *Writer) setTxHeld(held bool) {
	w.mu.Lock()
	w.txHeld = held
	w.mu.Unlock()
}

// busyLocked reports a draining writer or one with queued writes. The
// caller holds the writer lock.
func (w *Writer) busyLocked() bool { return w.draining || w.pendingCount != 0 }

// drain refuses new writes to main and its stores; queued writes still run.
func (w *Writer) drain() {
	w.mu.Lock()
	w.setDraining()
	w.mu.Unlock()
}

// writerStatus is the writer's part of a node's status.
type writerStatus struct {
	State             WriterState
	Replication       zova.ReplicationStatus
	Stores            []StoreProgress
	SchemaVersion     uint64
	Draining          bool
	PendingOperations int
	PendingBytes      int
	// Failed joins the failures of main and its stores.
	Failed error
}

// status samples the writer under its lock; replication adds Zova's
// replication status. Fields are filled even when err is set.
func (w *Writer) status(replication bool) (s writerStatus, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	s.State, err = readWriterState(w.db)
	if replication && err == nil {
		s.Replication, err = w.db.ReplicationStatus()
	}
	if err == nil {
		s.Stores, err = storeProgress(w.db, w.schema)
	}
	s.SchemaVersion, s.Draining = w.schema.Version, w.draining
	s.PendingOperations, s.PendingBytes, s.Failed = w.pendingCount, w.pendingBytes, w.failed
	for _, c := range w.storeWriters() {
		c.mu.Lock()
		s.PendingOperations += c.pendingCount
		s.PendingBytes += c.pendingBytes
		s.Failed = errors.Join(s.Failed, c.failed)
		c.mu.Unlock()
	}
	return s, err
}

// stopped is closed once the writer stops admitting writes.
func (w *Writer) stopped() <-chan struct{} { return w.stop }

// quiesce stops admission and waits for accepted work to finish; Close
// still releases the handle.
func (w *Writer) quiesce() {
	w.stopAdmission()
	<-w.done
}

// dataPath is the absolute path of the main member.
func (w *Writer) dataPath() string { return w.path }

// name is the writer's namespace.
func (w *Writer) name() string { return w.namespace }

func (w *Writer) stopAdmission() {
	w.mu.Lock()
	if !w.closing {
		w.closing = true
		close(w.stop)
	}
	for _, c := range w.storeWriters() {
		c.stopAdmission()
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

// signal wakes readers waiting for a later commit.
func (w *Writer) signal() {
	if w.parent != nil {
		w.parent.signal()
		return
	}
	w.changed.fire()
}

// changes returns a channel closed by the next commit. Capture it before
// reading so an intervening commit can never leave a waiter asleep.
func (w *Writer) changes() <-chan struct{} {
	if w.parent != nil {
		return w.parent.changes()
	}
	return w.changed.wait()
}

func (w *Writer) run() {
	defer close(w.done)
	var carry *queuedWrite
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
		batch := []*queuedWrite{first}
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
			var next *queuedWrite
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
			if next.bytes > w.cfg.Limits.MaxBatchBytes-bytes {
				carry = next
				break collect
			}
			batch = append(batch, next)
			bytes += next.bytes
		}
		if timer != nil {
			timer.Stop()
		}
		w.mu.Lock()
		outcomes := w.applyBatch(batch)
		w.signal()
		for i, q := range batch {
			w.pendingCount--
			w.pendingBytes -= q.bytes
			q.reply <- outcomes[i]
		}
		w.mu.Unlock()
	}
}

func (w *Writer) applyBatch(batch []*queuedWrite) []writeOutcome {
	outcomes := make([]writeOutcome, len(batch))
	err := w.failed
	for attempt := 0; err == nil; attempt++ {
		clear(outcomes)
		var clean bool
		if clean, err = w.tryBatch(batch, outcomes); err == nil {
			w.finishCommit(outcomes)
			for _, o := range outcomes {
				if o.replay && o.err == nil {
					w.options.metrics.replayed.Add(1)
				}
			}
			return outcomes
		}
		// CWAL can refuse the first mutation after BEGIN succeeds.
		// Only a cleanly aborted batch is safe to retry on this handle.
		if !clean {
			w.failed = err
			break
		}
		if zovaStatus(err) == zova.StatusConflict {
			if attempt < conflictRetries {
				w.options.metrics.conflictRetries.Add(1)
				err = nil
				continue
			}
			w.options.metrics.conflicts.Add(1)
		}
		switch zovaStatus(err) {
		case zova.StatusReplicationBackpressure, zova.StatusTrackingBackpressure, zova.StatusBusy, zova.StatusConflict:
			// Nothing committed: each request may be retried unchanged.
			for i := range outcomes {
				outcomes[i] = writeOutcome{err: err}
			}
			return outcomes
		}
		w.failed = err
	}
	for i := range outcomes {
		outcomes[i] = writeOutcome{err: errors.Join(ErrWriterFailed, err)}
	}
	return outcomes
}

// tryBatch commits one batch in a transaction declaring the writer's member
// footprint, so writers of other members are not excluded. clean reports
// that no transaction remains open on the handle.
func (w *Writer) tryBatch(batch []*queuedWrite, outcomes []writeOutcome) (clean bool, err error) {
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

func zovaStatus(err error) zova.Status {
	var ze *zova.Error
	if errors.As(err, &ze) {
		return ze.Status
	}
	return zova.StatusOK
}

// rejectsRequest reports errors that reject one request and leave the rest
// of its batch to commit.
func rejectsRequest(err error) bool {
	return errors.Is(err, ErrRowExists) || errors.Is(err, ErrRowNotFound) || errors.Is(err, ErrInvalidRequest)
}

// applyRequest applies one request's mutations. A request with row or
// object mutations runs in a savepoint, so a rejected one leaves no change.
func (w *Writer) applyRequest(r WriteRequest) (rejected, err error) {
	relational := r.relational() || w.store != nil
	if relational {
		if err = w.db.Savepoint("jlite_request"); err != nil {
			return nil, err
		}
	}
	for _, m := range r.Mutations {
		if w.store != nil {
			err = w.applyStore(m)
		} else {
			err = applyMutation(w.db, w.schema, m)
		}
		if err != nil {
			if !relational || !rejectsRequest(err) {
				return nil, err
			}
			rejected = err
			if err = w.db.RollbackToSavepoint("jlite_request"); err != nil {
				return nil, err
			}
			break
		}
	}
	if relational {
		err = w.db.ReleaseSavepoint("jlite_request")
	}
	return rejected, err
}

func (w *Writer) mutateBatch(batch []*queuedWrite, outcomes []writeOutcome) error {
	var state WriterState
	var err error
	if w.store == nil {
		state, err = readWriterState(w.db)
	} else {
		state.Sequence, err = memberSequence(w.db, *w.store)
	}
	if err != nil {
		return err
	}
	initial := state.Sequence
	for i, q := range batch {
		r := q.request
		stored, found, err := findStoredWrite(w.db, w.ledger("jlite_requests"), r)
		if err != nil {
			return err
		}
		if found {
			outcomes[i].result, outcomes[i].err = RetryResult(r, stored, w.cfg.Limits)
			outcomes[i].replay = true
			continue
		}
		if r.RequestEpoch != state.Sequence/RequestWindow {
			outcomes[i].err = ErrRequestEpoch
			continue
		}
		if state.Sequence == maxSequence {
			outcomes[i].err = ErrSequenceExhausted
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
		fingerprint, err := r.Fingerprint(w.cfg.Limits)
		if err != nil {
			return err
		}
		seq := int64(state.Sequence + 1)
		if err := executeSQL(w.db, "INSERT INTO "+w.ledger("jlite_requests")+" VALUES(?,?,?)", r.requestKey(), fingerprint, seq); err != nil {
			return err
		}
		state.Sequence++
		outcomes[i].result = WriteResult{Namespace: w.namespace, Sequence: state.Sequence}
	}
	if initial == state.Sequence {
		return nil
	}
	return w.advanceSequence(state.Sequence)
}

func (w *Writer) advanceSequence(sequence uint64) error {
	if sequence > RequestWindow {
		if err := executeSQL(w.db, "DELETE FROM "+w.ledger("jlite_requests")+" WHERE sequence<=?", int64(sequence-RequestWindow)); err != nil {
			return err
		}
	}
	progress := "jlite_state"
	if w.store != nil {
		progress = w.ledger("jlite_progress")
	}
	return executeSQL(w.db, "UPDATE "+progress+" SET sequence=? WHERE singleton=1", int64(sequence))
}

// ledger names a bookkeeping table of the member this writer writes.
func (w *Writer) ledger(table string) string {
	if w.store == nil {
		return table
	}
	return storeSchema(*w.store) + "." + table
}

// Get reads a record or row and its applied position in one SQL snapshot,
// on a read-only handle. It never waits for the batch writer.
func (w *Writer) Get(r ReadRequest) (result ReadResult, err error) {
	if r.Namespace != w.namespace {
		return result, ErrUnknownNamespace
	}
	if err := w.cfg.ValidateRead(r); err != nil {
		return result, err
	}
	err = w.read(func(db *zova.DB) error {
		if r.CommitToken != "" {
			target, err := decodeToken(r.CommitToken)
			if err != nil {
				return err
			}
			token, err := db.CommitToken()
			if err != nil {
				return tokenError(err)
			}
			pos, err := token.Position()
			if err != nil {
				return err
			}
			if pos.HistoryID != target.HistoryID {
				return ErrObsoleteHistory
			}
			if pos.K < target.K {
				return ErrNotApplied
			}
		}
		result, err = readLocal(db, w.liveSchema(), r, w.cfg.Limits)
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
		return ErrWriterClosed
	}
	return withReader(w.readers, fn)
}

// withReader runs fn on a handle checked out of pool.
func withReader(pool *zova.Pool, fn func(*zova.DB) error) error {
	db, err := pool.Reader(context.Background())
	if err != nil {
		return err
	}
	return errors.Join(fn(db), db.Close())
}

// readLocal serves a read that ValidateRead admitted. known is the schema
// the caller last saw; a table read uses the one its snapshot holds.
func readLocal(db *zova.DB, known namespaceSchema, r ReadRequest, l Limits) (ReadResult, error) {
	if st := r.member(); st.Role != "" && !slices.Contains(known.Stores, st) {
		return ReadResult{}, fmt.Errorf("%w: unknown %s store %q", ErrInvalidRequest, st.Role, st.Name)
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
func readTable(db *zova.DB, known namespaceSchema, r ReadRequest, l Limits) (result ReadResult, err error) {
	if err = db.Begin(); err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, db.Rollback()) }()
	state, err := readWriterState(db)
	if err != nil {
		return result, err
	}
	s := known
	if state.schema != known.raw {
		if s, err = parseSchema(state.schema); err != nil {
			return result, err
		}
	}
	t, ok := s.table(r.Table)
	if !ok {
		return result, fmt.Errorf("%w: unknown table %q", ErrInvalidRequest, r.Table)
	}
	if r.Limit != 0 {
		return queryRows(db, t, r, l)
	}
	return readRow(db, t, r)
}

func readRecord(db *zova.DB, r ReadRequest) (result ReadResult, err error) {
	s, err := prepareSQL(db, `SELECT s.sequence,r.value,r.key IS NOT NULL FROM jlite_state s LEFT JOIN jlite_records r ON r.key=? WHERE s.singleton=1`, r.Key)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil {
		return result, err
	}
	if step != zova.StepRow {
		return result, ErrIdentityMismatch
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
	s, err := readWriterState(w.db)
	s.PendingOperations, s.PendingBytes = w.pendingCount, w.pendingBytes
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
			err = errors.Join(ErrTokenUnavailable, tokenError(err))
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

func (w *Writer) waitIdle(ctx context.Context) error {
	for {
		w.mu.Lock()
		pending, changed, err := w.pendingCount, w.changes(), w.available()
		w.mu.Unlock()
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
		if err := c.waitIdle(ctx); err != nil {
			return err
		}
	}
	return nil
}
