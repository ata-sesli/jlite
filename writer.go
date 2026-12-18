package jlite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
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
}

// DefaultWriterOptions returns explicit bounded capacities.
func DefaultWriterOptions() WriterOptions {
	return WriterOptions{MaxPendingOperations: 1024, MaxPendingBytes: 4 << 20}
}

// Writer owns one namespace database, its admission queue and batch worker.
// All transaction calls and local reads are serialized on this handle.
type Writer struct {
	txHeld       bool
	managed      bool
	mu           sync.Mutex
	db           *zova.DB
	lock         *os.File
	cfg          Config
	namespace    string
	options      WriterOptions
	queue        chan *queuedWrite
	stop         chan struct{}
	done         chan struct{}
	closing      bool
	draining     bool
	failed       error
	closeErr     error
	pendingCount int
	pendingBytes int
	changed      chan struct{}
}

type writeOutcome struct {
	result WriteResult
	err    error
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
	db, lock, err := openWriterDB(path, namespace, cfg)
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
	w := &Writer{managed: managed, db: db, lock: lock, cfg: cfg, namespace: namespace, options: options,
		queue: make(chan *queuedWrite, options.MaxPendingOperations), stop: make(chan struct{}), done: make(chan struct{}), changed: make(chan struct{})}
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

func (w *Writer) stopAdmission() {
	w.mu.Lock()
	if !w.closing {
		w.closing = true
		close(w.stop)
	}
	w.mu.Unlock()
}

// Close stops admission, drains accepted work and closes the database and lock.
// It is safe to call more than once. No goroutine remains owned by the writer.
func (w *Writer) Close() error {
	w.stopAdmission()
	<-w.done
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.db != nil {
		w.closeErr = errors.Join(w.db.Close(), w.lock.Close())
		w.db, w.lock = nil, nil
	}
	return w.closeErr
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
		timer := time.NewTimer(w.cfg.Limits.BatchWait)
	collect:
		for len(batch) < w.cfg.Limits.MaxBatchOperations {
			select {
			case next := <-w.queue:
				if next.bytes > w.cfg.Limits.MaxBatchBytes-bytes {
					carry = next
					break collect
				}
				batch = append(batch, next)
				bytes += next.bytes
			case <-timer.C:
				break collect
			case <-w.stop:
				break collect
			}
		}
		timer.Stop()
		w.mu.Lock()
		outcomes := w.applyBatch(batch)
		close(w.changed)
		w.changed = make(chan struct{})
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
	var err error
	if w.failed != nil {
		err = w.failed
	} else {
		err = w.db.BeginImmediate()
	}
	began := err == nil
	if began {
		err = w.mutateBatch(batch, outcomes)
	}
	if err == nil {
		err = w.db.Commit()
	}
	if err == nil {
		w.finishCommit(outcomes)
		return outcomes
	}
	if w.failed == nil {
		var rollback error
		if began {
			rollback = w.db.Rollback()
		}
		// CWAL can refuse the first mutation after BEGIN succeeds.
		// Only a cleanly aborted batch is safe to retry on this handle.
		var ze *zova.Error
		if rollback == nil && errors.As(err, &ze) && ze.Status == zova.StatusReplicationBackpressure {
			for i := range outcomes {
				outcomes[i] = writeOutcome{err: err}
			}
			return outcomes
		}
		err = errors.Join(err, rollback)
		w.failed = err
	}
	for i := range outcomes {
		outcomes[i] = writeOutcome{err: errors.Join(ErrWriterFailed, err)}
	}
	return outcomes
}

func (w *Writer) mutateBatch(batch []*queuedWrite, outcomes []writeOutcome) error {
	state, err := readWriterState(w.db)
	if err != nil {
		return err
	}
	initial := state.Sequence
	for i, q := range batch {
		r := q.request
		stored, found, err := findStoredWrite(w.db, r)
		if err != nil {
			return err
		}
		if found {
			outcomes[i].result, outcomes[i].err = RetryResult(r, stored, w.cfg.Limits)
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
		for _, m := range r.Mutations {
			if err := applyMutation(w.db, m); err != nil {
				return err
			}
		}
		fingerprint, err := r.Fingerprint(w.cfg.Limits)
		if err != nil {
			return err
		}
		seq := int64(state.Sequence + 1)
		if err := executeSQL(w.db, "INSERT INTO jlite_requests VALUES(?,?,?)", r.requestKey(), fingerprint, seq); err != nil {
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
		if err := executeSQL(w.db, "DELETE FROM jlite_requests WHERE sequence<=?", int64(sequence-RequestWindow)); err != nil {
			return err
		}
	}
	return executeSQL(w.db, "UPDATE jlite_state SET sequence=? WHERE singleton=1", int64(sequence))
}

// Get reads a record and its applied position in one SQL snapshot.
func (w *Writer) Get(r ReadRequest) (result ReadResult, err error) {
	if r.Namespace != w.namespace {
		return result, ErrUnknownNamespace
	}
	if err := w.cfg.ValidateRead(r); err != nil {
		return result, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.available(); err != nil {
		return result, err
	}
	if r.CommitToken != "" {
		target, err := decodeToken(r.CommitToken)
		if err != nil {
			return result, err
		}
		token, err := w.db.CommitToken()
		if err != nil {
			return result, tokenError(err)
		}
		pos, err := token.Position()
		if err != nil {
			return result, err
		}
		if pos.HistoryID != target.HistoryID {
			return result, ErrObsoleteHistory
		}
		if pos.K < target.K {
			return result, ErrNotApplied
		}
	}
	return readRecord(w.db, r)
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
