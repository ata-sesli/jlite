package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/testkit"
)

func openTestWriter(t *testing.T, path string, cfg jlite.Config, options jlite.WriterOptions) *Writer {
	t.Helper()
	w, err := OpenWriter(path, "project:alpha", cfg, options, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := w.Close(); err != nil {
			t.Error(err)
		}
	})
	return w
}

// queued builds a write as Admit queues it.
func queued(t *testing.T, r jlite.WriteRequest) *QueuedWrite {
	t.Helper()
	fingerprint, err := r.Fingerprint(jlite.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	return &QueuedWrite{request: r.Normalized(), fingerprint: fingerprint}
}

func TestWriterSameBatchDuplicatesAndConflicts(t *testing.T) {
	w := openTestWriter(t, filepath.Join(t.TempDir(), "batch.zova"), testkit.LocalConfig(), jlite.DefaultWriterOptions())
	r := testkit.Write()
	conflict := r.Normalized()
	conflict.Mutations[0].Value = []byte("different")
	other := r.Normalized()
	other.RequestID, other.Mutations[0].Key = "req-2", "other"
	w.mu.Lock()
	results := w.applyBatch([]*QueuedWrite{queued(t, r), queued(t, r), queued(t, conflict), queued(t, other)})
	w.mu.Unlock()
	if results[0].err != nil || results[1].err != nil || results[0].result != results[1].result ||
		!errors.Is(results[2].err, jlite.ErrRequestConflict) || results[3].err != nil || results[3].result.Sequence != 2 {
		t.Fatalf("same batch results = %+v", results)
	}
	s, err := w.State()
	if err != nil || s.Sequence != 2 {
		t.Fatalf("same-batch duplicates changed state: %+v, %v", s, err)
	}
}

func TestWriterRollsBackWholeBatchOnStorageError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rollback.zova")
	w := openTestWriter(t, path, testkit.LocalConfig(), jlite.DefaultWriterOptions())
	w.mu.Lock()
	err := w.db.Exec(`CREATE TRIGGER fail_second BEFORE INSERT ON jlite_requests WHEN NEW.sequence=2 BEGIN SELECT RAISE(ABORT,'storage failure'); END;`)
	if err != nil {
		w.mu.Unlock()
		t.Fatal(err)
	}
	r := testkit.Write()
	second := r.Normalized()
	second.RequestID, second.Mutations[0].Key = "req-2", "other"
	results := w.applyBatch([]*QueuedWrite{queued(t, r), queued(t, second)})
	w.mu.Unlock()
	for _, result := range results {
		if result.result.Sequence != 0 || !errors.Is(result.err, jlite.ErrWriterFailed) {
			t.Fatalf("rollback returned success: %+v", result)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := zova.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, table := range []string{"jlite_records", "jlite_requests"} {
		if got := testkit.QueryInt(t, db, "SELECT count(*) FROM "+table); got != 0 {
			t.Fatalf("rollback left %d %s rows", got, table)
		}
	}
	if got := testkit.QueryInt(t, db, "SELECT sequence FROM jlite_state"); got != 0 {
		t.Fatalf("rollback left sequence %d", got)
	}
}

func TestWriterRollsBackEarlierMutationsOfFailedWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "partial.zova")
	w := openTestWriter(t, path, testkit.LocalConfig(), jlite.DefaultWriterOptions())
	w.mu.Lock()
	err := w.db.Exec(`CREATE TRIGGER fail_key BEFORE INSERT ON jlite_records WHEN NEW.key='fails' BEGIN SELECT RAISE(ABORT,'storage failure'); END;`)
	w.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	r := testkit.Write()
	r.Mutations = append(r.Mutations, jlite.Mutation{Operation: jlite.Put, Key: "fails", Value: []byte("x")})
	if _, err := w.Write(context.Background(), r); !errors.Is(err, jlite.ErrWriterFailed) {
		t.Fatalf("partial write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := zova.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, table := range []string{"jlite_records", "jlite_requests"} {
		if got := testkit.QueryInt(t, db, "SELECT count(*) FROM "+table); got != 0 {
			t.Fatalf("failed write left %d %s rows", got, table)
		}
	}
}

func TestWriterCopiesConfigAndRejectsBadOptions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "copied.zova")
	cfg := testkit.LocalConfig()
	options := jlite.DefaultWriterOptions()
	options.MaxPendingOperations = 0
	if _, err := OpenWriter(path, "project:alpha", cfg, options, nil, false); !errors.Is(err, jlite.ErrInvalidConfig) {
		t.Fatalf("invalid capacity: %v", err)
	}
	w := openTestWriter(t, path, cfg, jlite.DefaultWriterOptions())
	cfg.Nodes[0] = "changed"
	cfg.Namespaces[0].Owner = "other"

	if _, err := w.Write(context.Background(), testkit.Write()); err != nil {
		t.Fatalf("writer retained caller configuration: %v", err)
	}
}

func waitPending(t *testing.T, w *Writer, count int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		s, err := w.State()
		if err != nil {
			t.Fatal(err)
		}
		if s.PendingOperations == count {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("admission did not reach expected pending count")
}

func TestWriterAdmissionCancellationAndCloseDrain(t *testing.T) {
	for _, mode := range []string{"count", "bytes"} {
		t.Run(mode, func(t *testing.T) {
			cfg := testkit.LocalConfig()
			cfg.Limits.BatchWait = time.Hour
			cfg.Limits.MaxRequestBytes = 160
			opts := jlite.DefaultWriterOptions()
			if mode == "count" {
				opts.MaxPendingOperations = 1
			} else {
				opts.MaxPendingBytes = 160
			}
			path := filepath.Join(t.TempDir(), "admission.zova")
			w := openTestWriter(t, path, cfg, opts)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			response := make(chan error, 1)
			go func() { _, err := w.Write(ctx, testkit.Write()); response <- err }()
			waitPending(t, w, 1)
			r := testkit.Write()
			r.RequestID = "req-2"
			if _, err := w.Write(context.Background(), r); !errors.Is(err, jlite.ErrAdmissionFull) {
				t.Fatalf("unbounded admission: %v", err)
			}
			cancel()
			if err := <-response; !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled response: %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := w.Write(context.Background(), testkit.Write()); !errors.Is(err, jlite.ErrWriterClosed) {
				t.Fatalf("closed writer: %v", err)
			}
			// The canceled response does not revoke an admitted write.
			cfg.Limits.BatchWait = time.Millisecond
			w = openTestWriter(t, path, cfg, opts)
			result, err := w.Write(context.Background(), testkit.Write())
			if err != nil || result.Sequence != 1 {
				t.Fatalf("lost response retry: %+v %v", result, err)
			}
			s, err := w.State()
			if err != nil || s.Sequence != 1 || s.PendingOperations != 0 || s.PendingBytes != 0 {
				t.Fatalf("drain state: %+v %v", s, err)
			}
		})
	}
}

func TestWriterBatchesRespectOperationAndByteBounds(t *testing.T) {
	for _, mode := range []string{"count", "bytes"} {
		t.Run(mode, func(t *testing.T) {
			cfg := testkit.LocalConfig()
			cfg.Limits.BatchWait = 100 * time.Millisecond
			if mode == "count" {
				cfg.Limits.MaxBatchOperations = 2
			} else {
				cfg.Limits.MaxRequestBytes = 160
				cfg.Limits.MaxBatchBytes = 260
			}
			w := openTestWriter(t, filepath.Join(t.TempDir(), "batches.zova"), cfg, jlite.DefaultWriterOptions())
			w.mu.Lock()
			err := w.db.Exec(`CREATE TABLE batch_sizes(operations INTEGER);
			CREATE TRIGGER capture_batch AFTER UPDATE OF sequence ON jlite_state WHEN NEW.sequence>OLD.sequence BEGIN
			INSERT INTO batch_sizes VALUES(NEW.sequence-OLD.sequence); END;`)
			w.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			responses := make(chan writeOutcome, 6)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			for i := range 6 {
				go func() {
					r := testkit.Write()
					r.RequestID = fmt.Sprintf("req-%d", i)
					r.Mutations[0].Key = fmt.Sprintf("key-%d", i)
					result, err := w.Write(ctx, r)
					responses <- writeOutcome{result: result, err: err}
				}()
			}
			seen := make(map[uint64]bool)
			for range 6 {
				o := <-responses
				if o.err != nil {
					t.Fatal(o.err)
				}
				if seen[o.result.Sequence] {
					t.Fatal("duplicate sequence")
				}
				seen[o.result.Sequence] = true
			}
			w.mu.Lock()
			maxOps := testkit.QueryInt(t, w.db, "SELECT max(operations) FROM batch_sizes")

			batches := testkit.QueryInt(t, w.db, "SELECT count(*) FROM batch_sizes")
			w.mu.Unlock()
			if maxOps > int64(cfg.Limits.MaxBatchOperations) || mode == "bytes" && maxOps > 2 || batches >= 6 {
				t.Fatalf("batch bounds/grouping: ops=%d transactions=%d", maxOps, batches)
			}
		})
	}
}

func TestWriterSingleHandleAndUnownedDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "single.zova")
	w := openTestWriter(t, path, testkit.LocalConfig(), jlite.DefaultWriterOptions())
	if other, err := OpenWriter(path, "project:alpha", testkit.LocalConfig(), jlite.DefaultWriterOptions(), nil, false); !errors.Is(err, jlite.ErrWriterBusy) {
		if other != nil {
			_ = other.Close()
		}
		t.Fatalf("second writer: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w = openTestWriter(t, path, testkit.LocalConfig(), jlite.DefaultWriterOptions())
	path = filepath.Join(t.TempDir(), "unowned.zova")
	db, err := zova.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if other, err := OpenWriter(path, "project:alpha", testkit.LocalConfig(), jlite.DefaultWriterOptions(), nil, false); !errors.Is(err, jlite.ErrIdentityMismatch) {
		if other != nil {
			_ = other.Close()
		}
		t.Fatalf("unowned database: %v", err)
	}
}

func TestWriterCommitRetryAndReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "owner.zova")
	cfg := testkit.LocalConfig()
	w := openTestWriter(t, path, cfg, jlite.DefaultWriterOptions())
	r := testkit.Write()
	result, err := w.Write(context.Background(), r)
	if err != nil || result.Sequence != 1 {
		t.Fatalf("write = %+v, %v", result, err)
	}
	read, err := w.Get(jlite.ReadRequest{Namespace: r.Namespace, Key: r.Mutations[0].Key})
	if err != nil || !read.Found || !bytes.Equal(read.Value, r.Mutations[0].Value) || read.AppliedSequence != 1 {
		t.Fatalf("read = %+v, %v", read, err)
	}
	before, err := w.State()
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w = openTestWriter(t, path, cfg, jlite.DefaultWriterOptions())
	retry, err := w.Write(context.Background(), r)
	if err != nil || retry != result {
		t.Fatalf("retry = %+v, %v", retry, err)
	}
	after, err := w.State()
	if err != nil || before.DatabaseID != after.DatabaseID || after.Sequence != 1 {
		t.Fatalf("reopened state = %+v, %v", after, err)
	}
	r.Mutations[0].Value = []byte("conflict")
	if _, err := w.Write(context.Background(), r); !errors.Is(err, jlite.ErrRequestConflict) {
		t.Fatalf("conflict = %v", err)
	}
}

func TestWriterDeleteEmptyValueAndInvalidIsolation(t *testing.T) {
	w := openTestWriter(t, filepath.Join(t.TempDir(), "owner.zova"), testkit.LocalConfig(), jlite.DefaultWriterOptions())
	r := testkit.Write()
	r.Mutations[0].Value = nil
	if _, err := w.Write(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	got, err := w.Get(jlite.ReadRequest{Namespace: r.Namespace, Key: r.Mutations[0].Key})
	if err != nil || !got.Found || len(got.Value) != 0 {
		t.Fatalf("empty put = %+v, %v", got, err)
	}
	r.RequestID = "bad"
	r.Mutations[0].Operation = "unsupported"
	if _, err := w.Write(context.Background(), r); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("invalid = %v", err)
	}
	r.Mutations[0].Operation, r.RequestID = jlite.Delete, "delete-1"
	result, err := w.Write(context.Background(), r)
	if err != nil || result.Sequence != 2 {
		t.Fatalf("delete = %+v, %v", result, err)
	}
	retry, err := w.Write(context.Background(), r)
	if err != nil || retry != result {
		t.Fatalf("delete retry = %+v, %v", retry, err)
	}
	got, err = w.Get(jlite.ReadRequest{Namespace: r.Namespace, Key: r.Mutations[0].Key})
	if err != nil || got.Found || got.AppliedSequence != 2 {
		t.Fatalf("deleted read = %+v, %v", got, err)
	}
}

func TestWriterRejectsReopenIdentityMismatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity.zova")
	cfg := testkit.LocalConfig()
	w := openTestWriter(t, path, cfg, jlite.DefaultWriterOptions())
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.NodeID = "other"
	cfg.Namespaces[0].Owner = "other"
	if _, err := OpenWriter(path, "project:alpha", cfg, jlite.DefaultWriterOptions(), nil, false); !errors.Is(err, jlite.ErrIdentityMismatch) {
		t.Fatalf("wrong node = %v", err)
	}
	cfg = testkit.LocalConfig()
	cfg.Namespaces[0].Namespace = "different"
	if _, err := OpenWriter(path, "different", cfg, jlite.DefaultWriterOptions(), nil, false); !errors.Is(err, jlite.ErrIdentityMismatch) {
		t.Fatalf("wrong namespace = %v", err)
	}
	cfg = testkit.LocalConfig()
	cfg.NodeID = "replica"
	if _, err := OpenWriter(path, "project:alpha", cfg, jlite.DefaultWriterOptions(), nil, false); !errors.Is(err, jlite.ErrNotOwner) {
		t.Fatalf("replica writer = %v", err)
	}
}

func TestWriterCommitFailureRollsBackAndRequiresReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "failure.zova")
	w := openTestWriter(t, path, testkit.LocalConfig(), jlite.DefaultWriterOptions())
	// Real deferred constraint: the mutations succeed, but COMMIT fails.
	w.mu.Lock()
	err := w.db.Exec(`CREATE TABLE failure_parent(id INTEGER PRIMARY KEY);
		CREATE TABLE failure_child(id INTEGER REFERENCES failure_parent(id) DEFERRABLE INITIALLY DEFERRED);
		CREATE TRIGGER fail_commit AFTER INSERT ON jlite_records BEGIN INSERT INTO failure_child VALUES(99); END;`)
	w.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if result, err := w.Write(context.Background(), testkit.Write()); !errors.Is(err, jlite.ErrWriterFailed) || result.Sequence != 0 {
		t.Fatalf("commit failure = %+v %v", result, err)
	}
	if _, err := w.Write(context.Background(), testkit.Write()); !errors.Is(err, jlite.ErrWriterFailed) {
		t.Fatalf("failed writer accepted work: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := zova.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"jlite_records", "jlite_requests", "failure_child"} {
		if got := testkit.QueryInt(t, db, "SELECT count(*) FROM "+table); got != 0 {
			t.Fatalf("rollback left %d rows in %s", got, table)
		}
	}
	if got := testkit.QueryInt(t, db, "SELECT sequence FROM jlite_state"); got != 0 {
		t.Fatalf("rollback left sequence %d", got)
	}
	if err := db.Exec("DROP TRIGGER fail_commit"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	w = openTestWriter(t, path, testkit.LocalConfig(), jlite.DefaultWriterOptions())
	if result, err := w.Write(context.Background(), testkit.Write()); err != nil || result.Sequence != 1 {
		t.Fatalf("recovered write = %+v %v", result, err)
	}
}

func TestWriterRejectsIncompatibleSchemaWithoutMigration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "owner.zova")
	w := openTestWriter(t, path, testkit.LocalConfig(), jlite.DefaultWriterOptions())
	if _, err := w.Write(t.Context(), testkit.Write()); err != nil {
		t.Fatal(err)
	}
	if err := w.db.Exec("UPDATE jlite_state SET version=1"); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenWriter(path, "project:alpha", testkit.LocalConfig(), jlite.DefaultWriterOptions(), nil, false); !errors.Is(err, jlite.ErrIdentityMismatch) {
		t.Fatalf("incompatible schema: %v", err)
	}
	db, err := zova.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if testkit.QueryInt(t, db, "SELECT version FROM jlite_state") != 1 || testkit.QueryInt(t, db, "SELECT count(*) FROM jlite_records") != 1 {
		t.Fatal("old database changed")
	}
}

func TestWriterRequestBudgetRejectsOversizedBatch(t *testing.T) {
	cfg := testkit.LocalConfig()
	cfg.Limits.MaxRequestBytes = 160
	w := openTestWriter(t, filepath.Join(t.TempDir(), "owner.zova"), cfg, jlite.DefaultWriterOptions())
	r := testkit.Write()
	r.Mutations[0].Value = make([]byte, 80)
	if _, err := w.Write(t.Context(), r); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("oversized write: %v", err)
	}
	if got, err := w.Write(t.Context(), testkit.Write()); err != nil || got.Sequence != 1 {
		t.Fatalf("valid write: %+v %v", got, err)
	}
}

func TestWriterRejectsPlainWALNamespace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "plain.zova")
	db, err := zova.CreateWithOptions(path, zova.CreateOptions{CommitProtocol: zova.CommitProtocolPlainWAL})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	w, err := OpenWriter(path, "project:alpha", testkit.LocalConfig(), jlite.DefaultWriterOptions(), nil, false)
	if w != nil {
		_ = w.Close()
	}
	if !errors.Is(err, jlite.ErrUnsupportedVersion) {
		t.Fatalf("plain WAL namespace: %v", err)
	}
}

func TestTransactionInvariantViolation(t *testing.T) {
	err := TxNativeError(&zova.Error{Status: zova.StatusPreparedMemberChanged})
	if !errors.Is(err, ErrTxInvariant) {
		t.Fatal("identity change was not quarantined")
	}
}
