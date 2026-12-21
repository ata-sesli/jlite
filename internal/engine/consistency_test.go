package engine

import (
	"errors"
	"path/filepath"
	"testing"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/testkit"
)

func TestConsistencyTokenFailureAfterCommit(t *testing.T) {
	// Deliberately hold off enabling native replication until after commit.
	path := filepath.Join(t.TempDir(), "main.zova")
	w, err := OpenWriter(path, testkit.Write().Namespace, testkit.Config(), jlite.DefaultWriterOptions(), nil, true)
	testkit.Check(t, err)
	defer w.Close()
	got, err := w.Write(t.Context(), testkit.Write())
	if !errors.Is(err, jlite.ErrTokenUnavailable) || got.Sequence != 1 || got.CommitToken != "" {
		t.Fatalf("missing token: %+v %v", got, err)
	}
	testkit.Check(t, w.Reopen(func(db *zova.DB) error {
		return db.EnableReplication(zova.ReplicationOptions{Policy: zova.ReplicationPolicyBackpressure})
	}))
	retry, err := w.Write(t.Context(), testkit.Write())
	testkit.Check(t, err)
	if retry.Sequence != 1 || retry.CommitToken == "" {
		t.Fatalf("recovery %+v", retry)
	}
}

func TestConsistencyRetryWindow(t *testing.T) {
	path := filepath.Join(t.TempDir(), "main.zova")
	w := openTestWriter(t, path, testkit.LocalConfig(), jlite.DefaultWriterOptions())
	req := testkit.Write()
	_, err := w.Write(t.Context(), req)
	testkit.Check(t, err)
	// Populate a full retention window without a network trip per row.
	testkit.Check(t, ExecuteSQL(w.db, `WITH RECURSIVE fills(i) AS
  (SELECT 2 UNION ALL SELECT i+1 FROM fills WHERE i<?)
  INSERT INTO jlite_requests SELECT 'fill-' || i, 'test', i FROM fills`, int64(jlite.RequestWindow-1)))
	testkit.Check(t, ExecuteSQL(w.db, "UPDATE jlite_state SET sequence=?", int64(jlite.RequestWindow-1)))
	last := testkit.Write()
	last.RequestID = "last"
	_, err = w.Write(t.Context(), last)
	testkit.Check(t, err)
	got, err := w.Write(t.Context(), req)
	testkit.Check(t, err)
	if got.Sequence != 1 {
		t.Fatalf("boundary %+v", got)
	}
	next := testkit.Write()
	next.RequestEpoch = 1
	next.Mutations[0].Value = []byte("new")
	_, err = w.Write(t.Context(), next)
	testkit.Check(t, err)
	testkit.Check(t, w.Close())
	w = openTestWriter(t, path, testkit.LocalConfig(), jlite.DefaultWriterOptions())
	if _, err = w.Write(t.Context(), req); !errors.Is(err, jlite.ErrRequestEpoch) {
		t.Fatalf("expired replay: %v", err)
	}
	older, err := w.Write(t.Context(), last)
	testkit.Check(t, err)
	if older.Sequence != jlite.RequestWindow {
		t.Fatalf("retained replay: %+v", older)
	}
	if n := testkit.QueryInt(t, w.db, "SELECT COUNT(*) FROM jlite_requests"); n != jlite.RequestWindow {
		t.Fatalf("metadata count %d", n)
	}
	if state, err := w.State(); err != nil || state.Sequence != jlite.RequestWindow+1 {
		t.Fatalf("replayed old write: %+v %v", state, err)
	}
}
