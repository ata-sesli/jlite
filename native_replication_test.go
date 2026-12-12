package jlite

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

func checkNative(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func writeCut(t *testing.T, w *Writer, id string) (zova.CommitToken, zova.ReplicationPosition) {
	t.Helper()
	r := testWrite()
	r.RequestID, r.Mutations[0].Key = id, id
	_, err := w.Write(t.Context(), r)
	checkNative(t, err)
	token, err := w.db.CommitToken()
	checkNative(t, err)
	target, err := token.Position()
	checkNative(t, err)
	deadline := time.Now().Add(10 * time.Second)
	for {
		pos, err := w.db.HistoryPosition()
		checkNative(t, err)
		if pos.HistoryID != target.HistoryID || time.Now().After(deadline) {
			t.Fatalf("producer at %+v, waiting for %+v", pos, target)
		}
		if pos.K >= target.K {
			return token, pos
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func nativeExport(t *testing.T) (*Writer, string, zova.ReplicationPosition) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "main.zova")
	w := openTestWriter(t, path, localConfig(), DefaultWriterOptions())
	p, err := startNativeProducer(w.db, path)
	checkNative(t, err)
	t.Cleanup(func() {
		if err := p.close(); err != nil {
			t.Error(err)
		}
	})
	_, before := writeCut(t, w, "before")
	export := filepath.Join(dir, "export")
	cut, err := w.db.ExportBootstrap(export, "standby")
	checkNative(t, err)
	if cut.K == 0 || cut.K < before.K || cut.HistoryID != before.HistoryID {
		t.Fatalf("unexpected bootstrap %+v after %+v", cut, before)
	}
	t.Logf("bootstrap at %+v", cut)
	return w, export, cut
}

func verifyNativeApply(t *testing.T, w *Writer, s *zova.Standby, path string, restart bool, token zova.CommitToken, end zova.ReplicationPosition, count int64) {
	t.Helper()
	for which, want := range map[zova.StandbyPosition]bool{zova.StandbyReceived: true, zova.StandbyApplied: false} {
		got, err := s.Wait(token, which, 0)
		checkNative(t, err)
		if got != want {
			t.Fatalf("before apply position %v reached = %v", which, got)
		}
	}
	if restart {
		// OpenStandby redoes received envelopes during recovery.
		checkNative(t, s.Close())
		reopened, err := zova.OpenStandby(path)
		checkNative(t, err)
		defer reopened.Close()
		s = reopened
	} else {
		_, err := s.Apply(0)
		checkNative(t, err)
	}
	pos, err := s.Positions()
	checkNative(t, err)
	if pos.Received != end || pos.Applied != end {
		t.Fatalf("standby %+v, want %+v", pos, end)
	}
	checkNative(t, w.db.Acknowledge("standby", pos.Received, pos.Applied))
	reader, err := zova.OpenWithOptions(path, zova.OpenOptions{ReadOnly: true})
	checkNative(t, err)
	defer reader.Close()
	for _, sql := range []string{"SELECT sequence FROM jlite_state", "SELECT count(*) FROM jlite_records WHERE value=x'00ff01'", "SELECT count(*) FROM jlite_requests"} {
		if got := queryInt(t, reader, sql); got != count {
			t.Fatalf("%s = %d, want %d", sql, got, count)
		}
	}
}

func TestNativeReplication(t *testing.T) {
	w, export, cut := nativeExport(t)
	path := filepath.Join(t.TempDir(), "main.zova")
	checkNative(t, zova.CreateStandby(path, export))
	s, err := zova.OpenStandby(path)
	checkNative(t, err)
	defer s.Close()
	_, first := writeCut(t, w, "first")
	token, last := writeCut(t, w, "last")
	if first.K <= cut.K || last.K <= first.K {
		t.Fatalf("cuts did not advance: %+v %+v %+v", cut, first, last)
	}
	envelope, err := w.db.ReadEnvelope(last.HistoryID, last.K)
	checkNative(t, err)
	var ze *zova.Error
	if err := s.Receive(envelope); !errors.As(err, &ze) || ze.Status != zova.StatusReplicationEnvelopeOutOfOrder {
		t.Fatalf("gap: %v", err)
	}
	wrong := last
	wrong.HistoryID = "different"
	if err := receiveThrough(t.Context(), w.db, s, wrong); !errors.Is(err, ErrIdentityMismatch) {
		t.Fatalf("wrong history: %v", err)
	}
	checkNative(t, receiveThrough(t.Context(), w.db, s, first))
	checkNative(t, receiveThrough(t.Context(), w.db, s, last))
	checkNative(t, s.Receive(envelope))
	verifyNativeApply(t, w, s, path, true, token, last, 3)
}

func TestNativeJetStream(t *testing.T) {
	const limit = 8 << 20
	ctx := t.Context()
	w, export, cut := nativeExport(t)
	_, js := connectJetStream(t, startJetStream(t, t.TempDir()).ClientURL())
	base := transferID{namespace: w.namespace, owner: w.cfg.NodeID, history: cut.HistoryID, epoch: OwnershipEpoch, number: cut.K, bootstrap: true}
	boot := transferStream(t, js, base)
	id := base
	id.bootstrap = false
	id.number++
	stream := transferStream(t, js, id)
	dir := t.TempDir()
	c, err := openController(dir, testConfig().normalized())
	checkNative(t, err)
	if err := c.publishEnvelope(ctx, js, id, nil, limit); !errors.Is(err, ErrStreamIdentity) {
		t.Fatalf("unbound stream: %v", err)
	}
	checkNative(t, c.bindPublication(ctx, js, base))
	wrong := base
	wrong.number++
	if err := c.bindPublication(ctx, js, wrong); !errors.Is(err, ErrSequenceGap) {
		t.Fatalf("changed baseline: %v", err)
	}
	checkNative(t, c.close())
	c, err = openController(dir, testConfig().normalized())
	checkNative(t, err)
	defer c.close()
	_, err = base.publishBootstrap(ctx, js, boot, 0, export, t.TempDir(), limit)
	checkNative(t, err)
	staged, _, err := base.stageBootstrap(ctx, boot, 0, t.TempDir(), limit)
	checkNative(t, err)
	path := filepath.Join(t.TempDir(), "main.zova")
	checkNative(t, zova.CreateStandby(path, staged))
	s, err := zova.OpenStandby(path)
	checkNative(t, err)
	defer s.Close()
	pos, err := s.Positions()
	checkNative(t, err)
	if pos.Applied != cut || pos.Received != cut {
		t.Fatalf("bootstrap %+v, expected %+v", pos, cut)
	}
	token, end := writeCut(t, w, "after")
	var cursor uint64
	for ; id.number <= end.K; id.number++ {
		payload, err := w.db.ReadEnvelope(id.history, id.number)
		checkNative(t, err)
		checkNative(t, c.publishEnvelope(ctx, js, id, payload, limit))
		previous := cursor
		cursor, err = id.receiveEnvelope(ctx, stream, previous, s, limit)
		checkNative(t, err)
		retry, err := id.receiveEnvelope(ctx, stream, previous, s, limit)
		checkNative(t, err)
		if retry != cursor {
			t.Fatalf("retry cursor %d, want %d", retry, cursor)
		}
	}
	verifyNativeApply(t, w, s, path, false, token, end, 2)
}

func TestNativeSourceRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "main.zova")
	var last zova.ReplicationPosition
	for _, id := range []string{"before", "after"} {
		w, err := openWriter(path, "project:alpha", testConfig(), DefaultWriterOptions(), true)
		checkNative(t, err)
		t.Cleanup(func() { _ = w.Close() })
		p, err := startNativeProducer(w.db, path)
		checkNative(t, err)
		t.Cleanup(func() { _ = p.close() })
		_, pos := writeCut(t, w, id)
		if last.HistoryID != "" && (pos.HistoryID != last.HistoryID || pos.K <= last.K) {
			t.Fatalf("history changed across restart: %+v -> %+v", last, pos)
		}
		last = pos
		checkNative(t, p.close())
		checkNative(t, w.Close())
	}
}
