package cluster

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
	"jlite/internal/transfer"
)

func writeCut(t *testing.T, w *engine.Writer, id string) (zova.CommitToken, zova.ReplicationPosition) {
	t.Helper()
	r := testkit.Write()
	r.RequestID, r.Mutations[0].Key = id, id
	_, err := w.Write(t.Context(), r)
	testkit.Check(t, err)
	token, err := w.DB().CommitToken()
	testkit.Check(t, err)
	target, err := token.Position()
	testkit.Check(t, err)
	deadline := time.Now().Add(10 * time.Second)
	for {
		pos, err := w.DB().HistoryPosition()
		testkit.Check(t, err)
		if pos.HistoryID != target.HistoryID || time.Now().After(deadline) {
			t.Fatalf("producer at %+v, waiting for %+v", pos, target)
		}
		if pos.K >= target.K {
			return token, pos
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func nativeExport(t *testing.T) (*engine.Writer, string, zova.ReplicationPosition) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "main.zova")
	w := openTestWriter(t, path, testkit.LocalConfig(), jlite.DefaultWriterOptions())
	p, err := startNativeProducer(w.DB(), path)
	testkit.Check(t, err)
	t.Cleanup(func() {
		if err := p.close(); err != nil {
			t.Error(err)
		}
	})
	_, before := writeCut(t, w, "before")
	export := filepath.Join(dir, "export")
	cut, err := w.DB().ExportBootstrap(export, "standby")
	testkit.Check(t, err)
	if cut.K == 0 || cut.K < before.K || cut.HistoryID != before.HistoryID {
		t.Fatalf("unexpected bootstrap %+v after %+v", cut, before)
	}
	t.Logf("bootstrap at %+v", cut)
	return w, export, cut
}

func verifyNativeApply(t *testing.T, w *engine.Writer, s *zova.Standby, path string, restart bool, token zova.CommitToken, end zova.ReplicationPosition, count int64) {
	t.Helper()
	for which, want := range map[zova.StandbyPosition]bool{zova.StandbyReceived: true, zova.StandbyApplied: false} {
		got, err := s.Wait(token, which, 0)
		testkit.Check(t, err)
		if got != want {
			t.Fatalf("before apply position %v reached = %v", which, got)
		}
	}
	if restart {
		// OpenStandby redoes received envelopes during recovery.
		testkit.Check(t, s.Close())
		reopened, err := zova.OpenStandby(path)
		testkit.Check(t, err)
		defer reopened.Close()
		s = reopened
	} else {
		_, err := s.Apply(0)
		testkit.Check(t, err)
	}
	pos, err := s.Positions()
	testkit.Check(t, err)
	if pos.Received != end || pos.Applied != end {
		t.Fatalf("standby %+v, want %+v", pos, end)
	}
	testkit.Check(t, w.DB().Acknowledge("standby", pos.Received, pos.Applied))
	reader, err := zova.OpenWithOptions(path, zova.OpenOptions{ReadOnly: true})
	testkit.Check(t, err)
	defer reader.Close()
	for _, sql := range []string{"SELECT sequence FROM jlite_state", "SELECT count(*) FROM jlite_records WHERE value=x'00ff01'", "SELECT count(*) FROM jlite_requests"} {
		if got := testkit.QueryInt(t, reader, sql); got != count {
			t.Fatalf("%s = %d, want %d", sql, got, count)
		}
	}
}

func TestNativeReplication(t *testing.T) {
	w, export, cut := nativeExport(t)
	path := filepath.Join(t.TempDir(), "main.zova")
	testkit.Check(t, zova.CreateStandby(path, export))
	s, err := zova.OpenStandby(path)
	testkit.Check(t, err)
	defer s.Close()
	_, first := writeCut(t, w, "first")
	token, last := writeCut(t, w, "last")
	if first.K <= cut.K || last.K <= first.K {
		t.Fatalf("cuts did not advance: %+v %+v %+v", cut, first, last)
	}
	envelope, err := w.DB().ReadEnvelope(last.HistoryID, last.K)
	testkit.Check(t, err)
	var ze *zova.Error
	if err := s.Receive(envelope); !errors.As(err, &ze) || ze.Status != zova.StatusReplicationEnvelopeOutOfOrder {
		t.Fatalf("gap: %v", err)
	}
	wrong := last
	wrong.HistoryID = "different"
	if err := receiveThrough(t.Context(), w.DB(), s, wrong); !errors.Is(err, jlite.ErrIdentityMismatch) {
		t.Fatalf("wrong history: %v", err)
	}
	testkit.Check(t, receiveThrough(t.Context(), w.DB(), s, first))
	testkit.Check(t, receiveThrough(t.Context(), w.DB(), s, last))
	testkit.Check(t, s.Receive(envelope))
	verifyNativeApply(t, w, s, path, true, token, last, 3)
}

func TestNativeJetStream(t *testing.T) {
	const limit = 8 << 20
	ctx := t.Context()
	w, export, cut := nativeExport(t)
	_, js := testkit.ConnectJetStream(t, testkit.StartJetStream(t, t.TempDir()).ClientURL())
	base := transfer.ID{Namespace: w.Name(), Owner: testkit.LocalConfig().NodeID, History: cut.HistoryID, Epoch: jlite.OwnershipEpoch, Number: cut.K, Bootstrap: true}
	boot := transferStream(t, js, base)
	id := base
	id.Bootstrap = false
	id.Number++
	stream := transferStream(t, js, id)
	dir := t.TempDir()
	c, err := openController(dir, testkit.Config().Normalized())
	testkit.Check(t, err)
	if err := c.publishEnvelope(ctx, js, id, nil, limit); !errors.Is(err, jlite.ErrStreamIdentity) {
		t.Fatalf("unbound stream: %v", err)
	}
	testkit.Check(t, c.bindPublication(ctx, js, base))
	wrong := base
	wrong.Number++
	if err := c.bindPublication(ctx, js, wrong); !errors.Is(err, jlite.ErrSequenceGap) {
		t.Fatalf("changed baseline: %v", err)
	}
	testkit.Check(t, c.close())
	c, err = openController(dir, testkit.Config().Normalized())
	testkit.Check(t, err)
	defer c.close()
	_, err = base.PublishBootstrap(ctx, js, boot, 0, export, t.TempDir())
	testkit.Check(t, err)
	staged, _, err := base.StageBootstrap(ctx, boot, 0, t.TempDir(), limit)
	testkit.Check(t, err)
	path := filepath.Join(t.TempDir(), "main.zova")
	testkit.Check(t, zova.CreateStandby(path, staged))
	s, err := zova.OpenStandby(path)
	testkit.Check(t, err)
	defer s.Close()
	pos, err := s.Positions()
	testkit.Check(t, err)
	if pos.Applied != cut || pos.Received != cut {
		t.Fatalf("bootstrap %+v, expected %+v", pos, cut)
	}
	token, end := writeCut(t, w, "after")
	var cursor uint64
	for ; id.Number <= end.K; id.Number++ {
		payload, err := w.DB().ReadEnvelope(id.History, id.Number)
		testkit.Check(t, err)
		testkit.Check(t, c.publishEnvelope(ctx, js, id, payload, limit))
		previous := cursor
		cursor, err = id.ReceiveEnvelope(ctx, stream, previous, s, limit)
		testkit.Check(t, err)
		retry, err := id.ReceiveEnvelope(ctx, stream, previous, s, limit)
		testkit.Check(t, err)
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
		w, err := engine.OpenWriter(path, "project:alpha", testkit.Config(), jlite.DefaultWriterOptions(), nil, true)
		testkit.Check(t, err)
		t.Cleanup(func() { _ = w.Close() })
		p, err := startNativeProducer(w.DB(), path)
		testkit.Check(t, err)
		t.Cleanup(func() { _ = p.close() })
		_, pos := writeCut(t, w, id)
		if last.HistoryID != "" && (pos.HistoryID != last.HistoryID || pos.K <= last.K) {
			t.Fatalf("history changed across restart: %+v -> %+v", last, pos)
		}
		last = pos
		testkit.Check(t, p.close())
		testkit.Check(t, w.Close())
	}
}

func openTestWriter(t *testing.T, path string, cfg jlite.Config, options jlite.WriterOptions) *engine.Writer {
	t.Helper()
	w, err := engine.OpenWriter(path, "project:alpha", cfg, options, nil, false)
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
