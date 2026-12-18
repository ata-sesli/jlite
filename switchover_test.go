package jlite

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
)

func TestPlannedSwitchover(t *testing.T) {
	if dir := os.Getenv("JLITE_SWITCH_DIR"); dir != "" {
		o := DefaultNodeOptions()
		o.Broker.URL, o.Broker.Username, o.Broker.Password = os.Getenv("JLITE_SWITCH_URL"), "test", "password"
		b := managedOpen(t, dir, managedConfig("replica"), o)
		p, err := b.Placement(t.Context(), testWrite().Namespace)
		checkNative(t, err)
		checkNative(t, b.promoteStandby(t.Context(), p.Namespace, p.Revision))
		os.Exit(37)
	}
	o, _ := threeBrokers(t)
	replicatedControl(t, o, managedConfig("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Second)
	defer cancel()
	ad, bd := t.TempDir(), t.TempDir()
	a := managedOpen(t, ad, managedConfig("owner"), o)
	b := managedOpen(t, bd, managedConfig("replica"), o)
	req := testWrite()
	name := req.Namespace
	p, err := a.Placement(ctx, name)
	checkNative(t, err)
	first, err := a.Write(ctx, req)
	checkNative(t, err)
	covered := func(token string) {
		cut, err := decodeToken(token)
		checkNative(t, err)
		awaitReplication(t, a, func(s NodeStatus) bool { return len(s.Standbys) == 1 && s.Standbys[0].Applied == cut.K })
	}
	covered(first.CommitToken)
	p, err = a.NominateStandby(ctx, name, "replica", p.Revision)
	checkNative(t, err)
	if err = b.promoteStandby(ctx, name, p.Revision); !errors.Is(err, ErrPlacementConflict) {
		t.Fatalf("promoted nomination: %v", err)
	}
	if _, err = a.fenceOwner(ctx, name, p.Revision, "replica"); !errors.Is(err, ErrDrainRequired) {
		t.Fatal(err)
	}
	checkNative(t, b.Close())
	req.RequestID = "final"
	req.Mutations[0].Key = "final"
	last, err := a.Write(ctx, req)
	checkNative(t, err)
	checkNative(t, a.Drain(ctx))
	if _, err = a.fenceOwner(ctx, name, p.Revision, "other"); !errors.Is(err, ErrNotStandby) {
		t.Fatal(err)
	}
	if _, err = a.fenceOwner(ctx, name, p.Revision, "replica"); !errors.Is(err, errTxPending) && !errors.Is(err, ErrStandbyBehind) {
		t.Fatalf("stale nomination: %v", err)
	}
	b = managedOpen(t, bd, managedConfig("replica"), o)
	covered(last.CommitToken)
	terminal, err := a.fenceOwner(ctx, name, p.Revision, "replica")
	checkNative(t, err)
	if terminal.FenceToken != last.CommitToken || terminal.OwnershipEpoch != p.OwnershipEpoch+1 || terminal.Successor != "replica" {
		t.Fatal(terminal)
	}
	checkNative(t, a.Close())
	a = managedOpen(t, ad, managedConfig("owner"), o)
	if _, err = a.Write(ctx, req); !errors.Is(err, ErrOwnerFenced) {
		t.Fatalf("old owner revived: %v", err)
	}
	if err = b.promoteStandby(ctx, name, p.Revision); !errors.Is(err, ErrPlacementConflict) {
		t.Fatal(err)
	}
	if _, err = b.finishPromotion(ctx, name, terminal.Revision); !errors.Is(err, ErrIdentityMismatch) {
		t.Fatalf("skipped proof: %v", err)
	}
	checkNative(t, b.Close())
	// Exit without Close between native promotion and publishing new history.
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPlannedSwitchover$", "-test.timeout=20s")
	cmd.Env = append(os.Environ(), "JLITE_SWITCH_DIR="+bd, "JLITE_SWITCH_URL="+o.Broker.URL)
	out, err := cmd.CombinedOutput()
	if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 37 {
		t.Fatalf("promotion child: %s %v", out, err)
	}
	b = managedOpen(t, bd, managedConfig("replica"), o)
	checkNative(t, b.promoteStandby(ctx, name, terminal.Revision))
	source, err := b.finishPromotion(ctx, name, terminal.Revision)
	checkNative(t, err)
	again, err := b.finishPromotion(ctx, name, terminal.Revision)
	checkNative(t, err)
	if again != source {
		t.Fatal("changed generation")
	}
	if _, err = b.Write(ctx, req); !errors.Is(err, ErrOwnerFenced) {
		t.Fatalf("public writer enabled: %v", err)
	}
	// Only the fixture may open the successor. Rebuild an isolated follower
	// from its fresh history before allowing the next local write.
	cfg := managedConfig("replica")
	cfg.Namespaces[0].Owner = "replica"
	cfg.Namespaces[0].Replicas = []string{"other"}
	w, err := openWriter(source.path, name, cfg, o.Writer, true)
	checkNative(t, err)
	defer w.Close()
	producer, err := startNativeProducer(w.db, source.path)
	checkNative(t, err)
	defer producer.close()
	export := filepath.Join(t.TempDir(), "export")
	cut, err := w.db.ExportBootstrap(export, "other")
	checkNative(t, err)
	previous, err := decodeToken(last.CommitToken)
	checkNative(t, err)
	if cut.HistoryID == previous.HistoryID {
		t.Fatal("reused history")
	}
	// The normal namespace bootstrap still belongs to the retired history.
	// Use a separate history-specific stream in the qualification account.
	js, err := b.controlBroker(ctx)
	checkNative(t, err)
	id := transferID{namespace: name, owner: terminal.Successor, epoch: terminal.OwnershipEpoch, history: cut.HistoryID, number: cut.K, bootstrap: true}
	bootName := id.streamName() + "_" + id.history
	boot, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: bootName, Subjects: []string{id.subject()}, Storage: jetstream.FileStorage, Replicas: 3, MaxBytes: streamLimit, Discard: jetstream.DiscardNew, MaxMsgSize: transferChunk + 4096})
	checkNative(t, err)
	uploaded, err := id.publishBootstrap(ctx, js, boot, 0, export, t.TempDir(), bootstrapLimit)
	checkNative(t, err)
	nc, receiver, err := connectBroker(o.Broker, "_JLITE_REPLY.other")
	checkNative(t, err)
	defer nc.Close()
	incoming, err := receiver.Stream(ctx, bootName)
	checkNative(t, err)
	stale := id
	stale.epoch = p.OwnershipEpoch
	if _, _, err = stale.stageBootstrap(ctx, incoming, 0, t.TempDir(), bootstrapLimit); err == nil {
		t.Fatal("accepted old epoch")
	}
	staged, downloaded, err := id.stageBootstrap(ctx, incoming, 0, t.TempDir(), bootstrapLimit)
	checkNative(t, err)
	if uploaded != downloaded {
		t.Fatal("incomplete bootstrap")
	}
	path := filepath.Join(t.TempDir(), "main.zova")
	checkNative(t, zova.CreateStandby(path, staged))
	follower, err := zova.OpenStandby(path)
	checkNative(t, err)
	defer follower.Close()
	owner := Node{writer: w, epoch: terminal.OwnershipEpoch}
	req.OwnershipEpoch = p.OwnershipEpoch
	if _, err = owner.Write(ctx, req); !errors.Is(err, ErrOwnershipEpoch) {
		t.Fatal(err)
	}
	req.OwnershipEpoch = terminal.OwnershipEpoch
	repeat, err := owner.Write(ctx, req)
	checkNative(t, err)
	if repeat.Sequence != last.Sequence {
		t.Fatal("duplicate mutation")
	}
	req.RequestID = "after"
	req.Mutations[0].Key = "after"
	next, err := owner.Write(ctx, req)
	checkNative(t, err)
	if next.Sequence != last.Sequence+1 {
		t.Fatal(next)
	}
	end, err := decodeToken(next.CommitToken)
	checkNative(t, err)
	for {
		pos, err := w.db.HistoryPosition()
		checkNative(t, err)
		if pos.K >= end.K {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if end.HistoryID != id.history || end.K <= cut.K {
		t.Fatalf("invalid successor cut %+v", end)
	}
	id.bootstrap = false
	envelopes := transferStream(t, js, id)
	replay, err := id.envelopeStream(ctx, receiver)
	checkNative(t, err)
	var cursor uint64
	for k := cut.K + 1; k <= end.K; k++ {
		id.number = k
		data, err := w.db.ReadEnvelope(id.history, k)
		checkNative(t, err)
		published, err := id.publish(ctx, js, envelopes, cursor, bytes.NewReader(data), envelopeLimit)
		checkNative(t, err)
		stale = id
		stale.owner = p.Owner
		if _, err = stale.receiveEnvelope(ctx, replay, cursor, follower, envelopeLimit); err == nil {
			t.Fatal("accepted previous owner")
		}
		cursor, err = id.receiveEnvelope(ctx, replay, cursor, follower, envelopeLimit)
		checkNative(t, err)
		if cursor != published {
			t.Fatal("incomplete delivery")
		}
	}
	_, err = follower.Apply(0)
	checkNative(t, err)
	reader, err := zova.OpenWithOptions(path, zova.OpenOptions{ReadOnly: true})
	checkNative(t, err)
	defer reader.Close()
	state, err := readWriterState(reader)
	checkNative(t, err)
	if state.Owner != "replica" || state.DatabaseID != source.database || state.Sequence != 3 || queryInt(t, reader, "SELECT count(*) FROM jlite_records") != 3 {
		t.Fatal(state)
	}
}
