package cluster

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
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
	"jlite/internal/transfer"
)

func TestPlannedSwitchover(t *testing.T) {
	if dir := os.Getenv("JLITE_SWITCH_DIR"); dir != "" {
		o := DefaultNodeOptions()
		o.Broker.URL, o.Broker.Username, o.Broker.Password = os.Getenv("JLITE_SWITCH_URL"), "test", "password"
		// Exit without Close after native promotion, before the new
		// history is enabled and published.
		halt := func(stage string) error {
			if stage == "promoted" {
				os.Exit(37)
			}
			return nil
		}
		promotionFault.Store(&halt)
		managedOpen(t, dir, managedConfig("replica"), o)
		t.Fatal("promotion did not run")
	}
	o, _ := threeBrokers(t)
	replicatedControl(t, o, managedConfig("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Second)
	defer cancel()
	ad, bd := t.TempDir(), t.TempDir()
	a := managedOpen(t, ad, managedConfig("owner"), o)
	b := managedOpen(t, bd, managedConfig("replica"), o)
	req := testkit.Write()
	name := req.Namespace
	p, err := a.Placement(ctx, name)
	testkit.Check(t, err)
	first, err := a.Write(ctx, req)
	testkit.Check(t, err)
	covered := func(token string) {
		cut, err := engine.DecodeToken(token)
		testkit.Check(t, err)
		awaitReplication(t, a, func(s jlite.NodeStatus) bool { return len(s.Standbys) == 1 && s.Standbys[0].Applied == cut.K })
	}
	covered(first.CommitToken)
	p, err = a.NominateStandby(ctx, name, "replica", p.Revision)
	testkit.Check(t, err)
	if err = b.promoteStandby(ctx, name, p.Revision); !errors.Is(err, jlite.ErrPlacementConflict) {
		t.Fatalf("promoted nomination: %v", err)
	}
	if _, err = a.fenceOwner(ctx, name, p.Revision, "replica"); !errors.Is(err, jlite.ErrDrainRequired) {
		t.Fatal(err)
	}
	testkit.Check(t, b.Close())
	req.RequestID = "final"
	req.Mutations[0].Key = "final"
	last, err := a.Write(ctx, req)
	testkit.Check(t, err)
	testkit.Check(t, a.Drain(ctx))
	if _, err = a.fenceOwner(ctx, name, p.Revision, "other"); !errors.Is(err, jlite.ErrNotStandby) {
		t.Fatal(err)
	}
	if _, err = a.fenceOwner(ctx, name, p.Revision, "replica"); !errors.Is(err, errTxPending) && !errors.Is(err, jlite.ErrStandbyBehind) {
		t.Fatalf("stale nomination: %v", err)
	}
	b = managedOpen(t, bd, managedConfig("replica"), o)
	covered(last.CommitToken)
	// Keep the target down so the terminal record stays observable.
	testkit.Check(t, b.Close())
	if _, err = a.Switchover(ctx, name, "", p.Revision); !errors.Is(err, jlite.ErrInvalidConfig) {
		t.Fatal(err)
	}
	terminal, err := a.Switchover(ctx, name, "replica", p.Revision)
	testkit.Check(t, err)
	if terminal.FenceToken != last.CommitToken || terminal.OwnershipEpoch != p.OwnershipEpoch+1 || terminal.Successor != "replica" {
		t.Fatal(terminal)
	}
	testkit.Check(t, a.Close())
	a = managedOpen(t, ad, managedConfig("owner"), o)
	if _, err = a.Write(ctx, req); !errors.Is(err, jlite.ErrOwnerFenced) {
		t.Fatalf("old owner revived: %v", err)
	}
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPlannedSwitchover$", "-test.timeout=20s")
	cmd.Env = append(os.Environ(), "JLITE_SWITCH_DIR="+bd, "JLITE_SWITCH_URL="+o.Broker.URL)
	out, err := cmd.CombinedOutput()
	if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 37 {
		t.Fatalf("promotion child: %s %v", out, err)
	}
	// The restarted target finishes the interrupted promotion while opening.
	b = managedOpen(t, bd, managedConfig("replica"), o)
	active, err := b.Placement(ctx, name)
	testkit.Check(t, err)
	previous, err := engine.DecodeToken(last.CommitToken)
	testkit.Check(t, err)
	if g := active.Grant; active.Owner != "replica" || active.Revision <= terminal.Revision || active.OwnershipEpoch != terminal.OwnershipEpoch || fenced(active) ||
		g == nil || g.Revision != terminal.Revision || g.Source != "owner" || g.Cut != terminal.FenceToken || g.History == previous.HistoryID {
		t.Fatal(active)
	}
	if err = b.promoteStandby(ctx, name, terminal.Revision); !errors.Is(err, jlite.ErrPlacementConflict) {
		t.Fatalf("promoted twice: %v", err)
	}
	testkit.Check(t, a.RetryOpen(name))
	if _, err = a.node(name); !errors.Is(err, jlite.ErrNotAssigned) {
		t.Fatalf("retired owner hosts: %v", err)
	}
	base, err := namespacePath(b.dir, name, false)
	testkit.Check(t, err)
	promoted, err := b.controller.promotedPath(active, base)
	testkit.Check(t, err)
	testkit.Check(t, b.Close())
	source := promotionWork{path: promoted, database: active.Grant.Database}
	// Rebuild an isolated follower from the successor's history by hand to
	// check that transport rejects the retired lineage.
	cfg := managedConfig("replica")
	cfg.Namespaces[0].Owner = "replica"
	cfg.Namespaces[0].Replicas = []string{"other"}
	w, err := engine.OpenWriter(source.path, name, cfg, o.Writer, nil, true)
	testkit.Check(t, err)
	defer w.Close()
	producer, err := startNativeProducer(w.DB(), source.path)
	testkit.Check(t, err)
	defer producer.close()
	export := filepath.Join(t.TempDir(), "export")
	cut, err := w.DB().ExportBootstrap(export, "other")
	testkit.Check(t, err)
	if cut.HistoryID == previous.HistoryID {
		t.Fatal("reused history")
	}
	// The normal namespace bootstrap still belongs to the retired history.
	// Use a separate history-specific stream in the qualification account.
	js, err := a.controlBroker(ctx)
	testkit.Check(t, err)
	id := transfer.ID{Namespace: name, Owner: terminal.Successor, Epoch: terminal.OwnershipEpoch, History: cut.HistoryID, Number: cut.K, Bootstrap: true}
	// The closed successor already provisioned streams for its history.
	for _, bootstrap := range []bool{true, false} {
		subject := id
		subject.Bootstrap = bootstrap
		if stream, e := js.StreamNameBySubject(ctx, subject.Subject()); e == nil {
			testkit.Check(t, js.DeleteStream(ctx, stream))
		}
	}
	bootName := id.StreamName() + "_" + id.History
	boot, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: bootName, Subjects: []string{id.Subject()}, Storage: jetstream.FileStorage, Replicas: 3, MaxBytes: streamLimit, Discard: jetstream.DiscardNew, MaxMsgSize: transfer.Chunk + 4096, RePublish: transfer.Republish(id.Subject())})
	testkit.Check(t, err)
	uploaded, err := id.PublishBootstrap(ctx, js, boot, 0, export, t.TempDir())
	testkit.Check(t, err)
	nc, receiver, err := transfer.ConnectBroker(o.Broker, "_JLITE_REPLY.other")
	testkit.Check(t, err)
	defer nc.Close()
	incoming, err := receiver.Stream(ctx, bootName)
	testkit.Check(t, err)
	stale := id
	stale.Epoch = p.OwnershipEpoch
	if _, _, err = stale.StageBootstrap(ctx, incoming, 0, t.TempDir(), streamLimit); err == nil {
		t.Fatal("accepted old epoch")
	}
	staged, downloaded, err := id.StageBootstrap(ctx, incoming, 0, t.TempDir(), streamLimit)
	testkit.Check(t, err)
	if uploaded != downloaded {
		t.Fatal("incomplete bootstrap")
	}
	path := filepath.Join(t.TempDir(), "main.zova")
	testkit.Check(t, zova.CreateStandby(path, staged))
	follower, err := zova.OpenStandby(path)
	testkit.Check(t, err)
	defer follower.Close()
	owner := Node{writer: w, epoch: terminal.OwnershipEpoch}
	req.OwnershipEpoch = p.OwnershipEpoch
	if _, err = owner.Write(ctx, req); !errors.Is(err, jlite.ErrOwnershipEpoch) {
		t.Fatal(err)
	}
	req.OwnershipEpoch = terminal.OwnershipEpoch
	repeat, err := owner.Write(ctx, req)
	testkit.Check(t, err)
	if repeat.Sequence != last.Sequence {
		t.Fatal("duplicate mutation")
	}
	req.RequestID = "after"
	req.Mutations[0].Key = "after"
	next, err := owner.Write(ctx, req)
	testkit.Check(t, err)
	if next.Sequence != last.Sequence+1 {
		t.Fatal(next)
	}
	end, err := engine.DecodeToken(next.CommitToken)
	testkit.Check(t, err)
	for {
		pos, err := w.DB().HistoryPosition()
		testkit.Check(t, err)
		if pos.K >= end.K {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if end.HistoryID != id.History || end.K <= cut.K {
		t.Fatalf("invalid successor cut %+v", end)
	}
	id.Bootstrap = false
	envelopes := transferStream(t, js, id)
	replay, err := id.EnvelopeStream(ctx, receiver)
	testkit.Check(t, err)
	var cursor uint64
	for k := cut.K + 1; k <= end.K; k++ {
		id.Number = k
		data, err := w.DB().ReadEnvelope(id.History, k)
		testkit.Check(t, err)
		published, err := id.Publish(ctx, js, envelopes, cursor, bytes.NewReader(data), envelopeLimit)
		testkit.Check(t, err)
		stale = id
		stale.Owner = p.Owner
		if _, err = stale.ReceiveEnvelope(ctx, replay, cursor, follower, envelopeLimit); err == nil {
			t.Fatal("accepted previous owner")
		}
		cursor, err = id.ReceiveEnvelope(ctx, replay, cursor, follower, envelopeLimit)
		testkit.Check(t, err)
		if cursor != published {
			t.Fatal("incomplete delivery")
		}
	}
	_, err = follower.Apply(0)
	testkit.Check(t, err)
	reader, err := zova.OpenWithOptions(path, zova.OpenOptions{ReadOnly: true})
	testkit.Check(t, err)
	defer reader.Close()
	state, err := engine.ReadState(reader)
	testkit.Check(t, err)
	if state.Owner != "replica" || state.DatabaseID != source.database || state.Sequence != 3 || testkit.QueryInt(t, reader, "SELECT count(*) FROM jlite_records") != 3 {
		t.Fatal(state)
	}
}
