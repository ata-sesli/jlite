package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
)

// Provision replicated control separately. The default development account
// and its single-replica policy must remain unchanged.
func replicatedControl(t *testing.T, o NodeOptions, cfg jlite.Config) {
	t.Helper()
	nc, js, err := connectBroker(o.Broker, "_JLITE_REPLY.control")
	testkit.Check(t, err)
	defer nc.Close()
	_, err = js.CreateStream(t.Context(), jetstream.StreamConfig{Name: controlName, Description: clusterSeed(cfg.Normalized()), Subjects: []string{controlPrefix + ">"}, Storage: jetstream.FileStorage, Replicas: 3, MaxMsgsPerSubject: 1, DenyDelete: true, DenyPurge: true,
		RePublish: republish(placementSubject("*"))})
	testkit.Check(t, err)
}

func TestQualificationRejectsSingleControlReplica(t *testing.T) {
	o, _ := recoveryCluster(t)
	r := managedOpen(t, t.TempDir(), txConfig("owner"), o)
	if _, err := openTxSite(t.Context(), r); !errors.Is(err, jlite.ErrStreamPolicy) {
		t.Fatalf("accepted unreplicated placement authority: %v", err)
	}
}

func TestQualificationDecisionLeaderLoss(t *testing.T) {
	o, brokers := threeBrokers(t)
	cfg := func(node string) jlite.Config {
		c := txConfig("owner")
		c.Nodes = append(c.Nodes, "observer")
		c.NodeID = node
		return c
	}
	replicatedControl(t, o, cfg("owner"))
	ad, bd := t.TempDir(), t.TempDir()
	a, b := managedOpen(t, ad, cfg("owner"), o), managedOpen(t, bd, cfg("other"), o)
	provisionDecisions(t, a)
	left, right := txOpen(t, a), txOpen(t, b)
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	d, err := left.begin(ctx, newXID(), txBatch("saved"))
	testkit.Check(t, err)
	testkit.Check(t, left.step(ctx, d.key()))
	testkit.Check(t, right.step(ctx, d.key()))
	testkit.Check(t, left.step(ctx, d.key()))
	d, err = right.read(ctx, d.key())
	testkit.Check(t, err)
	if d.Decision != txCommit {
		t.Fatal(d)
	}
	testkit.Check(t, a.Drain(ctx))
	if _, err = a.FenceOwner(ctx, "alpha", d.Parts[0].Placement.Revision); !errors.Is(err, engine.ErrTxHeld) {
		t.Fatalf("retirement with unresolved decision: %v", err)
	}
	stream, err := left.log(ctx)
	testkit.Check(t, err)
	leader := stream.CachedInfo().Cluster.Leader
	testkit.Check(t, a.Close())
	testkit.Check(t, b.Close())
	killed := false
	for _, s := range brokers {
		if s.Name() == leader {
			s.Shutdown()
			s.WaitForShutdown()
			killed = true
		} else {
			o.Broker.URL = s.ClientURL()
		}
	}
	if !killed {
		t.Fatal("missing leader", leader)
	}
	nc, js, err := connectBroker(o.Broker, "_JLITE_REPLY.election")
	testkit.Check(t, err)
	defer nc.Close()
	for _, name := range []string{controlName, txStream} {
		for {
			step, stop := context.WithTimeout(ctx, time.Second)
			s, e := js.Stream(step, name)
			stop()
			if e == nil && s.CachedInfo().Cluster != nil && s.CachedInfo().Cluster.Leader != "" && s.CachedInfo().Cluster.Leader != leader {
				break
			}
			if ctx.Err() != nil {
				t.Fatalf("no new leader for %s: %v", name, e)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	// A participant's single-replica transport may still be unavailable.
	// Inspect authority through the non-hosting controller.
	observer := managedOpen(t, t.TempDir(), cfg("observer"), o)
	site := txOpen(t, observer)
	after, err := site.read(ctx, d.key())
	testkit.Check(t, err)
	if after.revision != d.revision || after.Decision != txCommit {
		t.Fatalf("lost commit: %+v", after)
	}
	claimed, err := site.takeover(ctx, d.key(), after.revision)
	testkit.Check(t, err)
	if _, err = site.decide(ctx, claimed, txAbort); !errors.Is(err, engine.ErrTxInvariant) {
		t.Fatalf("reversed decision: %v", err)
	}
}

func TestQualificationMissingControllerHold(t *testing.T) {
	o, _ := txBrokers(t)
	dir := t.TempDir()
	a := managedOpen(t, dir, txConfig("owner"), o)
	managedOpen(t, t.TempDir(), txConfig("other"), o)
	provisionDecisions(t, a)
	site := txOpen(t, a)
	ctx := t.Context()
	d, err := site.begin(ctx, newXID(), txBatch("unresolved"))
	testkit.Check(t, err)
	testkit.Check(t, site.step(ctx, d.key()))
	testkit.Check(t, a.Drain(ctx))
	a.reconcile.Lock()
	err = engine.ExecuteSQL(a.controller.db, "DELETE FROM transaction_work WHERE name='hold.alpha'")
	a.reconcile.Unlock()
	testkit.Check(t, err)
	if _, err = a.FenceOwner(ctx, "alpha", d.Parts[0].Placement.Revision); !errors.Is(err, engine.ErrTxInvariant) {
		t.Fatalf("lost native interlock: %v", err)
	}
	testkit.Check(t, a.Close())
	reopened, err := OpenRuntime(dir, txConfig("owner"), o)
	if reopened != nil {
		defer reopened.Close()
	}
	if !errors.Is(err, engine.ErrTxInvariant) {
		t.Fatalf("admitted orphan prepare: %v", err)
	}
}

// The decision stream alone cannot authorize a participant after the
// registered placement authority has been replaced.
func TestQualificationLostPlacementAuthority(t *testing.T) {
	o, _ := txBrokers(t)
	a := managedOpen(t, t.TempDir(), txConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), txConfig("other"), o)
	provisionDecisions(t, a)
	left, right := txOpen(t, a), txOpen(t, b)
	ctx := t.Context()
	d, err := left.begin(ctx, newXID(), txBatch("pending"))
	testkit.Check(t, err)
	testkit.Check(t, left.step(ctx, d.key()))
	testkit.Check(t, right.step(ctx, d.key()))
	testkit.Check(t, left.step(ctx, d.key()))
	d, err = left.read(ctx, d.key())
	testkit.Check(t, err)
	if d.Decision != txCommit {
		t.Fatal(d)
	}
	js, err := a.controlBroker(ctx)
	testkit.Check(t, err)
	testkit.Check(t, js.DeleteStream(ctx, controlName))
	replicatedControl(t, o, txConfig("owner"))
	if err = left.step(ctx, d.key()); !errors.Is(err, jlite.ErrStreamIdentity) {
		t.Fatalf("resolved after control replacement: %v", err)
	}
	if _, err = right.takeover(ctx, d.key(), d.revision); !errors.Is(err, jlite.ErrStreamIdentity) {
		t.Fatalf("took over after control replacement: %v", err)
	}
	if !errors.Is(a.controller.requireFree("alpha"), engine.ErrTxHeld) {
		t.Fatal("released hold")
	}
	if _, err = a.Get(jlite.ReadRequest{Namespace: "alpha", Key: "key"}); !errors.Is(err, jlite.ErrStreamIdentity) {
		t.Fatalf("routed a read through replacement control: %v", err)
	}
	n, err := a.node("alpha")
	testkit.Check(t, err)
	outcome, err := n.writer.DB().PreparedOutcome(d.ID)
	testkit.Check(t, err)
	if outcome != zova.PreparedOutcomePrepared {
		t.Fatalf("native hold lost: %v", outcome)
	}
}
