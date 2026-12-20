package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
)

func txOpen(t *testing.T, r *Runtime) *txSite {
	t.Helper()
	s, err := openTxSite(t.Context(), r)
	testkit.Check(t, err)
	return s
}

func txBatch(value string) map[string][]jlite.Mutation {
	return map[string][]jlite.Mutation{
		"alpha": {{Operation: jlite.Put, Key: "key", Value: []byte(value)}},
		"beta":  {{Operation: jlite.Put, Key: "key", Value: []byte(value)}},
	}
}

func txRead(t *testing.T, s *txSite, name string, want string) {
	t.Helper()
	v, err := s.r.Get(jlite.ReadRequest{Namespace: name, Key: "key"})
	testkit.Check(t, err)
	if string(v.Value) != want || v.Found != (want != "") {
		t.Fatalf("%s: got %+v, want %s", name, v, want)
	}
}

func txProgress(t *testing.T, key string, sites ...*txSite) txRecord {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	for {
		for _, s := range sites {
			if err := s.step(ctx, key); err != nil && !errors.Is(err, errTxPending) {
				t.Fatal(err)
			}
		}
		d, err := sites[0].read(ctx, key)
		testkit.Check(t, err)
		if d.Complete {
			for _, s := range sites {
				testkit.Check(t, s.step(ctx, key))
			}
			return d
		}
		select {
		case <-ctx.Done():
			t.Fatalf("no resolution: %+v", d)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func TestTransactionRoundTrip(t *testing.T) {
	o, _ := txBrokers(t)
	a := managedOpen(t, t.TempDir(), txConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), txConfig("other"), o)
	provisionDecisions(t, a)
	left, right := txOpen(t, a), txOpen(t, b)
	ctx := t.Context()
	d, err := left.begin(ctx, newXID(), txBatch("one"))
	testkit.Check(t, err)
	if _, err = left.decide(ctx, d, txCommit); !errors.Is(err, errTxPending) {
		t.Fatal(err)
	}
	testkit.Check(t, left.step(ctx, d.key()))
	txRead(t, left, "alpha", "")
	if _, err = a.Write(ctx, jlite.WriteRequest{Namespace: "alpha", RequestID: "blocked", Mutations: txBatch("blocked")["alpha"]}); !errors.Is(err, engine.ErrTxHeld) {
		t.Fatalf("ordinary write: %v", err)
	}
	if _, err = a.RemoveStandby(ctx, "alpha", "replica", d.Parts[0].Placement.Revision); !errors.Is(err, engine.ErrTxHeld) {
		t.Fatalf("membership: %v", err)
	}
	testkit.Check(t, right.step(ctx, d.key()))
	testkit.Check(t, left.step(ctx, d.key()))
	decided, err := left.read(ctx, d.key())
	testkit.Check(t, err)
	if decided.Decision != txCommit {
		t.Fatal(decided)
	}
	if _, err = left.decide(ctx, decided, txAbort); !errors.Is(err, engine.ErrTxInvariant) {
		t.Fatal(err)
	}
	finished := txProgress(t, d.key(), right, left)
	if finished.Decision != txCommit {
		t.Fatal(finished)
	}
	txRead(t, left, "alpha", "one")
	txRead(t, right, "beta", "one")
	if _, err = left.begin(ctx, d.ID, txBatch("two")); err == nil {
		t.Fatal("reused XID")
	}
	n, err := a.node("alpha")
	testkit.Check(t, err)
	outcome, err := n.writer.DB().PreparedOutcome(d.ID)
	testkit.Check(t, err)
	if outcome != zova.PreparedOutcomeUnknown {
		t.Fatal("retained native outcome after completion")
	}
}

func TestTransactionAbortAndTakeover(t *testing.T) {
	o, _ := txBrokers(t)
	ctx := t.Context()
	a := managedOpen(t, t.TempDir(), txConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), txConfig("other"), o)
	provisionDecisions(t, a)
	left, right := txOpen(t, a), txOpen(t, b)
	d, err := left.begin(ctx, newXID(), txBatch("never"))
	testkit.Check(t, err)
	testkit.Check(t, left.step(ctx, d.key()))
	before, err := left.read(ctx, d.key())
	testkit.Check(t, err)
	if before.Parts[0].PrepareToken == "" {
		t.Fatal("missing prepare")
	}
	claimed, err := right.takeover(ctx, d.key(), before.revision)
	testkit.Check(t, err)
	if _, err = left.decide(ctx, before, txAbort); !errors.Is(err, errTxConflict) {
		t.Fatalf("superseded: %v", err)
	}
	if _, err = left.takeover(ctx, d.key(), before.revision); !errors.Is(err, errTxConflict) {
		t.Fatal(err)
	}
	_, err = right.decide(ctx, claimed, txAbort)
	testkit.Check(t, err)
	done := txProgress(t, d.key(), left, right)
	if done.Decision != txAbort {
		t.Fatal(done)
	}
	txRead(t, left, "alpha", "")
	txRead(t, right, "beta", "")
	testkit.Check(t, b.Drain(ctx))
	vote, err := left.begin(ctx, newXID(), txBatch("reject"))
	testkit.Check(t, err)
	done = txProgress(t, vote.key(), left, right)
	if done.Decision != txAbort || !done.Parts[1].Rejected {
		t.Fatal(done)
	}
	txRead(t, left, "alpha", "")
}

func txAwait(t *testing.T, site *txSite, key string, ready func(txRecord) bool) txRecord {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	for {
		d, err := site.read(ctx, key)
		testkit.Check(t, err)
		if ready(d) {
			return d
		}
		if err = site.step(ctx, key); err != nil && !errors.Is(err, errTxPending) {
			t.Fatal(err)
		}
		time.Sleep(60 * time.Millisecond)
	}
}

func TestTransactionReplicatedRecovery(t *testing.T) {
	o, _ := txBrokers(t)
	ctx := t.Context()
	ad, bd, sd := t.TempDir(), t.TempDir(), t.TempDir()
	a := managedOpen(t, ad, txConfig("owner"), o)
	b := managedOpen(t, bd, txConfig("other"), o)
	standby := managedOpen(t, sd, txConfig("replica"), o)
	provisionDecisions(t, a)
	left, right := txOpen(t, a), txOpen(t, b)
	p, err := a.Placement(ctx, "alpha")
	testkit.Check(t, err)
	deadline := time.Now().Add(10 * time.Second)
	for {
		p, err = a.NominateStandby(ctx, "alpha", "replica", p.Revision)
		if !errors.Is(err, jlite.ErrStandbyBehind) || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	testkit.Check(t, err)
	testkit.Check(t, standby.Close())
	d, err := left.begin(ctx, newXID(), txBatch("durable"))
	testkit.Check(t, err)
	key := d.key()
	if err = left.step(ctx, key); !errors.Is(err, errTxPending) {
		t.Fatalf("offline vote: %v", err)
	}
	n, err := a.node("alpha")
	testkit.Check(t, err)
	outcome, err := n.writer.DB().PreparedOutcome(d.ID)
	testkit.Check(t, err)
	if outcome != zova.PreparedOutcomePrepared {
		t.Fatalf("missing native hold %v", outcome)
	}
	if _, err = a.WithdrawStandby(ctx, "alpha", "replica", p.Revision); !errors.Is(err, engine.ErrTxHeld) {
		t.Fatalf("withdrew candidate: %v", err)
	}
	testkit.Check(t, a.Close())
	a = managedOpen(t, ad, txConfig("owner"), o)
	left = txOpen(t, a)
	held, err := left.read(ctx, key)
	testkit.Check(t, err)
	if held.Parts[0].PrepareToken != "" || held.Decision != "" {
		t.Fatal("counted unreplicated prepare")
	}
	_, err = right.takeover(ctx, key, held.revision)
	testkit.Check(t, err)
	standby = managedOpen(t, sd, txConfig("replica"), o)
	prepared := txAwait(t, left, key, func(d txRecord) bool { return d.Parts[0].PrepareToken != "" })
	wait, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	testkit.Check(t, standby.WaitApplied(wait, "alpha", prepared.Parts[0].PrepareToken))
	follower, err := standby.node("alpha")
	testkit.Check(t, err)
	follower.mu.Lock()
	count, err := follower.link.standby.OpenPreparedRecords()
	follower.mu.Unlock()
	testkit.Check(t, err)
	if count != 1 {
		t.Fatalf("open prepares %d", count)
	}
	testkit.Check(t, standby.Close())
	txAwait(t, right, key, func(d txRecord) bool { return d.Decision == txCommit })
	if err = left.step(ctx, key); !errors.Is(err, errTxPending) {
		t.Fatalf("offline resolution: %v", err)
	}
	txRead(t, left, "alpha", "durable")
	testkit.Check(t, b.Close())
	b = managedOpen(t, bd, txConfig("other"), o)
	right = txOpen(t, b)
	decided, err := left.read(ctx, key)
	testkit.Check(t, err)
	if decided.Decision != txCommit || decided.Parts[0].Resolved || decided.Complete {
		t.Fatal("premature forget")
	}
	_, err = left.takeover(ctx, key, decided.revision)
	testkit.Check(t, err)
	standby = managedOpen(t, sd, txConfig("replica"), o)
	done := txProgress(t, key, left, right)
	if done.Decision != txCommit || done.Parts[0].ResolutionToken == "" {
		t.Fatal(done)
	}
	txRead(t, right, "beta", "durable")
	resolution, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	testkit.Check(t, standby.WaitApplied(resolution, "alpha", done.Parts[0].ResolutionToken))
	txRead(t, &txSite{r: standby}, "alpha", "durable")
}

// C5 reclaim: a participant forgets its native outcome and releases its hold
// once its own resolution is recorded, without waiting for the others. The
// decision stream keeps one revision per XID and ends with a tombstone.
func TestTransactionParticipantReclaim(t *testing.T) {
	o, _ := txBrokers(t)
	a := managedOpen(t, t.TempDir(), txConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), txConfig("other"), o)
	provisionDecisions(t, a)
	left, right := txOpen(t, a), txOpen(t, b)
	ctx := t.Context()
	revisions := func() uint64 {
		t.Helper()
		s, err := left.log(ctx)
		testkit.Check(t, err)
		info, err := s.Info(ctx)
		testkit.Check(t, err)
		return info.State.Msgs
	}
	d, err := left.begin(ctx, newXID(), txBatch("one"))
	testkit.Check(t, err)
	testkit.Check(t, left.step(ctx, d.key()))
	testkit.Check(t, right.step(ctx, d.key()))
	resolved := txAwait(t, left, d.key(), func(d txRecord) bool { return d.Parts[0].Resolved })
	if resolved.Decision != txCommit || resolved.Parts[1].Resolved || resolved.Complete {
		t.Fatalf("resolution: %+v", resolved)
	}
	if n := revisions(); n != 1 {
		t.Fatalf("decision stream holds %d revisions", n)
	}
	testkit.Check(t, left.step(ctx, d.key()))
	if h, err := a.controller.hold("alpha"); err != nil || h.Key != "" {
		t.Fatalf("alpha hold after its resolution: %+v %v", h, err)
	}
	n, err := a.node("alpha")
	testkit.Check(t, err)
	outcome, err := n.writer.DB().PreparedOutcome(d.ID)
	testkit.Check(t, err)
	if outcome != zova.PreparedOutcomeUnknown {
		t.Fatalf("alpha kept native outcome %v", outcome)
	}
	_, err = a.Write(ctx, jlite.WriteRequest{Namespace: "alpha", RequestID: "after", Mutations: txBatch("after")["alpha"]})
	testkit.Check(t, err)
	if _, err = b.Write(ctx, jlite.WriteRequest{Namespace: "beta", RequestID: "blocked", Mutations: txBatch("blocked")["beta"]}); !errors.Is(err, engine.ErrTxHeld) {
		t.Fatalf("beta write before its resolution: %v", err)
	}
	finished := txProgress(t, d.key(), right, left)
	for _, p := range finished.Parts {
		if p.Mutations != nil {
			t.Fatalf("tombstone keeps mutations: %+v", finished)
		}
	}
	if n := revisions(); n != 1 {
		t.Fatalf("decision stream holds %d revisions", n)
	}
	txRead(t, left, "alpha", "after")
	txRead(t, right, "beta", "one")
	if _, err = left.begin(ctx, d.ID, txBatch("two")); err == nil {
		t.Fatal("reused XID")
	}
	// Recovery walks past superseded revisions.
	for _, s := range []*txSite{txOpen(t, a), txOpen(t, b)} {
		recovered(t, ctx, s)
	}
}

func recovered(t *testing.T, ctx context.Context, s *txSite) {
	t.Helper()
	_, err := s.recover(ctx)
	testkit.Check(t, err)
}
