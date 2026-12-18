package jlite

import (
	"errors"
	"testing"
)

// C2 and C3 hold only while the promotable set is the one a vote was counted
// against. Every membership change waits for the owner's transaction hold, and
// a participant whose placement changed before it prepared votes no.
func TestPromotableSetFrozenDuringTransaction(t *testing.T) {
	o, _ := txBrokers(t)
	ctx := t.Context()
	a := managedOpen(t, t.TempDir(), txConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), txConfig("other"), o)
	provisionDecisions(t, a)
	left, right := txOpen(t, a), txOpen(t, b)
	refused := func(stage string) {
		t.Helper()
		p, err := a.Placement(ctx, "alpha")
		checkNative(t, err)
		for name, change := range map[string]func() error{
			"add":      func() error { _, err := a.AddStandby(ctx, "alpha", "other", p.Revision); return err },
			"remove":   func() error { _, err := a.RemoveStandby(ctx, "alpha", "replica", p.Revision); return err },
			"nominate": func() error { _, err := a.NominateStandby(ctx, "alpha", "replica", p.Revision); return err },
			"withdraw": func() error { _, err := a.WithdrawStandby(ctx, "alpha", "replica", p.Revision); return err },
		} {
			if err := change(); !errors.Is(err, errTxHeld) {
				t.Fatalf("%s %s: %v", stage, name, err)
			}
		}
		if after, err := a.Placement(ctx, "alpha"); err != nil || after.Revision != p.Revision {
			t.Fatalf("%s changed placement: %+v %v", stage, after, err)
		}
	}

	d, err := left.begin(ctx, newXID(), txBatch("one"))
	checkNative(t, err)
	checkNative(t, left.step(ctx, d.key()))
	if prepared, err := left.read(ctx, d.key()); err != nil || prepared.Parts[0].PrepareToken == "" {
		t.Fatalf("prepare: %+v %v", prepared, err)
	}
	refused("open vote")
	checkNative(t, right.step(ctx, d.key()))
	checkNative(t, left.step(ctx, d.key()))
	decided, err := left.read(ctx, d.key())
	checkNative(t, err)
	if decided.Decision != txCommit || decided.Complete {
		t.Fatalf("decision: %+v", decided)
	}
	refused("open resolution")
	if done := txProgress(t, d.key(), right, left); done.Decision != txCommit {
		t.Fatal(done)
	}

	// With no hold, a membership change is allowed, and it makes a
	// transaction pinned to the old placement vote no before preparing.
	stale, err := left.begin(ctx, newXID(), txBatch("two"))
	checkNative(t, err)
	p, err := a.Placement(ctx, "alpha")
	checkNative(t, err)
	if _, err = a.RemoveStandby(ctx, "alpha", "replica", p.Revision); err != nil {
		t.Fatalf("remove after completion: %v", err)
	}
	done := txProgress(t, stale.key(), left, right)
	if done.Decision != txAbort || !done.Parts[0].Rejected || done.Parts[0].PrepareToken != "" {
		t.Fatalf("stale placement: %+v", done)
	}
	txRead(t, left, "alpha", "one")
	txRead(t, right, "beta", "one")
}
