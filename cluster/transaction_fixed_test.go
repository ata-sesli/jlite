package cluster

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"jlite"
	"jlite/internal/testkit"
)

// Fixed-ownership safety: a counted vote is authoritative before it is
// counted, so it lies within any later revocation's cut. Revocation aborts
// only while no decision exists, and a recorded commit stays the outcome.

type fixedRig struct {
	a, b        *Runtime
	ad          string
	o           NodeOptions
	config      func(node string) jlite.Config
	left, right *txSite
}

func openFixed(t *testing.T) *fixedRig {
	t.Helper()
	return openFixedWith(t, txConfig)
}

func openFixedWith(t *testing.T, config func(node string) jlite.Config) *fixedRig {
	t.Helper()
	o, _ := threeBrokers(t)
	replicatedControl(t, o, config("owner"))
	ad := t.TempDir()
	x := &fixedRig{ad: ad, o: o, config: config}
	x.a = managedOpen(t, ad, config("owner"), o)
	x.b = managedOpen(t, t.TempDir(), config("other"), o)
	provisionDecisions(t, x.a)
	x.left, x.right = txOpen(t, x.a), txOpen(t, x.b)
	return x
}

// prepare steps both participants until each vote is recorded.
func (x *fixedRig) prepare(t *testing.T, key string) txRecord {
	t.Helper()
	txAwait(t, x.right, key, func(d txRecord) bool { return d.Parts[1].PrepareToken != "" })
	// Step only alpha's owner: the coordinator decides once both votes exist.
	d, err := x.left.read(t.Context(), key)
	testkit.Check(t, err)
	for d.Parts[0].PrepareToken == "" {
		x.a.reconcile.Lock()
		err = x.left.participantStep(t, key)
		x.a.reconcile.Unlock()
		if err != nil && !errors.Is(err, errTxPending) {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
		d, err = x.left.read(t.Context(), key)
		testkit.Check(t, err)
	}
	if d.Decision != "" {
		t.Fatalf("decided while preparing: %+v", d)
	}
	return d
}

// participantStep runs a step as a site that never coordinates this key.
func (s *txSite) participantStep(t *testing.T, key string) error {
	other := *s
	other.session = "participant"
	return other.stepLocked(t.Context(), key)
}

func (x *fixedRig) revoke(t *testing.T) jlite.Placement {
	t.Helper()
	revoked, err := x.tryRevoke(t)
	testkit.Check(t, err)
	return revoked
}

func (x *fixedRig) tryRevoke(t *testing.T) (jlite.Placement, error) {
	grant, err := x.b.Placement(t.Context(), "alpha")
	if err != nil {
		return grant, err
	}
	revoked, err := x.b.RevokeOwner(t.Context(), "alpha", grant.Revision)
	if err == nil && (revoked.Revoked == 0 || revoked.OwnershipEpoch != grant.OwnershipEpoch+1) {
		err = fmt.Errorf("revocation: %+v", revoked)
	}
	return revoked, err
}

// withinCut checks that a counted vote is part of the revoked owner's
// authoritative history.
func withinCut(t *testing.T, vote string, revoked jlite.Placement) {
	t.Helper()
	if revoked.FenceToken == "" || commitK(t, vote) > commitK(t, revoked.FenceToken) {
		t.Fatalf("vote %s outside revoked cut %q", vote, revoked.FenceToken)
	}
}

func holdKey(t *testing.T, r *Runtime, name string) string {
	t.Helper()
	h, err := r.controller.hold(name)
	testkit.Check(t, err)
	return h.Key
}

// resolveBeta steps the healthy participant until it reclaims its hold.
func (x *fixedRig) resolveBeta(t *testing.T, key, value string) {
	t.Helper()
	txAwait(t, x.right, key, func(d txRecord) bool { return d.Parts[1].Resolved })
	testkit.Check(t, x.right.step(t.Context(), key))
	if h := holdKey(t, x.b, "beta"); h != "" {
		t.Fatalf("beta still held by %s", h)
	}
	txRead(t, x.right, "beta", value)
}

// A commit across a revoked participant leaves it held offline and the
// record incomplete, across steps, coordinator restarts and takeovers.
func (x *fixedRig) commitStands(t *testing.T, key string) {
	t.Helper()
	for range 3 {
		testkit.Check(t, x.left.step(t.Context(), key))
	}
	if h := holdKey(t, x.a, "alpha"); h != key {
		t.Fatalf("alpha hold %q", h)
	}
	testkit.Check(t, x.a.Close())
	x.a = managedOpen(t, x.ad, x.config("owner"), x.o)
	if h := holdKey(t, x.a, "alpha"); h != key {
		t.Fatalf("alpha hold after restart %q", h)
	}
	// A takeover that tries to abort finds the commit.
	result, err := x.right.abandon(key)
	if err != nil || result.Decision != txCommit || result.Complete {
		t.Fatalf("abort after commit: %+v %v", result, err)
	}
	d, err := txOpen(t, x.a).read(t.Context(), key)
	testkit.Check(t, err)
	if d.Decision != txCommit || d.Parts[0].Resolved || d.Complete {
		t.Fatalf("recovered record: %+v", d)
	}
}

func TestFixedRevokeBeforePrepare(t *testing.T) {
	x := openFixed(t)
	d, err := x.left.begin(t.Context(), newXID(), txBatch("one"))
	testkit.Check(t, err)
	x.revoke(t)
	done := txProgress(t, d.key(), x.left, x.right)
	if done.Decision != txAbort || done.Parts[0].PrepareToken != "" || done.Parts[1].PrepareToken != "" {
		t.Fatalf("revoked before prepare: %+v", done)
	}
	for _, h := range []string{holdKey(t, x.a, "alpha"), holdKey(t, x.b, "beta")} {
		if h != "" {
			t.Fatalf("hold %s after abort", h)
		}
	}
	txRead(t, x.right, "beta", "")
}

func TestFixedRevokeAfterPrepare(t *testing.T) {
	x := openFixed(t)
	d, err := x.left.begin(t.Context(), newXID(), txBatch("one"))
	testkit.Check(t, err)
	prepared := x.prepare(t, d.key())
	revoked := x.revoke(t)
	withinCut(t, prepared.Parts[0].PrepareToken, revoked)
	testkit.Check(t, x.left.step(t.Context(), d.key()))
	decided, err := x.left.read(t.Context(), d.key())
	testkit.Check(t, err)
	if decided.Decision != txAbort {
		t.Fatalf("decision: %+v", decided)
	}
	x.resolveBeta(t, d.key(), "")
	if h := holdKey(t, x.a, "alpha"); h != d.key() {
		t.Fatalf("alpha hold %q", h)
	}
}

// The coordinator checked the placements before the revocation landed, and
// records its commit after it. The vote it counted is inside the cut, so a
// later successor can still apply the commit.
func TestFixedRevokeDuringDecision(t *testing.T) {
	x := openFixed(t)
	d, err := x.left.begin(t.Context(), newXID(), txBatch("one"))
	testkit.Check(t, err)
	prepared := x.prepare(t, d.key())
	for _, p := range prepared.Parts {
		current, err := x.a.Placement(t.Context(), p.Placement.Namespace)
		testkit.Check(t, err)
		if current.Revision != p.Placement.Revision {
			t.Fatal("placement changed before the decision")
		}
	}
	revoked := x.revoke(t)
	prepared.Decision = txCommit
	_, err = x.left.append(t.Context(), prepared)
	testkit.Check(t, err)
	withinCut(t, prepared.Parts[0].PrepareToken, revoked)
	x.resolveBeta(t, d.key(), "one")
	x.commitStands(t, d.key())
}

// The same race without a fixed order. Either outcome is safe; a commit
// must have counted only votes inside the cut.
func TestFixedRevokeRacesDecision(t *testing.T) {
	x := openFixed(t)
	d, err := x.left.begin(t.Context(), newXID(), txBatch("one"))
	testkit.Check(t, err)
	prepared := x.prepare(t, d.key())
	var wg sync.WaitGroup
	var revoked jlite.Placement
	var revokeErr, stepErr error
	wg.Go(func() { revoked, revokeErr = x.tryRevoke(t) })
	wg.Go(func() { stepErr = x.left.step(t.Context(), d.key()) })
	wg.Wait()
	testkit.Check(t, revokeErr)
	if stepErr != nil && !errors.Is(stepErr, jlite.ErrPlacementConflict) {
		t.Fatal(stepErr)
	}
	decided := txAwait(t, x.left, d.key(), func(d txRecord) bool { return d.Decision != "" })
	withinCut(t, prepared.Parts[0].PrepareToken, revoked)
	value := ""
	if decided.Decision == txCommit {
		value = "one"
	}
	t.Logf("decision: %s", decided.Decision)
	x.resolveBeta(t, d.key(), value)
	if decided.Decision == txCommit {
		x.commitStands(t, d.key())
	}
}

func TestFixedRevokeAfterCommit(t *testing.T) {
	x := openFixed(t)
	d, err := x.left.begin(t.Context(), newXID(), txBatch("one"))
	testkit.Check(t, err)
	prepared := x.prepare(t, d.key())
	// This step only records the decision; alpha resolves on a later one.
	testkit.Check(t, x.left.step(t.Context(), d.key()))
	decided, err := x.left.read(t.Context(), d.key())
	testkit.Check(t, err)
	if decided.Decision != txCommit || decided.Parts[0].Resolved {
		t.Fatalf("decision: %+v", decided)
	}
	revoked := x.revoke(t)
	withinCut(t, prepared.Parts[0].PrepareToken, revoked)
	x.resolveBeta(t, d.key(), "one")
	x.commitStands(t, d.key())
}

// A participant with no pinned standby still votes only after its prepare
// is confirmed on the authority chain.
func TestFixedVoteNeedsConfirmation(t *testing.T) {
	x := openFixed(t)
	d, err := x.left.begin(t.Context(), newXID(), txBatch("one"))
	testkit.Check(t, err)
	p, err := x.a.Placement(t.Context(), "alpha")
	testkit.Check(t, err)
	if len(p.Candidates) != 0 || p.Policy.Write != "local" {
		t.Fatalf("expected no pinned standby: %+v", p)
	}
	base, err := x.a.Status("alpha")
	testkit.Check(t, err)
	// Hold alpha's next confirmation, which covers the prepare.
	reached, release := make(chan struct{}), make(chan struct{})
	var held, freed sync.Once
	t.Cleanup(func() { freed.Do(func() { close(release) }) })
	setAuthorityFault(t, func(a authorityRecord, stored bool) error {
		if !stored && a.Namespace == "alpha" && a.Kind == confirmRecord && commitK(t, a.Token) > base.Confirmed {
			held.Do(func() { close(reached) })
			<-release
		}
		return nil
	})
	stepped := make(chan error, 1)
	go func() {
		x.a.reconcile.Lock()
		defer x.a.reconcile.Unlock()
		stepped <- x.left.participantStep(t, d.key())
	}()
	select {
	case <-reached:
	case <-time.After(15 * time.Second):
		t.Fatal("prepare never sought confirmation")
	}
	time.Sleep(500 * time.Millisecond)
	select {
	case err = <-stepped:
		t.Fatalf("step finished without confirmation: %v", err)
	default:
	}
	pending, err := x.left.read(t.Context(), d.key())
	testkit.Check(t, err)
	if pending.Parts[0].PrepareToken != "" {
		t.Fatalf("counted an unconfirmed vote: %+v", pending)
	}
	freed.Do(func() { close(release) })
	if err = <-stepped; err != nil && !errors.Is(err, errTxPending) {
		t.Fatal(err)
	}
	prepared := x.prepare(t, d.key())
	status, err := x.a.Status("alpha")
	testkit.Check(t, err)
	if commitK(t, prepared.Parts[0].PrepareToken) > status.Confirmed {
		t.Fatalf("vote %s beyond confirmed %d", prepared.Parts[0].PrepareToken, status.Confirmed)
	}
	if done := txProgress(t, d.key(), x.left, x.right); done.Decision != txCommit {
		t.Fatal(done)
	}
}
