package jlite

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
)

func switchConfig(node string) Config {
	c := managedConfig(node)
	c.Namespaces[0].Replicas = []string{"replica", "other"}
	c.Namespaces[0].Policy = NamespacePolicy{Read: "at_least", Write: "applied", RequiredStandbys: 1, TimeoutMS: 15000}.normalized()
	return c
}
func switchOpen(t *testing.T, dir string, c Config, o NodeOptions) *Runtime {
	t.Helper()
	r, err := openRuntime(dir, c, o, true)
	checkNative(t, err)
	t.Cleanup(func() { checkNative(t, r.Close()) })
	return r
}

func TestSuccessorRouting(t *testing.T) {
	if raw := os.Getenv("JLITE_PEER"); raw != "" {
		brokerChild(t, raw)
		return
	}
	o, restart := processBrokers(t)
	replicatedControl(t, o, switchConfig("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	ad, bd, cd := t.TempDir(), t.TempDir(), t.TempDir()
	a := switchOpen(t, ad, switchConfig("owner"), o)
	b := switchOpen(t, bd, switchConfig("replica"), o)
	c := switchOpen(t, cd, switchConfig("other"), o)
	req := testWrite()
	name := req.Namespace
	p, err := a.Placement(ctx, name)
	checkNative(t, err)
	first, err := a.Write(ctx, req)
	checkNative(t, err)
	checkNative(t, b.WaitApplied(ctx, name, first.CommitToken))
	checkNative(t, c.WaitApplied(ctx, name, first.CommitToken))
	covered := func(rev uint64) {
		awaitReplication(t, a, func(s NodeStatus) bool {
			if len(s.Standbys) != 2 || s.AssignmentRevision != rev {
				return false
			}
			for _, ack := range s.Standbys {
				if ack.Applied != s.Published {
					return false
				}
			}
			return true
		})
	}
	covered(p.Revision)
	p, err = a.NominateStandby(ctx, name, "replica", p.Revision)
	checkNative(t, err)
	covered(p.Revision)
	checkNative(t, b.Close())
	checkNative(t, c.Close())
	checkNative(t, a.Drain(ctx))
	terminal, err := a.fenceOwner(ctx, name, p.Revision, "replica")
	checkNative(t, err)
	checkNative(t, a.Close())
	// The target restarts with only the durable fence, before native promotion.
	b = switchOpen(t, bd, switchConfig("replica"), o)
	grant, err := b.Placement(ctx, name)
	checkNative(t, err)
	if grant.Owner != "replica" || grant.Revision <= terminal.Revision || grant.OwnershipEpoch != terminal.OwnershipEpoch || len(grant.Replicas) != 1 || grant.Replicas[0] != "other" || grant.Policy != p.Policy {
		t.Fatal(grant)
	}
	if g := grant.Grant; g == nil || g.Revision != terminal.Revision || g.Cut != terminal.FenceToken || g.Source != "owner" || grant.fenced() {
		t.Fatal(grant)
	}
	c = switchOpen(t, cd, switchConfig("other"), o)
	a = switchOpen(t, ad, switchConfig("owner"), o)
	// The retired owner neither serves nor rejoins; it forwards at most.
	if _, err = a.node(name); !errors.Is(err, ErrNotAssigned) {
		t.Fatalf("returning writer: %v", err)
	}
	req.OwnershipEpoch = p.OwnershipEpoch
	if _, err = a.Write(ctx, req); err == nil {
		t.Fatal("retired epoch accepted")
	}
	if _, err = b.Write(ctx, req); !errors.Is(err, ErrOwnershipEpoch) {
		t.Fatal(err)
	}
	req.OwnershipEpoch = grant.OwnershipEpoch
	req.RequestID = "after"
	req.Mutations[0].Key = "after"
	next, err := b.Write(ctx, req)
	checkNative(t, err)
	if next.Acknowledged != "applied" || next.Sequence != first.Sequence+1 {
		t.Fatal(next)
	}
	checkNative(t, c.WaitApplied(ctx, name, next.CommitToken))
	if err = c.WaitApplied(ctx, name, first.CommitToken); err == nil {
		t.Fatal("accepted obsolete history")
	}
	checkNative(t, a.Close())
	checkNative(t, b.Close())
	checkNative(t, c.Close())
	base := transferID{bootstrap: true, namespace: name, grant: grant.Grant, history: grant.Grant.History}
	boot := base.streamName()
	base.bootstrap = false
	restart(controlName, boot, base.streamName(), base.ackStream())
	a = switchOpen(t, ad, switchConfig("owner"), o)
	if _, err = a.node(name); !errors.Is(err, ErrNotAssigned) {
		t.Fatalf("broker crash revived old grant: %v", err)
	}
	b = switchOpen(t, bd, switchConfig("replica"), o)
	c = switchOpen(t, cd, switchConfig("other"), o)
	again, err := b.Write(ctx, req)
	checkNative(t, err)
	if again.Sequence != next.Sequence {
		t.Fatal("replayed write")
	}
	value, err := c.Get(ReadRequest{Namespace: name, Key: "after", CommitToken: next.CommitToken})
	checkNative(t, err)
	if !value.Found {
		t.Fatal("lost successor data")
	}
}

func TestSuccessorPrepared(t *testing.T) {
	for _, choice := range []string{txCommit, txAbort} {
		t.Run(choice, func(t *testing.T) {
			o, restart := processBrokers(t)
			cfg := func(node string) Config {
				c := txConfig(node)
				c.Namespaces[0].Replicas = []string{"replica", "other"}
				return c
			}
			replicatedControl(t, o, cfg("owner"))
			ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
			defer cancel()
			ad, bd, cd := t.TempDir(), t.TempDir(), t.TempDir()
			a := switchOpen(t, ad, cfg("owner"), o)
			b := switchOpen(t, bd, cfg("replica"), o)
			c := switchOpen(t, cd, cfg("other"), o)
			provisionDecisions(t, a)
			left, right := txOpen(t, a), txOpen(t, c)
			p, err := a.Placement(ctx, "alpha")
			checkNative(t, err)
			for {
				nomin, e := a.NominateStandby(ctx, "alpha", "replica", p.Revision)
				if e == nil {
					p = nomin
					break
				}
				if !errors.Is(e, ErrStandbyBehind) || ctx.Err() != nil {
					t.Fatal(e)
				}
				time.Sleep(50 * time.Millisecond)
			}
			d, err := right.begin(ctx, newXID(), txBatch("handoff"))
			checkNative(t, err)
			checkNative(t, right.step(ctx, d.key()))
			voted := txAwait(t, left, d.key(), func(v txRecord) bool { return v.Parts[0].PrepareToken != "" })
			for {
				if e := b.RetryOpen("alpha"); e != nil {
					t.Fatal(e)
				}
				err = b.WaitApplied(ctx, "alpha", voted.Parts[0].PrepareToken)
				if !errors.Is(err, ErrPlacementConflict) {
					break
				}
			}
			checkNative(t, err)
			checkNative(t, a.Drain(ctx))
			for {
				_, err = a.fenceOwner(ctx, "alpha", p.Revision, "replica")
				if !errors.Is(err, ErrStandbyBehind) || ctx.Err() != nil {
					break
				}
				time.Sleep(80 * time.Millisecond)
			}
			if !errors.Is(err, errTxPending) {
				t.Fatalf("undecided: %v", err)
			}
			_, err = right.decide(ctx, voted, choice)
			checkNative(t, err)
			checkNative(t, b.Close())
			for {
				_, err = a.fenceOwner(ctx, "alpha", p.Revision, "replica")
				if !errors.Is(err, ErrStandbyBehind) || ctx.Err() != nil {
					break
				}
				time.Sleep(80 * time.Millisecond)
			}
			checkNative(t, err)
			checkNative(t, a.Close())
			if choice == txCommit {
				checkNative(t, c.Close())
				restart(controlName, txStream)
				c = switchOpen(t, cd, cfg("other"), o)
				right = txOpen(t, c)
				persisted, e := right.read(ctx, d.key())
				checkNative(t, e)
				if persisted.Decision != choice || persisted.Parts[0].Resolved {
					t.Fatal("lost decision or resolved prematurely")
				}
				_, e = right.takeover(ctx, d.key(), persisted.revision)
				checkNative(t, e)
			}
			b = switchOpen(t, bd, cfg("replica"), o)
			want := ""
			if choice == txCommit {
				want = "handoff"
			}
			txRead(t, &txSite{r: b}, "alpha", want)
			if _, err = b.Write(ctx, WriteRequest{Namespace: "alpha", RequestID: "too-early", Mutations: txBatch("blocked")["alpha"]}); !errors.Is(err, errTxHeld) {
				t.Fatalf("admitted before coordinated completion: %v", err)
			}
			for {
				checkNative(t, b.RetryOpen("alpha"))
				current, e := right.read(ctx, d.key())
				checkNative(t, e)
				if current.Parts[0].Resolved {
					if current.Parts[0].ResolutionGrant == nil || current.Parts[0].ResolutionGrant.History == current.Parts[0].History {
						t.Fatal("wrong resolution lineage")
					}
					break
				}
				if ctx.Err() != nil {
					t.Fatal(ctx.Err())
				}
				time.Sleep(100 * time.Millisecond)
			}
			done := txProgress(t, d.key(), right)
			if done.Decision != choice {
				t.Fatal(done)
			}
			checkNative(t, b.RetryOpen("alpha"))
			checkNative(t, b.Close())
			b = switchOpen(t, bd, cfg("replica"), o)
			txRead(t, &txSite{r: b}, "alpha", want)
			txRead(t, right, "beta", want)
			_, err = b.Write(ctx, WriteRequest{Namespace: "alpha", RequestID: "next", Mutations: txBatch("next")["alpha"]})
			checkNative(t, err)
			a = switchOpen(t, ad, cfg("owner"), o)
			if _, err = a.node("alpha"); !errors.Is(err, ErrNotAssigned) {
				t.Fatal(err)
			}
			if final, e := b.Placement(ctx, "alpha"); e != nil || final.Prepared != nil || final.Owner != "replica" {
				t.Fatal(final, e)
			}
		})
	}
}

func TestSuccessorCompetitionAndPartition(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, switchConfig("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	dirs := map[string]string{"owner": t.TempDir(), "replica": t.TempDir(), "other": t.TempDir()}
	a := switchOpen(t, dirs["owner"], switchConfig("owner"), o)
	peers := map[string]*Runtime{}
	for _, id := range []string{"replica", "other"} {
		peers[id] = switchOpen(t, dirs[id], switchConfig(id), o)
	}
	req := testWrite()
	ns := req.Namespace
	v, err := a.Write(ctx, req)
	checkNative(t, err)
	cut, err := decodeToken(v.CommitToken)
	checkNative(t, err)
	p, err := a.Placement(ctx, ns)
	checkNative(t, err)
	wait := func() {
		awaitReplication(t, a, func(s NodeStatus) bool {
			return s.AssignmentRevision == p.Revision && len(s.Standbys) == 2 && s.Standbys[0].Applied >= cut.K && s.Standbys[1].Applied >= cut.K
		})
	}
	for _, id := range []string{"replica", "other"} {
		wait()
		p, err = a.NominateStandby(ctx, ns, id, p.Revision)
		checkNative(t, err)
	}
	wait()
	for _, peer := range peers {
		checkNative(t, peer.Close())
	}
	checkNative(t, a.Drain(ctx))
	type result struct {
		p   Placement
		err error
	}
	results := make(chan result, 2)
	start := make(chan struct{})
	for id := range peers {
		go func() { <-start; terminal, e := a.fenceOwner(ctx, ns, p.Revision, id); results <- result{terminal, e} }()
	}
	close(start)
	x, y := <-results, <-results
	if x.err != nil {
		x, y = y, x
	}
	checkNative(t, x.err)
	if !errors.Is(y.err, ErrOwnerFenced) {
		t.Fatal(y.err)
	}
	winner := x.p.Successor
	checkNative(t, a.Close())
	a = switchOpen(t, dirs["owner"], switchConfig("owner"), o)
	loser := "other"
	if winner == loser {
		loser = "replica"
	}
	proxy, disconnect := partitionBroker(t, o)
	b := switchOpen(t, dirs[winner], switchConfig(winner), proxy)
	c := switchOpen(t, dirs[loser], switchConfig(loser), o)
	if err = c.promoteStandby(ctx, ns, x.p.Revision); !errors.Is(err, ErrPlacementConflict) {
		t.Fatalf("losing candidate promoted: %v", err)
	}
	current, err := b.Placement(ctx, ns)
	checkNative(t, err)
	if current.Owner != winner {
		t.Fatal(current)
	}
	req.RequestID = "before-cut"
	_, err = b.Write(ctx, req)
	checkNative(t, err)
	disconnect()
	// Wait for the control connection to observe the partition.
	for {
		if _, err = b.Placement(ctx, ns); err != nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(20 * time.Millisecond)
	}
	req.RequestID = "after-cut"
	if _, err = b.Write(ctx, req); err == nil {
		t.Fatal("isolated successor admitted write")
	}
	// The standby forwards to the isolated successor instead of taking over.
	if _, err = c.Write(ctx, req); !errors.Is(err, ErrOwnerUnreachable) {
		t.Fatalf("standby write: %v", err)
	}
	checkNative(t, a.RetryOpen(ns))
	if _, err = a.node(ns); !errors.Is(err, ErrNotAssigned) {
		t.Fatal(err)
	}
	checkNative(t, b.Close())
	b = switchOpen(t, dirs[winner], switchConfig(winner), o)
	after, err := b.Placement(ctx, ns)
	checkNative(t, err)
	if after.Revision != current.Revision || after.Owner != winner {
		t.Fatal(after)
	}
	next, err := b.Write(ctx, req)
	checkNative(t, err)
	if next.Sequence != 3 {
		t.Fatal(next)
	}
}
