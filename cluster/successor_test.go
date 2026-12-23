package cluster

import (
	"context"
	"errors"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
	"jlite/internal/transfer"
)

func switchConfig(node string) jlite.Config {
	c := managedConfig(node)
	c.Namespaces[0].Replicas = []string{"replica", "other"}
	c.Namespaces[0].Policy = jlite.NamespacePolicy{Read: "at_least", Write: "applied", RequiredStandbys: 1, TimeoutMS: 15000}.Normalized()
	return c
}

func switchOpen(t *testing.T, dir string, c jlite.Config, o NodeOptions) *Runtime {
	t.Helper()
	r, err := openRuntime(t.Context(), dir, c, o, nil, true)
	testkit.Check(t, err)
	t.Cleanup(func() { testkit.Check(t, r.Close()) })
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
	req := testkit.Write()
	name := req.Namespace
	p, err := a.Placement(ctx, name)
	testkit.Check(t, err)
	first, err := a.Write(ctx, req)
	testkit.Check(t, err)
	testkit.Check(t, b.WaitApplied(ctx, name, first.CommitToken))
	testkit.Check(t, c.WaitApplied(ctx, name, first.CommitToken))
	covered := func(rev uint64) {
		awaitReplication(t, a, func(s jlite.NodeStatus) bool {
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
	testkit.Check(t, err)
	covered(p.Revision)
	testkit.Check(t, b.Close())
	testkit.Check(t, c.Close())
	testkit.Check(t, a.Drain(ctx))
	terminal, err := a.fenceOwner(ctx, name, p.Revision, "replica")
	testkit.Check(t, err)
	testkit.Check(t, a.Close())
	// The target restarts with only the durable fence, before native promotion.
	b = switchOpen(t, bd, switchConfig("replica"), o)
	grant, err := b.Placement(ctx, name)
	testkit.Check(t, err)
	if grant.Owner != "replica" || grant.Revision <= terminal.Revision || grant.OwnershipEpoch != terminal.OwnershipEpoch || len(grant.Replicas) != 1 || grant.Replicas[0] != "other" || grant.Policy != p.Policy {
		t.Fatal(grant)
	}
	if g := grant.Grant; g == nil || g.Revision != terminal.Revision || g.Cut != terminal.FenceToken || g.Source != "owner" || fenced(grant) {
		t.Fatal(grant)
	}
	c = switchOpen(t, cd, switchConfig("other"), o)
	a = switchOpen(t, ad, switchConfig("owner"), o)
	// The retired owner neither serves nor rejoins; it forwards at most.
	if _, err = a.node(name); !errors.Is(err, jlite.ErrNotAssigned) {
		t.Fatalf("returning writer: %v", err)
	}
	req.OwnershipEpoch = p.OwnershipEpoch
	if _, err = a.Write(ctx, req); err == nil {
		t.Fatal("retired epoch accepted")
	}
	if _, err = b.Write(ctx, req); !errors.Is(err, jlite.ErrOwnershipEpoch) {
		t.Fatal(err)
	}
	req.OwnershipEpoch = grant.OwnershipEpoch
	req.RequestID = "after"
	req.Mutations[0].Key = "after"
	next, err := b.Write(ctx, req)
	testkit.Check(t, err)
	if next.Acknowledged != "applied" || next.Sequence != first.Sequence+1 {
		t.Fatal(next)
	}
	testkit.Check(t, c.WaitApplied(ctx, name, next.CommitToken))
	if err = c.WaitApplied(ctx, name, first.CommitToken); err == nil {
		t.Fatal("accepted obsolete history")
	}
	testkit.Check(t, a.Close())
	testkit.Check(t, b.Close())
	testkit.Check(t, c.Close())
	base := transfer.ID{Bootstrap: true, Namespace: name, Grant: grant.Grant, History: grant.Grant.History}
	boot := base.StreamName()
	base.Bootstrap = false
	restart(controlName, boot, base.StreamName(), base.AckStream())
	a = switchOpen(t, ad, switchConfig("owner"), o)
	if _, err = a.node(name); !errors.Is(err, jlite.ErrNotAssigned) {
		t.Fatalf("broker crash revived old grant: %v", err)
	}
	b = switchOpen(t, bd, switchConfig("replica"), o)
	c = switchOpen(t, cd, switchConfig("other"), o)
	again, err := b.Write(ctx, req)
	testkit.Check(t, err)
	if again.Sequence != next.Sequence {
		t.Fatal("replayed write")
	}
	value, err := c.Get(jlite.ReadRequest{Namespace: name, Key: "after", CommitToken: next.CommitToken})
	testkit.Check(t, err)
	if !value.Found {
		t.Fatal("lost successor data")
	}
}

// The successor resolves the prepared transactions it inherits. One on main
// holds main until the transaction completes; one on a store holds only
// that store. With both, two transactions transfer together and take
// opposite decisions. With span, one transaction holds main and the store.
func TestSuccessorPrepared(t *testing.T) {
	for _, members := range []string{"main", "store", "both", "span"} {
		for _, choice := range []string{txCommit, txAbort} {
			t.Run(members+"/"+choice, func(t *testing.T) { successorPrepared(t, members, choice) })
		}
	}
}

// handoff is a transaction alpha's owner hands to its successor. main
// reports whether it writes alpha's main, and object names the object it
// stores in alpha's store, if any; betaObject the one it stores in beta's
// store, empty for beta's main.
type handoff struct {
	d                  txRecord
	choice, value      string
	main               bool
	object, betaObject string
}

func (h *handoff) want() string {
	if h.choice == txCommit {
		return h.value
	}
	return ""
}

func successorPrepared(t *testing.T, members, choice string) {
	o, restart := processBrokers(t)
	cfg := func(node string) jlite.Config {
		c := txConfig(node)
		if members != "main" {
			c = txStoreConfig(node)
		}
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
	testkit.Check(t, err)
	for {
		nomin, e := a.NominateStandby(ctx, "alpha", "replica", p.Revision)
		if e == nil {
			p = nomin
			break
		}
		if !errors.Is(e, jlite.ErrStandbyBehind) || ctx.Err() != nil {
			t.Fatal(e)
		}
		time.Sleep(50 * time.Millisecond)
	}
	var hs []*handoff
	add := func(value, choice string, alphaMain, alphaStore, betaStore bool) {
		h := &handoff{choice: choice, value: value, main: alphaMain}
		batch := txBatch(value)
		if alphaStore {
			var object jlite.Mutation
			object, h.object = txObject(t, "alpha", value)
			main := batch["alpha"]
			batch["alpha"] = []jlite.Mutation{object}
			if alphaMain {
				batch["alpha"] = append(batch["alpha"], main...)
			}
		}
		if betaStore {
			batch["beta"] = []jlite.Mutation{{}}
			batch["beta"][0], h.betaObject = txObject(t, "beta", value)
		}
		d, err := right.begin(ctx, newXID(), batch)
		testkit.Check(t, err)
		testkit.Check(t, right.step(ctx, d.key()))
		h.d = txAwait(t, left, d.key(), func(v txRecord) bool { return v.Parts[0].PrepareToken != "" })
		hs = append(hs, h)
	}
	other := txAbort
	if choice == txAbort {
		other = txCommit
	}
	switch members {
	case "main":
		add("handoff", choice, true, false, false)
	case "store":
		add("handoff", choice, false, true, false)
	case "both":
		add("handoff", choice, false, true, false)
		add("second", other, true, false, true)
	case "span":
		add("handoff", choice, true, true, false)
	}
	for {
		if e := b.RetryOpen("alpha"); e != nil {
			t.Fatal(e)
		}
		err = b.WaitApplied(ctx, "alpha", hs[len(hs)-1].d.Parts[0].PrepareToken)
		if !errors.Is(err, jlite.ErrPlacementConflict) {
			break
		}
	}
	testkit.Check(t, err)
	testkit.Check(t, a.Drain(ctx))
	for {
		_, err = a.fenceOwner(ctx, "alpha", p.Revision, "replica")
		if !errors.Is(err, jlite.ErrStandbyBehind) || ctx.Err() != nil {
			break
		}
		time.Sleep(80 * time.Millisecond)
	}
	if !errors.Is(err, errTxPending) {
		t.Fatalf("undecided: %v", err)
	}
	for _, h := range hs {
		_, err = right.decide(ctx, h.d, h.choice)
		testkit.Check(t, err)
	}
	testkit.Check(t, b.Close())
	for {
		_, err = a.fenceOwner(ctx, "alpha", p.Revision, "replica")
		if !errors.Is(err, jlite.ErrStandbyBehind) || ctx.Err() != nil {
			break
		}
		time.Sleep(80 * time.Millisecond)
	}
	testkit.Check(t, err)
	if fenced, e := a.Placement(ctx, "alpha"); e != nil || len(fenced.Prepared) != len(hs) {
		t.Fatal("transfers", fenced, e)
	}
	testkit.Check(t, a.Close())
	if choice == txCommit {
		testkit.Check(t, c.Close())
		restart(controlName, txStream)
		c = switchOpen(t, cd, cfg("other"), o)
		right = txOpen(t, c)
		for _, h := range hs {
			persisted, e := right.read(ctx, h.d.key())
			testkit.Check(t, e)
			if persisted.Decision != h.choice || persisted.Parts[0].Resolved {
				t.Fatal("lost decision or resolved prematurely")
			}
			_, e = right.takeover(ctx, h.d.key(), persisted.revision)
			testkit.Check(t, e)
		}
	}
	if members == "main" && choice == txAbort {
		// A successor can need longer than one request to open its history,
		// for example while its new streams elect leaders.
		var slow sync.Once
		setAuthorityFault(t, func(a authorityRecord, _ bool) error {
			if a.Owner == "replica" && a.Kind == confirmRecord {
				slow.Do(func() { time.Sleep(o.Broker.RequestTimeout + time.Second) })
			}
			return nil
		})
	}
	b = switchOpen(t, bd, cfg("replica"), o)
	// alpha checks the transactions' effects on the successor.
	alpha := func() {
		t.Helper()
		for _, h := range hs {
			if h.main {
				txRead(t, &txSite{r: b}, "alpha", h.want())
			}
			if h.object != "" && txObjectFound(t, b, "alpha", h.object) != (h.choice == txCommit) {
				t.Fatalf("object after %s", h.choice)
			}
		}
	}
	alpha()
	if members == "span" {
		// Each carried transaction names its members, and no two share one.
		carried, e := b.Placement(ctx, "alpha")
		testkit.Check(t, e)
		if len(carried.Prepared) != 1 || !slices.Equal(carried.Prepared[0].Members, []jlite.StoreSpec{{}, txStoreSpec}) || !validEpoch(carried, 0) {
			t.Fatalf("carried transfer: %+v", carried)
		}
		ref := carried.Prepared[0]
		second := ref
		second.Key, second.Members = jlite.NewTransactionID(), []jlite.StoreSpec{txStoreSpec}
		unnamed := ref
		unnamed.Members = nil
		for _, invalid := range [][]jlite.PreparedTransfer{{ref, second}, {unnamed}} {
			carried.Prepared = invalid
			if validEpoch(carried, 0) {
				t.Fatalf("accepted transfers %+v", invalid)
			}
		}
	}
	// Only the held members refuse writes until completion.
	mainHeld := slices.ContainsFunc(hs, func(h *handoff) bool { return h.main })
	probes := []struct {
		held bool
		req  jlite.WriteRequest
	}{{mainHeld, jlite.WriteRequest{Namespace: "alpha", RequestID: "early-main", Mutations: []jlite.Mutation{{Operation: jlite.Put, Key: "beside", Value: []byte("main")}}}}}
	if members != "main" {
		blocked, _ := txObject(t, "alpha", "blocked")
		probes = append(probes, struct {
			held bool
			req  jlite.WriteRequest
		}{true, jlite.WriteRequest{Namespace: "alpha", RequestID: "early-object", Mutations: []jlite.Mutation{blocked}}})
	}
	for _, probe := range probes {
		if _, err = b.Write(ctx, probe.req); probe.held != errors.Is(err, engine.ErrTxHeld) || !probe.held && err != nil {
			t.Fatalf("%s before coordinated completion: %v", probe.req.RequestID, err)
		}
	}
	for resolved := 0; resolved < len(hs); {
		testkit.Check(t, b.RetryOpen("alpha"))
		resolved = 0
		for _, h := range hs {
			current, e := right.read(ctx, h.d.key())
			testkit.Check(t, e)
			if current.Parts[0].Resolved {
				if current.Parts[0].ResolutionGrant == nil || current.Parts[0].ResolutionGrant.History == current.Parts[0].History {
					t.Fatal("wrong resolution lineage")
				}
				resolved++
			}
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, h := range hs {
		if done := txProgress(t, h.d.key(), right); done.Decision != h.choice {
			t.Fatal(done)
		}
	}
	testkit.Check(t, b.RetryOpen("alpha"))
	testkit.Check(t, b.Close())
	b = switchOpen(t, bd, cfg("replica"), o)
	alpha()
	for _, h := range hs {
		if h.betaObject == "" {
			txRead(t, right, "beta", h.want())
		} else if txObjectFound(t, c, "beta", h.betaObject) != (h.choice == txCommit) {
			t.Fatalf("beta object after %s", h.choice)
		}
	}
	_, err = b.Write(ctx, jlite.WriteRequest{Namespace: "alpha", RequestID: "next", Mutations: txBatch("next")["alpha"]})
	testkit.Check(t, err)
	if members != "main" {
		next, _ := txObject(t, "alpha", "next")
		_, err = b.Write(ctx, jlite.WriteRequest{Namespace: "alpha", RequestID: "next-object", Mutations: []jlite.Mutation{next}})
		testkit.Check(t, err)
	}
	a = switchOpen(t, ad, cfg("owner"), o)
	if _, err = a.node("alpha"); !errors.Is(err, jlite.ErrNotAssigned) {
		t.Fatal(err)
	}
	if final, e := b.Placement(ctx, "alpha"); e != nil || len(final.Prepared) != 0 || final.Owner != "replica" {
		t.Fatal(final, e)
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
	req := testkit.Write()
	ns := req.Namespace
	v, err := a.Write(ctx, req)
	testkit.Check(t, err)
	cut, err := engine.DecodeToken(v.CommitToken)
	testkit.Check(t, err)
	p, err := a.Placement(ctx, ns)
	testkit.Check(t, err)
	wait := func() {
		awaitReplication(t, a, func(s jlite.NodeStatus) bool {
			return s.AssignmentRevision == p.Revision && len(s.Standbys) == 2 && s.Standbys[0].Applied >= cut.K && s.Standbys[1].Applied >= cut.K
		})
	}
	for _, id := range []string{"replica", "other"} {
		wait()
		p, err = a.NominateStandby(ctx, ns, id, p.Revision)
		testkit.Check(t, err)
	}
	wait()
	for _, peer := range peers {
		testkit.Check(t, peer.Close())
	}
	testkit.Check(t, a.Drain(ctx))
	type result struct {
		p   jlite.Placement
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
	testkit.Check(t, x.err)
	if !errors.Is(y.err, jlite.ErrOwnerFenced) {
		t.Fatal(y.err)
	}
	winner := x.p.Successor
	testkit.Check(t, a.Close())
	a = switchOpen(t, dirs["owner"], switchConfig("owner"), o)
	loser := "other"
	if winner == loser {
		loser = "replica"
	}
	proxy, disconnect := partitionBroker(t, o)
	b := switchOpen(t, dirs[winner], switchConfig(winner), proxy)
	c := switchOpen(t, dirs[loser], switchConfig(loser), o)
	if err = c.promoteStandby(ctx, ns, x.p.Revision); !errors.Is(err, jlite.ErrPlacementConflict) {
		t.Fatalf("losing candidate promoted: %v", err)
	}
	current, err := b.Placement(ctx, ns)
	testkit.Check(t, err)
	if current.Owner != winner {
		t.Fatal(current)
	}
	req.RequestID = "before-cut"
	_, err = b.Write(ctx, req)
	testkit.Check(t, err)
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
	if _, err = c.Write(ctx, req); !errors.Is(err, jlite.ErrOwnerUnreachable) {
		t.Fatalf("standby write: %v", err)
	}
	testkit.Check(t, a.RetryOpen(ns))
	if _, err = a.node(ns); !errors.Is(err, jlite.ErrNotAssigned) {
		t.Fatal(err)
	}
	testkit.Check(t, b.Close())
	b = switchOpen(t, dirs[winner], switchConfig(winner), o)
	after, err := b.Placement(ctx, ns)
	testkit.Check(t, err)
	if after.Revision != current.Revision || after.Owner != winner {
		t.Fatal(after)
	}
	next, err := b.Write(ctx, req)
	testkit.Check(t, err)
	if next.Sequence != 3 {
		t.Fatal(next)
	}
}
