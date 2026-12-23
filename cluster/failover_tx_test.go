package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
)

// lostOwner is alpha's owner a with two nominated standbys: b, which fails
// over automatically, and c, which also owns beta. No node runs the
// transaction worker until start, so a test chooses where the owner dies.
type lostOwner struct {
	t       *testing.T
	ctx     context.Context
	o       NodeOptions
	ad, cd  string
	a, b, c *Runtime
	left    *txSite // on a
	right   *txSite // on c
	first   jlite.WriteResult
}

func openLostOwner(t *testing.T) *lostOwner {
	t.Helper()
	o, _ := threeBrokers(t)
	replicatedControl(t, o, lostOwnerConfig("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	t.Cleanup(cancel)
	x := &lostOwner{t: t, ctx: ctx, o: o, ad: t.TempDir(), cd: t.TempDir()}
	auto := o
	auto.FailoverAfter = time.Second
	x.a = managedOpen(t, x.ad, lostOwnerConfig("owner"), o)
	x.b = managedOpen(t, t.TempDir(), lostOwnerConfig("replica"), auto)
	x.c = managedOpen(t, x.cd, lostOwnerConfig("other"), o)
	provisionDecisions(t, x.a)
	x.left, x.right = txOpen(t, x.a), txOpen(t, x.c)
	x.retry("first write", func() (err error) { x.first, err = x.a.Write(ctx, lostOwnerWrite("alpha", "first")); return err })
	x.nominate(x.a, "replica")
	x.nominate(x.a, "other")
	return x
}

func lostOwnerConfig(node string) jlite.Config {
	c := txStoreConfig(node)
	c.Namespaces[0].Replicas = []string{"replica", "other"}
	return c.Normalized()
}

func lostOwnerWrite(namespace, id string) jlite.WriteRequest {
	return jlite.WriteRequest{Namespace: namespace, RequestID: id, Mutations: []jlite.Mutation{{Operation: jlite.Put, Key: id, Value: []byte(id)}}}
}

func (x *lostOwner) retry(what string, f func() error) {
	x.t.Helper()
	for {
		err := f()
		if err == nil {
			return
		}
		if x.ctx.Err() != nil {
			s, _ := x.b.Status("alpha")
			x.t.Fatalf("%s: %v (%s)", what, err, s.PlacementError)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (x *lostOwner) nominate(owner *Runtime, node string) {
	x.t.Helper()
	x.retry("nominate "+node, func() error {
		p, err := owner.Placement(x.ctx, "alpha")
		if err == nil {
			_, err = owner.NominateStandby(x.ctx, "alpha", node, p.Revision)
		}
		return err
	})
}

// start runs the transaction worker of r.
func (x *lostOwner) start(r *Runtime) {
	r.retries.Add(1)
	go r.runTransactions()
}

func (x *lostOwner) step(s *txSite, d txRecord) txRecord {
	x.t.Helper()
	x.retry("step", func() error { return s.step(x.ctx, d.key()) })
	d, err := s.read(x.ctx, d.key())
	testkit.Check(x.t, err)
	return d
}

// native runs the owner's local part of d without recording it, as an owner
// that dies between the two, and returns its token.
func (x *lostOwner) native(d txRecord) string {
	x.t.Helper()
	x.a.reconcile.Lock()
	defer x.a.reconcile.Unlock()
	n, err := x.a.node("alpha")
	testkit.Check(x.t, err)
	status, err := n.Status()
	testkit.Check(x.t, err)
	p := d.Parts[0]
	testkit.Check(x.t, x.left.local(d, &p, n, status))
	if p.Resolved {
		return p.ResolutionToken
	}
	return p.PrepareToken
}

// received waits until both standbys applied the owner's token.
func (x *lostOwner) received(token string) {
	x.t.Helper()
	if token == "" {
		x.t.Fatal("no native token")
	}
	for _, r := range []*Runtime{x.b, x.c} {
		x.retry("receive", func() error { return r.WaitApplied(x.ctx, "alpha", token) })
	}
}

// The points at which the owner dies, in protocol order.
const (
	lostUnprepared = iota // before it prepares
	lostPrepared          // prepared, vote not recorded
	lostVoted             // vote recorded, undecided
	lostDecided           // commit recorded, not applied
	lostApplied           // commit applied, resolution not recorded
)

// run drives a transaction coordinated by coordinator up to stage.
func (x *lostOwner) run(coordinator *txSite, batch map[string][]jlite.Mutation, stage int) txRecord {
	x.t.Helper()
	d, err := coordinator.begin(x.ctx, newXID(), batch)
	testkit.Check(x.t, err)
	d = x.step(x.right, d)
	switch stage {
	case lostUnprepared:
		return d
	case lostPrepared:
		x.received(x.native(d))
		return d
	}
	d = x.step(x.left, d)
	x.received(d.Parts[0].PrepareToken)
	if stage == lostVoted {
		if d.Parts[1].PrepareToken == "" || d.Decision != "" {
			x.t.Fatalf("votes: %+v", d)
		}
		return d
	}
	if d = x.step(coordinator, d); d.Decision != txCommit || d.Parts[0].Resolved {
		x.t.Fatalf("decision: %+v", d)
	}
	if stage == lostApplied {
		x.received(x.native(d))
	}
	return d
}

// failover waits until node owns alpha and returns its placement.
func (x *lostOwner) failover(node string) (p jlite.Placement) {
	x.t.Helper()
	x.retry("failover to "+node, func() (err error) {
		if p, err = x.c.Placement(x.ctx, "alpha"); err == nil && (p.Owner != node || fenced(p)) {
			err = jlite.ErrPlacementConflict
		}
		return err
	})
	return p
}

func (x *lostOwner) value(r *Runtime, namespace, want string) {
	x.t.Helper()
	v, err := r.Get(jlite.ReadRequest{Namespace: namespace, Key: "key"})
	testkit.Check(x.t, err)
	if v.Found != (want != "") || string(v.Value) != want {
		x.t.Fatalf("%s holds %q, want %q", namespace, v.Value, want)
	}
}

// checkResolved checks that owner recorded alpha's part of a completed
// transaction and that nothing is left prepared on it.
func (x *lostOwner) checkResolved(owner *Runtime, d txRecord, decision string) {
	x.t.Helper()
	result := awaitComplete(x.t, x.c, d.key())
	if result.Decision != decision {
		x.t.Fatalf("decision %q, want %q", result.Decision, decision)
	}
	d, err := x.right.read(x.ctx, d.key())
	testkit.Check(x.t, err)
	p, err := owner.Placement(x.ctx, "alpha")
	testkit.Check(x.t, err)
	if g := d.Parts[0].ResolutionGrant; g == nil || *g != *p.Grant || len(p.Prepared) != 0 {
		x.t.Fatalf("resolution grant %+v under %+v", g, p)
	}
	if decision == txCommit {
		v, err := x.c.Read(x.ctx, jlite.ReadRequest{Namespace: "alpha", Key: "key", CommitToken: result.Tokens["alpha"]})
		if err != nil || string(v.Value) != "value" {
			x.t.Fatalf("read with the committed token: %+v %v", v, err)
		}
	}
	n, err := owner.node("alpha")
	testkit.Check(x.t, err)
	testkit.Check(x.t, n.writer.Locked(func(db *zova.DB) error {
		list, err := db.PreparedTransactions()
		if err == nil && len(list) != 0 {
			x.t.Errorf("still prepared: %+v", list)
		}
		return err
	}))
	awaitFree(x.t, x.c, "beta")
}

// checkRejoined adds the returned owner a as a standby of owner and checks
// that it follows the successor's history with its old copy set aside.
func (x *lostOwner) checkRejoined(owner *Runtime) {
	x.t.Helper()
	x.retry("add the old owner", func() error {
		p, err := owner.Placement(x.ctx, "alpha")
		if err == nil {
			_, err = owner.AddStandby(x.ctx, "alpha", "owner", p.Revision)
		}
		return err
	})
	var w jlite.WriteResult
	x.retry("write after the rejoin", func() (err error) {
		w, err = owner.Write(x.ctx, lostOwnerWrite("alpha", "rejoined"))
		return err
	})
	x.retry("old owner follows", func() error { return x.a.WaitApplied(x.ctx, "alpha", w.CommitToken) })
	awaitFree(x.t, x.a, "alpha")
	retired, err := filepath.Glob(filepath.Join(x.ad, "retired", "alpha.*", "main.zova"))
	if err != nil || len(retired) != 1 {
		x.t.Fatalf("retired copies %v %v", retired, err)
	}
}

// An owner that dies anywhere inside a transaction is replaced
// automatically. The successor applies a recorded commit, aborts anything
// undecided, accepts writes at once and completes the transaction, also when
// the dead owner coordinated it. The old owner can then rejoin as a standby.
func TestFailoverPreparedTransaction(t *testing.T) {
	for _, tc := range []struct {
		name        string
		ownerLeads  bool
		stage       int
		decision    string
		interrupted bool
	}{
		{"before prepare", true, lostUnprepared, txAbort, false},
		{"vote not recorded", true, lostPrepared, txAbort, false},
		{"undecided", true, lostVoted, txAbort, false},
		{"undecided elsewhere", false, lostVoted, txAbort, false},
		{"committed", false, lostDecided, txCommit, false},
		{"committed by the owner", true, lostDecided, txCommit, false},
		{"resolution not recorded", true, lostApplied, txCommit, false},
		{"interrupted promotion", true, lostDecided, txCommit, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := openLostOwner(t)
			coordinator := x.right
			if tc.ownerLeads {
				coordinator = x.left
			}
			d := x.run(coordinator, txBatch("value"), tc.stage)
			if tc.interrupted {
				failed := false
				fault := func(stage string) error {
					if stage != "enabled" || failed {
						return nil
					}
					failed = true
					return errors.New("interrupted")
				}
				promotionFault.Store(&fault)
				t.Cleanup(func() { promotionFault.Store(nil) })
			}
			testkit.Check(t, x.a.Close())
			x.start(x.b)
			x.start(x.c)
			p := x.failover("replica")
			if p.Grant == nil || p.Grant.Source != "owner" {
				t.Fatalf("successor placement %+v", p)
			}
			want, sequence := "", x.first.Sequence+1
			if tc.decision == txCommit {
				want, sequence = "value", sequence+1
			}
			// The transaction is resolved before the successor serves.
			w, err := x.b.Write(x.ctx, lostOwnerWrite("alpha", "next"))
			testkit.Check(t, err)
			if w.Sequence != sequence {
				t.Fatalf("successor sequence %d, want %d", w.Sequence, sequence)
			}
			x.value(x.b, "alpha", want)
			x.checkResolved(x.b, d, tc.decision)
			x.value(x.c, "beta", want)
			_, err = x.c.Write(x.ctx, lostOwnerWrite("beta", "next"))
			testkit.Check(t, err)

			// The old owner returns to a namespace it no longer hosts, and
			// its worker leaves the transaction alone.
			x.a = managedOpen(t, x.ad, lostOwnerConfig("owner"), x.o)
			x.start(x.a)
			x.retry("old owner detaches", func() error {
				if _, err := x.a.node("alpha"); !errors.Is(err, jlite.ErrNotAssigned) {
					return errors.New("still hosted")
				}
				return nil
			})
			x.retry("old owner settles", func() error {
				value, err := x.a.controller.txValue("cursor")
				if err != nil {
					return err
				}
				var work txWork
				if value == "" || json.Unmarshal([]byte(value), &work) != nil || work.Cursor == 0 || len(work.Retry) != 0 {
					return errors.New("transactions still retried: " + value)
				}
				return nil
			})
			x.checkRejoined(x.b)
		})
	}
}

// The decision alone lets the old owner rejoin. The successor records its
// resolution only after every standby received it, including the old owner.
func TestFailoverPreparedRejoin(t *testing.T) {
	x := openLostOwner(t)
	d := x.run(x.left, txBatch("value"), lostVoted)
	x.a.reconcile.Lock()
	err := x.a.rejoin(x.ctx, "alpha")
	x.a.reconcile.Unlock()
	if !errors.Is(err, engine.ErrTxHeld) {
		t.Fatalf("rejoin with an undecided transaction: %v", err)
	}
	testkit.Check(t, x.a.Close())
	x.failover("replica")
	x.a = managedOpen(t, x.ad, lostOwnerConfig("owner"), x.o)
	x.start(x.a)
	x.checkRejoined(x.b)
	if d, err = x.right.read(x.ctx, d.key()); err != nil || d.Decision != txAbort || d.Parts[0].Resolved {
		t.Fatalf("resolution recorded early: %+v %v", d, err)
	}
	x.start(x.b)
	x.start(x.c)
	x.checkResolved(x.b, d, txAbort)
	x.value(x.b, "alpha", "")
}

// Transactions on main and on a store of one namespace fail over together
// and take opposite decisions.
func TestFailoverPreparedStore(t *testing.T) {
	x := openLostOwner(t)
	batch := txBatch("value")
	commit := x.run(x.right, batch, lostDecided)
	// Beta's main stays held by the first transaction until it resolves.
	x.step(x.right, commit)
	x.step(x.right, commit)
	object, id := txObject(t, "alpha", "undecided")
	abort := x.run(x.left, map[string][]jlite.Mutation{"alpha": {object}, "beta": txBatch("undecided")["beta"]}, lostVoted)
	testkit.Check(t, x.a.Close())
	x.start(x.b)
	x.start(x.c)
	x.failover("replica")
	_, err := x.b.Write(x.ctx, lostOwnerWrite("alpha", "next"))
	testkit.Check(t, err)
	next, _ := txObject(t, "alpha", "next")
	_, err = x.b.Write(x.ctx, jlite.WriteRequest{Namespace: "alpha", RequestID: "object", Mutations: []jlite.Mutation{next}})
	testkit.Check(t, err)
	x.value(x.b, "alpha", "value")
	if txObjectFound(t, x.b, "alpha", id) {
		t.Fatal("undecided object survived")
	}
	x.checkResolved(x.b, commit, txCommit)
	x.checkResolved(x.b, abort, txAbort)
	x.value(x.c, "beta", "value")
}

// A transaction on main and a store of one namespace fails over as one: the
// successor applies both parts or neither, before it serves.
func TestFailoverPreparedSpan(t *testing.T) {
	for _, tc := range []struct {
		name, decision string
		stage          int
	}{{"undecided", txAbort, lostVoted}, {"committed", txCommit, lostDecided}} {
		t.Run(tc.name, func(t *testing.T) {
			x := openLostOwner(t)
			batch, id := txSpan(t, "value")
			d := x.run(x.right, batch, tc.stage)
			testkit.Check(t, x.a.Close())
			x.start(x.b)
			x.start(x.c)
			x.failover("replica")
			want, sequence := "", x.first.Sequence+1
			if tc.decision == txCommit {
				want, sequence = "value", sequence+1
			}
			next, _ := txObject(t, "alpha", "next")
			write := lostOwnerWrite("alpha", "next")
			write.Mutations = append(write.Mutations, next)
			w, err := x.b.Write(x.ctx, write)
			testkit.Check(t, err)
			if w.Sequence != sequence {
				t.Fatalf("successor sequence %d, want %d", w.Sequence, sequence)
			}
			x.value(x.b, "alpha", want)
			if txObjectFound(t, x.b, "alpha", id) != (tc.decision == txCommit) {
				t.Fatalf("object after %s", tc.decision)
			}
			x.checkResolved(x.b, d, tc.decision)
			x.value(x.c, "beta", want)
		})
	}
}

// A successor that dies after it takes over an inherited transaction, but
// before it records the resolution, is itself replaced, and the next owner
// records and completes it.
func TestFailoverPreparedTwice(t *testing.T) {
	x := openLostOwner(t)
	d := x.run(x.left, txBatch("value"), lostDecided)
	testkit.Check(t, x.a.Close())
	x.failover("replica")
	w, err := x.b.Write(x.ctx, lostOwnerWrite("alpha", "between"))
	testkit.Check(t, err)
	x.nominate(x.b, "other")
	x.retry("apply between", func() error { return x.c.WaitApplied(x.ctx, "alpha", w.CommitToken) })
	if d = x.step(txOpen(t, x.b), d); d.Coordinator != "replica" || d.Parts[0].Resolved {
		t.Fatalf("takeover: %+v", d)
	}
	testkit.Check(t, x.c.Close())
	auto := x.o
	auto.FailoverAfter = time.Second
	x.c = managedOpen(t, x.cd, lostOwnerConfig("other"), auto)
	x.right = txOpen(t, x.c)
	x.retry("apply between", func() error { return x.c.WaitApplied(x.ctx, "alpha", w.CommitToken) })
	testkit.Check(t, x.b.Close())
	x.start(x.c)
	x.failover("other")
	next, err := x.c.Write(x.ctx, lostOwnerWrite("alpha", "next"))
	testkit.Check(t, err)
	if next.Sequence != w.Sequence+1 {
		t.Fatalf("sequence %d after %d", next.Sequence, w.Sequence)
	}
	x.value(x.c, "alpha", "value")
	x.checkResolved(x.c, d, txCommit)
}
