package cluster

import (
	"errors"
	"fmt"
	"testing"

	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
)

const txStoreName = "media"

var txStoreSpec = jlite.StoreSpec{Role: "object", Name: txStoreName}

// txStoreConfig gives both transaction namespaces an object store.
func txStoreConfig(node string) jlite.Config {
	c := txConfig(node)
	for i := range c.Namespaces {
		c.Namespaces[i].Stores = []jlite.StoreSpec{txStoreSpec}
	}
	return c.Normalized()
}

// txObject returns the mutation that stores value as an object of the
// namespace's store, and the object's ID.
func txObject(t *testing.T, namespace, value string) (jlite.Mutation, string) {
	t.Helper()
	id, reqs, err := jlite.ObjectRequests(namespace, txStoreName, "object-"+value, []byte(value), txStoreConfig("owner").Limits)
	testkit.Check(t, err)
	if len(reqs) != 1 || len(reqs[0].Mutations) != 1 {
		t.Fatalf("object requests %+v", reqs)
	}
	return reqs[0].Mutations[0], id
}

func txObjectFound(t *testing.T, r *Runtime, namespace, id string) bool {
	t.Helper()
	v, err := r.Get(jlite.ReadRequest{Namespace: namespace, Store: txStoreName, Object: id})
	testkit.Check(t, err)
	return v.Found
}

// A transaction that writes a store holds only that store: main stays
// writable while it is prepared, also after the owner restarts.
func TestStoreTransaction(t *testing.T) {
	x := openFixedWith(t, txStoreConfig)
	ctx := t.Context()
	object, id := txObject(t, "alpha", "one")
	batch := txBatch("one")
	batch["alpha"] = []jlite.Mutation{object}
	d, err := x.left.begin(ctx, newXID(), batch)
	testkit.Check(t, err)
	prepared := x.prepare(t, d.key())

	held := func() {
		t.Helper()
		h := onlyHold(t, x.a, "alpha")
		if h.Key != d.key() || h.Store == nil || *h.Store != txStoreSpec {
			t.Fatalf("alpha hold %+v", h)
		}
		_, err = x.a.Write(ctx, jlite.WriteRequest{Namespace: "alpha", RequestID: "beside", Mutations: txBatch("main")["alpha"]})
		testkit.Check(t, err)
		other, _ := txObject(t, "alpha", "two")
		if _, err = x.a.Write(ctx, jlite.WriteRequest{Namespace: "alpha", RequestID: "two", Mutations: []jlite.Mutation{other}}); !errors.Is(err, engine.ErrTxHeld) {
			t.Fatalf("store write while held: %v", err)
		}
	}
	held()
	// Beta's transaction writes main, which stays held.
	if _, err = x.b.Write(ctx, jlite.WriteRequest{Namespace: "beta", RequestID: "blocked", Mutations: txBatch("blocked")["beta"]}); !errors.Is(err, engine.ErrTxHeld) {
		t.Fatalf("main write while held: %v", err)
	}
	// Restart alpha's owner after the decision and before its resolution;
	// a new coordinator session takes the record over.
	_, err = x.left.decide(ctx, prepared, txCommit)
	testkit.Check(t, err)
	testkit.Check(t, x.a.Close())
	x.a = managedOpen(t, x.ad, x.config("owner"), x.o)
	x.left = txOpen(t, x.a)
	held()
	decided, err := x.left.read(ctx, d.key())
	testkit.Check(t, err)
	_, err = x.left.takeover(ctx, d.key(), decided.revision)
	testkit.Check(t, err)

	done := txProgress(t, d.key(), x.left, x.right)
	if done.Decision != txCommit {
		t.Fatalf("decision: %+v", done)
	}
	if !txObjectFound(t, x.a, "alpha", id) {
		t.Fatal("committed object missing")
	}
	// The store read accepts the namespace's resolution token.
	token := txResult(done).Tokens["alpha"]
	if v, err := x.a.Get(jlite.ReadRequest{Namespace: "alpha", Store: txStoreName, Object: id, CommitToken: token}); err != nil || !v.Found {
		t.Fatalf("store read at %q: %+v %v", token, v, err)
	}
	txRead(t, x.left, "alpha", "main")
	txRead(t, x.right, "beta", "one")
	awaitFree(t, x.a, "alpha")
	other, _ := txObject(t, "alpha", "two")
	_, err = x.a.Write(ctx, jlite.WriteRequest{Namespace: "alpha", RequestID: "two", Mutations: []jlite.Mutation{other}})
	testkit.Check(t, err)

	// A store the participant lacks is a deterministic no.
	missing, missingID := txObject(t, "alpha", "three")
	missing.Store = "missing"
	batch = txBatch("three")
	batch["alpha"] = []jlite.Mutation{missing}
	d, err = x.left.begin(ctx, newXID(), batch)
	testkit.Check(t, err)
	done = txProgress(t, d.key(), x.left, x.right)
	if done.Decision != txAbort || !done.Parts[0].Rejected || txResult(done).Tokens != nil {
		t.Fatalf("unknown store: %+v", done)
	}
	if txObjectFound(t, x.a, "alpha", missingID) {
		t.Fatal("aborted object visible")
	}
	txRead(t, x.right, "beta", "one")
}

// Transactions on disjoint members of one namespace prepare and resolve
// concurrently, also across an owner restart; one on a held member votes no.
func TestConcurrentMemberTransactions(t *testing.T) {
	x := openFixedWith(t, txStoreConfig)
	ctx := t.Context()
	// The first writes alpha's store and beta's main, the second alpha's
	// main and beta's store.
	alphaObject, alphaID := txObject(t, "alpha", "first")
	first := txBatch("first")
	first["alpha"] = []jlite.Mutation{alphaObject}
	d1, err := x.left.begin(ctx, newXID(), first)
	testkit.Check(t, err)
	x.prepare(t, d1.key())
	betaObject, betaID := txObject(t, "beta", "second")
	second := txBatch("second")
	second["beta"] = []jlite.Mutation{betaObject}
	d2, err := x.left.begin(ctx, newXID(), second)
	testkit.Check(t, err)
	x.prepare(t, d2.key())

	held := func() {
		t.Helper()
		for _, s := range []struct {
			r  *Runtime
			ns string
		}{{x.a, "alpha"}, {x.b, "beta"}} {
			hs, err := s.r.controller.txHolds(s.ns)
			testkit.Check(t, err)
			if len(hs) != 2 {
				t.Fatalf("%s holds %+v", s.ns, hs)
			}
			object, _ := txObject(t, s.ns, "blocked")
			for _, m := range [][]jlite.Mutation{txBatch("blocked")[s.ns], {object}} {
				if _, err = s.r.Write(ctx, jlite.WriteRequest{Namespace: s.ns, RequestID: "blocked", Mutations: m}); !errors.Is(err, engine.ErrTxHeld) {
					t.Fatalf("%s write while held: %v", s.ns, err)
				}
			}
		}
	}
	held()
	// A transaction on held members votes no.
	d3, err := x.left.begin(ctx, newXID(), txBatch("third"))
	testkit.Check(t, err)
	if done := txProgress(t, d3.key(), x.left, x.right); done.Decision != txAbort || !done.Parts[0].Rejected || !done.Parts[1].Rejected {
		t.Fatalf("transaction on held members: %+v", done)
	}

	// Decide both, restart alpha's owner with both prepared, and take the
	// records over from the new coordinator session.
	for key, decision := range map[string]string{d1.key(): txCommit, d2.key(): txAbort} {
		d, err := x.left.read(ctx, key)
		testkit.Check(t, err)
		_, err = x.left.decide(ctx, d, decision)
		testkit.Check(t, err)
	}
	testkit.Check(t, x.a.Close())
	x.a = managedOpen(t, x.ad, x.config("owner"), x.o)
	x.left = txOpen(t, x.a)
	held()
	for _, key := range []string{d1.key(), d2.key()} {
		d, err := x.left.read(ctx, key)
		testkit.Check(t, err)
		_, err = x.left.takeover(ctx, key, d.revision)
		testkit.Check(t, err)
	}
	if done := txProgress(t, d1.key(), x.left, x.right); done.Decision != txCommit {
		t.Fatalf("first: %+v", done)
	}
	if done := txProgress(t, d2.key(), x.left, x.right); done.Decision != txAbort {
		t.Fatalf("second: %+v", done)
	}
	if !txObjectFound(t, x.a, "alpha", alphaID) || txObjectFound(t, x.b, "beta", betaID) {
		t.Fatal("store outcomes")
	}
	txRead(t, x.left, "alpha", "")
	txRead(t, x.right, "beta", "first")
	for ns, r := range map[string]*Runtime{"alpha": x.a, "beta": x.b} {
		awaitFree(t, r, ns)
		object, _ := txObject(t, ns, "after")
		for i, m := range [][]jlite.Mutation{txBatch("after")[ns], {object}} {
			_, err = r.Write(ctx, jlite.WriteRequest{Namespace: ns, RequestID: fmt.Sprint("after-", i), Mutations: m})
			testkit.Check(t, err)
		}
	}
}

// A new hold needs a free member and a free Zova hold slot.
func TestMayHold(t *testing.T) {
	media := txStoreSpec
	hs := []txHold{{Key: "main"}}
	if mayHold(hs, nil) || !mayHold(hs, &media) {
		t.Fatal("one hold per member")
	}
	hs = nil
	for i := range maxHolds {
		st := jlite.StoreSpec{Role: "object", Name: fmt.Sprint("s", i)}
		hs = append(hs, txHold{Store: &st})
	}
	if mayHold(hs, nil) {
		t.Fatal("hold beyond Zova's slots")
	}
}

// onlyHold returns the namespace's hold, failing on more than one.
func onlyHold(t *testing.T, r *Runtime, name string) txHold {
	t.Helper()
	hs, err := r.controller.txHolds(name)
	testkit.Check(t, err)
	switch len(hs) {
	case 0:
		return txHold{}
	case 1:
		return hs[0]
	}
	t.Fatalf("%s holds %+v", name, hs)
	return txHold{}
}
