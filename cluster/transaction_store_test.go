package cluster

import (
	"errors"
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

// txObject returns the mutation that stores value as an object of alpha's
// store, and the object's ID.
func txObject(t *testing.T, value string) (jlite.Mutation, string) {
	t.Helper()
	id, reqs, err := jlite.ObjectRequests("alpha", txStoreName, "object-"+value, []byte(value), txStoreConfig("owner").Limits)
	testkit.Check(t, err)
	if len(reqs) != 1 || len(reqs[0].Mutations) != 1 {
		t.Fatalf("object requests %+v", reqs)
	}
	return reqs[0].Mutations[0], id
}

func txObjectFound(t *testing.T, r *Runtime, id string) bool {
	t.Helper()
	v, err := r.Get(jlite.ReadRequest{Namespace: "alpha", Store: txStoreName, Object: id})
	testkit.Check(t, err)
	return v.Found
}

// A transaction that writes a store holds only that store: main stays
// writable while it is prepared, also after the owner restarts.
func TestStoreTransaction(t *testing.T) {
	x := openFixedWith(t, txStoreConfig)
	ctx := t.Context()
	object, id := txObject(t, "one")
	batch := txBatch("one")
	batch["alpha"] = []jlite.Mutation{object}
	d, err := x.left.begin(ctx, newXID(), batch)
	testkit.Check(t, err)
	prepared := x.prepare(t, d.key())

	held := func() {
		t.Helper()
		h, err := x.a.controller.hold("alpha")
		testkit.Check(t, err)
		if h.Key != d.key() || h.Store == nil || *h.Store != txStoreSpec {
			t.Fatalf("alpha hold %+v", h)
		}
		_, err = x.a.Write(ctx, jlite.WriteRequest{Namespace: "alpha", RequestID: "beside", Mutations: txBatch("main")["alpha"]})
		testkit.Check(t, err)
		other, _ := txObject(t, "two")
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
	if !txObjectFound(t, x.a, id) {
		t.Fatal("committed object missing")
	}
	txRead(t, x.left, "alpha", "main")
	txRead(t, x.right, "beta", "one")
	awaitFree(t, x.a, "alpha")
	other, _ := txObject(t, "two")
	_, err = x.a.Write(ctx, jlite.WriteRequest{Namespace: "alpha", RequestID: "two", Mutations: []jlite.Mutation{other}})
	testkit.Check(t, err)

	// A store the participant lacks is a deterministic no.
	missing, missingID := txObject(t, "three")
	missing.Store = "missing"
	batch = txBatch("three")
	batch["alpha"] = []jlite.Mutation{missing}
	d, err = x.left.begin(ctx, newXID(), batch)
	testkit.Check(t, err)
	done = txProgress(t, d.key(), x.left, x.right)
	if done.Decision != txAbort || !done.Parts[0].Rejected {
		t.Fatalf("unknown store: %+v", done)
	}
	if txObjectFound(t, x.a, missingID) {
		t.Fatal("aborted object visible")
	}
	txRead(t, x.right, "beta", "one")
}
