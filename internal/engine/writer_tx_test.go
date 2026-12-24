package engine

import (
	"errors"
	"testing"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/testkit"
)

var (
	txMain   = jlite.StoreSpec{}
	txGraph  = jlite.StoreSpec{Role: "graph", Name: "default"}
	txMedia  = jlite.StoreSpec{Role: "object", Name: "media"}
	txVector = jlite.StoreSpec{Role: "vector", Name: "default"}
)

// txNamespace opens a replicated spanConfig namespace holding a collection
// and a graph, and returns its history.
func txNamespace(t *testing.T) (*Writer, string) {
	t.Helper()
	w, write := storeWriter(t, spanConfig())
	w.managed = true // Only managed writes return a token.
	testkit.Check(t, w.Reopen(func(db *zova.DB) error {
		return db.EnableReplication(zova.ReplicationOptions{Policy: zova.ReplicationPolicyBackpressure})
	}))
	spanSetup(write)
	s, err := w.db.ReplicationStatus()
	testkit.Check(t, err)
	return w, s.HistoryID
}

func reopenTx(t *testing.T, w *Writer) *Writer {
	t.Helper()
	testkit.Check(t, w.Close())
	next, err := OpenWriter(w.path, w.namespace, spanConfig(), jlite.DefaultWriterOptions(), nil, true)
	testkit.Check(t, err)
	t.Cleanup(func() { testkit.Check(t, next.Close()) })
	return next
}

func txWriter(t *testing.T, w *Writer, members ...jlite.StoreSpec) *TxWriter {
	t.Helper()
	tx, err := w.TxWriter(members)
	testkit.Check(t, err)
	return tx
}

// hold holds tx's members and reports whether it could.
func hold(t *testing.T, tx *TxWriter) (held bool) {
	t.Helper()
	testkit.Check(t, tx.Serving(func(*zova.DB) error {
		held = tx.HoldLocked()
		return nil
	}))
	return held
}

// prepareTx holds the members batch changes and prepares it.
func prepareTx(t *testing.T, w *Writer, history string, batch []jlite.Mutation) (tx *TxWriter, id zova.PreparedXID, rejected bool) {
	t.Helper()
	id = jlite.RandomTransactionID()
	tx = txWriter(t, w, jlite.WriteRequest{Mutations: batch}.Members()...)
	if !hold(t, tx) {
		t.Fatal("free members refused a hold")
	}
	testkit.Check(t, tx.Serving(func(*zova.DB) (err error) {
		var token string
		token, rejected, err = tx.PrepareLocked(id, batch, history)
		if err == nil && rejected != (token == "") {
			t.Errorf("rejected %v with token %q", rejected, token)
		}
		return err
	}))
	return tx, id, rejected
}

func resolveTx(t *testing.T, tx *TxWriter, id zova.PreparedXID, decision zova.PreparedDecision, history string) {
	t.Helper()
	testkit.Check(t, tx.Serving(func(*zova.DB) error {
		token, err := tx.ResolveLocked(id, decision, true, history)
		if err == nil && token == "" {
			t.Error("resolution without a token")
		}
		tx.SetHeldLocked(false)
		return err
	}))
}

// checkHeld fails unless exactly the members of want refuse writes.
func checkHeld(t *testing.T, w *Writer, id string, want ...jlite.StoreSpec) {
	t.Helper()
	held := map[jlite.StoreSpec]bool{}
	for _, st := range want {
		held[st] = true
	}
	for _, m := range spanPut(id) {
		_, err := w.Write(t.Context(), testkit.RowWrite(id, m))
		if held[m.Member()] != errors.Is(err, ErrTxHeld) || !held[m.Member()] && err != nil {
			t.Fatalf("%s: write to %+v while %+v is held: %v", id, m.Member(), want, err)
		}
	}
	if len(want) != 0 {
		if _, err := w.Write(t.Context(), testkit.RowWrite(id+"-all", spanPut(id)...)); !errors.Is(err, ErrTxHeld) {
			t.Fatalf("%s: spanning write while %+v is held: %v", id, want, err)
		}
	}
}

// A transaction's batch over several members prepares and resolves as one
// prepared transaction, also when another process resolves it.
func TestPrepareSpanningMembers(t *testing.T) {
	for name, decision := range map[string]zova.PreparedDecision{"commit": zova.PreparedCommit, "abort": zova.PreparedAbort} {
		t.Run(name, func(t *testing.T) {
			w, history := txNamespace(t)
			batch := append(spanPut("tx"), jlite.Mutation{Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": "1", "name": `"Ada"`})})
			tx, id, rejected := prepareTx(t, w, history, batch)
			if rejected {
				t.Fatal("prepare rejected")
			}
			all := []jlite.StoreSpec{txMain, txGraph, txMedia, txVector}
			checkHeld(t, w, "early", all...)
			checkSpan(t, w, "tx", false)
			checkProgress(t, w, [4]uint64{0, 1, 0, 1})

			w = reopenTx(t, w)
			tx = txWriter(t, w, all...)
			tx.SetHeld(true)
			checkHeld(t, w, "reopened", all...)
			resolveTx(t, tx, id, decision, history)
			committed := decision == zova.PreparedCommit
			checkSpan(t, w, "tx", committed)
			if readUser(t, w, "1").Found != committed {
				t.Fatal("row outcome")
			}
			if committed {
				checkProgress(t, w, [4]uint64{1, 2, 1, 2})
			} else {
				checkProgress(t, w, [4]uint64{0, 1, 0, 1})
			}
			checkHeld(t, w, "after")
		})
	}
}

// Transactions on disjoint members are prepared together on the spanning
// writer. One that shares any member with them holds none of its members.
func TestSpanningHolds(t *testing.T) {
	w, history := txNamespace(t)
	put := spanPut("one")
	first, firstID, rejected := prepareTx(t, w, history, put[:2]) // main and media
	if rejected {
		t.Fatal("first prepare rejected")
	}
	checkHeld(t, w, "one-held", txMain, txMedia)
	if hold(t, txWriter(t, w, txGraph, txMedia)) {
		t.Fatal("held a member twice")
	}
	// The refused hold left the graph free.
	checkHeld(t, w, "still-one", txMain, txMedia)

	put = spanPut("two")
	second, secondID, rejected := prepareTx(t, w, history, put[2:]) // vector and graph
	if rejected {
		t.Fatal("second prepare rejected")
	}
	checkHeld(t, w, "both-held", txMain, txMedia, txGraph, txVector)
	resolveTx(t, first, firstID, zova.PreparedCommit, history)
	checkHeld(t, w, "second-held", txGraph, txVector)
	resolveTx(t, second, secondID, zova.PreparedAbort, history)
	checkHeld(t, w, "free")

	for i, r := range []jlite.ReadRequest{
		{Namespace: w.namespace, Key: "one"},
		{Namespace: w.namespace, Store: "media", Object: jlite.ObjectID([]byte("one"))},
		{Namespace: w.namespace, Collection: "docs", Key: "two"},
		{Namespace: w.namespace, Graph: "links", Key: "two"},
	} {
		got, err := w.Get(r)
		testkit.Check(t, err)
		if got.Found != (i < 2) {
			t.Fatalf("found %v in %+v", got.Found, r)
		}
	}
}

// A rejected mutation in one member votes no and changes nothing.
func TestSpanningPrepareRejected(t *testing.T) {
	w, history := txNamespace(t)
	edge := jlite.Mutation{Operation: jlite.GraphEdgePut, Graph: "links", Key: "bad", EdgeType: "to", To: "nobody"}
	tx, id, rejected := prepareTx(t, w, history, append(spanPut("bad"), edge))
	if !rejected {
		t.Fatal("prepared an edge to a missing node")
	}
	testkit.Check(t, tx.Serving(func(db *zova.DB) error {
		outcome, err := db.PreparedOutcome(id)
		if err == nil && outcome != zova.PreparedOutcomeUnknown {
			t.Errorf("outcome %v", outcome)
		}
		return err
	}))
	tx.SetHeld(false)
	checkSpan(t, w, "bad", false)
	checkProgress(t, w, [4]uint64{0, 1, 0, 1})
	checkHeld(t, w, "after")
}

// A write queued in one member, or a draining namespace, refuses the hold of
// every member.
func TestSpanningHoldNeedsIdleMembers(t *testing.T) {
	_, w := spanQueue(t, 100, jlite.DefaultWriterOptions())
	node := admitSpan(t, w, "node", jlite.Mutation{Operation: jlite.GraphNodePut, Graph: "links", Key: "node", Kind: "doc"})
	if hold(t, txWriter(t, w, txMain, txGraph)) {
		t.Fatal("held a member with a queued write")
	}
	if held := w.TxHeldMembers(); len(held) != 0 {
		t.Fatalf("held %+v", held)
	}
	w.Drain()
	if hold(t, txWriter(t, w, txMain, txMedia)) {
		t.Fatal("held members of a draining namespace")
	}
	testkit.Check(t, w.Close())
	_, err := node.Wait(t.Context())
	testkit.Check(t, err)
}
