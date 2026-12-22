package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/testkit"
)

// spanConfig declares main with a table and a store of every role.
func spanConfig() jlite.Config {
	cfg := testkit.SchemaConfig()
	cfg.Namespaces[0].Stores = append(cfg.Namespaces[0].Stores, jlite.StoreSpec{Role: "graph", Name: "default"})
	return cfg
}

// spanWriter opens a writer whose vector collection and graph exist.
func spanWriter(t *testing.T) (*Writer, func(string, ...jlite.Mutation) jlite.WriteResult) {
	t.Helper()
	w, write := storeWriter(t, spanConfig())
	spanSetup(write)
	return w, write
}

func spanSetup(write func(string, ...jlite.Mutation) jlite.WriteResult) {
	write("collection", jlite.Mutation{Operation: jlite.VectorCollectionCreate, Collection: "docs", Dimensions: 2, Metric: "l2"})
	write("graph", jlite.Mutation{Operation: jlite.GraphCreate, Graph: "links"})
}

// spanPut puts key in main and in every store.
func spanPut(key string) []jlite.Mutation {
	value := []byte(key)
	return []jlite.Mutation{
		{Operation: jlite.Put, Key: key, Value: value},
		{Operation: jlite.ObjectPut, Store: "media", Key: jlite.ObjectID(value), Value: value},
		{Operation: jlite.VectorPut, Collection: "docs", Key: key, Vector: []float32{1, 2}},
		{Operation: jlite.GraphNodePut, Graph: "links", Key: key, Kind: "doc"},
	}
}

// checkSpan fails unless every member holds key, or none does.
func checkSpan(t *testing.T, w *Writer, key string, want bool) {
	t.Helper()
	const ns = "project:alpha"
	for _, r := range []jlite.ReadRequest{
		{Namespace: ns, Key: key},
		{Namespace: ns, Store: "media", Object: jlite.ObjectID([]byte(key))},
		{Namespace: ns, Collection: "docs", Key: key},
		{Namespace: ns, Graph: "links", Key: key},
	} {
		got, err := w.Get(r)
		testkit.Check(t, err)
		if got.Found != want {
			t.Fatalf("%s: found %v in %+v", key, got.Found, r)
		}
	}
}

// Spanning writes rely on this: a savepoint rolled back inside a preparable
// transaction undoes its changes in main and in every declared store, and
// what surrounds it commits.
func TestSavepointSpansMembers(t *testing.T) {
	w, _ := spanWriter(t)
	db, err := zova.Open(w.path)
	testkit.Check(t, err)
	defer func() { testkit.Check(t, db.Close()) }()
	view := func(role, name string) *zova.StoreView {
		v, err := db.StoreView(storeRoles[role], name)
		testkit.Check(t, err)
		return v
	}
	objects, err := view("object", "media").Objects()
	testkit.Check(t, err)
	vectors, err := view("vector", "default").Vectors()
	testkit.Check(t, err)
	graphs, err := view("graph", "default").Graphs()
	testkit.Check(t, err)
	apply := func(key string) {
		t.Helper()
		ms := spanPut(key)
		testkit.Check(t, ExecuteSQL(db, "INSERT INTO jlite_records(key,value) VALUES(?,?)", key, ms[0].Value))
		testkit.Check(t, applyObject(objects, ms[1]))
		testkit.Check(t, applyVector(vectors, ms[2]))
		testkit.Check(t, applyGraph(graphs, ms[3]))
	}
	testkit.Check(t, db.BeginPreparable(zova.PreparableScope{Writes: []zova.PreparedMember{zova.PreparedMain,
		zova.PreparedStore(storeRoles["object"], "media"), zova.PreparedStore(storeRoles["vector"], "default"),
		zova.PreparedStore(storeRoles["graph"], "default")}}))
	apply("before")
	testkit.Check(t, db.Savepoint("jlite_request"))
	apply("undone")
	testkit.Check(t, db.RollbackToSavepoint("jlite_request"))
	testkit.Check(t, db.ReleaseSavepoint("jlite_request"))
	apply("after")
	testkit.Check(t, db.Commit())

	checkSpan(t, w, "before", true)
	checkSpan(t, w, "undone", false)
	checkSpan(t, w, "after", true)
}

// spanProgress returns the sequences of main and of the graph, object and
// vector stores.
func spanProgress(t *testing.T, w *Writer) [4]uint64 {
	t.Helper()
	s, err := w.Status(false)
	testkit.Check(t, err)
	out := [4]uint64{s.State.Sequence}
	for _, p := range s.Stores {
		switch p.Role {
		case "graph":
			out[1] = p.Sequence
		case "object":
			out[2] = p.Sequence
		case "vector":
			out[3] = p.Sequence
		}
	}
	return out
}

func checkProgress(t *testing.T, w *Writer, want [4]uint64) {
	t.Helper()
	if got := spanProgress(t, w); got != want {
		t.Fatalf("sequences of main, graph, object and vector = %v, want %v", got, want)
	}
}

func TestSpanningWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "main.zova")
	w := openTestWriter(t, path, spanConfig(), jlite.DefaultWriterOptions())
	write := func(id string, ms ...jlite.Mutation) (jlite.WriteResult, error) {
		return w.Write(t.Context(), testkit.RowWrite(id, ms...))
	}
	applied := func(want uint64) func(jlite.WriteResult, error) {
		return func(res jlite.WriteResult, err error) {
			t.Helper()
			testkit.Check(t, err)
			if res.Sequence != want || res.Acknowledged != "local" {
				t.Fatalf("result %+v, want sequence %d", res, want)
			}
		}
	}
	applied(1)(write("collection", jlite.Mutation{Operation: jlite.VectorCollectionCreate, Collection: "docs", Dimensions: 2, Metric: "l2"}))
	applied(1)(write("graph", jlite.Mutation{Operation: jlite.GraphCreate, Graph: "links"}))

	// The result is main's, and every member written moves by one.
	row := jlite.Mutation{Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": "1", "name": `"Ada"`})}
	all := append(spanPut("all"), row)
	applied(1)(write("all", all...))
	checkSpan(t, w, "all", true)
	if !readUser(t, w, "1").Found {
		t.Fatal("row missing")
	}
	checkProgress(t, w, [4]uint64{1, 2, 1, 2})

	// A retry returns the first result; the ID can't carry another payload.
	applied(1)(write("all", all...))
	if _, err := write("all", spanPut("other")...); !errors.Is(err, jlite.ErrRequestConflict) {
		t.Fatalf("changed payload: %v", err)
	}
	future := testkit.RowWrite("epoch", spanPut("epoch")...)
	future.RequestEpoch = 1
	if _, err := w.Write(t.Context(), future); !errors.Is(err, jlite.ErrRequestEpoch) {
		t.Fatalf("future epoch: %v", err)
	}

	// A rejection in any member leaves nothing in the others.
	edge := jlite.Mutation{Operation: jlite.GraphEdgePut, Graph: "links", Key: "all", EdgeType: "to", To: "nobody"}
	if _, err := write("edge", append(spanPut("edge"), edge)...); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("edge to a missing node: %v", err)
	}
	if _, err := write("row", append(spanPut("row"), row)...); !errors.Is(err, jlite.ErrRowExists) {
		t.Fatalf("existing row: %v", err)
	}
	for _, key := range []string{"other", "epoch", "edge", "row"} {
		checkSpan(t, w, key, false)
	}
	checkProgress(t, w, [4]uint64{1, 2, 1, 2})

	// Without main, the first store in order holds the request: the graph.
	stores := spanPut("stores")[1:]
	applied(3)(write("stores", stores...))
	checkProgress(t, w, [4]uint64{1, 3, 2, 3})

	testkit.Check(t, w.Close())
	w = openTestWriter(t, path, spanConfig(), jlite.DefaultWriterOptions())
	applied(1)(write("all", all...))
	applied(3)(write("stores", stores...))
	applied(2)(write("again", spanPut("again")...))
	checkSpan(t, w, "all", true)
	checkSpan(t, w, "again", true)
	checkProgress(t, w, [4]uint64{2, 4, 3, 4})
}

// spanQueue opens a namespace holding a collection and a graph with a writer
// that keeps each batch open until batch writes joined it or it closes.
func spanQueue(t *testing.T, batch int, options jlite.WriterOptions) (path string, w *Writer) {
	t.Helper()
	first, _ := spanWriter(t)
	testkit.Check(t, first.Close())
	cfg := spanConfig()
	cfg.Limits.BatchWait, cfg.Limits.MaxBatchOperations = time.Hour, batch
	return first.path, openTestWriter(t, first.path, cfg, options)
}

func admitSpan(t *testing.T, w *Writer, id string, ms ...jlite.Mutation) *QueuedWrite {
	t.Helper()
	q, err := w.Admit(t.Context(), testkit.RowWrite(id, ms...))
	testkit.Check(t, err)
	return q
}

func member(t *testing.T, w *Writer, role, name string) *Writer {
	t.Helper()
	st := jlite.StoreOf(role, name)
	c, err := w.Member(&st)
	testkit.Check(t, err)
	return c
}

func (w *Writer) pendingNow() int {
	w.admitMu.Lock()
	defer w.admitMu.Unlock()
	return w.pendingCount
}

func TestSpanningWriteBatch(t *testing.T) {
	_, w := spanQueue(t, 4, jlite.DefaultWriterOptions())
	edge := jlite.Mutation{Operation: jlite.GraphEdgePut, Graph: "links", Key: "a", EdgeType: "to", To: "nobody"}
	a := admitSpan(t, w, "a", spanPut("a")...)
	bad := admitSpan(t, w, "bad", append(spanPut("bad"), edge)...)
	again := admitSpan(t, w, "a", spanPut("a")...)
	b := admitSpan(t, w, "b", spanPut("b")...)
	for q, want := range map[*QueuedWrite]uint64{a: 1, again: 1, b: 2} {
		if res, err := q.Wait(t.Context()); err != nil || res.Sequence != want {
			t.Fatalf("%s = %+v %v", q.request.RequestID, res, err)
		}
	}
	if _, err := bad.Wait(t.Context()); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("rejected write: %v", err)
	}
	checkSpan(t, w, "a", true)
	checkSpan(t, w, "bad", false)
	checkSpan(t, w, "b", true)
	checkProgress(t, w, [4]uint64{2, 3, 2, 3})
}

// A spanning write counts in every member it changes, or in none.
func TestSpanningWriteAdmission(t *testing.T) {
	opts := jlite.DefaultWriterOptions()
	opts.MaxPendingOperations = 2
	path, w := spanQueue(t, 100, opts)
	members := []*Writer{w, member(t, w, "graph", ""), member(t, w, "object", "media"), member(t, w, "vector", "")}
	graph := members[1]
	pending := func(want ...int) {
		t.Helper()
		for i, m := range members {
			if got := m.pendingNow(); got != want[i] {
				t.Fatalf("member %d has %d pending writes, want %d", i, got, want[i])
			}
		}
	}
	refused := func(id string, want error) {
		t.Helper()
		if _, err := w.Admit(t.Context(), testkit.RowWrite(id, spanPut(id)...)); !errors.Is(err, want) {
			t.Fatalf("%s: %v, want %v", id, err, want)
		}
	}

	// A held member refuses the write for all of them.
	graph.SetTxHeld(true)
	refused("held", ErrTxHeld)
	pending(0, 0, 0, 0)
	graph.SetTxHeld(false)

	a := admitSpan(t, w, "a", spanPut("a")...)
	pending(1, 1, 1, 1)
	s, err := w.Status(false)
	testkit.Check(t, err)
	if s.PendingOperations != 1 || s.PendingBytes != a.bytes {
		t.Fatalf("one write counted as %d writes of %d bytes", s.PendingOperations, s.PendingBytes)
	}
	// No transaction takes a member the queued write needs.
	testkit.Check(t, graph.Locked(func(*zova.DB) error {
		if graph.HoldLocked() {
			t.Error("a member with a queued spanning write was held")
		}
		return nil
	}))
	short, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := w.WaitIdle(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("idle with a queued spanning write: %v", err)
	}

	// One full member refuses the write and leaves the others' counts.
	node := admitSpan(t, w, "node", jlite.Mutation{Operation: jlite.GraphNodePut, Graph: "links", Key: "node", Kind: "doc"})
	refused("full", jlite.ErrAdmissionFull)
	pending(1, 2, 1, 1)

	w.Drain()
	refused("draining", jlite.ErrDraining)
	testkit.Check(t, w.Close())
	refused("closed", jlite.ErrWriterClosed)
	for _, q := range []*QueuedWrite{a, node} {
		if _, err := q.Wait(t.Context()); err != nil {
			t.Fatalf("%s was accepted, then lost: %v", q.request.RequestID, err)
		}
	}
	pending(0, 0, 0, 0)
	checkSpan(t, openTestWriter(t, path, spanConfig(), jlite.DefaultWriterOptions()), "a", true)
}

func TestSpanningWriteStall(t *testing.T) {
	w, _ := spanWriter(t)
	_, err := w.Write(t.Context(), testkit.RowWrite("first", spanPut("first")...))
	testkit.Check(t, err)
	release := make(chan struct{})
	w.span.HoldCommits(release)
	q := admitSpan(t, w, "stuck", spanPut("stuck")...)
	for w.Stalled() == 0 {
		if err := t.Context().Err(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	close(release)
	_, err = q.Wait(t.Context())
	testkit.Check(t, err)
	testkit.Check(t, w.WaitIdle(t.Context()))
	if stalled := w.Stalled(); stalled != 0 {
		t.Fatalf("stalled for %v when idle", stalled)
	}
}

// Writes queued before a store or table goes are refused whole.
func TestSpanningWriteQueuedAcrossSchemaChange(t *testing.T) {
	path, w := spanQueue(t, 100, jlite.DefaultWriterOptions())
	row := jlite.Mutation{Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": "1", "name": `"Ada"`})}
	stores := admitSpan(t, w, "vector", spanPut("vector")...)
	if _, changed, err := w.RemoveStores([]jlite.StoreSpec{jlite.StoreOf("vector", "")}); err != nil || !changed {
		t.Fatalf("remove = %v %v", changed, err)
	}
	// These change other members, so the first batch ends here.
	table := admitSpan(t, w, "table", append(spanPut("table")[:2], row)...)
	kept := admitSpan(t, w, "kept", spanPut("kept")[:2]...)
	if _, changed, err := w.ChangeSchema(nil); err != nil || !changed {
		t.Fatalf("drop = %v %v", changed, err)
	}
	testkit.Check(t, w.Close())
	for _, q := range []*QueuedWrite{stores, table} {
		if _, err := q.Wait(t.Context()); !errors.Is(err, jlite.ErrInvalidRequest) {
			t.Fatalf("%s: %v", q.request.RequestID, err)
		}
	}
	res, err := kept.Wait(t.Context())
	if err != nil || res.Sequence != 1 {
		t.Fatalf("kept = %+v %v", res, err)
	}
	w = openTestWriter(t, path, spanConfig(), jlite.DefaultWriterOptions())
	for key, want := range map[string]bool{"vector": false, "table": false, "kept": true} {
		if got, err := w.Get(jlite.ReadRequest{Namespace: "project:alpha", Key: key}); err != nil || got.Found != want {
			t.Fatalf("%s = %+v %v", key, got, err)
		}
	}
}

// The spanning writer's handle follows schema changes made after it opened.
func TestSpanningWriteFollowsSchema(t *testing.T) {
	w, write := spanWriter(t)
	write("before", spanPut("before")...)
	vector := []jlite.StoreSpec{jlite.StoreOf("vector", "")}
	_, _, err := w.RemoveStores(vector)
	testkit.Check(t, err)
	write("without", spanPut("without")[:2]...)
	rejected(t, w, "removed", spanPut("removed")...)
	_, _, err = w.AddStores(vector)
	testkit.Check(t, err)
	tables := spanConfig().Namespaces[0].Tables
	tables[0].Columns = append(tables[0].Columns, jlite.ColumnSpec{Name: "city", Type: "text"})
	_, _, err = w.ChangeSchema(tables)
	testkit.Check(t, err)
	row := jlite.Mutation{Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": "1", "name": `"Ada"`, "city": `"Izmir"`})}
	collection := jlite.Mutation{Operation: jlite.VectorCollectionCreate, Collection: "docs", Dimensions: 2, Metric: "l2"}
	write("after", append([]jlite.Mutation{collection, row}, spanPut("after")...)...)
	checkSpan(t, w, "after", true)
	if got := readUser(t, w, "1"); string(got.Row["city"]) != `"Izmir"` {
		t.Fatalf("row %+v", got.Row)
	}
}

func TestSpanningWriteFailure(t *testing.T) {
	w, write := spanWriter(t)
	write("before", spanPut("before")...)
	send := func(id string, ms ...jlite.Mutation) error {
		_, err := w.Write(t.Context(), testkit.RowWrite(id, ms...))
		return err
	}

	// Another handle holds one member: nothing commits and all stay healthy.
	db, err := zova.Open(w.path)
	testkit.Check(t, err)
	testkit.Check(t, db.BeginPreparable(zova.PreparableScope{Writes: []zova.PreparedMember{zova.PreparedStore(storeRoles["graph"], "default")}}))
	testkit.Check(t, db.Exec("UPDATE graph_store.jlite_progress SET sequence=sequence"))
	if err := send("busy", spanPut("busy")...); ZovaStatus(err) != zova.StatusBusy {
		t.Fatalf("write beside a held member: %v", err)
	}
	checkSpan(t, w, "busy", false)
	testkit.Check(t, db.Rollback())
	testkit.Check(t, db.Close())
	write("busy", spanPut("busy")...)
	checkProgress(t, w, [4]uint64{2, 3, 2, 3})

	// A member at the last sequence takes no more writes.
	testkit.Check(t, w.Locked(func(db *zova.DB) error {
		return db.Exec(fmt.Sprintf("UPDATE object_store_media.jlite_progress SET sequence=%d", int64(jlite.MaxSequence)))
	}))
	if err := send("exhausted", spanPut("exhausted")...); !errors.Is(err, jlite.ErrSequenceExhausted) {
		t.Fatalf("exhausted member: %v", err)
	}

	// A storage failure stops the members of the batch and no other.
	testkit.Check(t, w.Locked(func(db *zova.DB) error {
		return db.Exec("CREATE TRIGGER fails BEFORE INSERT ON jlite_requests BEGIN SELECT RAISE(ABORT,'storage failure'); END")
	}))
	ms := spanPut("fails")
	if err := send("fails", ms[0], ms[3]); !errors.Is(err, jlite.ErrWriterFailed) {
		t.Fatalf("storage failure: %v", err)
	}
	for id, m := range map[string]jlite.Mutation{"main": ms[0], "graph": ms[3]} {
		if err := send(id, m); !errors.Is(err, jlite.ErrWriterFailed) {
			t.Fatalf("%s after a failed spanning write: %v", id, err)
		}
	}
	testkit.Check(t, send("vector", ms[2]))
	if s, err := w.Status(false); err != nil || s.Failed == nil {
		t.Fatalf("status hides the failure: %+v %v", s, err)
	}
	for _, r := range []jlite.ReadRequest{{Namespace: "project:alpha", Key: "fails"}, {Namespace: "project:alpha", Graph: "links", Key: "fails"}} {
		if got, err := w.Get(r); err != nil || got.Found {
			t.Fatalf("a failed write left %+v %v", got, err)
		}
	}
}

func TestSpanningWritesBesideMemberWrites(t *testing.T) {
	w, _ := spanWriter(t)
	const each = 25
	kinds := map[string]func(key string) []jlite.Mutation{
		"all":    spanPut,
		"stores": func(key string) []jlite.Mutation { return spanPut(key)[1:] },
		"main":   func(key string) []jlite.Mutation { return spanPut(key)[:1] },
		"object": func(key string) []jlite.Mutation { return spanPut(key)[1:2] },
		"graph":  func(key string) []jlite.Mutation { return spanPut(key)[3:] },
	}
	var wg sync.WaitGroup
	for kind, ms := range kinds {
		for i := range each {
			wg.Go(func() {
				key := fmt.Sprintf("%s-%d", kind, i)
				if _, err := w.Write(t.Context(), testkit.RowWrite(key, ms(key)...)); err != nil {
					t.Errorf("%s: %v", key, err)
				}
			})
		}
	}
	wg.Wait()
	testkit.Check(t, w.WaitIdle(t.Context()))
	checkProgress(t, w, [4]uint64{2 * each, 1 + 3*each, 3 * each, 1 + 2*each})
	checkSpan(t, w, "all-0", true)
	if s, err := w.Status(false); err != nil || s.PendingOperations != 0 || s.PendingBytes != 0 {
		t.Fatalf("pending after all writes: %+v %v", s, err)
	}
}

// Change streams read what the spanning writer's handle commits to main.
func TestSpanningWriteTracked(t *testing.T) {
	w, write := storeWriter(t, spanConfig())
	w.managed = true // Only managed writes return a token.
	testkit.Check(t, w.db.EnableReplication(zova.ReplicationOptions{Policy: zova.ReplicationPolicyBackpressure}))
	spanSetup(write)
	testkit.Check(t, w.ReconcileTracking([]jlite.TrackingSpec{{Table: "users", MaxKeys: 1000, MaxBytes: 1 << 20}}))
	status, err := w.TrackingStatus("users")
	testkit.Check(t, err)
	start, _, err := w.RegisterChanges("users", status.Incarnation)
	testkit.Check(t, err)
	row := jlite.Mutation{Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": "1", "name": `"Ada"`})}
	res, err := w.Write(t.Context(), testkit.RowWrite("tracked", append(spanPut("tracked"), row)...))
	if err != nil || res.CommitToken == "" {
		t.Fatalf("commit token = %q, %v", res.CommitToken, err)
	}
	got, token, err := w.ReadChanges("users", start.Cursor)
	testkit.Check(t, err)
	if len(got.Entries) != 1 || token != res.CommitToken {
		t.Fatalf("changes = %+v at %q, committed at %q", got, token, res.CommitToken)
	}
}
