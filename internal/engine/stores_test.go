package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"testing/iotest"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/testkit"
)

func storeWriter(t *testing.T, cfg jlite.Config) (*Writer, func(string, ...jlite.Mutation) jlite.WriteResult) {
	t.Helper()
	w := openTestWriter(t, filepath.Join(t.TempDir(), "main.zova"), cfg, jlite.DefaultWriterOptions())
	return w, func(id string, ms ...jlite.Mutation) jlite.WriteResult {
		t.Helper()
		res, err := w.Write(t.Context(), testkit.RowWrite(id, ms...))
		testkit.Check(t, err)
		return res
	}
}

func rejected(t *testing.T, w *Writer, why string, ms ...jlite.Mutation) {
	t.Helper()
	if _, err := w.Write(t.Context(), testkit.RowWrite(why, ms...)); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("%s: %v", why, err)
	}
}

func TestVectorStore(t *testing.T) {
	cfg := testkit.SchemaConfig()
	w, write := storeWriter(t, cfg)
	ns := "project:alpha"
	create := jlite.Mutation{Operation: jlite.VectorCollectionCreate, Collection: "docs", Dimensions: 3, Metric: "l2"}
	put := func(id string, v ...float32) jlite.Mutation {
		return jlite.Mutation{Operation: jlite.VectorPut, Collection: "docs", Key: id, Vector: v}
	}
	if res := write("create", create); res.Sequence != 1 {
		t.Fatalf("store sequence %d", res.Sequence)
	}
	if res := write("put", put("a", 0, 0, 0), put("b", 1, 0, 0), put("c", 5, 5, 5)); res.Sequence != 2 {
		t.Fatalf("store sequence %d", res.Sequence)
	}

	got, err := w.Get(jlite.ReadRequest{Namespace: ns, Collection: "docs", Vector: []float32{0.9, 0, 0}, Limit: 2, MinSequence: 2})
	testkit.Check(t, err)
	if !got.Found || got.AppliedSequence != 2 || len(got.Matches) != 2 || got.Matches[0].ID != "b" || got.Matches[1].ID != "a" ||
		*got.Collection != (jlite.CollectionInfo{Dimensions: 3, Metric: "l2", Vectors: 3}) {
		t.Fatalf("search %+v %+v", got, got.Collection)
	}
	got, err = w.Get(jlite.ReadRequest{Namespace: ns, Collection: "docs", Key: "b"})
	testkit.Check(t, err)
	if !got.Found || !slices.Equal(got.Vector, []float32{1, 0, 0}) {
		t.Fatalf("vector %+v", got)
	}

	// Same options again succeed; the store rejects conflicting ones.
	write("again", create)
	other := create
	other.Metric = "cosine"
	rejected(t, w, "other-options", other)
	rejected(t, w, "dimensions", put("d", 1, 2))
	missing := put("d", 1, 2, 3)
	missing.Collection = "missing"
	rejected(t, w, "missing-collection", missing)
	// Shapes rejected before admission.
	rejected(t, w, "metric", jlite.Mutation{Operation: jlite.VectorCollectionCreate, Collection: "x", Dimensions: 2, Metric: "manhattan"})
	rejected(t, w, "store-field", jlite.Mutation{Operation: jlite.VectorPut, Collection: "docs", Key: "d", Vector: []float32{1, 2, 3}, Graph: "g"})
	rejected(t, w, "main-field", jlite.Mutation{Operation: jlite.Put, Key: "k", Collection: "docs"})
	rejected(t, w, "undeclared", jlite.Mutation{Operation: jlite.VectorPut, Store: "other", Collection: "docs", Key: "d", Vector: []float32{1, 2, 3}})
	for _, bad := range []jlite.ReadRequest{
		{Namespace: ns, Collection: "docs", Vector: []float32{1, 0, 0}},
		{Namespace: ns, Collection: "docs", Vector: []float32{1, 0, 0}, Limit: 1 << 20},
		{Namespace: ns, Collection: "docs", Key: "b", Limit: 1},
		{Namespace: ns, Store: "media", Collection: "docs", Key: "b"},
	} {
		if _, err := w.Get(bad); !errors.Is(err, jlite.ErrInvalidRequest) {
			t.Fatalf("read %+v: %v", bad, err)
		}
	}
	if _, err := w.Get(jlite.ReadRequest{Namespace: ns, Collection: "docs", Vector: []float32{1, 0}, Limit: 1}); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("query dimensions: %v", err)
	}

	// Deletes of what is missing succeed.
	del := jlite.Mutation{Operation: jlite.VectorDelete, Collection: "docs", Key: "a"}
	gone := del
	gone.Collection = "gone"
	write("delete", del, del, gone)
	drop := jlite.Mutation{Operation: jlite.VectorCollectionDelete, Collection: "docs"}
	write("drop", drop, drop)
	got, err = w.Get(jlite.ReadRequest{Namespace: ns, Collection: "docs", Key: "b"})
	testkit.Check(t, err)
	if got.Found || got.Collection != nil {
		t.Fatalf("dropped collection %+v", got)
	}
	if state, err := w.State(); err != nil || state.Sequence != 0 {
		t.Fatalf("main ledger moved: %+v %v", state, err)
	}

	// A transaction write may change main and stores.
	tx := jlite.TransactionRequest{ID: jlite.NewTransactionID(), Writes: []jlite.TransactionWrite{
		{Namespace: "alpha", Mutations: []jlite.Mutation{put("a", 1, 2, 3), {Operation: jlite.Put, Key: "k"}}},
		{Namespace: "beta", Mutations: []jlite.Mutation{{Operation: jlite.Put, Key: "k"}}},
	}}
	testkit.Check(t, tx.Validate(cfg.Limits))
}

func TestGraphStore(t *testing.T) {
	cfg := testkit.SchemaConfig()
	cfg.Namespaces[0].Stores = append(cfg.Namespaces[0].Stores, jlite.StoreSpec{Role: "graph", Name: "default"})
	w, write := storeWriter(t, cfg)
	ns := "project:alpha"
	node := func(id, kind string) jlite.Mutation {
		return jlite.Mutation{Operation: jlite.GraphNodePut, Graph: "social", Key: id, Kind: kind}
	}
	edge := func(op jlite.Operation, from, typ, to string) jlite.Mutation {
		return jlite.Mutation{Operation: op, Graph: "social", Key: from, EdgeType: typ, To: to}
	}
	write("graph", jlite.Mutation{Operation: jlite.GraphCreate, Graph: "social"}, node("a", "person"), node("b", "person"), node("c", "city"))
	res := write("edges", edge(jlite.GraphEdgePut, "a", "knows", "b"), edge(jlite.GraphEdgePut, "b", "knows", "c"), edge(jlite.GraphEdgePut, "a", "lives", "c"))
	if res.Sequence != 2 {
		t.Fatalf("store sequence %d", res.Sequence)
	}
	read := func(r jlite.ReadRequest) jlite.ReadResult {
		t.Helper()
		r.Namespace, r.Graph = ns, "social"
		got, err := w.Get(r)
		testkit.Check(t, err)
		return got
	}
	ids := func(items []jlite.GraphItem) []string {
		var out []string
		for _, n := range items {
			out = append(out, n.ID)
		}
		slices.Sort(out)
		return out
	}
	if got := read(jlite.ReadRequest{Key: "a"}); !got.Found || len(got.Nodes) != 1 || got.Nodes[0].Kind != "person" {
		t.Fatalf("node %+v", got)
	}
	if got := read(jlite.ReadRequest{Key: "a", Direction: "out", Limit: 10}); !slices.Equal(ids(got.Nodes), []string{"b", "c"}) {
		t.Fatalf("out of a %+v", got.Nodes)
	}
	if got := read(jlite.ReadRequest{Key: "a", Direction: "out", EdgeType: "knows", Limit: 10}); !slices.Equal(ids(got.Nodes), []string{"b"}) || got.Nodes[0].EdgeType != "knows" {
		t.Fatalf("knows of a %+v", got.Nodes)
	}
	if got := read(jlite.ReadRequest{Key: "c", Direction: "in", Limit: 10}); !slices.Equal(ids(got.Nodes), []string{"a", "b"}) {
		t.Fatalf("into c %+v", got.Nodes)
	}
	walk := read(jlite.ReadRequest{Key: "a", Depth: 2, EdgeType: "knows", Limit: 10})
	if !slices.ContainsFunc(walk.Nodes, func(n jlite.GraphItem) bool { return n.ID == "c" && n.Depth == 2 && n.From == "b" }) {
		t.Fatalf("walk %+v", walk.Nodes)
	}
	if got := read(jlite.ReadRequest{Key: "zz", Direction: "out", Limit: 1}); got.Found || got.AppliedSequence != 2 {
		t.Fatalf("missing node %+v", got)
	}

	rejected(t, w, "missing-endpoint", edge(jlite.GraphEdgePut, "a", "knows", "zz"))
	rejected(t, w, "missing-graph", jlite.Mutation{Operation: jlite.GraphNodePut, Graph: "other", Key: "a", Kind: "person"})
	rejected(t, w, "kind", jlite.Mutation{Operation: jlite.GraphNodePut, Graph: "social", Key: "a", Kind: "no spaces"})
	rejected(t, w, "edge-kind", jlite.Mutation{Operation: jlite.GraphEdgePut, Graph: "social", Key: "a", EdgeType: "knows", To: "b", Kind: "person"})
	if _, err := w.Get(jlite.ReadRequest{Namespace: ns, Graph: "social", Key: "a", Direction: "up", Limit: 1}); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("direction: %v", err)
	}

	// Deleting a node deletes its edges; deletes of what is missing succeed.
	write("delete-b", jlite.Mutation{Operation: jlite.GraphNodeDelete, Graph: "social", Key: "b"}, jlite.Mutation{Operation: jlite.GraphNodeDelete, Graph: "social", Key: "b"},
		edge(jlite.GraphEdgeDelete, "a", "knows", "b"), edge(jlite.GraphEdgePut, "a", "lives", "c"))
	if got := read(jlite.ReadRequest{Key: "c", Direction: "in", Limit: 10}); !slices.Equal(ids(got.Nodes), []string{"a"}) {
		t.Fatalf("into c after delete %+v", got.Nodes)
	}
	write("drop", jlite.Mutation{Operation: jlite.GraphDelete, Graph: "social"}, jlite.Mutation{Operation: jlite.GraphDelete, Graph: "social"})
	if got := read(jlite.ReadRequest{Key: "a"}); got.Found {
		t.Fatalf("dropped graph %+v", got)
	}
}

func TestTableQuery(t *testing.T) {
	w, write := storeWriter(t, testkit.SchemaConfig())
	ns := "project:alpha"
	for i, name := range []string{"ann", "bob", "ann", "cat", "ann"} {
		cells := map[string]string{"id": string(rune('1' + i)), "name": `"` + name + `"`}
		if i < 4 {
			cells["score"] = "1.5"
		}
		write("user"+cells["id"], jlite.Mutation{Operation: jlite.Insert, Table: "users", Row: testkit.Row(cells)})
	}
	query := func(r jlite.ReadRequest) jlite.ReadResult {
		t.Helper()
		r.Namespace, r.Table = ns, "users"
		got, err := w.Get(r)
		testkit.Check(t, err)
		return got
	}
	idsOf := func(got jlite.ReadResult) []string {
		var out []string
		for _, r := range got.Rows {
			out = append(out, string(r["id"]))
		}
		return out
	}
	page := query(jlite.ReadRequest{Where: testkit.Row(map[string]string{"name": `"ann"`}), Limit: 2})
	if !page.Found || !page.More || page.AppliedSequence != 5 || !slices.Equal(idsOf(page), []string{"1", "3"}) || string(page.Rows[0]["name"]) != `"ann"` {
		t.Fatalf("first page %+v", page)
	}
	page = query(jlite.ReadRequest{Where: testkit.Row(map[string]string{"name": `"ann"`}), After: testkit.Row(map[string]string{"id": "3"}), Limit: 2})
	if page.More || !slices.Equal(idsOf(page), []string{"5"}) {
		t.Fatalf("second page %+v", page)
	}
	if page = query(jlite.ReadRequest{Where: testkit.Row(map[string]string{"score": "null"}), Limit: 10}); !slices.Equal(idsOf(page), []string{"5"}) {
		t.Fatalf("null match %+v", page)
	}
	if page = query(jlite.ReadRequest{Limit: 10}); len(page.Rows) != 5 || page.More {
		t.Fatalf("all rows %+v", page)
	}
	if page = query(jlite.ReadRequest{Where: testkit.Row(map[string]string{"name": `"dan"`}), Limit: 10}); !page.Found || len(page.Rows) != 0 {
		t.Fatalf("no match %+v", page)
	}
	for _, bad := range []jlite.ReadRequest{
		{Where: testkit.Row(map[string]string{"missing": "1"}), Limit: 1},
		{Where: testkit.Row(map[string]string{"name": "1"}), Limit: 1},
		{Limit: jlite.MaxQueryRows + 1},
		{PrimaryKey: testkit.Row(map[string]string{"id": "1"}), Limit: 1},
		{After: testkit.Row(map[string]string{"name": `"ann"`}), Limit: 1},
		{Where: testkit.Row(map[string]string{"name": `"ann"`})},
	} {
		bad.Namespace, bad.Table = ns, "users"
		if _, err := w.Get(bad); !errors.Is(err, jlite.ErrInvalidRequest) {
			t.Fatalf("query %+v: %v", bad, err)
		}
	}
}

// Range bounds and an order column page through every row exactly once in
// either direction, with null order cells first ascending and last
// descending.
func TestTableRangeAndOrder(t *testing.T) {
	w, write := storeWriter(t, testkit.SchemaConfig())
	ns := "project:alpha"
	for i, score := range []string{"3.0", "1.0", "null", "2.0", "1.0", "null"} {
		id := string(rune('1' + i))
		write("user"+id, jlite.Mutation{Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": id, "name": `"u` + id + `"`, "score": score})})
	}
	query := func(r jlite.ReadRequest) jlite.ReadResult {
		t.Helper()
		r.Namespace, r.Table = ns, "users"
		got, err := w.Get(r)
		testkit.Check(t, err)
		return got
	}
	idsOf := func(rows []map[string]json.RawMessage) []string {
		var out []string
		for _, r := range rows {
			out = append(out, string(r["id"]))
		}
		return out
	}
	// pages reads r two rows at a time, each page after the last row of the
	// one before.
	pages := func(r jlite.ReadRequest) []string {
		t.Helper()
		var rows []map[string]json.RawMessage
		for {
			r.Limit = 2
			got := query(r)
			rows = append(rows, got.Rows...)
			if !got.More {
				return idsOf(rows)
			}
			last := got.Rows[len(got.Rows)-1]
			r.After = map[string]json.RawMessage{"id": last["id"]}
			if r.OrderBy != "" {
				r.After[r.OrderBy] = last[r.OrderBy]
			}
		}
	}
	rangeOf := func(from, to string) map[string]jlite.Range {
		var b jlite.Range
		if from != "" {
			b.From = json.RawMessage(from)
		}
		if to != "" {
			b.To = json.RawMessage(to)
		}
		return map[string]jlite.Range{"score": b}
	}
	for _, c := range []struct {
		name string
		r    jlite.ReadRequest
		want []string
	}{
		{"range", jlite.ReadRequest{Range: rangeOf("1", "3")}, []string{"2", "4", "5"}},
		{"from", jlite.ReadRequest{Range: rangeOf("2", "")}, []string{"1", "4"}},
		{"to", jlite.ReadRequest{Range: rangeOf("", "2")}, []string{"2", "5"}},
		{"range and where", jlite.ReadRequest{Range: rangeOf("1", ""), Where: testkit.Row(map[string]string{"name": `"u5"`})}, []string{"5"}},
		{"key descending", jlite.ReadRequest{Descending: true}, []string{"6", "5", "4", "3", "2", "1"}},
		{"ascending", jlite.ReadRequest{OrderBy: "score"}, []string{"3", "6", "2", "5", "4", "1"}},
		{"descending", jlite.ReadRequest{OrderBy: "score", Descending: true}, []string{"1", "4", "5", "2", "6", "3"}},
		{"ordered range", jlite.ReadRequest{OrderBy: "score", Descending: true, Range: rangeOf("1", "3")}, []string{"4", "5", "2"}},
		{"key column", jlite.ReadRequest{OrderBy: "id", Descending: true}, []string{"6", "5", "4", "3", "2", "1"}},
	} {
		r := c.r
		r.Limit = 10
		if got := idsOf(query(r).Rows); !slices.Equal(got, c.want) {
			t.Fatalf("%s: %v, want %v", c.name, got, c.want)
		}
		if got := pages(c.r); !slices.Equal(got, c.want) {
			t.Fatalf("%s paged: %v, want %v", c.name, got, c.want)
		}
	}
	for _, bad := range []jlite.ReadRequest{
		{Range: map[string]jlite.Range{"missing": {From: json.RawMessage("1")}}, Limit: 1},
		{Range: map[string]jlite.Range{"score": {}}, Limit: 1},
		{Range: map[string]jlite.Range{"score": {From: json.RawMessage("null")}}, Limit: 1},
		{Range: map[string]jlite.Range{"score": {From: json.RawMessage(`"high"`)}}, Limit: 1},
		{Range: rangeOf("1", "")},
		{OrderBy: "missing", Limit: 1},
		{OrderBy: "score"},
		{OrderBy: "score", After: testkit.Row(map[string]string{"id": "1"}), Limit: 1},
		{OrderBy: "name", After: testkit.Row(map[string]string{"id": "1", "name": "null"}), Limit: 1},
		{PrimaryKey: testkit.Row(map[string]string{"id": "1"}), Descending: true},
	} {
		bad.Namespace, bad.Table = ns, "users"
		if _, err := w.Get(bad); !errors.Is(err, jlite.ErrInvalidRequest) {
			t.Fatalf("query %+v: %v", bad, err)
		}
	}
}

func TestObjectStreamAndChunkCleanup(t *testing.T) {
	cfg := testkit.SchemaConfig()
	cfg.Limits.MaxValueBytes, cfg.Limits.MaxRequestBytes = 4<<10, 8<<10
	w, write := storeWriter(t, cfg)
	ctx := t.Context()
	ns := "project:alpha"
	data := testkit.Pattern(20<<10 + 123)

	// A stream sends what ObjectRequests returns, however the reader splits.
	var sent []jlite.WriteRequest
	id, err := jlite.ObjectStream(ns, "media", "s", iotest.OneByteReader(bytes.NewReader(data)), cfg.Limits, func(r jlite.WriteRequest) error {
		sent = append(sent, r)
		_, err := w.Write(ctx, r)
		return err
	})
	testkit.Check(t, err)
	wantID, want, err := jlite.ObjectRequests(ns, "media", "s", data, cfg.Limits)
	testkit.Check(t, err)
	if id != wantID || !reflect.DeepEqual(sent, want) {
		t.Fatalf("stream sent %d writes, want %d", len(sent), len(want))
	}
	got, err := w.Get(jlite.ReadRequest{Namespace: ns, Store: "media", Object: id, Manifest: true})
	testkit.Check(t, err)
	if !got.Found || got.Object.Size != uint64(len(data)) {
		t.Fatalf("manifest %+v", got)
	}

	// A failing send stops the stream at once.
	stop := errors.New("stop")
	calls := 0
	if _, err = jlite.ObjectStream(ns, "media", "t", bytes.NewReader(data), cfg.Limits, func(jlite.WriteRequest) error { calls++; return stop }); !errors.Is(err, stop) || calls != 1 {
		t.Fatalf("stopped stream: %v after %d sends", err, calls)
	}

	// A loose chunk can be deleted; a chunk an object uses stays.
	loose := []byte("loose chunk")
	write("loose", jlite.Mutation{Operation: jlite.ObjectChunk, Store: "media", Key: jlite.ObjectID(loose), Value: loose})
	write("cleanup", jlite.Mutation{Operation: jlite.ObjectChunkDelete, Store: "media", Key: jlite.ObjectID(loose)},
		jlite.Mutation{Operation: jlite.ObjectChunkDelete, Store: "media", Key: got.Object.Chunks[0].ID})
	rejected(t, w, "assemble-deleted", jlite.Mutation{Operation: jlite.ObjectAssemble, Store: "media", Key: jlite.ObjectID(loose),
		Chunks: []jlite.ChunkRef{{ID: jlite.ObjectID(loose), Size: uint64(len(loose))}}})
	if got := testkit.ReadObjectBytes(t, ctx, func(_ context.Context, r jlite.ReadRequest) (jlite.ReadResult, error) {
		r.Namespace = ns
		return w.Get(r)
	}, "media", id, 0); !bytes.Equal(got, data) {
		t.Fatal("object changed after chunk cleanup")
	}
}

// A store removed and added back under its old name is a new, empty store
// to every handle opened before, also when nothing was read in between.
func TestStoreAddedBack(t *testing.T) {
	w, write := spanWriter(t)
	write("before", spanPut("old")...)
	media := []jlite.StoreSpec{{Role: "object", Name: "media"}}
	reads := spanReads("old")
	for _, r := range reads {
		_, err := w.Get(r)
		testkit.Check(t, err)
	}
	_, _, err := w.RemoveStores(media, nil)
	testkit.Check(t, err)
	_, _, err = w.AddStores(media)
	testkit.Check(t, err)
	for i, r := range reads {
		got, err := w.Get(r)
		if err != nil || got.Found != (i != 1) {
			t.Fatalf("read %d after the store was added back: found %v, %v", i, got.Found, err)
		}
	}
	write("after", spanPut("new")...)
	checkSpan(t, w, "new", true)
	path, cfg := w.path, w.cfg
	testkit.Check(t, w.Close())
	w, err = OpenWriter(path, "project:alpha", cfg, jlite.DefaultWriterOptions(), nil, false)
	testkit.Check(t, err)
	defer func() { testkit.Check(t, w.Close()) }()
	checkSpan(t, w, "new", true)
}

// Handles that stay idle after a removal, such as the readers of a past burst
// and the writers of other stores, don't hold up the next one. A replicated
// set lets go of a removed store's file only when no handle has it attached.
func TestRemoveStoresIdleHandles(t *testing.T) {
	w, _ := txNamespace(t)
	read := func() {
		t.Helper()
		_, err := w.Get(jlite.ReadRequest{Namespace: w.namespace, Key: "none"})
		testkit.Check(t, err)
	}
	for _, st := range w.LiveSchema().Stores {
		_, err := w.storeWriter(st)
		testkit.Check(t, err)
	}
	_, err := w.spanWriter()
	testkit.Check(t, err)
	read()
	stores := w.LiveSchema().Stores
	if len(stores) < 3 {
		t.Fatalf("stores %v", stores)
	}
	for _, remove := range [][]jlite.StoreSpec{stores[:2], stores[2:3]} {
		_, _, err = w.RemoveStores(remove, nil)
		testkit.Check(t, err)
		read()
	}
}

// A store with changes in its log that another handle reads is not removed:
// Zova would leave them there and refuse to open the set again. With an empty
// log it is, but main's log cannot be copied, so idle handles keep a claim on
// the store's file. Either way removals go on once the read is over.
func TestRemoveStoresWhileRead(t *testing.T) {
	for name, empty := range map[string]bool{"changes": false, "empty log": true} {
		t.Run(name, func(t *testing.T) {
			w, _ := txNamespace(t)
			stores := w.LiveSchema().Stores
			for _, st := range stores {
				_, err := w.storeWriter(st)
				testkit.Check(t, err)
			}
			if empty {
				_, err := w.db.Checkpoint(zova.CheckpointTruncate)
				testkit.Check(t, err)
			}
			reader, err := zova.Open(w.path)
			testkit.Check(t, err)
			testkit.Check(t, reader.Begin())
			_, _, err = SelectInt(reader, "SELECT sequence FROM jlite_state")
			testkit.Check(t, err)
			_, _, err = w.RemoveStores(stores[:1], nil)
			kept := slices.Equal(w.LiveSchema().Stores, stores)
			if empty && (err != nil || kept) || !empty && (ZovaStatus(err) != zova.StatusBusy || !kept) {
				t.Fatalf("removal during a read: %v, kept %v", err, kept)
			}
			testkit.Check(t, reader.Rollback())
			testkit.Check(t, reader.Close())
			for _, st := range stores[:2] {
				_, _, err = w.RemoveStores([]jlite.StoreSpec{st}, nil)
				testkit.Check(t, err)
			}
			testkit.Check(t, w.Close())
			next, err := OpenWriter(w.path, w.namespace, w.cfg, jlite.DefaultWriterOptions(), nil, true)
			testkit.Check(t, err)
			testkit.Check(t, next.Close())
		})
	}
}

// A read that finds the reader pool closed by a store removal opens it again,
// however the two interleave.
func TestReadDuringStoreRemoval(t *testing.T) {
	w, _ := txNamespace(t)
	stop, done := make(chan struct{}), make(chan error, 4)
	for range cap(done) {
		go func() {
			for {
				select {
				case <-stop:
					done <- nil
					return
				default:
				}
				if _, err := w.Get(jlite.ReadRequest{Namespace: w.namespace, Key: "none"}); err != nil {
					done <- err
					return
				}
			}
		}()
	}
	for range 300 {
		w.mu.Lock()
		err := w.unbindStore(jlite.StoreSpec{Role: "object", Name: "removed"}, nil, nil)
		w.mu.Unlock()
		testkit.Check(t, err)
	}
	close(stop)
	for range cap(done) {
		testkit.Check(t, <-done)
	}
}
