package jlite

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"testing/iotest"
)

func storeWriter(t *testing.T, cfg Config) (*Writer, func(string, ...Mutation) WriteResult) {
	t.Helper()
	w := openTestWriter(t, filepath.Join(t.TempDir(), "main.zova"), cfg, DefaultWriterOptions())
	return w, func(id string, ms ...Mutation) WriteResult {
		t.Helper()
		res, err := w.Write(t.Context(), rowWrite(id, ms...))
		checkNative(t, err)
		return res
	}
}

func rejected(t *testing.T, w *Writer, why string, ms ...Mutation) {
	t.Helper()
	if _, err := w.Write(t.Context(), rowWrite(why, ms...)); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("%s: %v", why, err)
	}
}

func TestVectorStore(t *testing.T) {
	cfg := schemaConfig()
	w, write := storeWriter(t, cfg)
	ns := "project:alpha"
	create := Mutation{Operation: VectorCollectionCreate, Collection: "docs", Dimensions: 3, Metric: "l2"}
	put := func(id string, v ...float32) Mutation {
		return Mutation{Operation: VectorPut, Collection: "docs", Key: id, Vector: v}
	}
	if res := write("create", create); res.Sequence != 1 {
		t.Fatalf("store sequence %d", res.Sequence)
	}
	if res := write("put", put("a", 0, 0, 0), put("b", 1, 0, 0), put("c", 5, 5, 5)); res.Sequence != 2 {
		t.Fatalf("store sequence %d", res.Sequence)
	}

	got, err := w.Get(ReadRequest{Namespace: ns, Collection: "docs", Vector: []float32{0.9, 0, 0}, Limit: 2, MinSequence: 2})
	checkNative(t, err)
	if !got.Found || got.AppliedSequence != 2 || len(got.Matches) != 2 || got.Matches[0].ID != "b" || got.Matches[1].ID != "a" ||
		*got.Collection != (CollectionInfo{Dimensions: 3, Metric: "l2", Vectors: 3}) {
		t.Fatalf("search %+v %+v", got, got.Collection)
	}
	got, err = w.Get(ReadRequest{Namespace: ns, Collection: "docs", Key: "b"})
	checkNative(t, err)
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
	rejected(t, w, "two-members", put("d", 1, 2, 3), Mutation{Operation: Put, Key: "k"})
	rejected(t, w, "metric", Mutation{Operation: VectorCollectionCreate, Collection: "x", Dimensions: 2, Metric: "manhattan"})
	rejected(t, w, "store-field", Mutation{Operation: VectorPut, Collection: "docs", Key: "d", Vector: []float32{1, 2, 3}, Graph: "g"})
	rejected(t, w, "main-field", Mutation{Operation: Put, Key: "k", Collection: "docs"})
	rejected(t, w, "undeclared", Mutation{Operation: VectorPut, Store: "other", Collection: "docs", Key: "d", Vector: []float32{1, 2, 3}})
	for _, bad := range []ReadRequest{
		{Namespace: ns, Collection: "docs", Vector: []float32{1, 0, 0}},
		{Namespace: ns, Collection: "docs", Vector: []float32{1, 0, 0}, Limit: 1 << 20},
		{Namespace: ns, Collection: "docs", Key: "b", Limit: 1},
		{Namespace: ns, Store: "media", Collection: "docs", Key: "b"},
	} {
		if _, err := w.Get(bad); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("read %+v: %v", bad, err)
		}
	}
	if _, err := w.Get(ReadRequest{Namespace: ns, Collection: "docs", Vector: []float32{1, 0}, Limit: 1}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("query dimensions: %v", err)
	}

	// Deletes of what is missing succeed.
	del := Mutation{Operation: VectorDelete, Collection: "docs", Key: "a"}
	gone := del
	gone.Collection = "gone"
	write("delete", del, del, gone)
	drop := Mutation{Operation: VectorCollectionDelete, Collection: "docs"}
	write("drop", drop, drop)
	got, err = w.Get(ReadRequest{Namespace: ns, Collection: "docs", Key: "b"})
	checkNative(t, err)
	if got.Found || got.Collection != nil {
		t.Fatalf("dropped collection %+v", got)
	}
	if state, err := w.State(); err != nil || state.Sequence != 0 {
		t.Fatalf("main ledger moved: %+v %v", state, err)
	}

	tx := TransactionRequest{ID: NewTransactionID(), Writes: []TransactionWrite{
		{Namespace: "alpha", Mutations: []Mutation{put("a", 1, 2, 3)}},
		{Namespace: "beta", Mutations: []Mutation{{Operation: Put, Key: "k"}}},
	}}
	if err := tx.Validate(cfg.Limits); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("store mutation in a transaction: %v", err)
	}
}

func TestGraphStore(t *testing.T) {
	cfg := schemaConfig()
	cfg.Namespaces[0].Stores = append(cfg.Namespaces[0].Stores, StoreSpec{Role: "graph", Name: "default"})
	w, write := storeWriter(t, cfg)
	ns := "project:alpha"
	node := func(id, kind string) Mutation {
		return Mutation{Operation: GraphNodePut, Graph: "social", Key: id, Kind: kind}
	}
	edge := func(op Operation, from, typ, to string) Mutation {
		return Mutation{Operation: op, Graph: "social", Key: from, EdgeType: typ, To: to}
	}
	write("graph", Mutation{Operation: GraphCreate, Graph: "social"}, node("a", "person"), node("b", "person"), node("c", "city"))
	res := write("edges", edge(GraphEdgePut, "a", "knows", "b"), edge(GraphEdgePut, "b", "knows", "c"), edge(GraphEdgePut, "a", "lives", "c"))
	if res.Sequence != 2 {
		t.Fatalf("store sequence %d", res.Sequence)
	}
	read := func(r ReadRequest) ReadResult {
		t.Helper()
		r.Namespace, r.Graph = ns, "social"
		got, err := w.Get(r)
		checkNative(t, err)
		return got
	}
	ids := func(items []GraphItem) []string {
		var out []string
		for _, n := range items {
			out = append(out, n.ID)
		}
		slices.Sort(out)
		return out
	}
	if got := read(ReadRequest{Key: "a"}); !got.Found || len(got.Nodes) != 1 || got.Nodes[0].Kind != "person" {
		t.Fatalf("node %+v", got)
	}
	if got := read(ReadRequest{Key: "a", Direction: "out", Limit: 10}); !slices.Equal(ids(got.Nodes), []string{"b", "c"}) {
		t.Fatalf("out of a %+v", got.Nodes)
	}
	if got := read(ReadRequest{Key: "a", Direction: "out", EdgeType: "knows", Limit: 10}); !slices.Equal(ids(got.Nodes), []string{"b"}) || got.Nodes[0].EdgeType != "knows" {
		t.Fatalf("knows of a %+v", got.Nodes)
	}
	if got := read(ReadRequest{Key: "c", Direction: "in", Limit: 10}); !slices.Equal(ids(got.Nodes), []string{"a", "b"}) {
		t.Fatalf("into c %+v", got.Nodes)
	}
	walk := read(ReadRequest{Key: "a", Depth: 2, EdgeType: "knows", Limit: 10})
	if !slices.ContainsFunc(walk.Nodes, func(n GraphItem) bool { return n.ID == "c" && n.Depth == 2 && n.From == "b" }) {
		t.Fatalf("walk %+v", walk.Nodes)
	}
	if got := read(ReadRequest{Key: "zz", Direction: "out", Limit: 1}); got.Found || got.AppliedSequence != 2 {
		t.Fatalf("missing node %+v", got)
	}

	rejected(t, w, "missing-endpoint", edge(GraphEdgePut, "a", "knows", "zz"))
	rejected(t, w, "missing-graph", Mutation{Operation: GraphNodePut, Graph: "other", Key: "a", Kind: "person"})
	rejected(t, w, "kind", Mutation{Operation: GraphNodePut, Graph: "social", Key: "a", Kind: "no spaces"})
	rejected(t, w, "edge-kind", Mutation{Operation: GraphEdgePut, Graph: "social", Key: "a", EdgeType: "knows", To: "b", Kind: "person"})
	if _, err := w.Get(ReadRequest{Namespace: ns, Graph: "social", Key: "a", Direction: "up", Limit: 1}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("direction: %v", err)
	}

	// Deleting a node deletes its edges; deletes of what is missing succeed.
	write("delete-b", Mutation{Operation: GraphNodeDelete, Graph: "social", Key: "b"}, Mutation{Operation: GraphNodeDelete, Graph: "social", Key: "b"},
		edge(GraphEdgeDelete, "a", "knows", "b"), edge(GraphEdgePut, "a", "lives", "c"))
	if got := read(ReadRequest{Key: "c", Direction: "in", Limit: 10}); !slices.Equal(ids(got.Nodes), []string{"a"}) {
		t.Fatalf("into c after delete %+v", got.Nodes)
	}
	write("drop", Mutation{Operation: GraphDelete, Graph: "social"}, Mutation{Operation: GraphDelete, Graph: "social"})
	if got := read(ReadRequest{Key: "a"}); got.Found {
		t.Fatalf("dropped graph %+v", got)
	}
}

func TestTableQuery(t *testing.T) {
	w, write := storeWriter(t, schemaConfig())
	ns := "project:alpha"
	for i, name := range []string{"ann", "bob", "ann", "cat", "ann"} {
		cells := map[string]string{"id": string(rune('1' + i)), "name": `"` + name + `"`}
		if i < 4 {
			cells["score"] = "1.5"
		}
		write("user"+cells["id"], Mutation{Operation: Insert, Table: "users", Row: row(cells)})
	}
	query := func(r ReadRequest) ReadResult {
		t.Helper()
		r.Namespace, r.Table = ns, "users"
		got, err := w.Get(r)
		checkNative(t, err)
		return got
	}
	idsOf := func(got ReadResult) []string {
		var out []string
		for _, r := range got.Rows {
			out = append(out, string(r["id"]))
		}
		return out
	}
	page := query(ReadRequest{Where: row(map[string]string{"name": `"ann"`}), Limit: 2})
	if !page.Found || !page.More || page.AppliedSequence != 5 || !slices.Equal(idsOf(page), []string{"1", "3"}) || string(page.Rows[0]["name"]) != `"ann"` {
		t.Fatalf("first page %+v", page)
	}
	page = query(ReadRequest{Where: row(map[string]string{"name": `"ann"`}), After: row(map[string]string{"id": "3"}), Limit: 2})
	if page.More || !slices.Equal(idsOf(page), []string{"5"}) {
		t.Fatalf("second page %+v", page)
	}
	if page = query(ReadRequest{Where: row(map[string]string{"score": "null"}), Limit: 10}); !slices.Equal(idsOf(page), []string{"5"}) {
		t.Fatalf("null match %+v", page)
	}
	if page = query(ReadRequest{Limit: 10}); len(page.Rows) != 5 || page.More {
		t.Fatalf("all rows %+v", page)
	}
	if page = query(ReadRequest{Where: row(map[string]string{"name": `"dan"`}), Limit: 10}); !page.Found || len(page.Rows) != 0 {
		t.Fatalf("no match %+v", page)
	}
	for _, bad := range []ReadRequest{
		{Where: row(map[string]string{"missing": "1"}), Limit: 1},
		{Where: row(map[string]string{"name": "1"}), Limit: 1},
		{Limit: maxQueryRows + 1},
		{PrimaryKey: row(map[string]string{"id": "1"}), Limit: 1},
		{After: row(map[string]string{"name": `"ann"`}), Limit: 1},
		{Where: row(map[string]string{"name": `"ann"`})},
	} {
		bad.Namespace, bad.Table = ns, "users"
		if _, err := w.Get(bad); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("query %+v: %v", bad, err)
		}
	}
}

func TestObjectStreamAndChunkCleanup(t *testing.T) {
	cfg := schemaConfig()
	cfg.Limits.MaxValueBytes, cfg.Limits.MaxRequestBytes = 4<<10, 8<<10
	w, write := storeWriter(t, cfg)
	ctx := t.Context()
	ns := "project:alpha"
	data := pattern(20<<10 + 123)

	// A stream sends what ObjectRequests returns, however the reader splits.
	var sent []WriteRequest
	id, err := ObjectStream(ns, "media", "s", iotest.OneByteReader(bytes.NewReader(data)), cfg.Limits, func(r WriteRequest) error {
		sent = append(sent, r)
		_, err := w.Write(ctx, r)
		return err
	})
	checkNative(t, err)
	wantID, want, err := ObjectRequests(ns, "media", "s", data, cfg.Limits)
	checkNative(t, err)
	if id != wantID || !reflect.DeepEqual(sent, want) {
		t.Fatalf("stream sent %d writes, want %d", len(sent), len(want))
	}
	got, err := w.Get(ReadRequest{Namespace: ns, Store: "media", Object: id, Manifest: true})
	checkNative(t, err)
	if !got.Found || got.Object.Size != uint64(len(data)) {
		t.Fatalf("manifest %+v", got)
	}

	// A failing send stops the stream at once.
	stop := errors.New("stop")
	calls := 0
	if _, err = ObjectStream(ns, "media", "t", bytes.NewReader(data), cfg.Limits, func(WriteRequest) error { calls++; return stop }); !errors.Is(err, stop) || calls != 1 {
		t.Fatalf("stopped stream: %v after %d sends", err, calls)
	}

	// A loose chunk can be deleted; a chunk an object uses stays.
	loose := []byte("loose chunk")
	write("loose", Mutation{Operation: ObjectChunk, Store: "media", Key: ObjectID(loose), Value: loose})
	write("cleanup", Mutation{Operation: ObjectChunkDelete, Store: "media", Key: ObjectID(loose)},
		Mutation{Operation: ObjectChunkDelete, Store: "media", Key: got.Object.Chunks[0].ID})
	rejected(t, w, "assemble-deleted", Mutation{Operation: ObjectAssemble, Store: "media", Key: ObjectID(loose),
		Chunks: []ChunkRef{{ID: ObjectID(loose), Size: uint64(len(loose))}}})
	if got := readObjectBytes(t, ctx, func(_ context.Context, r ReadRequest) (ReadResult, error) {
		r.Namespace = ns
		return w.Get(r)
	}, "media", id, 0); !bytes.Equal(got, data) {
		t.Fatal("object changed after chunk cleanup")
	}
}

func TestFederatedVectorSearch(t *testing.T) {
	cfg := runtimeConfig("owner")
	for i := range cfg.Namespaces {
		cfg.Namespaces[i].Stores = []StoreSpec{{Role: "vector", Name: "default"}}
	}
	r, err := OpenRuntime(t.TempDir(), cfg, DefaultNodeOptions())
	checkNative(t, err)
	t.Cleanup(func() { r.Close() })
	ctx := t.Context()
	alpha, beta := cfg.Namespaces[0].Namespace, cfg.Namespaces[1].Namespace
	load := func(ns string, ms ...Mutation) {
		t.Helper()
		_, err := r.Write(ctx, WriteRequest{RequestID: "load", Namespace: ns, Mutations: ms})
		checkNative(t, err)
	}
	vec := func(coll, id string, v ...float32) Mutation {
		return Mutation{Operation: VectorPut, Collection: coll, Key: id, Vector: v}
	}
	coll := func(name, metric string) Mutation {
		return Mutation{Operation: VectorCollectionCreate, Collection: name, Dimensions: 2, Metric: metric}
	}
	load(alpha, coll("docs", "l2"), vec("docs", "a1", 0, 0), vec("docs", "a2", 3, 3))
	load(beta, coll("docs", "l2"), coll("other", "cosine"), vec("docs", "b1", 1, 0), vec("docs", "b2", 0, 4), vec("other", "o1", 1, 1))
	search := func(collections ...string) []ReadRequest {
		out := []ReadRequest{}
		for i, ns := range []string{alpha, beta} {
			out = append(out, ReadRequest{Namespace: ns, Collection: collections[i], Vector: []float32{1, 1}, Limit: 3})
		}
		return out
	}
	hits, err := r.SearchVectors(ctx, search("docs", "docs"), 3)
	checkNative(t, err)
	want := []string{beta + "/b1", alpha + "/a1", alpha + "/a2"}
	var names []string
	for _, h := range hits {
		names = append(names, h.Namespace+"/"+h.ID)
	}
	if !slices.Equal(names, want) || !slices.IsSortedFunc(hits, func(a, b VectorMatch) int { return cmp.Compare(a.Distance, b.Distance) }) {
		t.Fatalf("merged %+v", hits)
	}
	if _, err = r.SearchVectors(ctx, search("docs", "other"), 3); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("incompatible collections: %v", err)
	}
	if hits, err = r.SearchVectors(ctx, search("docs", "missing"), 3); err != nil || len(hits) != 2 || hits[0].ID != "a1" || hits[1].ID != "a2" {
		t.Fatalf("one collection missing: %+v %v", hits, err)
	}
	if _, err = r.SearchVectors(ctx, search("docs", "docs")[:1], 0); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("zero limit: %v", err)
	}
	twice := search("docs", "docs")
	twice[1].Namespace = alpha
	if _, err = r.SearchVectors(ctx, twice, 3); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("duplicate namespace: %v", err)
	}
}
