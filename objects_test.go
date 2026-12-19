package jlite

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

func pattern(n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte(i*7 + i/251)
	}
	return out
}

// readObjectBytes reads a whole object range by range.
func readObjectBytes(t *testing.T, ctx context.Context, read func(context.Context, ReadRequest) (ReadResult, error), store, id string, min uint64) []byte {
	t.Helper()
	var out []byte
	for {
		got, err := read(ctx, ReadRequest{Namespace: testWrite().Namespace, Store: store, Object: id, Offset: uint64(len(out)), MinSequence: min})
		checkNative(t, err)
		if !got.Found || got.Object == nil {
			t.Fatalf("object %s missing: %+v", id, got)
		}
		out = append(out, got.Value...)
		if uint64(len(out)) == got.Object.Size {
			return out
		}
		if len(got.Value) == 0 {
			t.Fatalf("empty range at %d of %d", len(out), got.Object.Size)
		}
	}
}

func TestObjectStoreWrites(t *testing.T) {
	cfg := schemaConfig()
	cfg.Limits.MaxValueBytes, cfg.Limits.MaxRequestBytes = 4<<10, 8<<10
	path := filepath.Join(t.TempDir(), "main.zova")
	w := openTestWriter(t, path, cfg, DefaultWriterOptions())
	ctx := t.Context()
	ns := testWrite().Namespace
	get := func(_ context.Context, r ReadRequest) (ReadResult, error) { return w.Get(r) }

	small := []byte("hello object")
	smallID, reqs, err := ObjectRequests(ns, "media", "small", small, cfg.Limits)
	checkNative(t, err)
	if len(reqs) != 1 || reqs[0].Mutations[0].Operation != ObjectPut || smallID != ObjectID(small) {
		t.Fatalf("small upload %+v", reqs)
	}
	res, err := w.Write(ctx, reqs[0])
	checkNative(t, err)
	if res.Sequence != 1 {
		t.Fatalf("store sequence %d", res.Sequence)
	}

	data := pattern(20<<10 + 123)
	id, reqs, err := ObjectRequests(ns, "media", "big", data, cfg.Limits)
	checkNative(t, err)
	// Six chunks: the short last one shares the fifth chunk's write.
	if len(reqs) != 6 || reqs[5].Mutations[0].Operation != ObjectAssemble || len(reqs[4].Mutations) != 2 {
		t.Fatalf("chunked upload has %d writes", len(reqs))
	}
	// Assembling before the chunks exist rejects the write and leaves no trace.
	if _, err = w.Write(ctx, reqs[5]); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("assembly without chunks: %v", err)
	}
	for _, r := range reqs {
		res, err = w.Write(ctx, r)
		checkNative(t, err)
	}
	if res.Sequence != 7 {
		t.Fatalf("store sequence %d after upload", res.Sequence)
	}
	again, err := w.Write(ctx, reqs[5])
	checkNative(t, err)
	if again.Sequence != res.Sequence {
		t.Fatalf("retried assembly applied again: %d", again.Sequence)
	}
	if got := readObjectBytes(t, ctx, get, "media", id, res.Sequence); !bytes.Equal(got, data) {
		t.Fatal("object bytes differ")
	}
	manifest, err := w.Get(ReadRequest{Namespace: ns, Store: "media", Object: id, Manifest: true})
	checkNative(t, err)
	if !manifest.Found || manifest.Object.Size != uint64(len(data)) || len(manifest.Object.Chunks) != 6 || manifest.Object.Chunks[0].ID != reqs[0].Mutations[0].Key {
		t.Fatalf("manifest %+v", manifest.Object)
	}
	part, err := w.Get(ReadRequest{Namespace: ns, Store: "media", Object: id, Offset: 4000, Length: 200})
	checkNative(t, err)
	if !bytes.Equal(part.Value, data[4000:4200]) || part.AppliedSequence != 7 {
		t.Fatalf("range read %d bytes at %d", len(part.Value), part.AppliedSequence)
	}
	if state, err := w.State(); err != nil || state.Sequence != 0 {
		t.Fatalf("main ledger moved: %+v %v", state, err)
	}

	for name, r := range map[string]WriteRequest{
		"unknown store": {RequestID: "x", Namespace: ns, Mutations: []Mutation{{Operation: ObjectPut, Key: ObjectID(nil), Store: "nope"}}},
		"wrong key":     {RequestID: "x", Namespace: ns, Mutations: []Mutation{{Operation: ObjectPut, Key: ObjectID(nil), Value: []byte("x"), Store: "media"}}},
		"two members":   {RequestID: "x", Namespace: ns, Mutations: []Mutation{{Operation: ObjectDelete, Key: id, Store: "media"}, {Operation: Put, Key: "k"}}},
		"vector store":  {RequestID: "x", Namespace: ns, Mutations: []Mutation{{Operation: ObjectDelete, Key: id}}},
	} {
		if _, err := w.Write(ctx, r); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	for _, bad := range []ReadRequest{
		{Namespace: ns, Store: "media", Object: "abc"},
		{Namespace: ns, Store: "media", Object: id, Length: 5 << 10},
		{Namespace: ns, Store: "media", Object: id, Manifest: true, Offset: 1},
		{Namespace: ns, Object: id},
	} {
		if _, err := w.Get(bad); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("read %+v: %v", bad, err)
		}
	}

	del := WriteRequest{RequestID: "del", Namespace: ns, Mutations: []Mutation{{Operation: ObjectDelete, Key: id, Store: "media"}}}
	_, err = w.Write(ctx, del)
	checkNative(t, err)
	del.RequestID = "del-again"
	_, err = w.Write(ctx, del)
	checkNative(t, err)
	if got, err := w.Get(ReadRequest{Namespace: ns, Store: "media", Object: id}); err != nil || got.Found || got.AppliedSequence != 9 {
		t.Fatalf("deleted object %+v %v", got, err)
	}

	// The store's ledger and objects persist across reopen.
	checkNative(t, w.Close())
	w = openTestWriter(t, path, cfg, DefaultWriterOptions())
	if got := readObjectBytes(t, ctx, get, "media", smallID, 9); !bytes.Equal(got, small) {
		t.Fatal("small object lost on reopen")
	}
	if res, err = w.Write(ctx, del); err != nil || res.Sequence != 9 {
		t.Fatalf("retry after reopen %+v %v", res, err)
	}
}

func TestStoreWriterCommitsBesideMain(t *testing.T) {
	cfg := schemaConfig()
	w := openTestWriter(t, filepath.Join(t.TempDir(), "main.zova"), cfg, DefaultWriterOptions())
	ctx := t.Context()
	put := func(name string) WriteRequest {
		_, reqs, err := ObjectRequests(testWrite().Namespace, "media", name, []byte(name), cfg.Limits)
		checkNative(t, err)
		return reqs[0]
	}
	_, err := w.Write(ctx, put("first"))
	checkNative(t, err)

	// Another handle holds the main member, and the main writer's lock is
	// held too: a store write still commits.
	db, err := zova.Open(w.path)
	checkNative(t, err)
	defer db.Close()
	checkNative(t, db.BeginPreparable(zova.PreparableScope{Writes: []zova.PreparedMember{zova.PreparedMain}}))
	checkNative(t, db.Exec("UPDATE jlite_state SET sequence=sequence WHERE singleton=1"))
	w.mu.Lock()
	held, cancel := context.WithTimeout(ctx, 5*time.Second)
	res, err := w.Write(held, put("second"))
	cancel()
	w.mu.Unlock()
	checkNative(t, err)
	if res.Sequence != 2 {
		t.Fatalf("store sequence %d", res.Sequence)
	}
	if _, err = w.Write(ctx, testWrite()); zovaStatus(err) != zova.StatusBusy {
		t.Fatalf("main write beside a held main member: %v", err)
	}
	checkNative(t, db.Rollback())
	res, err = w.Write(ctx, testWrite())
	checkNative(t, err)
	if res.Sequence != 1 {
		t.Fatalf("main sequence %d", res.Sequence)
	}
}

func storesConfig(node string) Config {
	c := managedConfig(node)
	c.Namespaces[0].Stores = []StoreSpec{{Role: "object", Name: "default"}, {Role: "vector", Name: "default"}, {Role: "graph", Name: "default"}}
	return c
}

func sendWrite(t *testing.T, ctx context.Context, r *Runtime, req WriteRequest) WriteResult {
	t.Helper()
	for {
		res, err := r.Write(ctx, req)
		if err == nil {
			return res
		}
		if ctx.Err() != nil {
			t.Fatalf("write %s: %v", req.RequestID, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestStoresSwitchover(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, storesConfig("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	a := managedOpen(t, t.TempDir(), storesConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), storesConfig("replica"), o)
	ns := testWrite().Namespace

	// Upload through the standby, which forwards each write to the owner.
	data := pattern(200<<10 + 7)
	id, reqs, err := ObjectRequests(ns, "", "upload", data, DefaultLimits())
	checkNative(t, err)
	var last WriteResult
	for _, r := range reqs {
		last = sendWrite(t, ctx, b, r)
	}
	if !last.Confirmed || last.Sequence != uint64(len(reqs)) {
		t.Fatalf("upload %+v", last)
	}
	if got := readObjectBytes(t, ctx, b.Read, "", id, last.Sequence); !bytes.Equal(got, data) {
		t.Fatal("standby object differs")
	}
	manifest, err := b.Read(ctx, ReadRequest{Namespace: ns, Object: id, Manifest: true, MinSequence: last.Sequence})
	checkNative(t, err)
	if len(manifest.Object.Chunks) != 4 {
		t.Fatalf("manifest %+v", manifest.Object)
	}

	// Vectors and graphs replicate like objects; each store has its own ledger.
	vec := sendWrite(t, ctx, b, WriteRequest{RequestID: "vectors", Namespace: ns, Mutations: []Mutation{
		{Operation: VectorCollectionCreate, Collection: "docs", Dimensions: 2, Metric: "l2"},
		{Operation: VectorPut, Collection: "docs", Key: "v1", Vector: []float32{1, 0}},
	}})
	graph := sendWrite(t, ctx, b, WriteRequest{RequestID: "graph", Namespace: ns, Mutations: []Mutation{
		{Operation: GraphCreate, Graph: "g"},
		{Operation: GraphNodePut, Graph: "g", Key: "a", Kind: "k"},
		{Operation: GraphNodePut, Graph: "g", Key: "b", Kind: "k"},
		{Operation: GraphEdgePut, Graph: "g", Key: "a", EdgeType: "e", To: "b"},
	}})
	if vec.Sequence != 1 || graph.Sequence != 1 {
		t.Fatalf("store sequences %d %d", vec.Sequence, graph.Sequence)
	}
	readStores := func(r *Runtime, min uint64) {
		t.Helper()
		got, err := r.Read(ctx, ReadRequest{Namespace: ns, Collection: "docs", Vector: []float32{1, 0}, Limit: 1, MinSequence: min})
		checkNative(t, err)
		if len(got.Matches) != 1 || got.Matches[0].ID != "v1" {
			t.Fatalf("vector search %+v", got)
		}
		got, err = r.Read(ctx, ReadRequest{Namespace: ns, Graph: "g", Key: "a", Direction: "out", Limit: 5, MinSequence: min})
		checkNative(t, err)
		if len(got.Nodes) != 1 || got.Nodes[0].ID != "b" {
			t.Fatalf("graph neighbours %+v", got)
		}
	}
	readStores(b, 1)
	s, err := a.Status(ns)
	checkNative(t, err)
	seqs := map[string]uint64{}
	for _, p := range s.Stores {
		seqs[p.Role] = p.Sequence
	}
	if len(s.Stores) != 3 || seqs["object"] != last.Sequence || seqs["vector"] != 1 || seqs["graph"] != 1 || s.LocalSequence != 0 {
		t.Fatalf("owner status %+v", s)
	}

	covered := func(token string) {
		cut, err := decodeToken(token)
		checkNative(t, err)
		awaitReplication(t, a, func(s NodeStatus) bool { return len(s.Standbys) == 1 && s.Standbys[0].Applied >= cut.K })
	}
	covered(graph.CommitToken)
	p, err := a.Placement(ctx, ns)
	checkNative(t, err)
	p, err = a.NominateStandby(ctx, ns, "replica", p.Revision)
	checkNative(t, err)
	_, finalReqs, err := ObjectRequests(ns, "", "final", []byte("final"), DefaultLimits())
	checkNative(t, err)
	final := sendWrite(t, ctx, a, finalReqs[0])
	main := putKey(t, ctx, a, "k", "v")
	checkNative(t, a.Drain(ctx))
	covered(final.CommitToken)
	covered(main.CommitToken)
	for {
		if _, err = a.Switchover(ctx, ns, "replica", p.Revision); !errors.Is(err, ErrStandbyBehind) || ctx.Err() != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	checkNative(t, err)

	// The successor holds the objects and continues the store's ledger.
	again := sendWrite(t, ctx, b, finalReqs[0])
	if again.Sequence != final.Sequence {
		t.Fatalf("retry after switchover %d, want %d", again.Sequence, final.Sequence)
	}
	if got := readObjectBytes(t, ctx, b.Read, "", id, 0); !bytes.Equal(got, data) {
		t.Fatal("successor object differs")
	}
	_, afterReqs, err := ObjectRequests(ns, "", "after", []byte("after"), DefaultLimits())
	checkNative(t, err)
	if after := sendWrite(t, ctx, b, afterReqs[0]); after.Sequence != final.Sequence+1 {
		t.Fatalf("successor store sequence %d", after.Sequence)
	}
	readStores(b, 0)
	more := sendWrite(t, ctx, b, WriteRequest{RequestID: "more", Namespace: ns, Mutations: []Mutation{
		{Operation: VectorPut, Collection: "docs", Key: "v2", Vector: []float32{0, 1}},
	}})
	if more.Sequence != 2 {
		t.Fatalf("successor vector sequence %d", more.Sequence)
	}
}
