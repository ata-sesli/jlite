package jlite

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestAddStores(t *testing.T) {
	cfg := schemaConfig()
	ns := cfg.Namespaces[0].Namespace
	dir := t.TempDir()
	ctx := t.Context()
	r, err := OpenRuntime(dir, cfg, DefaultNodeOptions())
	checkNative(t, err)
	closed := false
	defer func() {
		if !closed {
			r.Close()
		}
	}()

	// A file an abandoned bind left behind is replaced.
	main, err := namespacePath(dir, ns, false)
	checkNative(t, err)
	archive := StoreSpec{Role: "object", Name: "archive"}
	checkNative(t, os.WriteFile(storePath(main, archive), []byte("partial"), 0600))

	add := []StoreSpec{{Role: "graph"}, {Role: "object", Name: "media"}, archive}
	res, err := r.AddStores(ctx, ns, add)
	checkNative(t, err)
	want := append(slices.Clone(cfg.Namespaces[0].Stores), storeOf("graph", ""), archive)
	s, err := r.Schema(ns)
	checkNative(t, err)
	if res.Version != 1 || s.Version != 1 || !slices.Equal(s.Stores, want) {
		t.Fatalf("added = %+v, schema %+v", res, s)
	}
	// A retry changes nothing.
	if res, err = r.AddStores(ctx, ns, add); err != nil || res.Version != 1 {
		t.Fatalf("retry = %+v %v", res, err)
	}
	if _, err = r.AddStores(ctx, ns, []StoreSpec{{Role: "table"}}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("bad role: %v", err)
	}

	// The new stores take writes and keep their own ledgers.
	object := ObjectID([]byte("old"))
	put, err := r.Write(ctx, WriteRequest{RequestID: "old", Namespace: ns, Mutations: []Mutation{{Operation: ObjectPut, Store: "archive", Key: object, Value: []byte("old")}}})
	checkNative(t, err)
	graph, err := r.Write(ctx, WriteRequest{RequestID: "g", Namespace: ns, Mutations: []Mutation{{Operation: GraphCreate, Graph: "g"}, {Operation: GraphNodePut, Graph: "g", Key: "a", Kind: "k"}}})
	checkNative(t, err)
	if put.Sequence != 1 || graph.Sequence != 1 {
		t.Fatalf("store sequences %d %d", put.Sequence, graph.Sequence)
	}
	if _, err = r.Get(ReadRequest{Namespace: ns, Store: "other", Object: object, Length: 8}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("unknown store read: %v", err)
	}
	// A table change keeps the stores.
	tables := cfg.Namespaces[0].Tables
	tables[0].Columns = append(slices.Clone(tables[0].Columns), ColumnSpec{Name: "email", Type: "text"})
	_, err = r.ChangeSchema(ctx, ns, tables)
	checkNative(t, err)
	backup := filepath.Join(t.TempDir(), "alpha.zova")
	_, err = r.Backup(ctx, ns, backup)
	checkNative(t, err)
	checkNative(t, r.Close())
	closed = true

	read := func(r *Runtime, ns string) {
		t.Helper()
		got, err := r.Get(ReadRequest{Namespace: ns, Store: "archive", Object: object, Length: 8})
		if err != nil || string(got.Value) != "old" {
			t.Fatalf("archive object: %+v %v", got, err)
		}
		s, err := r.Schema(ns)
		if err != nil || s.Version != 2 || !slices.Equal(s.Stores, want) {
			t.Fatalf("schema %+v %v", s, err)
		}
	}
	// The stores the namespace was created with still open it.
	r, err = OpenRuntime(dir, cfg, DefaultNodeOptions())
	checkNative(t, err)
	read(r, ns)
	checkNative(t, r.Close())
	// Stores it was not created with do not.
	other := schemaConfig()
	other.Namespaces[0].Stores = []StoreSpec{archive}
	if r, err = OpenRuntime(dir, other, DefaultNodeOptions()); err == nil {
		s, _ := r.Status(ns)
		r.Close()
		if s.Blocked == "" {
			t.Fatal("opened with other stores")
		}
	}

	// A backup restores with its added stores.
	restored := schemaConfig()
	restored.Namespaces[0].Namespace = "project:restored"
	restored.Namespaces[0].Restore = backup
	r, err = OpenRuntime(t.TempDir(), restored, DefaultNodeOptions())
	checkNative(t, err)
	defer r.Close()
	read(r, "project:restored")
}

func TestAddStoresReplicated(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, managedConfig("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	a := managedOpen(t, t.TempDir(), managedConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), managedConfig("replica"), o)
	ns := testWrite().Namespace
	before := putKey(t, ctx, a, "k", "v")

	media := StoreSpec{Role: "object", Name: "media"}
	res, err := a.AddStores(ctx, ns, []StoreSpec{media, {Role: "vector"}})
	checkNative(t, err)
	if res.Version != 1 || res.CommitToken == "" || !res.Confirmed {
		t.Fatalf("added = %+v", res)
	}
	if _, err = b.AddStores(ctx, ns, []StoreSpec{{Role: "graph"}}); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("standby add: %v", err)
	}

	// Writes through the standby reach the new stores, and the standby
	// serves them without a new bootstrap.
	data := pattern(100<<10 + 3)
	id, reqs, err := ObjectRequests(ns, "media", "upload", data, DefaultLimits())
	checkNative(t, err)
	var last WriteResult
	for _, r := range reqs {
		last = sendWrite(t, ctx, b, r)
	}
	if got := readObjectBytes(t, ctx, b.Read, "media", id, last.Sequence); !bytes.Equal(got, data) {
		t.Fatal("standby object differs")
	}
	vec := sendWrite(t, ctx, b, WriteRequest{RequestID: "vectors", Namespace: ns, Mutations: []Mutation{
		{Operation: VectorCollectionCreate, Collection: "docs", Dimensions: 2, Metric: "l2"},
		{Operation: VectorPut, Collection: "docs", Key: "v1", Vector: []float32{1, 0}},
	}})
	got, err := b.Read(ctx, ReadRequest{Namespace: ns, Collection: "docs", Vector: []float32{1, 0}, Limit: 1, MinSequence: vec.Sequence})
	if err != nil || len(got.Matches) != 1 || got.Matches[0].ID != "v1" {
		t.Fatalf("standby vector search %+v %v", got, err)
	}
	if v, err := b.Get(ReadRequest{Namespace: ns, Key: "k", MinSequence: before.Sequence}); err != nil || string(v.Value) != "v" {
		t.Fatalf("standby main %+v %v", v, err)
	}
	if s, err := b.Schema(ns); err != nil || s.Version != 1 || len(s.Stores) != 2 {
		t.Fatalf("standby schema %+v %v", s, err)
	}

	// The successor holds the stores and continues their ledgers.
	p, err := a.Placement(ctx, ns)
	checkNative(t, err)
	p, err = a.NominateStandby(ctx, ns, "replica", p.Revision)
	checkNative(t, err)
	main := putKey(t, ctx, a, "k2", "v2")
	checkNative(t, a.Drain(ctx))
	cut, err := decodeToken(main.CommitToken)
	checkNative(t, err)
	awaitReplication(t, a, func(s NodeStatus) bool { return len(s.Standbys) == 1 && s.Standbys[0].Applied >= cut.K })
	for {
		if _, err = a.Switchover(ctx, ns, "replica", p.Revision); !errors.Is(err, ErrStandbyBehind) || ctx.Err() != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	checkNative(t, err)
	_, after, err := ObjectRequests(ns, "media", "after", []byte("after"), DefaultLimits())
	checkNative(t, err)
	if w := sendWrite(t, ctx, b, after[0]); w.Sequence != last.Sequence+1 {
		t.Fatalf("successor store sequence %d, want %d", w.Sequence, last.Sequence+1)
	}
	if got := readObjectBytes(t, ctx, b.Read, "media", id, 0); !bytes.Equal(got, data) {
		t.Fatal("successor object differs")
	}
	// The successor adds stores of its own.
	if res, err = b.AddStores(ctx, ns, []StoreSpec{{Role: "graph"}}); err != nil || res.Version != 2 {
		t.Fatalf("successor add = %+v %v", res, err)
	}
	g := sendWrite(t, ctx, b, WriteRequest{RequestID: "graph", Namespace: ns, Mutations: []Mutation{{Operation: GraphCreate, Graph: "g"}}})
	if g.Sequence != 1 {
		t.Fatalf("graph sequence %d", g.Sequence)
	}
}
