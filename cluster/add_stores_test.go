package cluster

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
	"jlite/internal/transfer"
)

func TestAddStores(t *testing.T) {
	cfg := testkit.SchemaConfig()
	ns := cfg.Namespaces[0].Namespace
	dir := t.TempDir()
	ctx := t.Context()
	r, err := OpenRuntime(dir, cfg, DefaultNodeOptions())
	testkit.Check(t, err)
	closed := false
	defer func() {
		if !closed {
			r.Close()
		}
	}()

	// A file an abandoned bind left behind is replaced.
	main, err := namespacePath(dir, ns, false)
	testkit.Check(t, err)
	archive := jlite.StoreSpec{Role: "object", Name: "archive"}
	testkit.Check(t, os.WriteFile(engine.StorePath(main, archive, 1), []byte("partial"), 0600))

	add := []jlite.StoreSpec{{Role: "graph"}, {Role: "object", Name: "media"}, archive}
	res, err := r.AddStores(ctx, ns, add)
	testkit.Check(t, err)
	want := append(slices.Clone(cfg.Namespaces[0].Stores), jlite.StoreOf("graph", ""), archive)
	s, err := r.Schema(ns)
	testkit.Check(t, err)
	if res.Version != 1 || s.Version != 1 || !slices.Equal(s.Stores, want) {
		t.Fatalf("added = %+v, schema %+v", res, s)
	}
	// A retry changes nothing.
	if res, err = r.AddStores(ctx, ns, add); err != nil || res.Version != 1 {
		t.Fatalf("retry = %+v %v", res, err)
	}
	if _, err = r.AddStores(ctx, ns, []jlite.StoreSpec{{Role: "table"}}); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("bad role: %v", err)
	}

	// The new stores take writes and keep their own ledgers.
	object := jlite.ObjectID([]byte("old"))
	put, err := r.Write(ctx, jlite.WriteRequest{RequestID: "old", Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.ObjectPut, Store: "archive", Key: object, Value: []byte("old")}}})
	testkit.Check(t, err)
	graph, err := r.Write(ctx, jlite.WriteRequest{RequestID: "g", Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.GraphCreate, Graph: "g"}, {Operation: jlite.GraphNodePut, Graph: "g", Key: "a", Kind: "k"}}})
	testkit.Check(t, err)
	if put.Sequence != 1 || graph.Sequence != 1 {
		t.Fatalf("store sequences %d %d", put.Sequence, graph.Sequence)
	}
	if _, err = r.Get(jlite.ReadRequest{Namespace: ns, Store: "other", Object: object, Length: 8}); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("unknown store read: %v", err)
	}
	// A table change keeps the stores.
	tables := cfg.Namespaces[0].Tables
	tables[0].Columns = append(slices.Clone(tables[0].Columns), jlite.ColumnSpec{Name: "email", Type: "text"})
	_, err = r.ChangeSchema(ctx, ns, tables)
	testkit.Check(t, err)
	backup := filepath.Join(t.TempDir(), "alpha.zova")
	_, err = r.Backup(ctx, ns, backup)
	testkit.Check(t, err)
	testkit.Check(t, r.Close())
	closed = true

	read := func(r *Runtime, ns string) {
		t.Helper()
		got, err := r.Get(jlite.ReadRequest{Namespace: ns, Store: "archive", Object: object, Length: 8})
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
	testkit.Check(t, err)
	read(r, ns)
	testkit.Check(t, r.Close())
	// Stores it was not created with do not.
	other := testkit.SchemaConfig()
	other.Namespaces[0].Stores = []jlite.StoreSpec{archive}
	if r, err = OpenRuntime(dir, other, DefaultNodeOptions()); err == nil {
		s, _ := r.Status(ns)
		r.Close()
		if s.Blocked == "" {
			t.Fatal("opened with other stores")
		}
	}

	// A backup restores with its added stores.
	restored := testkit.SchemaConfig()
	restored.Namespaces[0].Namespace = "project:restored"
	restored.Namespaces[0].Restore = backup
	r, err = OpenRuntime(t.TempDir(), restored, DefaultNodeOptions())
	testkit.Check(t, err)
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
	ns := testkit.Write().Namespace
	before := putKey(t, ctx, a, "k", "v")

	media := jlite.StoreSpec{Role: "object", Name: "media"}
	res, err := a.AddStores(ctx, ns, []jlite.StoreSpec{media, {Role: "vector"}})
	testkit.Check(t, err)
	if res.Version != 1 || res.CommitToken == "" || !res.Confirmed {
		t.Fatalf("added = %+v", res)
	}
	if _, err = b.AddStores(ctx, ns, []jlite.StoreSpec{{Role: "graph"}}); !errors.Is(err, jlite.ErrNotOwner) {
		t.Fatalf("standby add: %v", err)
	}

	// Writes through the standby reach the new stores, and the standby
	// serves them without a new bootstrap.
	data := testkit.Pattern(100<<10 + 3)
	id, reqs, err := jlite.ObjectRequests(ns, "media", "upload", data, jlite.DefaultLimits())
	testkit.Check(t, err)
	var last jlite.WriteResult
	for _, r := range reqs {
		last = sendWrite(t, ctx, b, r)
	}
	if got := testkit.ReadObjectBytes(t, ctx, b.Read, "media", id, last.Sequence); !bytes.Equal(got, data) {
		t.Fatal("standby object differs")
	}
	vec := sendWrite(t, ctx, b, jlite.WriteRequest{RequestID: "vectors", Namespace: ns, Mutations: []jlite.Mutation{
		{Operation: jlite.VectorCollectionCreate, Collection: "docs", Dimensions: 2, Metric: "l2"},
		{Operation: jlite.VectorPut, Collection: "docs", Key: "v1", Vector: []float32{1, 0}},
	}})
	got, err := b.Read(ctx, jlite.ReadRequest{Namespace: ns, Collection: "docs", Vector: []float32{1, 0}, Limit: 1, MinSequence: vec.Sequence})
	if err != nil || len(got.Matches) != 1 || got.Matches[0].ID != "v1" {
		t.Fatalf("standby vector search %+v %v", got, err)
	}
	if v, err := b.Get(jlite.ReadRequest{Namespace: ns, Key: "k", MinSequence: before.Sequence}); err != nil || string(v.Value) != "v" {
		t.Fatalf("standby main %+v %v", v, err)
	}
	if s, err := b.Schema(ns); err != nil || s.Version != 1 || len(s.Stores) != 2 {
		t.Fatalf("standby schema %+v %v", s, err)
	}

	// The initial history and its acknowledgements keep as many copies as
	// the control stream.
	nc, js, err := transfer.ConnectBroker(o.Broker, "_JLITE_REPLY.test")
	testkit.Check(t, err)
	defer nc.Close()
	streams := js.ListStreams(ctx)
	for info := range streams.Info() {
		if info.Config.Replicas != 3 {
			t.Errorf("stream %s has %d replicas", info.Config.Name, info.Config.Replicas)
		}
	}
	testkit.Check(t, streams.Err())

	// The successor holds the stores and continues their ledgers.
	p, err := a.Placement(ctx, ns)
	testkit.Check(t, err)
	p, err = a.NominateStandby(ctx, ns, "replica", p.Revision)
	testkit.Check(t, err)
	main := putKey(t, ctx, a, "k2", "v2")
	previous, err := a.Status(ns)
	testkit.Check(t, err)
	testkit.Check(t, a.Drain(ctx))
	cut, err := engine.DecodeToken(main.CommitToken)
	testkit.Check(t, err)
	awaitReplication(t, a, func(s jlite.NodeStatus) bool { return len(s.Standbys) == 1 && s.Standbys[0].Applied >= cut.K })
	for {
		if _, err = a.Switchover(ctx, ns, "replica", p.Revision); !errors.Is(err, jlite.ErrStandbyBehind) || ctx.Err() != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	testkit.Check(t, err)
	_, after, err := jlite.ObjectRequests(ns, "media", "after", []byte("after"), jlite.DefaultLimits())
	testkit.Check(t, err)
	if w := sendWrite(t, ctx, b, after[0]); w.Sequence != last.Sequence+1 {
		t.Fatalf("successor store sequence %d, want %d", w.Sequence, last.Sequence+1)
	}
	if got := testkit.ReadObjectBytes(t, ctx, b.Read, "media", id, 0); !bytes.Equal(got, data) {
		t.Fatal("successor object differs")
	}
	// The successor deleted the streams of the history it took over from.
	retired := transfer.ID{Namespace: ns, History: previous.HistoryID}
	for _, name := range []string{retired.StreamName(), retired.AckStream(), transfer.ID{Namespace: ns, Bootstrap: true}.StreamName()} {
		if _, err = js.Stream(ctx, name); !errors.Is(err, jetstream.ErrStreamNotFound) {
			t.Errorf("retired stream %s: %v", name, err)
		}
	}
	// The successor adds stores of its own.
	if res, err = b.AddStores(ctx, ns, []jlite.StoreSpec{{Role: "graph"}}); err != nil || res.Version != 2 {
		t.Fatalf("successor add = %+v %v", res, err)
	}
	g := sendWrite(t, ctx, b, jlite.WriteRequest{RequestID: "graph", Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.GraphCreate, Graph: "g"}}})
	if g.Sequence != 1 {
		t.Fatalf("graph sequence %d", g.Sequence)
	}
}
