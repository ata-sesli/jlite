package cluster

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
)

func TestRemoveStores(t *testing.T) {
	cfg := testkit.SchemaConfig()
	ns := cfg.Namespaces[0].Namespace
	dir := t.TempDir()
	ctx := t.Context()
	r, err := OpenRuntime(dir, cfg, DefaultNodeOptions())
	testkit.Check(t, err)
	defer func() { r.Close() }()

	media := jlite.StoreSpec{Role: "object", Name: "media"}
	object := jlite.ObjectID([]byte("old"))
	put := func(id string) jlite.WriteResult {
		t.Helper()
		w, err := r.Write(ctx, jlite.WriteRequest{RequestID: id, Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.ObjectPut, Store: "media", Key: object, Value: []byte(id)}}})
		testkit.Check(t, err)
		return w
	}
	put("old")

	// A configured store goes, with its open writer; a retry and a store
	// the namespace lacks change nothing.
	res, err := r.RemoveStores(ctx, ns, []jlite.StoreSpec{media})
	testkit.Check(t, err)
	want := []jlite.StoreSpec{jlite.StoreOf("vector", "")}
	s, err := r.Schema(ns)
	testkit.Check(t, err)
	if res.Version != 1 || s.Version != 1 || !slices.Equal(s.Stores, want) {
		t.Fatalf("removed = %+v, schema %+v", res, s)
	}
	for _, again := range [][]jlite.StoreSpec{{media}, {{Role: "graph"}}} {
		if res, err = r.RemoveStores(ctx, ns, again); err != nil || res.Version != 1 {
			t.Fatalf("retry = %+v %v", res, err)
		}
	}
	if _, err = r.Write(ctx, jlite.WriteRequest{RequestID: "late", Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.ObjectPut, Store: "media", Key: object, Value: []byte("late")}}}); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("write to a removed store: %v", err)
	}
	if _, err = r.Get(jlite.ReadRequest{Namespace: ns, Store: "media", Object: object, Length: 8}); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("read of a removed store: %v", err)
	}
	// Zova leaves the file while handles may hold it; the next open
	// deletes it.
	main, err := namespacePath(dir, ns, false)
	testkit.Check(t, err)
	file := engine.StorePath(main, media, 0)
	if _, err = os.Stat(file); err != nil {
		t.Fatalf("store file before reopen: %v", err)
	}
	testkit.Check(t, r.Close())

	// The configuration keeps declaring the stores the namespace was
	// created with; others do not open it.
	other := testkit.SchemaConfig()
	other.Namespaces[0].Stores = want
	if r, err = OpenRuntime(dir, other, DefaultNodeOptions()); err == nil {
		s, _ := r.Status(ns)
		r.Close()
		if s.Blocked == "" {
			t.Fatal("opened with other stores")
		}
	}
	r, err = OpenRuntime(dir, cfg, DefaultNodeOptions())
	testkit.Check(t, err)
	if s, err = r.Schema(ns); err != nil || s.Version != 1 || !slices.Equal(s.Stores, want) {
		t.Fatalf("reopened schema %+v %v", s, err)
	}
	if leftover, _ := filepath.Glob(file + "*"); len(leftover) != 0 {
		t.Fatalf("reopen kept the removed store's files: %v", leftover)
	}
	if _, err = os.Stat(engine.StorePath(main, want[0], 0)); err != nil {
		t.Fatalf("kept store file: %v", err)
	}

	// Added back, the store starts empty with a new ledger.
	if res, err = r.AddStores(ctx, ns, []jlite.StoreSpec{media}); err != nil || res.Version != 2 {
		t.Fatalf("added back = %+v %v", res, err)
	}
	got, err := r.Get(jlite.ReadRequest{Namespace: ns, Store: "media", Object: object, Length: 8})
	if err != nil || got.Object != nil {
		t.Fatalf("removed object returned: %+v %v", got, err)
	}
	if w := put("old"); w.Sequence != 1 {
		t.Fatalf("re-added store sequence %d", w.Sequence)
	}
}

func TestRemoveStoresReplicated(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, managedConfig("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	a := managedOpen(t, t.TempDir(), managedConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), managedConfig("replica"), o)
	ns := testkit.Write().Namespace

	media := jlite.StoreSpec{Role: "object", Name: "media"}
	_, err := a.AddStores(ctx, ns, []jlite.StoreSpec{media, {Role: "vector"}})
	testkit.Check(t, err)
	id, reqs, err := jlite.ObjectRequests(ns, "media", "upload", []byte("data"), jlite.DefaultLimits())
	testkit.Check(t, err)
	last := sendWrite(t, ctx, a, reqs[0])
	testkit.Check(t, b.WaitApplied(ctx, ns, last.CommitToken))
	// The standby's applier keeps a file per store among its members.
	copies := func() []string {
		var out []string
		testkit.Check(t, filepath.WalkDir(b.dir, func(path string, d fs.DirEntry, err error) error {
			if err == nil && filepath.Base(filepath.Dir(path)) == "members" && strings.HasSuffix(path, ".zova") {
				out = append(out, path)
			}
			return err
		}))
		return out
	}
	if held := copies(); len(held) != 2 {
		t.Fatalf("standby store copies: %v", held)
	}

	if _, err = b.RemoveStores(ctx, ns, []jlite.StoreSpec{media}); !errors.Is(err, jlite.ErrNotOwner) {
		t.Fatalf("standby remove: %v", err)
	}
	res, err := a.RemoveStores(ctx, ns, []jlite.StoreSpec{media})
	testkit.Check(t, err)
	if res.Version != 2 || res.CommitToken == "" || !res.Confirmed {
		t.Fatalf("removed = %+v", res)
	}
	// The standby applies the removal and deletes its copy.
	testkit.Check(t, b.WaitApplied(ctx, ns, res.CommitToken))
	if s, err := b.Schema(ns); err != nil || s.Version != 2 || !slices.Equal(s.Stores, []jlite.StoreSpec{jlite.StoreOf("vector", "")}) {
		t.Fatalf("standby schema %+v %v", s, err)
	}
	if kept := copies(); len(kept) != 1 {
		t.Fatalf("standby kept the store: %v", kept)
	}
	// A read waiting for the store's writes fails at once.
	short, stop := context.WithTimeout(ctx, 5*time.Second)
	_, err = b.Read(short, jlite.ReadRequest{Namespace: ns, Store: "media", Object: id, Length: 4, MinSequence: last.Sequence})
	stop()
	if !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("standby read of a removed store: %v", err)
	}
	vec := sendWrite(t, ctx, a, jlite.WriteRequest{RequestID: "vectors", Namespace: ns, Mutations: []jlite.Mutation{
		{Operation: jlite.VectorCollectionCreate, Collection: "docs", Dimensions: 2, Metric: "l2"},
	}})
	testkit.Check(t, b.WaitApplied(ctx, ns, vec.CommitToken))

	// Added back once the removal's cut is out, the store starts empty and
	// reaches the standby again.
	for {
		if res, err = a.AddStores(ctx, ns, []jlite.StoreSpec{media}); engine.ZovaStatus(err) != zova.StatusBusy || ctx.Err() != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil || res.Version != 3 {
		t.Fatalf("added back = %+v %v", res, err)
	}
	again := sendWrite(t, ctx, a, reqs[0])
	if again.Sequence != 1 {
		t.Fatalf("re-added store sequence %d", again.Sequence)
	}
	testkit.Check(t, b.WaitApplied(ctx, ns, again.CommitToken))
	if held := copies(); len(held) != 2 {
		t.Fatalf("standby copies after re-add: %v", held)
	}

	// Read handles opened before go on after a removal and a re-add with
	// no read in between, on the owner and the standby.
	readAll := func(when string) {
		t.Helper()
		var g sync.WaitGroup
		for range 8 {
			for _, r := range []*Runtime{a, b} {
				g.Go(func() {
					if _, err := r.Get(jlite.ReadRequest{Namespace: ns, Key: "none"}); err != nil {
						t.Errorf("read %s: %v", when, err)
					}
				})
			}
		}
		g.Wait()
	}
	readAll("before")
	_, err = a.RemoveStores(ctx, ns, []jlite.StoreSpec{media})
	testkit.Check(t, err)
	for {
		if res, err = a.AddStores(ctx, ns, []jlite.StoreSpec{media}); engine.ZovaStatus(err) != zova.StatusBusy || ctx.Err() != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	testkit.Check(t, err)
	again = sendWrite(t, ctx, a, reqs[0])
	testkit.Check(t, b.WaitApplied(ctx, ns, again.CommitToken))
	readAll("after")
}

// Removals of a replicated namespace go on after one made while main was
// read: Zova's producer then keeps a claim on the removed store's file, which
// refuses the next removal.
func TestRemoveStoresReplicatedWhileRead(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, managedConfig("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	a := managedOpen(t, t.TempDir(), managedConfig("owner"), o)
	ns := testkit.Write().Namespace
	stores := []jlite.StoreSpec{{Role: "object", Name: "media"}, {Role: "vector"}, {Role: "graph"}}
	_, err := a.AddStores(ctx, ns, stores)
	testkit.Check(t, err)

	n, err := a.node(ns)
	testkit.Check(t, err)
	// A read refuses the removal of a store with changes in its log.
	testkit.Check(t, n.writer.Locked(func(db *zova.DB) error {
		_, err := db.Checkpoint(zova.CheckpointTruncate)
		return err
	}))
	reader, err := zova.Open(n.link.path)
	testkit.Check(t, err)
	testkit.Check(t, reader.Begin())
	testkit.QueryInt(t, reader, "SELECT sequence FROM jlite_state")
	_, err = a.RemoveStores(ctx, ns, stores[:1])
	testkit.Check(t, err)
	testkit.Check(t, reader.Rollback())
	testkit.Check(t, reader.Close())
	_, err = a.RemoveStores(ctx, ns, stores[1:])
	testkit.Check(t, err)
	sendWrite(t, ctx, a, testkit.Write())
}
