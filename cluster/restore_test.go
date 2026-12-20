package cluster

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
)

// backupSource writes rows, an object and a schema change to a static
// namespace with testkit.SchemaConfig's stores, and backs it up.
func backupSource(t *testing.T) (backup string, object string, last jlite.WriteResult) {
	t.Helper()
	cfg := testkit.SchemaConfig()
	r, err := OpenRuntime(t.TempDir(), cfg, DefaultNodeOptions())
	testkit.Check(t, err)
	defer r.Close()
	ctx := t.Context()
	ns := cfg.Namespaces[0].Namespace
	_, err = r.Write(ctx, testkit.RowWrite("ada", jlite.Mutation{Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": "1", "name": `"Ada"`})}))
	testkit.Check(t, err)
	object = jlite.ObjectID([]byte("photo"))
	_, err = r.Write(ctx, jlite.WriteRequest{RequestID: "photo", Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.ObjectPut, Store: "media", Key: object, Value: []byte("photo")}}})
	testkit.Check(t, err)
	tables := cfg.Namespaces[0].Tables
	tables[0].Columns = append(tables[0].Columns, jlite.ColumnSpec{Name: "email", Type: "text"})
	_, err = r.ChangeSchema(ctx, ns, tables)
	testkit.Check(t, err)
	last, err = r.Write(ctx, testkit.RowWrite("bo", jlite.Mutation{Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": "2", "name": `"Bo"`, "email": `"bo@x"`})}))
	testkit.Check(t, err)
	backup = filepath.Join(t.TempDir(), "alpha.zova")
	_, err = r.Backup(ctx, ns, backup)
	testkit.Check(t, err)
	return backup, object, last
}

func TestRestoreCreatesNamespace(t *testing.T) {
	backup, object, last := backupSource(t)
	cfg := testkit.SchemaConfig()
	cfg.Namespaces[0].Namespace = "project:restored"
	cfg.Namespaces[0].Restore = backup
	dir := t.TempDir()
	// An interrupted restore left a marker and a partial set: it starts over.
	path, err := namespacePath(dir, "project:restored", false)
	testkit.Check(t, err)
	testkit.Check(t, os.MkdirAll(filepath.Dir(path), 0700))
	testkit.Check(t, os.WriteFile(path, []byte("partial"), 0600))
	testkit.Check(t, os.WriteFile(path+".restoring", nil, 0600))

	r, err := OpenRuntime(dir, cfg, DefaultNodeOptions())
	testkit.Check(t, err)
	ns := "project:restored"
	s, err := r.Status(ns)
	testkit.Check(t, err)
	if s.Blocked != "" || s.LocalSequence != last.Sequence || s.SchemaVersion != 1 {
		t.Fatalf("restored status %+v", s)
	}
	got, err := r.Get(jlite.ReadRequest{Namespace: ns, Table: "users", PrimaryKey: testkit.Row(map[string]string{"id": "2"})})
	if err != nil || !got.Found || string(got.Row["email"]) != `"bo@x"` {
		t.Fatalf("restored row: %+v %v", got, err)
	}
	got, err = r.Get(jlite.ReadRequest{Namespace: ns, Store: "media", Object: object, Length: 16})
	if err != nil || string(got.Value) != "photo" {
		t.Fatalf("restored object: %+v %v", got, err)
	}
	res, err := r.Write(t.Context(), jlite.WriteRequest{RequestID: "cy", Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": "3", "name": `"Cy"`})}}})
	if err != nil || res.Sequence != last.Sequence+1 {
		t.Fatalf("write after restore: %+v %v", res, err)
	}
	if _, err = os.Stat(path + ".restoring"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("marker left: %v", err)
	}
	testkit.Check(t, r.Close())

	// Once created, the namespace ignores its restore source.
	testkit.Check(t, os.Remove(backup))
	r, err = OpenRuntime(dir, cfg, DefaultNodeOptions())
	testkit.Check(t, err)
	defer r.Close()
	if got, err = r.Get(jlite.ReadRequest{Namespace: ns, Table: "users", PrimaryKey: testkit.Row(map[string]string{"id": "3"})}); err != nil || !got.Found {
		t.Fatalf("reopened: %+v %v", got, err)
	}
}

// A backup of stores all named default copies each store into its own file
// with its request ledger, so it restores like any other.
func TestRestoreDefaultStores(t *testing.T) {
	cfg := testkit.SchemaConfig()
	cfg.Namespaces[0].Stores = []jlite.StoreSpec{{Role: "vector", Name: "default"}, {Role: "object", Name: "default"}}
	ns := cfg.Namespaces[0].Namespace
	r, err := OpenRuntime(t.TempDir(), cfg, DefaultNodeOptions())
	testkit.Check(t, err)
	ctx := t.Context()
	object := jlite.ObjectID([]byte("photo"))
	put := jlite.WriteRequest{RequestID: "photo", Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.ObjectPut, Key: object, Value: []byte("photo")}}}
	first, err := r.Write(ctx, put)
	testkit.Check(t, err)
	backup := filepath.Join(t.TempDir(), "alpha.zova")
	saved, err := r.Backup(ctx, ns, backup)
	testkit.Check(t, err)
	testkit.Check(t, r.Close())
	stores := map[string]uint64{}
	for _, p := range saved.Stores {
		stores[p.Role+"/"+p.Name] = p.Sequence
	}
	if len(stores) != 2 || stores["object/default"] != first.Sequence {
		t.Fatalf("backup %+v", saved)
	}

	cfg.Namespaces[0].Namespace = "project:restored"
	cfg.Namespaces[0].Restore = backup
	r, err = OpenRuntime(t.TempDir(), cfg, DefaultNodeOptions())
	testkit.Check(t, err)
	defer r.Close()
	put.Namespace = "project:restored"
	got, err := r.Get(jlite.ReadRequest{Namespace: put.Namespace, Store: "default", Object: object, Length: 16})
	if err != nil || string(got.Value) != "photo" {
		t.Fatalf("restored object: %+v %v", got, err)
	}
	// The store's request ledger came along: the request is known, and under
	// the namespace's new name it is a different request, so it conflicts
	// instead of writing again.
	if again, err := r.Write(ctx, put); !errors.Is(err, jlite.ErrRequestConflict) {
		t.Fatalf("retry after restore: %+v %v", again, err)
	}
}

func TestRestoreRejectsMismatchedBackups(t *testing.T) {
	backup, _, _ := backupSource(t)
	for name, edit := range map[string]func(*jlite.Assignment){
		// Stores added later come with the backup, so only the first ones
		// must match.
		"other stores": func(a *jlite.Assignment) { a.Stores = a.Stores[1:] },
		"missing":      func(a *jlite.Assignment) { a.Restore = filepath.Join(filepath.Dir(a.Restore), "missing.zova") },
		"relative":     func(a *jlite.Assignment) { a.Restore = "alpha.zova" },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testkit.SchemaConfig()
			cfg.Namespaces[0].Restore = backup
			edit(&cfg.Namespaces[0])
			r, err := OpenRuntime(t.TempDir(), cfg, DefaultNodeOptions())
			if name == "relative" {
				if !errors.Is(err, jlite.ErrInvalidConfig) {
					t.Fatalf("relative source: %v", err)
				}
				return
			}
			testkit.Check(t, err)
			defer r.Close()
			s := r.Statuses()[0]
			if s.Blocked == "" || name == "other stores" && !strings.Contains(s.Blocked, jlite.ErrIdentityMismatch.Error()) {
				t.Fatalf("blocked %q", s.Blocked)
			}
		})
	}
}

func TestRestoreIntoCluster(t *testing.T) {
	backup, object, last := backupSource(t)
	o, _ := threeBrokers(t)
	config := func(node string) jlite.Config {
		c := managedConfig(node)
		c.Namespaces[0].Stores = testkit.SchemaConfig().Namespaces[0].Stores
		c.Namespaces[0].Tables = testkit.SchemaConfig().Namespaces[0].Tables
		return c.Normalized()
	}
	replicatedControl(t, o, config("owner"))
	owner := config("owner")
	owner.Namespaces[0].Restore = backup
	a := managedOpen(t, t.TempDir(), owner, o)
	b := managedOpen(t, t.TempDir(), config("replica"), o)
	ns := testkit.Write().Namespace
	if s, err := a.Status(ns); err != nil || s.LocalSequence != last.Sequence || s.SchemaVersion != 1 {
		t.Fatalf("restored owner %+v %v", s, err)
	}
	mark := putKey(t, t.Context(), a, "k", "v")
	cut, err := engine.DecodeToken(mark.CommitToken)
	testkit.Check(t, err)
	awaitReplication(t, a, func(s jlite.NodeStatus) bool { return len(s.Standbys) == 1 && s.Standbys[0].Applied >= cut.K })
	deadline := time.Now().Add(10 * time.Second)
	for {
		got, err := b.Get(jlite.ReadRequest{Namespace: ns, Table: "users", PrimaryKey: testkit.Row(map[string]string{"id": "1"})})
		obj, objErr := b.Get(jlite.ReadRequest{Namespace: ns, Store: "media", Object: object, Length: 16})
		if err == nil && got.Found && string(got.Row["name"]) == `"Ada"` && objErr == nil && string(obj.Value) == "photo" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("standby reads: %+v %v; %+v %v", got, err, obj, objErr)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if s, err := b.Schema(ns); err != nil || s.Version != 1 {
		t.Fatalf("standby schema %+v %v", s, err)
	}
}
