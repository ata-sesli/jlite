package cluster

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
)

func userRows(id string, from, to int) jlite.WriteRequest {
	req := jlite.WriteRequest{RequestID: id, Namespace: "project:alpha"}
	for i := from; i < to; i++ {
		cells := map[string]string{"id": fmt.Sprint(i), "name": fmt.Sprintf(`"n%d"`, i%7)}
		if i%3 != 0 {
			cells["score"] = fmt.Sprint(i % 11)
		}
		req.Mutations = append(req.Mutations, jlite.Mutation{Operation: jlite.Insert, Table: "users", Row: testkit.Row(cells)})
	}
	return req
}

func indexStates(t *testing.T, r *Runtime) map[string]string {
	t.Helper()
	list, err := r.Indexes("project:alpha")
	testkit.Check(t, err)
	out := map[string]string{}
	for _, x := range list {
		out[x.Name] = x.State
	}
	return out
}

func TestIndexBuild(t *testing.T) {
	cfg := testkit.SchemaConfig()
	dir := t.TempDir()
	r, err := OpenRuntime(dir, cfg, DefaultNodeOptions())
	testkit.Check(t, err)
	t.Cleanup(func() { r.Close() })
	ctx := t.Context()
	ns := "project:alpha"
	var last jlite.WriteResult
	for i := 0; i < 6; i++ {
		last, err = r.Write(ctx, userRows(fmt.Sprint("rows", i), i*50, i*50+50))
		testkit.Check(t, err)
	}

	byName := jlite.IndexSpec{Name: "users_by_name", Table: "users", Columns: []string{"name", "score"}}
	for _, bad := range []jlite.IndexSpec{
		{Name: "x", Table: "missing", Columns: []string{"id"}},
		{Name: "x", Table: "users", Columns: []string{"missing"}},
		{Name: "x", Table: "users", Columns: []string{"name", "name"}},
		{Name: "x", Table: "users"},
		{Name: "jlite_x", Table: "users", Columns: []string{"name"}},
		{Name: "Bad", Table: "users", Columns: []string{"name"}},
	} {
		if err := r.BuildIndex(ctx, ns, bad); !errors.Is(err, jlite.ErrInvalidRequest) {
			t.Fatalf("spec %+v: %v", bad, err)
		}
	}

	// Writes continue while the index builds.
	writes := make(chan error, 1)
	go func() {
		var err error
		for i := 0; i < 20 && err == nil; i++ {
			_, err = r.Write(ctx, userRows(fmt.Sprint("during", i), 1000+i, 1001+i))
		}
		writes <- err
	}()
	testkit.Check(t, r.BuildIndex(ctx, ns, byName))
	testkit.Check(t, <-writes)
	list, err := r.Indexes(ns)
	testkit.Check(t, err)
	if len(list) != 1 || list[0].State != "complete" || list[0].SQL != `CREATE INDEX "users_by_name" ON "users" ("name", "score")` || list[0].Unique {
		t.Fatalf("indexes %+v", list)
	}
	// The same spec again succeeds; another definition of the name does not.
	testkit.Check(t, r.BuildIndex(ctx, ns, byName))
	other := byName
	other.Columns = []string{"score"}
	if err = r.BuildIndex(ctx, ns, other); !errors.Is(err, jlite.ErrIndexConflict) {
		t.Fatalf("other definition: %v", err)
	}
	page, err := r.Read(ctx, jlite.ReadRequest{Namespace: ns, Table: "users", Where: testkit.Row(map[string]string{"name": `"n3"`}), Limit: 1000})
	testkit.Check(t, err)
	if len(page.Rows) != 46 {
		t.Fatalf("query through the index found %d rows", len(page.Rows))
	}

	// A unique build over duplicate keys leaves nothing.
	if err = r.BuildIndex(ctx, ns, jlite.IndexSpec{Name: "users_name", Table: "users", Columns: []string{"name"}, Unique: true}); !errors.Is(err, jlite.ErrIndexDuplicate) {
		t.Fatalf("unique over duplicates: %v", err)
	}
	if states := indexStates(t, r); len(states) != 1 {
		t.Fatalf("after refused build %v", states)
	}
	unique := jlite.IndexSpec{Name: "users_ident", Table: "users", Columns: []string{"id", "name"}, Unique: true}
	testkit.Check(t, r.BuildIndex(ctx, ns, unique))

	// A stopped build resumes; a cancelled one is removed.
	stopped, stop := context.WithCancel(ctx)
	stop()
	byScore := jlite.IndexSpec{Name: "users_by_score", Table: "users", Columns: []string{"score"}}
	if err = r.BuildIndex(stopped, ns, byScore); !errors.Is(err, context.Canceled) {
		t.Fatalf("stopped build: %v", err)
	}
	if states := indexStates(t, r); states["users_by_score"] != "incomplete" {
		t.Fatalf("stopped build state %v", states)
	}
	testkit.Check(t, r.BuildIndex(ctx, ns, byScore))
	if err = r.BuildIndex(stopped, ns, jlite.IndexSpec{Name: "users_tmp", Table: "users", Columns: []string{"avatar"}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("stopped build: %v", err)
	}
	testkit.Check(t, r.CancelIndexBuild(ctx, ns, "users_tmp"))
	testkit.Check(t, r.CancelIndexBuild(ctx, ns, "users_tmp"))
	testkit.Check(t, r.CancelIndexBuild(ctx, ns, "users_by_score")) // complete: kept
	if states := indexStates(t, r); !maps(states, "users_by_name", "users_by_score", "users_ident") {
		t.Fatalf("indexes %v", states)
	}

	// Capacity and a backup at one snapshot.
	s, err := r.Status(ns)
	testkit.Check(t, err)
	if s.DiskBytes == 0 || s.FreeBytes == 0 {
		t.Fatalf("storage %d used, %d free", s.DiskBytes, s.FreeBytes)
	}
	media, err := r.Write(ctx, jlite.WriteRequest{RequestID: "obj", Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.ObjectPut, Store: "media", Key: jlite.ObjectID([]byte("x")), Value: []byte("x")}}})
	testkit.Check(t, err)
	dest := filepath.Join(t.TempDir(), "alpha.zova")
	saved, err := r.Backup(ctx, ns, dest)
	testkit.Check(t, err)
	stores := map[string]uint64{}
	for _, p := range saved.Stores {
		stores[p.Role+"/"+p.Name] = p.Sequence
	}
	if saved.Sequence != last.Sequence+20 || stores["object/media"] != media.Sequence || len(saved.Stores) != 2 {
		t.Fatalf("backup %+v", saved)
	}
	if _, err = r.Backup(ctx, ns, dest); err == nil {
		t.Fatal("backup overwrote its destination")
	}

	// A drain stops index work.
	testkit.Check(t, r.Drain(ctx))
	if err = r.BuildIndex(ctx, ns, jlite.IndexSpec{Name: "late", Table: "users", Columns: []string{"avatar"}}); !errors.Is(err, jlite.ErrDraining) {
		t.Fatalf("build after drain: %v", err)
	}
}

func maps(m map[string]string, keys ...string) bool {
	var got []string
	for k, v := range m {
		if v != "complete" {
			return false
		}
		got = append(got, k)
	}
	slices.Sort(got)
	return slices.Equal(got, keys)
}

func indexConfig(node string) jlite.Config {
	c := managedConfig(node)
	c.Namespaces[0].Stores = []jlite.StoreSpec{{Role: "object", Name: "default"}}
	c.Namespaces[0].Tables = testkit.SchemaConfig().Namespaces[0].Tables
	return c.Normalized()
}

func TestIndexSwitchover(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, indexConfig("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	a := managedOpen(t, t.TempDir(), indexConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), indexConfig("replica"), o)
	ns := testkit.Write().Namespace
	for i := 0; i < 4; i++ {
		sendWrite(t, ctx, a, userRows(fmt.Sprint("rows", i), i*50, i*50+50))
	}
	byName := jlite.IndexSpec{Name: "users_by_name", Table: "users", Columns: []string{"name"}}
	byScore := jlite.IndexSpec{Name: "users_by_score", Table: "users", Columns: []string{"score"}}
	testkit.Check(t, a.BuildIndex(ctx, ns, byName))
	stopped, stop := context.WithCancel(ctx)
	stop()
	if err := a.BuildIndex(stopped, ns, byScore); !errors.Is(err, context.Canceled) {
		t.Fatalf("stopped build: %v", err)
	}
	if err := b.BuildIndex(ctx, ns, byScore); !errors.Is(err, jlite.ErrNotOwner) {
		t.Fatalf("build on a standby: %v", err)
	}

	// The standby sees both through replication.
	covered := func(token string) {
		cut, err := engine.DecodeToken(token)
		testkit.Check(t, err)
		awaitReplication(t, a, func(s jlite.NodeStatus) bool { return len(s.Standbys) == 1 && s.Standbys[0].Applied >= cut.K })
	}
	mark := putKey(t, ctx, a, "k", "v")
	covered(mark.CommitToken)
	if states := indexStates(t, b); states["users_by_name"] != "complete" || states["users_by_score"] != "incomplete" {
		t.Fatalf("standby indexes %v", states)
	}
	s, err := b.Status(ns)
	testkit.Check(t, err)
	if s.DiskBytes == 0 || s.FreeBytes == 0 {
		t.Fatalf("standby storage %+v", s)
	}
	saved, err := b.Backup(ctx, ns, filepath.Join(t.TempDir(), "standby.zova"))
	testkit.Check(t, err)
	if saved.Sequence != mark.Sequence || len(saved.Stores) != 1 || saved.Stores[0].Name != "default" {
		t.Fatalf("standby backup %+v, want sequence %d", saved, mark.Sequence)
	}

	// The successor resumes the build its predecessor left.
	p, err := a.Placement(ctx, ns)
	testkit.Check(t, err)
	p, err = a.NominateStandby(ctx, ns, "replica", p.Revision)
	testkit.Check(t, err)
	// An unfinished build blocks reshaping its table.
	moved := indexConfig("owner").Namespaces[0].Tables
	moved[0].Name, moved[0].From = "people", "users"
	if _, err = a.ChangeSchema(ctx, ns, moved); !errors.Is(err, jlite.ErrSchemaConflict) {
		t.Fatalf("reshaping a table with an unfinished build: %v", err)
	}
	// Schema changes survive the switchover.
	tables := indexConfig("owner").Namespaces[0].Tables
	tables[0].Columns = append(tables[0].Columns, jlite.ColumnSpec{Name: "email", Type: "text"})
	tables = append(tables, jlite.TableSpec{Name: "tags", PrimaryKey: []string{"id"}, Columns: []jlite.ColumnSpec{{Name: "id", Type: "integer"}, {Name: "label", Type: "text"}}})
	_, err = a.ChangeSchema(ctx, ns, tables)
	testkit.Check(t, err)
	sendWrite(t, ctx, a, jlite.WriteRequest{RequestID: "tag", Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.Insert, Table: "tags", Row: testkit.Row(map[string]string{"id": "1", "label": `"x"`})}}})
	// The standby reads a renamed table and column by their new names.
	tables[1].Name, tables[1].From = "labels", "tags"
	tables[1].Columns[1].Name, tables[1].Columns[1].From = "title", "label"
	renamed, err := a.ChangeSchema(ctx, ns, tables)
	testkit.Check(t, err)
	covered(renamed.CommitToken)
	standby, err := b.node(ns)
	testkit.Check(t, err)
	got, err := standby.Get(jlite.ReadRequest{Namespace: ns, Table: "labels", PrimaryKey: testkit.Row(map[string]string{"id": "1"})})
	if err != nil || string(got.Row["title"]) != `"x"` {
		t.Fatalf("standby read of a renamed table: %+v %v", got, err)
	}
	testkit.Check(t, a.Drain(ctx))
	if err = a.BuildIndex(ctx, ns, byScore); !errors.Is(err, jlite.ErrDraining) {
		t.Fatalf("build on a drained owner: %v", err)
	}
	awaitReplication(t, a, func(s jlite.NodeStatus) bool {
		return s.Published > 0 && len(s.Standbys) == 1 && s.Standbys[0].Applied >= s.Published
	})
	for {
		if _, err = a.Switchover(ctx, ns, "replica", p.Revision); !errors.Is(err, jlite.ErrStandbyBehind) || ctx.Err() != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	testkit.Check(t, err)
	sendWrite(t, ctx, b, userRows("after", 500, 510))
	final, err := b.Schema(ns)
	if err != nil || final.Version != 2 || len(final.Tables) != 2 || final.Tables[1].Name != "labels" || len(final.Tables[0].Columns) != len(tables[0].Columns) {
		t.Fatalf("successor schema: %+v %v", final, err)
	}
	testkit.Check(t, b.BuildIndex(ctx, ns, byScore))
	if states := indexStates(t, b); !maps(states, "users_by_name", "users_by_score") {
		t.Fatalf("successor indexes %v", states)
	}
	// Dropping a column rebuilds the table; indexes on kept columns follow.
	final.Tables[0].Name, final.Tables[0].From = "people", "users"
	final.Tables[0].Columns = slices.DeleteFunc(final.Tables[0].Columns, func(c jlite.ColumnSpec) bool { return c.Name == "avatar" })
	_, err = b.ChangeSchema(ctx, ns, final.Tables)
	testkit.Check(t, err)
	if states := indexStates(t, b); !maps(states, "users_by_name", "users_by_score") {
		t.Fatalf("rebuilt table's indexes %v", states)
	}
	got, err = b.Get(jlite.ReadRequest{Namespace: ns, Table: "people", PrimaryKey: testkit.Row(map[string]string{"id": "505"})})
	if err != nil || !got.Found || string(got.Row["name"]) != `"n1"` {
		t.Fatalf("rebuilt table row: %+v %v", got, err)
	}
}
