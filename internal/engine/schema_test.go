package engine

import (
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/testkit"
)

func readUser(t *testing.T, w *Writer, id string) jlite.ReadResult {
	t.Helper()
	got, err := w.Get(jlite.ReadRequest{Namespace: "project:alpha", Table: "users", PrimaryKey: testkit.Row(map[string]string{"id": id})})
	testkit.Check(t, err)
	return got
}

func TestNamespaceStoresAndBookkeeping(t *testing.T) {
	path := filepath.Join(t.TempDir(), "main.zova")
	cfg := testkit.SchemaConfig()
	w := openTestWriter(t, path, cfg, jlite.DefaultWriterOptions())
	stores, err := w.db.ListStores()
	testkit.Check(t, err)
	if len(stores) != 2 {
		t.Fatalf("stores = %+v", stores)
	}
	for _, s := range cfg.Namespaces[0].Stores {
		schema := StoreSchema(s)
		if testkit.QueryInt(t, w.db, "SELECT sequence FROM "+schema+".jlite_progress") != 0 || testkit.QueryInt(t, w.db, "SELECT count(*) FROM "+schema+".jlite_requests") != 0 {
			t.Fatalf("%s bookkeeping", schema)
		}
	}
	testkit.Check(t, w.Close())
	w = openTestWriter(t, path, cfg, jlite.DefaultWriterOptions())
	testkit.Check(t, w.Close())
	for name, change := range map[string]func(*jlite.Assignment){
		"store": func(a *jlite.Assignment) { a.Stores = a.Stores[:1] },
		"table": func(a *jlite.Assignment) { a.Tables[0].Columns[2].Type = "integer" },
	} {
		c := testkit.SchemaConfig()
		change(&c.Namespaces[0])
		if other, err := OpenWriter(path, "project:alpha", c, jlite.DefaultWriterOptions(), nil, false); !errors.Is(err, jlite.ErrIdentityMismatch) {
			if other != nil {
				_ = other.Close()
			}
			t.Fatalf("%s change accepted: %v", name, err)
		}
	}
}

func TestRelationalRows(t *testing.T) {
	w := openTestWriter(t, filepath.Join(t.TempDir(), "main.zova"), testkit.SchemaConfig(), jlite.DefaultWriterOptions())
	ctx := t.Context()
	ada := jlite.Mutation{Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": "1", "name": `"Ada"`, "score": "1.5", "avatar": `"AAH/"`})}
	if res, err := w.Write(ctx, testkit.RowWrite("insert", ada)); err != nil || res.Sequence != 1 {
		t.Fatalf("insert = %+v %v", res, err)
	}
	got := readUser(t, w, "1")
	want := map[string]string{"id": "1", "name": `"Ada"`, "score": "1.5", "avatar": `"AAH/"`}
	if !got.Found || got.AppliedSequence != 1 || len(got.Row) != 4 {
		t.Fatalf("row = %+v", got)
	}
	for k, v := range want {
		if string(got.Row[k]) != v {
			t.Fatalf("%s = %s, want %s", k, got.Row[k], v)
		}
	}

	// A rejected request leaves none of its mutations; the rest of its
	// batch commits.
	put := jlite.Mutation{Operation: jlite.Put, Key: "side", Value: []byte("x")}
	dup := testkit.RowWrite("dup", put, ada)
	missing := testkit.RowWrite("missing", jlite.Mutation{Operation: jlite.Update, Table: "users", Row: testkit.Row(map[string]string{"id": "2", "name": `"Bob"`})})
	bob := testkit.RowWrite("bob", jlite.Mutation{Operation: jlite.Upsert, Table: "users", Row: testkit.Row(map[string]string{"id": "2", "name": `"Bob"`, "score": "null"})})
	w.mu.Lock()
	results := w.applyBatch([]*QueuedWrite{{request: dup.Normalized()}, {request: missing.Normalized()}, {request: bob.Normalized()}})
	w.mu.Unlock()
	if !errors.Is(results[0].err, jlite.ErrRowExists) || !errors.Is(results[1].err, jlite.ErrRowNotFound) || results[2].err != nil || results[2].result.Sequence != 2 {
		t.Fatalf("batch = %+v", results)
	}
	if side, err := w.Get(jlite.ReadRequest{Namespace: "project:alpha", Key: "side"}); err != nil || side.Found {
		t.Fatalf("rejected request left %+v %v", side, err)
	}
	if got := readUser(t, w, "2"); !got.Found || string(got.Row["score"]) != "null" || string(got.Row["avatar"]) != "null" {
		t.Fatalf("upsert = %+v", got)
	}
	update := testkit.RowWrite("update", jlite.Mutation{Operation: jlite.Upsert, Table: "users", Row: testkit.Row(map[string]string{"id": "1", "score": "-2"})})
	if _, err := w.Write(ctx, update); err != nil {
		t.Fatal(err)
	}
	if got := readUser(t, w, "1"); string(got.Row["score"]) != "-2" || string(got.Row["name"]) != `"Ada"` {
		t.Fatalf("partial upsert = %+v", got.Row)
	}
	partial := testkit.RowWrite("partial", jlite.Mutation{Operation: jlite.Upsert, Table: "users", Row: testkit.Row(map[string]string{"id": "9", "score": "1"})})
	if _, err := w.Write(ctx, partial); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("inserting upsert without NOT NULL column: %v", err)
	}
	del := testkit.RowWrite("delete", jlite.Mutation{Operation: jlite.Delete, Table: "users", Row: testkit.Row(map[string]string{"id": "1"})})
	if res, err := w.Write(ctx, del); err != nil || res.Sequence != 4 {
		t.Fatalf("delete = %+v %v", res, err)
	}
	if retry, err := w.Write(ctx, del); err != nil || retry.Sequence != 4 {
		t.Fatalf("delete retry = %+v %v", retry, err)
	}
	if got := readUser(t, w, "1"); got.Found || got.AppliedSequence != 4 {
		t.Fatalf("deleted = %+v", got)
	}

	for name, m := range map[string]jlite.Mutation{
		"type":     {Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": `"1"`, "name": `"x"`})},
		"not null": {Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": "3"})},
		"key null": {Operation: jlite.Upsert, Table: "users", Row: testkit.Row(map[string]string{"id": "null", "name": `"x"`})},
		"column":   {Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": "3", "name": `"x"`, "age": "3"})},
		"table":    {Operation: jlite.Insert, Table: "orders", Row: testkit.Row(map[string]string{"id": "3"})},
		"delete":   {Operation: jlite.Delete, Table: "users", Row: testkit.Row(map[string]string{"id": "3", "name": `"x"`})},
		"put":      {Operation: jlite.Put, Table: "users", Row: testkit.Row(map[string]string{"id": "3"})},
		"real":     {Operation: jlite.Upsert, Table: "users", Row: testkit.Row(map[string]string{"id": "3", "name": `"x"`, "score": `"1"`})},
		"blob":     {Operation: jlite.Upsert, Table: "users", Row: testkit.Row(map[string]string{"id": "3", "name": `"x"`, "avatar": "1"})},
	} {
		if _, err := w.Write(ctx, testkit.RowWrite("bad-"+name, m)); !errors.Is(err, jlite.ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := w.Get(jlite.ReadRequest{Namespace: "project:alpha", Table: "users", PrimaryKey: testkit.Row(map[string]string{"name": `"Ada"`})}); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("non-key read: %v", err)
	}
}

func TestWriterReadsDoNotWaitForBatch(t *testing.T) {
	w := openTestWriter(t, filepath.Join(t.TempDir(), "main.zova"), testkit.SchemaConfig(), jlite.DefaultWriterOptions())
	if _, err := w.Write(t.Context(), testkit.Write()); err != nil {
		t.Fatal(err)
	}
	// Hold the writer as a batch does, with an uncommitted change.
	w.mu.Lock()
	testkit.Check(t, w.db.BeginPreparable(w.scope))
	testkit.Check(t, applyMutation(w.db, w.schema, jlite.Mutation{Operation: jlite.Put, Key: "document", Value: []byte("uncommitted")}))
	read := make(chan jlite.ReadResult, 1)
	go func() {
		got, err := w.Get(jlite.ReadRequest{Namespace: "project:alpha", Key: "document"})
		if err != nil {
			t.Error(err)
		}
		read <- got
	}()
	var got jlite.ReadResult
	select {
	case got = <-read:
	case <-time.After(5 * time.Second):
	}
	changes := w.Changes()
	testkit.Check(t, w.db.Rollback())
	w.mu.Unlock()
	if string(got.Value) != string(testkit.Write().Mutations[0].Value) || got.AppliedSequence != 1 {
		t.Fatalf("read during batch = %+v", got)
	}
	r := testkit.Write()
	r.RequestID = "second"
	if _, err := w.Write(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	select {
	case <-changes:
	default:
		t.Fatal("commit did not signal readers")
	}
}

func TestWriterBusyLeavesWriterHealthy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "main.zova")
	w := openTestWriter(t, path, testkit.LocalConfig(), jlite.DefaultWriterOptions())
	other, err := zova.Open(path)
	testkit.Check(t, err)
	defer other.Close()
	testkit.Check(t, other.BeginImmediate())
	if _, err := w.Write(t.Context(), testkit.Write()); ZovaStatus(err) != zova.StatusBusy || errors.Is(err, jlite.ErrWriterFailed) {
		t.Fatalf("reserved members: %v", err)
	}
	testkit.Check(t, other.Rollback())
	if res, err := w.Write(t.Context(), testkit.Write()); err != nil || res.Sequence != 1 {
		t.Fatalf("retry = %+v %v", res, err)
	}
}

func TestChangeSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "main.zova")
	cfg := testkit.SchemaConfig()
	w, err := OpenWriter(path, "project:alpha", cfg, jlite.DefaultWriterOptions(), nil, false)
	testkit.Check(t, err)
	initial := cfg.Namespaces[0].Tables
	same, changed, err := w.ChangeSchema(initial)
	if err != nil || same.Version != 0 || changed {
		t.Fatalf("unchanged = %+v %v", same, err)
	}
	if _, err = w.Write(t.Context(), testkit.RowWrite("ada", jlite.Mutation{Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": "1", "name": `"Ada"`, "score": "1.5"})})); err != nil {
		t.Fatal(err)
	}
	if _, err = w.Write(t.Context(), testkit.RowWrite("bo", jlite.Mutation{Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": "2", "name": `"Bo"`, "score": "1.5"})})); err != nil {
		t.Fatal(err)
	}
	testkit.Check(t, w.db.Exec(`CREATE INDEX "users_name" ON "users" ("name")`))
	testkit.Check(t, w.db.Exec(`CREATE INDEX "users_avatar" ON "users" ("avatar")`))

	users := func(change func(*jlite.TableSpec)) []jlite.TableSpec {
		u := initial[0]
		u.Columns = slices.Clone(u.Columns)
		u.PrimaryKey = slices.Clone(u.PrimaryKey)
		change(&u)
		return []jlite.TableSpec{u}
	}
	for name, c := range map[string]struct {
		tables []jlite.TableSpec
		want   error
	}{
		"not null added to rows": {users(func(u *jlite.TableSpec) {
			u.Columns = append(u.Columns, jlite.ColumnSpec{Name: "x", Type: "text", NotNull: true})
		}), jlite.ErrSchemaConflict},
		"lossy retype":  {users(func(u *jlite.TableSpec) { u.Columns[1].Type = "integer" }), jlite.ErrSchemaConflict},
		"duplicate key": {users(func(u *jlite.TableSpec) { u.PrimaryKey = []string{"score"} }), jlite.ErrSchemaConflict},
		"new key column": {users(func(u *jlite.TableSpec) {
			u.Columns = append(u.Columns, jlite.ColumnSpec{Name: "k", Type: "integer"})
			u.PrimaryKey = []string{"id", "k"}
		}), jlite.ErrSchemaConflict},
		"rename of nothing": {users(func(u *jlite.TableSpec) { u.Name, u.From = "people", "nobody" }), jlite.ErrSchemaConflict},
		"column of nothing": {users(func(u *jlite.TableSpec) { u.Columns[1].From = "nobody" }), jlite.ErrSchemaConflict},
		"two successors":    {append(users(func(*jlite.TableSpec) {}), users(func(u *jlite.TableSpec) { u.Name, u.From = "people", "users" })...), jlite.ErrSchemaConflict},
		"invalid":           {users(func(u *jlite.TableSpec) { u.Columns = append(u.Columns, jlite.ColumnSpec{Name: "x", Type: "json"}) }), jlite.ErrInvalidRequest},
	} {
		if _, _, err := w.ChangeSchema(c.tables); !errors.Is(err, c.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if w.schema.Version != 0 || readUser(t, w, "1").Row["avatar"] == nil {
		t.Fatalf("a failed change changed the schema: %+v", w.schema)
	}

	// Rename the table and a column, retype a column, drop another and add
	// a table: the rows are copied, and indexes on kept columns follow.
	v1 := []jlite.TableSpec{{Name: "people", From: "users", PrimaryKey: []string{"id"}, Columns: []jlite.ColumnSpec{
		{Name: "id", Type: "integer"}, {Name: "full_name", From: "name", Type: "text", NotNull: true}, {Name: "score", Type: "text"},
	}}, {Name: "teams", PrimaryKey: []string{"id"}, Columns: []jlite.ColumnSpec{{Name: "id", Type: "integer"}, {Name: "title", Type: "text"}}}}
	res, changed, err := w.ChangeSchema(v1)
	if err != nil || res.Version != 1 || !changed {
		t.Fatalf("change = %+v %v", res, err)
	}
	if _, ok := w.schema.Table("people"); !ok || w.schema.Tables[0].From != "" || w.schema.Tables[0].Columns[1].From != "" {
		t.Fatalf("stored schema = %+v", w.schema)
	}
	if again, changed, err := w.ChangeSchema(w.schema.Tables); err != nil || again.Version != 1 || changed {
		t.Fatalf("repeat = %+v %v", again, err)
	}
	people := func(id string) jlite.ReadResult {
		t.Helper()
		got, err := w.Get(jlite.ReadRequest{Namespace: "project:alpha", Table: "people", PrimaryKey: testkit.Row(map[string]string{"id": id})})
		testkit.Check(t, err)
		return got
	}
	if got := people("1"); !got.Found || string(got.Row["full_name"]) != `"Ada"` || string(got.Row["score"]) != `"1.5"` || got.Row["avatar"] != nil {
		t.Fatalf("copied row = %+v", got)
	}
	if _, err = w.Get(jlite.ReadRequest{Namespace: "project:alpha", Table: "users", PrimaryKey: testkit.Row(map[string]string{"id": "1"})}); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("old name: %v", err)
	}
	indexes, err := tableIndexes(w.db, "people")
	testkit.Check(t, err)
	if len(indexes) != 1 || indexes[0].Name != "users_name" || !slices.Equal(indexes[0].Columns, []string{"full_name"}) {
		t.Fatalf("indexes = %+v", indexes)
	}

	// Renames alone, here a swap of two column names, change in place.
	v2 := slices.Clone(w.schema.Tables)
	v2[1].Columns = []jlite.ColumnSpec{{Name: "title", From: "id", Type: "integer"}, {Name: "id", From: "title", Type: "text"}}
	v2[1].PrimaryKey = []string{"title"}
	plan, err := NamespaceSchema{Schema: jlite.Schema{Stores: w.schema.Stores, Tables: v2}}.transition(w.schema)
	testkit.Check(t, err)
	if c := plan.keep[1]; c.rebuild || !c.columnsRenamed() {
		t.Fatalf("plan = %+v", c)
	}
	if _, err = w.Write(t.Context(), testkit.RowWrite("core", jlite.Mutation{Operation: jlite.Insert, Table: "teams", Row: testkit.Row(map[string]string{"id": "7", "title": `"core"`})})); err != nil {
		t.Fatal(err)
	}
	if res, _, err = w.ChangeSchema(v2); err != nil || res.Version != 2 {
		t.Fatalf("swap = %+v %v", res, err)
	}
	got, err := w.Get(jlite.ReadRequest{Namespace: "project:alpha", Table: "teams", PrimaryKey: testkit.Row(map[string]string{"title": "7"})})
	if err != nil || string(got.Row["id"]) != `"core"` {
		t.Fatalf("swapped columns = %+v %v", got, err)
	}

	// Two tables swap names, then one is dropped.
	v3 := slices.Clone(w.schema.Tables)
	v3[0].Name, v3[0].From, v3[1].Name, v3[1].From = "teams", "people", "people", "teams"
	if res, _, err = w.ChangeSchema(v3); err != nil || res.Version != 3 {
		t.Fatalf("table swap = %+v %v", res, err)
	}
	got, err = w.Get(jlite.ReadRequest{Namespace: "project:alpha", Table: "teams", PrimaryKey: testkit.Row(map[string]string{"id": "2"})})
	if err != nil || string(got.Row["full_name"]) != `"Bo"` {
		t.Fatalf("swapped tables = %+v %v", got, err)
	}
	if res, _, err = w.ChangeSchema(w.schema.Tables[:1]); err != nil || res.Version != 4 {
		t.Fatalf("drop = %+v %v", res, err)
	}
	if _, err = w.Get(jlite.ReadRequest{Namespace: "project:alpha", Table: "people", PrimaryKey: testkit.Row(map[string]string{"title": "7"})}); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("dropped table: %v", err)
	}
	// A write admitted for a dropped table is rejected, not applied.
	if _, err = w.Write(t.Context(), testkit.RowWrite("late", jlite.Mutation{Operation: jlite.Insert, Table: "people", Row: testkit.Row(map[string]string{"title": "8"})})); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("write to a dropped table: %v", err)
	}
	testkit.Check(t, w.Close())

	// The namespace reopens at the version it holds, whatever tables the
	// configuration declares; the stores it was created with must lead its
	// stores.
	w, err = OpenWriter(path, "project:alpha", cfg, jlite.DefaultWriterOptions(), nil, false)
	testkit.Check(t, err)
	if w.schema.Version != 4 || len(w.schema.Tables) != 1 {
		t.Fatalf("reopened at %+v", w.schema)
	}
	got, err = w.Get(jlite.ReadRequest{Namespace: "project:alpha", Table: "teams", PrimaryKey: testkit.Row(map[string]string{"id": "1"})})
	if err != nil || string(got.Row["full_name"]) != `"Ada"` {
		t.Fatalf("reopened row = %+v %v", got, err)
	}
	testkit.Check(t, w.Close())
	other := testkit.SchemaConfig()
	other.Namespaces[0].Stores = other.Namespaces[0].Stores[1:]
	if _, err = OpenWriter(path, "project:alpha", other, jlite.DefaultWriterOptions(), nil, false); !errors.Is(err, jlite.ErrIdentityMismatch) {
		t.Fatalf("diverging stores: %v", err)
	}
}
