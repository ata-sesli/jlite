package jlite

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats-server/v2/server"
)

func schemaConfig() Config {
	c := localConfig()
	c.Namespaces[0].Stores = []StoreSpec{{Role: "vector", Name: "default"}, {Role: "object", Name: "media"}}
	c.Namespaces[0].Tables = []TableSpec{{
		Name: "users",
		Columns: []ColumnSpec{
			{Name: "id", Type: "integer"}, {Name: "name", Type: "text", NotNull: true},
			{Name: "score", Type: "real"}, {Name: "avatar", Type: "blob"},
		},
		PrimaryKey: []string{"id"},
	}}
	return c
}

func row(cells map[string]string) map[string]json.RawMessage {
	out := make(map[string]json.RawMessage, len(cells))
	for k, v := range cells {
		out[k] = json.RawMessage(v)
	}
	return out
}

func rowWrite(id string, ms ...Mutation) WriteRequest {
	return WriteRequest{RequestID: id, Namespace: "project:alpha", Mutations: ms}
}

func readUser(t *testing.T, w *Writer, id string) ReadResult {
	t.Helper()
	got, err := w.Get(ReadRequest{Namespace: "project:alpha", Table: "users", PrimaryKey: row(map[string]string{"id": id})})
	checkNative(t, err)
	return got
}

func TestSchemaValidation(t *testing.T) {
	for name, change := range map[string]func(*Assignment){
		"store role":     func(a *Assignment) { a.Stores[0].Role = "table" },
		"store name":     func(a *Assignment) { a.Stores[0].Name = "Bad" },
		"duplicate":      func(a *Assignment) { a.Stores[1] = a.Stores[0] },
		"reserved table": func(a *Assignment) { a.Tables[0].Name = "jlite_users" },
		"column type":    func(a *Assignment) { a.Tables[0].Columns[1].Type = "json" },
		"key column":     func(a *Assignment) { a.Tables[0].PrimaryKey = []string{"missing"} },
		"no key":         func(a *Assignment) { a.Tables[0].PrimaryKey = nil },
		"duplicate col":  func(a *Assignment) { a.Tables[0].Columns[1].Name = "id" },
		"former name":    func(a *Assignment) { a.Tables[0].Columns[1].From = "nick" },
	} {
		c := schemaConfig()
		change(&c.Namespaces[0])
		if err := c.Validate(); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := schemaConfig().Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestNamespaceStoresAndBookkeeping(t *testing.T) {
	path := filepath.Join(t.TempDir(), "main.zova")
	cfg := schemaConfig()
	w := openTestWriter(t, path, cfg, DefaultWriterOptions())
	stores, err := w.db.ListStores()
	checkNative(t, err)
	if len(stores) != 2 {
		t.Fatalf("stores = %+v", stores)
	}
	for _, s := range cfg.Namespaces[0].Stores {
		schema := storeSchema(s)
		if queryInt(t, w.db, "SELECT sequence FROM "+schema+".jlite_progress") != 0 || queryInt(t, w.db, "SELECT count(*) FROM "+schema+".jlite_requests") != 0 {
			t.Fatalf("%s bookkeeping", schema)
		}
	}
	checkNative(t, w.Close())
	w = openTestWriter(t, path, cfg, DefaultWriterOptions())
	checkNative(t, w.Close())
	for name, change := range map[string]func(*Assignment){
		"store": func(a *Assignment) { a.Stores = a.Stores[:1] },
		"table": func(a *Assignment) { a.Tables[0].Columns[2].Type = "integer" },
	} {
		c := schemaConfig()
		change(&c.Namespaces[0])
		if other, err := OpenWriter(path, "project:alpha", c, DefaultWriterOptions()); !errors.Is(err, ErrIdentityMismatch) {
			if other != nil {
				_ = other.Close()
			}
			t.Fatalf("%s change accepted: %v", name, err)
		}
	}
}

func TestRelationalRows(t *testing.T) {
	w := openTestWriter(t, filepath.Join(t.TempDir(), "main.zova"), schemaConfig(), DefaultWriterOptions())
	ctx := t.Context()
	ada := Mutation{Operation: Insert, Table: "users", Row: row(map[string]string{"id": "1", "name": `"Ada"`, "score": "1.5", "avatar": `"AAH/"`})}
	if res, err := w.Write(ctx, rowWrite("insert", ada)); err != nil || res.Sequence != 1 {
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
	put := Mutation{Operation: Put, Key: "side", Value: []byte("x")}
	dup := rowWrite("dup", put, ada)
	missing := rowWrite("missing", Mutation{Operation: Update, Table: "users", Row: row(map[string]string{"id": "2", "name": `"Bob"`})})
	bob := rowWrite("bob", Mutation{Operation: Upsert, Table: "users", Row: row(map[string]string{"id": "2", "name": `"Bob"`, "score": "null"})})
	w.mu.Lock()
	results := w.applyBatch([]*queuedWrite{{request: dup.normalized()}, {request: missing.normalized()}, {request: bob.normalized()}})
	w.mu.Unlock()
	if !errors.Is(results[0].err, ErrRowExists) || !errors.Is(results[1].err, ErrRowNotFound) || results[2].err != nil || results[2].result.Sequence != 2 {
		t.Fatalf("batch = %+v", results)
	}
	if side, err := w.Get(ReadRequest{Namespace: "project:alpha", Key: "side"}); err != nil || side.Found {
		t.Fatalf("rejected request left %+v %v", side, err)
	}
	if got := readUser(t, w, "2"); !got.Found || string(got.Row["score"]) != "null" || string(got.Row["avatar"]) != "null" {
		t.Fatalf("upsert = %+v", got)
	}
	update := rowWrite("update", Mutation{Operation: Upsert, Table: "users", Row: row(map[string]string{"id": "1", "score": "-2"})})
	if _, err := w.Write(ctx, update); err != nil {
		t.Fatal(err)
	}
	if got := readUser(t, w, "1"); string(got.Row["score"]) != "-2" || string(got.Row["name"]) != `"Ada"` {
		t.Fatalf("partial upsert = %+v", got.Row)
	}
	partial := rowWrite("partial", Mutation{Operation: Upsert, Table: "users", Row: row(map[string]string{"id": "9", "score": "1"})})
	if _, err := w.Write(ctx, partial); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("inserting upsert without NOT NULL column: %v", err)
	}
	del := rowWrite("delete", Mutation{Operation: Delete, Table: "users", Row: row(map[string]string{"id": "1"})})
	if res, err := w.Write(ctx, del); err != nil || res.Sequence != 4 {
		t.Fatalf("delete = %+v %v", res, err)
	}
	if retry, err := w.Write(ctx, del); err != nil || retry.Sequence != 4 {
		t.Fatalf("delete retry = %+v %v", retry, err)
	}
	if got := readUser(t, w, "1"); got.Found || got.AppliedSequence != 4 {
		t.Fatalf("deleted = %+v", got)
	}

	for name, m := range map[string]Mutation{
		"type":     {Operation: Insert, Table: "users", Row: row(map[string]string{"id": `"1"`, "name": `"x"`})},
		"not null": {Operation: Insert, Table: "users", Row: row(map[string]string{"id": "3"})},
		"key null": {Operation: Upsert, Table: "users", Row: row(map[string]string{"id": "null", "name": `"x"`})},
		"column":   {Operation: Insert, Table: "users", Row: row(map[string]string{"id": "3", "name": `"x"`, "age": "3"})},
		"table":    {Operation: Insert, Table: "orders", Row: row(map[string]string{"id": "3"})},
		"delete":   {Operation: Delete, Table: "users", Row: row(map[string]string{"id": "3", "name": `"x"`})},
		"put":      {Operation: Put, Table: "users", Row: row(map[string]string{"id": "3"})},
		"real":     {Operation: Upsert, Table: "users", Row: row(map[string]string{"id": "3", "name": `"x"`, "score": `"1"`})},
		"blob":     {Operation: Upsert, Table: "users", Row: row(map[string]string{"id": "3", "name": `"x"`, "avatar": "1"})},
	} {
		if _, err := w.Write(ctx, rowWrite("bad-"+name, m)); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := w.Get(ReadRequest{Namespace: "project:alpha", Table: "users", PrimaryKey: row(map[string]string{"name": `"Ada"`})}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("non-key read: %v", err)
	}
}

func TestWriterReadsDoNotWaitForBatch(t *testing.T) {
	w := openTestWriter(t, filepath.Join(t.TempDir(), "main.zova"), schemaConfig(), DefaultWriterOptions())
	if _, err := w.Write(t.Context(), testWrite()); err != nil {
		t.Fatal(err)
	}
	// Hold the writer as a batch does, with an uncommitted change.
	w.mu.Lock()
	checkNative(t, w.db.BeginPreparable(w.scope))
	checkNative(t, applyMutation(w.db, w.schema, Mutation{Operation: Put, Key: "document", Value: []byte("uncommitted")}))
	read := make(chan ReadResult, 1)
	go func() {
		got, err := w.Get(ReadRequest{Namespace: "project:alpha", Key: "document"})
		if err != nil {
			t.Error(err)
		}
		read <- got
	}()
	var got ReadResult
	select {
	case got = <-read:
	case <-time.After(5 * time.Second):
	}
	changes := w.changes()
	checkNative(t, w.db.Rollback())
	w.mu.Unlock()
	if string(got.Value) != string(testWrite().Mutations[0].Value) || got.AppliedSequence != 1 {
		t.Fatalf("read during batch = %+v", got)
	}
	r := testWrite()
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
	w := openTestWriter(t, path, localConfig(), DefaultWriterOptions())
	other, err := zova.Open(path)
	checkNative(t, err)
	defer other.Close()
	checkNative(t, other.BeginImmediate())
	if _, err := w.Write(t.Context(), testWrite()); zovaStatus(err) != zova.StatusBusy || errors.Is(err, ErrWriterFailed) {
		t.Fatalf("reserved members: %v", err)
	}
	checkNative(t, other.Rollback())
	if res, err := w.Write(t.Context(), testWrite()); err != nil || res.Sequence != 1 {
		t.Fatalf("retry = %+v %v", res, err)
	}
}

func TestRuntimeReplicatesStoresAndRows(t *testing.T) {
	options := &server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true, Username: "test", Password: "password"}
	broker, err := server.NewServer(options)
	checkNative(t, err)
	go broker.Start()
	t.Cleanup(func() { broker.Shutdown(); broker.WaitForShutdown() })
	if !broker.ReadyForConnections(5 * time.Second) {
		t.Fatal("broker startup")
	}
	o := DefaultNodeOptions()
	o.Broker.URL, o.Broker.Username, o.Broker.Password = broker.ClientURL(), options.Username, options.Password
	cfg := schemaConfig()
	cfg.Namespaces[0].Replicas = []string{"replica"}
	open := func(node string) *Runtime {
		cfg.NodeID = node
		r, err := OpenRuntime(t.TempDir(), cfg, o)
		checkNative(t, err)
		t.Cleanup(func() {
			if err := r.Close(); err != nil {
				t.Error(err)
			}
		})
		return r
	}
	owner := open("owner")
	replica := open("replica")
	res, err := owner.Write(t.Context(), rowWrite("ada", Mutation{Operation: Insert, Table: "users", Row: row(map[string]string{"id": "7", "name": `"Ada"`})}))
	checkNative(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	got, err := replica.Read(ctx, ReadRequest{Namespace: "project:alpha", Table: "users", PrimaryKey: row(map[string]string{"id": "7"}), MinSequence: res.Sequence})
	if err != nil || !got.Found || string(got.Row["name"]) != `"Ada"` {
		t.Fatalf("standby row = %+v %v", got, err)
	}

	// A schema change reaches the standby with the rows that use it.
	tables := append(schemaConfig().Namespaces[0].Tables, TableSpec{Name: "teams", PrimaryKey: []string{"id"},
		Columns: []ColumnSpec{{Name: "id", Type: "integer"}, {Name: "title", Type: "text"}}})
	_, err = owner.ChangeSchema(ctx, "project:alpha", tables)
	checkNative(t, err)
	res, err = owner.Write(ctx, rowWrite("team", Mutation{Operation: Insert, Table: "teams", Row: row(map[string]string{"id": "1", "title": `"core"`})}))
	checkNative(t, err)
	got, err = replica.Read(ctx, ReadRequest{Namespace: "project:alpha", Table: "teams", PrimaryKey: row(map[string]string{"id": "1"}), MinSequence: res.Sequence})
	if err != nil || !got.Found || string(got.Row["title"]) != `"core"` {
		t.Fatalf("standby new table = %+v %v", got, err)
	}
	for _, r := range []*Runtime{owner, replica} {
		if s, err := r.Schema("project:alpha"); err != nil || s.Version != 1 || len(s.Tables) != 2 {
			t.Fatalf("schema = %+v %v", s, err)
		}
	}
	if s, err := replica.Status("project:alpha"); err != nil || s.SchemaVersion != 1 {
		t.Fatalf("standby status = %+v %v", s, err)
	}
	if _, err = replica.ChangeSchema(ctx, "project:alpha", tables); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("standby change: %v", err)
	}
}

func TestChangeSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "main.zova")
	cfg := schemaConfig()
	w, err := OpenWriter(path, "project:alpha", cfg, DefaultWriterOptions())
	checkNative(t, err)
	initial := cfg.Namespaces[0].Tables
	same, changed, err := w.changeSchema(initial)
	if err != nil || same.Version != 0 || changed {
		t.Fatalf("unchanged = %+v %v", same, err)
	}
	if _, err = w.Write(t.Context(), rowWrite("ada", Mutation{Operation: Insert, Table: "users", Row: row(map[string]string{"id": "1", "name": `"Ada"`, "score": "1.5"})})); err != nil {
		t.Fatal(err)
	}
	if _, err = w.Write(t.Context(), rowWrite("bo", Mutation{Operation: Insert, Table: "users", Row: row(map[string]string{"id": "2", "name": `"Bo"`, "score": "1.5"})})); err != nil {
		t.Fatal(err)
	}
	checkNative(t, w.db.Exec(`CREATE INDEX "users_name" ON "users" ("name")`))
	checkNative(t, w.db.Exec(`CREATE INDEX "users_avatar" ON "users" ("avatar")`))

	users := func(change func(*TableSpec)) []TableSpec {
		u := initial[0]
		u.Columns = slices.Clone(u.Columns)
		u.PrimaryKey = slices.Clone(u.PrimaryKey)
		change(&u)
		return []TableSpec{u}
	}
	for name, c := range map[string]struct {
		tables []TableSpec
		want   error
	}{
		"not null added to rows": {users(func(u *TableSpec) { u.Columns = append(u.Columns, ColumnSpec{Name: "x", Type: "text", NotNull: true}) }), ErrSchemaConflict},
		"lossy retype":           {users(func(u *TableSpec) { u.Columns[1].Type = "integer" }), ErrSchemaConflict},
		"duplicate key":          {users(func(u *TableSpec) { u.PrimaryKey = []string{"score"} }), ErrSchemaConflict},
		"new key column": {users(func(u *TableSpec) {
			u.Columns = append(u.Columns, ColumnSpec{Name: "k", Type: "integer"})
			u.PrimaryKey = []string{"id", "k"}
		}), ErrSchemaConflict},
		"rename of nothing": {users(func(u *TableSpec) { u.Name, u.From = "people", "nobody" }), ErrSchemaConflict},
		"column of nothing": {users(func(u *TableSpec) { u.Columns[1].From = "nobody" }), ErrSchemaConflict},
		"two successors":    {append(users(func(*TableSpec) {}), users(func(u *TableSpec) { u.Name, u.From = "people", "users" })...), ErrSchemaConflict},
		"invalid":           {users(func(u *TableSpec) { u.Columns = append(u.Columns, ColumnSpec{Name: "x", Type: "json"}) }), ErrInvalidRequest},
	} {
		if _, _, err := w.changeSchema(c.tables); !errors.Is(err, c.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if w.schema.Version != 0 || readUser(t, w, "1").Row["avatar"] == nil {
		t.Fatalf("a failed change changed the schema: %+v", w.schema)
	}

	// Rename the table and a column, retype a column, drop another and add
	// a table: the rows are copied, and indexes on kept columns follow.
	v1 := []TableSpec{{Name: "people", From: "users", PrimaryKey: []string{"id"}, Columns: []ColumnSpec{
		{Name: "id", Type: "integer"}, {Name: "full_name", From: "name", Type: "text", NotNull: true}, {Name: "score", Type: "text"},
	}}, {Name: "teams", PrimaryKey: []string{"id"}, Columns: []ColumnSpec{{Name: "id", Type: "integer"}, {Name: "title", Type: "text"}}}}
	res, changed, err := w.changeSchema(v1)
	if err != nil || res.Version != 1 || !changed {
		t.Fatalf("change = %+v %v", res, err)
	}
	if _, ok := w.schema.table("people"); !ok || w.schema.Tables[0].From != "" || w.schema.Tables[0].Columns[1].From != "" {
		t.Fatalf("stored schema = %+v", w.schema)
	}
	if again, changed, err := w.changeSchema(w.schema.Tables); err != nil || again.Version != 1 || changed {
		t.Fatalf("repeat = %+v %v", again, err)
	}
	people := func(id string) ReadResult {
		t.Helper()
		got, err := w.Get(ReadRequest{Namespace: "project:alpha", Table: "people", PrimaryKey: row(map[string]string{"id": id})})
		checkNative(t, err)
		return got
	}
	if got := people("1"); !got.Found || string(got.Row["full_name"]) != `"Ada"` || string(got.Row["score"]) != `"1.5"` || got.Row["avatar"] != nil {
		t.Fatalf("copied row = %+v", got)
	}
	if _, err = w.Get(ReadRequest{Namespace: "project:alpha", Table: "users", PrimaryKey: row(map[string]string{"id": "1"})}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("old name: %v", err)
	}
	indexes, err := tableIndexes(w.db, "people")
	checkNative(t, err)
	if len(indexes) != 1 || indexes[0].Name != "users_name" || !slices.Equal(indexes[0].Columns, []string{"full_name"}) {
		t.Fatalf("indexes = %+v", indexes)
	}

	// Renames alone, here a swap of two column names, change in place.
	v2 := slices.Clone(w.schema.Tables)
	v2[1].Columns = []ColumnSpec{{Name: "title", From: "id", Type: "integer"}, {Name: "id", From: "title", Type: "text"}}
	v2[1].PrimaryKey = []string{"title"}
	plan, err := namespaceSchema{Stores: w.schema.Stores, Tables: v2}.transition(w.schema)
	checkNative(t, err)
	if c := plan.keep[1]; c.rebuild || !c.columnsRenamed() {
		t.Fatalf("plan = %+v", c)
	}
	if _, err = w.Write(t.Context(), rowWrite("core", Mutation{Operation: Insert, Table: "teams", Row: row(map[string]string{"id": "7", "title": `"core"`})})); err != nil {
		t.Fatal(err)
	}
	if res, _, err = w.changeSchema(v2); err != nil || res.Version != 2 {
		t.Fatalf("swap = %+v %v", res, err)
	}
	got, err := w.Get(ReadRequest{Namespace: "project:alpha", Table: "teams", PrimaryKey: row(map[string]string{"title": "7"})})
	if err != nil || string(got.Row["id"]) != `"core"` {
		t.Fatalf("swapped columns = %+v %v", got, err)
	}

	// Two tables swap names, then one is dropped.
	v3 := slices.Clone(w.schema.Tables)
	v3[0].Name, v3[0].From, v3[1].Name, v3[1].From = "teams", "people", "people", "teams"
	if res, _, err = w.changeSchema(v3); err != nil || res.Version != 3 {
		t.Fatalf("table swap = %+v %v", res, err)
	}
	got, err = w.Get(ReadRequest{Namespace: "project:alpha", Table: "teams", PrimaryKey: row(map[string]string{"id": "2"})})
	if err != nil || string(got.Row["full_name"]) != `"Bo"` {
		t.Fatalf("swapped tables = %+v %v", got, err)
	}
	if res, _, err = w.changeSchema(w.schema.Tables[:1]); err != nil || res.Version != 4 {
		t.Fatalf("drop = %+v %v", res, err)
	}
	if _, err = w.Get(ReadRequest{Namespace: "project:alpha", Table: "people", PrimaryKey: row(map[string]string{"title": "7"})}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("dropped table: %v", err)
	}
	// A write admitted for a dropped table is rejected, not applied.
	if _, err = w.Write(t.Context(), rowWrite("late", Mutation{Operation: Insert, Table: "people", Row: row(map[string]string{"title": "8"})})); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("write to a dropped table: %v", err)
	}
	checkNative(t, w.Close())

	// The namespace reopens at the version it holds, whatever tables the
	// configuration declares; the stores it was created with must lead its
	// stores.
	w, err = OpenWriter(path, "project:alpha", cfg, DefaultWriterOptions())
	checkNative(t, err)
	if w.schema.Version != 4 || len(w.schema.Tables) != 1 {
		t.Fatalf("reopened at %+v", w.schema)
	}
	got, err = w.Get(ReadRequest{Namespace: "project:alpha", Table: "teams", PrimaryKey: row(map[string]string{"id": "1"})})
	if err != nil || string(got.Row["full_name"]) != `"Ada"` {
		t.Fatalf("reopened row = %+v %v", got, err)
	}
	checkNative(t, w.Close())
	other := schemaConfig()
	other.Namespaces[0].Stores = other.Namespaces[0].Stores[1:]
	if _, err = OpenWriter(path, "project:alpha", other, DefaultWriterOptions()); !errors.Is(err, ErrIdentityMismatch) {
		t.Fatalf("diverging stores: %v", err)
	}
}

func TestTransactionRowRejectionVotesNo(t *testing.T) {
	withTable := func(node string) Config {
		cfg := txConfig(node)
		cfg.Namespaces[0].Tables = []TableSpec{{Name: "users", Columns: []ColumnSpec{{Name: "id", Type: "integer"}}, PrimaryKey: []string{"id"}}}
		return cfg
	}
	o, _ := threeBrokers(t)
	replicatedControl(t, o, withTable("owner"))
	a := managedOpen(t, t.TempDir(), withTable("owner"), o)
	b := managedOpen(t, t.TempDir(), withTable("other"), o)
	provisionDecisions(t, a)
	left, right := txOpen(t, a), txOpen(t, b)
	insert := Mutation{Operation: Insert, Table: "users", Row: row(map[string]string{"id": "1"})}
	_, err := a.Write(t.Context(), WriteRequest{Namespace: "alpha", RequestID: "first", Mutations: []Mutation{insert}})
	checkNative(t, err)
	batch := txBatch("never")
	batch["alpha"] = []Mutation{insert}
	d, err := left.begin(t.Context(), newXID(), batch)
	checkNative(t, err)
	done := txProgress(t, d.key(), left, right)
	if done.Decision != txAbort {
		t.Fatal(done)
	}
	for _, p := range done.Parts {
		if p.Placement.Namespace == "alpha" && !p.Rejected {
			t.Fatalf("duplicate row prepared: %+v", p)
		}
	}
	txRead(t, right, "beta", "")
}
