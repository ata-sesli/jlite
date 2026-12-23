package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"jlite"
	"jlite/cluster"
)

func TestLocalSocketWriteStatusReadAndShutdown(t *testing.T) {
	o := cluster.DefaultNodeOptions()
	n, err := cluster.OpenRuntime(t.TempDir(), demoConfig("owner"), o)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dir, err := os.MkdirTemp("", "jlite-sock-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	socket := filepath.Join(dir, "control.sock")
	done := make(chan error, 1)
	go func() { done <- serveSocket(ctx, socket, n) }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		select {
		case err := <-done:
			t.Fatalf("socket startup: %v", err)
		default:
		}
		if _, err := os.Stat(socket); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("missing socket")
		}
		time.Sleep(10 * time.Millisecond)
	}
	stat, err := os.Stat(socket)
	if err != nil || stat.Mode().Perm() != 0600 {
		t.Fatalf("socket permissions: %v %v", stat, err)
	}
	reply, err := requestSocket(socket, command{Operation: "put", RequestID: "test", Key: "doc", Value: "hello"})
	if err != nil || reply.Error != "" || reply.Write == nil || reply.Write.Sequence != 1 {
		t.Fatalf("write response: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "get", Key: "doc"})
	if err != nil || reply.Error != "" || reply.Read == nil || string(reply.Read.Value) != "hello" {
		t.Fatalf("read response: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "get", Key: "doc", MinSequence: 1, Namespace: demoNamespace})
	if err != nil || reply.Error != "" || reply.Read == nil || reply.Read.AppliedSequence != 1 {
		t.Fatalf("read at sequence: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "get", Key: "doc", Namespace: "project:missing"})
	if err != nil || reply.Error == "" {
		t.Fatalf("unknown namespace: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "namespaces"})
	if err != nil || len(reply.Namespaces) != 1 || reply.Namespaces[0].Namespace != demoNamespace {
		t.Fatalf("namespaces: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "status"})
	if err != nil || reply.Status == nil || reply.Status.LocalSequence != 1 {
		t.Fatalf("status: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "metrics"})
	if err != nil || reply.Error != "" || reply.Metrics == nil || reply.Metrics.Writes.Succeeded != 1 || len(reply.Metrics.Namespaces) != 1 {
		t.Fatalf("metrics: %+v %v", reply, err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stop := serveMetrics(ln, n)
	defer stop()
	scrape, err := http.Get("http://" + ln.Addr().String() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(scrape.Body)
	scrape.Body.Close()
	if err != nil || scrape.StatusCode != http.StatusOK || !strings.Contains(string(body), `jlite_writes_total{node="owner",result="succeeded"} 1`) {
		t.Fatalf("scrape: %d %v\n%s", scrape.StatusCode, err, body)
	}
	reply, err = requestSocket(socket, command{Operation: "retry-open"})
	if err != nil || reply.Error != "" || reply.Status == nil || reply.Status.LocalSequence != 1 {
		t.Fatalf("retry on healthy node: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "invalid"})
	if err != nil || reply.Error == "" {
		t.Fatalf("invalid request: %+v %v", reply, err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("socket shutdown hung")
	}
	if _, err := os.Stat(socket); !os.IsNotExist(err) {
		t.Fatalf("socket not removed: %v", err)
	}
}

// startSocket serves n on a fresh control socket until the test ends.
func startSocket(t *testing.T, n *cluster.Runtime) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "jlite-sock-")
	if err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(dir, "control.sock")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serveSocket(ctx, socket, n) }()
	t.Cleanup(func() { cancel(); <-done; os.RemoveAll(dir) })
	for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, err := os.Stat(socket); err == nil {
			return socket
		}
		if time.Now().After(deadline) {
			t.Fatal("missing socket")
		}
	}
}

func TestControlRowsStoresSearchAndSchema(t *testing.T) {
	users := jlite.TableSpec{Name: "users", PrimaryKey: []string{"id"}, Columns: []jlite.ColumnSpec{{Name: "id", Type: "integer"}, {Name: "name", Type: "text"}}}
	vectors := []jlite.StoreSpec{{Role: "vector", Name: "default"}}
	cfg := jlite.Config{NodeID: "owner", Nodes: []string{"owner"}, Limits: jlite.DefaultLimits(), Namespaces: []jlite.Assignment{
		{Namespace: "alpha", Owner: "owner", Stores: vectors, Tables: []jlite.TableSpec{users}},
		{Namespace: "beta", Owner: "owner", Stores: vectors},
	}}
	n, err := cluster.OpenRuntime(t.TempDir(), cfg, cluster.DefaultNodeOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	socket := startSocket(t, n)
	dir := t.TempDir()
	ctl := func(args ...string) error {
		t.Helper()
		return run(t.Context(), append([]string{"ctl", "--socket", socket, "--namespace", "alpha"}, args...))
	}
	file := func(name, body string) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	if err := ctl("write", file("row.json", `{"request_id":"r1","mutations":[{"operation":"insert","table":"users","row":{"id":1,"name":"Ada"}}]}`)); err != nil {
		t.Fatal(err)
	}
	for _, ns := range []string{"alpha", "beta"} {
		v := file(ns+".json", `{"request_id":"v1","namespace":"`+ns+`","mutations":[{"operation":"vector_collection_create","store":"default","collection":"docs","dimensions":2,"metric":"l2"},{"operation":"vector_put","store":"default","collection":"docs","key":"`+ns+`1","vector":[1,0]}]}`)
		if err := ctl("write", v); err != nil {
			t.Fatal(err)
		}
	}
	reply, err := requestSocket(socket, command{Operation: "read", Namespace: "alpha", Read: &jlite.ReadRequest{Table: "users", Where: map[string]json.RawMessage{"name": json.RawMessage(`"Ada"`)}, Limit: 10}})
	if err != nil || reply.Error != "" || reply.Read == nil || len(reply.Read.Rows) != 1 || string(reply.Read.Rows[0]["id"]) != "1" {
		t.Fatalf("query: %+v %v", reply, err)
	}
	if err := ctl("read", file("query.json", `{"Table":"users","PrimaryKey":{"id":1}}`)); err != nil {
		t.Fatal(err)
	}
	if err := ctl("search", "5", file("search.json", `[{"Namespace":"alpha","Store":"default","Collection":"docs","Vector":[1,0],"Limit":5},{"Namespace":"beta","Store":"default","Collection":"docs","Vector":[1,0],"Limit":5}]`)); err != nil {
		t.Fatal(err)
	}
	reply, err = requestSocket(socket, command{Operation: "search", Limit: 5, Searches: []jlite.ReadRequest{
		{Namespace: "alpha", Store: "default", Collection: "docs", Vector: []float32{1, 0}, Limit: 5},
		{Namespace: "beta", Store: "default", Collection: "docs", Vector: []float32{1, 0}, Limit: 5},
	}})
	if err != nil || reply.Error != "" || len(reply.Matches) != 2 || reply.Matches[0].Namespace != "alpha" || reply.Matches[1].ID != "beta1" {
		t.Fatalf("search: %+v %v", reply, err)
	}
	reads := `[{"Namespace":"beta","Store":"default","Collection":"docs","Key":"beta1"},{"Namespace":"alpha","Table":"users","PrimaryKey":{"id":1}}]`
	if err := ctl("read-snapshot", file("snapshot.json", reads)); err != nil {
		t.Fatal(err)
	}
	snapshot := command{Operation: "read-snapshot"}
	if err := json.Unmarshal([]byte(reads), &snapshot.Snapshot); err != nil {
		t.Fatal(err)
	}
	reply, err = requestSocket(socket, snapshot)
	if err != nil || reply.Error != "" || len(reply.Snapshot) != 2 || len(reply.Snapshot[0].Vector) != 2 || string(reply.Snapshot[1].Row["name"]) != `"Ada"` {
		t.Fatalf("snapshot: %+v %v", reply, err)
	}
	if err := ctl("change-schema", file("tables.json", `[{"name":"people","from":"users","primary_key":["id"],"columns":[{"name":"id","type":"integer"},{"name":"full_name","from":"name","type":"text"}]}]`)); err != nil {
		t.Fatal(err)
	}
	reply, err = requestSocket(socket, command{Operation: "schema", Namespace: "alpha"})
	if err != nil || reply.Error != "" || reply.Schema == nil || reply.Schema.Version != 1 || reply.Schema.Tables[0].Columns[1].Name != "full_name" {
		t.Fatalf("schema: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "read", Namespace: "alpha", Read: &jlite.ReadRequest{Table: "people", PrimaryKey: map[string]json.RawMessage{"id": json.RawMessage("1")}}})
	if err != nil || reply.Error != "" || !reply.Read.Found || string(reply.Read.Row["full_name"]) != `"Ada"` {
		t.Fatalf("renamed row: %+v %v", reply, err)
	}
	if err := ctl("add-stores", file("stores.json", `[{"role":"graph","name":"social"}]`)); err != nil {
		t.Fatal(err)
	}
	reply, err = requestSocket(socket, command{Operation: "schema", Namespace: "alpha"})
	if err != nil || reply.Error != "" || reply.Schema.Version != 2 || !slices.Contains(reply.Schema.Stores, jlite.StoreSpec{Role: "graph", Name: "social"}) {
		t.Fatalf("added store: %+v %v", reply, err)
	}
	if err := ctl("read", file("bad.json", `{"Tabel":"users"}`)); err == nil || !strings.Contains(err.Error(), "invalid read JSON") {
		t.Fatalf("unknown field: %v", err)
	}
}

func TestParseCtl(t *testing.T) {
	stores := filepath.Join(t.TempDir(), "stores.json")
	if err := os.WriteFile(stores, []byte(`[{"role":"graph","name":"social"}]`), 0600); err != nil {
		t.Fatal(err)
	}
	valid := map[string]struct {
		args  []string
		flags command
		want  command
	}{
		"bare":       {[]string{"namespaces"}, command{}, command{Operation: "namespaces"}},
		"schema":     {[]string{"schema"}, command{Namespace: "alpha"}, command{Operation: "schema", Namespace: "alpha"}},
		"get":        {[]string{"get", "doc", "7"}, command{CommitToken: "t", OwnershipEpoch: 2}, command{Operation: "get", Key: "doc", MinSequence: 7, CommitToken: "t", OwnershipEpoch: 2}},
		"put":        {[]string{"put", "id", "doc", "v"}, command{RequestEpoch: 1}, command{Operation: "put", RequestID: "id", Key: "doc", Value: "v", RequestEpoch: 1}},
		"switchover": {[]string{"switchover", "b", "3"}, command{}, command{Operation: "switchover", Standby: "b", Revision: 3}},
		"promote":    {[]string{"promote", "4"}, command{}, command{Operation: "promote", Revision: 4}},
		"changes":    {[]string{"changes", "sub", "users"}, command{}, command{Operation: "changes", Subscription: "sub", Table: "users"}},
		"wait":       {[]string{"wait-applied", "tok"}, command{}, command{Operation: "wait-applied", CommitToken: "tok"}},
		"await":      {[]string{"await-transaction", "id"}, command{}, command{Operation: "await-transaction", TransactionID: "id"}},
	}
	for name, tc := range valid {
		c := tc.flags
		if err := parseCtl(tc.args, &c); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got, _ := json.Marshal(c)
		want, _ := json.Marshal(tc.want)
		if string(got) != string(want) {
			t.Fatalf("%s: %s, want %s", name, got, want)
		}
	}
	for _, op := range []string{"add-stores", "remove-stores"} {
		c := command{}
		if err := parseCtl([]string{op, stores}, &c); err != nil || len(c.Stores) != 1 || c.Stores[0].Name != "social" {
			t.Fatalf("%s: %+v %v", op, c, err)
		}
	}
	policy := filepath.Join(t.TempDir(), "policy.json")
	if err := os.WriteFile(policy, []byte(`{"write":"applied","required_standbys":1}`), 0600); err != nil {
		t.Fatal(err)
	}
	c := command{}
	if err := parseCtl([]string{"change-policy", policy, "7"}, &c); err != nil || c.Revision != 7 || c.Policy == nil || *c.Policy != (jlite.NamespacePolicy{Write: "applied", RequiredStandbys: 1}) {
		t.Fatalf("change-policy: %+v %v", c, err)
	}
	created := filepath.Join(t.TempDir(), "namespace.json")
	if err := os.WriteFile(created, []byte(`{"namespace":"notes","owner":"a","replicas":["b"],"tracking":[{"table":""}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	c = command{}
	if err := parseCtl([]string{"create-namespace", created}, &c); err != nil || c.Assignment == nil || c.Assignment.Namespace != "notes" || c.Assignment.Owner != "a" || len(c.Assignment.Replicas) != 1 || len(c.Assignment.Tracking) != 1 {
		t.Fatalf("create-namespace: %+v %v", c, err)
	}
	c = command{}
	if err := parseCtl([]string{"delete-namespace", "7"}, &c); err != nil || c.Revision != 7 || !c.longWait() {
		t.Fatalf("delete-namespace: %+v %v", c, err)
	}
	invalid := map[string]struct {
		args  []string
		flags command
		want  string
	}{
		"empty":         {nil, command{}, "usage: jlite ctl"},
		"epoch on get":  {[]string{"status"}, command{OwnershipEpoch: 1}, "--ownership-epoch requires"},
		"token on put":  {[]string{"put", "id", "k", "v"}, command{CommitToken: "t"}, "--token requires get"},
		"request epoch": {[]string{"get", "k"}, command{RequestEpoch: 1}, "--request-epoch requires"},
		"revision":      {[]string{"promote", "0"}, command{}, "invalid assignment revision"},
		"limit":         {[]string{"search", "0", stores}, command{}, "invalid search limit"},
		"sequence":      {[]string{"get", "k", "x"}, command{}, "invalid minimum sequence"},
		"arity":         {[]string{"status", "extra"}, command{}, "invalid control arguments"},
		"file":          {[]string{"write", stores}, command{}, "invalid write JSON"},
		"snapshot file": {[]string{"read-snapshot", stores}, command{}, "invalid snapshot JSON"},
		"policy file":   {[]string{"change-policy", stores, "7"}, command{}, "invalid policy JSON"},
		"create file":   {[]string{"create-namespace", stores}, command{}, "invalid namespace JSON"},
		"policy rev":    {[]string{"change-policy", policy, "0"}, command{}, "invalid assignment revision"},
		"delete rev":    {[]string{"delete-namespace", "0"}, command{}, "invalid assignment revision"},
	}
	for name, tc := range invalid {
		c := tc.flags
		if err := parseCtl(tc.args, &c); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: %v, want %q", name, err, tc.want)
		}
	}
}
