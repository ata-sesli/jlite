package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"jlite"
	"jlite/internal/testkit"
)

func TestRuntimeReplicatesStoresAndRows(t *testing.T) {
	options := &server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true, Username: "test", Password: "password"}
	broker, err := server.NewServer(options)
	testkit.Check(t, err)
	go broker.Start()
	t.Cleanup(func() { broker.Shutdown(); broker.WaitForShutdown() })
	if !broker.ReadyForConnections(5 * time.Second) {
		t.Fatal("broker startup")
	}
	o := DefaultNodeOptions()
	o.Broker.URL, o.Broker.Username, o.Broker.Password = broker.ClientURL(), options.Username, options.Password
	cfg := testkit.SchemaConfig()
	cfg.Namespaces[0].Replicas = []string{"replica"}
	open := func(node string) *Runtime {
		cfg.NodeID = node
		r, err := OpenRuntime(t.TempDir(), cfg, o)
		testkit.Check(t, err)
		t.Cleanup(func() {
			if err := r.Close(); err != nil {
				t.Error(err)
			}
		})
		return r
	}
	owner := open("owner")
	replica := open("replica")
	res, err := owner.Write(t.Context(), testkit.RowWrite("ada", jlite.Mutation{Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": "7", "name": `"Ada"`})}))
	testkit.Check(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	got, err := replica.Read(ctx, jlite.ReadRequest{Namespace: "project:alpha", Table: "users", PrimaryKey: testkit.Row(map[string]string{"id": "7"}), MinSequence: res.Sequence})
	if err != nil || !got.Found || string(got.Row["name"]) != `"Ada"` {
		t.Fatalf("standby row = %+v %v", got, err)
	}

	// A schema change reaches the standby with the rows that use it.
	tables := append(testkit.SchemaConfig().Namespaces[0].Tables, jlite.TableSpec{Name: "teams", PrimaryKey: []string{"id"},
		Columns: []jlite.ColumnSpec{{Name: "id", Type: "integer"}, {Name: "title", Type: "text"}}})
	_, err = owner.ChangeSchema(ctx, "project:alpha", tables)
	testkit.Check(t, err)
	res, err = owner.Write(ctx, testkit.RowWrite("team", jlite.Mutation{Operation: jlite.Insert, Table: "teams", Row: testkit.Row(map[string]string{"id": "1", "title": `"core"`})}))
	testkit.Check(t, err)
	got, err = replica.Read(ctx, jlite.ReadRequest{Namespace: "project:alpha", Table: "teams", PrimaryKey: testkit.Row(map[string]string{"id": "1"}), MinSequence: res.Sequence})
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
	if _, err = replica.ChangeSchema(ctx, "project:alpha", tables); !errors.Is(err, jlite.ErrNotOwner) {
		t.Fatalf("standby change: %v", err)
	}
}

func TestTransactionRowRejectionVotesNo(t *testing.T) {
	withTable := func(node string) jlite.Config {
		cfg := txConfig(node)
		cfg.Namespaces[0].Tables = []jlite.TableSpec{{Name: "users", Columns: []jlite.ColumnSpec{{Name: "id", Type: "integer"}}, PrimaryKey: []string{"id"}}}
		return cfg
	}
	o, _ := threeBrokers(t)
	replicatedControl(t, o, withTable("owner"))
	a := managedOpen(t, t.TempDir(), withTable("owner"), o)
	b := managedOpen(t, t.TempDir(), withTable("other"), o)
	provisionDecisions(t, a)
	left, right := txOpen(t, a), txOpen(t, b)
	insert := jlite.Mutation{Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": "1"})}
	_, err := a.Write(t.Context(), jlite.WriteRequest{Namespace: "alpha", RequestID: "first", Mutations: []jlite.Mutation{insert}})
	testkit.Check(t, err)
	batch := txBatch("never")
	batch["alpha"] = []jlite.Mutation{insert}
	d, err := left.begin(t.Context(), newXID(), batch)
	testkit.Check(t, err)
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
