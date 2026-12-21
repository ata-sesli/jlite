package cluster

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"jlite"
	"jlite/internal/testkit"
	"jlite/internal/transfer"
)

func TestRuntimeNativeStandbys(t *testing.T) {
	options := &server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true, Username: "test", Password: "password"}
	start := func() *server.Server {
		s, err := server.NewServer(options)
		testkit.Check(t, err)
		go s.Start()
		t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
		if !s.ReadyForConnections(5 * time.Second) {
			t.Fatal("broker startup")
		}
		return s
	}
	broker := start()
	o := DefaultNodeOptions()
	o.Broker.URL = broker.ClientURL()
	o.Broker.Username, o.Broker.Password = options.Username, options.Password
	cfg := testkit.Config()
	cfg.Namespaces[0].Replicas = []string{"replica", "other"}
	dirs := map[string]string{"owner": t.TempDir(), "replica": t.TempDir(), "other": t.TempDir()}
	ns := cfg.Namespaces[0].Namespace
	open := func(node string) *Runtime {
		t.Helper()
		cfg.NodeID = node
		r, err := OpenRuntime(dirs[node], cfg, o)
		testkit.Check(t, err)
		t.Cleanup(func() {
			if err := r.Close(); err != nil {
				t.Error(err)
			}
		})
		status, err := r.Status(ns)
		testkit.Check(t, err)
		if !status.Ready {
			t.Fatalf("%s open: %+v", node, status)
		}
		return r
	}
	owner := open("owner")
	replica := open("replica")
	// A standby forwards writes to the owner; retrying the same request on
	// the owner returns the forwarded commit.
	forwarded := testkit.Write()
	forwarded.RequestID, forwarded.Mutations[0].Value = "first", []byte("first")
	if res, err := replica.Write(t.Context(), forwarded); err != nil || res.Sequence != 1 {
		t.Fatalf("forwarded standby write: %+v %v", res, err)
	}
	write := func(value string) uint64 {
		req := testkit.Write()
		req.RequestID = value
		req.Mutations[0].Value = []byte(value)
		res, err := owner.Write(t.Context(), req)
		testkit.Check(t, err)
		return res.Sequence
	}
	read := func(r *Runtime, seq uint64, value string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		got, err := r.Read(ctx, jlite.ReadRequest{Namespace: ns, Key: "document", MinSequence: seq})
		if err != nil || !got.Found || string(got.Value) != value {
			t.Fatalf("read %+v: %v, owner %+v replica %+v", got, err, owner.Statuses(), r.Statuses())
		}
	}
	read(replica, write("first"), "first")
	other := open("other")
	read(other, 1, "first")
	testkit.Check(t, replica.Close())
	testkit.Check(t, owner.Close())
	owner = open("owner")
	seq := write("second")
	replica = open("replica")
	read(replica, seq, "second")
	read(other, seq, "second")
	options.Port = broker.Addr().(*net.TCPAddr).Port
	broker.Shutdown()
	broker.WaitForShutdown()
	seq = write("offline")
	start()
	read(replica, seq, "offline")
	read(other, seq, "offline")
	status, err := owner.Status(ns)
	testkit.Check(t, err)
	id := transfer.ID{Namespace: ns, Owner: "owner", Epoch: jlite.OwnershipEpoch, Number: 1, History: status.HistoryID}
	nc, js, err := id.Connect(testkit.Config(), o.Broker)
	testkit.Check(t, err)
	defer nc.Close()
	testkit.Check(t, replica.Close())
	testkit.Check(t, owner.Close())
	testkit.Check(t, js.DeleteStream(t.Context(), id.StreamName()))
	transferStream(t, js, id)
	for _, node := range []string{"owner", "replica"} {
		cfg.NodeID = node
		r, err := OpenRuntime(dirs[node], cfg, o)
		testkit.Check(t, err)
		defer r.Close()
		if err := r.RetryOpen(ns); !errors.Is(err, jlite.ErrStreamIdentity) {
			t.Fatalf("%s accepted replacement stream: %v", node, err)
		}
	}
}
