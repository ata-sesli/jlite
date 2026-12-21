package cluster

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"jlite"
	"jlite/internal/testkit"
	"jlite/internal/transfer"
)

func recoveryCluster(t *testing.T) (NodeOptions, func(string) *Runtime) {
	t.Helper()
	s, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true, Username: "test", Password: "password"})
	testkit.Check(t, err)
	go s.Start()
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	if !s.ReadyForConnections(5 * time.Second) {
		t.Fatal("broker startup")
	}
	o := DefaultNodeOptions()
	o.Broker.URL, o.Broker.Username, o.Broker.Password = s.ClientURL(), "test", "password"
	o.RefreshBytes = 1
	dirs := map[string]string{"owner": t.TempDir(), "replica": t.TempDir()}
	return o, func(node string) *Runtime {
		t.Helper()
		c := testkit.Config()
		c.NodeID = node
		r, err := OpenRuntime(dirs[node], c, o)
		testkit.Check(t, err)
		t.Cleanup(func() {
			if err := r.Close(); err != nil {
				t.Error(err)
			}
		})
		return r
	}
}

func awaitReplication(t *testing.T, r *Runtime, ok func(jlite.NodeStatus) bool) jlite.NodeStatus {
	t.Helper()
	deadline := time.Now().Add(12 * time.Second)
	for {
		s, err := r.Status(testkit.Write().Namespace)
		testkit.Check(t, err)
		if ok(s) {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("replication timed out: %+v", s)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestExpiredStandbyRebootstrap(t *testing.T) {
	_, open := recoveryCluster(t)
	owner := open("owner")
	replica := open("replica")
	ns := testkit.Write().Namespace
	before := awaitReplication(t, replica, func(s jlite.NodeStatus) bool { return s.Ready })
	awaitReplication(t, owner, func(s jlite.NodeStatus) bool {
		return testkit.QueryInt(t, owner.controller.db, "SELECT count(*) FROM standby_progress WHERE node='replica'") == 1
	})
	testkit.Check(t, replica.Close())
	for i := 1; i <= 2; i++ {
		req := testkit.Write()
		req.RequestID = fmt.Sprintf("round-%d", i)
		req.Mutations[0].Value = []byte(req.RequestID)
		_, err := owner.Write(t.Context(), req)
		testkit.Check(t, err)
		previous := before.BootstrapCut
		before = awaitReplication(t, owner, func(s jlite.NodeStatus) bool { return s.BootstrapCut > previous })
		t.Logf("standby offline through bootstrap cut %d", before.BootstrapCut)
		testkit.Check(t, owner.Close())
		owner = open("owner")
	}
	replica = open("replica")
	st := awaitReplication(t, replica, func(s jlite.NodeStatus) bool { return s.Ready && s.BootstrapCut == before.BootstrapCut })
	if st.HistoryID != before.HistoryID {
		t.Fatalf("history changed %+v", st)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	got, err := replica.Read(ctx, jlite.ReadRequest{Namespace: ns, Key: "document", MinSequence: 2})
	testkit.Check(t, err)
	if string(got.Value) != "round-2" {
		t.Fatalf("reseed: %+v", got)
	}
	req := testkit.Write()
	req.RequestID = "tail"
	res, err := owner.Write(ctx, req)
	testkit.Check(t, err)
	_, err = replica.Read(ctx, jlite.ReadRequest{Namespace: ns, Key: "document", MinSequence: res.Sequence})
	testkit.Check(t, err)
}

func TestLostEnvelopeStream(t *testing.T) {
	o, open := recoveryCluster(t)
	owner := open("owner")
	replica := open("replica")
	status := awaitReplication(t, owner, func(s jlite.NodeStatus) bool { return s.Ready })
	id := transfer.ID{Namespace: status.Namespace, Owner: "owner", History: status.HistoryID, Epoch: jlite.OwnershipEpoch, Number: 1}
	nc, js, err := id.Connect(testkit.Config(), o.Broker)
	testkit.Check(t, err)
	defer nc.Close()
	testkit.Check(t, js.DeleteStream(t.Context(), id.StreamName()))
	req := testkit.Write()
	res, err := owner.Write(t.Context(), req)
	testkit.Check(t, err)
	awaitReplication(t, owner, func(s jlite.NodeStatus) bool { return s.BootstrapCut > status.BootstrapCut })
	awaitReplication(t, replica, func(s jlite.NodeStatus) bool {
		return s.LocalSequence >= res.Sequence && s.HistoryID == status.HistoryID
	})
	testkit.Check(t, owner.Close())
	owner = open("owner")
	awaitReplication(t, owner, func(s jlite.NodeStatus) bool { return s.Ready })
}

func TestRecoveryInterruptedRefresh(t *testing.T) {
	o, open := recoveryCluster(t)
	replica := open("replica")
	if s, err := replica.Status(testkit.Write().Namespace); err != nil || s.Blocked == "" {
		t.Fatalf("standby without bootstrap %+v %v", s, err)
	}
	dir := t.TempDir()
	kill := startFailureProcess(t, failureProcess{Mode: "refresh", Broker: o.Broker.URL, Path: dir})
	kill()
	owner, err := OpenRuntime(dir, testkit.Config(), o)
	testkit.Check(t, err)
	defer owner.Close()
	awaitReplication(t, owner, func(s jlite.NodeStatus) bool {
		return s.Ready && s.BootstrapCut >= 2 && testkit.QueryInt(t, owner.controller.db, "SELECT count(*) FROM bootstrap_refresh") == 0
	})
	awaitReplication(t, replica, func(s jlite.NodeStatus) bool { return s.Ready && s.LocalSequence == 7 })
	req := testkit.Write()
	got, err := owner.Write(t.Context(), req)
	testkit.Check(t, err)
	if got.Sequence != 1 {
		t.Fatalf("lost idempotency: %+v", got)
	}
}

func TestRecoveryAckValidation(t *testing.T) {
	_, open := recoveryCluster(t)
	owner := open("owner")
	n, err := owner.node(testkit.Write().Namespace)
	testkit.Check(t, err)
	l := n.link
	l.cancel()
	<-l.done
	a := standbyAck{Node: "replica", History: l.binding.History, Database: l.binding.Database, Created: l.binding.Created, Epoch: jlite.OwnershipEpoch, Received: l.number, Applied: l.number}
	for _, edit := range []func(*standbyAck){
		func(b *standbyAck) { b.Node = "other" },
		func(b *standbyAck) { b.History = "other" },
		func(b *standbyAck) { b.Epoch++ },
		func(b *standbyAck) { b.Created = "different" },
		func(b *standbyAck) { b.Database = "different" },
		func(b *standbyAck) { b.Applied++ },
		func(b *standbyAck) { b.Received++ },
	} {
		bad := a
		edit(&bad)
		if err := l.acceptAck(n.writer, "replica", bad); !errors.Is(err, jlite.ErrIdentityMismatch) {
			t.Fatalf("accepted invalid ack %+v: %v", bad, err)
		}
	}
	if got := testkit.QueryInt(t, l.ctl.db, "SELECT count(*) FROM standby_progress"); got != 0 {
		t.Fatalf("unexpected progress: %d", got)
	}
	testkit.Check(t, l.acceptAck(n.writer, "replica", a))
	testkit.Check(t, l.acceptAck(n.writer, "replica", a))
	older := a
	older.Applied = 0
	testkit.Check(t, l.acceptAck(n.writer, "replica", older))
	if l.acks["replica"] != a {
		t.Fatal("acknowledgement regressed")
	}
}

func TestRecoveryLiveWritesAndProducerRestart(t *testing.T) {
	_, open := recoveryCluster(t)
	owner := open("owner")
	replica := open("replica")
	req := testkit.Write()
	n, err := owner.node(req.Namespace)
	testkit.Check(t, err)
	// Simulate a producer loop exiting without shutting down its owner.
	producer := n.link.producer
	producer.producer.Stop()
	<-producer.done
	before, err := owner.Status(req.Namespace)
	testkit.Check(t, err)
	var seq uint64
	deadline := time.Now().Add(10 * time.Second)
	for {
		req.RequestID = fmt.Sprintf("live-%d", seq)
		got, err := owner.Write(t.Context(), req)
		testkit.Check(t, err)
		if got.Sequence != seq+1 {
			t.Fatalf("write sequence %+v", got)
		}
		seq = got.Sequence
		s, err := owner.Status(req.Namespace)
		testkit.Check(t, err)
		if s.BootstrapCut > before.BootstrapCut {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no refresh while writing: %+v", s)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Logf("committed %d writes through producer restart and refresh", seq)
	awaitReplication(t, replica, func(s jlite.NodeStatus) bool { return s.LocalSequence == seq })
}
