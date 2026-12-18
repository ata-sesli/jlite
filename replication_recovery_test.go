package jlite

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats-server/v2/server"
)

func recoveryCluster(t *testing.T) (NodeOptions, func(string) *Runtime) {
	t.Helper()
	s, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true, Username: "test", Password: "password"})
	checkNative(t, err)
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
		c := testConfig()
		c.NodeID = node
		r, err := OpenRuntime(dirs[node], c, o)
		checkNative(t, err)
		t.Cleanup(func() {
			if err := r.Close(); err != nil {
				t.Error(err)
			}
		})
		return r
	}
}

func awaitReplication(t *testing.T, r *Runtime, ok func(NodeStatus) bool) NodeStatus {
	t.Helper()
	deadline := time.Now().Add(12 * time.Second)
	for {
		s, err := r.Status(testWrite().Namespace)
		checkNative(t, err)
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
	ns := testWrite().Namespace
	before := awaitReplication(t, replica, func(s NodeStatus) bool { return s.Ready })
	awaitReplication(t, owner, func(s NodeStatus) bool {
		return queryInt(t, owner.controller.db, "SELECT count(*) FROM standby_progress WHERE node='replica'") == 1
	})
	checkNative(t, replica.Close())
	for i := 1; i <= 2; i++ {
		req := testWrite()
		req.RequestID = fmt.Sprintf("round-%d", i)
		req.Mutations[0].Value = []byte(req.RequestID)
		_, err := owner.Write(t.Context(), req)
		checkNative(t, err)
		previous := before.BootstrapCut
		before = awaitReplication(t, owner, func(s NodeStatus) bool { return s.BootstrapCut > previous })
		t.Logf("standby offline through bootstrap cut %d", before.BootstrapCut)
		checkNative(t, owner.Close())
		owner = open("owner")
	}
	replica = open("replica")
	st := awaitReplication(t, replica, func(s NodeStatus) bool { return s.Ready && s.BootstrapCut == before.BootstrapCut })
	if st.HistoryID != before.HistoryID {
		t.Fatalf("history changed %+v", st)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	got, err := replica.Read(ctx, ReadRequest{Namespace: ns, Key: "document", MinSequence: 2})
	checkNative(t, err)
	if string(got.Value) != "round-2" {
		t.Fatalf("reseed: %+v", got)
	}
	req := testWrite()
	req.RequestID = "tail"
	res, err := owner.Write(ctx, req)
	checkNative(t, err)
	_, err = replica.Read(ctx, ReadRequest{Namespace: ns, Key: "document", MinSequence: res.Sequence})
	checkNative(t, err)
}

func TestLostEnvelopeStream(t *testing.T) {
	o, open := recoveryCluster(t)
	owner := open("owner")
	replica := open("replica")
	status := awaitReplication(t, owner, func(s NodeStatus) bool { return s.Ready })
	id := transferID{namespace: status.Namespace, owner: "owner", history: status.HistoryID, epoch: OwnershipEpoch, number: 1}
	nc, js, err := id.connect(testConfig(), o.Broker)
	checkNative(t, err)
	defer nc.Close()
	checkNative(t, js.DeleteStream(t.Context(), id.streamName()))
	req := testWrite()
	res, err := owner.Write(t.Context(), req)
	checkNative(t, err)
	awaitReplication(t, owner, func(s NodeStatus) bool { return s.BootstrapCut > status.BootstrapCut })
	awaitReplication(t, replica, func(s NodeStatus) bool { return s.LocalSequence >= res.Sequence && s.HistoryID == status.HistoryID })
	checkNative(t, owner.Close())
	owner = open("owner")
	awaitReplication(t, owner, func(s NodeStatus) bool { return s.Ready })
}

func TestRecoveryInterruptedRefresh(t *testing.T) {
	o, open := recoveryCluster(t)
	replica := open("replica")
	if s, err := replica.Status(testWrite().Namespace); err != nil || s.Blocked == "" {
		t.Fatalf("standby without bootstrap %+v %v", s, err)
	}
	dir := t.TempDir()
	kill := startFailureProcess(t, failureProcess{Mode: "refresh", Broker: o.Broker.URL, Path: dir})
	kill()
	owner, err := OpenRuntime(dir, testConfig(), o)
	checkNative(t, err)
	defer owner.Close()
	awaitReplication(t, owner, func(s NodeStatus) bool {
		return s.Ready && s.BootstrapCut >= 2 && queryInt(t, owner.controller.db, "SELECT count(*) FROM bootstrap_refresh") == 0
	})
	awaitReplication(t, replica, func(s NodeStatus) bool { return s.Ready && s.LocalSequence == 7 })
	req := testWrite()
	got, err := owner.Write(t.Context(), req)
	checkNative(t, err)
	if got.Sequence != 1 {
		t.Fatalf("lost idempotency: %+v", got)
	}
}

func TestRecoveryBackpressureReleasesWriter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "main.zova")
	w := openTestWriter(t, path, localConfig(), DefaultWriterOptions())
	opts := zova.ReplicationOptions{Policy: zova.ReplicationPolicyBackpressure, CopyLagLimitBytes: 1}
	// Enabling replication can itself leave history adoption work to copy.
	// Install the one-byte budget only once the first write is durable.
	checkNative(t, w.db.EnableReplication(zova.ReplicationOptions{Policy: zova.ReplicationPolicyBackpressure}))
	_, err := w.Write(t.Context(), testWrite())
	checkNative(t, err)
	checkNative(t, w.db.SetReplicationOptions(opts))
	second := testWrite()
	second.RequestID = "blocked"
	_, err = w.Write(t.Context(), second)
	var ze *zova.Error
	if !errors.As(err, &ze) || ze.Status != zova.StatusReplicationBackpressure || errors.Is(err, ErrWriterFailed) {
		t.Fatalf("blocked write: %v", err)
	}
	checkNative(t, w.db.SetReplicationOptions(zova.ReplicationOptions{Policy: zova.ReplicationPolicyBackpressure}))
	result, err := w.Write(t.Context(), second)
	checkNative(t, err)
	if result.Sequence != 2 {
		t.Fatalf("retry: %+v", result)
	}
}

func TestRecoveryAckValidation(t *testing.T) {
	_, open := recoveryCluster(t)
	owner := open("owner")
	n, err := owner.node(testWrite().Namespace)
	checkNative(t, err)
	l := n.link
	l.cancel()
	<-l.done
	a := standbyAck{Node: "replica", History: l.binding.History, Database: l.binding.Database, Created: l.binding.Created, Epoch: OwnershipEpoch, Received: l.number, Applied: l.number}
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
		if err := l.acceptAck(n.writer, "replica", bad); !errors.Is(err, ErrIdentityMismatch) {
			t.Fatalf("accepted invalid ack %+v: %v", bad, err)
		}
	}
	if got := queryInt(t, l.ctl.db, "SELECT count(*) FROM standby_progress"); got != 0 {
		t.Fatalf("unexpected progress: %d", got)
	}
	checkNative(t, l.acceptAck(n.writer, "replica", a))
	checkNative(t, l.acceptAck(n.writer, "replica", a))
	older := a
	older.Applied = 0
	checkNative(t, l.acceptAck(n.writer, "replica", older))
	if l.acks["replica"] != a {
		t.Fatal("acknowledgement regressed")
	}
}

func TestRecoveryLiveWritesAndProducerRestart(t *testing.T) {
	_, open := recoveryCluster(t)
	owner := open("owner")
	replica := open("replica")
	req := testWrite()
	n, err := owner.node(req.Namespace)
	checkNative(t, err)
	// Simulate a producer loop exiting without shutting down its owner.
	producer := n.link.producer
	producer.producer.Stop()
	<-producer.done
	before, err := owner.Status(req.Namespace)
	checkNative(t, err)
	var seq uint64
	deadline := time.Now().Add(10 * time.Second)
	for {
		req.RequestID = fmt.Sprintf("live-%d", seq)
		got, err := owner.Write(t.Context(), req)
		checkNative(t, err)
		if got.Sequence != seq+1 {
			t.Fatalf("write sequence %+v", got)
		}
		seq = got.Sequence
		s, err := owner.Status(req.Namespace)
		checkNative(t, err)
		if s.BootstrapCut > before.BootstrapCut {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no refresh while writing: %+v", s)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Logf("committed %d writes through producer restart and refresh", seq)
	awaitReplication(t, replica, func(s NodeStatus) bool { return s.LocalSequence == seq })
}
