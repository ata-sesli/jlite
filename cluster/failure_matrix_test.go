package cluster

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"jlite"
	"jlite/internal/testkit"
	"jlite/internal/transfer"
)

// restartableBroker starts a broker that restart stops and starts again on
// the same port, with its store or, when lose is set, an empty one.
func restartableBroker(t *testing.T) (o NodeOptions, restart func(lose bool)) {
	t.Helper()
	options := &server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true, Username: "test", Password: "password"}
	var s *server.Server
	start := func() {
		t.Helper()
		var err error
		s, err = server.NewServer(options)
		testkit.Check(t, err)
		go s.Start()
		running := s
		t.Cleanup(func() { running.Shutdown(); running.WaitForShutdown() })
		if !s.ReadyForConnections(5 * time.Second) {
			t.Fatal("broker startup")
		}
	}
	start()
	options.Port = s.Addr().(*net.TCPAddr).Port
	o = DefaultNodeOptions()
	o.Broker.URL, o.Broker.Username, o.Broker.Password = s.ClientURL(), "test", "password"
	o.RefreshBytes = 1
	return o, func(lose bool) {
		t.Helper()
		s.Shutdown()
		s.WaitForShutdown()
		if lose {
			options.StoreDir = t.TempDir()
		}
		start()
	}
}

// An envelope that reaches the stream ahead of its turn is never applied.
// The owner finds it where its next frame belongs, deletes the stream and
// rebuilds it from a fresh export, which the standby installs.
func TestFailureOutOfOrderEnvelope(t *testing.T) {
	o, open := recoveryCluster(t)
	owner := open("owner")
	replica := open("replica")
	ctx := t.Context()
	first := putKey(t, ctx, owner, "a", "1")
	s := awaitReplication(t, owner, func(s jlite.NodeStatus) bool {
		return s.Ready && s.LocalSequence >= first.Sequence && s.Published == s.HistoryHead
	})
	awaitReplication(t, replica, func(r jlite.NodeStatus) bool { return r.Applied >= s.Published })

	// Envelope Published+2 arrives where Published+1 belongs.
	id := transfer.ID{Namespace: s.Namespace, Owner: "owner", History: s.HistoryID, Epoch: jlite.OwnershipEpoch, Number: s.Published + 2}
	nc, js, err := id.Connect(testkit.Config(), o.Broker)
	testkit.Check(t, err)
	defer nc.Close()
	for _, frame := range testFrames(t, id, []byte("ahead of its turn")) {
		_, err = js.Publish(ctx, id.Subject(), frame)
		testkit.Check(t, err)
	}
	stray, err := js.Stream(ctx, id.StreamName())
	testkit.Check(t, err)
	second := putKey(t, ctx, owner, "b", "2")
	awaitReplication(t, replica, func(r jlite.NodeStatus) bool {
		return r.LocalSequence >= second.Sequence && r.HistoryID == s.HistoryID && r.LastError == "" && r.BootstrapCut > s.BootstrapCut
	})
	rebuilt, err := js.Stream(ctx, id.StreamName())
	testkit.Check(t, err)
	if rebuilt.CachedInfo().Created.Equal(stray.CachedInfo().Created) {
		t.Fatal("the stream holding the foreign message survived")
	}
	for key, value := range map[string]string{"a": "1", "b": "2"} {
		got, err := replica.Read(ctx, jlite.ReadRequest{Namespace: s.Namespace, Key: key, MinSequence: second.Sequence})
		if err != nil || string(got.Value) != value {
			t.Fatalf("replica %s: %+v %v", key, got, err)
		}
	}
	awaitReplication(t, owner, func(o jlite.NodeStatus) bool { return o.LastError == "" && o.Published == o.HistoryHead })
}

// The owner restarts while its tracking consumer has expired and the reset
// is not yet published. The restarted publisher finds the expiry in Zova's
// durable consumer state and resets subscribers exactly once; a durable
// subscription resumes on the restarted owner and follows new changes.
func TestFailureExpiredTrackingConsumerAcrossRestart(t *testing.T) {
	o, _ := recoveryCluster(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	cfg := func(node string) jlite.Config {
		c := trackedConfig(node)
		c.Namespaces[0].Tracking = []jlite.TrackingSpec{{MaxKeys: 4}}
		return c
	}
	dir := t.TempDir()
	owner := managedOpen(t, dir, cfg("owner"), o)
	managedOpen(t, t.TempDir(), cfg("replica"), o)
	testkit.Check(t, owner.ProvisionChanges(ctx, jlite.ChangeStreamOptions{}))
	name := jlite.SubscribeOptions{Namespace: testkit.Write().Namespace, Name: "mirror"}
	sub, err := owner.Subscribe(ctx, name)
	testkit.Check(t, err)
	m := mirror(t, sub)
	m.owner = owner
	m.until(ctx, func() bool { return m.resets == 1 })
	putKey(t, ctx, owner, "first", "1")
	m.until(ctx, m.has("first", "1"))

	changesPaused.Store(true)
	t.Cleanup(func() { changesPaused.Store(false) })
	for i := range 12 {
		putKey(t, ctx, owner, fmt.Sprintf("held-%d", i), "x")
	}
	awaitTracking(t, ctx, owner, func(p []jlite.TrackingProgress) bool { return len(p) == 1 && p[0].Expired == "key_budget" })
	testkit.Check(t, owner.Close())

	owner = managedOpen(t, dir, cfg("owner"), o)
	awaitReplication(t, owner, func(s jlite.NodeStatus) bool { return s.Ready && s.Role == "owner" })
	changesPaused.Store(false)
	sub, err = owner.Subscribe(ctx, name)
	testkit.Check(t, err)
	m.sub, m.owner = sub, owner
	m.until(ctx, func() bool { return m.resets == 2 })
	putKey(t, ctx, owner, "after", "1")
	m.until(ctx, m.has("after", "1"))
	if m.resets != 2 {
		t.Fatalf("resets: %d", m.resets)
	}
	awaitTracking(t, ctx, owner, func(p []jlite.TrackingProgress) bool {
		return len(p) == 1 && p[0].Expired == "" && p[0].Published == p[0].Head && p[0].Acknowledged == p[0].Head
	})
}

// The broker loses every stream: envelopes, bootstrap and acknowledgements.
// The owner keeps committing, rebuilds replication from a fresh export, and
// the standby reinstalls from it on the same history.
func TestFailureBrokerDataLoss(t *testing.T) {
	o, restart := restartableBroker(t)
	open := func(node string) *Runtime {
		c := testkit.Config()
		c.NodeID = node
		return managedOpen(t, t.TempDir(), c, o)
	}
	owner := open("owner")
	replica := open("replica")
	ctx := t.Context()
	first := putKey(t, ctx, owner, "a", "1")
	s := awaitReplication(t, owner, func(s jlite.NodeStatus) bool {
		return s.Ready && s.LocalSequence >= first.Sequence && s.Published == s.HistoryHead
	})
	awaitReplication(t, replica, func(r jlite.NodeStatus) bool { return r.Applied >= s.Published })

	restart(true)
	second := putKey(t, ctx, owner, "b", "2")
	awaitReplication(t, replica, func(r jlite.NodeStatus) bool {
		return r.LocalSequence >= second.Sequence && r.HistoryID == s.HistoryID && r.LastError == ""
	})
	for key, value := range map[string]string{"a": "1", "b": "2"} {
		got, err := replica.Read(ctx, jlite.ReadRequest{Namespace: s.Namespace, Key: key, MinSequence: second.Sequence})
		if err != nil || string(got.Value) != value {
			t.Fatalf("replica %s: %+v %v", key, got, err)
		}
	}
	awaitReplication(t, owner, func(o jlite.NodeStatus) bool {
		return o.LastError == "" && o.Published == o.HistoryHead && o.BootstrapCut > s.BootstrapCut
	})
}

// Losing the broker's data also loses the control stream of a managed
// cluster. Authority can no longer be verified, so the owner refuses writes
// and commits nothing until an operator restores the control stream.
func TestFailureManagedBrokerDataLoss(t *testing.T) {
	o, restart := restartableBroker(t)
	owner := managedOpen(t, t.TempDir(), managedConfig("owner"), o)
	replica := managedOpen(t, t.TempDir(), managedConfig("replica"), o)
	ctx := t.Context()
	first := putKey(t, ctx, owner, "a", "1")
	s := awaitReplication(t, owner, func(s jlite.NodeStatus) bool {
		return s.Ready && s.LocalSequence >= first.Sequence && s.Published == s.HistoryHead
	})
	awaitReplication(t, replica, func(r jlite.NodeStatus) bool { return r.Applied >= s.Published })

	restart(true)
	for i := range 20 {
		write, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, err := owner.Write(write, jlite.WriteRequest{RequestID: fmt.Sprint("lost-", i), Namespace: s.Namespace,
			Mutations: []jlite.Mutation{{Operation: jlite.Put, Key: "b", Value: []byte("2")}}})
		cancel()
		if err == nil {
			t.Fatalf("write %d accepted without a control stream", i)
		}
		time.Sleep(100 * time.Millisecond)
	}
	got, err := owner.Status(s.Namespace)
	testkit.Check(t, err)
	if got.LocalSequence != s.LocalSequence {
		t.Fatalf("owner committed without a control stream: %+v", got)
	}
}

// The owner's filesystem fills up under writes (JLITE_FULL_DISK names a small
// dedicated filesystem of 128 MiB, such as a tmpfs mounted into the test
// container). The failing write is refused, the writer fails stop, and no acknowledged write
// is lost. Once space is freed, a reopened owner accepts writes again and the
// standby catches up; the owner's refresh export needs room for a full copy
// of the namespace.
func TestFailureDiskExhaustion(t *testing.T) {
	full := os.Getenv("JLITE_FULL_DISK")
	if full == "" {
		t.Skip("JLITE_FULL_DISK names a small dedicated filesystem")
	}
	dir, err := os.MkdirTemp(full, "owner")
	testkit.Check(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	o, open := recoveryCluster(t)
	replica := open("replica")
	cfg := testkit.Config()
	cfg.NodeID = "owner"
	owner, err := OpenRuntime(dir, cfg, o)
	testkit.Check(t, err)
	// The replica opened before the owner's bootstrap existed and retries.
	awaitReplication(t, replica, func(s jlite.NodeStatus) bool { return s.Role == "standby" })
	ctx := t.Context()
	ns := testkit.Write().Namespace
	ballast := filepath.Join(full, "ballast")
	testkit.Check(t, os.WriteFile(ballast, make([]byte, 96<<20), 0o600))
	t.Cleanup(func() { os.Remove(ballast) })
	put := func(id, key string, value []byte) (jlite.WriteResult, error) {
		w, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		return owner.Write(w, jlite.WriteRequest{RequestID: id, Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.Put, Key: key, Value: value}}})
	}

	value := make([]byte, 60<<10)
	acked := 0
	for ; ; acked++ {
		if acked == 10000 {
			t.Fatal("the filesystem never filled")
		}
		res, err := put(fmt.Sprint("fill-", acked), fmt.Sprint("k", acked), value)
		if err != nil {
			if res.Sequence != 0 || res.CommitToken != "" {
				t.Fatalf("refused write reports a commit: %+v", res)
			}
			break
		}
		if res.Sequence != uint64(acked+1) {
			t.Fatalf("write %d: %+v", acked, res)
		}
	}
	s, err := owner.Status(ns)
	testkit.Check(t, err)
	if !strings.Contains(s.LastError+s.Blocked, "no space left") && !strings.Contains(s.LastError+s.Blocked, "disk is full") {
		t.Fatalf("status does not report the full disk: %+v", s)
	}
	// The writer fails stop: nothing commits until it is reopened, even with
	// space available again.
	testkit.Check(t, os.Remove(ballast))
	if _, err := put("freed", "freed", []byte("x")); err == nil {
		t.Fatal("failed writer accepted a write")
	}
	if err := owner.Close(); err != nil {
		t.Logf("close after the failure: %v", err)
	}

	owner, err = OpenRuntime(dir, cfg, o)
	testkit.Check(t, err)
	t.Cleanup(func() { owner.Close() })
	for i := range acked {
		g, err := owner.Get(jlite.ReadRequest{Namespace: ns, Key: fmt.Sprint("k", i)})
		if err != nil || !g.Found {
			t.Fatalf("acknowledged write %d lost: %+v %v", i, g, err)
		}
	}
	if s, err = owner.Status(ns); err != nil || s.LocalSequence != uint64(acked) {
		t.Fatalf("reopened owner: %+v %v", s, err)
	}
	after, err := put("after", "after", []byte("x"))
	testkit.Check(t, err)
	if after.Sequence != uint64(acked+1) {
		t.Fatalf("write after reopening: %+v", after)
	}
	read, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	got, err := replica.Read(read, jlite.ReadRequest{Namespace: ns, Key: "after", MinSequence: after.Sequence})
	if err != nil || string(got.Value) != "x" {
		s, _ := owner.Status(ns)
		r, _ := replica.Status(ns)
		t.Fatalf("standby: %+v %v\nowner %+v\nstandby %+v", got, err, s, r)
	}
}
