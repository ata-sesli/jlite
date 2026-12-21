package cluster

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats-server/v2/server"
	"jlite"
	"jlite/internal/testkit"
)

func policyCluster(t *testing.T, assignments ...jlite.Assignment) func(string) *Runtime {
	t.Helper()
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	dirs := map[string]string{"owner": t.TempDir(), "replica": t.TempDir(), "other": t.TempDir()}
	return func(node string) *Runtime {
		t.Helper()
		cfg := testkit.Config()
		cfg.NodeID = node
		cfg.Namespaces = assignments
		r, err := OpenRuntime(dirs[node], cfg, o)
		testkit.Check(t, err)
		t.Cleanup(func() {
			if err := r.Close(); err != nil {
				t.Error(err)
			}
		})
		for _, s := range r.Statuses() {
			if !s.Ready {
				t.Fatalf("open %s: %+v", node, s)
			}
		}
		return r
	}
}

func TestConsistencyMixedPolicies(t *testing.T) {
	a := testkit.Config().Namespaces[0]
	a.Policy = jlite.NamespacePolicy{Read: "at_least", Write: "applied", RequiredStandbys: 1, TimeoutMS: 1500}
	b := a
	b.Namespace = "project:beta"
	b.Policy = jlite.NamespacePolicy{Write: "published"}
	open := policyCluster(t, a, b)
	owner := open("owner")
	req := testkit.Write()
	got, err := owner.Write(t.Context(), req)
	if !errors.Is(err, jlite.ErrDurabilityTimeout) || got.Sequence != 1 || got.Acknowledged != "local" || got.CommitToken == "" {
		t.Fatalf("offline applied: %+v %v", got, err)
	}
	read := jlite.ReadRequest{Namespace: req.Namespace, Key: "document", CommitToken: got.CommitToken}
	if v, err := owner.Get(read); err != nil || !v.Found {
		t.Fatalf("owner token: %+v %v", v, err)
	}
	beta := testkit.Write()
	beta.Namespace = b.Namespace
	pub, err := owner.Write(t.Context(), beta)
	testkit.Check(t, err)
	if pub.Acknowledged != "published" || pub.CommitToken == "" {
		t.Fatalf("publication: %+v", pub)
	}
	testkit.Check(t, owner.Close())
	owner = open("owner")
	standby := open("replica")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	testkit.Check(t, standby.WaitReceived(ctx, req.Namespace, got.CommitToken))
	testkit.Check(t, standby.WaitApplied(ctx, req.Namespace, got.CommitToken))
	retry, err := owner.Write(ctx, req)
	testkit.Check(t, err)
	if retry.Sequence != got.Sequence || retry.Acknowledged != "applied" {
		t.Fatalf("retry: %+v", retry)
	}
	if v, err := standby.Read(ctx, read); err != nil || !v.Found || v.AppliedSequence != 1 {
		t.Fatalf("token read: %+v %v", v, err)
	}
	for token, want := range map[string]error{"": jlite.ErrInvalidRequest, "bad": jlite.ErrInvalidRequest, pub.CommitToken: jlite.ErrObsoleteHistory} {
		read.CommitToken = token
		if _, err := standby.Read(ctx, read); !errors.Is(err, want) {
			t.Fatalf("standby %q: %v", token, err)
		}
		if _, err := owner.Read(ctx, read); !errors.Is(err, want) {
			t.Fatalf("owner %q: %v", token, err)
		}
	}
	if err := standby.WaitReceived(ctx, b.Namespace, got.CommitToken); !errors.Is(err, jlite.ErrObsoleteHistory) {
		t.Fatalf("wrong history: %v", err)
	}
	req.Mutations[0].Value = []byte("conflict")
	if _, err := owner.Write(ctx, req); !errors.Is(err, jlite.ErrRequestConflict) {
		t.Fatalf("conflict: %v", err)
	}
}

func TestConsistencyRequiredStandbys(t *testing.T) {
	a := testkit.Config().Namespaces[0]
	a.Replicas = []string{"replica", "other"}
	a.Policy = jlite.NamespacePolicy{Write: "replicated", RequiredStandbys: 2, TimeoutMS: 1700}
	open := policyCluster(t, a)
	owner := open("owner")
	open("replica")
	req := testkit.Write()
	got, err := owner.Write(t.Context(), req)
	if !errors.Is(err, jlite.ErrDurabilityTimeout) || got.Sequence != 1 || got.Acknowledged != "local" {
		t.Fatalf("one of two: %+v %v", got, err)
	}
	open("other")
	retry, err := owner.Write(t.Context(), req)
	testkit.Check(t, err)
	if retry.Acknowledged != "replicated" || retry.Sequence != got.Sequence {
		t.Fatalf("two of two %+v", retry)
	}
	st, err := owner.Status(req.Namespace)
	testkit.Check(t, err)
	if len(st.Standbys) != 2 {
		t.Fatalf("reports: %+v", st)
	}
	st.Standbys[0].Received = 0
	again, err := owner.Status(req.Namespace)
	testkit.Check(t, err)
	if again.Standbys[0].Received == 0 {
		t.Fatal("status leaked mutable reports")
	}
}

func TestConsistencyEvidence(t *testing.T) {
	s := jlite.NodeStatus{HistoryID: "h", Published: 7, SkippedThrough: 3, Standbys: []jlite.StandbyProgress{{NodeID: "a", Received: 7, Applied: 6}}}
	pos := zova.ReplicationPosition{HistoryID: "h", K: 7}
	for mode, want := range map[string]bool{"published": true, "replicated": true, "applied": false} {
		ok, err := confirmedAt(s, jlite.NamespacePolicy{Write: mode, RequiredStandbys: 1}, pos)
		if err != nil || ok != want {
			t.Fatalf("%s: %v %v", mode, ok, err)
		}
	}
	pos.K = 3
	if ok, err := confirmedAt(s, jlite.NamespacePolicy{Write: "published"}, pos); ok || !errors.Is(err, jlite.ErrPublicationGap) {
		t.Fatalf("bootstrap counted as envelope: %v", err)
	}
}

func TestConsistencyReceiptBeforeApply(t *testing.T) {
	a := testkit.Config().Namespaces[0]
	a.Policy = jlite.NamespacePolicy{Write: "replicated", RequiredStandbys: 1, TimeoutMS: 15000}
	open := policyCluster(t, a)
	owner := open("owner")
	replica := open("replica")
	n, err := replica.node(a.Namespace)
	testkit.Check(t, err)
	// The bootstrap may precede the owner's last opening commit. Catch up, so
	// the write below is the only envelope left to receive.
	first := testkit.Write()
	first.RequestID, first.Mutations[0].Key = "first", "first"
	caught, err := owner.Write(t.Context(), first)
	testkit.Check(t, err)
	testkit.Check(t, replica.WaitApplied(t.Context(), a.Namespace, caught.CommitToken))
	// Pause automated delivery and take one real native envelope to receipt.
	l := n.link
	l.cancel()
	<-l.done
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	type outcome struct {
		result jlite.WriteResult
		err    error
	}
	done := make(chan outcome, 1)
	go func() { got, err := owner.Write(ctx, testkit.Write()); done <- outcome{result: got, err: err} }()
	awaitReplication(t, owner, func(s jlite.NodeStatus) bool { return s.Published > l.number })
	stream, err := l.stream(ctx)
	testkit.Check(t, err)
	_, err = l.envelopes().ReceiveEnvelope(ctx, stream, l.cursor, l.standby, envelopeLimit)
	testkit.Check(t, err)
	testkit.Check(t, l.report(ctx))
	got := <-done
	testkit.Check(t, got.err)
	if got.result.Acknowledged != "replicated" {
		t.Fatalf("receipt: %+v", got)
	}
	testkit.Check(t, replica.WaitReceived(ctx, a.Namespace, got.result.CommitToken))
	read := jlite.ReadRequest{Namespace: a.Namespace, Key: "document", CommitToken: got.result.CommitToken}
	if _, err := replica.Get(read); !errors.Is(err, jlite.ErrNotApplied) {
		t.Fatalf("premature read %v", err)
	}
	// On restart Zova must redo the received envelope before exposing its data.
	testkit.Check(t, replica.Close())
	replica = open("replica")
	testkit.Check(t, replica.WaitApplied(ctx, a.Namespace, got.result.CommitToken))
	v, err := replica.Get(read)
	if err != nil || !v.Found {
		t.Fatalf("redo: %+v %v", v, err)
	}
}

func TestConsistencyPublishedBrokerOutage(t *testing.T) {
	options := &server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true, Username: "user", Password: "password"}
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
	options.Port = broker.Addr().(*net.TCPAddr).Port
	o := DefaultNodeOptions()
	o.Broker.URL, o.Broker.Username, o.Broker.Password = broker.ClientURL(), options.Username, options.Password
	cfg := testkit.Config()
	cfg.Namespaces[0].Policy = jlite.NamespacePolicy{Write: "published", TimeoutMS: 2000}
	owner, err := OpenRuntime(t.TempDir(), cfg, o)
	testkit.Check(t, err)
	defer owner.Close()
	broker.Shutdown()
	broker.WaitForShutdown()
	req := testkit.Write()
	res, err := owner.Write(t.Context(), req)
	if !errors.Is(err, jlite.ErrDurabilityTimeout) || res.Sequence != 1 || res.Acknowledged != "local" {
		t.Fatalf("broker offline: %+v %v", res, err)
	}
	start()
	retry, err := owner.Write(t.Context(), req)
	testkit.Check(t, err)
	if retry.Sequence != res.Sequence || retry.Acknowledged != "published" {
		t.Fatalf("retry: %+v", retry)
	}
	testkit.Check(t, owner.Close())
	// A fresh standby can recover from the broker with the owner stopped.
	cfg.NodeID = "replica"
	replica, err := OpenRuntime(t.TempDir(), cfg, o)
	testkit.Check(t, err)
	defer replica.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	v, err := replica.Read(ctx, jlite.ReadRequest{Namespace: req.Namespace, Key: "document", CommitToken: res.CommitToken})
	if err != nil || !v.Found {
		t.Fatalf("offline owner: %+v %v", v, err)
	}
}
