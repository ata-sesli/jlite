package jlite

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats-server/v2/server"
)

func policyCluster(t *testing.T, assignments ...Assignment) func(string) *Runtime {
	t.Helper()
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	dirs := map[string]string{"owner": t.TempDir(), "replica": t.TempDir(), "other": t.TempDir()}
	return func(node string) *Runtime {
		t.Helper()
		cfg := testConfig()
		cfg.NodeID = node
		cfg.Namespaces = assignments
		r, err := OpenRuntime(dirs[node], cfg, o)
		checkNative(t, err)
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
	a := testConfig().Namespaces[0]
	a.Policy = NamespacePolicy{Read: "at_least", Write: "applied", RequiredStandbys: 1, TimeoutMS: 1500}
	b := a
	b.Namespace = "project:beta"
	b.Policy = NamespacePolicy{Write: "published"}
	open := policyCluster(t, a, b)
	owner := open("owner")
	req := testWrite()
	got, err := owner.Write(t.Context(), req)
	if !errors.Is(err, ErrDurabilityTimeout) || got.Sequence != 1 || got.Acknowledged != "local" || got.CommitToken == "" {
		t.Fatalf("offline applied: %+v %v", got, err)
	}
	read := ReadRequest{Namespace: req.Namespace, Key: "document", CommitToken: got.CommitToken}
	if v, err := owner.Get(read); err != nil || !v.Found {
		t.Fatalf("owner token: %+v %v", v, err)
	}
	beta := testWrite()
	beta.Namespace = b.Namespace
	pub, err := owner.Write(t.Context(), beta)
	checkNative(t, err)
	if pub.Acknowledged != "published" || pub.CommitToken == "" {
		t.Fatalf("publication: %+v", pub)
	}
	checkNative(t, owner.Close())
	owner = open("owner")
	standby := open("replica")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	checkNative(t, standby.WaitReceived(ctx, req.Namespace, got.CommitToken))
	checkNative(t, standby.WaitApplied(ctx, req.Namespace, got.CommitToken))
	retry, err := owner.Write(ctx, req)
	checkNative(t, err)
	if retry.Sequence != got.Sequence || retry.Acknowledged != "applied" {
		t.Fatalf("retry: %+v", retry)
	}
	if v, err := standby.Read(ctx, read); err != nil || !v.Found || v.AppliedSequence != 1 {
		t.Fatalf("token read: %+v %v", v, err)
	}
	for token, want := range map[string]error{"": ErrInvalidRequest, "bad": ErrInvalidRequest, pub.CommitToken: ErrObsoleteHistory} {
		read.CommitToken = token
		if _, err := standby.Read(ctx, read); !errors.Is(err, want) {
			t.Fatalf("standby %q: %v", token, err)
		}
		if _, err := owner.Read(ctx, read); !errors.Is(err, want) {
			t.Fatalf("owner %q: %v", token, err)
		}
	}
	if err := standby.WaitReceived(ctx, b.Namespace, got.CommitToken); !errors.Is(err, ErrObsoleteHistory) {
		t.Fatalf("wrong history: %v", err)
	}
	req.Mutations[0].Value = []byte("conflict")
	if _, err := owner.Write(ctx, req); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("conflict: %v", err)
	}
}

func TestConsistencyRequiredStandbys(t *testing.T) {
	a := testConfig().Namespaces[0]
	a.Replicas = []string{"replica", "other"}
	a.Policy = NamespacePolicy{Write: "replicated", RequiredStandbys: 2, TimeoutMS: 1700}
	open := policyCluster(t, a)
	owner := open("owner")
	open("replica")
	req := testWrite()
	got, err := owner.Write(t.Context(), req)
	if !errors.Is(err, ErrDurabilityTimeout) || got.Sequence != 1 || got.Acknowledged != "local" {
		t.Fatalf("one of two: %+v %v", got, err)
	}
	open("other")
	retry, err := owner.Write(t.Context(), req)
	checkNative(t, err)
	if retry.Acknowledged != "replicated" || retry.Sequence != got.Sequence {
		t.Fatalf("two of two %+v", retry)
	}
	st, err := owner.Status(req.Namespace)
	checkNative(t, err)
	if len(st.Standbys) != 2 {
		t.Fatalf("reports: %+v", st)
	}
	st.Standbys[0].Received = 0
	again, err := owner.Status(req.Namespace)
	checkNative(t, err)
	if again.Standbys[0].Received == 0 {
		t.Fatal("status leaked mutable reports")
	}
}

func TestConsistencyEvidence(t *testing.T) {
	s := NodeStatus{HistoryID: "h", Published: 7, SkippedThrough: 3, Standbys: []StandbyProgress{{NodeID: "a", Received: 7, Applied: 6}}}
	pos := zova.ReplicationPosition{HistoryID: "h", K: 7}
	for mode, want := range map[string]bool{"published": true, "replicated": true, "applied": false} {
		ok, err := s.confirmed(NamespacePolicy{Write: mode, RequiredStandbys: 1}, pos)
		if err != nil || ok != want {
			t.Fatalf("%s: %v %v", mode, ok, err)
		}
	}
	pos.K = 3
	if ok, err := s.confirmed(NamespacePolicy{Write: "published"}, pos); ok || !errors.Is(err, ErrPublicationGap) {
		t.Fatalf("bootstrap counted as envelope: %v", err)
	}
}

func TestConsistencyTokenFailureAfterCommit(t *testing.T) {
	// Deliberately hold off enabling native replication until after commit.
	path := filepath.Join(t.TempDir(), "main.zova")
	w, err := openWriter(path, testWrite().Namespace, testConfig(), DefaultWriterOptions(), true)
	checkNative(t, err)
	defer w.Close()
	got, err := w.Write(t.Context(), testWrite())
	if !errors.Is(err, ErrTokenUnavailable) || got.Sequence != 1 || got.CommitToken != "" {
		t.Fatalf("missing token: %+v %v", got, err)
	}
	checkNative(t, w.db.EnableReplication(zova.ReplicationOptions{Policy: zova.ReplicationPolicyBackpressure}))
	retry, err := w.Write(t.Context(), testWrite())
	checkNative(t, err)
	if retry.Sequence != 1 || retry.CommitToken == "" {
		t.Fatalf("recovery %+v", retry)
	}
}

func TestConsistencyRetryWindow(t *testing.T) {
	path := filepath.Join(t.TempDir(), "main.zova")
	w := openTestWriter(t, path, localConfig(), DefaultWriterOptions())
	req := testWrite()
	_, err := w.Write(t.Context(), req)
	checkNative(t, err)
	// Populate a full retention window without a network trip per row.
	checkNative(t, executeSQL(w.db, `WITH RECURSIVE fills(i) AS
  (SELECT 2 UNION ALL SELECT i+1 FROM fills WHERE i<?)
  INSERT INTO jlite_requests SELECT 'fill-' || i, 'test', i FROM fills`, int64(RequestWindow-1)))
	checkNative(t, executeSQL(w.db, "UPDATE jlite_state SET sequence=?", int64(RequestWindow-1)))
	last := testWrite()
	last.RequestID = "last"
	_, err = w.Write(t.Context(), last)
	checkNative(t, err)
	got, err := w.Write(t.Context(), req)
	checkNative(t, err)
	if got.Sequence != 1 {
		t.Fatalf("boundary %+v", got)
	}
	next := testWrite()
	next.RequestEpoch = 1
	next.Mutations[0].Value = []byte("new")
	_, err = w.Write(t.Context(), next)
	checkNative(t, err)
	checkNative(t, w.Close())
	w = openTestWriter(t, path, localConfig(), DefaultWriterOptions())
	if _, err = w.Write(t.Context(), req); !errors.Is(err, ErrRequestEpoch) {
		t.Fatalf("expired replay: %v", err)
	}
	older, err := w.Write(t.Context(), last)
	checkNative(t, err)
	if older.Sequence != RequestWindow {
		t.Fatalf("retained replay: %+v", older)
	}
	if n := queryInt(t, w.db, "SELECT COUNT(*) FROM jlite_requests"); n != RequestWindow {
		t.Fatalf("metadata count %d", n)
	}
	if state, err := w.State(); err != nil || state.Sequence != RequestWindow+1 {
		t.Fatalf("replayed old write: %+v %v", state, err)
	}
}

func TestConsistencyReceiptBeforeApply(t *testing.T) {
	a := testConfig().Namespaces[0]
	a.Policy = NamespacePolicy{Write: "replicated", RequiredStandbys: 1, TimeoutMS: 4000}
	open := policyCluster(t, a)
	owner := open("owner")
	replica := open("replica")
	n, err := replica.node(a.Namespace)
	checkNative(t, err)
	// Pause automated delivery and take one real native envelope to receipt.
	l := n.link
	l.cancel()
	<-l.done
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	done := make(chan writeOutcome, 1)
	go func() { got, err := owner.Write(ctx, testWrite()); done <- writeOutcome{result: got, err: err} }()
	awaitReplication(t, owner, func(s NodeStatus) bool { return s.Published > l.number })
	stream, err := l.stream(ctx)
	checkNative(t, err)
	_, err = l.envelopes().receiveEnvelope(ctx, stream, l.cursor, l.standby, envelopeLimit)
	checkNative(t, err)
	checkNative(t, l.report(ctx))
	got := <-done
	checkNative(t, got.err)
	if got.result.Acknowledged != "replicated" {
		t.Fatalf("receipt: %+v", got)
	}
	checkNative(t, replica.WaitReceived(ctx, a.Namespace, got.result.CommitToken))
	read := ReadRequest{Namespace: a.Namespace, Key: "document", CommitToken: got.result.CommitToken}
	if _, err := replica.Get(read); !errors.Is(err, ErrNotApplied) {
		t.Fatalf("premature read %v", err)
	}
	// On restart Zova must redo the received envelope before exposing its data.
	checkNative(t, replica.Close())
	replica = open("replica")
	checkNative(t, replica.WaitApplied(ctx, a.Namespace, got.result.CommitToken))
	v, err := replica.Get(read)
	if err != nil || !v.Found {
		t.Fatalf("redo: %+v %v", v, err)
	}
}

func TestConsistencyPublishedBrokerOutage(t *testing.T) {
	options := &server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true, Username: "user", Password: "password"}
	start := func() *server.Server {
		s, err := server.NewServer(options)
		checkNative(t, err)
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
	cfg := testConfig()
	cfg.Namespaces[0].Policy = NamespacePolicy{Write: "published", TimeoutMS: 2000}
	owner, err := OpenRuntime(t.TempDir(), cfg, o)
	checkNative(t, err)
	defer owner.Close()
	broker.Shutdown()
	broker.WaitForShutdown()
	req := testWrite()
	res, err := owner.Write(t.Context(), req)
	if !errors.Is(err, ErrDurabilityTimeout) || res.Sequence != 1 || res.Acknowledged != "local" {
		t.Fatalf("broker offline: %+v %v", res, err)
	}
	start()
	retry, err := owner.Write(t.Context(), req)
	checkNative(t, err)
	if retry.Sequence != res.Sequence || retry.Acknowledged != "published" {
		t.Fatalf("retry: %+v", retry)
	}
	checkNative(t, owner.Close())
	// A fresh standby can recover from the broker with the owner stopped.
	cfg.NodeID = "replica"
	replica, err := OpenRuntime(t.TempDir(), cfg, o)
	checkNative(t, err)
	defer replica.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	v, err := replica.Read(ctx, ReadRequest{Namespace: req.Namespace, Key: "document", CommitToken: res.CommitToken})
	if err != nil || !v.Found {
		t.Fatalf("offline owner: %+v %v", v, err)
	}
}

func TestConsistencyInvalidRequirements(t *testing.T) {
	for _, p := range []NamespacePolicy{
		{Write: "published", RequiredStandbys: 1}, {Write: "local", TimeoutMS: 5},
		{Write: "replicated", RequiredStandbys: 2}, {Write: "applied", RequiredStandbys: -1},
		{Write: "applied", RequiredStandbys: 1, TimeoutMS: 60001}, {Write: "published", TimeoutMS: -1},
	} {
		cfg := testConfig()
		cfg.Namespaces[0].Policy = p
		if !errors.Is(cfg.Validate(), ErrInvalidConfig) {
			t.Fatalf("allowed %+v", p)
		}
	}
	for _, p := range []NamespacePolicy{{Read: "at_least"}, {Write: "published"}, {Write: "applied", RequiredStandbys: 1}} {
		cfg := localConfig()
		cfg.Namespaces[0].Policy = p
		if !errors.Is(cfg.Validate(), ErrInvalidConfig) {
			t.Fatalf("no history: %+v", p)
		}
	}
}
