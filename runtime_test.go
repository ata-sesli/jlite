package jlite

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
)

func runtimeConfig(node string) Config {
	c := replicaConfig(node)
	c.Namespaces = append(c.Namespaces, Assignment{Namespace: "project:beta", Owner: "replica", Replicas: []string{"owner"}})
	return c
}

func runtimeServer(t *testing.T, cfg Config) *server.Server {
	t.Helper()
	options := &server.Options{}
	if err := options.ProcessConfigString("jetstream { sync_interval: always }"); err != nil {
		t.Fatal(err)
	}
	options.Host, options.Port = "127.0.0.1", -1
	options.JetStream, options.StoreDir = true, t.TempDir()
	options.NoLog, options.NoSigs = true, true
	for _, node := range cfg.Nodes {
		cfg.NodeID = node
		p, err := NodePermissions(cfg)
		if err != nil {
			t.Fatal(err)
		}
		options.Users = append(options.Users, &server.User{Username: node, Password: "test-" + node, Permissions: &server.Permissions{Publish: &server.SubjectPermission{Allow: p.Publish}, Subscribe: &server.SubjectPermission{Allow: p.Subscribe}}})
	}
	s, err := server.NewServer(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	go s.Start()
	if !s.ReadyForConnections(5 * time.Second) {
		t.Fatal("server not ready")
	}
	return s
}

func openTestRuntime(t *testing.T, dir, url, node string) *Runtime {
	t.Helper()
	r, err := OpenRuntime(dir, runtimeConfig(node), testNodeOptions(url, node))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

func TestRuntimeRoutesNamespacesAndReadsAtSequence(t *testing.T) {
	s := runtimeServer(t, runtimeConfig("owner"))
	a := openTestRuntime(t, t.TempDir(), s.ClientURL(), "owner")
	b := openTestRuntime(t, t.TempDir(), s.ClientURL(), "replica")
	if got := a.Namespaces(); len(got) != 2 || got[0] != "project:alpha" || got[1] != "project:beta" {
		t.Fatalf("hosted namespaces: %v", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Each node owns one namespace and replicates the other.
	for _, tc := range []struct {
		owner, replica *Runtime
		namespace      string
	}{{a, b, "project:alpha"}, {b, a, "project:beta"}} {
		req := testWrite()
		req.Namespace, req.Value = tc.namespace, []byte(tc.namespace)
		if _, err := tc.replica.Write(ctx, req); !errors.Is(err, ErrNotOwner) {
			t.Fatalf("%s replica write: %v", tc.namespace, err)
		}
		written, err := tc.owner.Write(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		read := ReadRequest{Namespace: tc.namespace, Key: req.Key, MinSequence: written.Sequence}
		got, err := tc.replica.Read(ctx, read)
		if err != nil || !got.Found || string(got.Value) != tc.namespace || got.AppliedSequence != written.Sequence {
			t.Fatalf("%s read at sequence: %+v %v", tc.namespace, got, err)
		}
		read.MinSequence++
		if got, err := tc.replica.Get(read); !errors.Is(err, ErrNotApplied) || got.AppliedSequence != written.Sequence || got.Found {
			t.Fatalf("%s read ahead: %+v %v", tc.namespace, got, err)
		}
		short, stop := context.WithTimeout(ctx, 30*time.Millisecond)
		_, err = tc.owner.Read(short, read)
		stop()
		if !errors.Is(err, ErrNotApplied) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("%s bounded wait: %v", tc.namespace, err)
		}
	}
	if _, err := a.Get(ReadRequest{Namespace: "project:missing", Key: "document"}); !errors.Is(err, ErrUnknownNamespace) {
		t.Fatalf("unknown namespace: %v", err)
	}
	other := openTestRuntime(t, t.TempDir(), s.ClientURL(), "other")
	if _, err := other.Get(ReadRequest{Namespace: "project:beta", Key: "document"}); !errors.Is(err, ErrNotAssigned) {
		t.Fatalf("unhosted namespace: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	for _, st := range a.Statuses() {
		if !st.Closing || st.Ready {
			t.Fatalf("status after close: %+v", st)
		}
	}
}

func TestRuntimeIsolatesNamespaceThatFailsToOpen(t *testing.T) {
	dir := t.TempDir()
	// A directory in place of the database file makes only this namespace fail.
	if err := os.Mkdir(filepath.Join(dir, "project:beta.zova"), 0700); err != nil {
		t.Fatal(err)
	}
	r := openTestRuntime(t, dir, "nats://127.0.0.1:1", "owner")
	if _, err := r.Write(context.Background(), testWrite()); err != nil {
		t.Fatalf("healthy namespace: %v", err)
	}
	if _, err := r.Get(ReadRequest{Namespace: "project:beta", Key: "document"}); !errors.Is(err, ErrNodeBlocked) {
		t.Fatalf("failed namespace read: %v", err)
	}
	statuses := r.Statuses()
	if len(statuses) != 2 || statuses[0].Blocked != "" || statuses[0].LocalSequence != 1 || statuses[1].Namespace != "project:beta" || statuses[1].Blocked == "" || statuses[1].Ready {
		t.Fatalf("statuses: %+v", statuses)
	}
	// A reader waiting for a position that never arrives is released by Close.
	waiting := make(chan error, 1)
	go func() {
		_, err := r.Read(context.Background(), ReadRequest{Namespace: "project:alpha", Key: "document", MinSequence: 99})
		waiting <- err
	}()
	time.Sleep(50 * time.Millisecond)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-waiting:
		if !errors.Is(err, ErrNodeClosed) {
			t.Fatalf("waiting read after close: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("waiting read was not released")
	}
}
