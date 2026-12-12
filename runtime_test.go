package jlite

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func runtimeConfig(node string) Config {
	c := localConfig()
	c.NodeID = node
	c.Namespaces = append(c.Namespaces, Assignment{Namespace: "project:beta", Owner: "owner"})
	return c
}

func openTestRuntime(t *testing.T, dir string) *Runtime {
	t.Helper()
	r, err := OpenRuntime(dir, runtimeConfig("owner"), DefaultNodeOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

func TestRuntimeRoutesNamespacesAndReadsAtSequence(t *testing.T) {
	r := openTestRuntime(t, t.TempDir())
	for _, name := range r.Namespaces() {
		req := testWrite()
		req.Namespace = name
		req.Mutations[0].Value = []byte(name)
		if _, err := r.Write(t.Context(), req); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range r.Namespaces() {
		req := ReadRequest{Namespace: name, Key: "document", MinSequence: 1}
		got, err := r.Read(t.Context(), req)
		if err != nil || string(got.Value) != name {
			t.Fatalf("%s: %+v %v", name, got, err)
		}
		req.MinSequence++
		if _, err := r.Get(req); !errors.Is(err, ErrNotApplied) {
			t.Fatal(err)
		}
	}
}

func TestRuntimeRejectsMissingBrokerBeforeCreatingStorage(t *testing.T) {
	for _, node := range []string{"owner", "replica"} {
		cfg := testConfig()
		cfg.NodeID = node
		dir := t.TempDir()
		if _, err := OpenRuntime(dir, cfg, DefaultNodeOptions()); !errors.Is(err, ErrReplicationUnavailable) {
			t.Fatalf("%s: %v", node, err)
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Fatalf("unexpected files %v %v", entries, err)
		}
	}
}

func TestRuntimeIsolatesNamespaceThatFailsToOpen(t *testing.T) {
	dir := t.TempDir()
	// A directory in place of the database file makes only this namespace fail.
	if err := os.MkdirAll(filepath.Join(dir, "namespaces", "project:beta", "main.zova"), 0700); err != nil {
		t.Fatal(err)
	}
	r := openTestRuntime(t, dir)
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
