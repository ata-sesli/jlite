package jlite

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestNamespacePolicies(t *testing.T) {
	cfg, err := ParseConfig([]byte(`{"nodes":["a","b"],"namespaces":[
		{"namespace":"one","owner":"a","replicas":["b"],"policy":{"read":"owner"}},
		{"namespace":"two","owner":"a","replicas":["b"]}]}`), "b")
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.ValidateRead(ReadRequest{Namespace: "one", Key: "k"}); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("standby served owner-only read: %v", err)
	}
	if err := cfg.ValidateRead(ReadRequest{Namespace: "two", Key: "k"}); err != nil {
		t.Fatal(err)
	}
	want := NamespacePolicy{Replication: "owner-standby", Read: "local", Write: "local", Recovery: "none"}
	if got := cfg.Namespaces[1].Policy; got != want {
		t.Fatalf("defaults: %+v", got)
	}
	for _, p := range []NamespacePolicy{
		{Replication: "unknown"}, {Read: "at_least"}, {Write: "replicated"}, {Recovery: "unknown"},
	} {
		cfg.Namespaces[0].Policy = p
		if !errors.Is(cfg.Validate(), ErrInvalidConfig) {
			t.Fatalf("accepted unsupported policy %+v", p)
		}
	}
}

func TestControllerResumesWorkAndPreservesIdentity(t *testing.T) {
	dir := t.TempDir()
	cfg := runtimeConfig("owner").normalized()
	// Stop after persisting the plan, before opening either database.
	c, err := openController(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if queryInt(t, c.db, "SELECT count(*) FROM namespace_work WHERE state='pending'") != 2 {
		t.Fatal("missing startup work")
	}
	if err := c.close(); err != nil {
		t.Fatal(err)
	}

	r := openTestRuntime(t, dir)
	if queryInt(t, r.controller.db, "SELECT count(*) FROM namespace_work WHERE state='opened' AND initialized=1") != 2 {
		t.Fatal("startup work not resumed")
	}
	if _, err := openController(dir, cfg); !errors.Is(err, ErrWriterBusy) {
		t.Fatalf("concurrent controller: %v", err)
	}
	if _, err := r.Write(context.Background(), testWrite()); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := openController(dir, runtimeConfig("replica")); !errors.Is(err, ErrIdentityMismatch) {
		t.Fatalf("node identity: %v", err)
	}
	bad := cfg.normalized()
	bad.Namespaces[1].Owner = "replica"
	bad.Namespaces[1].Replicas = []string{"owner"}
	if _, err := openController(dir, bad); !errors.Is(err, ErrIdentityMismatch) {
		t.Fatalf("reassigned owner: %v", err)
	}
	r = openTestRuntime(t, dir)
	if queryInt(t, r.controller.db, "SELECT revision FROM controller") != 1 {
		t.Fatal("unchanged or rejected config advanced the plan")
	}
	if s, err := r.Status("project:alpha"); err != nil || s.LocalSequence != 1 {
		t.Fatalf("owner state after restart: %+v, %v", s, err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Namespaces[0].Policy.Read = "owner"
	c, err = openController(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if queryInt(t, c.db, "SELECT revision FROM controller") != 2 {
		t.Fatal("policy change did not advance the plan")
	}
	if err := c.db.Exec("UPDATE controller SET version=99"); err != nil {
		t.Fatal(err)
	}
	if err := c.close(); err != nil {
		t.Fatal(err)
	}
	if _, err := openController(dir, cfg); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("incompatible schema: %v", err)
	}
}

func TestControllerRetriesBlockedNamespaceWithoutRecreatingLostData(t *testing.T) {
	dir := t.TempDir()

	path := filepath.Join(dir, "namespaces", "project:alpha", "main.zova")
	if err := os.MkdirAll(path, 0700); err != nil {
		t.Fatal(err)
	}
	r := openTestRuntime(t, dir)
	if queryInt(t, r.controller.db, "SELECT count(*) FROM namespace_work WHERE state='blocked' AND failure<>''") != 1 {
		t.Fatal("missing blocked operation")
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	r = openTestRuntime(t, dir)
	if queryInt(t, r.controller.db, "SELECT count(*) FROM namespace_work WHERE state='opened'") != 2 {
		t.Fatal("blocked operation did not recover")
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path, path+".saved"); err != nil {
		t.Fatal(err)
	}
	r = openTestRuntime(t, dir)
	if _, err := r.Write(context.Background(), testWrite()); !errors.Is(err, ErrIdentityMismatch) {
		t.Fatalf("missing owner database: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected replacement: %v", err)
	}
}

func TestNamespaceLayoutRejectsFlatFiles(t *testing.T) {
	dir := t.TempDir()
	legacy := filepath.Join(dir, "alpha.zova")
	if err := os.WriteFile(legacy, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if got, err := namespacePath(dir, "alpha", false); !errors.Is(err, ErrIdentityMismatch) || got != "" {
		t.Fatalf("legacy path: %q, %v", got, err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "namespaces", "alpha", "main.zova"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := namespacePath(dir, "alpha", true); !errors.Is(err, ErrIdentityMismatch) {
		t.Fatalf("ambiguous layout: %v", err)
	}
}

func TestRetryOpenIsolatedAndIdempotent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "namespaces", "project:beta", "main.zova")
	if err := os.MkdirAll(path, 0700); err != nil {
		t.Fatal(err)
	}
	r := openTestRuntime(t, dir)
	if err := r.RetryOpen("project:beta"); !errors.Is(err, ErrNodeBlocked) {
		t.Fatalf("still blocked: %v", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			_ = r.Statuses()
			if err := r.RetryOpen("project:beta"); err != nil {
				t.Error(err)
			}
			if s, err := r.Status("project:beta"); err != nil || s.Blocked != "" || s.Role != "owner" {
				t.Errorf("after retry: %+v %v", s, err)
			}
		})
	}
	wg.Wait()
	if queryInt(t, r.controller.db, "SELECT count(*) FROM namespace_work WHERE state='opened' AND failure=''") != 2 {
		t.Fatal("retry did not persist progress")
	}
	if err := r.RetryOpen("unknown"); !errors.Is(err, ErrUnknownNamespace) {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if err := r.RetryOpen("project:beta"); !errors.Is(err, ErrNodeClosed) {
		t.Fatalf("reopened during shutdown: %v", err)
	}
}

func TestControllerRejectsOldProtocol(t *testing.T) {
	dir := t.TempDir()
	cfg := localConfig().normalized()
	c, err := openController(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.db.Exec("UPDATE controller SET protocol=2"); err != nil {
		t.Fatal(err)
	}
	if err := c.close(); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenRuntime(dir, cfg, DefaultNodeOptions()); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("old controller: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "namespaces")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("created storage before version check")
	}
}
