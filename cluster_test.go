package jlite

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"
)

func managedConfig(node string) Config {
	c := testConfig().normalized()
	c.ClusterID = "east"
	c.NodeID = node
	return c
}

func TestManagedRegistration(t *testing.T) {
	o, _ := recoveryCluster(t)
	cfg := managedConfig("owner")
	dir := t.TempDir()
	join := func(dir string, cfg Config) error {
		c, err := openController(dir, cfg)
		if err != nil {
			return err
		}
		defer c.close()
		r := &Runtime{controller: c, cluster: &cluster{}, cfg: cfg, options: o}
		err = r.register(t.Context())
		if r.cluster.nc != nil {
			r.cluster.nc.Close()
		}
		return err
	}
	checkNative(t, join(dir, cfg))
	checkNative(t, join(dir, cfg))
	if err := join(t.TempDir(), cfg); !errors.Is(err, ErrIdentityMismatch) {
		t.Fatalf("duplicate identity: %v", err)
	}
	cfg.ClusterID = "west"
	for _, path := range []string{dir, t.TempDir()} {
		if err := join(path, cfg); !errors.Is(err, ErrIdentityMismatch) {
			t.Fatalf("wrong cluster: %v", err)
		}
	}
	cfg.ClusterID = ""
	if err := join(dir, cfg); !errors.Is(err, ErrIdentityMismatch) {
		t.Fatalf("static downgrade: %v", err)
	}
}

func TestManagedConditionalPlacement(t *testing.T) {
	o, _ := recoveryCluster(t)
	cfg := managedConfig("owner")
	c, err := openController(t.TempDir(), cfg)
	checkNative(t, err)
	defer c.close()
	r := &Runtime{controller: c, cluster: &cluster{}, cfg: cfg, options: o}
	ctx := t.Context()
	checkNative(t, r.register(ctx))
	defer r.cluster.nc.Close()
	s, err := r.control(ctx, false)
	checkNative(t, err)
	a := cfg.Namespaces[0]
	first, err := r.storePlacement(ctx, s, r.initialPlacement(a))
	checkNative(t, err)
	a.Replicas = []string{"other"}
	update := first
	update.Assignment = a
	next, err := r.storePlacement(ctx, s, update)
	checkNative(t, err)
	if next.Revision <= first.Revision {
		t.Fatal("no revision advance")
	}
	if _, err = r.storePlacement(ctx, s, first); !errors.Is(err, ErrPlacementConflict) {
		t.Fatalf("stale CAS: %v", err)
	}
	next.Owner = "replica"
	if _, err = r.storePlacement(ctx, s, next); !errors.Is(err, ErrIdentityMismatch) {
		t.Fatalf("owner transfer: %v", err)
	}
	got, err := r.Placement(ctx, a.Namespace)
	checkNative(t, err)
	if got.Revision != next.Revision || got.Owner != "owner" || got.Replicas[0] != "other" {
		t.Fatalf("authority changed: %+v", got)
	}
}

func managedOpen(t *testing.T, dir string, cfg Config, o NodeOptions) *Runtime {
	t.Helper()
	r, err := OpenRuntime(dir, cfg, o)
	checkNative(t, err)
	t.Cleanup(func() {
		if e := r.Close(); e != nil {
			t.Error(e)
		}
	})
	return r
}

func TestManagedReconcile(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	dir := t.TempDir()
	standby := managedOpen(t, t.TempDir(), managedConfig("replica"), o)
	if len(standby.Namespaces()) != 0 {
		t.Fatal("standby trusted seed")
	}
	owner := managedOpen(t, dir, managedConfig("owner"), o)
	ctx := t.Context()
	ns := testWrite().Namespace
	initial, err := owner.Placement(ctx, ns)
	checkNative(t, err)
	checkNative(t, standby.RetryOpen(ns))
	got, err := owner.Write(ctx, testWrite())
	checkNative(t, err)
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	checkNative(t, standby.WaitApplied(wait, ns, got.CommitToken))
	checkNative(t, owner.Close())
	owner = managedOpen(t, dir, managedConfig("owner"), o)
	status, err := owner.Status(ns)
	checkNative(t, err)
	if !status.Ready || status.AssignmentRevision != initial.Revision || status.LocalSequence != 1 {
		t.Fatalf("restart: %+v", status)
	}
}

func TestManagedStandbyChanges(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	cfg := managedConfig("owner")
	cfg.Namespaces[0].Replicas = nil
	owner := managedOpen(t, t.TempDir(), cfg, o)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	ns := testWrite().Namespace
	first, err := owner.Placement(ctx, ns)
	checkNative(t, err)
	before, err := owner.Write(ctx, testWrite())
	checkNative(t, err)
	if _, err = owner.AddStandby(ctx, ns, "replica", first.Revision); !errors.Is(err, ErrUnregistered) {
		t.Fatalf("unregistered: %v", err)
	}
	cfg.NodeID = "replica"
	dir := t.TempDir()
	replica := managedOpen(t, dir, cfg, o)
	if _, err = replica.AddStandby(ctx, ns, "other", first.Revision); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("standby edit: %v", err)
	}
	added, err := owner.AddStandby(ctx, ns, "replica", first.Revision)
	checkNative(t, err)
	if _, err = owner.RemoveStandby(ctx, ns, "replica", first.Revision); !errors.Is(err, ErrPlacementConflict) {
		t.Fatalf("stale revision: %v", err)
	}
	for len(replica.Namespaces()) == 0 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	checkNative(t, replica.RetryOpen(ns))
	checkNative(t, replica.WaitApplied(ctx, ns, before.CommitToken))
	awaitReplication(t, owner, func(s NodeStatus) bool { return len(s.Standbys) == 1 })
	removed, err := owner.RemoveStandby(ctx, ns, "replica", added.Revision)
	checkNative(t, err)
	// A removed standby forwards reads to the owner instead of serving its copy.
	want, err := owner.Get(ReadRequest{Namespace: ns, Key: "document"})
	checkNative(t, err)
	if got, err := replica.Get(ReadRequest{Namespace: ns, Key: "document"}); err != nil || got.AppliedSequence != want.AppliedSequence || string(got.Value) != string(want.Value) {
		t.Fatalf("removed standby read: %+v %v, owner %+v", got, err, want)
	}
	checkNative(t, replica.RetryOpen(ns))
	if len(replica.Namespaces()) != 0 {
		t.Fatal("still hosted")
	}
	if queryInt(t, owner.controller.db, "SELECT count(*) FROM standby_progress") != 0 {
		t.Fatal("stale progress")
	}
	checkNative(t, replica.Close())
	req := testWrite()
	req.RequestID = "after"
	after, err := owner.Write(ctx, req)
	checkNative(t, err)
	if after.Sequence != 2 {
		t.Fatal(after)
	}
	readded, err := owner.AddStandby(ctx, ns, "replica", removed.Revision)
	checkNative(t, err)
	replica = managedOpen(t, dir, cfg, o)
	checkNative(t, replica.WaitApplied(ctx, ns, after.CommitToken))
	status, err := replica.Status(ns)
	checkNative(t, err)
	if status.AssignmentRevision != readded.Revision || status.LocalSequence != 2 {
		t.Fatal(status)
	}
}

func TestManagedPreservePolicy(t *testing.T) {
	o, _ := recoveryCluster(t)
	cfg := managedConfig("owner")
	cfg.Namespaces[0].Policy.Write = "applied"
	cfg.Namespaces[0].Policy.RequiredStandbys = 1
	r := managedOpen(t, t.TempDir(), cfg, o)
	ctx := t.Context()
	ns := testWrite().Namespace
	p, err := r.Placement(ctx, ns)
	checkNative(t, err)
	if _, err = r.RemoveStandby(ctx, ns, "replica", p.Revision); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("weakened policy: %v", err)
	}
	s, err := r.Status(ns)
	checkNative(t, err)
	if !s.Ready || s.AssignmentRevision != p.Revision {
		t.Fatal(s)
	}
}

// Exit without closing the runtime, both before and after journaling the
// accepted revision. This also simulates a caller losing the CAS response.
func TestManagedInterruptedPlacement(t *testing.T) {
	if dir := os.Getenv("JLITE_PLACEMENT_DIR"); dir != "" {
		o := DefaultNodeOptions()
		o.Broker.URL, o.Broker.Username, o.Broker.Password = os.Getenv("JLITE_PLACEMENT_URL"), "test", "password"
		r := managedOpen(t, dir, managedConfig("owner"), o)
		r.reconcile.Lock()
		ns := testWrite().Namespace
		s, err := r.control(t.Context(), false)
		checkNative(t, err)
		p, err := r.fetchPlacement(t.Context(), s, ns)
		checkNative(t, err)
		checkNative(t, r.detach(ns))
		p.Replicas = nil
		next, err := r.storePlacement(t.Context(), s, p)
		checkNative(t, err)
		if os.Getenv("JLITE_PLACEMENT_STAGE") == "pending" {
			data, err := json.Marshal(next)
			checkNative(t, err)
			checkNative(t, r.controller.recordPending(next, string(data)))
		}
		os.Exit(27)
	}
	for _, stage := range []string{"accepted", "pending"} {
		t.Run(stage, func(t *testing.T) {
			o, _ := recoveryCluster(t)
			o.RefreshBytes = 0
			dir, other := t.TempDir(), t.TempDir()
			r := managedOpen(t, dir, managedConfig("owner"), o)
			standby := managedOpen(t, other, managedConfig("replica"), o)
			ns := testWrite().Namespace
			before, err := r.Placement(t.Context(), ns)
			checkNative(t, err)
			_, err = r.Write(t.Context(), testWrite())
			checkNative(t, err)
			awaitReplication(t, r, func(s NodeStatus) bool { return len(s.Standbys) > 0 })
			checkNative(t, standby.Close())
			checkNative(t, r.Close())
			cmd := exec.Command(os.Args[0], "-test.run=^TestManagedInterruptedPlacement$", "-test.timeout=20s")
			cmd.Env = append(os.Environ(), "JLITE_PLACEMENT_DIR="+dir, "JLITE_PLACEMENT_URL="+o.Broker.URL, "JLITE_PLACEMENT_STAGE="+stage)
			out, err := cmd.CombinedOutput()
			if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 27 {
				t.Fatalf("child: %s %v", out, err)
			}
			r = managedOpen(t, dir, managedConfig("owner"), o)
			standby = managedOpen(t, other, managedConfig("replica"), o)
			now, err := r.Placement(t.Context(), ns)
			checkNative(t, err)
			st, err := r.Status(ns)
			checkNative(t, err)
			if !st.Ready || st.LocalSequence != 1 || st.AssignmentRevision != now.Revision || now.Revision <= before.Revision || len(now.Replicas) != 0 || len(standby.Namespaces()) != 0 {
				t.Fatalf("recovered: %+v %+v", st, now)
			}
			for node, state := range map[*Runtime]string{r: "active", standby: "removed"} {
				rev, _, got, err := node.controller.checkpoint(ns)
				checkNative(t, err)
				if rev != now.Revision || got != state {
					t.Fatalf("checkpoint %d %s", rev, got)
				}
			}
			if queryInt(t, r.controller.db, "SELECT count(*) FROM standby_progress") != 0 {
				t.Fatal("native registration still tracked")
			}
		})
	}
}

func TestManagedAuthorityLoss(t *testing.T) {
	o, _ := recoveryCluster(t)
	dir := t.TempDir()
	cfg := managedConfig("owner")
	r := managedOpen(t, dir, cfg, o)
	ctx := t.Context()
	checkNative(t, r.cluster.js.DeleteStream(ctx, controlName))
	if _, err := r.Write(ctx, testWrite()); err == nil {
		t.Fatal("cached assignment authorized a write")
	}
	checkNative(t, r.Close())
	if next, err := OpenRuntime(dir, cfg, o); err == nil {
		next.Close()
		t.Fatal("recreated lost authority")
	}
	managedOpen(t, t.TempDir(), managedConfig("other"), o)
	if next, err := OpenRuntime(dir, cfg, o); !errors.Is(err, ErrStreamIdentity) {
		if next != nil {
			next.Close()
		}
		t.Fatalf("accepted replacement: %v", err)
	}
}

func TestManagedInterruptedRetirement(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	cfg := managedConfig("owner")
	cfg.Namespaces[0].Replicas = nil
	dir := t.TempDir()
	r := managedOpen(t, dir, cfg, o)
	ns := testWrite().Namespace
	s, err := r.Status(ns)
	checkNative(t, err)
	// The native registration may never have started, or already have been
	// forgotten, when an interruption leaves the controller key behind.
	checkNative(t, executeSQL(r.controller.db, "INSERT INTO standby_progress VALUES(?,?,?,0,0)", ns, "replica", s.HistoryID))
	checkNative(t, r.Close())
	r = managedOpen(t, dir, cfg, o)
	s, err = r.Status(ns)
	checkNative(t, err)
	if !s.Ready || queryInt(t, r.controller.db, "SELECT count(*) FROM standby_progress") != 0 {
		t.Fatalf("retirement failed: %+v", s)
	}
}
