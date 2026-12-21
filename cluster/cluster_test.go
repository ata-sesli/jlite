package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
)

func managedConfig(node string) jlite.Config {
	c := testkit.Config().Normalized()
	c.ClusterID = "east"
	c.NodeID = node
	return c
}

func TestManagedRegistration(t *testing.T) {
	o, _ := recoveryCluster(t)
	cfg := managedConfig("owner")
	dir := t.TempDir()
	join := func(dir string, cfg jlite.Config) error {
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
	testkit.Check(t, join(dir, cfg))
	testkit.Check(t, join(dir, cfg))
	if err := join(t.TempDir(), cfg); !errors.Is(err, jlite.ErrIdentityMismatch) {
		t.Fatalf("duplicate identity: %v", err)
	}
	cfg.ClusterID = "west"
	for _, path := range []string{dir, t.TempDir()} {
		if err := join(path, cfg); !errors.Is(err, jlite.ErrIdentityMismatch) {
			t.Fatalf("wrong cluster: %v", err)
		}
	}
	cfg.ClusterID = ""
	if err := join(dir, cfg); !errors.Is(err, jlite.ErrIdentityMismatch) {
		t.Fatalf("static downgrade: %v", err)
	}
}

func TestManagedConditionalPlacement(t *testing.T) {
	o, _ := recoveryCluster(t)
	cfg := managedConfig("owner")
	c, err := openController(t.TempDir(), cfg)
	testkit.Check(t, err)
	defer c.close()
	r := &Runtime{controller: c, cluster: &cluster{}, cfg: cfg, options: o}
	ctx := t.Context()
	testkit.Check(t, r.register(ctx))
	defer r.cluster.nc.Close()
	s, err := r.control(ctx, false)
	testkit.Check(t, err)
	a := cfg.Namespaces[0]
	first, err := r.storePlacement(ctx, s, r.initialPlacement(a))
	testkit.Check(t, err)
	a.Replicas = []string{"other"}
	update := first
	update.Assignment = a
	next, err := r.storePlacement(ctx, s, update)
	testkit.Check(t, err)
	if next.Revision <= first.Revision {
		t.Fatal("no revision advance")
	}
	if _, err = r.storePlacement(ctx, s, first); !errors.Is(err, jlite.ErrPlacementConflict) {
		t.Fatalf("stale CAS: %v", err)
	}
	next.Owner = "replica"
	if _, err = r.storePlacement(ctx, s, next); !errors.Is(err, jlite.ErrIdentityMismatch) {
		t.Fatalf("owner transfer: %v", err)
	}
	got, err := r.Placement(ctx, a.Namespace)
	testkit.Check(t, err)
	if got.Revision != next.Revision || got.Owner != "owner" || got.Replicas[0] != "other" {
		t.Fatalf("authority changed: %+v", got)
	}
}

func managedOpen(t *testing.T, dir string, cfg jlite.Config, o NodeOptions) *Runtime {
	t.Helper()
	r, err := OpenRuntime(dir, cfg, o)
	testkit.Check(t, err)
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
	ns := testkit.Write().Namespace
	initial, err := owner.Placement(ctx, ns)
	testkit.Check(t, err)
	testkit.Check(t, standby.RetryOpen(ns))
	got, err := owner.Write(ctx, testkit.Write())
	testkit.Check(t, err)
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	testkit.Check(t, standby.WaitApplied(wait, ns, got.CommitToken))
	testkit.Check(t, owner.Close())
	owner = managedOpen(t, dir, managedConfig("owner"), o)
	status, err := owner.Status(ns)
	testkit.Check(t, err)
	if !status.Ready || status.AssignmentRevision != initial.Revision || status.LocalSequence != 1 {
		t.Fatalf("restart: %+v", status)
	}
}

// A node that placement names owner but that is still opening the namespace,
// as right after a promotion, holds requests until the node is installed
// instead of refusing them, also when the last placement it applied was its
// predecessor's terminal record.
func TestOwnerOpening(t *testing.T) {
	o, _ := recoveryCluster(t)
	cfg := managedConfig("owner")
	cfg.Namespaces[0].Replicas = nil
	r := managedOpen(t, t.TempDir(), cfg, o)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := r.Write(ctx, testkit.Write())
	testkit.Check(t, err)

	for id, offline := range map[string]error{"opening": nil, "promoted": errTerminal} {
		ownerOpening(t, ctx, r, id, offline)
	}
}

func ownerOpening(t *testing.T, ctx context.Context, r *Runtime, id string, offline error) {
	t.Helper()
	ns := testkit.Write().Namespace
	// A real open runs inside reconciliation: hold its lock, so a
	// background pass cannot open the namespace a second time meanwhile.
	r.reconcile.Lock()
	r.mu.Lock()
	n := r.nodes[ns]
	delete(r.nodes, ns)
	if offline != nil {
		r.failed[ns] = offline
	}
	r.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		req := testkit.Write()
		req.RequestID, req.Mutations[0].Key = id, id
		_, err := r.Write(ctx, req)
		done <- err
	}()
	select {
	case err := <-done:
		r.reconcile.Unlock()
		t.Fatalf("write during the open returned %v", err)
	case <-time.After(500 * time.Millisecond):
	}
	r.mu.Lock()
	r.nodes[ns] = n
	delete(r.failed, ns)
	r.mu.Unlock()
	r.opened.Fire()
	r.reconcile.Unlock()
	testkit.Check(t, <-done)
}

func TestManagedStandbyChanges(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	cfg := managedConfig("owner")
	cfg.Namespaces[0].Replicas = nil
	owner := managedOpen(t, t.TempDir(), cfg, o)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	ns := testkit.Write().Namespace
	first, err := owner.Placement(ctx, ns)
	testkit.Check(t, err)
	before, err := owner.Write(ctx, testkit.Write())
	testkit.Check(t, err)
	if _, err = owner.AddStandby(ctx, ns, "replica", first.Revision); !errors.Is(err, jlite.ErrUnregistered) {
		t.Fatalf("unregistered: %v", err)
	}
	cfg.NodeID = "replica"
	dir := t.TempDir()
	replica := managedOpen(t, dir, cfg, o)
	if _, err = replica.AddStandby(ctx, ns, "other", first.Revision); !errors.Is(err, jlite.ErrNotOwner) {
		t.Fatalf("standby edit: %v", err)
	}
	added, err := owner.AddStandby(ctx, ns, "replica", first.Revision)
	testkit.Check(t, err)
	if _, err = owner.RemoveStandby(ctx, ns, "replica", first.Revision); !errors.Is(err, jlite.ErrPlacementConflict) {
		t.Fatalf("stale revision: %v", err)
	}
	for len(replica.Namespaces()) == 0 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	testkit.Check(t, replica.RetryOpen(ns))
	testkit.Check(t, replica.WaitApplied(ctx, ns, before.CommitToken))
	awaitReplication(t, owner, func(s jlite.NodeStatus) bool { return len(s.Standbys) == 1 })
	removed, err := owner.RemoveStandby(ctx, ns, "replica", added.Revision)
	testkit.Check(t, err)
	// A removed standby forwards reads to the owner instead of serving its copy.
	want, err := owner.Get(jlite.ReadRequest{Namespace: ns, Key: "document"})
	testkit.Check(t, err)
	if got, err := replica.Get(jlite.ReadRequest{Namespace: ns, Key: "document"}); err != nil || got.AppliedSequence != want.AppliedSequence || string(got.Value) != string(want.Value) {
		t.Fatalf("removed standby read: %+v %v, owner %+v", got, err, want)
	}
	testkit.Check(t, replica.RetryOpen(ns))
	if len(replica.Namespaces()) != 0 {
		t.Fatal("still hosted")
	}
	if testkit.QueryInt(t, owner.controller.db, "SELECT count(*) FROM standby_progress") != 0 {
		t.Fatal("stale progress")
	}
	testkit.Check(t, replica.Close())
	req := testkit.Write()
	req.RequestID = "after"
	after, err := owner.Write(ctx, req)
	testkit.Check(t, err)
	if after.Sequence != 2 {
		t.Fatal(after)
	}
	readded, err := owner.AddStandby(ctx, ns, "replica", removed.Revision)
	testkit.Check(t, err)
	replica = managedOpen(t, dir, cfg, o)
	testkit.Check(t, replica.WaitApplied(ctx, ns, after.CommitToken))
	status, err := replica.Status(ns)
	testkit.Check(t, err)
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
	ns := testkit.Write().Namespace
	p, err := r.Placement(ctx, ns)
	testkit.Check(t, err)
	if _, err = r.RemoveStandby(ctx, ns, "replica", p.Revision); !errors.Is(err, jlite.ErrInvalidConfig) {
		t.Fatalf("weakened policy: %v", err)
	}
	s, err := r.Status(ns)
	testkit.Check(t, err)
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
		ns := testkit.Write().Namespace
		s, err := r.control(t.Context(), false)
		testkit.Check(t, err)
		p, err := r.fetchPlacement(t.Context(), s, ns)
		testkit.Check(t, err)
		testkit.Check(t, r.detach(ns))
		p.Replicas = nil
		next, err := r.storePlacement(t.Context(), s, p)
		testkit.Check(t, err)
		if os.Getenv("JLITE_PLACEMENT_STAGE") == "pending" {
			data, err := json.Marshal(next)
			testkit.Check(t, err)
			testkit.Check(t, r.controller.recordPending(next, string(data)))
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
			ns := testkit.Write().Namespace
			before, err := r.Placement(t.Context(), ns)
			testkit.Check(t, err)
			_, err = r.Write(t.Context(), testkit.Write())
			testkit.Check(t, err)
			awaitReplication(t, r, func(s jlite.NodeStatus) bool { return len(s.Standbys) > 0 })
			testkit.Check(t, standby.Close())
			testkit.Check(t, r.Close())
			cmd := exec.Command(os.Args[0], "-test.run=^TestManagedInterruptedPlacement$", "-test.timeout=20s")
			cmd.Env = append(os.Environ(), "JLITE_PLACEMENT_DIR="+dir, "JLITE_PLACEMENT_URL="+o.Broker.URL, "JLITE_PLACEMENT_STAGE="+stage)
			out, err := cmd.CombinedOutput()
			if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 27 {
				t.Fatalf("child: %s %v", out, err)
			}
			r = managedOpen(t, dir, managedConfig("owner"), o)
			standby = managedOpen(t, other, managedConfig("replica"), o)
			now, err := r.Placement(t.Context(), ns)
			testkit.Check(t, err)
			st, err := r.Status(ns)
			testkit.Check(t, err)
			if !st.Ready || st.LocalSequence != 1 || st.AssignmentRevision != now.Revision || now.Revision <= before.Revision || len(now.Replicas) != 0 || len(standby.Namespaces()) != 0 {
				t.Fatalf("recovered: %+v %+v", st, now)
			}
			for node, state := range map[*Runtime]string{r: "active", standby: "removed"} {
				rev, _, got, err := node.controller.checkpoint(ns)
				testkit.Check(t, err)
				if rev != now.Revision || got != state {
					t.Fatalf("checkpoint %d %s", rev, got)
				}
			}
			if testkit.QueryInt(t, r.controller.db, "SELECT count(*) FROM standby_progress") != 0 {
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
	testkit.Check(t, r.cluster.js.DeleteStream(ctx, controlName))
	if _, err := r.Write(ctx, testkit.Write()); err == nil {
		t.Fatal("cached assignment authorized a write")
	}
	testkit.Check(t, r.Close())
	if next, err := OpenRuntime(dir, cfg, o); err == nil {
		next.Close()
		t.Fatal("recreated lost authority")
	}
	managedOpen(t, t.TempDir(), managedConfig("other"), o)
	if next, err := OpenRuntime(dir, cfg, o); !errors.Is(err, jlite.ErrStreamIdentity) {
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
	ns := testkit.Write().Namespace
	s, err := r.Status(ns)
	testkit.Check(t, err)
	// The native registration may never have started, or already have been
	// forgotten, when an interruption leaves the controller key behind.
	testkit.Check(t, engine.ExecuteSQL(r.controller.db, "INSERT INTO standby_progress VALUES(?,?,?,0,0)", ns, "replica", s.HistoryID))
	testkit.Check(t, r.Close())
	r = managedOpen(t, dir, cfg, o)
	s, err = r.Status(ns)
	testkit.Check(t, err)
	if !s.Ready || testkit.QueryInt(t, r.controller.db, "SELECT count(*) FROM standby_progress") != 0 {
		t.Fatalf("retirement failed: %+v", s)
	}
}
