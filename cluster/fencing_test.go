package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
)

func TestManagedOwnershipEpoch(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	replica := managedOpen(t, t.TempDir(), managedConfig("replica"), o)
	owner := managedOpen(t, t.TempDir(), managedConfig("owner"), o)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	req := testkit.Write()
	p, err := owner.Placement(ctx, req.Namespace)
	testkit.Check(t, err)
	if p.OwnershipEpoch <= 1 || p.OwnerIdentity != owner.controller.identity {
		t.Fatal(p)
	}
	req.OwnershipEpoch = p.OwnershipEpoch - 1
	if _, err = owner.Write(ctx, req); !errors.Is(err, jlite.ErrOwnershipEpoch) {
		t.Fatalf("stale request: %v", err)
	}
	req.OwnershipEpoch = p.OwnershipEpoch
	v, err := owner.Write(ctx, req)
	testkit.Check(t, err)
	if v.Sequence != 1 {
		t.Fatal(v)
	}
	testkit.Check(t, replica.RetryOpen(req.Namespace))
	testkit.Check(t, replica.WaitApplied(ctx, req.Namespace, v.CommitToken))
	if _, err = replica.Get(jlite.ReadRequest{Namespace: req.Namespace, Key: "document", OwnershipEpoch: p.OwnershipEpoch + 1}); !errors.Is(err, jlite.ErrOwnershipEpoch) {
		t.Fatalf("foreign read: %v", err)
	}
	s, err := owner.control(ctx, false)
	testkit.Check(t, err)
	p.OwnershipEpoch--
	if _, err = owner.storePlacement(ctx, s, p); !errors.Is(err, jlite.ErrOwnershipEpoch) {
		t.Fatalf("stale grant: %v", err)
	}
}

func TestManagedDrain(t *testing.T) {
	o, _ := recoveryCluster(t)
	cfg := managedConfig("owner")
	cfg.Limits.BatchWait = 250 * time.Millisecond
	second := cfg.Namespaces[0]
	second.Namespace = "second"
	cfg.Namespaces = append(cfg.Namespaces, second)
	r := managedOpen(t, t.TempDir(), cfg, o)
	req := testkit.Write()
	n, err := r.node(req.Namespace)
	testkit.Check(t, err)
	// A caller that already left can still have a live queued transaction.
	q, err := n.writer.Admit(t.Context(), req)
	testkit.Check(t, err)
	early, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if err = r.Drain(early); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain returned early: %v", err)
	}
	if _, err = r.Write(t.Context(), req); !errors.Is(err, jlite.ErrDraining) {
		t.Fatal(err)
	}
	testkit.Check(t, r.Drain(t.Context()))
	// Drain returned, so the queued write has finished.
	finished, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err = q.Wait(finished)
	testkit.Check(t, err)
	for _, s := range r.Statuses() {
		if !s.Draining || s.PendingOperations != 0 {
			t.Fatal(s)
		}
		req.Namespace = s.Namespace
		if _, err = r.Write(t.Context(), req); !errors.Is(err, jlite.ErrDraining) {
			t.Fatal(err)
		}
	}
	if v, err := r.Get(jlite.ReadRequest{Namespace: testkit.Write().Namespace, Key: "document"}); err != nil || !v.Found {
		t.Fatalf("read after drain: %+v %v", v, err)
	}
}

func TestManagedPlannedFence(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	dir := t.TempDir()
	cfg := managedConfig("owner")
	r := managedOpen(t, dir, cfg, o)
	req := testkit.Write()
	ctx := t.Context()
	v, err := r.Write(ctx, req)
	testkit.Check(t, err)
	p, err := r.Placement(ctx, req.Namespace)
	testkit.Check(t, err)
	if _, err = r.FenceOwner(ctx, req.Namespace, p.Revision); !errors.Is(err, jlite.ErrDrainRequired) {
		t.Fatal(err)
	}
	testkit.Check(t, r.Drain(ctx))
	if _, err = r.FenceOwner(ctx, req.Namespace, p.Revision+1); !errors.Is(err, jlite.ErrPlacementConflict) {
		t.Fatal(err)
	}
	revoked, err := r.FenceOwner(ctx, req.Namespace, p.Revision)
	testkit.Check(t, err)
	if revoked.OwnershipEpoch != p.OwnershipEpoch+1 || revoked.FenceToken != v.CommitToken || revoked.Revision <= p.Revision {
		t.Fatal(revoked)
	}
	testkit.Check(t, r.Close())
	r = managedOpen(t, dir, cfg, o)
	if _, err = r.Write(ctx, req); !errors.Is(err, jlite.ErrOwnerFenced) {
		t.Fatalf("revived: %v", err)
	}
	if _, err = r.RemoveStandby(ctx, req.Namespace, "replica", revoked.Revision); !errors.Is(err, jlite.ErrOwnerFenced) {
		t.Fatalf("changed fenced placement: %v", err)
	}
}

func TestManagedCandidateMembership(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	dir := t.TempDir()
	r := managedOpen(t, dir, managedConfig("owner"), o)
	ctx := t.Context()
	req := testkit.Write()
	ns := req.Namespace
	first, err := r.Placement(ctx, ns)
	testkit.Check(t, err)
	standby := managedOpen(t, t.TempDir(), managedConfig("replica"), o)
	testkit.Check(t, standby.Close())
	v, err := r.Write(ctx, req)
	testkit.Check(t, err)
	if _, err = r.NominateStandby(ctx, ns, "replica", first.Revision); !errors.Is(err, jlite.ErrStandbyBehind) {
		t.Fatalf("behind: %v", err)
	}
	managedOpen(t, standby.dir, managedConfig("replica"), o)
	pos, err := engine.DecodeToken(v.CommitToken)
	testkit.Check(t, err)
	awaitReplication(t, r, func(s jlite.NodeStatus) bool { return len(s.Standbys) == 1 && s.Standbys[0].Applied >= pos.K })
	nominated, err := r.NominateStandby(ctx, ns, "replica", first.Revision)
	testkit.Check(t, err)
	if len(nominated.Candidates) != 1 || nominated.Candidates[0].AppliedToken != v.CommitToken || nominated.OwnershipEpoch != first.OwnershipEpoch {
		t.Fatal(nominated)
	}
	testkit.Check(t, r.Close())
	r = managedOpen(t, dir, managedConfig("owner"), o)
	if _, err = r.RemoveStandby(ctx, ns, "replica", nominated.Revision); !errors.Is(err, jlite.ErrCandidate) {
		t.Fatalf("implicit withdrawal: %v", err)
	}
	if _, err = r.WithdrawStandby(ctx, ns, "replica", first.Revision); !errors.Is(err, jlite.ErrPlacementConflict) {
		t.Fatal(err)
	}
	withdrawn, err := r.WithdrawStandby(ctx, ns, "replica", nominated.Revision)
	testkit.Check(t, err)
	if len(withdrawn.Candidates) != 0 || len(withdrawn.Replicas) != 1 {
		t.Fatal(withdrawn)
	}
	_, err = r.RemoveStandby(ctx, ns, "replica", withdrawn.Revision)
	testkit.Check(t, err)
}

// Partition only the owner's connections. The other node still sees the
// broker, so this is not a whole-cluster outage.
func TestManagedPartitionAfterAdmission(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	peer := managedConfig("other")
	peer.Limits.BatchWait = 500 * time.Millisecond
	other := managedOpen(t, t.TempDir(), peer, o)
	o, partition := partitionBroker(t, o)
	cfg := managedConfig("owner")
	cfg.Limits.BatchWait = peer.Limits.BatchWait
	r := managedOpen(t, t.TempDir(), cfg, o)
	req := testkit.Write()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	p, err := other.Placement(ctx, req.Namespace)
	testkit.Check(t, err)
	// Cut the owner's network after admission but before the batch commits.
	done := make(chan error, 1)
	go func() { _, err := r.Write(ctx, req); done <- err }()
	for {
		status, err := r.Status(req.Namespace)
		testkit.Check(t, err)
		if status.PendingOperations == 1 {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("missed admission: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	partition()
	// Committed locally, but its confirmation cannot reach the broker.
	if err = <-done; !errors.Is(err, jlite.ErrUnconfirmed) {
		t.Fatalf("partitioned commit: %v", err)
	}
	req.RequestID = "partitioned"
	if _, err = r.Write(ctx, req); err == nil {
		t.Fatal("new request used cached authority")
	}
	testkit.Check(t, r.Drain(ctx))
	if _, err = r.FenceOwner(ctx, req.Namespace, p.Revision); err == nil {
		t.Fatal("partition fenced owner")
	}
	testkit.Check(t, other.Drain(ctx))
	if _, err = other.FenceOwner(ctx, req.Namespace, p.Revision); !errors.Is(err, jlite.ErrNotOwner) {
		t.Fatal("remote fence")
	}
	after, err := other.Placement(ctx, req.Namespace)
	testkit.Check(t, err)
	st, err := r.Status(req.Namespace)
	testkit.Check(t, err)
	if st.LocalSequence != 1 || after.Revision != p.Revision || after.Owner != p.Owner || after.FenceToken != "" {
		t.Fatalf("false revocation: %+v %+v", after, st)
	}
}

func TestManagedCompetingControllers(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	cfg := managedConfig("owner")
	r := managedOpen(t, t.TempDir(), cfg, o)
	ctx := t.Context()
	ns := testkit.Write().Namespace
	p, err := r.Placement(ctx, ns)
	testkit.Check(t, err)
	// Independent connections with the same grant attempt different changes
	// to the same predecessor. No second writer is started.
	second := &Runtime{controller: r.controller, cfg: cfg, cluster: &cluster{}, options: o}
	s1, err := r.control(ctx, false)
	testkit.Check(t, err)
	s2, err := second.control(ctx, false)
	testkit.Check(t, err)
	defer second.cluster.nc.Close()
	left, right := p, p
	left.Replicas = nil
	right.Replicas = []string{"other"}
	start := make(chan struct{})
	results := make(chan error, 2)
	go func() { <-start; _, e := r.storePlacement(ctx, s1, left); results <- e }()
	go func() { <-start; _, e := second.storePlacement(ctx, s2, right); results <- e }()
	close(start)
	a, b := <-results, <-results
	if a != nil {
		a, b = b, a
	}
	if a != nil || !errors.Is(b, jlite.ErrPlacementConflict) {
		t.Fatalf("CAS outcomes: %v / %v", a, b)
	}
	actual, err := r.Placement(ctx, ns)
	testkit.Check(t, err)
	// Authority records share the control stream, so revisions are not dense.
	if actual.Revision <= p.Revision || actual.OwnershipEpoch != p.OwnershipEpoch {
		t.Fatal(actual)
	}
	testkit.Check(t, r.RetryOpen(ns))
}

func TestManagedInterruptedFence(t *testing.T) {
	if dir := os.Getenv("JLITE_FENCE_DIR"); dir != "" {
		o := DefaultNodeOptions()
		o.Broker.URL, o.Broker.Username, o.Broker.Password = os.Getenv("JLITE_FENCE_URL"), "test", "password"
		r := managedOpen(t, dir, managedConfig("owner"), o)
		ctx := t.Context()
		testkit.Check(t, r.Drain(ctx))
		r.reconcile.Lock()
		p, err := r.Placement(ctx, testkit.Write().Namespace)
		testkit.Check(t, err)
		n, err := r.node(p.Namespace)
		testkit.Check(t, err)
		p.FenceToken, err = n.ownerCut()
		testkit.Check(t, err)
		p.OwnershipEpoch++
		testkit.Check(t, r.detach(p.Namespace))
		testkit.Check(t, r.controller.recordFence(p, r.cfg.NodeID))
		os.Exit(29)
	}
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	dir := t.TempDir()
	cfg := managedConfig("owner")
	r := managedOpen(t, dir, cfg, o)
	ctx := t.Context()
	req := testkit.Write()
	grant, err := r.Placement(ctx, req.Namespace)
	testkit.Check(t, err)
	v, err := r.Write(ctx, req)
	testkit.Check(t, err)
	pos, err := engine.DecodeToken(v.CommitToken)
	testkit.Check(t, err)
	awaitReplication(t, r, func(s jlite.NodeStatus) bool { return s.Published >= pos.K })
	testkit.Check(t, r.Close())
	cmd := exec.Command(os.Args[0], "-test.run=^TestManagedInterruptedFence$", "-test.timeout=20s")
	cmd.Env = append(os.Environ(), "JLITE_FENCE_DIR="+dir, "JLITE_FENCE_URL="+o.Broker.URL)
	out, err := cmd.CombinedOutput()
	if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 29 {
		t.Fatalf("child: %s %v", out, err)
	}
	r = managedOpen(t, dir, cfg, o)
	revoked, err := r.Placement(ctx, req.Namespace)
	testkit.Check(t, err)
	if revoked.FenceToken != v.CommitToken || revoked.OwnershipEpoch != grant.OwnershipEpoch+1 {
		t.Fatal(revoked)
	}
	if _, err = r.Write(ctx, req); !errors.Is(err, jlite.ErrOwnerFenced) {
		t.Fatalf("revived after crash: %v", err)
	}
	// Even a privileged replay at a newer stream revision cannot reopen this directory.
	grant.Revision = 0
	data, err := json.Marshal(grant)
	testkit.Check(t, err)
	testkit.Check(t, r.publishControl(ctx, placementSubject(req.Namespace), data, revoked.Revision))
	testkit.Check(t, r.Close())
	next, err := OpenRuntime(dir, cfg, o)
	if next != nil {
		next.Close()
	}
	if !errors.Is(err, jlite.ErrOwnerFenced) {
		t.Fatalf("accepted stale grant: %v", err)
	}
}

func partitionBroker(t *testing.T, o NodeOptions) (NodeOptions, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	testkit.Check(t, err)
	target := strings.TrimPrefix(o.Broker.URL, "nats://")
	stop := make(chan struct{})
	var cut sync.Once
	partition := func() { cut.Do(func() { listener.Close(); close(stop) }) }
	t.Cleanup(partition)
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer client.Close()
				upstream, err := net.DialTimeout("tcp", target, time.Second)
				if err != nil {
					return
				}
				defer upstream.Close()
				done := make(chan struct{}, 2)
				go func() { io.Copy(upstream, client); done <- struct{}{} }()
				go func() { io.Copy(client, upstream); done <- struct{}{} }()
				select {
				case <-stop:
				case <-done:
				}
			}()
		}
	}()
	o.Broker.URL = "nats://" + listener.Addr().String()

	return o, partition
}
