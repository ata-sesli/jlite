package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"jlite"
	"jlite/internal/testkit"
)

// An owner cut off from the broker is revoked and replaced by a nominated
// candidate without an operator. A present owner is left alone, an
// unnominated standby never takes over, and of two eligible candidates
// exactly one does while the other follows it.
func TestAutomaticFailover(t *testing.T) {
	t.Run("one candidate", func(t *testing.T) { testFailover(t, "replica") })
	t.Run("two candidates", func(t *testing.T) { testFailover(t, "replica", "other") })
	if _, err := OpenRuntime(t.TempDir(), testkit.LocalConfig(), NodeOptions{FailoverAfter: time.Second}); !errors.Is(err, jlite.ErrInvalidConfig) {
		t.Fatalf("failover without a cluster: %v", err)
	}
}

func testFailover(t *testing.T, nominees ...string) {
	o, _ := threeBrokers(t)
	config := func(node string) jlite.Config {
		c := managedConfig(node)
		c.Namespaces[0].Replicas = []string{"replica", "other"}
		c.Namespaces[0].Policy = jlite.NamespacePolicy{Read: "at_least", Write: "applied", RequiredStandbys: 1, TimeoutMS: 15000}.Normalized()
		return c
	}
	replicatedControl(t, o, config("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	isolated, isolate := partitionBroker(t, o)
	auto := o
	auto.FailoverAfter = time.Second
	a := managedOpen(t, t.TempDir(), config("owner"), isolated)
	b := managedOpen(t, t.TempDir(), config("replica"), auto)
	c := managedOpen(t, t.TempDir(), config("other"), auto)
	ns := testkit.Write().Namespace
	retry := func(what string, f func() error) {
		t.Helper()
		for {
			err := f()
			if err == nil {
				return
			}
			if ctx.Err() != nil {
				t.Fatalf("%s: %v", what, err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	write := func(r *Runtime, id string) jlite.WriteResult {
		t.Helper()
		req := testkit.Write()
		req.RequestID, req.Mutations[0].Key = id, id
		var result jlite.WriteResult
		retry("write "+id, func() (err error) { result, err = r.Write(ctx, req); return err })
		return result
	}
	w1 := write(a, "w1")
	for _, r := range []*Runtime{b, c} {
		retry("apply w1", func() error { return r.WaitApplied(ctx, ns, w1.CommitToken) })
	}
	var p jlite.Placement
	for _, node := range nominees {
		retry("nominate "+node, func() (err error) {
			if p, err = a.Placement(ctx, ns); err == nil {
				p, err = a.NominateStandby(ctx, ns, node, p.Revision)
			}
			return err
		})
	}

	// A present owner keeps its namespace.
	time.Sleep(3 * time.Second)
	if now, err := b.Placement(ctx, ns); err != nil || now.Revoked != 0 || now.Owner != "owner" {
		t.Fatalf("present owner replaced: %+v %v", now, err)
	}

	isolate()
	retry("failover", func() (err error) {
		if p, err = b.Placement(ctx, ns); err == nil && (p.Owner == "owner" || fenced(p)) {
			err = jlite.ErrPlacementConflict
		}
		return err
	})
	successor, follower := b, c
	if p.Owner == "other" {
		successor, follower = c, b
	}
	if g := p.Grant; g == nil || g.Source != "owner" || !slices.Contains(nominees, p.Owner) ||
		!slices.Equal(p.Replicas, []string{follower.cfg.NodeID}) {
		t.Fatalf("successor placement %+v", p)
	}
	w2 := write(successor, "w2")
	if w2.Sequence != w1.Sequence+1 {
		t.Fatalf("successor sequence %d after %d", w2.Sequence, w1.Sequence)
	}
	retry("apply w2", func() error { return follower.WaitApplied(ctx, ns, w2.CommitToken) })
	for r, want := range map[*Runtime]uint64{successor: 1, follower: 0} {
		m, err := r.Metrics()
		testkit.Check(t, err)
		if m.Ownership.Failovers != want {
			t.Fatalf("%s failovers %d, want %d", m.NodeID, m.Ownership.Failovers, want)
		}
	}
}

// An owner that stays on the broker but whose writer is stuck in a commit is
// replaced like an absent one. The stuck write commits locally once the
// disk recovers, but it is never confirmed, and the successor's history
// continues from the last confirmed write.
func TestFailoverStalledOwner(t *testing.T) {
	o, _ := threeBrokers(t)
	config := func(node string) jlite.Config {
		c := managedConfig(node)
		c.Namespaces[0].Replicas = []string{"replica", "other"}
		c.Namespaces[0].Policy = jlite.NamespacePolicy{Read: "at_least", Write: "applied", RequiredStandbys: 1, TimeoutMS: 15000}.Normalized()
		return c
	}
	replicatedControl(t, o, config("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	auto := o
	auto.FailoverAfter = time.Second
	a := managedOpen(t, t.TempDir(), config("owner"), o)
	b := managedOpen(t, t.TempDir(), config("replica"), auto)
	managedOpen(t, t.TempDir(), config("other"), o)
	ns := testkit.Write().Namespace
	retry := func(what string, f func() error) {
		t.Helper()
		var last error
		for {
			err := f()
			if err == nil {
				return
			}
			if ctx.Err() != nil {
				t.Fatalf("%s: %v (before the deadline: %v)", what, err, last)
			}
			last = err
			time.Sleep(50 * time.Millisecond)
		}
	}
	request := func(id string) jlite.WriteRequest {
		req := testkit.Write()
		req.RequestID, req.Mutations[0].Key = id, id
		return req
	}
	var w1 jlite.WriteResult
	retry("write w1", func() (err error) { w1, err = a.Write(ctx, request("w1")); return err })
	retry("apply w1", func() error { return b.WaitApplied(ctx, ns, w1.CommitToken) })
	retry("nominate", func() error {
		p, err := a.Placement(ctx, ns)
		if err == nil {
			_, err = a.NominateStandby(ctx, ns, "replica", p.Revision)
		}
		return err
	})

	// Commits that finish keep the owner in place.
	for i := range 20 {
		if _, err := a.Write(ctx, request(fmt.Sprintf("busy-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(2 * time.Second)
	if p, err := b.Placement(ctx, ns); err != nil || p.Owner != "owner" || p.Revoked != 0 {
		t.Fatalf("busy owner replaced: %+v %v", p, err)
	}
	var last jlite.WriteResult
	retry("write last", func() (err error) { last, err = a.Write(ctx, request("last")); return err })
	retry("apply last", func() error { return b.WaitApplied(ctx, ns, last.CommitToken) })

	n, err := a.node(ns)
	testkit.Check(t, err)
	hold := make(chan struct{})
	release := sync.OnceFunc(func() { close(hold) })
	// A failing test still releases the commit, so closing the owner ends.
	defer release()
	n.writer.HoldCommits(hold)
	stuck := make(chan error, 1)
	go func() {
		_, err := a.Write(ctx, request("stuck"))
		stuck <- err
	}()
	var p jlite.Placement
	retry("failover", func() (err error) {
		if p, err = b.Placement(ctx, ns); err == nil && p.Owner != "replica" {
			s, _ := b.Status(ns)
			err = fmt.Errorf("owner %s revoked %d successor %q: %s", p.Owner, p.Revoked, p.Successor, s.PlacementError)
		}
		return err
	})
	release()
	if err := <-stuck; err == nil {
		t.Fatal("stalled owner acknowledged a write after its revocation")
	}
	var next jlite.WriteResult
	retry("successor write", func() (err error) { next, err = b.Write(ctx, request("next")); return err })
	if next.Sequence != last.Sequence+1 {
		t.Fatalf("successor sequence %d after %d", next.Sequence, last.Sequence)
	}
	got, err := b.Read(ctx, jlite.ReadRequest{Namespace: ns, Key: "stuck", CommitToken: next.CommitToken})
	testkit.Check(t, err)
	if got.Found {
		t.Fatal("successor holds the unconfirmed write")
	}
	m, err := b.Metrics()
	testkit.Check(t, err)
	if m.Ownership.Failovers != 1 {
		t.Fatalf("failovers %d", m.Ownership.Failovers)
	}
}

// A candidate that would be left without the standbys its policy requires
// does not revoke: Promote would refuse it, and the namespace would have no
// owner.
func TestFailoverKeepsPolicy(t *testing.T) {
	o, _ := threeBrokers(t)
	config := func(node string) jlite.Config {
		c := managedConfig(node)
		c.Namespaces[0].Replicas = []string{"replica"}
		c.Namespaces[0].Policy = jlite.NamespacePolicy{Read: "at_least", Write: "applied", RequiredStandbys: 1, TimeoutMS: 15000}.Normalized()
		return c
	}
	replicatedControl(t, o, config("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	auto := o
	auto.FailoverAfter = time.Second
	a := managedOpen(t, t.TempDir(), config("owner"), o)
	b := managedOpen(t, t.TempDir(), config("replica"), auto)
	ns := testkit.Write().Namespace
	var w jlite.WriteResult
	var err error
	for w, err = a.Write(ctx, testkit.Write()); err != nil; w, err = a.Write(ctx, testkit.Write()) {
		if ctx.Err() != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	testkit.Check(t, b.WaitApplied(ctx, ns, w.CommitToken))
	p, err := a.Placement(ctx, ns)
	testkit.Check(t, err)
	_, err = a.NominateStandby(ctx, ns, "replica", p.Revision)
	testkit.Check(t, err)
	testkit.Check(t, a.Close())
	// The standby's node is briefly absent while it reconnects.
	for {
		s, err := b.Status(ns)
		if err == nil && strings.HasPrefix(s.PlacementError, "failover: "+jlite.ErrInvalidConfig.Error()) {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("no policy error: %+v %v", s, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if p, err := b.Placement(ctx, ns); err != nil || p.Revoked != 0 || p.Owner != "owner" {
		t.Fatalf("owner revoked without a valid successor: %+v %v", p, err)
	}
}
