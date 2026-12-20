package cluster

import (
	"context"
	"errors"
	"slices"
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
