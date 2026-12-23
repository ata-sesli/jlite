package cluster

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"jlite"
	"jlite/internal/testkit"
)

func policyWrite(id string) jlite.WriteRequest {
	req := testkit.Write()
	req.RequestID, req.Mutations[0].Key = id, id
	return req
}

// changePolicy sets the policy of the test namespace at its current revision.
func changePolicy(t *testing.T, r *Runtime, policy jlite.NamespacePolicy) jlite.Placement {
	t.Helper()
	ns := testkit.Write().Namespace
	p, err := r.Placement(t.Context(), ns)
	testkit.Check(t, err)
	next, err := r.ChangePolicy(t.Context(), ns, policy, p.Revision)
	testkit.Check(t, err)
	if next.Policy != policy.Normalized() || next.Revision <= p.Revision {
		t.Fatalf("placement after %+v: %+v", policy, next)
	}
	return next
}

// Durability is raised and lowered while clients write. No write is lost or
// repeated, and none is acknowledged under a policy it did not meet.
func TestChangePolicy(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	od, rd := t.TempDir(), t.TempDir()
	owner := managedOpen(t, od, managedConfig("owner"), o)
	replica := managedOpen(t, rd, managedConfig("replica"), o)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	ns := testkit.Write().Namespace
	write := func(id, acknowledged string) jlite.WriteResult {
		t.Helper()
		w, err := owner.Write(ctx, policyWrite(id))
		if err != nil || w.Acknowledged != acknowledged {
			t.Fatalf("write %s: %+v %v, want %s", id, w, err, acknowledged)
		}
		return w
	}
	first := write("first", "local")
	testkit.Check(t, replica.WaitApplied(ctx, ns, first.CommitToken))

	const writers = 4
	applied := jlite.NamespacePolicy{Read: "at_least", Write: "applied", RequiredStandbys: 1, TimeoutMS: 2000}
	stop := make(chan struct{})
	type report struct {
		results []jlite.WriteResult
		err     error
	}
	reports := make(chan report, writers)
	for i := range writers {
		go func() {
			var r report
			for n := 0; r.err == nil; n++ {
				select {
				case <-stop:
					reports <- r
					return
				default:
				}
				// A change interrupts writes; the same request is retried.
				req := policyWrite(fmt.Sprintf("writer-%d-%d", i, n))
				for {
					w, err := owner.Write(ctx, req)
					if err == nil {
						r.results = append(r.results, w)
						break
					}
					if ctx.Err() != nil {
						r.err = err
						break
					}
					time.Sleep(5 * time.Millisecond)
				}
			}
			reports <- r
		}()
	}
	time.Sleep(200 * time.Millisecond)
	changePolicy(t, owner, applied)
	time.Sleep(200 * time.Millisecond)
	changePolicy(t, owner, jlite.NamespacePolicy{})
	time.Sleep(200 * time.Millisecond)
	raised := changePolicy(t, owner, applied)
	time.Sleep(200 * time.Millisecond)
	close(stop)
	sequences, acknowledged := map[uint64]bool{first.Sequence: true}, map[string]int{}
	for range writers {
		r := <-reports
		testkit.Check(t, r.err)
		for _, w := range r.results {
			if sequences[w.Sequence] {
				t.Fatalf("sequence %d repeated", w.Sequence)
			}
			sequences[w.Sequence] = true
			acknowledged[w.Acknowledged]++
		}
	}
	if len(acknowledged) != 2 || acknowledged["local"] == 0 || acknowledged["applied"] == 0 {
		t.Fatalf("acknowledged %v", acknowledged)
	}
	last := write("last", "applied")
	if last.Sequence != uint64(len(sequences))+1 {
		t.Fatalf("sequence %d after %d writes", last.Sequence, len(sequences))
	}

	// The standby had applied the write when it was acknowledged, and it
	// follows the new read policy too.
	read := jlite.ReadRequest{Namespace: ns, Key: "last", CommitToken: last.CommitToken}
	if v, err := replica.Get(read); err != nil || !v.Found {
		t.Fatalf("standby read: %+v %v", v, err)
	}
	read.CommitToken = ""
	if _, err := replica.Get(read); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("standby read without a token: %v", err)
	}

	// Refused changes leave the placement alone.
	two := applied
	two.RequiredStandbys = 2
	for name, tc := range map[string]struct {
		r        *Runtime
		policy   jlite.NamespacePolicy
		expected uint64
		want     error
	}{
		"too many standbys": {owner, two, raised.Revision, jlite.ErrInvalidConfig},
		"unknown policy":    {owner, jlite.NamespacePolicy{Write: "maybe"}, raised.Revision, jlite.ErrInvalidConfig},
		"stale revision":    {owner, jlite.NamespacePolicy{}, raised.Revision - 1, jlite.ErrPlacementConflict},
		"on a standby":      {replica, jlite.NamespacePolicy{}, raised.Revision, jlite.ErrNotOwner},
	} {
		if _, err := tc.r.ChangePolicy(ctx, ns, tc.policy, tc.expected); !errors.Is(err, tc.want) {
			t.Fatalf("%s: %v, want %v", name, err, tc.want)
		}
	}
	// The policy it already has needs no new revision.
	if same, err := owner.ChangePolicy(ctx, ns, applied, raised.Revision); err != nil || same.Revision != raised.Revision {
		t.Fatalf("same policy: %+v %v", same, err)
	}
	if _, err := owner.RemoveStandby(ctx, ns, "replica", raised.Revision); !errors.Is(err, jlite.ErrInvalidConfig) {
		t.Fatalf("removed a required standby: %v", err)
	}
	write("after-refusals", "applied")

	// With its standby down the policy can't be met, also after a restart
	// with the original seed. Lowering it makes the namespace writable.
	testkit.Check(t, replica.Close())
	testkit.Check(t, owner.Close())
	owner = managedOpen(t, od, managedConfig("owner"), o)
	stuck, err := owner.Write(ctx, policyWrite("stuck"))
	if !errors.Is(err, jlite.ErrDurabilityTimeout) || stuck.Sequence == 0 {
		t.Fatalf("write without the standby: %+v %v", stuck, err)
	}
	// The change ends the wait of a committed write, which keeps its sequence.
	waiting := make(chan error, 1)
	go func() {
		w, err := owner.Write(ctx, policyWrite("stuck"))
		if w.Sequence != stuck.Sequence {
			err = fmt.Errorf("sequence %d, want %d: %w", w.Sequence, stuck.Sequence, err)
		}
		waiting <- err
	}()
	time.Sleep(300 * time.Millisecond)
	changePolicy(t, owner, jlite.NamespacePolicy{})
	if err := <-waiting; err == nil || err.Error() != jlite.ErrNodeClosed.Error() {
		t.Fatalf("write that waited during the change: %v", err)
	}
	if retry := write("stuck", "local"); retry.Sequence != stuck.Sequence {
		t.Fatalf("retry %+v of %+v", retry, stuck)
	}
}

func TestChangePolicyStatic(t *testing.T) {
	r, err := OpenRuntime(t.TempDir(), testkit.LocalConfig(), DefaultNodeOptions())
	testkit.Check(t, err)
	defer r.Close()
	if _, err = r.ChangePolicy(t.Context(), testkit.Write().Namespace, jlite.NamespacePolicy{}, 1); !errors.Is(err, jlite.ErrStaticPlacement) {
		t.Fatalf("static cluster: %v", err)
	}
}

// A node that hosts no copy waits as long as the current policy, not the
// seed's, lets the owner wait.
func TestForwardFollowsPolicy(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	o.Broker.RequestTimeout = 2 * time.Second
	owner := managedOpen(t, t.TempDir(), managedConfig("owner"), o)
	other := managedOpen(t, t.TempDir(), managedConfig("other"), o)
	changePolicy(t, owner, jlite.NamespacePolicy{Write: "applied", RequiredStandbys: 1, TimeoutMS: 3000})
	w, err := other.Write(context.Background(), policyWrite("forwarded"))
	if !errors.Is(err, jlite.ErrDurabilityTimeout) || w.Sequence == 0 {
		t.Fatalf("forwarded write: %+v %v", w, err)
	}
}

// A changed policy outlives its owner: a switchover keeps it, and so does a
// failover that the former policy would have forbidden.
func TestChangePolicySuccessors(t *testing.T) {
	o, _ := threeBrokers(t)
	config := func(node string) jlite.Config {
		c := managedConfig(node)
		c.Namespaces[0].Replicas = []string{"replica", "other"}
		return c
	}
	replicatedControl(t, o, config("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	auto := o
	auto.FailoverAfter = time.Second
	a := managedOpen(t, t.TempDir(), config("owner"), o)
	b := managedOpen(t, t.TempDir(), config("replica"), o)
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
	write := func(r *Runtime, id, acknowledged string) jlite.WriteResult {
		t.Helper()
		var w jlite.WriteResult
		retry("write "+id, func() (err error) { w, err = r.Write(ctx, policyWrite(id)); return err })
		if w.Acknowledged != acknowledged {
			t.Fatalf("write %s: %+v, want %s", id, w, acknowledged)
		}
		return w
	}
	nominate := func(r *Runtime, node string) jlite.Placement {
		t.Helper()
		var p jlite.Placement
		retry("nominate "+node, func() (err error) {
			if p, err = r.Placement(ctx, ns); err == nil {
				p, err = r.NominateStandby(ctx, ns, node, p.Revision)
			}
			return err
		})
		return p
	}
	owned := func(r *Runtime, policy jlite.NamespacePolicy) {
		t.Helper()
		retry("ownership of "+r.cfg.NodeID, func() error {
			p, err := r.Placement(ctx, ns)
			if err == nil && (p.Owner != r.cfg.NodeID || fenced(p)) {
				err = jlite.ErrPlacementConflict
			}
			if err == nil && p.Policy != policy.Normalized() {
				t.Fatalf("policy of %s: %+v", r.cfg.NodeID, p.Policy)
			}
			return err
		})
	}

	applied := jlite.NamespacePolicy{Write: "applied", RequiredStandbys: 1, TimeoutMS: 15000}
	changePolicy(t, a, applied)
	write(a, "a", "applied")
	p := nominate(a, "replica")
	testkit.Check(t, a.Drain(ctx))
	retry("switchover", func() (err error) { _, err = a.Switchover(ctx, ns, "replica", p.Revision); return err })
	owned(b, applied)
	write(b, "b", "applied")

	// Without b only one copy is left, which "applied" does not allow.
	lowered := jlite.NamespacePolicy{Read: "owner"}
	changePolicy(t, b, lowered)
	last := write(b, "lowered", "local")
	retry("apply on other", func() error { return c.WaitApplied(ctx, ns, last.CommitToken) })
	nominate(b, "other")
	testkit.Check(t, b.Close())
	owned(c, lowered)
	write(c, "c", "local")
}

// A preset in the seed file or in a policy change is only another way to write
// its explicit fields: the seed and the stored record are the same.
func TestPolicyPreset(t *testing.T) {
	o, _ := recoveryCluster(t)
	balanced := jlite.NamespacePolicy{Write: "replicated", RequiredStandbys: 1}
	seed := func(node string, policy jlite.NamespacePolicy) jlite.Config {
		cfg := managedConfig(node)
		cfg.Namespaces[0].Policy = policy
		return cfg.Normalized()
	}
	named, explicit := seed("owner", jlite.NamespacePolicy{Preset: "balanced"}), seed("replica", balanced)
	if clusterSeed(named) != clusterSeed(explicit) {
		t.Fatalf("seeds differ: %+v %+v", named, explicit)
	}
	owner := managedOpen(t, t.TempDir(), named, o)
	managedOpen(t, t.TempDir(), explicit, o)
	w, err := owner.Write(t.Context(), policyWrite("named"))
	if err != nil || w.Acknowledged != "replicated" {
		t.Fatalf("write: %+v %v", w, err)
	}

	p := changePolicy(t, owner, jlite.NamespacePolicy{Preset: "read-heavy"})
	if p.Policy != (jlite.NamespacePolicy{ReadFrom: "any"}).Normalized() {
		t.Fatalf("read-heavy: %+v", p.Policy)
	}
	for _, policy := range []jlite.NamespacePolicy{{Preset: "fast"}, {Preset: "balanced", Write: "local"}} {
		if _, err = owner.ChangePolicy(t.Context(), p.Namespace, policy, p.Revision); !errors.Is(err, jlite.ErrInvalidConfig) {
			t.Fatalf("%+v: %v", policy, err)
		}
	}
	after, err := owner.Placement(t.Context(), p.Namespace)
	if err != nil || after.Revision != p.Revision || after.Policy != p.Policy {
		t.Fatalf("placement after refusals: %+v %v", after, err)
	}
}
