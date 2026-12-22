package cluster

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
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
// continues from the last confirmed write. The same holds for a write that
// spans main and stores.
func TestFailoverStalledOwner(t *testing.T) {
	t.Run("main", func(t *testing.T) { testFailoverStalledOwner(t, false) })
	t.Run("spanning", func(t *testing.T) { testFailoverStalledOwner(t, true) })
}

func testFailoverStalledOwner(t *testing.T, spanning bool) {
	o, _ := threeBrokers(t)
	config := func(node string) jlite.Config {
		c := storesConfig(node)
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
		if spanning {
			return spanWrite(id)
		}
		return testkit.RowWrite(id, jlite.Mutation{Operation: jlite.Put, Key: id, Value: []byte(id)})
	}
	if spanning {
		sendWrite(t, ctx, a, spanSetup())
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
	if spanning {
		checkSpan(t, ctx, b, "last", next.CommitToken, true)
		checkSpan(t, ctx, b, "next", next.CommitToken, true)
		checkSpan(t, ctx, b, "stuck", next.CommitToken, false)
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

// refuseSet makes Zova refuse to open the closed database at main for good.
// It cannot make a crash leave a torn commit behind at will, so it writes
// another state that Zova answers with the same status: a CWAL header on a
// database without CWAL's tables.
func refuseSet(t *testing.T, main string) {
	t.Helper()
	plain := filepath.Join(t.TempDir(), "plain.zova")
	db, err := zova.CreateWithOptions(plain, zova.CreateOptions{CommitProtocol: zova.CommitProtocolPlainWAL})
	testkit.Check(t, err)
	_, err = db.Checkpoint(zova.CheckpointTruncate)
	testkit.Check(t, errors.Join(err, db.Close()))
	data, err := os.ReadFile(plain)
	testkit.Check(t, err)
	copy(data[68:], "ZCW1") // the header's application id
	companions, err := filepath.Glob(main + "-*")
	testkit.Check(t, err)
	for _, path := range companions {
		testkit.Check(t, os.RemoveAll(path))
	}
	testkit.Check(t, os.WriteFile(main, data, 0o600))
	db, err = zova.Open(main)
	var refusal *zova.Error
	if !errors.As(err, &refusal) || refusal.Status != zova.StatusCommitSetNeedsRepair {
		t.Fatalf("open of a refused set: %v %v", db, err)
	}
}

// A node reports a namespace it owns as stuck from the first time Zova
// refuses its set, through every retry, until it opens. A namespace that
// fails to open for another reason, which may pass, is not reported.
func TestRefusedSetReportedAsStalled(t *testing.T) {
	dir := t.TempDir()
	r, err := OpenRuntime(dir, testkit.LocalConfig(), DefaultNodeOptions())
	testkit.Check(t, err)
	testkit.Check(t, r.Close())
	ns := testkit.Write().Namespace
	set := filepath.Join(dir, "namespaces", ns)
	kept := filepath.Join(t.TempDir(), "kept")
	testkit.Check(t, os.CopyFS(kept, os.DirFS(set)))
	refuseSet(t, filepath.Join(set, "main.zova"))

	r = managedOpen(t, dir, testkit.LocalConfig(), DefaultNodeOptions())
	first := r.stalled(ns)
	time.Sleep(20 * time.Millisecond)
	if err = r.RetryOpen(ns); !errors.Is(err, jlite.ErrNodeBlocked) {
		t.Fatalf("retry of a refused set: %v", err)
	}
	if again := r.stalled(ns); first <= 0 || again < first+20*time.Millisecond {
		t.Fatalf("refused set stalled for %v, then %v", first, again)
	}

	testkit.Check(t, os.RemoveAll(set))
	if err = r.RetryOpen(ns); !errors.Is(err, jlite.ErrNodeBlocked) || r.stalled(ns) != 0 {
		t.Fatalf("missing database: %v, stalled for %v", err, r.stalled(ns))
	}
	testkit.Check(t, os.CopyFS(set, os.DirFS(kept)))
	testkit.Check(t, r.RetryOpen(ns))
	if stalled := r.stalled(ns); stalled != 0 {
		t.Fatalf("open namespace stalled for %v", stalled)
	}
}

// An owner that is back on the broker after a crash, but whose set Zova
// refuses to open, is replaced like a stalled one, and rejoins as a standby
// with a new copy.
func TestFailoverRefusedOwner(t *testing.T) {
	o, _ := threeBrokers(t)
	config := func(node string) jlite.Config {
		c := storesConfig(node)
		c.Namespaces[0].Replicas = []string{"replica", "other"}
		c.Namespaces[0].Policy = jlite.NamespacePolicy{Read: "at_least", Write: "applied", RequiredStandbys: 1, TimeoutMS: 15000}.Normalized()
		return c
	}
	replicatedControl(t, o, config("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	auto := o
	// Longer than the owner takes to restart, so its absence is no reason.
	auto.FailoverAfter = 5 * time.Second
	dir := t.TempDir()
	a, err := OpenRuntime(dir, config("owner"), o)
	testkit.Check(t, err)
	b := managedOpen(t, t.TempDir(), config("replica"), auto)
	managedOpen(t, t.TempDir(), config("other"), o)
	ns := testkit.Write().Namespace
	until := func(what string, f func() error) {
		t.Helper()
		for err := f(); err != nil; err = f() {
			if ctx.Err() != nil {
				t.Fatalf("%s: %v", what, err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	sendWrite(t, ctx, a, spanSetup())
	last := sendWrite(t, ctx, a, spanWrite("last"))
	until("apply last", func() error { return b.WaitApplied(ctx, ns, last.CommitToken) })
	until("nominate", func() error {
		p, err := a.Placement(ctx, ns)
		if err == nil {
			_, err = a.NominateStandby(ctx, ns, "replica", p.Revision)
		}
		return err
	})

	testkit.Check(t, a.Close())
	refuseSet(t, filepath.Join(dir, "namespaces", ns, "main.zova"))
	a = managedOpen(t, dir, config("owner"), o)
	if _, err = a.node(ns); !errors.Is(err, jlite.ErrNodeBlocked) {
		t.Fatalf("refused set opened: %v", err)
	}
	if p, err := a.Placement(ctx, ns); err != nil || p.Owner != "owner" || p.Revoked != 0 {
		t.Fatalf("owner replaced before it was back: %+v %v", p, err)
	}
	until("failover", func() error {
		p, err := b.Placement(ctx, ns)
		if err == nil && p.Owner != "replica" {
			err = fmt.Errorf("owner %s revoked %d successor %q", p.Owner, p.Revoked, p.Successor)
		}
		return err
	})
	next := sendWrite(t, ctx, b, spanWrite("next"))
	if next.Sequence != last.Sequence+1 {
		t.Fatalf("successor sequence %d after %d", next.Sequence, last.Sequence)
	}
	checkSpan(t, ctx, b, "last", next.CommitToken, true)

	until("add the old owner", func() error {
		p, err := b.Placement(ctx, ns)
		if err == nil {
			_, err = b.AddStandby(ctx, ns, "owner", p.Revision)
		}
		return err
	})
	until("rejoin", func() error { return a.WaitApplied(ctx, ns, next.CommitToken) })
	checkSpan(t, ctx, a, "last", next.CommitToken, true)
	checkSpan(t, ctx, a, "next", next.CommitToken, true)
}
