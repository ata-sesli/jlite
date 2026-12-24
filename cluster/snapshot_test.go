package cluster

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
)

// An owner reports a transaction from before its vote is recorded until its
// resolution is applied, also after a restart, and only to readers of a
// member the transaction writes there.
func TestTransactionStates(t *testing.T) {
	x := openFixedWith(t, txStoreConfig)
	ctx := t.Context()
	main, both := []jlite.StoreSpec{{}}, []jlite.StoreSpec{{}, txStoreSpec}
	states := func(members ...jlite.StoreSpec) map[string]txState {
		t.Helper()
		n, err := x.a.node("alpha")
		testkit.Check(t, err)
		return n.unresolvedTx(members)
	}
	for _, decision := range []string{txCommit, txAbort} {
		object, _ := txObject(t, "alpha", decision)
		batch := txBatch(decision)
		batch["alpha"] = []jlite.Mutation{object}
		d, err := x.left.begin(ctx, newXID(), batch)
		testkit.Check(t, err)
		if got := states(both...); len(got) != 0 {
			t.Fatalf("before prepare: %+v", got)
		}
		prepared := x.prepare(t, d.key())
		want := map[string]txState{d.key(): {Parts: map[string][]jlite.StoreSpec{"alpha": {txStoreSpec}, "beta": main}}}
		check := func(when string) {
			t.Helper()
			if got := states(both...); !reflect.DeepEqual(got, want) {
				t.Fatalf("%s: %+v, want %+v", when, got, want)
			}
			if got := states(main...); len(got) != 0 {
				t.Fatalf("%s: a reader of main sees %+v", when, got)
			}
		}
		check("prepared")
		_, err = x.left.decide(ctx, prepared, decision)
		testkit.Check(t, err)
		check("decided")
		testkit.Check(t, x.a.Close())
		x.a = managedOpen(t, x.ad, x.config("owner"), x.o)
		x.left = txOpen(t, x.a)
		check("after a restart")
		decided, err := x.left.read(ctx, d.key())
		testkit.Check(t, err)
		_, err = x.left.takeover(ctx, d.key(), decided.revision)
		testkit.Check(t, err)
		// Applied here, while the hold still waits for the other participant.
		if done := txAwait(t, x.left, d.key(), func(d txRecord) bool { return d.Parts[0].Resolved }); done.Complete {
			t.Fatalf("complete: %+v", done)
		}
		if got := states(both...); len(got) != 0 {
			t.Fatalf("resolved: %+v", got)
		}
		txProgress(t, d.key(), x.left, x.right)
		awaitFree(t, x.a, "alpha")
		awaitFree(t, x.b, "beta")
	}

	// A no leaves nothing behind.
	batch := txBatch("no")
	batch["alpha"] = []jlite.Mutation{{Operation: jlite.Insert, Table: "missing", Row: testkit.Row(map[string]string{"id": "1"})}}
	d, err := x.left.begin(ctx, newXID(), batch)
	testkit.Check(t, err)
	txAwait(t, x.left, d.key(), func(d txRecord) bool { return d.Parts[0].Rejected || d.Decision != "" })
	if got := states(both...); len(got) != 0 {
		t.Fatalf("rejected: %+v", got)
	}
}

func setSnapshotStep(t *testing.T, f func(attempt int)) {
	t.Helper()
	snapshotStep.Store(&f)
	t.Cleanup(func() { snapshotStep.Store(nil) })
}

// txKeys reads the key both transaction namespaces hold.
func txKeys() []jlite.ReadRequest {
	return []jlite.ReadRequest{{Namespace: "alpha", Key: "key"}, {Namespace: "beta", Key: "key"}}
}

func txValues(rs []jlite.ReadResult) []string {
	var out []string
	for _, r := range rs {
		out = append(out, string(r.Value))
	}
	return out
}

func TestReadSnapshot(t *testing.T) {
	x := openFixedWith(t, txStoreConfig)
	c := managedOpen(t, t.TempDir(), x.config("replica"), x.o)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	object, id := txObject(t, "alpha", "stored")
	w, err := x.a.Write(ctx, jlite.WriteRequest{Namespace: "alpha", RequestID: "one", Mutations: append(txBatch("a")["alpha"], object)})
	testkit.Check(t, err)
	_, err = x.b.Write(ctx, jlite.WriteRequest{Namespace: "beta", RequestID: "one", Mutations: txBatch("b")["beta"]})
	testkit.Check(t, err)

	// Any node serves the call, in the order of the reads.
	reads := []jlite.ReadRequest{
		{Namespace: "beta", Key: "key"},
		{Namespace: "alpha", Store: txStoreName, Object: id},
		{Namespace: "beta", Key: "none"},
		{Namespace: "alpha", Key: "key", CommitToken: w.CommitToken},
	}
	for name, r := range map[string]*Runtime{"owner": x.a, "other": x.b, "replica": c} {
		got, err := r.ReadSnapshot(ctx, reads)
		if err != nil || len(got) != 4 || string(got[0].Value) != "b" || !got[1].Found || got[2].Found || string(got[3].Value) != "a" {
			t.Fatalf("%s: %+v %v", name, got, err)
		}
		if got, err = r.ReadSnapshot(ctx, reads[3:]); err != nil || string(got[0].Value) != "a" {
			t.Fatalf("%s alone: %+v %v", name, got, err)
		}
	}

	many := func(n, namespaces int) (out []jlite.ReadRequest) {
		for i := range n {
			out = append(out, jlite.ReadRequest{Namespace: string(rune('a' + i%namespaces)), Key: "key"})
		}
		return out
	}
	for what, reads := range map[string][]jlite.ReadRequest{"none": nil, "65 reads": many(65, 1), "17 namespaces": many(17, 17)} {
		if _, err := c.ReadSnapshot(ctx, reads); !errors.Is(err, jlite.ErrInvalidRequest) {
			t.Fatalf("%s: %v", what, err)
		}
	}
	if _, err := c.ReadSnapshot(ctx, append(txKeys(), jlite.ReadRequest{Namespace: "gamma", Key: "key"})); !errors.Is(err, jlite.ErrUnknownNamespace) {
		t.Fatalf("unknown namespace: %v", err)
	}
	if _, err := c.ReadSnapshot(ctx, []jlite.ReadRequest{{Namespace: "alpha", Key: "key", OwnershipEpoch: 9}}); !errors.Is(err, jlite.ErrOwnershipEpoch) {
		t.Fatalf("another epoch: %v", err)
	}
	if _, err := c.ReadSnapshot(ctx, []jlite.ReadRequest{{Namespace: "alpha", Table: "missing", PrimaryKey: testkit.Row(map[string]string{"id": "1"})}, reads[0]}); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("unknown table: %v", err)
	}

	// The chain's head decides whether an owner's answer counts.
	g := authorityGrant{namespace: "alpha", owner: "owner", identity: "identity", epoch: 3}
	record := func(kind string, epoch uint64) authorityRecord {
		return authorityRecord{Kind: kind, Namespace: g.namespace, Owner: g.owner, Identity: g.identity, Epoch: epoch, Token: w.CommitToken}
	}
	cut, err := engine.DecodeToken(w.CommitToken)
	testkit.Check(t, err)
	none, past, other := cut, cut, cut
	none.K, past.K, other.HistoryID = 0, cut.K+1, strings.Repeat("0", 32)
	for name, tc := range map[string]struct {
		seq  uint64
		last authorityRecord
		pos  zova.ReplicationPosition
		want error
	}{
		"confirmed":                {1, record(confirmRecord, 3), cut, nil},
		"behind the read":          {1, record(confirmRecord, 3), past, jlite.ErrUnconfirmed},
		"another history":          {1, record(confirmRecord, 3), other, jlite.ErrUnconfirmed},
		"revoked":                  {1, record(revokeRecord, 3), cut, jlite.ErrOwnerRevoked},
		"replaced":                 {1, record(confirmRecord, 4), cut, jlite.ErrOwnerFenced},
		"new grant, no commit":     {1, record(revokeRecord, 2), none, nil},
		"new namespace, no commit": {0, authorityRecord{}, none, nil},
		"out of date":              {1, record(revokeRecord, 2), cut, jlite.ErrUnconfirmed},
		"out of date, no commit":   {1, record(confirmRecord, 2), none, jlite.ErrUnconfirmed},
	} {
		if err := g.covers(tc.seq, tc.last, tc.pos); !errors.Is(err, tc.want) {
			t.Errorf("%s: %v, want %v", name, err, tc.want)
		}
	}
}

// A write between the reads and their check forces another round, so the
// result is never older than the check. A namespace that keeps changing ends
// in ErrSnapshotConflict.
func TestSnapshotConflict(t *testing.T) {
	x := openFixedWith(t, txStoreConfig)
	ctx := t.Context()
	put := func(value string) {
		t.Helper()
		_, err := x.b.Write(ctx, jlite.WriteRequest{Namespace: "beta", RequestID: value, Mutations: txBatch(value)["beta"]})
		testkit.Check(t, err)
	}
	attempts, writes := 0, 1
	setSnapshotStep(t, func(attempt int) {
		if attempts++; attempt < writes {
			put(fmt.Sprint("value-", attempts))
		}
	})
	got, err := x.a.ReadSnapshot(ctx, txKeys())
	if err != nil || attempts != 2 || !slices.Equal(txValues(got), []string{"", "value-1"}) {
		t.Fatalf("one write: %d attempts, %q %v", attempts, txValues(got), err)
	}

	// Changes to a member that isn't read, or to the only namespace, don't
	// matter.
	attempts = 0
	got, err = x.a.ReadSnapshot(ctx, []jlite.ReadRequest{txKeys()[0], {Namespace: "beta", Store: txStoreName, Object: strings.Repeat("0", 64)}})
	if err != nil || attempts != 1 {
		t.Fatalf("write beside: %d attempts, %+v %v", attempts, got, err)
	}
	attempts = 100
	got, err = x.a.ReadSnapshot(ctx, txKeys()[1:])
	if err != nil || attempts != 101 || string(got[0].Value) != "value-1" {
		t.Fatalf("one namespace: %d attempts, %q %v", attempts, txValues(got), err)
	}

	writes = 1 << 30
	wait, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if _, err = x.a.ReadSnapshot(wait, txKeys()); !errors.Is(err, jlite.ErrSnapshotConflict) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("constant writes: %v", err)
	}
	m, err := x.a.Metrics()
	if err != nil || m.Reads.Snapshots != 3 || m.Reads.SnapshotConflicts != 1 || m.Reads.SnapshotRetries < 2 {
		t.Fatalf("metrics: %+v %v", m.Reads, err)
	}
}

// A snapshot shows a transaction in every namespace or in none: not while it
// is prepared, and only after the last participant applied it. Single reads
// mix the two.
func TestSnapshotTransaction(t *testing.T) {
	x := openFixedWith(t, txStoreConfig)
	ctx := t.Context()
	old := []string{"", ""}
	for _, decision := range []string{txCommit, txAbort} {
		d, err := x.left.begin(ctx, newXID(), txBatch(decision))
		testkit.Check(t, err)
		snapshot := func(when string, want []string) {
			t.Helper()
			for name, r := range map[string]*Runtime{"alpha": x.a, "beta": x.b} {
				got, err := r.ReadSnapshot(ctx, txKeys())
				if err != nil || !slices.Equal(txValues(got), want) {
					t.Fatalf("%s %s on %s's owner: %q %v", decision, when, name, txValues(got), err)
				}
			}
		}
		snapshot("begun", old)
		prepared := x.prepare(t, d.key())
		snapshot("prepared", old)
		_, err = x.left.decide(ctx, prepared, decision)
		testkit.Check(t, err)
		snapshot("decided", old)

		// Alpha applied it and beta did not.
		txAwait(t, x.left, d.key(), func(d txRecord) bool { return d.Parts[0].Resolved })
		want := old
		if decision == txCommit {
			want = []string{decision, decision}
			txRead(t, x.left, "alpha", decision)
			txRead(t, x.right, "beta", old[1])
		}
		wait, cancel := context.WithTimeout(ctx, time.Second)
		_, err = x.a.ReadSnapshot(wait, txKeys())
		cancel()
		if !errors.Is(err, jlite.ErrSnapshotConflict) {
			t.Fatalf("%s half applied: %v", decision, err)
		}
		// Beta alone, or with a member the transaction doesn't write, is
		// whole.
		beside := []jlite.ReadRequest{txKeys()[1], {Namespace: "alpha", Store: txStoreName, Object: strings.Repeat("0", 64)}}
		for _, reads := range [][]jlite.ReadRequest{beside[:1], beside} {
			if got, err := x.a.ReadSnapshot(ctx, reads); err != nil || string(got[0].Value) != old[1] {
				t.Fatalf("%s beside: %q %v", decision, txValues(got), err)
			}
		}
		type outcome struct {
			got []jlite.ReadResult
			err error
		}
		done := make(chan outcome, 1)
		go func() {
			got, err := x.a.ReadSnapshot(ctx, txKeys())
			done <- outcome{got, err}
		}()
		select {
		case o := <-done:
			t.Fatalf("%s half applied: returned %q %v", decision, txValues(o.got), o.err)
		case <-time.After(300 * time.Millisecond):
		}
		x.resolveBeta(t, d.key(), want[1])
		if o := <-done; o.err != nil || !slices.Equal(txValues(o.got), want) {
			t.Fatalf("%s applied: %q %v", decision, txValues(o.got), o.err)
		}
		old = want
		txProgress(t, d.key(), x.left, x.right)
		snapshot("complete", old)
	}
}

// A transaction that a namespace applies during its check shows there or in
// its list of unresolved ones, never in neither.
func TestSnapshotAppliedDuringCheck(t *testing.T) {
	x := openFixedWith(t, txStoreConfig)
	d, err := x.left.begin(t.Context(), newXID(), txBatch("new"))
	testkit.Check(t, err)
	_, err = x.left.decide(t.Context(), x.prepare(t, d.key()), txCommit)
	testkit.Check(t, err)
	// Alpha applied it and beta did not.
	txAwait(t, x.left, d.key(), func(d txRecord) bool { return d.Parts[0].Resolved })

	checking, applied := make(chan struct{}), make(chan struct{})
	var once sync.Once
	step := func(namespace string) {
		if namespace == "beta" {
			once.Do(func() {
				close(checking)
				<-applied
			})
		}
	}
	snapshotCheckStep.Store(&step)
	t.Cleanup(func() { snapshotCheckStep.Store(nil) })
	var got []jlite.ReadResult
	done := make(chan struct{})
	go func() {
		defer close(done)
		got, err = x.b.ReadSnapshot(t.Context(), txKeys())
	}()
	select {
	case <-checking:
	case <-done:
		t.Fatalf("beta was not checked: %q %v", txValues(got), err)
	}
	x.resolveBeta(t, d.key(), "new")
	close(applied)
	<-done
	if err != nil || !slices.Equal(txValues(got), []string{"new", "new"}) {
		t.Fatalf("applied during the check: %q %v", txValues(got), err)
	}
}

// Every view a transaction writes must have it prepared, or the ones that
// list it wait.
func TestSnapshotOutwait(t *testing.T) {
	main := []jlite.StoreSpec{{}}
	parts := map[string][]jlite.StoreSpec{"alpha": main, "beta": main}
	list := func(resolving bool) map[string]txState {
		return map[string]txState{"t": {Parts: parts, Resolving: resolving}}
	}
	for name, tc := range map[string]struct {
		alpha, beta map[string]txState
		betaReads   jlite.StoreSpec
		stale       [2]bool
	}{
		"prepared in both":     {alpha: list(false), beta: list(false)},
		"unknown to one":       {beta: list(false), stale: [2]bool{false, true}},
		"resolving in one":     {alpha: list(true), beta: list(false), stale: [2]bool{true, true}},
		"resolving, rest gone": {alpha: list(true), stale: [2]bool{true, false}},
		"other member read":    {alpha: list(true), betaReads: txStoreSpec},
	} {
		views := []*snapshotView{{namespace: "alpha"}, {namespace: "beta"}}
		views[0].View.Marks.Members = []engine.MemberMark{{}}
		views[1].View.Marks.Members = []engine.MemberMark{{Member: tc.betaReads}}
		views[0].Unresolved, views[1].Unresolved = tc.alpha, tc.beta
		outwaitTx(views)
		for i, v := range views {
			if v.stale != tc.stale[i] || (len(v.after) == 1) != tc.stale[i] {
				t.Errorf("%s: view %d stale %v after %v", name, i, v.stale, v.after)
			}
		}
	}
}

// With direct reads, any replica of the control stream answers, also one that
// is behind. The ownership check needs the leader's answer.
func TestControlRefusesDirectReads(t *testing.T) {
	o, _ := recoveryCluster(t)
	r := managedOpen(t, t.TempDir(), managedConfig("owner"), o)
	ctx := t.Context()
	js, err := r.controlBroker(ctx)
	testkit.Check(t, err)
	s, err := js.Stream(ctx, controlName)
	testkit.Check(t, err)
	cfg := s.CachedInfo().Config
	cfg.AllowDirect = true
	_, err = js.UpdateStream(ctx, cfg)
	testkit.Check(t, err)
	if _, err = r.control(ctx, false); !errors.Is(err, jlite.ErrStreamPolicy) {
		t.Fatalf("direct reads: %v", err)
	}
}
