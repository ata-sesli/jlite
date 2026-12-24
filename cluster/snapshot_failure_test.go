package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
	"jlite/internal/transfer"
)

// snapshotRig has alpha's owner a behind a broker connection that can be cut,
// b, which takes alpha over when a is gone, and c, which owns beta. Both
// namespaces have a vector store, and the transaction workers run.
type snapshotRig struct {
	t       *testing.T
	ctx     context.Context
	o       NodeOptions
	a, b, c *Runtime
	cut     func(bool)
}

func snapshotConfig(node string) jlite.Config {
	c := txConfig(node)
	c.Namespaces[0].Replicas = []string{"replica", "other"}
	for i := range c.Namespaces {
		c.Namespaces[i].Stores = []jlite.StoreSpec{{Role: "vector", Name: "default"}}
	}
	return c.Normalized()
}

func openSnapshotRig(t *testing.T) *snapshotRig {
	t.Helper()
	o, _ := threeBrokers(t)
	replicatedControl(t, o, snapshotConfig("owner"))
	txWorkerOff = false
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	t.Cleanup(cancel)
	x := &snapshotRig{t: t, ctx: ctx, o: o}
	isolated, cut := pausableBroker(t, o)
	x.cut = cut
	auto := o
	auto.FailoverAfter = time.Second
	x.a = managedOpen(t, t.TempDir(), snapshotConfig("owner"), isolated)
	x.b = managedOpen(t, t.TempDir(), snapshotConfig("replica"), auto)
	x.c = managedOpen(t, t.TempDir(), snapshotConfig("other"), o)
	testkit.Check(t, x.b.ProvisionTransactions(ctx))
	for _, ns := range []string{"alpha", "beta"} {
		x.write(x.b, ns, "collection", jlite.Mutation{Operation: jlite.VectorCollectionCreate, Collection: "docs", Dimensions: 1, Metric: "l2"})
	}
	x.nominate(x.a, "replica")
	return x
}

// write repeats one request until it succeeds.
func (x *snapshotRig) write(r *Runtime, ns, id string, ms ...jlite.Mutation) {
	x.t.Helper()
	eventually(x.t, x.ctx, "write "+id, func() error {
		_, err := r.Write(x.ctx, jlite.WriteRequest{Namespace: ns, RequestID: id, Mutations: ms})
		return err
	})
}

func (x *snapshotRig) nominate(owner *Runtime, node string) (p jlite.Placement) {
	x.t.Helper()
	eventually(x.t, x.ctx, "nominate "+node, func() (err error) {
		if p, err = owner.Placement(x.ctx, "alpha"); err == nil {
			p, err = owner.NominateStandby(x.ctx, "alpha", node, p.Revision)
		}
		return err
	})
	return p
}

func (x *snapshotRig) owns(node string) {
	x.t.Helper()
	eventually(x.t, x.ctx, "alpha owned by "+node, func() error {
		p, err := x.c.Placement(x.ctx, "alpha")
		if err == nil && (p.Owner != node || fenced(p)) {
			err = jlite.ErrPlacementConflict
		}
		return err
	})
}

// move switches alpha over to another node.
func (x *snapshotRig) move(from *Runtime, to string) {
	x.t.Helper()
	x.nominate(from, to)
	eventually(x.t, x.ctx, "move to "+to, func() error {
		err := from.DrainNamespace(x.ctx, "alpha")
		if err == nil {
			var p jlite.Placement
			if p, err = from.Placement(x.ctx, "alpha"); err == nil && p.Owner == from.cfg.NodeID && !fenced(p) {
				_, err = from.Switchover(x.ctx, "alpha", to, p.Revision)
			}
		}
		return err
	})
	x.owns(to)
}

// serves waits until alpha answers reads sent to its new owner.
func (x *snapshotRig) serves() {
	x.t.Helper()
	eventually(x.t, x.ctx, "read alpha", func() error {
		_, err := x.b.Read(x.ctx, txKeys()[0])
		if err == nil {
			_, err = x.c.Read(x.ctx, txKeys()[0])
		}
		return err
	})
}

// stepDown makes a stream's leader give up its place.
func (x *snapshotRig) stepDown(stream string) {
	x.t.Helper()
	nc, _, err := transfer.ConnectBroker(x.o.Broker, "_JLITE_REPLY.stepdown")
	testkit.Check(x.t, err)
	defer nc.Close()
	_, err = nc.Request("$JS.API.STREAM.LEADER.STEPDOWN."+stream, nil, 5*time.Second)
	testkit.Check(x.t, err)
}

func (x *snapshotRig) delete(owner *Runtime, ns string) {
	x.t.Helper()
	eventually(x.t, x.ctx, "delete "+ns, func() error {
		p, err := owner.Placement(x.ctx, ns)
		if err == nil {
			p, err = owner.DeleteNamespace(x.ctx, ns, p.Revision)
		}
		if p.Deleted {
			err = nil
		}
		return err
	})
}

func snapshotTables(columns ...string) []jlite.TableSpec {
	t := jlite.TableSpec{Name: "extra", PrimaryKey: []string{"id"}, Columns: []jlite.ColumnSpec{{Name: "id", Type: "integer"}}}
	for _, c := range columns {
		t.Columns = append(t.Columns, jlite.ColumnSpec{Name: c, Type: "text"})
	}
	return []jlite.TableSpec{t}
}

// Whatever happens to alpha between the reads and their check, the call
// notices it: it reads alpha again, or fails once alpha is gone.
func TestSnapshotInterrupted(t *testing.T) {
	x := openSnapshotRig(t)
	put := func(r *Runtime, value string) {
		t.Helper()
		x.write(r, "alpha", "put-"+value, txBatch(value)["alpha"]...)
	}
	put(x.b, "first")
	x.write(x.b, "beta", "first", txBatch("first")["beta"]...)
	x.serves()
	graph := []jlite.StoreSpec{{Role: "graph"}}
	owner := x.a
	want := "first"
	for _, tc := range []struct {
		name string
		do   func()
	}{
		{"write", func() { put(x.b, "written"); want = "written" }},
		{"schema change", func() {
			_, err := owner.ChangeSchema(x.ctx, "alpha", snapshotTables())
			testkit.Check(t, err)
		}},
		{"store added", func() {
			_, err := owner.AddStores(x.ctx, "alpha", graph)
			testkit.Check(t, err)
		}},
		{"store removed", func() {
			_, err := owner.RemoveStores(x.ctx, "alpha", graph)
			testkit.Check(t, err)
		}},
		{"failover", func() {
			x.cut(true)
			x.owns("replica")
			x.serves()
			owner = x.b
		}},
		{"switchover", func() {
			x.move(x.b, "other")
			x.serves()
			owner = x.c
		}},
	} {
		attempts := 0
		setSnapshotStep(t, func(attempt int) {
			if attempts++; attempt == 0 {
				tc.do()
			}
		})
		got, err := x.c.ReadSnapshot(x.ctx, txKeys())
		if err != nil || attempts < 2 || !slices.Equal(txValues(got), []string{want, "first"}) {
			t.Fatalf("%s: %d attempts, %q %v", tc.name, attempts, txValues(got), err)
		}
	}
	setSnapshotStep(t, func(attempt int) {
		if attempt == 0 {
			x.delete(owner, "alpha")
		}
	})
	for range 2 {
		if got, err := x.b.ReadSnapshot(x.ctx, txKeys()); !errors.Is(err, jlite.ErrNamespaceDeleted) {
			t.Fatalf("deletion: %q %v", txValues(got), err)
		}
	}
}

// An owner that was cut off or revoked between its answer and the check
// fails the call, whoever makes it, even for its only namespace.
func TestSnapshotLostOwner(t *testing.T) {
	o, _ := threeBrokers(t)
	o.RefreshBytes = 0
	o.Broker.RequestTimeout = 2 * time.Second
	replicatedControl(t, o, managedConfig("owner"))
	isolated, pause := pausableBroker(t, o)
	owner, other, n := authorityRig(t, o, isolated)
	ctx := t.Context()
	one, err := n.Write(ctx, authWrite("one"))
	testkit.Check(t, err)
	reads := []jlite.ReadRequest{{Namespace: authNS, Key: authWrite("one").Mutations[0].Key}}
	check := func(r *Runtime) error {
		wait, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		got, err := r.ReadSnapshot(wait, reads)
		if err == nil && !got[0].Found {
			t.Fatal("the confirmed write is missing")
		}
		return err
	}
	for _, r := range []*Runtime{owner, other} {
		testkit.Check(t, check(r))
	}
	setSnapshotStep(t, func(int) { pause(true) })
	for _, r := range []*Runtime{owner, other} {
		if err := check(r); err == nil {
			t.Fatalf("%s read a cut-off owner", r.cfg.NodeID)
		}
	}
	setSnapshotStep(t, func(int) {})
	pause(false)
	eventually(t, ctx, "reconnect", func() error { return errors.Join(check(owner), check(other)) })

	// Revoking appends to the chain and then changes the placement. In
	// between only the chain tells.
	grant := authorityGrant{namespace: authNS, owner: owner.cfg.NodeID, identity: owner.controller.identity, epoch: n.epoch}
	setSnapshotStep(t, func(int) {
		_, _, err := other.revoke(ctx, grant)
		testkit.Check(t, err)
	})
	for _, r := range []*Runtime{owner, other} {
		if err := check(r); !errors.Is(err, jlite.ErrOwnerRevoked) {
			t.Fatalf("%s read an owner revoked in the chain: %v", r.cfg.NodeID, err)
		}
	}

	// The owner has not reconciled, so the placement and the chain tell.
	setSnapshotStep(t, func(int) {
		grant, err := other.Placement(ctx, authNS)
		testkit.Check(t, err)
		revoked, err := other.RevokeOwner(ctx, authNS, grant.Revision)
		testkit.Check(t, err)
		if revoked.FenceToken != one.CommitToken {
			t.Fatalf("revoked at %q, want %q", revoked.FenceToken, one.CommitToken)
		}
	})
	for _, r := range []*Runtime{owner, other, owner} {
		if err := check(r); err == nil {
			t.Fatalf("%s read a revoked owner", r.cfg.NodeID)
		}
	}
}

// snapshotLoad moves amounts between alpha and beta in transactions over main
// and a store, writes both members of each namespace together, and writes
// alpha and beta in order, while checkers take snapshots.
type snapshotLoad struct {
	x *snapshotRig
	// last and later are the newest ordered writes that finished.
	last, later           atomic.Int64
	transfers, spans      atomic.Int64
	snapshots, refused    [3]atomic.Int64
	deleted               atomic.Bool
	errs                  sync.Map
	violation             atomic.Pointer[string]
	stop                  chan struct{}
	stopWriters, checkers sync.WaitGroup
}

const snapshotTotal = 1000

func (l *snapshotLoad) violate(format string, args ...any) {
	s := fmt.Sprintf(format, args...)
	l.violation.CompareAndSwap(nil, &s)
}

func (l *snapshotLoad) running() bool {
	select {
	case <-l.stop:
		return false
	default:
		return l.x.ctx.Err() == nil && l.violation.Load() == nil
	}
}

func number(op jlite.Operation, key string, n int64) jlite.Mutation {
	m := jlite.Mutation{Operation: op, Key: key}
	if op == jlite.VectorPut {
		m.Collection, m.Vector = "docs", []float32{float32(n)}
	} else {
		m.Value = strconv.AppendInt(nil, n, 10)
	}
	return m
}

// both holds a number in main and in the vector store.
func both(key string, n int64) []jlite.Mutation {
	return []jlite.Mutation{number(jlite.Put, key, n), number(jlite.VectorPut, key, n)}
}

func (l *snapshotLoad) start() {
	l.stop = make(chan struct{})
	x := l.x
	for _, key := range []string{"balance-0", "balance-1"} {
		x.write(x.b, "alpha", key, both(key, snapshotTotal)...)
		x.write(x.b, "beta", key, both(key, 0)...)
	}
	for _, ns := range []string{"alpha", "beta"} {
		x.write(x.b, ns, "span", both("span", 0)...)
		x.write(x.b, ns, "order", number(jlite.Put, "order", 0))
	}
	writer := func(f func(i int64)) {
		l.stopWriters.Add(1)
		go func() {
			defer l.stopWriters.Done()
			for i := int64(1); l.running(); i++ {
				f(i)
			}
		}()
	}
	for i, r := range []*Runtime{x.b, x.c} {
		key := fmt.Sprint("balance-", i)
		writer(func(i int64) { l.transfer(r, key, i) })
	}
	send := func(r *Runtime, ns, id string, ms ...jlite.Mutation) bool {
		for l.running() {
			ctx, cancel := context.WithTimeout(x.ctx, 5*time.Second)
			_, err := r.Write(ctx, jlite.WriteRequest{Namespace: ns, RequestID: id, Mutations: ms})
			cancel()
			if err == nil {
				return true
			}
			l.note("write", err)
			time.Sleep(10 * time.Millisecond)
		}
		return false
	}
	writer(func(i int64) {
		if send(x.c, "alpha", fmt.Sprint("order-", i), number(jlite.Put, "order", i)) {
			l.last.Store(i)
			if send(x.b, "beta", fmt.Sprint("order-", i), number(jlite.Put, "order", i)) {
				l.later.Store(i)
			}
		}
		time.Sleep(200 * time.Millisecond)
	})
	for _, ns := range []string{"alpha", "beta"} {
		writer(func(i int64) {
			if send(x.b, ns, fmt.Sprint("span-", i), both("span", i)...) {
				l.spans.Add(1)
			}
			time.Sleep(300 * time.Millisecond)
		})
	}
	for i, r := range []*Runtime{x.a, x.b, x.c} {
		l.checkers.Add(1)
		go func() {
			defer l.checkers.Done()
			for l.running() {
				l.check(i, r)
			}
		}()
	}
}

// transfer commits one transfer, whatever happens to its attempts.
func (l *snapshotLoad) transfer(r *Runtime, key string, i int64) {
	for l.running() {
		req := jlite.TransactionRequest{ID: jlite.NewTransactionID(), Writes: []jlite.TransactionWrite{
			{Namespace: "alpha", Mutations: both(key, snapshotTotal-i)},
			{Namespace: "beta", Mutations: both(key, i)},
		}}
		for l.running() {
			ctx, cancel := context.WithTimeout(l.x.ctx, 5*time.Second)
			_, err := r.Transact(ctx, req)
			cancel()
			if err == nil {
				l.transfers.Add(1)
				return
			}
			l.note("transfer", err)
			if errors.Is(err, jlite.ErrTransactionAborted) || errors.Is(err, jlite.ErrNamespaceDeleted) {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (l *snapshotLoad) note(what string, err error) {
	s := what + ": " + err.Error()
	if len(s) > 160 {
		s = s[:160]
	}
	n, _ := l.errs.LoadOrStore(s, new(atomic.Int64))
	n.(*atomic.Int64).Add(1)
}

func loadReads() []jlite.ReadRequest {
	var out []jlite.ReadRequest
	for _, ns := range []string{"alpha", "beta"} {
		for _, key := range []string{"balance-0", "balance-1", "span"} {
			out = append(out, jlite.ReadRequest{Namespace: ns, Key: key}, jlite.ReadRequest{Namespace: ns, Collection: "docs", Key: key})
		}
		out = append(out, jlite.ReadRequest{Namespace: ns, Key: "order"})
	}
	return out
}

// check takes one snapshot and compares what must agree.
func (l *snapshotLoad) check(node int, r *Runtime) {
	last, later, deleted := l.last.Load(), l.later.Load(), l.deleted.Load()
	ctx, cancel := context.WithTimeout(l.x.ctx, 3*time.Second)
	defer cancel()
	got, err := r.ReadSnapshot(ctx, loadReads())
	if err != nil {
		l.refused[node].Add(1)
		l.note("snapshot", err)
		time.Sleep(10 * time.Millisecond)
		return
	}
	if deleted {
		l.violate("%s read a deleted namespace", r.cfg.NodeID)
	}
	l.snapshots[node].Add(1)
	var ns [2]map[string]int64
	for i := range ns {
		part := got[i*7 : i*7+7]
		ns[i] = map[string]int64{}
		for j, key := range []string{"balance-0", "balance-1", "span"} {
			n, err := strconv.ParseInt(string(part[2*j].Value), 10, 64)
			if err != nil || len(part[2*j+1].Vector) != 1 || int64(part[2*j+1].Vector[0]) != n {
				l.violate("%s %s: main has %q and the store %v", r.cfg.NodeID, key, part[2*j].Value, part[2*j+1].Vector)
				return
			}
			ns[i][key] = n
		}
		ns[i]["order"], _ = strconv.ParseInt(string(part[6].Value), 10, 64)
	}
	for _, key := range []string{"balance-0", "balance-1"} {
		if ns[0][key]+ns[1][key] != snapshotTotal {
			l.violate("%s %s: %d and %d", r.cfg.NodeID, key, ns[0][key], ns[1][key])
		}
	}
	if ns[1]["order"] > ns[0]["order"] {
		l.violate("%s: write %d without %d before it", r.cfg.NodeID, ns[1]["order"], ns[0]["order"])
	}
	if ns[0]["order"] < last || ns[1]["order"] < later {
		l.violate("%s: writes %d and %d finished before the call, which shows %d and %d", r.cfg.NodeID, last, later, ns[0]["order"], ns[1]["order"])
	}
}

// more waits until each of nodes took n further snapshots.
func (l *snapshotLoad) more(when string, n int64, nodes ...int) {
	l.x.t.Helper()
	start := time.Now()
	from, refused := [3]int64{}, [3]int64{}
	for i := range from {
		from[i], refused[i] = l.snapshots[i].Load(), l.refused[i].Load()
	}
	transfers := l.transfers.Load()
	eventually(l.x.t, l.x.ctx, "snapshots "+when, func() error {
		if v := l.violation.Load(); v != nil {
			l.x.t.Fatalf("%s: %s", when, *v)
		}
		for _, i := range nodes {
			if got := l.snapshots[i].Load() - from[i]; got < n {
				l.report(when)
				return fmt.Errorf("node %d took %d", i, got)
			}
		}
		if l.transfers.Load() < transfers+3 {
			return errors.New("no transfers")
		}
		return nil
	})
	took, failed := [3]int64{}, [3]int64{}
	for i := range from {
		took[i], failed[i] = l.snapshots[i].Load()-from[i], l.refused[i].Load()-refused[i]
	}
	l.x.t.Logf("%s: %v, %d transfers, snapshots %v, refused %v", when, time.Since(start).Round(time.Millisecond), l.transfers.Load()-transfers, took, failed)
}

func (l *snapshotLoad) report(when string) {
	if l.x.ctx.Err() == nil {
		return
	}
	l.errs.Range(func(k, v any) bool { l.x.t.Logf("%s: %d times %s", when, v.(*atomic.Int64).Load(), k); return true })
}

// Snapshots stay whole while transfers and spanning writes run and the
// cluster changes: schema and stores, stream leaders, a cut-off owner that
// is replaced, a planned move and a deletion. A call that succeeds always
// shows one moment no older than its start.
func TestSnapshotUnderFailures(t *testing.T) {
	x := openSnapshotRig(t)
	l := &snapshotLoad{x: x}
	l.start()
	defer func() { l.stopWriters.Wait(); l.checkers.Wait() }()
	stop := sync.OnceFunc(func() { close(l.stop) })
	defer stop()
	l.more("steady", 20, 0, 1, 2)

	// Single reads do mix transfers, so the check can tell.
	mixed := 0
	for range 2000 {
		var sum int64
		for _, ns := range []string{"alpha", "beta"} {
			got, err := x.c.Read(x.ctx, jlite.ReadRequest{Namespace: ns, Key: "balance-0"})
			testkit.Check(t, err)
			n, err := strconv.ParseInt(string(got.Value), 10, 64)
			testkit.Check(t, err)
			sum += n
		}
		if sum != snapshotTotal {
			mixed++
			if mixed == 3 {
				break
			}
		}
	}
	if mixed == 0 {
		t.Fatal("single reads never mixed a transfer")
	}

	_, err := x.a.ChangeSchema(x.ctx, "alpha", snapshotTables())
	testkit.Check(t, err)
	_, err = x.c.ChangeSchema(x.ctx, "beta", snapshotTables("note"))
	testkit.Check(t, err)
	l.more("after schema changes", 10, 0, 1, 2)
	for range 2 {
		// Zova refuses a store change until the last removal's cut is out.
		for _, change := range []func(context.Context, string, []jlite.StoreSpec) (jlite.SchemaResult, error){x.a.AddStores, x.a.RemoveStores} {
			eventually(t, x.ctx, "store change", func() error {
				_, err := change(x.ctx, "alpha", []jlite.StoreSpec{{Role: "graph"}})
				if engine.ZovaStatus(err) != zova.StatusBusy {
					testkit.Check(t, err)
				}
				return err
			})
		}
	}
	l.more("after store changes", 10, 0, 1, 2)

	for range 3 {
		x.stepDown(controlName)
		x.stepDown(txStream)
		l.more("after leader changes", 5, 0, 1, 2)
	}

	// An owner cut off after it confirmed a commit and before it published it
	// leaves its standby behind the confirmed cut, so nobody takes over. It
	// has to come back and publish, and is cut off again.
	eventually(t, x.ctx, "failover", func() error {
		x.cut(true)
		for start := time.Now(); time.Since(start) < 8*time.Second; time.Sleep(50 * time.Millisecond) {
			if p, err := x.c.Placement(x.ctx, "alpha"); err == nil && p.Owner == "replica" && !fenced(p) {
				return nil
			}
		}
		x.cut(false)
		l.more("after a missed failover", 5, 0, 1, 2)
		return errors.New("alpha was not taken over")
	})
	l.more("after the failover", 10, 1, 2)
	x.cut(false)
	l.more("after the old owner came back", 10, 0, 1, 2)

	x.move(x.b, "other")
	l.more("after the switchover", 10, 0, 1, 2)

	x.delete(x.c, "alpha")
	l.deleted.Store(true)
	var before [3]int64
	for i := range before {
		before[i] = l.refused[i].Load()
	}
	eventually(t, x.ctx, "refusals after the deletion", func() error {
		for i := range before {
			if l.refused[i].Load() < before[i]+5 {
				return errors.New("not refused")
			}
		}
		return nil
	})
	stop()
	l.stopWriters.Wait()
	l.checkers.Wait()
	if v := l.violation.Load(); v != nil {
		t.Fatal(*v)
	}
	for i, r := range []*Runtime{x.a, x.b, x.c} {
		m, err := r.Metrics()
		testkit.Check(t, err)
		t.Logf("%s: %d snapshots, %d retries, %d conflicts, %d refused", m.NodeID, m.Reads.Snapshots, m.Reads.SnapshotRetries, m.Reads.SnapshotConflicts, l.refused[i].Load())
	}
	t.Logf("%d transfers, %d spanning writes, %d ordered writes", l.transfers.Load(), l.spans.Load(), l.last.Load())
	l.errs.Range(func(k, v any) bool { t.Logf("%d times %s", v.(*atomic.Int64).Load(), k); return true })
}
