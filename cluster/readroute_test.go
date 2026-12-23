package cluster

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	nats "github.com/nats-io/nats.go"
	"jlite"
	"jlite/internal/testkit"
	"jlite/internal/transfer"
)

func readRouteConfig(node string, policy jlite.NamespacePolicy) jlite.Config {
	c := managedConfig(node)
	c.Nodes = append(c.Nodes, "second")
	c.Namespaces[0].Replicas = []string{"replica", "second"}
	c.Namespaces[0].Policy = policy
	return c.Normalized()
}

// tapRPC counts the requests sent to each node. Until stop, a node that is
// down looks like one that doesn't answer.
func tapRPC(t *testing.T, o NodeOptions, subject string) (counts func() map[string]int, stop func()) {
	t.Helper()
	nc, _, err := transfer.ConnectBroker(o.Broker, "_TEST_TAP")
	testkit.Check(t, err)
	t.Cleanup(nc.Close)
	calls := make(chan *nats.Msg, 4096)
	_, err = nc.ChanSubscribe(rpcSubject(subject), calls)
	testkit.Check(t, err)
	testkit.Check(t, nc.Flush())
	return func() map[string]int {
		t.Helper()
		testkit.Check(t, nc.Flush())
		out := map[string]int{}
		for len(calls) > 0 {
			out[(<-calls).Subject[len(rpcSubject("")):]]++
		}
		return out
	}, nc.Close
}

// pause stops a standby from receiving and applying commits.
func pause(t *testing.T, r *Runtime, namespace string) {
	t.Helper()
	n, err := r.node(namespace)
	testkit.Check(t, err)
	n.link.cancel()
	<-n.link.done
}

func TestReadFromStandbys(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	ns := testkit.Write().Namespace
	open := func(node string) *Runtime {
		return managedOpen(t, t.TempDir(), readRouteConfig(node, jlite.NamespacePolicy{ReadFrom: "any"}), o)
	}
	owner, replica, second, other := open("owner"), open("replica"), open("second"), open("other")
	write := func(id string) string {
		t.Helper()
		w, err := other.Write(ctx, policyWrite(id))
		testkit.Check(t, err)
		return w.CommitToken
	}
	read := func(r jlite.ReadRequest) {
		t.Helper()
		r.Namespace = ns
		if got, err := other.Read(ctx, r); err != nil || !got.Found {
			t.Fatalf("read %+v: %+v %v", r, got, err)
		}
	}
	reads := func() jlite.ReadMetrics {
		t.Helper()
		m, err := other.Metrics()
		testkit.Check(t, err)
		return m.Reads
	}
	token := write("first")
	for _, r := range []*Runtime{replica, second} {
		eventually(t, ctx, "standby", func() error { return r.WaitApplied(ctx, ns, token) })
	}
	first := jlite.ReadRequest{Key: "first"}
	counts, stop := tapRPC(t, o, "*")

	// Reads spread over the standbys. Nodes with a copy read it.
	for range 20 {
		read(first)
	}
	if got := counts(); got["replica"] < 5 || got["second"] < 5 || got["owner"] != 0 {
		t.Fatalf("spread: %v", got)
	}
	if got := reads(); got != (jlite.ReadMetrics{Standby: 20}) {
		t.Fatalf("metrics: %+v", got)
	}
	for _, r := range []*Runtime{owner, replica} {
		_, err := r.Read(ctx, jlite.ReadRequest{Namespace: ns, Key: "first"})
		testkit.Check(t, err)
		m, err := r.Metrics()
		testkit.Check(t, err)
		if m.Reads != (jlite.ReadMetrics{Local: 1}) {
			t.Fatalf("metrics of a node with a copy: %+v", m.Reads)
		}
	}
	read(jlite.ReadRequest{Key: "first", MinSequence: 1})
	if got := counts(); got["owner"] != 1 || len(got) != 1 {
		t.Fatalf("read at a sequence: %v", got)
	}

	// A read with a token sees its write. It reaches the standby that has
	// it, never the one that stopped applying.
	pause(t, second, ns)
	for i := range 20 {
		id := fmt.Sprintf("token-%d", i)
		read(jlite.ReadRequest{Key: id, CommitToken: write(id)})
	}
	token = write("last")
	testkit.Check(t, replica.WaitApplied(ctx, ns, token))
	counts()
	eventually(t, ctx, "token read on a standby", func() error {
		read(jlite.ReadRequest{Key: "last", CommitToken: token})
		got := counts()
		if got["second"] != 0 {
			t.Fatalf("token read on a lagging standby: %v", got)
		}
		if got["replica"] == 0 {
			return errors.New("the owner still serves it")
		}
		return nil
	})

	// Without a token, a lagging standby is asked only to learn its lag.
	for range 20 {
		read(first)
	}
	if got := counts(); got["second"] > 2 || got["replica"] < 18 || got["owner"] != 0 {
		t.Fatalf("lagging standby: %v", got)
	}

	// A standby that is down costs one read a second attempt.
	stop()
	testkit.Check(t, replica.Close())
	before := reads()
	for range 20 {
		read(first)
	}
	if got := reads(); got.Fallbacks != before.Fallbacks+1 || got.Owner != before.Owner+1 || got.Standby != before.Standby+19 {
		t.Fatalf("stopped standby: %+v, before %+v", got, before)
	}
	testkit.Check(t, second.Close())
	for range 20 {
		read(first)
	}
	if got := reads(); got.Fallbacks != before.Fallbacks+2 {
		t.Fatalf("stopped standbys: %+v, before %+v", got, before)
	}

	// Under the default policy only the owner is asked.
	p, err := owner.Placement(ctx, ns)
	testkit.Check(t, err)
	if p.Policy.ReadFrom != "any" {
		t.Fatalf("policy: %+v", p.Policy)
	}
	p, err = owner.ChangePolicy(ctx, ns, jlite.NamespacePolicy{}, p.Revision)
	testkit.Check(t, err)
	if p.Policy.ReadFrom != "owner" {
		t.Fatalf("default policy: %+v", p.Policy)
	}
	counts, _ = tapRPC(t, o, "*")
	for range 5 {
		read(first)
	}
	if got := counts(); got["owner"] != 5 || len(got) != 1 {
		t.Fatalf("default policy: %v", got)
	}
}

// A standby that never answers leaves the owner time to answer within the
// request's deadline.
func TestReadFromSilentStandby(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	open := func(node string) *Runtime {
		return managedOpen(t, t.TempDir(), readRouteConfig(node, jlite.NamespacePolicy{ReadFrom: "any"}), o)
	}
	owner, other := open("owner"), open("other")
	_, err := owner.Write(t.Context(), policyWrite("first"))
	testkit.Check(t, err)
	tapRPC(t, o, "replica")
	tapRPC(t, o, "second")
	for range 5 {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		got, err := other.Read(ctx, jlite.ReadRequest{Namespace: testkit.Write().Namespace, Key: "first"})
		cancel()
		if err != nil || !got.Found {
			t.Fatalf("read: %+v %v", got, err)
		}
	}
	m, err := other.Metrics()
	testkit.Check(t, err)
	if m.Reads != (jlite.ReadMetrics{Owner: 5, Fallbacks: 2}) {
		t.Fatalf("metrics: %+v", m.Reads)
	}
}

// Standbys come and go while a node without a copy reads. A read with a token
// never misses its write, and a removed standby is no longer asked.
func TestReadFromStandbysDuringChange(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	ns := testkit.Write().Namespace
	open := func(node string) *Runtime {
		return managedOpen(t, t.TempDir(), readRouteConfig(node, jlite.NamespacePolicy{ReadFrom: "any"}), o)
	}
	owner, replica, second, other := open("owner"), open("replica"), open("second"), open("other")
	w, err := owner.Write(ctx, policyWrite("first"))
	testkit.Check(t, err)
	for _, r := range []*Runtime{replica, second} {
		eventually(t, ctx, "standby", func() error { return r.WaitApplied(ctx, ns, w.CommitToken) })
	}
	stop := make(chan struct{})
	reports := make(chan error, 4)
	for i := range cap(reports) {
		go func() {
			for n := 0; ; n++ {
				select {
				case <-stop:
					reports <- nil
					return
				default:
				}
				id := fmt.Sprintf("reader-%d-%d", i, n)
				w, err := other.Write(ctx, policyWrite(id))
				if err != nil {
					continue // the owner is applying the change
				}
				for _, r := range []jlite.ReadRequest{{Key: id, CommitToken: w.CommitToken}, {Key: "first"}} {
					r.Namespace = ns
					if got, err := other.Read(ctx, r); err == nil && !got.Found {
						reports <- fmt.Errorf("read %q of an earlier state: %+v", r.Key, got)
						return
					}
				}
			}
		}()
	}
	p, err := owner.Placement(ctx, ns)
	testkit.Check(t, err)
	for range 3 {
		p, err = owner.RemoveStandby(ctx, ns, "second", p.Revision)
		testkit.Check(t, err)
		time.Sleep(100 * time.Millisecond)
		p, err = owner.AddStandby(ctx, ns, "second", p.Revision)
		testkit.Check(t, err)
		time.Sleep(100 * time.Millisecond)
	}
	p, err = owner.RemoveStandby(ctx, ns, "second", p.Revision)
	testkit.Check(t, err)
	close(stop)
	for range cap(reports) {
		testkit.Check(t, <-reports)
	}
	counts, _ := tapRPC(t, o, "*")
	eventually(t, ctx, "reads on the remaining standby", func() error {
		_, err := other.Read(ctx, jlite.ReadRequest{Namespace: ns, Key: "first"})
		testkit.Check(t, err)
		got := counts()
		if got["second"] != 0 {
			t.Fatalf("read on a removed standby: %v", got)
		}
		if got["replica"] == 0 {
			return errors.New("the owner still serves them")
		}
		return nil
	})
}

// Positions of an earlier history say nothing about the current one.
func TestReadRoutesNewHistory(t *testing.T) {
	var routes readRoutes
	p := jlite.Placement{Assignment: jlite.Assignment{Namespace: "ns", Owner: "a", Replicas: []string{"b", "c"}, Policy: jlite.NamespacePolicy{ReadFrom: "any"}}}
	pick := func() string {
		node := routes.pick(p, "d", jlite.ReadRequest{})
		if node != "" {
			routes.release("ns", node)
		}
		return node
	}
	routes.observe("ns", "b", rpcReply{History: "old", Positions: map[string]uint64{"b": 90}})
	routes.observe("ns", "c", rpcReply{History: "old", Positions: map[string]uint64{"c": 10}})
	if got := []string{pick(), pick()}; got[0] != "b" || got[1] != "b" {
		t.Fatalf("least lag: %v", got)
	}
	routes.observe("ns", "c", rpcReply{History: "new", Positions: map[string]uint64{"c": 5}})
	if got := pick(); got != "b" {
		t.Fatalf("a standby not heard from in this history: %q", got)
	}
	routes.observe("ns", "b", rpcReply{History: "new", Positions: map[string]uint64{"b": 3}})
	if got := []string{pick(), pick()}; got[0] != "c" || got[1] != "c" {
		t.Fatalf("least lag in the new history: %v", got)
	}
	routes.avoid("ns", "c")
	if got := pick(); got != "b" {
		t.Fatalf("after a failure: %q", got)
	}
	if got := routes.pick(p, "b", jlite.ReadRequest{}); got != "" {
		t.Fatalf("this node chose itself or a failed standby: %q", got)
	}
}
