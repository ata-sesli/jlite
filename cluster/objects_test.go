package cluster

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
)

func storesConfig(node string) jlite.Config {
	c := managedConfig(node)
	c.Namespaces[0].Stores = []jlite.StoreSpec{{Role: "object", Name: "default"}, {Role: "vector", Name: "default"}, {Role: "graph", Name: "default"}}
	return c
}

func sendWrite(t *testing.T, ctx context.Context, r *Runtime, req jlite.WriteRequest) jlite.WriteResult {
	t.Helper()
	for {
		res, err := r.Write(ctx, req)
		if err == nil {
			return res
		}
		if ctx.Err() != nil {
			t.Fatalf("write %s: %v", req.RequestID, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestStoresSwitchover(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, storesConfig("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	a := managedOpen(t, t.TempDir(), storesConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), storesConfig("replica"), o)
	ns := testkit.Write().Namespace

	// Upload through the standby, which forwards each write to the owner.
	data := testkit.Pattern(200<<10 + 7)
	id, reqs, err := jlite.ObjectRequests(ns, "", "upload", data, jlite.DefaultLimits())
	testkit.Check(t, err)
	var last jlite.WriteResult
	for _, r := range reqs {
		last = sendWrite(t, ctx, b, r)
	}
	if !last.Confirmed || last.Sequence != uint64(len(reqs)) {
		t.Fatalf("upload %+v", last)
	}
	if got := testkit.ReadObjectBytes(t, ctx, b.Read, "", id, last.Sequence); !bytes.Equal(got, data) {
		t.Fatal("standby object differs")
	}
	manifest, err := b.Read(ctx, jlite.ReadRequest{Namespace: ns, Object: id, Manifest: true, MinSequence: last.Sequence})
	testkit.Check(t, err)
	if len(manifest.Object.Chunks) != 4 {
		t.Fatalf("manifest %+v", manifest.Object)
	}

	// Vectors and graphs replicate like objects; each store has its own ledger.
	vec := sendWrite(t, ctx, b, jlite.WriteRequest{RequestID: "vectors", Namespace: ns, Mutations: []jlite.Mutation{
		{Operation: jlite.VectorCollectionCreate, Collection: "docs", Dimensions: 2, Metric: "l2"},
		{Operation: jlite.VectorPut, Collection: "docs", Key: "v1", Vector: []float32{1, 0}},
	}})
	graph := sendWrite(t, ctx, b, jlite.WriteRequest{RequestID: "graph", Namespace: ns, Mutations: []jlite.Mutation{
		{Operation: jlite.GraphCreate, Graph: "g"},
		{Operation: jlite.GraphNodePut, Graph: "g", Key: "a", Kind: "k"},
		{Operation: jlite.GraphNodePut, Graph: "g", Key: "b", Kind: "k"},
		{Operation: jlite.GraphEdgePut, Graph: "g", Key: "a", EdgeType: "e", To: "b"},
	}})
	if vec.Sequence != 1 || graph.Sequence != 1 {
		t.Fatalf("store sequences %d %d", vec.Sequence, graph.Sequence)
	}
	readStores := func(r *Runtime, min uint64) {
		t.Helper()
		got, err := r.Read(ctx, jlite.ReadRequest{Namespace: ns, Collection: "docs", Vector: []float32{1, 0}, Limit: 1, MinSequence: min})
		testkit.Check(t, err)
		if len(got.Matches) != 1 || got.Matches[0].ID != "v1" {
			t.Fatalf("vector search %+v", got)
		}
		got, err = r.Read(ctx, jlite.ReadRequest{Namespace: ns, Graph: "g", Key: "a", Direction: "out", Limit: 5, MinSequence: min})
		testkit.Check(t, err)
		if len(got.Nodes) != 1 || got.Nodes[0].ID != "b" {
			t.Fatalf("graph neighbours %+v", got)
		}
	}
	readStores(b, 1)
	s, err := a.Status(ns)
	testkit.Check(t, err)
	seqs := map[string]uint64{}
	for _, p := range s.Stores {
		seqs[p.Role] = p.Sequence
	}
	if len(s.Stores) != 3 || seqs["object"] != last.Sequence || seqs["vector"] != 1 || seqs["graph"] != 1 || s.LocalSequence != 0 {
		t.Fatalf("owner status %+v", s)
	}

	covered := func(token string) {
		cut, err := engine.DecodeToken(token)
		testkit.Check(t, err)
		awaitReplication(t, a, func(s jlite.NodeStatus) bool { return len(s.Standbys) == 1 && s.Standbys[0].Applied >= cut.K })
	}
	covered(graph.CommitToken)
	p, err := a.Placement(ctx, ns)
	testkit.Check(t, err)
	p, err = a.NominateStandby(ctx, ns, "replica", p.Revision)
	testkit.Check(t, err)
	_, finalReqs, err := jlite.ObjectRequests(ns, "", "final", []byte("final"), jlite.DefaultLimits())
	testkit.Check(t, err)
	final := sendWrite(t, ctx, a, finalReqs[0])
	main := putKey(t, ctx, a, "k", "v")
	testkit.Check(t, a.Drain(ctx))
	covered(final.CommitToken)
	covered(main.CommitToken)
	for {
		if _, err = a.Switchover(ctx, ns, "replica", p.Revision); !errors.Is(err, jlite.ErrStandbyBehind) || ctx.Err() != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	testkit.Check(t, err)

	// The successor holds the objects and continues the store's ledger.
	again := sendWrite(t, ctx, b, finalReqs[0])
	if again.Sequence != final.Sequence {
		t.Fatalf("retry after switchover %d, want %d", again.Sequence, final.Sequence)
	}
	if got := testkit.ReadObjectBytes(t, ctx, b.Read, "", id, 0); !bytes.Equal(got, data) {
		t.Fatal("successor object differs")
	}
	_, afterReqs, err := jlite.ObjectRequests(ns, "", "after", []byte("after"), jlite.DefaultLimits())
	testkit.Check(t, err)
	if after := sendWrite(t, ctx, b, afterReqs[0]); after.Sequence != final.Sequence+1 {
		t.Fatalf("successor store sequence %d", after.Sequence)
	}
	readStores(b, 0)
	more := sendWrite(t, ctx, b, jlite.WriteRequest{RequestID: "more", Namespace: ns, Mutations: []jlite.Mutation{
		{Operation: jlite.VectorPut, Collection: "docs", Key: "v2", Vector: []float32{0, 1}},
	}})
	if more.Sequence != 2 {
		t.Fatalf("successor vector sequence %d", more.Sequence)
	}
}
