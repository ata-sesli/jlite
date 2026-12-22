package cluster

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
)

// spanSetup creates what spanWrite puts into the stores of storesConfig.
func spanSetup() jlite.WriteRequest {
	return testkit.RowWrite("setup",
		jlite.Mutation{Operation: jlite.VectorCollectionCreate, Collection: "docs", Dimensions: 2, Metric: "l2"},
		jlite.Mutation{Operation: jlite.GraphCreate, Graph: "links"})
}

// spanWrite puts key in main and in every store of storesConfig.
func spanWrite(key string) jlite.WriteRequest {
	value := []byte(key)
	return testkit.RowWrite(key,
		jlite.Mutation{Operation: jlite.Put, Key: key, Value: value},
		jlite.Mutation{Operation: jlite.ObjectPut, Key: jlite.ObjectID(value), Value: value},
		jlite.Mutation{Operation: jlite.VectorPut, Collection: "docs", Key: key, Vector: []float32{1, 2}},
		jlite.Mutation{Operation: jlite.GraphNodePut, Graph: "links", Key: key, Kind: "doc"})
}

// spanReads reads key from each member that spanWrite changes, main first.
func spanReads(key string) []jlite.ReadRequest {
	ns := testkit.Write().Namespace
	return []jlite.ReadRequest{
		{Namespace: ns, Key: key},
		{Namespace: ns, Object: jlite.ObjectID([]byte(key))},
		{Namespace: ns, Collection: "docs", Key: key},
		{Namespace: ns, Graph: "links", Key: key},
	}
}

// checkSpan fails unless every member holds key at token, or none does.
func checkSpan(t *testing.T, ctx context.Context, r *Runtime, key, token string, want bool) {
	t.Helper()
	for _, req := range spanReads(key) {
		req.CommitToken = token
		got, err := r.Read(ctx, req)
		testkit.Check(t, err)
		if got.Found != want {
			t.Fatalf("%s: found %v in %+v", key, got.Found, req)
		}
	}
}

// A write that spans main and stores replicates as one commit: a standby
// reads all of it or none while it applies, a commit token covers every
// member, any node forwards it, and a successor continues its ledger.
func TestSpanningWriteReplication(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, storesConfig("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	a := managedOpen(t, t.TempDir(), storesConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), storesConfig("replica"), o)
	c := managedOpen(t, t.TempDir(), storesConfig("other"), o)
	ns := testkit.Write().Namespace
	setup := sendWrite(t, ctx, a, spanSetup())
	testkit.Check(t, b.WaitApplied(ctx, ns, setup.CommitToken))

	// Each write also stores its number in main and in the vector store. A
	// standby that applied members one by one would show one ahead of the
	// other: the vector read after main is at least as new, and main read
	// after the vector is too. A key that main holds is in every store.
	const writes = 200
	numbered := func(i int) jlite.WriteRequest {
		req := spanWrite(fmt.Sprint("n", i))
		req.Mutations = append(req.Mutations,
			jlite.Mutation{Operation: jlite.Put, Key: "latest", Value: []byte(strconv.Itoa(i))},
			jlite.Mutation{Operation: jlite.VectorPut, Collection: "docs", Key: "latest", Vector: []float32{float32(i), 0}})
		return req
	}
	readMain := func() int {
		got, err := b.Get(jlite.ReadRequest{Namespace: ns, Key: "latest"})
		testkit.Check(t, err)
		n, _ := strconv.Atoi(string(got.Value))
		return n
	}
	readVector := func() int {
		got, err := b.Get(jlite.ReadRequest{Namespace: ns, Collection: "docs", Key: "latest"})
		testkit.Check(t, err)
		if !got.Found {
			return 0
		}
		return int(got.Vector[0])
	}
	sent := make(chan error, 1)
	go func() {
		for i := 1; i <= writes; i++ {
			if _, err := a.Write(ctx, numbered(i)); err != nil {
				sent <- fmt.Errorf("write %d: %w", i, err)
				return
			}
		}
		sent <- nil
	}()
	seen := map[int]bool{}
	for n := 0; n < writes; {
		if err := ctx.Err(); err != nil {
			t.Fatalf("standby stopped at %d: %v", n, err)
		}
		before := readVector()
		n = readMain()
		if after := readVector(); before > n || n > after {
			t.Fatalf("standby shows vector %d, main %d, vector %d", before, n, after)
		}
		if n != 0 && !seen[n] {
			checkSpan(t, ctx, b, fmt.Sprint("n", n), "", true)
		}
		seen[n] = true
	}
	testkit.Check(t, <-sent)
	if len(seen) < 10 {
		t.Fatalf("standby observed only %d states of %d writes", len(seen), writes)
	}

	// The standby and a node without a copy forward to the owner. A retry
	// returns the recorded result, and the token covers every member.
	for i, r := range []*Runtime{b, c} {
		key := fmt.Sprint("forwarded-", i)
		res := sendWrite(t, ctx, r, spanWrite(key))
		if want := uint64(writes + 1 + i); res.Sequence != want || !res.Confirmed {
			t.Fatalf("%s: %+v, want sequence %d", key, res, want)
		}
		if again := sendWrite(t, ctx, a, spanWrite(key)); again.Sequence != res.Sequence {
			t.Fatalf("%s retried as %d, want %d", key, again.Sequence, res.Sequence)
		}
		checkSpan(t, ctx, b, key, res.CommitToken, true)
		checkSpan(t, ctx, c, key, res.CommitToken, true)
	}

	p, err := a.Placement(ctx, ns)
	testkit.Check(t, err)
	p, err = a.NominateStandby(ctx, ns, "replica", p.Revision)
	testkit.Check(t, err)
	final := sendWrite(t, ctx, a, spanWrite("final"))
	testkit.Check(t, a.Drain(ctx))
	cut, err := engine.DecodeToken(final.CommitToken)
	testkit.Check(t, err)
	awaitReplication(t, a, func(s jlite.NodeStatus) bool { return len(s.Standbys) == 1 && s.Standbys[0].Applied >= cut.K })
	for {
		if _, err = a.Switchover(ctx, ns, "replica", p.Revision); !errors.Is(err, jlite.ErrStandbyBehind) || ctx.Err() != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	testkit.Check(t, err)
	if again := sendWrite(t, ctx, b, spanWrite("final")); again.Sequence != final.Sequence {
		t.Fatalf("retried after switchover as %d, want %d", again.Sequence, final.Sequence)
	}
	next := sendWrite(t, ctx, b, spanWrite("next"))
	if next.Sequence != final.Sequence+1 {
		t.Fatalf("successor sequence %d after %d", next.Sequence, final.Sequence)
	}
	checkSpan(t, ctx, b, "final", next.CommitToken, true)
	checkSpan(t, ctx, b, "next", next.CommitToken, true)
}

func TestFederatedVectorSearch(t *testing.T) {
	cfg := runtimeConfig("owner")
	for i := range cfg.Namespaces {
		cfg.Namespaces[i].Stores = []jlite.StoreSpec{{Role: "vector", Name: "default"}}
	}
	r, err := OpenRuntime(t.TempDir(), cfg, DefaultNodeOptions())
	testkit.Check(t, err)
	t.Cleanup(func() { r.Close() })
	ctx := t.Context()
	alpha, beta := cfg.Namespaces[0].Namespace, cfg.Namespaces[1].Namespace
	load := func(ns string, ms ...jlite.Mutation) {
		t.Helper()
		_, err := r.Write(ctx, jlite.WriteRequest{RequestID: "load", Namespace: ns, Mutations: ms})
		testkit.Check(t, err)
	}
	vec := func(coll, id string, v ...float32) jlite.Mutation {
		return jlite.Mutation{Operation: jlite.VectorPut, Collection: coll, Key: id, Vector: v}
	}
	coll := func(name, metric string) jlite.Mutation {
		return jlite.Mutation{Operation: jlite.VectorCollectionCreate, Collection: name, Dimensions: 2, Metric: metric}
	}
	load(alpha, coll("docs", "l2"), vec("docs", "a1", 0, 0), vec("docs", "a2", 3, 3))
	load(beta, coll("docs", "l2"), coll("other", "cosine"), vec("docs", "b1", 1, 0), vec("docs", "b2", 0, 4), vec("other", "o1", 1, 1))
	search := func(collections ...string) []jlite.ReadRequest {
		out := []jlite.ReadRequest{}
		for i, ns := range []string{alpha, beta} {
			out = append(out, jlite.ReadRequest{Namespace: ns, Collection: collections[i], Vector: []float32{1, 1}, Limit: 3})
		}
		return out
	}
	hits, err := r.SearchVectors(ctx, search("docs", "docs"), 3)
	testkit.Check(t, err)
	want := []string{beta + "/b1", alpha + "/a1", alpha + "/a2"}
	var names []string
	for _, h := range hits {
		names = append(names, h.Namespace+"/"+h.ID)
	}
	if !slices.Equal(names, want) || !slices.IsSortedFunc(hits, func(a, b jlite.VectorMatch) int { return cmp.Compare(a.Distance, b.Distance) }) {
		t.Fatalf("merged %+v", hits)
	}
	if _, err = r.SearchVectors(ctx, search("docs", "other"), 3); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("incompatible collections: %v", err)
	}
	if hits, err = r.SearchVectors(ctx, search("docs", "missing"), 3); err != nil || len(hits) != 2 || hits[0].ID != "a1" || hits[1].ID != "a2" {
		t.Fatalf("one collection missing: %+v %v", hits, err)
	}
	if _, err = r.SearchVectors(ctx, search("docs", "docs")[:1], 0); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("zero limit: %v", err)
	}
	twice := search("docs", "docs")
	twice[1].Namespace = alpha
	if _, err = r.SearchVectors(ctx, twice, 3); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("duplicate namespace: %v", err)
	}
}
