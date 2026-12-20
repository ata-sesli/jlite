package cluster

import (
	"cmp"
	"errors"
	"slices"
	"testing"

	"jlite"
	"jlite/internal/testkit"
)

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
