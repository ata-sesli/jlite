package engine

import (
	"testing"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

// TestRootNamesMatchZova checks that the store roles, default store name and
// vector metrics package jlite validates without Zova are Zova's.
func TestRootNamesMatchZova(t *testing.T) {
	if got := jlite.StoreOf("object", "").Name; got != zova.DefaultStoreName {
		t.Fatalf("default store name = %q, Zova's is %q", got, zova.DefaultStoreName)
	}
	for _, role := range []string{"object", "vector", "graph", "kv", "document", "relational", "main"} {
		err := jlite.Schema{Stores: []jlite.StoreSpec{{Role: role, Name: "media"}}}.Validate()
		if _, ok := storeRoles[role]; ok != (err == nil) {
			t.Errorf("role %q: root validation %v, engine maps it %v", role, err, ok)
		}
	}
	limits := jlite.DefaultLimits()
	for _, metric := range []string{"cosine", "l2", "dot", "euclidean", "inner", "hamming"} {
		err := jlite.WriteRequest{RequestID: "r", Namespace: "project:alpha", Mutations: []jlite.Mutation{{
			Operation: jlite.VectorCollectionCreate, Collection: "docs", Dimensions: 2, Metric: metric,
		}}}.Validate(limits)
		if _, ok := vectorMetrics[metric]; ok != (err == nil) {
			t.Errorf("metric %q: root validation %v, engine maps it %v", metric, err, ok)
		}
	}
}
