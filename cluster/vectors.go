package cluster

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"jlite"
)

// SearchVectors runs vector searches in up to 16 namespaces and merges their
// matches: the limit nearest, by distance, then namespace and id. Each
// request is a search as Read serves it, with its own consistency fields.
// The collections must agree on dimensions and metric. Any failed search
// fails the whole search.
func (r *Runtime) SearchVectors(ctx context.Context, requests []jlite.ReadRequest, limit int) ([]jlite.VectorMatch, error) {
	if len(requests) == 0 || len(requests) > 16 || limit <= 0 || limit > r.cfg.Limits.MaxItems() {
		return nil, fmt.Errorf("%w: a federated search covers 1 to 16 namespaces with a bounded limit", jlite.ErrInvalidRequest)
	}
	seen := map[string]bool{}
	for _, q := range requests {
		if len(q.Vector) == 0 || seen[q.Namespace] {
			return nil, fmt.Errorf("%w: each namespace runs one vector search", jlite.ErrInvalidRequest)
		}
		seen[q.Namespace] = true
	}
	results := make([]jlite.ReadResult, len(requests))
	errs := make([]error, len(requests))
	var wg sync.WaitGroup
	for i, q := range requests {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = r.Read(ctx, q)
		}()
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	var out []jlite.VectorMatch
	var first *jlite.CollectionInfo
	for i, res := range results {
		if !res.Found {
			continue // no such collection there
		}
		if first == nil {
			first = res.Collection
		} else if res.Collection.Dimensions != first.Dimensions || res.Collection.Metric != first.Metric {
			return nil, fmt.Errorf("%w: collections differ in dimensions or metric", jlite.ErrInvalidRequest)
		}
		for _, m := range res.Matches {
			m.Namespace = requests[i].Namespace
			out = append(out, m)
		}
	}
	slices.SortFunc(out, func(a, b jlite.VectorMatch) int {
		return cmp.Or(cmp.Compare(a.Distance, b.Distance), cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.ID, b.ID))
	})
	return out[:min(limit, len(out))], nil
}
