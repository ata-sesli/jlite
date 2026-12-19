package jlite

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

// maxStoreName bounds vector collection and vector names, as Zova does.
const maxStoreName = 255

var vectorMetrics = map[string]zova.VectorMetric{"cosine": zova.VectorMetricCosine, "l2": zova.VectorMetricL2, "dot": zova.VectorMetricDot}

// CollectionInfo describes a vector collection.
type CollectionInfo struct {
	Dimensions uint32
	Metric     string
	Vectors    uint64
}

// VectorMatch is one search hit; a lower distance is nearer. Namespace is
// set by a federated search.
type VectorMatch struct {
	Namespace string `json:",omitempty"`
	ID        string
	Distance  float64
}

// validateName checks a store-level name: nonempty UTF-8 without NUL, at
// most max bytes and within the key limit.
func validateName(s string, max int, l Limits) error {
	if err := validateKey(s, l); err != nil || len(s) > max {
		return fmt.Errorf("%w: names are nonempty UTF-8 without NUL, at most %d bytes", ErrInvalidRequest, min(max, l.MaxKeyBytes))
	}
	return nil
}

func validateValues(v []float32, l Limits) error {
	if len(v) == 0 || 4*len(v) > l.MaxValueBytes {
		return fmt.Errorf("%w: a vector has 1 to MaxValueBytes/4 values", ErrInvalidRequest)
	}
	for _, x := range v {
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return fmt.Errorf("%w: vector values are finite", ErrInvalidRequest)
		}
	}
	return nil
}

func (m Mutation) validateVector(l Limits) error {
	bad := func(why string) error { return fmt.Errorf("%w: %s", ErrInvalidRequest, why) }
	if m.Table != "" || len(m.Row) != 0 || len(m.Value) != 0 || m.objectFields() || m.graphFields() || m.Store != "" && !validIdentifier(m.Store, 32) {
		return bad("a vector operation carries a store, collection, key and vector")
	}
	if err := validateName(m.Collection, maxStoreName, l); err != nil {
		return err
	}
	create := m.Operation == VectorCollectionCreate
	if !create && (m.Dimensions != 0 || m.Metric != "") {
		return bad("only vector_collection_create sets dimensions and metric")
	}
	if m.Operation != VectorPut && len(m.Vector) != 0 {
		return bad("only vector_put carries a vector")
	}
	switch m.Operation {
	case VectorCollectionCreate:
		if _, ok := vectorMetrics[m.Metric]; !ok || m.Dimensions == 0 || 4*int(m.Dimensions) > l.MaxValueBytes || m.Key != "" {
			return bad("a collection has a metric (cosine, l2 or dot) and 1 to MaxValueBytes/4 dimensions")
		}
	case VectorCollectionDelete:
		if m.Key != "" {
			return bad("vector_collection_delete names no vector")
		}
	case VectorPut:
		if err := validateValues(m.Vector, l); err != nil {
			return err
		}
		return validateName(m.Key, maxStoreName, l)
	case VectorDelete:
		return validateName(m.Key, maxStoreName, l)
	}
	return nil
}

// applyVector applies one validated vector mutation.
func applyVector(v *zova.VectorStoreView, m Mutation) error {
	var err error
	switch m.Operation {
	case VectorCollectionCreate:
		opts := zova.VectorCollectionOptions{Dimensions: m.Dimensions, Metric: vectorMetrics[m.Metric], ElementType: zova.VectorElementTypeF32}
		if err = v.CreateVectorCollection(m.Collection, opts); zovaStatus(err) == zova.StatusVectorCollectionExists {
			info, err := v.VectorCollectionInfo(m.Collection)
			if err != nil {
				return err
			}
			if info.Dimensions != opts.Dimensions || info.Metric != opts.Metric || info.ElementType != opts.ElementType {
				return fmt.Errorf("%w: collection %q exists with other options", ErrInvalidRequest, m.Collection)
			}
			return nil
		}
	case VectorCollectionDelete:
		if err = v.DeleteVectorCollection(m.Collection); zovaStatus(err) == zova.StatusVectorCollectionNotFound {
			return nil
		}
	case VectorPut:
		err = v.PutVector(m.Collection, m.Key, zova.VectorValues{ElementType: zova.VectorElementTypeF32, F32: m.Vector})
	case VectorDelete:
		switch err = v.DeleteVector(m.Collection, m.Key); zovaStatus(err) {
		case zova.StatusVectorNotFound, zova.StatusVectorCollectionNotFound:
			return nil
		}
	}
	return storeRejection(err)
}

func (a Assignment) validateVectorRead(r ReadRequest, l Limits) error {
	ok := (r.Store == "" || validIdentifier(r.Store, 32)) && slices.Contains(a.Stores, storeOf("vector", r.Store)) &&
		validateName(r.Collection, maxStoreName, l) == nil && r.Table == "" && len(r.PrimaryKey) == 0 && len(r.Where) == 0 && len(r.After) == 0 &&
		r.Graph == "" && r.Direction == "" && r.Depth == 0 && r.EdgeType == ""
	if len(r.Vector) == 0 {
		ok = ok && r.Limit == 0 && validateName(r.Key, maxStoreName, l) == nil
	} else {
		ok = ok && r.Key == "" && validateValues(r.Vector, l) == nil && r.Limit > 0 && r.Limit <= maxItems(l)
	}
	if !ok {
		return fmt.Errorf("%w: a vector read names a declared vector store, a collection, and a vector key or a query vector with a bounded limit", ErrInvalidRequest)
	}
	return nil
}

// readVector serves a vector read. The store's position is read first, so
// what follows is at least that recent.
func readVector(db *zova.DB, r ReadRequest) (result ReadResult, err error) {
	st := storeOf("vector", r.Store)
	view, err := db.StoreView(zova.StoreRoleVector, st.Name)
	if err != nil {
		return result, err
	}
	v, err := view.Vectors()
	if err != nil {
		return result, err
	}
	if result.AppliedSequence, err = memberSequence(db, st); err != nil {
		return result, err
	}
	info, err := v.VectorCollectionInfo(r.Collection)
	if zovaStatus(err) == zova.StatusVectorCollectionNotFound {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	result.Collection = &CollectionInfo{Dimensions: info.Dimensions, Vectors: info.VectorCount}
	for name, metric := range vectorMetrics {
		if metric == info.Metric {
			result.Collection.Metric = name
		}
	}
	if len(r.Vector) == 0 {
		vec, err := v.GetVector(r.Collection, r.Key)
		if zovaStatus(err) == zova.StatusVectorNotFound {
			return result, nil
		}
		if err != nil {
			return result, err
		}
		result.Found, result.Vector = true, vec.Values.F32
		return result, nil
	}
	if len(r.Vector) != int(info.Dimensions) {
		return result, fmt.Errorf("%w: the query has %d dimensions, the collection %d", ErrInvalidRequest, len(r.Vector), info.Dimensions)
	}
	hits, err := v.SearchVectors(r.Collection, zova.VectorValues{ElementType: zova.VectorElementTypeF32, F32: r.Vector}, r.Limit)
	if err != nil {
		return result, storeRejection(err) // such as a zero query of a cosine collection
	}
	result.Found, result.Matches = true, make([]VectorMatch, len(hits))
	for i, h := range hits {
		result.Matches[i] = VectorMatch{ID: h.ID, Distance: h.Distance}
	}
	return result, nil
}

// SearchVectors runs vector searches in up to 16 namespaces and merges their
// matches: the limit nearest, by distance, then namespace and id. Each
// request is a search as Read serves it, with its own consistency fields.
// The collections must agree on dimensions and metric. Any failed search
// fails the whole search.
func (r *Runtime) SearchVectors(ctx context.Context, requests []ReadRequest, limit int) ([]VectorMatch, error) {
	if len(requests) == 0 || len(requests) > 16 || limit <= 0 || limit > maxItems(r.cfg.Limits) {
		return nil, fmt.Errorf("%w: a federated search covers 1 to 16 namespaces with a bounded limit", ErrInvalidRequest)
	}
	seen := map[string]bool{}
	for _, q := range requests {
		if len(q.Vector) == 0 || seen[q.Namespace] {
			return nil, fmt.Errorf("%w: each namespace runs one vector search", ErrInvalidRequest)
		}
		seen[q.Namespace] = true
	}
	results := make([]ReadResult, len(requests))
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
	var out []VectorMatch
	var first *CollectionInfo
	for i, res := range results {
		if !res.Found {
			continue // no such collection there
		}
		if first == nil {
			first = res.Collection
		} else if res.Collection.Dimensions != first.Dimensions || res.Collection.Metric != first.Metric {
			return nil, fmt.Errorf("%w: collections differ in dimensions or metric", ErrInvalidRequest)
		}
		for _, m := range res.Matches {
			m.Namespace = requests[i].Namespace
			out = append(out, m)
		}
	}
	slices.SortFunc(out, func(a, b VectorMatch) int {
		return cmp.Or(cmp.Compare(a.Distance, b.Distance), cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.ID, b.ID))
	})
	return out[:min(limit, len(out))], nil
}
