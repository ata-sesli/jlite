package jlite

import (
	"fmt"
	"math"
	"slices"
)

// maxStoreName bounds vector collection and vector names, as Zova does.
const maxStoreName = 255

// vectorMetricNames are the metrics a vector collection can use.
var vectorMetricNames = []string{"cosine", "l2", "dot"}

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
	if m.Table != "" || len(m.Row) != 0 || len(m.Value) != 0 || m.objectFields() || m.graphFields() || m.Store != "" && !ValidIdentifier(m.Store, 32) {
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
		if !slices.Contains(vectorMetricNames, m.Metric) || m.Dimensions == 0 || 4*int(m.Dimensions) > l.MaxValueBytes || m.Key != "" {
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

func validateVectorRead(r ReadRequest, l Limits) error {
	ok := (r.Store == "" || ValidIdentifier(r.Store, 32)) &&
		validateName(r.Collection, maxStoreName, l) == nil && r.Table == "" && len(r.PrimaryKey) == 0 && len(r.Where) == 0 && len(r.After) == 0 &&
		r.Graph == "" && r.Direction == "" && r.Depth == 0 && r.EdgeType == ""
	if len(r.Vector) == 0 {
		ok = ok && r.Limit == 0 && validateName(r.Key, maxStoreName, l) == nil
	} else {
		ok = ok && r.Key == "" && validateValues(r.Vector, l) == nil && r.Limit > 0 && r.Limit <= l.MaxItems()
	}
	if !ok {
		return fmt.Errorf("%w: a vector read names a declared vector store, a collection, and a vector key or a query vector with a bounded limit", ErrInvalidRequest)
	}
	return nil
}
