package jlite

import (
	"fmt"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

// member names the member m changes; the zero StoreSpec is main.
func (m Mutation) member() StoreSpec {
	switch m.Operation {
	case ObjectPut, ObjectChunk, ObjectAssemble, ObjectDelete, ObjectChunkDelete:
		return storeOf("object", m.Store)
	case VectorCollectionCreate, VectorCollectionDelete, VectorPut, VectorDelete:
		return storeOf("vector", m.Store)
	case GraphCreate, GraphDelete, GraphNodePut, GraphNodeDelete, GraphEdgePut, GraphEdgeDelete:
		return storeOf("graph", m.Store)
	}
	return StoreSpec{}
}

// storeOf names a store of role; an empty name is the default store.
func storeOf(role, name string) StoreSpec {
	if name == "" {
		name = zova.DefaultStoreName
	}
	return StoreSpec{Role: role, Name: name}
}

// member names the store a read reads; the zero StoreSpec is main.
func (r ReadRequest) member() StoreSpec {
	switch {
	case r.Object != "":
		return storeOf("object", r.Store)
	case r.Collection != "":
		return storeOf("vector", r.Store)
	case r.Graph != "":
		return storeOf("graph", r.Store)
	}
	return StoreSpec{}
}

// store returns the store a write changes, unless it changes main.
func (r WriteRequest) store() (StoreSpec, bool) {
	if len(r.Mutations) == 0 {
		return StoreSpec{}, false
	}
	s := r.Mutations[0].member()
	return s, s.Role != ""
}

func (m Mutation) objectFields() bool { return len(m.Chunks) != 0 }

func (m Mutation) vectorFields() bool {
	return m.Collection != "" || m.Dimensions != 0 || m.Metric != "" || len(m.Vector) != 0
}

func (m Mutation) graphFields() bool {
	return m.Graph != "" || m.Kind != "" || m.EdgeType != "" || m.To != ""
}

// storeRejection maps a store's refusal of a valid-looking mutation to a
// rejection of its request. Other errors are storage failures.
func storeRejection(err error) error {
	switch zovaStatus(err) {
	case zova.StatusObjectManifestInvalid, zova.StatusObjectChunkNotFound,
		zova.StatusVectorCollectionNotFound, zova.StatusVectorDimensionMismatch, zova.StatusVectorInvalid,
		zova.StatusGraphNotFound, zova.StatusGraphNodeNotFound, zova.StatusGraphInvalid:
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	return err
}

// maxItems bounds the items of one vector or graph read, so a result fits a
// forwarded reply: each item holds at most two keys and two short names.
func maxItems(l Limits) int {
	return l.MaxRequestBytes / (2*l.MaxKeyBytes + 320)
}

// memberSequence reads a store's request ledger position.
func memberSequence(db *zova.DB, st StoreSpec) (uint64, error) {
	v, found, err := selectInt(db, "SELECT sequence FROM "+storeSchema(st)+".jlite_progress WHERE singleton=1")
	if err == nil && (!found || v < 0) {
		err = ErrIdentityMismatch
	}
	return uint64(v), err
}

// storeProgress reads every store's request ledger position.
func storeProgress(db *zova.DB, s namespaceSchema) ([]StoreProgress, error) {
	var out []StoreProgress
	for _, st := range s.Stores {
		seq, err := memberSequence(db, st)
		if err != nil {
			return out, err
		}
		out = append(out, StoreProgress{Role: st.Role, Name: st.Name, Sequence: seq, RequestEpoch: seq / RequestWindow})
	}
	return out, nil
}

// StoreProgress reports a store's request ledger: the position of its last
// write and the request epoch its writes carry.
type StoreProgress struct {
	Role         string
	Name         string
	Sequence     uint64
	RequestEpoch uint64
}
