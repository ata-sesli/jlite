package jlite

// member names the member m changes; the zero StoreSpec is main.
func (m Mutation) member() StoreSpec {
	switch m.Operation {
	case ObjectPut, ObjectChunk, ObjectAssemble, ObjectDelete, ObjectChunkDelete:
		return StoreOf("object", m.Store)
	case VectorCollectionCreate, VectorCollectionDelete, VectorPut, VectorDelete:
		return StoreOf("vector", m.Store)
	case GraphCreate, GraphDelete, GraphNodePut, GraphNodeDelete, GraphEdgePut, GraphEdgeDelete:
		return StoreOf("graph", m.Store)
	}
	return StoreSpec{}
}

// defaultStoreName is Zova's name for a role's default store.
const defaultStoreName = "default"

// StoreOf names a store of role; an empty name is the default store.
func StoreOf(role, name string) StoreSpec {
	if name == "" {
		name = defaultStoreName
	}
	return StoreSpec{Role: role, Name: name}
}

// Store returns the store a write changes, unless it changes main.
func (r WriteRequest) Store() (StoreSpec, bool) {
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

// MaxItems bounds the items of one vector or graph read, so a result fits a
// forwarded reply: each item holds at most two keys and two short names.
func (l Limits) MaxItems() int {
	return l.MaxRequestBytes / (2*l.MaxKeyBytes + 320)
}

// StoreProgress reports a store's request ledger: the position of its last
// write and the request epoch its writes carry.
type StoreProgress struct {
	Role         string
	Name         string
	Sequence     uint64
	RequestEpoch uint64
}
