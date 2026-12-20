package jlite

import (
	"errors"
	"fmt"
	"slices"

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
func memberSequence(db *zova.DB, st StoreSpec) (sequence uint64, err error) {
	s, err := prepareSQL(db, "SELECT sequence FROM "+storeSchema(st)+".jlite_progress WHERE singleton=1")
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil {
		return 0, err
	}
	if step != zova.StepRow {
		return 0, ErrIdentityMismatch
	}
	v, err := s.ColumnInt64(0)
	if err == nil && v < 0 {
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

// storeWriter returns the batching writer of a store, opened on first use on
// its own handle, after setup that needs the set's only handle. It declares
// only its store, so it commits concurrently with the main member's writer.
func (w *Writer) storeWriter(st StoreSpec) (*Writer, error) {
	if !slices.Contains(w.liveSchema().Stores, st) {
		return nil, fmt.Errorf("%w: unknown %s store %q", ErrInvalidRequest, st.Role, st.Name)
	}
	w.storeMu.Lock()
	c := w.stores[st]
	w.storeMu.Unlock()
	if c != nil {
		return c, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.available(); err != nil {
		return nil, err
	}
	w.storeMu.Lock()
	defer w.storeMu.Unlock()
	if c = w.stores[st]; c != nil {
		return c, nil
	}
	db, err := zova.Open(w.path)
	if err != nil {
		return nil, err
	}
	c = &Writer{managed: w.managed, db: db, path: w.path, cfg: w.cfg, schema: w.schema, namespace: w.namespace, options: w.options,
		parent: w, store: &st, draining: w.draining,
		scope: zova.PreparableScope{Writes: []zova.PreparedMember{zova.PreparedStore(storeRoles[st.Role], st.Name)}},
		queue: make(chan *queuedWrite, w.options.MaxPendingOperations), stop: make(chan struct{}), done: make(chan struct{})}
	var view *zova.StoreView
	if err = db.SetBusyTimeout(1000); err == nil {
		view, err = db.StoreView(storeRoles[st.Role], st.Name)
	}
	if err == nil {
		switch st.Role {
		case "object":
			c.objects, err = view.Objects()
		case "vector":
			c.vectors, err = view.Vectors()
		default:
			c.graphs, err = view.Graphs()
		}
	}
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	if w.stores == nil {
		w.stores = make(map[StoreSpec]*Writer)
	}
	w.stores[st] = c
	go c.run()
	return c, nil
}

// applyStore applies one validated mutation of a store writer's store.
func (w *Writer) applyStore(m Mutation) error {
	switch w.store.Role {
	case "object":
		return applyObject(w.objects, m)
	case "vector":
		return applyVector(w.vectors, m)
	}
	return applyGraph(w.graphs, m)
}

// storeWriters returns the store writers opened so far.
func (w *Writer) storeWriters() []*Writer {
	w.storeMu.Lock()
	defer w.storeMu.Unlock()
	out := make([]*Writer, 0, len(w.stores))
	for _, c := range w.stores {
		out = append(out, c)
	}
	return out
}

// setDraining closes admission on every member's writer. The caller holds w.mu.
func (w *Writer) setDraining() {
	w.draining = true
	for _, c := range w.storeWriters() {
		c.mu.Lock()
		c.draining = true
		c.mu.Unlock()
	}
}
