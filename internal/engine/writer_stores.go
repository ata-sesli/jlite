package engine

import (
	"errors"
	"fmt"
	"slices"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

// storeWriter returns the batching writer of a store, opened on first use on
// its own handle, after setup that needs the set's only handle. It declares
// only its store, so it commits concurrently with the main member's writer.
func (w *Writer) storeWriter(st jlite.StoreSpec) (*Writer, error) {
	if !slices.Contains(w.LiveSchema().Stores, st) {
		return nil, fmt.Errorf("%w: unknown %s store %q", jlite.ErrInvalidRequest, st.Role, st.Name)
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
	// RemoveStores may have removed it meanwhile.
	if !slices.Contains(w.schema.Stores, st) {
		return nil, fmt.Errorf("%w: unknown %s store %q", jlite.ErrInvalidRequest, st.Role, st.Name)
	}
	w.storeMu.Lock()
	defer w.storeMu.Unlock()
	if c = w.stores[st]; c != nil {
		return c, nil
	}
	c, err := w.openChild()
	if err != nil {
		return nil, err
	}
	c.store = &st
	c.scope.Writes = []zova.PreparedMember{zova.PreparedStore(storeRoles[st.Role], st.Name)}
	if err = c.openView(st); err != nil {
		return nil, errors.Join(err, c.db.Close())
	}
	if w.stores == nil {
		w.stores = make(map[jlite.StoreSpec]*Writer)
	}
	w.stores[st] = c
	go c.run()
	return c, nil
}

// openChild opens a writer on a handle of its own that shares this writer's
// namespace and settings. The caller holds w.mu, sets the members the child
// writes and starts it.
func (w *Writer) openChild() (*Writer, error) {
	db, err := zova.Open(w.path)
	if err != nil {
		return nil, err
	}
	if err = db.SetBusyTimeout(1000); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return &Writer{managed: w.managed, db: db, path: w.path, cfg: w.cfg, schema: w.schema, namespace: w.namespace, options: w.options, metrics: w.metrics,
		parent: w, draining: w.draining, views: make(map[jlite.StoreSpec]*storeView),
		queue: make(chan *QueuedWrite, w.options.MaxPendingOperations), stop: make(chan struct{}), done: make(chan struct{})}, nil
}

// storeView applies mutations of one store on a writer's handle.
type storeView struct {
	view    *zova.StoreView
	objects *zova.ObjectStoreView
	vectors *zova.VectorStoreView
	graphs  *zova.GraphStoreView
}

// openView opens the writer's view of st.
func (w *Writer) openView(st jlite.StoreSpec) error {
	view, err := w.db.StoreView(storeRoles[st.Role], st.Name)
	if err != nil {
		return err
	}
	v := &storeView{view: view}
	switch st.Role {
	case "object":
		v.objects, err = view.Objects()
	case "vector":
		v.vectors, err = view.Vectors()
	default:
		v.graphs, err = view.Graphs()
	}
	if err != nil {
		return errors.Join(err, view.Close())
	}
	w.views[st] = v
	return nil
}

func (v *storeView) apply(m jlite.Mutation) error {
	switch {
	case v.objects != nil:
		return applyObject(v.objects, m)
	case v.vectors != nil:
		return applyVector(v.vectors, m)
	}
	return applyGraph(v.graphs, m)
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
	w.admitMu.Lock()
	w.draining = true
	w.admitMu.Unlock()
	for _, c := range w.storeWriters() {
		c.mu.Lock()
		c.admitMu.Lock()
		c.draining = true
		c.admitMu.Unlock()
		c.mu.Unlock()
	}
}
