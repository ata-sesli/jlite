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
	db, err := zova.Open(w.path)
	if err != nil {
		return nil, err
	}
	c = &Writer{managed: w.managed, db: db, path: w.path, cfg: w.cfg, schema: w.schema, namespace: w.namespace, options: w.options, metrics: w.metrics,
		parent: w, store: &st, draining: w.draining,
		scope: zova.PreparableScope{Writes: []zova.PreparedMember{zova.PreparedStore(storeRoles[st.Role], st.Name)}},
		queue: make(chan *QueuedWrite, w.options.MaxPendingOperations), stop: make(chan struct{}), done: make(chan struct{})}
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
		w.stores = make(map[jlite.StoreSpec]*Writer)
	}
	w.stores[st] = c
	go c.run()
	return c, nil
}

// applyStore applies one validated mutation of a store writer's store.
func (w *Writer) applyStore(m jlite.Mutation) error {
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
