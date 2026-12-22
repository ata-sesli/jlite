package engine

import (
	"errors"
	"fmt"

	"jlite"
)

// route returns the writer that commits a write to members, in the order of
// WriteRequest.Members, and for a write to several of them the writers of
// each. Writers open on first use, so the caller holds no writer lock.
func (w *Writer) route(members []jlite.StoreSpec) (target *Writer, spanned []*Writer, err error) {
	for _, st := range members {
		target = w
		if st.Role != "" {
			if target, err = w.storeWriter(st); err != nil {
				return nil, nil, err
			}
		}
		spanned = append(spanned, target)
	}
	switch len(spanned) {
	case 0:
		return w, nil, nil
	case 1:
		return target, nil, nil
	}
	target, err = w.spanWriter()
	return target, spanned, err
}

// spanWriter returns the batching writer of writes that change several
// members, opened on first use on its own handle. A batch holds the locks of
// the members it changes, so it waits for their writers and they for it,
// while the writers of other members go on.
func (w *Writer) spanWriter() (*Writer, error) {
	if s := w.spanning(); s != nil {
		return s, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.available(); err != nil {
		return nil, err
	}
	w.storeMu.Lock()
	defer w.storeMu.Unlock()
	if w.span != nil {
		return w.span, nil
	}
	s, err := w.openChild()
	if err != nil {
		return nil, err
	}
	w.span = s
	go s.run()
	return s, nil
}

// spanning returns the spanning writer, or nil before its first use.
func (w *Writer) spanning() *Writer {
	w.storeMu.Lock()
	defer w.storeMu.Unlock()
	return w.span
}

// writers returns main's writer, then the store writers and the spanning
// writer opened so far.
func (w *Writer) writers() []*Writer {
	out := append([]*Writer{w}, w.storeWriters()...)
	if s := w.spanning(); s != nil {
		out = append(out, s)
	}
	return out
}

// spanMembers points the spanning writer at the members its next batch
// changes. It refuses a batch whose store was removed after admission or
// whose member failed. The caller holds the locks of members and w.mu.
func (w *Writer) spanMembers(members []*Writer) error {
	for _, m := range members {
		// Close drains this writer before it closes the members, so only
		// RemoveStores closes one with writes queued here.
		if m.db == nil {
			return fmt.Errorf("%w: unknown %s store %q", jlite.ErrInvalidRequest, m.store.Role, m.store.Name)
		}
		if m.failed != nil {
			return errors.Join(jlite.ErrWriterFailed, m.failed)
		}
	}
	// The schema can change under main's lock, which a batch without main
	// doesn't hold. Its own stores can't: it holds theirs.
	if live := w.parent.LiveSchema(); live.Version != w.schema.Version {
		w.clearStmts()
		var err error
		for st, v := range w.views {
			err = errors.Join(err, v.view.Close())
			delete(w.views, st)
		}
		w.schema = live
		if err != nil {
			return err
		}
	}
	w.members, w.store, w.scope.Writes = members, members[0].store, nil
	for _, m := range members {
		w.scope.Writes = append(w.scope.Writes, m.scope.Writes...)
		if m.store != nil && w.views[*m.store] == nil {
			if err := w.openView(*m.store); err != nil {
				return err
			}
		}
	}
	return nil
}
