package jlite

import (
	"context"
	"errors"
)

var ErrDraining = errors.New("node is draining")

// Drain stops new writes for this runtime's lifetime. It waits for callers
// (including durability waits) and for queued work whose caller canceled.
// Reads and replication continue. A timeout leaves admission closed.
func (r *Runtime) Drain(ctx context.Context) error {
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
	if r.closed {
		return ErrNodeClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	if r.drained == nil {
		r.drained = make(chan struct{})
		if r.writes == 0 {
			close(r.drained)
		}
	}
	r.mu.Unlock()
	for _, n := range r.nodes {
		if w := n.writer; w != nil {
			w.mu.Lock()
			w.setDraining()
			w.mu.Unlock()
		}
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.drained:
	}
	for _, n := range r.nodes {
		if n.writer != nil {
			if err := n.writer.waitIdle(ctx); err != nil {
				return err
			}
		}
	}
	r.drainComplete = true
	return nil
}

// namespaceDrain stops admission to one namespace on this runtime.
type namespaceDrain struct {
	idle     chan struct{} // closed once no admitted write of the namespace remains
	complete bool
}

// DrainNamespace stops new writes to one namespace this runtime owns, while
// it stays here, and waits like Drain for that namespace's callers and
// queued work. Other namespaces keep serving. Switchover and FenceOwner
// accept a drained namespace in place of a drained runtime.
func (r *Runtime) DrainNamespace(ctx context.Context, name string) error {
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
	if r.closed {
		return ErrNodeClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n, err := r.node(name)
	if err != nil {
		return err
	}
	w := n.writer
	if w == nil {
		return ErrNotOwner
	}
	r.mu.Lock()
	d := r.drains[name]
	if d == nil {
		d = &namespaceDrain{idle: make(chan struct{})}
		if r.drains == nil {
			r.drains = map[string]*namespaceDrain{}
		}
		r.drains[name] = d
		if r.inflight[name] == 0 {
			close(d.idle)
		}
	}
	r.mu.Unlock()
	w.mu.Lock()
	w.setDraining()
	w.mu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-d.idle:
	}
	if err = w.waitIdle(ctx); err != nil {
		return err
	}
	r.mu.Lock()
	d.complete = true
	r.mu.Unlock()
	return nil
}

// drainedFor reports whether the runtime or the namespace completed a drain.
func (r *Runtime) drainedFor(name string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	d := r.drains[name]
	return r.drainComplete || d != nil && d.complete
}

// admitWrite counts a write, a build or a cancellation of the namespace,
// unless the runtime or the namespace drains.
func (r *Runtime) admitWrite(name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.drained != nil || r.drains[name] != nil {
		return ErrDraining
	}
	r.writes++
	if r.inflight == nil {
		r.inflight = map[string]int{}
	}
	r.inflight[name]++
	return nil
}

func (w *Writer) waitIdle(ctx context.Context) error {
	for {
		w.mu.Lock()
		pending, changed, err := w.pendingCount, w.changes(), w.available()
		w.mu.Unlock()
		if err != nil {
			return err
		}
		if pending == 0 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
	for _, c := range w.storeWriters() {
		if err := c.waitIdle(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runtime) finishWrite(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.writes--
	if r.writes == 0 && r.drained != nil {
		close(r.drained)
	}
	if r.inflight[name]--; r.inflight[name] == 0 {
		delete(r.inflight, name)
		if d := r.drains[name]; d != nil {
			close(d.idle)
		}
	}
}
