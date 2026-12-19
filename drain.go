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

func (r *Runtime) finishWrite() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.writes--
	if r.writes == 0 && r.drained != nil {
		close(r.drained)
	}
}
