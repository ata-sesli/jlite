package cluster

import (
	"context"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
)

// DeleteNamespace takes a namespace this node owns away from the cluster for
// good. It is refused while a transaction holds the namespace. Storing the
// deleted placement record is the point of no return: from then on every node
// refuses the namespace with ErrNamespaceDeleted, and its name, also a seed
// name, cannot be used again. Each host moves its copy to retired/ and the
// owner deletes the history's streams. A step that fails, or that a crash
// leaves out, is repeated by reconciliation; the returned placement then
// already is Deleted. Repeating the call returns that placement.
//
// Changes that were not yet published are lost. Published batches stay in
// the change stream until it discards them.
func (r *Runtime) DeleteNamespace(ctx context.Context, name string, expected uint64) (jlite.Placement, error) {
	p, err := r.changePlacement(ctx, name, expected, func(_ context.Context, _ jetstream.Stream, p *jlite.Placement) error {
		p.Deleted = true
		return nil
	})
	if p.Deleted && errors.Is(err, jlite.ErrNamespaceDeleted) {
		return p, nil
	}
	return p, err
}

// applyDeleted removes this node's share of a deleted namespace. The local
// record of the deletion goes last: until it is there, each step repeats. The
// caller holds reconcile.
func (r *Runtime) applyDeleted(p jlite.Placement, data string) (err error) {
	name, c := p.Namespace, r.controller
	defer func() {
		// The remains must not keep the node from starting.
		if err != nil {
			err = fmt.Errorf("%w: %q is deleted, its remains are not: %w", jlite.ErrNodeBlocked, name, err)
		}
	}()
	if err = r.detach(name); err != nil {
		return err
	}
	r.setHosted(name, false)
	r.mu.Lock()
	delete(r.drains, name)
	delete(r.refused, name)
	r.mu.Unlock()
	r.created.markDeleted(name, false)
	r.opened.Fire()
	if err = r.retireFiles(name); err != nil {
		return err
	}
	history, err := c.ownedHistory(name, r.cfg.NodeID)
	if err != nil {
		return err
	}
	if history != "" {
		ctx, cancel := context.WithTimeout(context.Background(), r.options.Broker.RequestTimeout)
		defer cancel()
		js, err := r.controlBroker(ctx)
		if err != nil {
			return err
		}
		if !dropHistory(ctx, js, name, history) {
			return errors.New("the broker did not delete its streams")
		}
	}
	if err = c.forget(name, "namespace_work", "restores"); err != nil {
		return err
	}
	if err = engine.ExecuteSQL(c.db, `INSERT INTO placements VALUES(?,?,?,'removed')
 ON CONFLICT(namespace) DO UPDATE SET revision=excluded.revision,assignment=excluded.assignment,state='removed'`, name, int64(p.Revision), data); err != nil {
		return err
	}
	r.created.markDeleted(name, true)
	return nil
}

// recordInheritedDeleted records the resolution of a part that this node's
// lineage inherited, as recordInherited does, once the namespace is deleted.
// Nothing is left to read, so the resolution has no commit token.
func (t *txSite) recordInheritedDeleted(ctx context.Context, d txRecord, i int, current jlite.Placement) (bool, error) {
	if wrote, err := t.takeInherited(ctx, d, i, current); wrote || err != nil || d.Decision == "" {
		return wrote, err
	}
	part, grant := &d.Parts[i], *current.Grant
	part.Database, part.Resolved, part.ResolutionGrant = grant.Database, true, &grant
	_, err := t.append(ctx, d)
	return true, err
}
