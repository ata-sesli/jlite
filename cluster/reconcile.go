package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/transfer"
)

// A controller checkpoint is evidence of local work only. Even an active
// checkpoint must be compared with the broker before a restart can serve.
func (c *controller) checkpoint(name string) (revision uint64, assignment, state string, err error) {
	s, err := engine.PrepareSQL(c.db, "SELECT revision,assignment,state FROM placements WHERE namespace=?", name)
	if err != nil {
		return 0, "", "", err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil || step == zova.StepDone {
		return 0, "", "", err
	}
	rev, err := s.ColumnInt64(0)
	if err != nil || rev <= 0 {
		return 0, "", "", errors.Join(jlite.ErrIdentityMismatch, err)
	}
	assignment, ok, err := s.ColumnText(1)
	if err != nil || !ok {
		return 0, "", "", errors.Join(jlite.ErrIdentityMismatch, err)
	}
	state, ok, err = s.ColumnText(2)
	if err != nil || !ok {
		return 0, "", "", errors.Join(jlite.ErrIdentityMismatch, err)
	}
	return uint64(rev), assignment, state, nil
}

func (r *Runtime) startManaged(ctx context.Context) error {
	err := r.awaitControl(ctx)
	ctx, cancel := context.WithTimeout(ctx, r.options.Broker.RequestTimeout)
	defer cancel()
	if err == nil {
		err = r.loadCreated()
	}
	if err != nil {
		return err
	}
	names, err := r.recordedNames(ctx)
	if err != nil {
		return err
	}
	for _, name := range names {
		if err = r.syncNamespace(name); err != nil && !errors.Is(err, jlite.ErrNodeBlocked) {
			return err
		}
	}
	if !txWorkerOff && !r.manualTx {
		r.retries.Add(1)
		go r.runTransactions()
	}
	r.retries.Add(1)
	go r.runChanges()
	if r.options.FailoverAfter > 0 {
		r.retries.Add(1)
		go r.runFailover()
	}
	r.retries.Add(1)
	go r.runReconcile()
	return nil
}

// runReconcile syncs placements when the control stream stores one. The
// timer covers lost notifications, a lost control connection and blocked
// namespaces, which no record announces.
func (r *Runtime) runReconcile() {
	defer r.retries.Done()
	var sub *nats.Subscription
	defer func() {
		if sub != nil {
			_ = sub.Unsubscribe()
		}
	}()
	for {
		changed := r.placed.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), r.options.Broker.RequestTimeout)
		if sub == nil || !sub.IsValid() {
			sub, _ = r.subscribeControl(ctx, transfer.NotifySubject(placementSubject("*")), &r.placed)
		}
		// Without the list, the known namespaces are still reconciled.
		names, _ := r.recordedNames(ctx)
		cancel()
		for _, name := range names {
			r.reconcile.Lock()
			if r.closed {
				r.reconcile.Unlock()
				return
			}
			err := r.syncNamespace(name)
			if err != nil && !errors.Is(err, jlite.ErrNodeBlocked) {
				r.mu.Lock()
				if n := r.nodes[name]; n != nil {
					n.mu.Lock()
					n.status.PlacementError = err.Error()
					n.mu.Unlock()
				}
				r.mu.Unlock()
			}
			r.reconcile.Unlock()
		}
		select {
		case <-r.stop:
			return
		case <-changed:
		case <-time.After(time.Second):
		}
	}
}

// Serialize placement changes with shutdown and RetryOpen. A file can seed
// a never-assigned namespace only at its owner.
func (r *Runtime) syncNamespace(name string) error {
	seed, err := r.cfg.Assignment(name)
	created := errors.Is(err, jlite.ErrUnknownNamespace) && jlite.ValidID(name)
	if err != nil && !created {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), r.options.Broker.RequestTimeout)
	defer cancel()
	s, err := r.control(ctx, false)
	if err != nil {
		return err
	}
	p, err := r.fetchPlacement(ctx, s, name)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		rev, _, _, e := r.controller.checkpoint(name)
		if e != nil {
			return e
		}
		if rev != 0 {
			return jlite.ErrStreamIdentity
		}
		if created {
			return jlite.ErrUnknownNamespace
		}
		if seed.Owner != r.cfg.NodeID {
			return nil
		}
		p, err = r.storePlacement(ctx, s, r.initialPlacement(seed))
	}
	if err != nil {
		return err
	}
	if p.Deleted {
		return r.applyPlacement(p)
	}
	if fenced(p) && p.Successor == r.cfg.NodeID {
		// Only a terminal record naming this node can trigger promotion. A
		// failed attempt leaves the namespace offline here, not the runtime.
		start := time.Now()
		if err = r.promoteLocked(ctx, name, p.Revision); err == nil {
			_, err = r.finishLocked(ctx, name, p.Revision)
		}
		if err == nil {
			r.metrics.promotions.Add(1)
			r.metrics.promotion.since(start)
		}
		if err != nil {
			return fmt.Errorf("%w: promotion: %w", jlite.ErrNodeBlocked, err)
		}
		if p, err = r.fetchPlacement(ctx, s, name); err != nil {
			return err
		}
	}
	// A former owner that missed its successor's takeover, for example
	// behind a partition, may have recreated its history's streams before
	// it learned of it. Once reconcileFence has closed its node, so its
	// publisher has stopped, it deletes them, once per history.
	var retired string
	if !fenced(p) && p.Owner != r.cfg.NodeID {
		if retired, err = r.controller.ownedHistory(name, r.cfg.NodeID); err != nil {
			return err
		}
	}
	if err = r.reconcileFence(ctx, s, p); err != nil {
		return err
	}
	if retired != "" && r.droppedHistory[name] != retired {
		if js, e := r.controlBroker(ctx); e == nil && dropHistory(ctx, js, name, retired) {
			if r.droppedHistory == nil {
				r.droppedHistory = make(map[string]string)
			}
			r.droppedHistory[name] = retired
		}
	}
	if len(p.Prepared) != 0 && !fenced(p) && p.Owner == r.cfg.NodeID {
		// Opening the namespace can outlast ctx, which predates it.
		ctx, cancel := context.WithTimeout(context.Background(), r.options.Broker.RequestTimeout)
		defer cancel()
		return r.confirmPromoted(ctx, p)
	}
	return nil
}

func (r *Runtime) detach(name string) error {
	r.mu.Lock()
	n := r.nodes[name]
	delete(r.nodes, name)
	delete(r.failed, name)
	r.mu.Unlock()
	if n != nil {
		return n.Close()
	}
	return nil
}

func (r *Runtime) setHosted(name string, host bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hosted = nil
	for _, known := range r.names() {
		if known == name && host || known != name && (r.nodes[known] != nil || r.failed[known] != nil) {
			r.hosted = append(r.hosted, known)
		}
	}
}

func (c *controller) recordPending(p jlite.Placement, data string) error {
	return engine.ExecuteSQL(c.db, `INSERT INTO placements VALUES(?,?,?,'pending')
 ON CONFLICT(namespace) DO UPDATE SET revision=excluded.revision,assignment=excluded.assignment,state='pending'`, p.Namespace, int64(p.Revision), data)
}

func (r *Runtime) applyPlacement(p jlite.Placement) error {
	name := p.Namespace
	c := r.controller
	rev, old, state, err := c.checkpoint(name)
	if err != nil {
		return err
	}
	data, err := json.Marshal(p)
	if err != nil {
		return err
	}
	if p.Revision < rev || p.Revision == rev && old != string(data) {
		return jlite.ErrPlacementConflict
	}
	if p.Deleted {
		if p.Revision == rev {
			return nil
		}
		return r.applyDeleted(p, string(data))
	}
	host := p.Hosts(r.cfg.NodeID)
	if p.Revision != rev {
		hs, e := c.txHolds(name)
		if e != nil {
			return e
		}
		// A revoked or superseded holder goes offline with its holds and
		// native prepares intact. Nothing here deletes them.
		if len(hs) != 0 && p.Revoked == 0 && host {
			// Only retire the exact holder named by a durable handoff of
			// every hold.
			if p.FenceToken == "" || p.Owner != r.cfg.NodeID || len(p.Prepared) != len(hs) {
				return engine.ErrTxHeld
			}
			cut, e := engine.DecodeToken(p.FenceToken)
			if e != nil {
				return engine.ErrTxInvariant
			}
			for _, h := range hs {
				ref := transferOf(p, h.Key)
				if ref == nil || ref.Revision != h.Revision || h.Revision != rev || !slices.Equal(ref.Members, h.Members) {
					return engine.ErrTxHeld
				}
				if cut.HistoryID != h.History {
					return engine.ErrTxInvariant
				}
			}
		}
	}
	if fenced(p) {
		if rev == p.Revision && state == "removed" {
			if _, e := r.node(name); !host || errors.Is(e, jlite.ErrOwnerFenced) {
				return nil
			}
		}
		if err = r.detach(name); err != nil {
			return err
		}
		r.setHosted(name, host)
		if host {
			r.mu.Lock()
			r.failed[name] = errTerminal
			r.mu.Unlock()
			r.opened.Fire()
		}
		return engine.ExecuteSQL(c.db, `INSERT INTO placements VALUES(?,?,?,'removed')
 ON CONFLICT(namespace) DO UPDATE SET revision=excluded.revision,assignment=excluded.assignment,state='removed'`, name, int64(p.Revision), string(data))
	}
	if p.Revision == rev {
		if !host && state == "removed" {
			return nil
		}
		if n, e := r.node(name); e == nil && n.link.revision == rev && state == "active" {
			n.mu.Lock()
			n.status.PlacementError = ""
			n.mu.Unlock()
			return nil
		}
	}
	if err = c.recordPending(p, string(data)); err != nil {
		return err
	}
	if err = r.detach(name); err != nil {
		return err
	}
	r.setHosted(name, host)
	if !host {
		return engine.ExecuteSQL(c.db, "UPDATE placements SET state='removed' WHERE namespace=?", name)
	}
	if err = engine.ExecuteSQL(c.db, `INSERT INTO namespace_work VALUES(?,?,(SELECT revision FROM controller),'pending',0,'')
 ON CONFLICT(namespace) DO UPDATE SET owner=excluded.owner,revision=excluded.revision,state='pending',failure=''`, name, p.Owner); err != nil {
		return err
	}
	if err = r.open(p); err != nil {
		return err
	}
	if _, err = r.node(name); err != nil {
		return err
	}
	return engine.ExecuteSQL(c.db, "UPDATE placements SET state='active' WHERE namespace=?", name)
}

// errTerminal keeps a namespace offline while its applied placement is
// terminal. Unlike a failed open, a later placement ends it.
var errTerminal = fmt.Errorf("%w", jlite.ErrOwnerFenced)

// An offline standby cannot rely on its old local assignment after removal.
// A node that placement names owner but that is still opening the namespace,
// as right after a promotion, waits for it rather than refusing the request.
// Any other node without the namespace refuses with the owner it read, so
// forwarding does not read the placement again.
func (r *Runtime) assignedNode(ctx context.Context, name string) (*Node, error) {
	n, err := r.node(name)
	terminal := errors.Is(err, errTerminal)
	if r.cluster == nil || err != nil && !terminal && !errors.Is(err, jlite.ErrNotAssigned) && !errors.Is(err, jlite.ErrUnknownNamespace) {
		return n, err
	}
	read, cancel := context.WithTimeout(ctx, r.options.Broker.RequestTimeout)
	defer cancel()
	refused := err
	p, err := r.Placement(read, name)
	if terminal && !p.Deleted && (err != nil || fenced(p) || p.Owner != r.cfg.NodeID) {
		return nil, refused
	}
	if err != nil {
		return nil, err
	}
	if fenced(p) {
		return nil, refusal(p)
	}
	if n == nil && p.Owner == r.cfg.NodeID {
		if n, err = r.awaitNode(ctx, name); err != nil {
			return nil, err
		}
	}
	if n == nil || !p.Hosts(r.cfg.NodeID) {
		return nil, notHosted{p}
	}
	if n.epoch != p.OwnershipEpoch {
		return nil, jlite.ErrOwnershipEpoch
	}
	if n.link.revision != p.Revision {
		return nil, jlite.ErrPlacementConflict
	}
	return n, nil
}

// notHosted refuses a request for a namespace this node holds no copy of,
// carrying the placement it read.
type notHosted struct{ placement jlite.Placement }

func (notHosted) Error() string { return jlite.ErrNotAssigned.Error() }
func (notHosted) Unwrap() error { return jlite.ErrNotAssigned }

// awaitNode waits until reconciliation installs this node's copy of a
// namespace, or fails to open it. A context without a deadline waits at most
// the broker request timeout.
func (r *Runtime) awaitNode(ctx context.Context, name string) (*Node, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.options.Broker.RequestTimeout)
		defer cancel()
	}
	for {
		opened := r.opened.Wait()
		n, err := r.node(name)
		if !errors.Is(err, jlite.ErrNotAssigned) && !errors.Is(err, errTerminal) {
			return n, err
		}
		select {
		case <-opened:
		case <-r.stop:
			return nil, jlite.ErrNodeClosed
		case <-ctx.Done():
			return nil, fmt.Errorf("%w: the namespace is still opening: %w", jlite.ErrNotAssigned, ctx.Err())
		}
	}
}
