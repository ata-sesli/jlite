package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"

	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
)

// Only the seed owner holds a placement without a grant.
func (r *Runtime) checkPlacement(p jlite.Placement) error {
	seed, err := r.cfg.Assignment(p.Namespace)
	if err != nil {
		return err
	}
	owner := seed.Owner
	if p.Grant != nil {
		owner = p.Grant.Node
	}
	if p.Owner != owner || p.Policy != seed.Policy || engine.CanonicalSchema(p.Schema()) != engine.CanonicalSchema(seed.Schema()) {
		return jlite.ErrIdentityMismatch
	}
	c := r.cfg
	c.Namespaces = []jlite.Assignment{p.Assignment}
	return c.Validate()
}

// fenced reports a terminal placement: a cooperative fence or a revocation.
func fenced(p jlite.Placement) bool { return p.FenceToken != "" || p.Revoked != 0 }

func placementSubject(name string) string { return controlPrefix + "assignment." + name }

func (r *Runtime) fetchPlacement(ctx context.Context, s jetstream.Stream, name string) (jlite.Placement, error) {
	subject := placementSubject(name)
	msg, err := s.GetLastMsgForSubject(ctx, subject)
	if err != nil {
		return jlite.Placement{}, err
	}
	var p jlite.Placement
	if msg.Subject != subject || msg.Sequence == 0 || msg.Sequence > jlite.MaxSequence || json.Unmarshal(msg.Data, &p) != nil || p.Namespace != name || p.Revision != 0 {
		return jlite.Placement{}, jlite.ErrIdentityMismatch
	}
	if err = validateCandidates(p); err != nil {
		return jlite.Placement{}, err
	}
	if err = r.checkPlacement(p); err != nil {
		return jlite.Placement{}, err
	}
	registration := controlPrefix + "node." + p.Owner
	owner, err := s.GetLastMsgForSubject(ctx, registration)
	if err != nil {
		return jlite.Placement{}, errors.Join(jlite.ErrOwnershipEpoch, err)
	}
	if owner.Subject != registration || !jlite.ValidID(p.OwnerIdentity) || p.OwnerIdentity != string(owner.Data) || !validEpoch(p, owner.Sequence) || owner.Sequence >= msg.Sequence || p.Revoked >= msg.Sequence || p.Grant != nil && p.Grant.Revision >= msg.Sequence || p.Owner == r.cfg.NodeID && p.OwnerIdentity != r.controller.identity {
		return jlite.Placement{}, jlite.ErrOwnershipEpoch
	}
	p.Revision = msg.Sequence
	return p, nil
}

// Tracking and Restore stay local to each owner's configuration.
func (r *Runtime) initialPlacement(a jlite.Assignment) jlite.Placement {
	a.Tracking, a.Restore = nil, ""
	return jlite.Placement{Assignment: a, OwnerIdentity: r.controller.identity, OwnershipEpoch: r.controller.registrationEpoch}
}

// Always read back, including after a missing publish reply. A caller never
// retries a write against a newly observed revision implicitly.
func (r *Runtime) storePlacement(ctx context.Context, s jetstream.Stream, p jlite.Placement) (jlite.Placement, error) {
	if err := validateCandidates(p); err != nil {
		return jlite.Placement{}, err
	}
	if err := r.checkPlacement(p); err != nil {
		return jlite.Placement{}, err
	}
	if p.Owner != r.cfg.NodeID {
		return jlite.Placement{}, jlite.ErrNotOwner
	}
	if p.OwnerIdentity != r.controller.identity || !validEpoch(p, r.controller.registrationEpoch) {
		return jlite.Placement{}, jlite.ErrOwnershipEpoch
	}
	expected := p.Revision
	p.Revision = 0
	data, err := json.Marshal(p)
	if err != nil {
		return jlite.Placement{}, err
	}
	send := r.publishControl(ctx, placementSubject(p.Namespace), data, expected)
	actual, err := r.fetchPlacement(ctx, s, p.Namespace)
	if err != nil {
		return jlite.Placement{}, errors.Join(send, err)
	}
	p.Revision = actual.Revision
	if actual.Revision <= expected || !reflect.DeepEqual(p, actual) {
		return actual, errors.Join(jlite.ErrPlacementConflict, send)
	}
	return actual, nil
}

// Placement fetches the authoritative assignment, including on unassigned nodes.
func (r *Runtime) Placement(ctx context.Context, name string) (jlite.Placement, error) {
	if r.cluster == nil {
		return jlite.Placement{}, jlite.ErrStaticPlacement
	}
	if _, err := r.cfg.Assignment(name); err != nil {
		return jlite.Placement{}, err
	}
	s, err := r.control(ctx, false)
	if err != nil {
		return jlite.Placement{}, err
	}
	return r.fetchPlacement(ctx, s, name)
}

// AddStandby changes desired placement. The new replica counts toward
// durability only after it reports native progress for this revision.
func (r *Runtime) AddStandby(ctx context.Context, name, node string, expected uint64) (jlite.Placement, error) {
	return r.changeStandby(ctx, name, node, expected, addReplica)
}

func (r *Runtime) RemoveStandby(ctx context.Context, name, node string, expected uint64) (jlite.Placement, error) {
	return r.changeStandby(ctx, name, node, expected, removeReplica)
}

func (r *Runtime) changeStandby(ctx context.Context, name, node string, expected uint64, op standbyChange) (jlite.Placement, error) {
	if r.cluster == nil {
		return jlite.Placement{}, jlite.ErrStaticPlacement
	}
	if _, err := r.cfg.Assignment(name); err != nil {
		return jlite.Placement{}, err
	}
	if !slices.Contains(r.cfg.Nodes, node) {
		return jlite.Placement{}, jlite.ErrInvalidConfig
	}
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
	r.mu.RLock()
	draining := r.drained != nil || r.drains[name] != nil
	r.mu.RUnlock()
	if draining {
		return jlite.Placement{}, jlite.ErrDraining
	}
	if r.closed {
		return jlite.Placement{}, jlite.ErrNodeClosed
	}
	ctx, cancel := context.WithTimeout(ctx, r.options.Broker.RequestTimeout)
	defer cancel()
	s, err := r.control(ctx, false)
	if err != nil {
		return jlite.Placement{}, err
	}
	current, err := r.fetchPlacement(ctx, s, name)
	if err != nil {
		return jlite.Placement{}, err
	}
	if fenced(current) {
		return current, jlite.ErrOwnerFenced
	}
	if current.Owner != r.cfg.NodeID {
		return current, jlite.ErrNotOwner
	}
	if node == current.Owner {
		return current, jlite.ErrInvalidConfig
	}
	if expected != current.Revision {
		return current, jlite.ErrPlacementConflict
	}
	// A successor still carrying its predecessor's prepared participant
	// keeps its membership until the transaction completes.
	if current.Prepared != nil {
		return current, engine.ErrTxHeld
	}
	rev, _, _, err := r.controller.checkpoint(name)
	if err != nil {
		return current, err
	}
	if rev != expected {
		return current, jlite.ErrPlacementConflict
	}
	if err = r.controller.requireFree(name); err != nil {
		return current, err
	}
	if n, e := r.node(name); e == nil && n.writer != nil {
		if err = n.checkPrepared(txHold{}); err != nil {
			return current, err
		}
	}
	desired := current
	if err = r.editMembership(ctx, s, &desired, node, op); err != nil {
		return current, err
	}
	// Stop admission and drain before CAS. On an ambiguous result the old
	// writer stays closed until reconciliation reads the authoritative state.
	if err = r.detach(name); err != nil {
		return current, err
	}
	next, err := r.storePlacement(ctx, s, desired)
	if err != nil {
		return next, err
	}
	return next, r.applyPlacement(next)
}
