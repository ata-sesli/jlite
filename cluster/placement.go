package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"

	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
)

// Only the seed owner holds a seed namespace's placement without a grant. A
// namespace created at runtime has no seed: its first record names the owner,
// and its schema must stay the one this node last read. The policy can differ
// from the seed's; Validate checks it against the current replicas.
func (r *Runtime) checkPlacement(p jlite.Placement) error {
	owner := p.Owner
	base, err := r.cfg.Assignment(p.Namespace)
	if err == nil {
		owner = base.Owner
	} else if base, err = r.assignment(p.Namespace); errors.Is(err, jlite.ErrUnknownNamespace) {
		base = p.Assignment
	} else if err != nil {
		return err
	}
	if p.Grant != nil {
		owner = p.Grant.Node
	}
	if p.Owner != owner || p.Policy != p.Policy.Normalized() || engine.CanonicalSchema(p.Schema()) != engine.CanonicalSchema(base.Schema()) {
		return jlite.ErrIdentityMismatch
	}
	c := r.cfg
	c.Namespaces = []jlite.Assignment{p.Assignment}
	return c.Validate()
}

// fenced reports a terminal placement: a cooperative fence, a revocation or
// a deletion.
func fenced(p jlite.Placement) bool { return p.FenceToken != "" || p.Revoked != 0 || p.Deleted }

// refusal is the error of a request that a terminal placement refuses.
func refusal(p jlite.Placement) error {
	if p.Deleted {
		return jlite.ErrNamespaceDeleted
	}
	return jlite.ErrOwnerFenced
}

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
	if _, err = r.cfg.Assignment(name); errors.Is(err, jlite.ErrUnknownNamespace) {
		r.created.add(p.Assignment)
	}
	return p, nil
}

// Tracking and Restore of a seed namespace stay local to each owner's
// configuration.
func (r *Runtime) initialPlacement(seed jlite.Assignment) jlite.Placement {
	seed.Tracking = nil
	return r.newPlacement(seed)
}

// newPlacement is the first record of a namespace this node owns. Its
// restore source is a path on this node.
func (r *Runtime) newPlacement(a jlite.Assignment) jlite.Placement {
	a.Restore = ""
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
	if !jlite.ValidID(name) {
		return jlite.Placement{}, jlite.ErrUnknownNamespace
	}
	s, err := r.control(ctx, false)
	if err != nil {
		return jlite.Placement{}, err
	}
	p, err := r.fetchPlacement(ctx, s, name)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		// Without a record, only the seed can name the namespace.
		if _, e := r.assignment(name); e != nil {
			err = e
		}
	}
	return p, err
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
	return r.changePlacement(ctx, name, expected, func(ctx context.Context, s jetstream.Stream, p *jlite.Placement) error {
		if r.draining(name) {
			return jlite.ErrDraining
		}
		return r.editMembership(ctx, s, p, node, op)
	})
}

// ChangePolicy replaces the namespace's durability and read policy. It runs
// on the owner. A write that still waits for standbys fails, with its
// sequence, and its retry follows the new policy. Setting the policy the
// namespace already has changes nothing.
func (r *Runtime) ChangePolicy(ctx context.Context, name string, policy jlite.NamespacePolicy, expected uint64) (jlite.Placement, error) {
	return r.changePlacement(ctx, name, expected, func(_ context.Context, _ jetstream.Stream, p *jlite.Placement) error {
		if r.draining(name) {
			return jlite.ErrDraining
		}
		p.Policy = policy.Normalized()
		return nil
	})
}

// changePlacement applies edit to the placement of a namespace this node
// owns, if its revision is still expected and no transaction holds it.
func (r *Runtime) changePlacement(ctx context.Context, name string, expected uint64, edit func(context.Context, jetstream.Stream, *jlite.Placement) error) (jlite.Placement, error) {
	if r.cluster == nil {
		return jlite.Placement{}, jlite.ErrStaticPlacement
	}
	if err := r.known(ctx, name); err != nil {
		return jlite.Placement{}, err
	}
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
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
		return current, refusal(current)
	}
	if current.Owner != r.cfg.NodeID {
		return current, jlite.ErrNotOwner
	}
	if expected != current.Revision {
		return current, jlite.ErrPlacementConflict
	}
	// A successor still carrying its predecessor's prepared participant
	// keeps its membership until the transaction completes.
	if len(current.Prepared) != 0 {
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
		if err = n.checkPrepared(nil); err != nil {
			return current, err
		}
	}
	desired := current
	if err = edit(ctx, s, &desired); err != nil {
		return current, err
	}
	if err = r.checkPlacement(desired); err != nil {
		return current, err
	}
	if reflect.DeepEqual(desired, current) {
		return current, nil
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
