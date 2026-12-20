package jlite

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"

	"github.com/nats-io/nats.go/jetstream"
)

var (
	ErrOwnershipEpoch    = errors.New("stale or invalid ownership grant")
	ErrStaticPlacement   = errors.New("managed placement requires cluster_id")
	ErrPlacementConflict = errors.New("assignment revision changed")
	ErrUnregistered      = errors.New("standby has not registered")
)

// Placement.Revision is the JetStream subject's last stream sequence. It
// orders placement changes independently of the owner's grant. The seed
// owner's epoch is its immutable registration sequence in this stream; a
// successor's comes from its Grant.
type Placement struct {
	Assignment
	Grant      *successorGrant      `json:"grant,omitempty"`
	Candidates []PromotionCandidate `json:"candidates,omitempty"`
	FenceToken string               `json:"fence_token,omitempty"`
	Successor  string               `json:"successor,omitempty"`
	Prepared   *preparedTransfer    `json:"prepared,omitempty"`
	Revision   uint64               `json:"revision,omitempty"`
	// Revoked is the authority record that ended the owner's grant
	// without its cooperation. FenceToken is then the confirmed cut, and is
	// empty when nothing was confirmed.
	Revoked        uint64 `json:"revoked,omitempty"`
	OwnerIdentity  string `json:"owner_identity"`
	OwnershipEpoch uint64 `json:"ownership_epoch"`
}

// Only the seed owner holds a placement without a grant.
func (r *Runtime) checkPlacement(p Placement) error {
	seed, err := r.cfg.assignment(p.Namespace)
	if err != nil {
		return err
	}
	owner := seed.Owner
	if p.Grant != nil {
		owner = p.Grant.Node
	}
	if p.Owner != owner || p.Policy != seed.Policy || p.schema().canonical() != seed.schema().canonical() {
		return ErrIdentityMismatch
	}
	c := r.cfg
	c.Namespaces = []Assignment{p.Assignment}
	return c.Validate()
}

// fenced reports a terminal placement: a cooperative fence or a revocation.
func (p Placement) fenced() bool { return p.FenceToken != "" || p.Revoked != 0 }

func placementSubject(name string) string { return controlPrefix + "assignment." + name }

func (r *Runtime) fetchPlacement(ctx context.Context, s jetstream.Stream, name string) (Placement, error) {
	subject := placementSubject(name)
	msg, err := s.GetLastMsgForSubject(ctx, subject)
	if err != nil {
		return Placement{}, err
	}
	var p Placement
	if msg.Subject != subject || msg.Sequence == 0 || msg.Sequence > maxSequence || json.Unmarshal(msg.Data, &p) != nil || p.Namespace != name || p.Revision != 0 {
		return Placement{}, ErrIdentityMismatch
	}
	if err = p.validateCandidates(); err != nil {
		return Placement{}, err
	}
	if err = r.checkPlacement(p); err != nil {
		return Placement{}, err
	}
	registration := controlPrefix + "node." + p.Owner
	owner, err := s.GetLastMsgForSubject(ctx, registration)
	if err != nil {
		return Placement{}, errors.Join(ErrOwnershipEpoch, err)
	}
	if owner.Subject != registration || !validID(p.OwnerIdentity) || p.OwnerIdentity != string(owner.Data) || !p.validEpoch(owner.Sequence) || owner.Sequence >= msg.Sequence || p.Revoked >= msg.Sequence || p.Grant != nil && p.Grant.Revision >= msg.Sequence || p.Owner == r.cfg.NodeID && p.OwnerIdentity != r.controller.identity {
		return Placement{}, ErrOwnershipEpoch
	}
	p.Revision = msg.Sequence
	return p, nil
}

// Tracking and Restore stay local to each owner's configuration.
func (r *Runtime) initialPlacement(a Assignment) Placement {
	a.Tracking, a.Restore = nil, ""
	return Placement{Assignment: a, OwnerIdentity: r.controller.identity, OwnershipEpoch: r.controller.registrationEpoch}
}

// Always read back, including after a missing publish reply. A caller never
// retries a write against a newly observed revision implicitly.
func (r *Runtime) storePlacement(ctx context.Context, s jetstream.Stream, p Placement) (Placement, error) {
	if err := p.validateCandidates(); err != nil {
		return Placement{}, err
	}
	if err := r.checkPlacement(p); err != nil {
		return Placement{}, err
	}
	if p.Owner != r.cfg.NodeID {
		return Placement{}, ErrNotOwner
	}
	if p.OwnerIdentity != r.controller.identity || !p.validEpoch(r.controller.registrationEpoch) {
		return Placement{}, ErrOwnershipEpoch
	}
	expected := p.Revision
	p.Revision = 0
	data, err := json.Marshal(p)
	if err != nil {
		return Placement{}, err
	}
	send := r.publishControl(ctx, placementSubject(p.Namespace), data, expected)
	actual, err := r.fetchPlacement(ctx, s, p.Namespace)
	if err != nil {
		return Placement{}, errors.Join(send, err)
	}
	p.Revision = actual.Revision
	if actual.Revision <= expected || !reflect.DeepEqual(p, actual) {
		return actual, errors.Join(ErrPlacementConflict, send)
	}
	return actual, nil
}

// Placement fetches the authoritative assignment, including on unassigned nodes.
func (r *Runtime) Placement(ctx context.Context, name string) (Placement, error) {
	if r.cluster == nil {
		return Placement{}, ErrStaticPlacement
	}
	if _, err := r.cfg.assignment(name); err != nil {
		return Placement{}, err
	}
	s, err := r.control(ctx, false)
	if err != nil {
		return Placement{}, err
	}
	return r.fetchPlacement(ctx, s, name)
}

// AddStandby changes desired placement. The new replica counts toward
// durability only after it reports native progress for this revision.
func (r *Runtime) AddStandby(ctx context.Context, name, node string, expected uint64) (Placement, error) {
	return r.changeStandby(ctx, name, node, expected, addReplica)
}

func (r *Runtime) RemoveStandby(ctx context.Context, name, node string, expected uint64) (Placement, error) {
	return r.changeStandby(ctx, name, node, expected, removeReplica)
}

func (r *Runtime) changeStandby(ctx context.Context, name, node string, expected uint64, op standbyChange) (Placement, error) {
	if r.cluster == nil {
		return Placement{}, ErrStaticPlacement
	}
	if _, err := r.cfg.assignment(name); err != nil {
		return Placement{}, err
	}
	if !slices.Contains(r.cfg.Nodes, node) {
		return Placement{}, ErrInvalidConfig
	}
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
	r.mu.RLock()
	draining := r.drained != nil || r.drains[name] != nil
	r.mu.RUnlock()
	if draining {
		return Placement{}, ErrDraining
	}
	if r.closed {
		return Placement{}, ErrNodeClosed
	}
	ctx, cancel := context.WithTimeout(ctx, r.options.Broker.RequestTimeout)
	defer cancel()
	s, err := r.control(ctx, false)
	if err != nil {
		return Placement{}, err
	}
	current, err := r.fetchPlacement(ctx, s, name)
	if err != nil {
		return Placement{}, err
	}
	if current.fenced() {
		return current, ErrOwnerFenced
	}
	if current.Owner != r.cfg.NodeID {
		return current, ErrNotOwner
	}
	if node == current.Owner {
		return current, ErrInvalidConfig
	}
	if expected != current.Revision {
		return current, ErrPlacementConflict
	}
	// A successor still carrying its predecessor's prepared participant
	// keeps its membership until the transaction completes.
	if current.Prepared != nil {
		return current, errTxHeld
	}
	rev, _, _, err := r.controller.checkpoint(name)
	if err != nil {
		return current, err
	}
	if rev != expected {
		return current, ErrPlacementConflict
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
