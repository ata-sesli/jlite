package jlite

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/nats-io/nats.go/jetstream"
)

var (
	ErrStaticPlacement   = errors.New("managed placement requires cluster_id")
	ErrPlacementConflict = errors.New("assignment revision changed")
	ErrUnregistered      = errors.New("standby has not registered")
)

// Placement.Revision is the JetStream subject's last stream sequence. It
// orders assignments, not ownership grants. Only replicas may change.
type Placement struct {
	Assignment
	Revision uint64 `json:"revision"`
}

func (r *Runtime) checkAssignment(a Assignment) error {
	seed, err := r.cfg.assignment(a.Namespace)
	if err != nil {
		return err
	}
	if a.Owner != seed.Owner || a.Policy != seed.Policy {
		return ErrIdentityMismatch
	}
	c := r.cfg
	c.Namespaces = []Assignment{a}
	return c.Validate()
}

func placementSubject(name string) string { return controlPrefix + "assignment." + name }

func (r *Runtime) fetchPlacement(ctx context.Context, s jetstream.Stream, name string) (Placement, error) {
	subject := placementSubject(name)
	msg, err := s.GetLastMsgForSubject(ctx, subject)
	if err != nil {
		return Placement{}, err
	}
	var a Assignment
	if msg.Subject != subject || msg.Sequence == 0 || msg.Sequence > maxSequence || json.Unmarshal(msg.Data, &a) != nil || a.Namespace != name {
		return Placement{}, ErrIdentityMismatch
	}
	if err = r.checkAssignment(a); err != nil {
		return Placement{}, err
	}
	return Placement{Assignment: a, Revision: msg.Sequence}, nil
}

// Always read back, including after a missing publish reply. A caller never
// retries a write against a newly observed revision implicitly.
func (r *Runtime) storePlacement(ctx context.Context, s jetstream.Stream, a Assignment, expected uint64) (Placement, error) {
	if err := r.checkAssignment(a); err != nil {
		return Placement{}, err
	}
	if a.Owner != r.cfg.NodeID {
		return Placement{}, ErrNotOwner
	}
	data, err := json.Marshal(a)
	if err != nil {
		return Placement{}, err
	}
	send := r.publishControl(ctx, placementSubject(a.Namespace), data, expected)
	actual, err := r.fetchPlacement(ctx, s, a.Namespace)
	if err != nil {
		return Placement{}, errors.Join(send, err)
	}
	if actual.Revision <= expected || !slices.Equal(a.Replicas, actual.Replicas) {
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
	return r.changeStandby(ctx, name, node, expected, true)
}

func (r *Runtime) RemoveStandby(ctx context.Context, name, node string, expected uint64) (Placement, error) {
	return r.changeStandby(ctx, name, node, expected, false)
}

func (r *Runtime) changeStandby(ctx context.Context, name, node string, expected uint64, add bool) (Placement, error) {
	if r.cluster == nil {
		return Placement{}, ErrStaticPlacement
	}
	seed, err := r.cfg.assignment(name)
	if err != nil {
		return Placement{}, err
	}
	if seed.Owner != r.cfg.NodeID {
		return Placement{}, ErrNotOwner
	}
	if node == seed.Owner || !slices.Contains(r.cfg.Nodes, node) {
		return Placement{}, ErrInvalidConfig
	}
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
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
	if expected != current.Revision {
		return current, ErrPlacementConflict
	}
	rev, _, _, err := r.controller.checkpoint(name)
	if err != nil {
		return current, err
	}
	if rev != expected {
		return current, ErrPlacementConflict
	}
	a := current.Assignment
	index := slices.Index(a.Replicas, node)
	if add == (index >= 0) {
		return current, ErrInvalidConfig
	}
	if add {
		subject := controlPrefix + "node." + node
		msg, err := s.GetLastMsgForSubject(ctx, subject)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			return current, ErrUnregistered
		}
		if err != nil {
			return current, err
		}
		if msg.Subject != subject || !validID(string(msg.Data)) {
			return current, ErrIdentityMismatch
		}
		a.Replicas = append(slices.Clone(a.Replicas), node)
	} else {
		a.Replicas = slices.Delete(slices.Clone(a.Replicas), index, index+1)
	}
	if err = r.checkAssignment(a); err != nil {
		return current, err
	}
	// Stop admission and drain before CAS. On an ambiguous result the old
	// writer stays closed until reconciliation reads the authoritative state.
	if err = r.detach(name); err != nil {
		return current, err
	}
	next, err := r.storePlacement(ctx, s, a, expected)
	if err != nil {
		return next, err
	}
	return next, r.applyPlacement(next)
}
