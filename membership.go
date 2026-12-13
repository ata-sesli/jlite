package jlite

import (
	"context"
	"errors"
	"slices"

	"github.com/nats-io/nats.go/jetstream"
)

var (
	ErrStandbyBehind = errors.New("standby has not confirmed application through the owner cut")
	ErrCandidate     = errors.New("withdraw standby nomination before removal")
)

// PromotionCandidate records historical evidence only. Neither nomination
// nor an applied token proves that promotion is safe.
type PromotionCandidate struct {
	Node         string `json:"node"`
	Identity     string `json:"identity"`
	AppliedToken string `json:"applied_token"`
}

func registeredStandby(ctx context.Context, s jetstream.Stream, node string) (string, error) {
	subject := controlPrefix + "node." + node
	msg, err := s.GetLastMsgForSubject(ctx, subject)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return "", ErrUnregistered
	}
	if err != nil {
		return "", err
	}
	if msg.Subject != subject || !validID(string(msg.Data)) {
		return "", ErrIdentityMismatch
	}
	return string(msg.Data), nil
}

func (p Placement) validateCandidates() error {
	seen := map[string]bool{}
	for _, m := range p.Candidates {
		if seen[m.Node] || !slices.Contains(p.Replicas, m.Node) || !validID(m.Identity) {
			return ErrIdentityMismatch
		}
		if _, err := decodeToken(m.AppliedToken); err != nil {
			return err
		}
		seen[m.Node] = true
	}
	return nil
}

// NominateStandby records a candidate at a verified native cut. Later
// commits do not extend this proof. Promotion stays disabled.
func (r *Runtime) NominateStandby(ctx context.Context, name, node string, expected uint64) (Placement, error) {
	return r.changeStandby(ctx, name, node, expected, nominate)
}

func (r *Runtime) WithdrawStandby(ctx context.Context, name, node string, expected uint64) (Placement, error) {
	return r.changeStandby(ctx, name, node, expected, withdraw)
}

type standbyChange int

const (
	addReplica standbyChange = iota
	removeReplica
	nominate
	withdraw
)

func (r *Runtime) editMembership(ctx context.Context, s jetstream.Stream, p *Placement, node string, op standbyChange) error {
	index := slices.Index(p.Replicas, node)
	candidate := slices.IndexFunc(p.Candidates, func(c PromotionCandidate) bool { return c.Node == node })
	if op == addReplica && index >= 0 || op != addReplica && index < 0 {
		return ErrInvalidConfig
	}
	switch op {
	case addReplica:
		if _, err := registeredStandby(ctx, s, node); err != nil {
			return err
		}
		p.Replicas = append(slices.Clone(p.Replicas), node)
	case removeReplica:
		if candidate >= 0 {
			return ErrCandidate
		}
		p.Replicas = slices.Delete(slices.Clone(p.Replicas), index, index+1)
	case nominate:
		if candidate >= 0 {
			return ErrInvalidConfig
		}
		identity, err := registeredStandby(ctx, s, node)
		if err != nil {
			return err
		}
		n, err := r.node(p.Namespace)
		if err != nil {
			return err
		}
		if n.link.revision != p.Revision || n.epoch != p.OwnershipEpoch {
			return ErrPlacementConflict
		}
		cut, err := n.ownerCut()
		if err != nil {
			return err
		}
		pos, err := decodeToken(cut)
		if err != nil {
			return err
		}
		status, err := n.Status()
		if err != nil {
			return err
		}
		if status.HistoryID != pos.HistoryID || !slices.ContainsFunc(status.Standbys, func(a StandbyProgress) bool {
			return a.NodeID == node && a.Identity == identity && a.Received >= pos.K && a.Applied >= pos.K
		}) {
			return ErrStandbyBehind
		}
		p.Candidates = append(slices.Clone(p.Candidates), PromotionCandidate{Node: node, Identity: identity, AppliedToken: cut})
	case withdraw:
		if candidate < 0 {
			return ErrInvalidConfig
		}
		p.Candidates = slices.Delete(slices.Clone(p.Candidates), candidate, candidate+1)
		if len(p.Candidates) == 0 {
			p.Candidates = nil
		}
	default:
		return ErrInvalidConfig
	}
	return r.checkAssignment(p.Assignment)
}
