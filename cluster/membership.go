package cluster

import (
	"context"
	"errors"
	"slices"

	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
)

func registeredStandby(ctx context.Context, s jetstream.Stream, node string) (string, error) {
	subject := controlPrefix + "node." + node
	msg, err := s.GetLastMsgForSubject(ctx, subject)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return "", jlite.ErrUnregistered
	}
	if err != nil {
		return "", err
	}
	if msg.Subject != subject || !jlite.ValidID(string(msg.Data)) {
		return "", jlite.ErrIdentityMismatch
	}
	return string(msg.Data), nil
}

func validateCandidates(p jlite.Placement) error {
	seen := map[string]bool{}
	for _, m := range p.Candidates {
		if seen[m.Node] || !slices.Contains(p.Replicas, m.Node) || !jlite.ValidID(m.Identity) {
			return jlite.ErrIdentityMismatch
		}
		if _, err := engine.DecodeToken(m.AppliedToken); err != nil {
			return err
		}
		seen[m.Node] = true
	}
	return nil
}

// NominateStandby records a candidate at a verified native cut. Later
// commits do not extend this proof. Promotion stays disabled.
func (r *Runtime) NominateStandby(ctx context.Context, name, node string, expected uint64) (jlite.Placement, error) {
	return r.changeStandby(ctx, name, node, expected, nominate)
}

func (r *Runtime) WithdrawStandby(ctx context.Context, name, node string, expected uint64) (jlite.Placement, error) {
	return r.changeStandby(ctx, name, node, expected, withdraw)
}

type standbyChange int

const (
	addReplica standbyChange = iota
	removeReplica
	nominate
	withdraw
)

func (r *Runtime) editMembership(ctx context.Context, s jetstream.Stream, p *jlite.Placement, node string, op standbyChange) error {
	index := slices.Index(p.Replicas, node)
	candidate := slices.IndexFunc(p.Candidates, func(c jlite.PromotionCandidate) bool { return c.Node == node })
	if !slices.Contains(r.cfg.Nodes, node) || node == p.Owner {
		return jlite.ErrInvalidConfig
	}
	if op == addReplica && index >= 0 || op != addReplica && index < 0 {
		return jlite.ErrInvalidConfig
	}
	switch op {
	case addReplica:
		if _, err := registeredStandby(ctx, s, node); err != nil {
			return err
		}
		p.Replicas = append(slices.Clone(p.Replicas), node)
	case removeReplica:
		if candidate >= 0 {
			return jlite.ErrCandidate
		}
		p.Replicas = slices.Delete(slices.Clone(p.Replicas), index, index+1)
	case nominate:
		if candidate >= 0 {
			return jlite.ErrInvalidConfig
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
			return jlite.ErrPlacementConflict
		}
		cut, err := n.ownerCut()
		if err != nil {
			return err
		}
		pos, err := engine.DecodeToken(cut)
		if err != nil {
			return err
		}
		status, err := n.Status()
		if err != nil {
			return err
		}
		if status.HistoryID != pos.HistoryID || !slices.ContainsFunc(status.Standbys, func(a jlite.StandbyProgress) bool {
			return a.NodeID == node && a.Identity == identity && a.Received >= pos.K && a.Applied >= pos.K
		}) {
			return jlite.ErrStandbyBehind
		}
		p.Candidates = append(slices.Clone(p.Candidates), jlite.PromotionCandidate{Node: node, Identity: identity, AppliedToken: cut})
	case withdraw:
		if candidate < 0 {
			return jlite.ErrInvalidConfig
		}
		p.Candidates = slices.Delete(slices.Clone(p.Candidates), candidate, candidate+1)
		if len(p.Candidates) == 0 {
			p.Candidates = nil
		}
	default:
		return jlite.ErrInvalidConfig
	}
	return nil
}
