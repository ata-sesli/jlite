package jlite

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
)

// Revision identifies the terminal owner CAS, not this message. The grant
// sequence becomes the effective assignment revision for all new traffic.
type successorGrant struct {
	Revision, Epoch                   uint64
	Node, Identity, Database, History string
}

func successorAssignment(p Placement, target string) Assignment {
	a := p.Assignment
	a.Owner = target
	a.Replicas = slices.DeleteFunc(slices.Clone(a.Replicas), func(node string) bool { return node == target })
	return a
}

// Only the private qualification runtime follows a single cooperative
// handoff. No registration, local checkpoint or timeout can mint a grant.
func (r *Runtime) routeSuccessor(ctx context.Context, s jetstream.Stream, p Placement) (Placement, error) {
	if !r.qualifyTransfer || p.Successor == "" || p.Owner == r.cfg.NodeID {
		return p, nil
	}
	if s.CachedInfo().Config.Replicas != 3 {
		return Placement{}, ErrStreamPolicy
	}
	subject := controlPrefix + "successor." + p.Namespace
	msg, err := s.GetLastMsgForSubject(ctx, subject)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return p, nil
	}
	if err != nil {
		return Placement{}, err
	}
	var g successorGrant
	if msg.Subject != subject || msg.Sequence <= p.Revision || msg.Sequence > maxSequence || json.Unmarshal(msg.Data, &g) != nil ||
		g.Revision != p.Revision || g.Epoch != p.OwnershipEpoch || g.Node != p.Successor || !validID(g.Database) || !validID(g.History) {
		return Placement{}, ErrPlacementConflict
	}
	cut, err := decodeToken(p.FenceToken)
	if err != nil || g.History == cut.HistoryID {
		return Placement{}, ErrObsoleteHistory
	}
	candidate, err := p.successor(g.Node, p.FenceToken)
	if err != nil {
		return Placement{}, err
	}
	identity, err := registeredStandby(ctx, s, g.Node)
	if err != nil {
		return Placement{}, err
	}
	if g.Identity != candidate.Identity || identity != g.Identity || g.Node == r.cfg.NodeID && identity != r.controller.identity {
		return Placement{}, ErrIdentityMismatch
	}
	a := successorAssignment(p, g.Node)
	cfg := r.cfg
	cfg.Namespaces = []Assignment{a}
	if err = cfg.Validate(); err != nil {
		return Placement{}, err
	}
	return Placement{Assignment: a, OwnerIdentity: g.Identity, OwnershipEpoch: g.Epoch, Revision: msg.Sequence, grant: &g, Prepared: p.Prepared}, nil
}

// Pin the first observed grant, including its broker sequence. A different
// publication, even a replay of the same data, requires intervention.
func (c *controller) pinSuccessor(p Placement) (err error) {
	data, err := json.Marshal(p.grant)
	if err != nil {
		return err
	}
	if err = executeSQL(c.db, "INSERT OR IGNORE INTO successor_work VALUES(?,?,?)", p.Namespace, int64(p.Revision), string(data)); err != nil {
		return err
	}
	s, err := prepareSQL(c.db, "SELECT revision FROM successor_work WHERE namespace=? AND grant_record=?", p.Namespace, string(data))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil || step != zova.StepRow {
		return errors.Join(err, ErrPlacementConflict)
	}
	rev, err := s.ColumnInt64(0)
	if err != nil || uint64(rev) != p.Revision {
		return errors.Join(err, ErrPlacementConflict)
	}
	return nil
}

// Never substitute a fresh main.zova for the verified promoted generation.
func (c *controller) promotedPath(p Placement, base string) (path string, err error) {
	s, err := prepareSQL(c.db, "SELECT generation FROM promotion_work WHERE namespace=? AND revision=? AND database_id=?", p.Namespace, int64(p.grant.Revision), p.grant.Database)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil || step != zova.StepRow {
		return "", errors.Join(err, ErrIdentityMismatch)
	}
	generation, ok, err := s.ColumnText(0)
	if err != nil || !ok || !strings.HasPrefix(generation, ".generation-") || filepath.Base(generation) != generation {
		return "", errors.Join(err, ErrIdentityMismatch)
	}
	path = filepath.Join(filepath.Dir(base), generation, filepath.Base(base))
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return "", errors.Join(err, ErrIdentityMismatch)
	}
	return path, nil
}
