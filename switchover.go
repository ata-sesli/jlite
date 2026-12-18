package jlite

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

// A nomination is evidence at an earlier cut, never an authorization. Only
// the drained owner may bind a target to its terminal placement CAS.
func (p Placement) successor(target, token string) (PromotionCandidate, error) {
	cut, err := decodeToken(token)
	if err != nil {
		return PromotionCandidate{}, err
	}
	for _, m := range p.Candidates {
		if m.Node != target {
			continue
		}
		enrolled, err := decodeToken(m.AppliedToken)
		if err != nil || enrolled.HistoryID != cut.HistoryID || enrolled.K > cut.K {
			return PromotionCandidate{}, ErrObsoleteHistory
		}
		return m, nil
	}
	return PromotionCandidate{}, ErrNotStandby
}

func (r *Runtime) checkSuccessor(ctx context.Context, n *Node, p Placement, token, target string) error {
	m, err := p.successor(target, token)
	if err != nil {
		return err
	}
	s, err := r.control(ctx, false)
	if err != nil {
		return err
	}
	if s.CachedInfo().Config.Replicas != 3 {
		return ErrStreamPolicy
	}
	identity, err := registeredStandby(ctx, s, target)
	if err != nil {
		return err
	}
	if identity != m.Identity {
		return ErrIdentityMismatch
	}
	if err = successorAssignment(p, target).validatePolicy(); err != nil {
		return err
	}
	status, err := n.Status()
	if err != nil {
		return err
	}
	cut, err := decodeToken(token)
	if err != nil {
		return err
	}
	if !status.Draining || !status.Ready || status.Published != cut.K {
		return ErrStandbyBehind
	}
	// Preserve the ordinary policy and all pinned receipt requirements even
	// when the chosen target already applied the final cut.
	if err = status.confirmCandidates(p, cut); err != nil {
		return err
	}
	for _, a := range status.Standbys {
		if a.NodeID == target && a.Identity == identity && a.Received == cut.K && a.Applied == cut.K {
			return nil
		}
	}
	return ErrStandbyBehind
}

// Qualification only. The runtime keeps the terminal placement offline.
// No automatic reconciliation path can invoke native promotion.
type promotionWork struct {
	path, database string
	sequence       uint64
}

func (r *Runtime) promotionSource(ctx context.Context, name string, revision uint64) (Placement, promotionWork, error) {
	var work promotionWork
	if r.closed {
		return Placement{}, work, ErrNodeClosed
	}
	if r.cluster == nil {
		return Placement{}, work, ErrStaticPlacement
	}
	s, err := r.control(ctx, false)
	if err != nil {
		return Placement{}, work, err
	}
	if s.CachedInfo().Config.Replicas != 3 {
		return Placement{}, work, ErrStreamPolicy
	}
	p, err := r.fetchPlacement(ctx, s, name)
	if err != nil {
		return p, work, err
	}
	if p.Revision != revision || p.FenceToken == "" || p.Successor != r.cfg.NodeID {
		return p, work, ErrPlacementConflict
	}
	m, err := p.successor(p.Successor, p.FenceToken)
	if err != nil {
		return p, work, err
	}
	identity, err := registeredStandby(ctx, s, p.Successor)
	if err != nil {
		return p, work, err
	}
	if identity != m.Identity || identity != r.controller.identity {
		return p, work, ErrIdentityMismatch
	}
	if err = r.controller.requireFree(name); err != nil {
		return p, work, err
	}
	if err = r.reconcileFence(ctx, s, p); err != nil {
		return p, work, err
	}
	l := replicationLink{ctl: r.controller, base: transferID{namespace: name, owner: p.Owner}}
	found, err := l.load()
	if err != nil {
		return p, work, err
	}
	cut, err := decodeToken(p.FenceToken)
	if err != nil {
		return p, work, err
	}
	if !found || l.set == "" || l.binding.History != cut.HistoryID || l.number != cut.K {
		return p, work, ErrStandbyBehind
	}
	path, err := namespacePath(r.dir, name, false)
	if err != nil {
		return p, work, err
	}
	work.path = filepath.Join(filepath.Dir(path), l.set, filepath.Base(path))
	work.database = l.binding.Database
	return p, work, nil
}

// This checkpoint proves that THIS generation was checked as a standby
// before Promote consumed the handle. Never interpret NeedsBootstrap alone
// as evidence of a successful promotion.
func (c *controller) promotionChecked(p Placement, w *promotionWork) (ok bool, err error) {
	s, err := prepareSQL(c.db, "SELECT revision,generation,database_id,sequence FROM promotion_work WHERE namespace=?", p.Namespace)
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil || step == zova.StepDone {
		return false, err
	}
	rev, err := s.ColumnInt64(0)
	if err != nil {
		return false, err
	}
	generation, valid, err := s.ColumnText(1)
	if err != nil || !valid || generation != filepath.Base(filepath.Dir(w.path)) || uint64(rev) != p.Revision {
		return false, errors.Join(err, ErrIdentityMismatch)
	}
	db, valid, err := s.ColumnText(2)
	if err != nil || !valid || db != w.database {
		return false, errors.Join(err, ErrIdentityMismatch)
	}
	sequence, err := s.ColumnInt64(3)
	if err != nil || sequence < 0 {
		return false, errors.Join(err, ErrIdentityMismatch)
	}
	w.sequence = uint64(sequence)
	return true, nil
}

func (r *Runtime) promoteStandby(ctx context.Context, name string, revision uint64) (err error) {
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
	return r.promoteLocked(ctx, name, revision)
}

func (r *Runtime) promoteLocked(ctx context.Context, name string, revision uint64) (err error) {
	p, w, err := r.promotionSource(ctx, name, revision)
	if err != nil {
		return err
	}
	checked, err := r.controller.promotionChecked(p, &w)
	if err != nil {
		return err
	}
	cut, err := decodeToken(p.FenceToken)
	if err != nil {
		return err
	}
	standby, err := zova.OpenStandby(w.path)
	if err != nil {
		var ze *zova.Error
		if !checked || !errors.As(err, &ze) || ze.Status != zova.StatusReplicationNeedsBootstrap {
			return err
		}
		return nil
	}
	defer func() {
		if standby != nil {
			err = errors.Join(err, standby.Close())
		}
	}()
	pos, err := standby.Positions()
	if err != nil {
		return err
	}
	if pos.Received != cut || pos.Applied != cut {
		return ErrStandbyBehind
	}
	count, err := standby.OpenPreparedRecords()
	if err != nil {
		return err
	}
	if p.Prepared != nil {
		if !r.qualifyTransfer || count != 1 {
			return errTxInvariant
		}
		if _, _, err = r.transferDecision(ctx, p, w.database); err != nil {
			return err
		}
	} else if count != 0 {
		return errTxHeld
	}
	reader, err := zova.OpenWithOptions(w.path, zova.OpenOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	state, readErr := readWriterState(reader)
	if err = errors.Join(readErr, reader.Close()); err != nil {
		return err
	}
	if state.Namespace != name || state.DatabaseID != w.database || state.Owner != p.Owner || state.NodeID != p.Owner || checked && w.sequence != state.Sequence {
		return ErrIdentityMismatch
	}
	if !checked {
		if err = executeSQL(r.controller.db, "INSERT INTO promotion_work VALUES(?,?,?,?,?)", name, int64(revision), filepath.Base(filepath.Dir(w.path)), w.database, int64(state.Sequence)); err != nil {
			return err
		}
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	applied, err := standby.Promote()
	standby = nil // Promote consumes the handle on both success and failure.
	if err != nil {
		return err
	}
	if applied != cut {
		return ErrIdentityMismatch
	}
	return nil
}

// Re-read the terminal grant after any interruption. The successor starts
// a distinct history; the previous history's tokens cannot acknowledge it.
func (r *Runtime) finishPromotion(ctx context.Context, name string, revision uint64) (source promotionWork, err error) {
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
	return r.finishLocked(ctx, name, revision)
}

func (r *Runtime) finishLocked(ctx context.Context, name string, revision uint64) (source promotionWork, err error) {
	p, w, err := r.promotionSource(ctx, name, revision)
	if err != nil {
		return source, err
	}
	checked, err := r.controller.promotionChecked(p, &w)
	if err != nil || !checked {
		return source, errors.Join(err, ErrIdentityMismatch)
	}
	_, lock, err := lockDatabase(w.path)
	if err != nil {
		return source, err
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	db, err := zova.Open(w.path)
	if err != nil {
		return source, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	if p.Prepared != nil {
		if !r.qualifyTransfer {
			return source, errTxHeld
		}
		if err = r.resolvePromoted(ctx, db, p, &w); err != nil {
			return source, err
		}
	}
	state, err := readWriterState(db)
	if err != nil {
		return source, err
	}
	if state.Namespace != name || state.DatabaseID != w.database || state.Sequence != w.sequence || state.Owner != state.NodeID || (state.Owner != p.Owner && state.Owner != p.Successor) {
		return source, ErrIdentityMismatch
	}
	outstanding, err := db.PreparedTransactions()
	if err != nil {
		return source, err
	}
	if len(outstanding) != 0 {
		return source, errTxHeld
	}
	if state.Owner == p.Owner {
		if err = executeSQL(db, "UPDATE jlite_state SET node=?,owner=? WHERE singleton=1", p.Successor, p.Successor); err != nil {
			return source, err
		}
	}
	if err = db.EnableReplication(zova.ReplicationOptions{Policy: zova.ReplicationPolicyBackpressure, CopyLagLimitBytes: copyLagBudget, RetentionLimitBytes: historyBudget}); err != nil {
		return source, err
	}
	st, err := db.ReplicationStatus()
	if err != nil {
		return source, err
	}
	previous, err := decodeToken(p.FenceToken)
	if err != nil {
		return source, err
	}
	if !st.Enabled || st.Invalidated || st.HistoryID == "" || st.HistoryID == previous.HistoryID {
		return source, ErrObsoleteHistory
	}
	// Only one new history can be bound to the handoff. Lost replies are
	// recoverable by comparing the complete immutable announcement.
	subject := controlPrefix + "successor." + name
	data, err := json.Marshal(successorGrant{revision, p.OwnershipEpoch, p.Successor, r.controller.identity, w.database, st.HistoryID})
	if err != nil {
		return source, err
	}
	send := r.publishControl(ctx, subject, data, 0)
	s, err := r.control(ctx, false)
	if err != nil {
		return source, errors.Join(send, err)
	}
	current, err := r.fetchPlacement(ctx, s, name)
	if err != nil {
		return source, err
	}
	if current.Revision != revision || s.CachedInfo().Config.Replicas != 3 {
		return source, ErrPlacementConflict
	}
	msg, err := s.GetLastMsgForSubject(ctx, subject)
	if err != nil || msg.Subject != subject || msg.Sequence <= revision || !bytes.Equal(msg.Data, data) {
		return source, errors.Join(ErrPlacementConflict, err, send)
	}
	return w, nil
}
