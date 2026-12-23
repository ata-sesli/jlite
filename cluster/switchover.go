package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"sync/atomic"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/transfer"
)

// A nomination is evidence at an earlier cut, never an authorization. Only
// the drained owner may bind a target to its terminal placement CAS.
func successorOf(p jlite.Placement, target, token string) (jlite.PromotionCandidate, error) {
	cut, err := engine.DecodeToken(token)
	if err != nil {
		return jlite.PromotionCandidate{}, err
	}
	for _, m := range p.Candidates {
		if m.Node != target {
			continue
		}
		enrolled, err := engine.DecodeToken(m.AppliedToken)
		if err != nil || enrolled.HistoryID != cut.HistoryID || enrolled.K > cut.K {
			return jlite.PromotionCandidate{}, jlite.ErrObsoleteHistory
		}
		return m, nil
	}
	return jlite.PromotionCandidate{}, jlite.ErrNotStandby
}

func (r *Runtime) checkSuccessor(ctx context.Context, n *Node, p jlite.Placement, token, target string) error {
	m, err := successorOf(p, target, token)
	if err != nil {
		return err
	}
	s, err := r.control(ctx, false)
	if err != nil {
		return err
	}
	if s.CachedInfo().Config.Replicas != 3 {
		return jlite.ErrStreamPolicy
	}
	identity, err := registeredStandby(ctx, s, target)
	if err != nil {
		return err
	}
	if identity != m.Identity {
		return jlite.ErrIdentityMismatch
	}
	if err = successorAssignment(p, target).ValidatePolicy(); err != nil {
		return err
	}
	status, err := n.Status()
	if err != nil {
		return err
	}
	cut, err := engine.DecodeToken(token)
	if err != nil {
		return err
	}
	if !status.Draining || !status.Ready || status.Published != cut.K {
		return jlite.ErrStandbyBehind
	}
	// Preserve the ordinary policy and all pinned receipt requirements even
	// when the chosen target already applied the final cut.
	if err = confirmCandidates(status, p, cut); errors.Is(err, errTxPending) {
		return jlite.ErrStandbyBehind
	} else if err != nil {
		return err
	}
	for _, a := range status.Standbys {
		if a.NodeID == target && a.Identity == identity && a.Received == cut.K && a.Applied == cut.K {
			return nil
		}
	}
	return jlite.ErrStandbyBehind
}

// promotionFault interrupts promotion at a named step (tests only).
var promotionFault atomic.Pointer[func(stage string) error]

func promotionStep(stage string) error {
	if f := promotionFault.Load(); f != nil {
		return (*f)(stage)
	}
	return nil
}

// Only a terminal record naming this node as successor starts promotion.
type promotionWork struct {
	path, database string
	sequence       uint64
}

func (r *Runtime) promotionSource(ctx context.Context, name string, revision uint64) (jlite.Placement, promotionWork, error) {
	var work promotionWork
	if r.closed {
		return jlite.Placement{}, work, jlite.ErrNodeClosed
	}
	if r.cluster == nil {
		return jlite.Placement{}, work, jlite.ErrStaticPlacement
	}
	s, err := r.control(ctx, false)
	if err != nil {
		return jlite.Placement{}, work, err
	}
	if s.CachedInfo().Config.Replicas != 3 {
		return jlite.Placement{}, work, jlite.ErrStreamPolicy
	}
	p, err := r.fetchPlacement(ctx, s, name)
	if err != nil {
		return p, work, err
	}
	if p.Revision != revision || p.FenceToken == "" || p.Successor != r.cfg.NodeID {
		return p, work, jlite.ErrPlacementConflict
	}
	m, err := successorOf(p, p.Successor, p.FenceToken)
	if err != nil {
		return p, work, err
	}
	identity, err := registeredStandby(ctx, s, p.Successor)
	if err != nil {
		return p, work, err
	}
	if identity != m.Identity || identity != r.controller.identity {
		return p, work, jlite.ErrIdentityMismatch
	}
	if err = r.controller.requireFree(name); err != nil {
		return p, work, err
	}
	if err = r.reconcileFence(ctx, s, p); err != nil {
		return p, work, err
	}
	l := replicationLink{ctl: r.controller, base: transfer.ID{Namespace: name, Owner: p.Owner}}
	found, err := l.load()
	if err != nil {
		return p, work, err
	}
	cut, err := engine.DecodeToken(p.FenceToken)
	if err != nil {
		return p, work, err
	}
	if !found || l.set == "" || l.binding.History != cut.HistoryID || l.number != cut.K {
		return p, work, jlite.ErrStandbyBehind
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
func (c *controller) promotionChecked(p jlite.Placement, w *promotionWork) (ok bool, err error) {
	s, err := engine.PrepareSQL(c.db, "SELECT revision,generation,database_id,sequence FROM promotion_work WHERE namespace=?", p.Namespace)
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
		return false, errors.Join(err, jlite.ErrIdentityMismatch)
	}
	db, valid, err := s.ColumnText(2)
	if err != nil || !valid || db != w.database {
		return false, errors.Join(err, jlite.ErrIdentityMismatch)
	}
	sequence, err := s.ColumnInt64(3)
	if err != nil || sequence < 0 {
		return false, errors.Join(err, jlite.ErrIdentityMismatch)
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
	cut, err := engine.DecodeToken(p.FenceToken)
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
		return jlite.ErrStandbyBehind
	}
	if p.Revoked == 0 {
		// A drained owner's cut holds exactly the prepared transactions it
		// transferred. A revoked owner listed none; finishLocked finds them.
		count, err := standby.OpenPreparedRecords()
		if err != nil {
			return err
		}
		if len(p.Prepared) == 0 && count != 0 {
			return engine.ErrTxHeld
		}
		if int(count) != len(p.Prepared) {
			return engine.ErrTxInvariant
		}
	}
	for _, ref := range p.Prepared {
		if _, _, err = r.transferDecision(ctx, p, ref, w.database); err != nil {
			return err
		}
	}
	reader, err := zova.OpenWithOptions(w.path, zova.OpenOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	state, readErr := engine.ReadState(reader)
	if err = errors.Join(readErr, reader.Close()); err != nil {
		return err
	}
	if state.Namespace != name || state.DatabaseID != w.database || state.Owner != p.Owner || state.NodeID != p.Owner || checked && w.sequence != state.Sequence {
		return jlite.ErrIdentityMismatch
	}
	if !checked {
		if err = engine.ExecuteSQL(r.controller.db, "INSERT INTO promotion_work VALUES(?,?,?,?,?)", name, int64(revision), filepath.Base(filepath.Dir(w.path)), w.database, int64(state.Sequence)); err != nil {
			return err
		}
	}
	if err = errors.Join(ctx.Err(), promotionStep("checked")); err != nil {
		return err
	}
	applied, err := standby.Promote()
	standby = nil // Promote consumes the handle on both success and failure.
	if err != nil {
		return err
	}
	if applied != cut {
		return jlite.ErrIdentityMismatch
	}
	return promotionStep("promoted")
}

// finishLocked re-reads the terminal grant after any interruption; the
// caller holds reconcile. The successor starts a distinct history; the
// previous history's tokens cannot acknowledge it.
func (r *Runtime) finishLocked(ctx context.Context, name string, revision uint64) (source promotionWork, err error) {
	p, w, err := r.promotionSource(ctx, name, revision)
	if err != nil {
		return source, err
	}
	checked, err := r.controller.promotionChecked(p, &w)
	if err != nil || !checked {
		return source, errors.Join(err, jlite.ErrIdentityMismatch)
	}
	_, lock, err := engine.LockDatabase(w.path)
	if err != nil {
		return source, err
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	db, err := zova.Open(w.path)
	if err != nil {
		return source, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	if p.Revoked != 0 {
		err = r.resolveRevoked(ctx, db, p, &w)
	} else if len(p.Prepared) != 0 {
		err = r.resolvePromoted(ctx, db, p, &w)
	}
	if err != nil {
		return source, err
	}
	state, err := engine.ReadState(db)
	if err != nil {
		return source, err
	}
	if state.Namespace != name || state.DatabaseID != w.database || state.Sequence != w.sequence || state.Owner != state.NodeID || (state.Owner != p.Owner && state.Owner != p.Successor) {
		return source, jlite.ErrIdentityMismatch
	}
	outstanding, err := db.PreparedTransactions()
	if err != nil {
		return source, err
	}
	if len(outstanding) != 0 {
		return source, engine.ErrTxHeld
	}
	if state.Owner == p.Owner {
		if err = engine.ExecuteSQL(db, "UPDATE jlite_state SET node=?,owner=? WHERE singleton=1", p.Successor, p.Successor); err != nil {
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
	previous, err := engine.DecodeToken(p.FenceToken)
	if err != nil {
		return source, err
	}
	if !st.Enabled || st.Invalidated || st.HistoryID == "" || st.HistoryID == previous.HistoryID {
		return source, jlite.ErrObsoleteHistory
	}
	// Only one placement can replace the terminal record. Its grant binds the
	// new history; a lost reply is recovered by reading the record back.
	g := jlite.SuccessorGrant{Revision: revision, Epoch: p.OwnershipEpoch, Node: p.Successor, Identity: r.controller.identity,
		Database: w.database, History: st.HistoryID, Source: p.Owner, Cut: p.FenceToken}
	next := jlite.Placement{Assignment: successorAssignment(p, p.Successor), Grant: &g, Prepared: p.Prepared,
		OwnerIdentity: g.Identity, OwnershipEpoch: g.Epoch, Revision: revision}
	if err = promotionStep("enabled"); err != nil {
		return source, err
	}
	if p.Revoked != 0 || p.Grant != nil {
		// A lost owner, or one that itself took over from a lost owner, may
		// leave transactions whose records still await this namespace. The
		// worker reads the decision stream again to find them.
		if err = engine.ExecuteSQL(r.controller.db, "DELETE FROM transaction_work WHERE name='cursor'"); err != nil {
			return source, err
		}
	}
	s, err := r.control(ctx, false)
	if err != nil {
		return source, err
	}
	if s.CachedInfo().Config.Replicas != 3 {
		return source, jlite.ErrStreamPolicy
	}
	if _, err = r.storePlacement(ctx, s, next); err != nil {
		return source, err
	}
	return w, nil
}

// Promote makes this standby the owner of a namespace whose owner was
// revoked. The standby must be a nominated candidate holding exactly the
// revoked owner's confirmed cut. Anything the revoked owner commits after
// that cut stays on its abandoned history: it was never confirmed, so it was
// never acknowledged or published, and the successor starts a new history.
// Transactions prepared inside the cut are resolved by their recorded
// decision, or aborted without one, before the namespace serves requests.
// Automatic failover calls this too.
func (r *Runtime) Promote(ctx context.Context, name string, expected uint64) (jlite.Placement, error) {
	if r.cluster == nil {
		return jlite.Placement{}, jlite.ErrStaticPlacement
	}
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
	if r.closed {
		return jlite.Placement{}, jlite.ErrNodeClosed
	}
	s, err := r.control(ctx, false)
	if err != nil {
		return jlite.Placement{}, err
	}
	if s.CachedInfo().Config.Replicas != 3 {
		return jlite.Placement{}, jlite.ErrStreamPolicy
	}
	p, err := r.fetchPlacement(ctx, s, name)
	if err != nil {
		return jlite.Placement{}, err
	}
	if p.Revision != expected {
		return p, jlite.ErrPlacementConflict
	}
	self := r.cfg.NodeID
	if p.Revoked == 0 || p.FenceToken == "" || p.Successor != "" && p.Successor != self {
		return p, jlite.ErrNotPromotable
	}
	if p.Successor == "" {
		m, err := successorOf(p, self, p.FenceToken)
		if err != nil {
			return p, err
		}
		identity, err := registeredStandby(ctx, s, self)
		if err != nil {
			return p, err
		}
		if identity != m.Identity || identity != r.controller.identity {
			return p, jlite.ErrIdentityMismatch
		}
		if err = successorAssignment(p, self).ValidatePolicy(); err != nil {
			return p, err
		}
		if err = r.controller.requireFree(name); err != nil {
			return p, err
		}
		// Applying the revoked record closes the local standby.
		if err = r.reconcileFence(ctx, s, p); err != nil {
			return p, err
		}
		if err = r.checkCut(name, p); err != nil {
			return p, err
		}
		desired := p
		desired.Successor, desired.Revision = self, 0
		data, err := json.Marshal(desired)
		if err != nil {
			return p, err
		}
		send := r.publishControl(ctx, placementSubject(name), data, expected)
		actual, err := r.fetchPlacement(ctx, s, name)
		if err != nil {
			return jlite.Placement{}, errors.Join(send, err)
		}
		desired.Revision = actual.Revision
		if actual.Revision <= expected || !reflect.DeepEqual(desired, actual) {
			return actual, errors.Join(jlite.ErrPlacementConflict, send)
		}
		p = actual
	}
	if err = r.syncNamespace(name); err != nil {
		return jlite.Placement{}, err
	}
	return r.fetchPlacement(ctx, s, name)
}

// checkCut reads the closed standby copy before this node names itself. The
// copy never holds more than the cut, which bounds everything the revoked
// owner confirmed or published.
func (r *Runtime) checkCut(name string, p jlite.Placement) error {
	cut, err := engine.DecodeToken(p.FenceToken)
	if err != nil {
		return err
	}
	l := replicationLink{ctl: r.controller, base: transfer.ID{Namespace: name, Owner: p.Owner}}
	found, err := l.load()
	if err != nil {
		return err
	}
	if !found || l.set == "" || l.binding.History != cut.HistoryID {
		return jlite.ErrStandbyBehind
	}
	path, err := namespacePath(r.dir, name, false)
	if err != nil {
		return err
	}
	standby, err := zova.OpenStandby(filepath.Join(filepath.Dir(path), l.set, filepath.Base(path)))
	if err != nil {
		return err
	}
	pos, err := standby.Positions()
	if err = errors.Join(err, standby.Close()); err != nil {
		return err
	}
	if pos.Received != cut || pos.Applied != cut {
		return jlite.ErrStandbyBehind
	}
	return nil
}
