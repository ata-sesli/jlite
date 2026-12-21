package cluster

import (
	"context"
	"errors"
	"reflect"
	"slices"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/engine"
)

func (r *Runtime) pinPrepared(ctx context.Context, n *Node, fence *jlite.Placement, h txHold) error {
	stream, err := r.controller.txValue("stream")
	if err != nil {
		return err
	}
	// An export of a new history cannot prove individual publication of
	// the resolution that preceded it. Never downgrade that policy.
	if stream == "" || fence.Policy.Write == "published" || len(fence.Candidates) != 1 || fence.Candidates[0].Node != fence.Successor {
		return engine.ErrTxHeld
	}
	fence.Prepared = &jlite.PreparedTransfer{Key: h.Key, Stream: stream, Revision: h.Revision, Store: h.Store}
	d, i, err := r.transferDecision(ctx, *fence, h.Database)
	if err != nil {
		return err
	}
	if d.Parts[i].Resolved || d.Complete {
		return engine.ErrTxHeld
	}
	var status zova.PreparedOutcome
	err = n.writer.Locked(func(db *zova.DB) (err error) {
		status, err = db.PreparedOutcome(d.ID)
		return err
	})
	if err != nil {
		return engine.TxNativeError(err)
	}
	if status != zova.PreparedOutcomePrepared {
		return engine.ErrTxInvariant
	}
	return nil
}

func (r *Runtime) transferDecision(ctx context.Context, p jlite.Placement, database string) (txRecord, int, error) {
	ref := p.Prepared
	site := txSite{r: r, created: ref.Stream}
	d, err := site.read(ctx, ref.Key)
	if err != nil {
		return d, 0, err
	}
	if d.Decision == "" {
		return d, 0, errTxPending
	}
	cut, err := engine.DecodeToken(p.FenceToken)
	if err != nil {
		return d, 0, err
	}
	original := p
	original.FenceToken, original.Successor, original.Prepared = "", "", nil
	original.Revision = ref.Revision
	original.OwnershipEpoch--
	for i, part := range d.Parts {
		if part.Placement.Namespace != p.Namespace {
			continue
		}
		vote, e := engine.DecodeToken(part.PrepareToken)
		if e != nil || part.Database != database || vote.HistoryID != cut.HistoryID || vote.K > cut.K || !reflect.DeepEqual(part.Placement, original) || len(original.Candidates) != 1 || original.Candidates[0].Node != p.Successor {
			return d, 0, engine.ErrTxInvariant
		}
		return d, i, nil
	}
	return d, 0, engine.ErrTxInvariant
}

// Zova cannot enable a new history while a prepared member is held.
// Resolve on the promoted set before changing jlite_state. Main's request
// sequence advances only if a prepared batch of main committed; a store's
// batch advances the store's own ledger.
func (r *Runtime) resolvePromoted(ctx context.Context, db *zova.DB, p jlite.Placement, w *promotionWork) error {
	d, _, err := r.transferDecision(ctx, p, w.database)
	if err != nil {
		return err
	}
	decision, want := zova.PreparedAbort, zova.PreparedOutcomeAborted
	if d.Decision == txCommit {
		decision, want = zova.PreparedCommit, zova.PreparedOutcomeCommitted
		if p.Prepared.Store == nil {
			w.sequence++
		}
	}
	state, err := engine.ReadState(db)
	if err != nil {
		return err
	}
	if state.DatabaseID != w.database || state.Namespace != p.Namespace || state.Owner != state.NodeID || state.Owner != p.Owner && state.Owner != p.Successor {
		return jlite.ErrIdentityMismatch
	}
	outcome, err := db.PreparedOutcome(d.ID)
	if err != nil {
		return engine.TxNativeError(err)
	}
	if outcome == want {
		return nil
	}
	if outcome != zova.PreparedOutcomePrepared || state.Owner != p.Owner {
		return engine.ErrTxInvariant
	}
	list, err := db.PreparedTransactions()
	if err != nil {
		return engine.TxNativeError(err)
	}
	if len(list) != 1 || list[0].XID != d.ID || !list[0].Installed {
		return engine.ErrTxInvariant
	}
	resolved, err := db.ResolvePrepared(d.ID, decision)
	if err != nil {
		return engine.TxNativeError(err)
	}
	if resolved.Outcome != want {
		return engine.ErrTxInvariant
	}
	return nil
}

// carriedDecision finds the vote a successor carries in its own placement.
// The grant binds it to the predecessor's database, owner and cut.
func (r *Runtime) carriedDecision(ctx context.Context, p jlite.Placement) (txRecord, int, error) {
	ref, g := p.Prepared, p.Grant
	site := txSite{r: r, created: ref.Stream}
	d, err := site.read(ctx, ref.Key)
	if err != nil {
		return d, 0, err
	}
	cut, err := engine.DecodeToken(g.Cut)
	if err != nil || d.Decision == "" {
		return d, 0, errors.Join(engine.ErrTxInvariant, err)
	}
	for i, part := range d.Parts {
		if part.Placement.Namespace != p.Namespace {
			continue
		}
		vote, e := engine.DecodeToken(part.PrepareToken)
		if e != nil || part.Database != g.Database || vote.HistoryID != cut.HistoryID || vote.K > cut.K || part.Placement.Revision != ref.Revision || part.Placement.Owner != g.Source {
			return d, 0, engine.ErrTxInvariant
		}
		return d, i, nil
	}
	return d, 0, engine.ErrTxInvariant
}

// The original vote stays bound to its original history. Record a separate
// current-lineage resolution only after the replacement topology catches up.
// Keep both native outcomes and the decision log for later reclamation. Once
// the transaction completes, drop the reference from the placement.
func (r *Runtime) confirmPromoted(ctx context.Context, p jlite.Placement) error {
	n, err := r.node(p.Namespace)
	if err != nil {
		return err
	}
	if n.writer == nil || p.Grant == nil {
		return jlite.ErrNotOwner
	}
	if p.Revision != n.link.revision {
		return jlite.ErrPlacementConflict
	}
	w := n.writer
	d, i, err := r.carriedDecision(ctx, p)
	if err != nil {
		return err
	}
	part := &d.Parts[i]
	want := zova.PreparedOutcomeAborted
	if d.Decision == txCommit {
		want = zova.PreparedOutcomeCommitted
	}
	var outcome zova.PreparedOutcome
	err = w.Locked(func(db *zova.DB) (err error) {
		outcome, err = db.PreparedOutcome(d.ID)
		return err
	})
	if err != nil {
		return engine.TxNativeError(err)
	}
	if outcome != want {
		return engine.ErrTxInvariant
	}
	if part.Resolved {
		if part.ResolutionGrant == nil || *part.ResolutionGrant != *p.Grant {
			return engine.ErrTxInvariant
		}
		if !d.Complete {
			return nil
		}
		s, err := r.control(ctx, false)
		if err != nil {
			return err
		}
		next := p
		next.Prepared = nil
		if next, err = r.storePlacement(ctx, s, next); err != nil {
			return err
		}
		return r.applyPlacement(next)
	}
	token, err := n.ownerCut()
	if err != nil {
		return err
	}
	pos, err := engine.DecodeToken(token)
	if err != nil {
		return err
	}
	status, err := n.Status()
	if err != nil {
		return err
	}
	if status.DatabaseID != p.Grant.Database || pos.HistoryID != p.Grant.History {
		return engine.ErrTxInvariant
	}
	if err = confirmCandidates(status, p, pos); errors.Is(err, errTxPending) {
		return nil
	} else if err != nil {
		return err
	}
	for _, node := range p.Replicas {
		if !slices.ContainsFunc(status.Standbys, func(a jlite.StandbyProgress) bool { return a.NodeID == node && a.Received >= pos.K }) {
			return nil
		}
	}
	grant := *p.Grant
	part.Resolved, part.ResolutionToken, part.ResolutionGrant = true, token, &grant
	site := txSite{r: r, created: p.Prepared.Stream}
	_, err = site.append(ctx, d)
	if errors.Is(err, errTxConflict) {
		return nil
	}
	return err
}
