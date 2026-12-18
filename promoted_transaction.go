package jlite

import (
	"context"
	"errors"
	"reflect"
	"slices"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

// The handoff carries a lookup key and the exact pre-fence assignment
// revision. It deliberately contains no commit/abort instruction.
type preparedTransfer struct {
	Key, Stream string
	Revision    uint64
}

func (r *Runtime) pinPrepared(ctx context.Context, n *Node, fence *Placement, h txHold) error {
	stream, err := r.controller.txValue("stream")
	if err != nil {
		return err
	}
	// An export of a new history cannot prove individual publication of
	// the resolution that preceded it. Never downgrade that policy.
	if stream == "" || fence.Policy.Write == "published" || len(fence.Candidates) != 1 || fence.Candidates[0].Node != fence.Successor {
		return errTxHeld
	}
	fence.Prepared = &preparedTransfer{Key: h.Key, Stream: stream, Revision: h.Revision}
	d, i, err := r.transferDecision(ctx, *fence, h.Database)
	if err != nil {
		return err
	}
	if d.Parts[i].Resolved || d.Complete {
		return errTxHeld
	}
	n.writer.mu.Lock()
	defer n.writer.mu.Unlock()
	status, err := n.writer.db.PreparedOutcome(d.ID)
	if err != nil {
		return txNativeError(err)
	}
	if status != zova.PreparedOutcomePrepared {
		return errTxInvariant
	}
	return nil
}

func (r *Runtime) transferDecision(ctx context.Context, p Placement, database string) (txRecord, int, error) {
	ref := p.Prepared
	site := txSite{r: r, created: ref.Stream}
	d, err := site.read(ctx, ref.Key)
	if err != nil {
		return d, 0, err
	}
	if d.Decision == "" {
		return d, 0, errTxPending
	}
	cut, err := decodeToken(p.FenceToken)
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
		vote, e := decodeToken(part.PrepareToken)
		if e != nil || part.Database != database || vote.HistoryID != cut.HistoryID || vote.K > cut.K || !reflect.DeepEqual(part.Placement, original) || len(original.Candidates) != 1 || original.Candidates[0].Node != p.Successor {
			return d, 0, errTxInvariant
		}
		return d, i, nil
	}
	return d, 0, errTxInvariant
}

// Zova cannot enable a new history while a prepared member is held.
// Resolve on the promoted set before changing jlite_state. The ordinary
// request sequence advances only if the prepared batch committed.
func (r *Runtime) resolvePromoted(ctx context.Context, db *zova.DB, p Placement, w *promotionWork) error {
	d, _, err := r.transferDecision(ctx, p, w.database)
	if err != nil {
		return err
	}
	decision, want := zova.PreparedAbort, zova.PreparedOutcomeAborted
	if d.Decision == txCommit {
		decision, want = zova.PreparedCommit, zova.PreparedOutcomeCommitted
		w.sequence++
	}
	state, err := readWriterState(db)
	if err != nil {
		return err
	}
	if state.DatabaseID != w.database || state.Namespace != p.Namespace || state.Owner != state.NodeID || state.Owner != p.Owner && state.Owner != p.Successor {
		return ErrIdentityMismatch
	}
	outcome, err := db.PreparedOutcome(d.ID)
	if err != nil {
		return txNativeError(err)
	}
	if outcome == want {
		return nil
	}
	if outcome != zova.PreparedOutcomePrepared || state.Owner != p.Owner {
		return errTxInvariant
	}
	list, err := db.PreparedTransactions()
	if err != nil {
		return txNativeError(err)
	}
	if len(list) != 1 || list[0].XID != d.ID || !list[0].Installed {
		return errTxInvariant
	}
	resolved, err := db.ResolvePrepared(d.ID, decision)
	if err != nil {
		return txNativeError(err)
	}
	if resolved.Outcome != want {
		return errTxInvariant
	}
	return nil
}

// The original vote stays bound to its original history. Record a separate
// current-lineage resolution only after the replacement topology catches up.
// Keep both native outcomes and the decision log for later reclamation.
func (r *Runtime) confirmPromoted(ctx context.Context, p Placement) error {
	n, err := r.node(p.Namespace)
	if err != nil {
		return err
	}
	if n.writer == nil {
		return ErrNotOwner
	}
	w := n.writer
	w.mu.Lock()
	held := w.txHeld
	w.mu.Unlock()
	if !held {
		return nil
	}
	active, err := r.Placement(ctx, p.Namespace)
	if err != nil {
		return err
	}
	if active.grant == nil || active.grant.Revision != p.Revision || active.Revision != n.link.revision {
		return ErrPlacementConflict
	}
	d, i, err := r.transferDecision(ctx, p, active.grant.Database)
	if err != nil {
		return err
	}
	part := &d.Parts[i]
	want := zova.PreparedOutcomeAborted
	if d.Decision == txCommit {
		want = zova.PreparedOutcomeCommitted
	}
	w.mu.Lock()
	outcome, err := w.db.PreparedOutcome(d.ID)
	w.mu.Unlock()
	if err != nil {
		return txNativeError(err)
	}
	if outcome != want {
		return errTxInvariant
	}
	if part.Resolved {
		if part.ResolutionGrant == nil || *part.ResolutionGrant != *active.grant {
			return errTxInvariant
		}
		if d.Complete {
			w.mu.Lock()
			w.txHeld = false
			w.mu.Unlock()
		}
		return nil
	}
	token, err := n.ownerCut()
	if err != nil {
		return err
	}
	pos, err := decodeToken(token)
	if err != nil {
		return err
	}
	status, err := n.Status()
	if err != nil {
		return err
	}
	if status.DatabaseID != active.grant.Database || pos.HistoryID != active.grant.History {
		return errTxInvariant
	}
	if err = status.confirmCandidates(active, pos); errors.Is(err, errTxPending) {
		return nil
	} else if err != nil {
		return err
	}
	for _, node := range active.Replicas {
		if !slices.ContainsFunc(status.Standbys, func(a StandbyProgress) bool { return a.NodeID == node && a.Received >= pos.K }) {
			return nil
		}
	}
	part.Resolved, part.ResolutionToken, part.ResolutionGrant = true, token, active.grant
	site := txSite{r: r, created: p.Prepared.Stream}
	_, err = site.append(ctx, d)
	if errors.Is(err, errTxConflict) {
		return nil
	}
	return err
}
