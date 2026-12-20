package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/engine"
)

// The caller keeps the XID before sending the first conditional write.
// Participants discover work from JetStream, never from an RPC decision.
func (t *txSite) begin(ctx context.Context, id zova.PreparedXID, batches map[string][]jlite.Mutation) (txRecord, error) {
	r := t.r
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
	if r.closed {
		return txRecord{}, jlite.ErrNodeClosed
	}
	if r.drained != nil {
		return txRecord{}, jlite.ErrDraining
	}
	d := txRecord{ID: id, Coordinator: r.cfg.NodeID, Session: t.session}
	if len(batches) < 2 || len(batches) > 16 {
		return d, jlite.ErrInvalidRequest
	}
	names := make([]string, 0, len(batches))
	for name := range batches {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		p, err := r.Placement(ctx, name)
		if err != nil {
			return d, err
		}
		if fenced(p) {
			return d, jlite.ErrOwnerFenced
		}
		d.Parts = append(d.Parts, txPart{Placement: p, Mutations: batches[name]})
	}
	// Reserve space for both proofs and lineage on every participant.
	if err := t.validate(d); err != nil {
		return d, err
	}
	data, err := json.Marshal(d)
	if err != nil || len(data) > txMaxBytes-1024*len(d.Parts) {
		return d, jlite.ErrInvalidRequest
	}
	return t.append(ctx, d)
}

func (t *txSite) decide(ctx context.Context, d txRecord, decision string) (txRecord, error) {
	if d.Session != t.session || d.Coordinator != t.r.cfg.NodeID {
		return d, errTxConflict
	}
	if d.Decision != "" {
		if d.Decision == decision {
			return d, nil
		}
		return d, engine.ErrTxInvariant
	}
	if decision != txCommit && decision != txAbort {
		return d, engine.ErrTxInvariant
	}
	if decision == txCommit {
		for _, p := range d.Parts {
			if p.PrepareToken == "" || p.Rejected {
				return d, errTxPending
			}
			current, err := t.r.Placement(ctx, p.Placement.Namespace)
			if err != nil {
				return d, err
			}
			if !reflect.DeepEqual(current, p.Placement) {
				return d, jlite.ErrPlacementConflict
			}
		}
	}
	d.Decision = decision
	return t.append(ctx, d)
}

// Takeover is explicit. Even an old coordinator that retained its process
// session has lost the CAS once this revision is accepted.
func (t *txSite) takeover(ctx context.Context, key string, expected uint64) (txRecord, error) {
	d, err := t.read(ctx, key)
	if err != nil {
		return d, err
	}
	if d.revision != expected || d.Complete {
		return d, errTxConflict
	}
	d.Session, d.Coordinator = t.session, t.r.cfg.NodeID
	return t.append(ctx, d)
}

// Perform one durable transition. The same lock protects placement, drain,
// local prepare, resolution and cleanup, including requests delayed in transit.
func (t *txSite) step(ctx context.Context, key string) error {
	r := t.r
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
	if r.closed {
		return jlite.ErrNodeClosed
	}
	return t.stepLocked(ctx, key)
}

func (t *txSite) stepLocked(ctx context.Context, key string) error {
	r := t.r
	d, err := t.read(ctx, key)
	if err != nil {
		return err
	}
	mine := d.Coordinator == r.cfg.NodeID && d.Session == t.session
	if t.adopt && !mine && !d.Complete && d.Coordinator == r.cfg.NodeID {
		return t.adoptLocked(ctx, d)
	}
	all := true
	rejected := false
	for i := range d.Parts {
		p := &d.Parts[i]
		rejected = rejected || p.Rejected
		if d.Decision == "" && p.PrepareToken == "" || d.Decision != "" && !p.Resolved {
			all = false
		}
	}
	if mine && !d.Complete {
		if d.Decision == "" && !rejected {
			// A superseded participant can never vote commit, and a revoked
			// holder cannot reject. Abort instead of waiting forever.
			if rejected, err = t.superseded(ctx, d); err != nil {
				return err
			}
		}
		if d.Decision == "" && (all || rejected) {
			choice := txCommit
			if rejected {
				choice = txAbort
			}
			_, err = t.decide(ctx, d, choice)
			return err
		}
		if d.Decision != "" && all {
			d.Complete = true
			for i := range d.Parts {
				d.Parts[i].Mutations = nil
			}
			_, err = t.append(ctx, d)
			return err
		}
	}
	for i := range d.Parts {
		p := &d.Parts[i]
		if p.Placement.Owner != r.cfg.NodeID {
			continue
		}
		if p.Placement.OwnerIdentity != r.controller.identity {
			return engine.ErrTxInvariant
		}
		if !d.Complete && !p.Resolved && d.Decision == "" && (p.Rejected || p.PrepareToken != "") {
			continue
		}
		// A recorded resolution already covers C5 for this participant:
		// the owner resolved it and every pinned candidate received it.
		done := d.Complete || p.Resolved
		name := p.Placement.Namespace
		h, err := r.controller.hold(name)
		if err != nil {
			return err
		}
		if done && h.Key != key {
			continue
		}
		current, err := r.Placement(ctx, name)
		if err != nil {
			return err
		}
		if current.FenceToken != "" && current.Prepared != nil && current.Prepared.Key == key {
			// The retired copy remains quarantined, including after C5.
			continue
		}
		if current.Revoked != 0 && h.Key == key {
			// A revoked holder keeps its hold and native prepare offline.
			continue
		}
		if !reflect.DeepEqual(current, p.Placement) {
			// Only a participant that never started may reject a stale assignment.
			if h.Key == key || p.PrepareToken != "" || d.Decision == txCommit {
				return jlite.ErrPlacementConflict
			}
			if d.Decision == txAbort {
				p.Resolved = true
			} else {
				p.Rejected = true
			}
			_, err = t.append(ctx, d)
			return err
		}
		n, err := r.node(name)
		if err != nil {
			return err
		}
		if n.writer == nil || n.epoch != current.OwnershipEpoch || n.link.revision != current.Revision {
			return jlite.ErrPlacementConflict
		}
		status, err := n.Status()
		if err != nil {
			return err
		}
		start := time.Now()
		if err = t.local(d, p, n, status); err != nil {
			return err
		}
		if done {
			continue
		}
		err = replicatedProof(*p, status)
		if errors.Is(err, errTxPending) {
			if status, err = awaitConfirmed(ctx, n, *p, r.options.Broker.RequestTimeout); err == nil {
				err = replicatedProof(*p, status)
			}
		}
		if err != nil {
			return err
		}
		if _, err = t.append(ctx, d); err == nil {
			r.metrics.prepare.since(start)
		}
		return err
	}
	return nil
}

// Placement revisions only grow, so a pinned placement behind the current
// revision can never become current again. A lagging read never aborts.
func (t *txSite) superseded(ctx context.Context, d txRecord) (bool, error) {
	for _, p := range d.Parts {
		current, err := t.r.Placement(ctx, p.Placement.Namespace)
		if err != nil {
			return false, err
		}
		if current.Revision > p.Placement.Revision {
			return true, nil
		}
	}
	return false, nil
}

// run steps transactions as the decision stream stores their records. Core
// delivery may drop a notification, so it also checks once a second. Work
// awaiting local evidence, which has no notification, retries sooner.
func (t *txSite) run(ctx context.Context) error {
	for {
		changed := t.r.txChanged.Wait()
		listening := t.r.listenTx(ctx) == nil
		more, err := t.recover(ctx)
		if errors.Is(err, engine.ErrTxInvariant) || errors.Is(err, jlite.ErrNodeClosed) || errors.Is(err, jlite.ErrStreamIdentity) || errors.Is(err, jlite.ErrStreamPolicy) {
			return err
		}
		delay := time.Second
		if more || err != nil || !listening {
			delay = 100 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.r.stop:
			return jlite.ErrNodeClosed
		case <-changed:
		case <-time.After(delay):
		}
	}
}
