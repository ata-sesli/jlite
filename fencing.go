package jlite

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"reflect"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
)

var (
	ErrOwnerFenced   = errors.New("owner fenced, namespace offline")
	ErrDrainRequired = errors.New("complete a node drain before fencing")
)

// The only transition supported today is a fixed grant to its terminal
// revocation. No later epoch can authorize another owner or revive this one.
func (p Placement) validEpoch(initial uint64) bool {
	if p.Prepared != nil && (p.Successor == "" || p.Prepared.Revision == 0 || p.Prepared.Stream == "" || len(p.Prepared.Key) != 32) {
		return false
	}
	if initial == 0 || initial >= maxSequence {
		return false
	}
	if p.Revoked != 0 {
		if p.Successor != "" || p.Prepared != nil || p.OwnershipEpoch != initial+1 {
			return false
		}
		if p.FenceToken == "" {
			return true
		}
		_, err := decodeToken(p.FenceToken)
		return err == nil
	}
	if p.FenceToken == "" {
		return p.Successor == "" && p.OwnershipEpoch == initial
	}
	if p.Successor != "" {
		if _, err := p.successor(p.Successor, p.FenceToken); err != nil {
			return false
		}
	}
	_, err := decodeToken(p.FenceToken)
	return err == nil && p.OwnershipEpoch == initial+1
}

func (n *Node) ownerCut() (string, error) {
	w := n.writer
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.available(); err != nil {
		return "", err
	}
	t, err := w.db.CommitToken()
	if err != nil {
		return "", tokenError(err)
	}
	return base64.RawURLEncoding.EncodeToString(t[:]), nil
}

// FenceOwner permanently retires a cooperative managed owner. It cannot
// fence an unreachable process. No authority transfer or unfence exists.
func (r *Runtime) FenceOwner(ctx context.Context, name string, expected uint64) (Placement, error) {
	return r.fenceOwner(ctx, name, expected, "")
}

func (r *Runtime) fenceOwner(ctx context.Context, name string, expected uint64, target string) (Placement, error) {
	if r.cluster == nil {
		return Placement{}, ErrStaticPlacement
	}
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
	if r.closed {
		return Placement{}, ErrNodeClosed
	}
	if !r.drainComplete {
		return Placement{}, ErrDrainRequired
	}
	ctx, cancel := context.WithTimeout(ctx, r.options.Broker.RequestTimeout)
	defer cancel()
	p, err := r.Placement(ctx, name)
	if err != nil {
		return Placement{}, err
	}
	if p.Owner != r.cfg.NodeID {
		return p, ErrNotOwner
	}
	if p.grant != nil {
		return p, ErrOwnerFenced
	}
	if p.fenced() {
		return p, ErrOwnerFenced
	}
	if expected != p.Revision {
		return p, ErrPlacementConflict
	}
	n, err := r.node(name)
	if err != nil {
		return p, err
	}
	if n.link.revision != expected || p.OwnershipEpoch != n.epoch {
		return p, ErrPlacementConflict
	}
	hold, err := r.controller.hold(name)
	if err != nil {
		return p, err
	}
	if hold.Key != "" && (!r.qualifyTransfer || target == "") {
		return p, errTxHeld
	}
	if err = n.checkPrepared(hold); err != nil {
		return p, err
	}
	token, err := n.ownerCut()
	if err != nil {
		return p, err
	}
	pos, err := decodeToken(token)
	if err != nil {
		return p, err
	}
	for {
		n.mu.Lock()
		published, changed := n.status.Published, n.link.changed
		n.mu.Unlock()
		if published >= pos.K {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return p, ctx.Err()
		}
	}
	if target != "" {
		if err = r.checkSuccessor(ctx, n, p, token, target); err != nil {
			return p, err
		}
	}
	intent := p
	intent.FenceToken = token
	intent.Successor = target
	intent.OwnershipEpoch++
	if hold.Key != "" {
		if err = r.pinPrepared(ctx, n, &intent, hold); err != nil {
			return p, err
		}
	}
	if err = r.detach(name); err != nil {
		return p, err
	}
	// Close the writer first, then make the local prohibition durable before
	// publishing any revocation. From here a lost response cannot reopen it.
	if err = r.controller.recordFence(intent); err != nil {
		return p, err
	}
	if err = r.syncNamespace(name); err != nil {
		return Placement{}, err
	}
	confirmed, err := r.Placement(ctx, name)
	if err != nil {
		return Placement{}, err
	}
	if confirmed.FenceToken != token || confirmed.Successor != target || confirmed.OwnershipEpoch != intent.OwnershipEpoch || confirmed.Revision <= expected {
		return Placement{}, ErrPlacementConflict
	}
	return confirmed, nil
}

func (c *controller) recordFence(p Placement) error {
	data, err := json.Marshal(p)
	if err != nil {
		return err
	}
	return executeSQL(c.db, "INSERT INTO owner_fences VALUES(?,?)", p.Namespace, string(data))
}

func (c *controller) fence(name string) (p Placement, err error) {
	s, err := prepareSQL(c.db, "SELECT intent FROM owner_fences WHERE namespace=?", name)
	if err != nil {
		return p, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil || step == zova.StepDone {
		return p, err
	}
	data, ok, err := s.ColumnText(0)
	if err != nil || !ok || json.Unmarshal([]byte(data), &p) != nil || p.Namespace != name || !p.fenced() || p.Revision == 0 {
		return Placement{}, errors.Join(ErrIdentityMismatch, err)
	}
	return p, nil
}

// Recovery may retry only the original CAS against its exact predecessor.
// An observed terminal record also pins standbys against a replayed grant.
func (r *Runtime) reconcileFence(ctx context.Context, s jetstream.Stream, p Placement) error {
	intent, err := r.controller.fence(p.Namespace)
	if err != nil {
		return err
	}
	if intent.fenced() {
		if !p.fenced() {
			previous := intent
			previous.FenceToken = ""
			previous.Successor = ""
			previous.Prepared = nil
			previous.Revoked = 0
			previous.OwnershipEpoch--
			if p.Owner != r.cfg.NodeID || !reflect.DeepEqual(previous, p) {
				return ErrOwnerFenced
			}
			if err = r.detach(p.Namespace); err != nil {
				return err
			}
			// End the chain at the drained cut before publishing the fence.
			// A revocation that won the race keeps its own, earlier cut.
			_, end, e := r.revoke(ctx, authorityGrant{namespace: p.Namespace, owner: p.Owner, identity: p.OwnerIdentity, epoch: p.OwnershipEpoch})
			if e != nil {
				return e
			}
			if !sameCut(end.Token, intent.FenceToken) {
				return ErrOwnerFenced
			}
			p, err = r.storePlacement(ctx, s, intent)
			if err != nil {
				return err
			}
		}
		intent.Revision = p.Revision
		if !reflect.DeepEqual(intent, p) {
			return ErrOwnerFenced
		}
	} else if p.fenced() {
		if err = r.controller.recordFence(p); err != nil {
			return err
		}
	}
	active, err := r.routeSuccessor(ctx, s, p)
	if err != nil {
		return err
	}
	if active.grant != nil {
		if err = r.controller.pinSuccessor(active); err != nil {
			return err
		}
	}
	return r.applyPlacement(active)
}
