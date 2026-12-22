package cluster

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/transfer"
)

const (
	confirmRecord = "confirm"
	revokeRecord  = "revoke"
)

func authoritySubject(name string) string { return controlPrefix + "authority." + name }

// authorityRecord is one link of a namespace's authority chain. Every record
// names the subject sequence it follows and is published only if that
// sequence is still the head, so the subject holds a single chain.
//
// A confirm record makes every local commit through Token authoritative. A
// revoke record ends one grant. Its Token is the cut the grant last
// confirmed, or the cut its lineage started from, and is empty when nothing
// was ever confirmed.
type authorityRecord struct {
	Kind      string `json:"kind"`
	Namespace string `json:"namespace"`
	Owner     string `json:"owner"`
	Identity  string `json:"identity"`
	Epoch     uint64 `json:"epoch"`
	Prev      uint64 `json:"prev"`
	Token     string `json:"token,omitempty"`
	// Sequence is the last request sequence a confirm record covers.
	Sequence uint64 `json:"sequence,omitempty"`
}

// authorityGrant is one writer lineage: a node incarnation at one epoch.
type authorityGrant struct {
	namespace, owner, identity string
	epoch                      uint64
}

func (g authorityGrant) owns(a authorityRecord) bool {
	return a.Namespace == g.namespace && a.Owner == g.owner && a.Identity == g.identity && a.Epoch == g.epoch
}

// authorityHead reads the subject head. The read can be stale. Callers act
// on it only through a conditional append, which the stream checks against
// its committed head.
func (r *Runtime) authorityHead(ctx context.Context, name string) (uint64, authorityRecord, error) {
	var a authorityRecord
	s, err := r.control(ctx, false)
	if err != nil {
		return 0, a, err
	}
	subject := authoritySubject(name)
	msg, err := transfer.Resend(ctx, func(ctx context.Context) (*jetstream.RawStreamMsg, error) {
		return s.GetLastMsgForSubject(ctx, subject)
	})
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return 0, a, nil
	}
	if err != nil {
		return 0, a, err
	}
	if msg.Subject != subject || msg.Sequence == 0 || msg.Sequence >= jlite.MaxSequence || json.Unmarshal(msg.Data, &a) != nil ||
		a.Namespace != name || a.Prev >= msg.Sequence || !jlite.ValidID(a.Identity) ||
		a.Kind != confirmRecord && a.Kind != revokeRecord || a.Kind == confirmRecord && a.Token == "" {
		return 0, authorityRecord{}, jlite.ErrIdentityMismatch
	}
	if a.Token != "" {
		if _, err = engine.DecodeToken(a.Token); err != nil {
			return 0, authorityRecord{}, jlite.ErrIdentityMismatch
		}
	}
	return msg.Sequence, a, nil
}

// appendAuthority publishes a record after exactly its predecessor. The
// message ID is the record's hash, so a retry of the same record is
// deduplicated to its original sequence, and a different record never is.
func (r *Runtime) appendAuthority(ctx context.Context, a authorityRecord) (uint64, error) {
	js, err := r.controlBroker(ctx)
	if err != nil {
		return 0, err
	}
	data, err := json.Marshal(a)
	if err != nil {
		return 0, err
	}
	if f := authorityFault.Load(); f != nil {
		if err = (*f)(a, false); err != nil {
			return 0, err
		}
	}
	ack, err := js.Publish(ctx, authoritySubject(a.Namespace), data, jetstream.WithExpectStream(controlName),
		jetstream.WithExpectLastSequencePerSubject(a.Prev), jetstream.WithMsgID(fmt.Sprintf("%x", sha256.Sum256(data))), jetstream.WithRetryAttempts(0))
	if err != nil {
		return 0, err
	}
	if ack.Stream != controlName || ack.Sequence <= a.Prev || ack.Sequence >= jlite.MaxSequence {
		return 0, jlite.ErrStreamIdentity
	}
	if f := authorityFault.Load(); f != nil {
		if err = (*f)(a, true); err != nil {
			return 0, err
		}
	}
	return ack.Sequence, nil
}

// authorityFault lets tests fail an append before it is sent, or lose the
// reply after the stream stored it.
var authorityFault atomic.Pointer[func(a authorityRecord, stored bool) error]

// headMoved reports a definite rejection: the expected head was not the
// committed head, so the record was not stored by this attempt.
func headMoved(err error) bool {
	var e *jetstream.APIError
	return errors.As(err, &e) && (e.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence || e.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequenceConstant)
}

// authority is an owner's position in its chain. Only the replication
// worker uses it once the node is open.
type authority struct {
	r       *Runtime
	grant   authorityGrant
	history string
	head    uint64
	// pending was published with an unknown outcome. It is retried unchanged
	// until the stream gives a definite answer.
	pending *authorityRecord
	// through is the last confirmed cut. Every local commit through it is
	// authoritative.
	through zova.ReplicationPosition
	// end is ErrOwnerRevoked after this grant's revoke record was read, so
	// its cut is exact, or ErrOwnerFenced when another lineage holds the
	// chain and this grant's cut is unknown.
	end error
}

// follow adopts a head this grant may append after: its own record, the
// terminal record of an earlier epoch, or an empty subject. A stale read can
// only make it adopt an older head, which the next append then rejects. It
// never adopts a head after this grant's revocation.
func (a *authority) follow(seq uint64, last authorityRecord) error {
	if last.Token != "" && (a.grant.owns(last) || last.Kind == revokeRecord && last.Epoch < a.grant.epoch) {
		pos, err := engine.DecodeToken(last.Token)
		if err != nil {
			return err
		}
		// attach runs before the history is known; openSource discards a
		// cut from another history.
		if a.grant.owns(last) && (a.history == "" || pos.HistoryID == a.history) && (pos.HistoryID != a.through.HistoryID || pos.K > a.through.K) {
			a.through = pos
		}
	}
	switch {
	case seq == 0 || a.grant.owns(last) && last.Kind == confirmRecord || last.Kind == revokeRecord && last.Epoch < a.grant.epoch:
		a.head = seq
		return nil
	case a.grant.owns(last):
		a.end = jlite.ErrOwnerRevoked
	default:
		a.end = jlite.ErrOwnerFenced
	}
	return a.end
}

// attach finds where this grant's chain continues before the writer opens.
// A revoked or superseded grant never opens.
func (a *authority) attach(ctx context.Context) error {
	seq, last, err := a.r.authorityHead(ctx, a.grant.namespace)
	if err != nil {
		return err
	}
	return a.follow(seq, last)
}

// confirm makes every local commit through k authoritative. It appends one
// record covering the latest local commit, so concurrent batches share a
// confirmation.
func (a *authority) confirm(ctx context.Context, w *engine.Writer, k uint64) error {
	for attempt := 0; ; attempt++ {
		if a.end != nil {
			return a.end
		}
		if a.through.HistoryID == a.history && a.through.K >= k {
			return nil
		}
		if a.pending == nil {
			var token string
			var state engine.WriterState
			err := w.Locked(func(db *zova.DB) (err error) {
				if token, err = engine.WriterToken(db); err == nil {
					state, err = engine.ReadState(db)
				}
				return err
			})
			if err != nil {
				return err
			}
			pos, err := engine.DecodeToken(token)
			if err != nil {
				return err
			}
			if pos.HistoryID != a.history || pos.K < k {
				return jlite.ErrIdentityMismatch
			}
			g := a.grant
			a.pending = &authorityRecord{Kind: confirmRecord, Namespace: g.namespace, Owner: g.owner, Identity: g.identity,
				Epoch: g.epoch, Prev: a.head, Token: token, Sequence: state.Sequence}
		}
		seq, err := a.r.appendAuthority(ctx, *a.pending)
		if err == nil {
			a.head = seq
			return a.adopt()
		}
		if !headMoved(err) || attempt == 2 {
			// The outcome is unknown. Keep the same record for the next try.
			return err
		}
		head, last, err := a.r.authorityHead(ctx, a.grant.namespace)
		if err != nil {
			return err
		}
		if last == *a.pending {
			// Stored earlier, after the deduplication window closed.
			a.head = head
			return a.adopt()
		}
		// The record was not stored after its predecessor. Anything after
		// it was appended by another lineage, which follow refuses.
		a.pending = nil
		if err = a.follow(head, last); err != nil {
			return err
		}
	}
}

func sameCut(a, b string) bool {
	x, err := engine.DecodeToken(a)
	if err != nil {
		return false
	}
	y, err := engine.DecodeToken(b)
	return err == nil && x == y
}

func (a *authority) adopt() error {
	pos, err := engine.DecodeToken(a.pending.Token)
	if err != nil {
		return err
	}
	a.through, a.pending = pos, nil
	return nil
}

// revoke ends one grant's chain with a terminal record. A retry of the same
// record deduplicates, and a moved head is read again. Revoking an already
// revoked grant returns its existing record.
func (r *Runtime) revoke(ctx context.Context, g authorityGrant) (uint64, authorityRecord, error) {
	for {
		seq, last, err := r.authorityHead(ctx, g.namespace)
		if err != nil {
			return 0, last, err
		}
		if g.owns(last) && last.Kind == revokeRecord {
			return seq, last, nil
		}
		next := authorityRecord{Kind: revokeRecord, Namespace: g.namespace, Owner: g.owner, Identity: g.identity, Epoch: g.epoch, Prev: seq}
		switch {
		case seq == 0:
		case g.owns(last) || last.Kind == revokeRecord && last.Epoch < g.epoch:
			next.Token = last.Token
		default:
			return 0, last, jlite.ErrOwnerFenced
		}
		stored, err := r.appendAuthority(ctx, next)
		if err == nil {
			return stored, next, nil
		}
		// A later confirmation won the race, or the outcome is unknown.
		select {
		case <-ctx.Done():
			return 0, next, errors.Join(err, ctx.Err())
		case <-r.stop:
			return 0, next, jlite.ErrNodeClosed
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// RevokeOwner ends the owner's grant without its cooperation and takes the
// namespace offline. Once it returns, the owner can no longer confirm a
// commit. It does not stop an isolated owner from committing locally; Promote
// on a candidate holding the revoked cut starts a successor history that
// excludes those commits. Revoking a revoked namespace returns its placement.
func (r *Runtime) RevokeOwner(ctx context.Context, name string, expected uint64) (jlite.Placement, error) {
	if r.cluster == nil {
		return jlite.Placement{}, jlite.ErrStaticPlacement
	}
	if _, err := r.cfg.Assignment(name); err != nil {
		return jlite.Placement{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, r.options.Broker.RequestTimeout)
	defer cancel()
	s, err := r.control(ctx, false)
	if err != nil {
		return jlite.Placement{}, err
	}
	p, err := r.fetchPlacement(ctx, s, name)
	if err != nil {
		return jlite.Placement{}, err
	}
	if p.Revoked != 0 {
		return p, nil
	}
	if fenced(p) {
		return p, jlite.ErrOwnerFenced
	}
	if p.Revision != expected {
		return p, jlite.ErrPlacementConflict
	}
	// A successor resolving its predecessor's prepared participant cannot
	// pass it on; that transaction blocks revocation until it completes.
	if len(p.Prepared) != 0 {
		return p, engine.ErrTxHeld
	}
	seq, rec, err := r.revoke(ctx, authorityGrant{namespace: name, owner: p.Owner, identity: p.OwnerIdentity, epoch: p.OwnershipEpoch})
	if err != nil {
		return p, err
	}
	desired := p
	desired.FenceToken, desired.Revoked, desired.Revision = rec.Token, seq, 0
	desired.OwnershipEpoch++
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
	r.metrics.revocations.Add(1)
	return actual, nil
}

// confirmLocal confirms the latest local commit. It runs before publication
// so an unavailable replication stream does not withhold confirmation.
// Publication still confirms each envelope before it leaves. The commit
// token, not the history position, names the commit a waiting write holds:
// the position can still lag when the writer signals.
func (n *Node) confirmLocal(ctx context.Context) error {
	a := n.link.auth
	if a == nil {
		return nil
	}
	w := n.writer
	token, err := w.Token()
	var pos zova.ReplicationPosition
	if err == nil {
		pos, err = engine.DecodeToken(token)
	}
	if err == nil && pos.K != 0 {
		err = a.confirm(ctx, w, pos.K)
	}
	n.noteAuthority()
	return err
}

// noteAuthority publishes the worker's authority state to waiters.
func (n *Node) noteAuthority() {
	a := n.link.auth
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.status.Confirmed == a.through.K && n.authEnd == a.end {
		return
	}
	n.status.Confirmed, n.status.Revoked, n.authEnd = a.through.K, a.end != nil, a.end
	n.link.changed.Fire()
}

// waitConfirmed waits until a local commit is authoritative. A definite
// revocation whose cut precedes the commit returns ErrOwnerRevoked. Any other
// failure leaves the outcome unknown.
func (n *Node) waitConfirmed(ctx context.Context, pos zova.ReplicationPosition) error {
	for {
		n.mu.Lock()
		confirmed, end, changed, history := n.status.Confirmed, n.authEnd, n.link.changed.Wait(), n.status.HistoryID
		n.mu.Unlock()
		if pos.HistoryID != history {
			return jlite.ErrIdentityMismatch
		}
		if confirmed >= pos.K {
			return nil
		}
		if errors.Is(end, jlite.ErrOwnerRevoked) {
			return jlite.ErrOwnerRevoked
		}
		if end != nil {
			return errors.Join(jlite.ErrUnconfirmed, end)
		}
		select {
		case <-changed:
		case <-n.link.done:
			return errors.Join(jlite.ErrUnconfirmed, jlite.ErrNodeClosed)
		case <-ctx.Done():
			return errors.Join(jlite.ErrUnconfirmed, ctx.Err())
		}
	}
}
