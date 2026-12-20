package jlite

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

// Experimental. Distributed transactions run under fixed ownership: each
// participant keeps its current owner while the transaction is open, and
// unplanned promotion stays disabled. A participant that becomes unavailable
// after a decision blocks completion rather than weakening atomicity.

// ErrTransactionAborted reports a durable abort decision.
var ErrTransactionAborted = errors.New("transaction aborted")

// ErrTransactionUndecided reports a transaction without a durable decision
// yet. Retry with the same ID, or read it with TransactionStatus.
var ErrTransactionUndecided = errors.New("transaction outcome not decided")

// TransactionRequest applies one bounded mutation batch to each of 2–16
// namespaces, all or none. ID is 32 lowercase hex characters, chosen by the
// caller before the first attempt and never reused for different content.
type TransactionRequest struct {
	ID     string             `json:"id"`
	Writes []TransactionWrite `json:"writes"`
}

// TransactionWrite is one participant's ordered mutations.
type TransactionWrite struct {
	Namespace string     `json:"namespace"`
	Mutations []Mutation `json:"mutations"`
}

// TransactionResult reports the durable decision. Complete means every
// participant resolved it; until then, participants can show different
// stages of the outcome.
type TransactionResult struct {
	ID       string `json:"id"`
	Decision string `json:"decision,omitempty"`
	Complete bool   `json:"complete,omitempty"`
}

// NewTransactionID returns a random transaction ID.
func NewTransactionID() string {
	id := newXID()
	return hex.EncodeToString(id[:])
}

func parseXID(s string) (zova.PreparedXID, error) {
	var id zova.PreparedXID
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != len(id) || s != strings.ToLower(s) {
		return id, fmt.Errorf("%w: transaction ID must be 32 lowercase hex characters", ErrInvalidRequest)
	}
	copy(id[:], b)
	if id == (zova.PreparedXID{}) {
		return id, fmt.Errorf("%w: zero transaction ID", ErrInvalidRequest)
	}
	return id, nil
}

// Validate checks the request shape and each participant's batch.
func (r TransactionRequest) Validate(l Limits) error {
	if _, err := parseXID(r.ID); err != nil {
		return err
	}
	if len(r.Writes) < 2 || len(r.Writes) > 16 {
		return fmt.Errorf("%w: a transaction spans 2 to 16 namespaces", ErrInvalidRequest)
	}
	seen := map[string]bool{}
	for _, w := range r.Writes {
		if seen[w.Namespace] {
			return fmt.Errorf("%w: namespace %s appears twice", ErrInvalidRequest, w.Namespace)
		}
		seen[w.Namespace] = true
		if err := (WriteRequest{Namespace: w.Namespace, RequestID: r.ID, Mutations: w.Mutations}).Validate(l); err != nil {
			return err
		}
		// A participant prepares only its main member.
		if _, ok := (WriteRequest{Mutations: w.Mutations}).store(); ok {
			return fmt.Errorf("%w: a transaction changes records and rows, not stores", ErrInvalidRequest)
		}
	}
	return nil
}

func (r TransactionRequest) batches() map[string][]Mutation {
	b := make(map[string][]Mutation, len(r.Writes))
	for _, w := range r.Writes {
		b[w.Namespace] = WriteRequest{Mutations: w.Mutations}.normalized().Mutations
	}
	return b
}

func txResult(d txRecord) TransactionResult {
	return TransactionResult{ID: d.key(), Decision: d.Decision, Complete: d.Complete}
}

// matches reports whether a stored record carries this request. A completed
// record no longer holds mutations, so only its namespaces are compared.
func (r TransactionRequest) matches(d txRecord) bool {
	b := r.batches()
	if len(b) != len(d.Parts) {
		return false
	}
	for _, p := range d.Parts {
		m, ok := b[p.Placement.Namespace]
		if !ok {
			return false
		}
		if d.Complete {
			continue
		}
		x, e1 := json.Marshal(m)
		y, e2 := json.Marshal(p.Mutations)
		if e1 != nil || e2 != nil || !bytes.Equal(x, y) {
			return false
		}
	}
	return true
}

// ProvisionTransactions creates the replicated decision stream once per
// cluster. It requires a three-replica control stream. Recovery never
// recreates a missing decision stream: nodes bound to a lost stream keep
// their prepared work held.
func (r *Runtime) ProvisionTransactions(ctx context.Context) error {
	if r.cluster == nil {
		return ErrStaticPlacement
	}
	control, err := r.control(ctx, false)
	if err != nil {
		return err
	}
	if control.CachedInfo().Config.Replicas != 3 {
		return ErrStreamPolicy
	}
	js, err := r.controlBroker(ctx)
	if err != nil {
		return err
	}
	if _, err = js.CreateStream(ctx, decisionConfig(r)); err != nil {
		return err
	}
	_, err = r.txSite(ctx)
	return err
}

// txSite binds this runtime's coordinator and participant site. The worker
// and the API share one session, so a different session of this node
// belongs to an earlier process.
func (r *Runtime) txSite(ctx context.Context) (*txSite, error) {
	r.txMu.Lock()
	defer r.txMu.Unlock()
	if r.txErr != nil {
		return nil, r.txErr
	}
	if r.tx != nil {
		return r.tx, nil
	}
	s, err := openTxSite(ctx, r)
	if err != nil {
		return nil, err
	}
	s.adopt = true
	r.tx = s
	return s, nil
}

// txWorkerOff stops runtimes opened afterwards from starting the transaction
// worker. Only tests that step transactions by hand set it. The private
// switchover qualification runtime never starts it either.
var txWorkerOff bool

// runTransactions drives prepare, resolution and recovery for every
// transaction touching this node, once the decision stream exists. An
// invariant violation stops it and requires intervention.
func (r *Runtime) runTransactions() {
	defer r.retries.Done()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-r.stop
		cancel()
	}()
	for {
		s, err := r.txSite(ctx)
		if err == nil {
			err = s.run(ctx)
		}
		if errors.Is(err, errTxInvariant) {
			r.txMu.Lock()
			r.txErr = err
			r.txMu.Unlock()
			return
		}
		select {
		case <-r.stop:
			return
		case <-time.After(time.Second):
		}
	}
}

// Transact records the transaction, waits for every participant's
// authoritative prepare vote and returns once the decision is durable.
// Participants apply it afterwards. If ctx ends before a decision, Transact
// tries to record an abort; a commit recorded first stays the outcome.
// Retrying with the same ID resumes the same transaction.
func (r *Runtime) Transact(ctx context.Context, request TransactionRequest) (TransactionResult, error) {
	if err := request.Validate(r.cfg.Limits); err != nil {
		return TransactionResult{ID: request.ID}, err
	}
	start := time.Now()
	id, _ := parseXID(request.ID)
	s, err := r.txSite(ctx)
	if err != nil {
		return TransactionResult{ID: request.ID}, err
	}
	d, err := s.begin(ctx, id, request.batches())
	if errors.Is(err, errTxConflict) {
		if d, err = s.read(ctx, request.ID); err == nil && !request.matches(d) {
			err = ErrRequestConflict
		}
	}
	if err != nil {
		return TransactionResult{ID: request.ID}, err
	}
	result, err := s.await(ctx, d)
	r.metrics.recordTransaction(start, err)
	return result, err
}

// TransactionStatus reads the durable state of a transaction.
func (r *Runtime) TransactionStatus(ctx context.Context, id string) (TransactionResult, error) {
	if _, err := parseXID(id); err != nil {
		return TransactionResult{ID: id}, err
	}
	s, err := r.txSite(ctx)
	if err != nil {
		return TransactionResult{ID: id}, err
	}
	d, err := s.read(ctx, id)
	if err != nil {
		return TransactionResult{ID: id}, err
	}
	return txResult(d), nil
}

func (t *txSite) await(ctx context.Context, d txRecord) (TransactionResult, error) {
	key := d.key()
	for d.Decision == "" {
		changed := t.r.txChanged.wait()
		// Other errors can clear: a superseded placement aborts on a later step.
		if err := t.step(ctx, key); errors.Is(err, errTxInvariant) || errors.Is(err, ErrNodeClosed) {
			return txResult(d), err
		}
		if current, err := t.read(ctx, key); err == nil {
			if d = current; d.Decision != "" {
				break
			}
		}
		// A vote is a new record. Check again after a second in case a
		// notification was dropped.
		select {
		case <-ctx.Done():
			return t.abandon(key)
		case <-changed:
		case <-time.After(time.Second):
		}
	}
	if d.Decision == txAbort {
		return txResult(d), ErrTransactionAborted
	}
	return txResult(d), nil
}

// abandon records an abort for an undecided transaction. The conditional
// append loses to any decision already recorded, so a commit stands.
func (t *txSite) abandon(key string) (TransactionResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), t.r.options.Broker.RequestTimeout)
	defer cancel()
	t.r.reconcile.Lock()
	defer t.r.reconcile.Unlock()
	d, err := t.read(ctx, key)
	if err == nil && d.Decision == "" && !d.Complete {
		if d.Coordinator != t.r.cfg.NodeID || d.Session != t.session {
			d, err = t.takeover(ctx, key, d.revision)
		}
		if err == nil {
			d, err = t.decide(ctx, d, txAbort)
		}
		if err != nil {
			d, err = t.read(ctx, key)
		}
	}
	switch {
	case err != nil:
		return TransactionResult{ID: key}, errors.Join(ErrTransactionUndecided, err)
	case d.Decision == txCommit:
		return txResult(d), nil
	case d.Decision == txAbort:
		return txResult(d), ErrTransactionAborted
	}
	return txResult(d), ErrTransactionUndecided
}

// adoptLocked takes over a transaction this node coordinated in an earlier
// process. Its caller is gone, so an undecided one aborts, including when the
// caller retries the same ID after the restart.
func (t *txSite) adoptLocked(ctx context.Context, d txRecord) error {
	adopted, err := t.takeover(ctx, d.key(), d.revision)
	if err != nil || adopted.Decision != "" {
		return err
	}
	_, err = t.decide(ctx, adopted, txAbort)
	return err
}
