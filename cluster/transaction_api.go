package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/engine"
)

func transactionBatches(r jlite.TransactionRequest) map[string][]jlite.Mutation {
	b := make(map[string][]jlite.Mutation, len(r.Writes))
	for _, w := range r.Writes {
		b[w.Namespace] = jlite.WriteRequest{Mutations: w.Mutations}.Normalized().Mutations
	}
	return b
}

func txResult(d txRecord) jlite.TransactionResult {
	result := jlite.TransactionResult{ID: d.key(), Decision: d.Decision, Complete: d.Complete}
	if d.Decision != txCommit {
		return result
	}
	for _, p := range d.Parts {
		if p.ResolutionToken != "" {
			if result.Tokens == nil {
				result.Tokens = map[string]string{}
			}
			result.Tokens[p.Placement.Namespace] = p.ResolutionToken
		}
	}
	return result
}

// matches reports whether a stored record carries this request. A completed
// record no longer holds mutations, so only its namespaces are compared.
func requestMatches(r jlite.TransactionRequest, d txRecord) bool {
	b := transactionBatches(r)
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
		return jlite.ErrStaticPlacement
	}
	control, err := r.control(ctx, false)
	if err != nil {
		return err
	}
	if control.CachedInfo().Config.Replicas != 3 {
		return jlite.ErrStreamPolicy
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
	r.retries.Add(1)
	go r.runOrphans(ctx)
	for {
		s, err := r.txSite(ctx)
		if err == nil {
			err = s.run(ctx)
		}
		if errors.Is(err, engine.ErrTxInvariant) {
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
func (r *Runtime) Transact(ctx context.Context, request jlite.TransactionRequest) (jlite.TransactionResult, error) {
	if err := request.Validate(r.cfg.Limits); err != nil {
		return jlite.TransactionResult{ID: request.ID}, err
	}
	start := time.Now()
	id, _ := jlite.ParseTransactionID(request.ID)
	s, err := r.txSite(ctx)
	if err != nil {
		return jlite.TransactionResult{ID: request.ID}, err
	}
	d, err := s.begin(ctx, zova.PreparedXID(id), transactionBatches(request))
	if errors.Is(err, errTxConflict) {
		if d, err = s.read(ctx, request.ID); err == nil && !requestMatches(request, d) {
			err = jlite.ErrRequestConflict
		}
	}
	if err != nil {
		return jlite.TransactionResult{ID: request.ID}, err
	}
	result, err := s.await(ctx, d)
	r.metrics.recordTransaction(start, err)
	return result, err
}

// TransactionStatus reads the durable state of a transaction.
func (r *Runtime) TransactionStatus(ctx context.Context, id string) (jlite.TransactionResult, error) {
	if _, err := jlite.ParseTransactionID(id); err != nil {
		return jlite.TransactionResult{ID: id}, err
	}
	s, err := r.txSite(ctx)
	if err != nil {
		return jlite.TransactionResult{ID: id}, err
	}
	d, err := s.read(ctx, id)
	if err != nil {
		return jlite.TransactionResult{ID: id}, err
	}
	return txResult(d), nil
}

func (t *txSite) await(ctx context.Context, d txRecord) (jlite.TransactionResult, error) {
	key := d.key()
	for d.Decision == "" {
		changed := t.r.txChanged.Wait()
		// Other errors can clear: a superseded placement aborts on a later step.
		if err := t.step(ctx, key); errors.Is(err, engine.ErrTxInvariant) || errors.Is(err, jlite.ErrNodeClosed) {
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
		return txResult(d), jlite.ErrTransactionAborted
	}
	return txResult(d), nil
}

// AwaitTransaction waits until every participant has applied a committed
// transaction, so the result carries a commit token for each namespace. An
// abort returns at its decision with ErrTransactionAborted. Unlike Transact,
// it never decides: an undecided transaction stays undecided when ctx ends.
func (r *Runtime) AwaitTransaction(ctx context.Context, id string) (jlite.TransactionResult, error) {
	if _, err := jlite.ParseTransactionID(id); err != nil {
		return jlite.TransactionResult{ID: id}, err
	}
	s, err := r.txSite(ctx)
	if err != nil {
		return jlite.TransactionResult{ID: id}, err
	}
	for {
		changed := r.txChanged.Wait()
		d, err := s.read(ctx, id)
		if err != nil {
			return jlite.TransactionResult{ID: id}, err
		}
		if d.Decision == txAbort {
			return txResult(d), jlite.ErrTransactionAborted
		}
		if d.Decision == txCommit && !slices.ContainsFunc(d.Parts, func(p txPart) bool { return !p.Resolved }) {
			return txResult(d), nil
		}
		// A resolution is a new record. Check again after a second in case
		// a notification was dropped.
		select {
		case <-ctx.Done():
			return txResult(d), ctx.Err()
		case <-changed:
		case <-time.After(time.Second):
		}
	}
}

// abandon aborts an undecided transaction for a caller that stopped waiting.
func (t *txSite) abandon(key string) (jlite.TransactionResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), t.r.options.Broker.RequestTimeout)
	defer cancel()
	t.r.reconcile.Lock()
	defer t.r.reconcile.Unlock()
	d, err := t.abortUndecided(ctx, key)
	switch {
	case err != nil:
		return jlite.TransactionResult{ID: key}, errors.Join(jlite.ErrTransactionUndecided, err)
	case d.Decision == txCommit:
		return txResult(d), nil
	case d.Decision == txAbort:
		return txResult(d), jlite.ErrTransactionAborted
	}
	return txResult(d), jlite.ErrTransactionUndecided
}

// abortUndecided records an abort for an undecided transaction and returns
// its latest record. The conditional append loses to any decision already
// recorded, so a commit stands. The caller holds reconcile.
func (t *txSite) abortUndecided(ctx context.Context, key string) (txRecord, error) {
	d, err := t.read(ctx, key)
	if err != nil || d.Decision != "" || d.Complete {
		return d, err
	}
	if d.Coordinator != t.r.cfg.NodeID || d.Session != t.session {
		d, err = t.takeover(ctx, key, d.revision)
	}
	if err == nil {
		d, err = t.decide(ctx, d, txAbort)
	}
	if err != nil {
		return t.read(ctx, key)
	}
	return d, nil
}

// runOrphans frees members held by a transaction whose coordinator is gone.
// Nothing announces an absence, so it asks the broker once a second.
func (r *Runtime) runOrphans(ctx context.Context) {
	defer r.retries.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var absent map[string]time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			absent = r.abortOrphans(ctx, absent)
		}
	}
}

// abortOrphans aborts the undecided transactions this node holds whose
// coordinator has had no broker presence for a request timeout. before and
// the result record since when each coordinator was found absent. Only the
// broker's report that nobody serves the coordinator counts, as in failover.
// A coordinator wrongly taken for lost costs its transaction, never its
// outcome: the conditional append rejects whichever decision comes second.
func (r *Runtime) abortOrphans(ctx context.Context, before map[string]time.Time) map[string]time.Time {
	keys, err := r.heldKeys()
	if err != nil || len(keys) == 0 {
		return nil
	}
	s, err := r.txSite(ctx)
	if err != nil {
		return nil
	}
	absent, asked := map[string]time.Time{}, map[string]bool{}
	for _, key := range keys {
		d, err := s.read(ctx, key)
		if err != nil || d.Decision != "" || d.Coordinator == r.cfg.NodeID {
			continue
		}
		node := d.Coordinator
		if !asked[node] {
			asked[node] = true
			ping, cancel := context.WithTimeout(ctx, time.Second)
			present, _ := r.nodePresent(ping, node, "")
			cancel()
			if !present {
				absent[node] = time.Now()
				if since, ok := before[node]; ok {
					absent[node] = since
				}
			}
		}
		since, gone := absent[node]
		if !gone || time.Since(since) < r.options.Broker.RequestTimeout {
			continue
		}
		r.reconcile.Lock()
		if !r.closed {
			// A failure is retried on the next pass.
			_, _ = s.abortUndecided(ctx, key)
		}
		r.reconcile.Unlock()
	}
	return absent
}

// heldKeys lists the transactions holding a member on this node.
func (r *Runtime) heldKeys() ([]string, error) {
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
	if r.closed {
		return nil, jlite.ErrNodeClosed
	}
	var keys []string
	for _, a := range r.cfg.Namespaces {
		hs, err := r.controller.txHolds(a.Namespace)
		if err != nil {
			return nil, err
		}
		for _, h := range hs {
			keys = append(keys, h.Key)
		}
	}
	return keys, nil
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
