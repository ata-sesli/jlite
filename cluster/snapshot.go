package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/engine"
)

// Provisional limits of one ReadSnapshot call.
const (
	maxSnapshotNamespaces = 16
	maxSnapshotReads      = 64
)

// txState tells snapshot reads about a transaction an owner prepared and may
// not have applied. It is set before the vote can be recorded, and removed
// once reads see the outcome.
type txState struct {
	// Parts names the members the transaction writes in every namespace.
	Parts map[string][]jlite.StoreSpec `json:"parts"`
	// Resolving is set once reads may see the outcome.
	Resolving bool `json:"resolving,omitempty"`
}

func (n *Node) setTx(key string, s txState) {
	n.txMu.Lock()
	defer n.txMu.Unlock()
	if n.unresolved == nil {
		n.unresolved = map[string]txState{}
	}
	n.unresolved[key] = s
}

func (n *Node) clearTx(key string) {
	n.txMu.Lock()
	defer n.txMu.Unlock()
	delete(n.unresolved, key)
}

// unresolvedTx returns the unresolved transactions that write one of members
// in this namespace.
func (n *Node) unresolvedTx(members []jlite.StoreSpec) map[string]txState {
	n.txMu.Lock()
	defer n.txMu.Unlock()
	out := map[string]txState{}
	for key, s := range n.unresolved {
		if shareMember(s.Parts[n.writer.Name()], members) {
			out[key] = s
		}
	}
	return out
}

// awaitsTx reports whether one of keys is unresolved here.
func (n *Node) awaitsTx(keys []string) bool {
	n.txMu.Lock()
	defer n.txMu.Unlock()
	return slices.ContainsFunc(keys, func(key string) bool { _, ok := n.unresolved[key]; return ok })
}

// snapshotCall asks the owner of a namespace to run Reads at one commit, or
// with Check whether an earlier answer still holds. Epoch binds it to one
// ownership.
type snapshotCall struct {
	Namespace string              `json:"namespace"`
	Epoch     uint64              `json:"epoch"`
	Reads     []jlite.ReadRequest `json:"reads,omitempty"`
	// After names transactions to outwait before reading.
	After []string `json:"after,omitempty"`
	Check bool     `json:"check,omitempty"`
	// Marks and Token are those of the answer to check. Without Marks, only
	// its ownership and confirmation are checked.
	Marks *engine.Marks `json:"marks,omitempty"`
	Token string        `json:"token,omitempty"`
}

type snapshotReply struct {
	Epoch uint64          `json:"epoch"`
	View  engine.Snapshot `json:"view"`
	// Moved tells that the marks no longer hold. Unresolved lists the
	// transactions that write a marked member.
	Moved      bool               `json:"moved,omitempty"`
	Unresolved map[string]txState `json:"unresolved,omitempty"`
}

// snapshotView is one namespace's part of a snapshot.
type snapshotView struct {
	namespace string
	reads     []jlite.ReadRequest
	at        []int // the reads' places in the request
	snapshotReply
	// stale asks for another read, after the transactions in after.
	stale bool
	after []string
}

// ReadSnapshot runs up to 64 reads of up to 16 namespaces as of one moment
// between the call and its return, and returns their results in order. A
// transaction is visible in every namespace read or in none, and a write
// that began after another finished never shows without it. Each namespace's
// owner serves its reads, whatever the read policy says, and everything
// returned is confirmed. A read with a CommitToken makes the snapshot include
// that commit. A transaction shows once it is applied, which can be after
// Transact returned: pass AwaitTransaction's tokens to include one.
//
// The call reads every namespace and then checks that nothing changed in the
// meantime. If something did, it reads again until ctx ends, or without a
// deadline until the broker's request timeout, and then fails with
// ErrSnapshotConflict. It waits for transactions that are being applied.
func (r *Runtime) ReadSnapshot(ctx context.Context, reads []jlite.ReadRequest) ([]jlite.ReadResult, error) {
	views, err := snapshotViews(reads)
	if err != nil {
		return nil, err
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.options.Broker.RequestTimeout)
		defer cancel()
	}
	if err = r.collect(ctx, views); err != nil {
		if errors.Is(err, jlite.ErrSnapshotConflict) {
			r.metrics.snapshotConflicts.Add(1)
		}
		return nil, err
	}
	r.metrics.snapshots.Add(1)
	results := make([]jlite.ReadResult, len(reads))
	for _, v := range views {
		for i, at := range v.at {
			results[at] = v.View.Results[i]
		}
	}
	return results, nil
}

// snapshotViews groups reads by namespace.
func snapshotViews(reads []jlite.ReadRequest) ([]*snapshotView, error) {
	var views []*snapshotView
	for at, q := range reads {
		i := slices.IndexFunc(views, func(v *snapshotView) bool { return v.namespace == q.Namespace })
		if i < 0 {
			i = len(views)
			views = append(views, &snapshotView{namespace: q.Namespace, stale: true})
		}
		views[i].reads, views[i].at = append(views[i].reads, q), append(views[i].at, at)
	}
	if len(reads) == 0 || len(reads) > maxSnapshotReads || len(views) > maxSnapshotNamespaces {
		return nil, fmt.Errorf("%w: a snapshot covers 1 to %d reads of up to %d namespaces", jlite.ErrInvalidRequest, maxSnapshotReads, maxSnapshotNamespaces)
	}
	return views, nil
}

// snapshotStep lets tests act between the reads and their check.
var snapshotStep atomic.Pointer[func(attempt int)]

// snapshotCheckStep lets tests act inside an owner's check, between its two
// looks at the namespace.
var snapshotCheckStep atomic.Pointer[func(namespace string)]

// collect fills the views so that all of them were current together at a
// moment after the last read and before the first check: a view that a check
// finds unchanged held at both ends.
func (r *Runtime) collect(ctx context.Context, views []*snapshotView) error {
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			r.metrics.snapshotRetries.Add(1)
		}
		err := ctx.Err()
		if err == nil {
			err = eachView(views, func(v *snapshotView) error { return r.readView(ctx, v) })
		}
		if err == nil {
			if f := snapshotStep.Load(); f != nil {
				(*f)(attempt)
			}
			err = eachView(views, func(v *snapshotView) error { return r.checkView(ctx, v, len(views) == 1) })
		}
		if err != nil {
			if attempt > 0 && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
				err = errors.Join(jlite.ErrSnapshotConflict, err)
			}
			return err
		}
		outwaitTx(views)
		if !slices.ContainsFunc(views, func(v *snapshotView) bool { return v.stale }) {
			return nil
		}
	}
}

func eachView(views []*snapshotView, f func(*snapshotView) error) error {
	errs := make([]error, len(views))
	var wg sync.WaitGroup
	for i, v := range views {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = f(v)
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}

// readView reads a stale view again.
func (r *Runtime) readView(ctx context.Context, v *snapshotView) error {
	if !v.stale {
		return nil
	}
	reply, err := r.snapshot(ctx, snapshotCall{Namespace: v.namespace, Reads: v.reads, After: v.after}, true)
	if err == nil && len(reply.View.Results) != len(v.reads) {
		err = fmt.Errorf("%w: snapshot reply shape", jlite.ErrInvalidRequest)
	}
	v.snapshotReply = reply
	return err
}

// checkView asks the owner whether the view still holds, and marks it stale
// if it doesn't or ownership changed. A view that is alone was current when
// it was read, so later changes don't matter.
func (r *Runtime) checkView(ctx context.Context, v *snapshotView, alone bool) error {
	call := snapshotCall{Namespace: v.namespace, Epoch: v.Epoch, Check: true, Token: v.View.Token}
	if !alone {
		call.Marks = &v.View.Marks
	}
	reply, err := r.snapshot(ctx, call, true)
	v.stale, v.after, v.Unresolved = reply.Moved, nil, reply.Unresolved
	if errors.Is(err, jlite.ErrOwnershipEpoch) || errors.Is(err, jlite.ErrPlacementConflict) || forwardable(err) {
		v.stale, err = true, nil
	}
	return err
}

// outwaitTx marks the views stale that a half-visible transaction could
// touch. A view that lists a transaction may show it or not. One that
// doesn't list it may show it too, or its owner has yet to prepare it. Only
// if every view it writes has it prepared, none shows it.
func outwaitTx(views []*snapshotView) {
	for _, v := range views {
		for key, s := range v.Unresolved {
			written, prepared := 0, 0
			for _, o := range views {
				if shareMember(s.Parts[o.namespace], o.View.Marks.Stores()) {
					written++
					if at, ok := o.Unresolved[key]; ok && !at.Resolving {
						prepared++
					}
				}
			}
			if written > 1 && prepared < written {
				v.stale, v.after = true, append(v.after, key)
			}
		}
	}
}

// snapshot serves a call on this node if it owns the namespace, and otherwise
// sends it to the owner.
func (r *Runtime) snapshot(ctx context.Context, call snapshotCall, forward bool) (snapshotReply, error) {
	// The placement is read during the call, so a check refuses an owner
	// that was replaced, or whose namespace was deleted, before it.
	n, err := r.assignedNode(ctx, call.Namespace)
	if err == nil && n.writer == nil {
		err = jlite.ErrNotOwner
	}
	if err != nil {
		if !forward {
			return snapshotReply{}, err
		}
		reply, err := r.forward(ctx, err, rpcCall{Snapshot: &call})
		if err == nil && reply.Snapshot == nil {
			err = fmt.Errorf("%w: snapshot reply shape", jlite.ErrInvalidRequest)
		}
		if err != nil {
			return snapshotReply{}, err
		}
		return *reply.Snapshot, nil
	}
	if call.Epoch != 0 && call.Epoch != n.epoch || slices.ContainsFunc(call.Reads, func(q jlite.ReadRequest) bool { return q.OwnershipEpoch != 0 && q.OwnershipEpoch != n.epoch }) {
		return snapshotReply{}, jlite.ErrOwnershipEpoch
	}
	reply := snapshotReply{Epoch: n.epoch}
	if call.Check {
		err = r.checkSnapshot(ctx, n, call, &reply)
	} else {
		reply.View, err = n.readSnapshot(ctx, call)
	}
	if errors.Is(err, jlite.ErrWriterClosed) {
		err = jlite.ErrNodeClosed
	}
	return reply, err
}

// readSnapshot waits like Read, and also for the resolution of the
// transactions the call names. Both fire the writer's signal.
func (n *Node) readSnapshot(ctx context.Context, call snapshotCall) (engine.Snapshot, error) {
	for {
		changed := n.writer.Changes()
		if n.revoked() {
			return engine.Snapshot{}, jlite.ErrOwnerRevoked
		}
		var err error
		if !n.awaitsTx(call.After) {
			var view engine.Snapshot
			if view, err = n.writer.Snapshot(call.Reads); !errors.Is(err, jlite.ErrNotApplied) {
				return view, err
			}
		}
		select {
		case <-changed:
		case <-n.writer.Stopped():
			return engine.Snapshot{}, jlite.ErrNodeClosed
		case <-ctx.Done():
			return engine.Snapshot{}, errors.Join(err, ctx.Err())
		}
	}
}

// checkSnapshot lists the unresolved transactions before it compares the
// marks: one that resolves in between moves them. It then requires the
// authority chain to have confirmed what was read and to end in this owner's
// own record. The chain is read from the control stream's leader. A leader
// that was cut off and replaced can still answer for a short time, so the
// check can pass during a leadership change although the chain moved on.
func (r *Runtime) checkSnapshot(ctx context.Context, n *Node, call snapshotCall, reply *snapshotReply) error {
	if n.revoked() {
		return jlite.ErrOwnerRevoked
	}
	if call.Marks != nil {
		members := call.Marks.Stores()
		reply.Unresolved = n.unresolvedTx(members)
		if f := snapshotCheckStep.Load(); f != nil {
			(*f)(call.Namespace)
		}
		marks, err := n.writer.Marks(members)
		if err != nil {
			return err
		}
		if reply.Moved = !marks.Equal(*call.Marks); reply.Moved {
			return nil
		}
	}
	if n.link == nil || n.link.auth == nil {
		return nil
	}
	pos, err := engine.DecodeToken(call.Token)
	if err != nil {
		return err
	}
	if err = n.waitConfirmed(ctx, pos); err != nil {
		return err
	}
	seq, last, err := r.authorityHead(ctx, call.Namespace)
	if err != nil {
		return err
	}
	return n.link.auth.grant.covers(seq, last, pos)
}

// covers reports whether the chain's head shows that the grant still holds
// and has confirmed pos.
func (g authorityGrant) covers(seq uint64, last authorityRecord, pos zova.ReplicationPosition) error {
	switch {
	case seq == 0 || last.Epoch < g.epoch:
		// The grant has confirmed nothing, or this head is out of date.
		if pos.K == 0 && last.Kind != confirmRecord {
			return nil
		}
		return jlite.ErrUnconfirmed
	case !g.owns(last):
		return jlite.ErrOwnerFenced
	case last.Kind == revokeRecord:
		return jlite.ErrOwnerRevoked
	}
	cut, err := engine.DecodeToken(last.Token)
	if err != nil {
		return err
	}
	if cut.HistoryID != pos.HistoryID || cut.K < pos.K {
		return jlite.ErrUnconfirmed
	}
	return nil
}
