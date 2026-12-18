package jlite

import (
	"errors"
	"path/filepath"
	"testing"
)

// Interrupt after the local generation check, then after grant publication
// but before the managed runtime can bind its source and start replication.
func TestSuccessorInterruptedGrant(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, managedConfig("owner"))
	ad, bd := t.TempDir(), t.TempDir()
	a := managedOpen(t, ad, managedConfig("owner"), o)
	b := managedOpen(t, bd, managedConfig("replica"), o)
	ctx := t.Context()
	req := testWrite()
	ns := req.Namespace
	result, err := a.Write(ctx, req)
	checkNative(t, err)
	pos, err := decodeToken(result.CommitToken)
	checkNative(t, err)
	covered := func() {
		awaitReplication(t, a, func(s NodeStatus) bool { return len(s.Standbys) == 1 && s.Standbys[0].Applied == pos.K })
	}
	covered()
	p, err := a.Placement(ctx, ns)
	checkNative(t, err)
	nominated, err := a.NominateStandby(ctx, ns, "replica", p.Revision)
	checkNative(t, err)
	covered()
	checkNative(t, a.Drain(ctx))
	fence, err := a.fenceOwner(ctx, ns, nominated.Revision, "replica")
	checkNative(t, err)
	b.reconcile.Lock()
	_, work, err := b.promotionSource(ctx, ns, fence.Revision)
	if err == nil {
		err = executeSQL(b.controller.db, "INSERT INTO promotion_work VALUES(?,?,?,?,?)", ns, int64(fence.Revision), filepath.Base(filepath.Dir(work.path)), work.database, int64(result.Sequence))
	}
	b.reconcile.Unlock()
	checkNative(t, err)
	checkNative(t, b.Close())
	b = managedOpen(t, bd, managedConfig("replica"), o)
	checkNative(t, b.promoteStandby(ctx, ns, fence.Revision))
	_, err = b.finishPromotion(ctx, ns, fence.Revision)
	checkNative(t, err)
	if _, err = b.Write(ctx, req); !errors.Is(err, ErrOwnerFenced) {
		t.Fatalf("public activation: %v", err)
	}
	checkNative(t, b.Close())
	b = switchOpen(t, bd, managedConfig("replica"), o)
	active, err := b.Placement(ctx, ns)
	checkNative(t, err)
	if active.Owner != "replica" || active.Revision <= fence.Revision {
		t.Fatal(active)
	}
	again, err := b.Write(ctx, req)
	checkNative(t, err)
	if again.Sequence != result.Sequence {
		t.Fatal("duplicated prior request")
	}
	stream, err := b.control(ctx, false)
	checkNative(t, err)
	subject := controlPrefix + "successor." + ns
	msg, err := stream.GetLastMsgForSubject(ctx, subject)
	checkNative(t, err)
	// Simulate a privileged replay. Neither the live path nor a restart may
	// adopt the new sequence as another authorization for the same history.
	checkNative(t, b.publishControl(ctx, subject, msg.Data, msg.Sequence))
	if _, err = b.Write(ctx, req); !errors.Is(err, ErrPlacementConflict) {
		t.Fatalf("live replay: %v", err)
	}
	checkNative(t, b.Close())
	reopened, err := openRuntime(bd, managedConfig("replica"), o, true)
	if reopened != nil {
		reopened.Close()
	}
	if !errors.Is(err, ErrPlacementConflict) {
		t.Fatalf("replay after restart: %v", err)
	}
}
