package cluster

import (
	"encoding/json"
	"errors"
	"testing"

	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
)

// Interrupt after the local generation check, then after the new history is
// enabled but before the successor placement is recorded. A restart resumes
// each step; a replayed terminal record cannot reactivate either lineage.
func TestSuccessorInterruptedGrant(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, managedConfig("owner"))
	ad, bd := t.TempDir(), t.TempDir()
	a := managedOpen(t, ad, managedConfig("owner"), o)
	b := managedOpen(t, bd, managedConfig("replica"), o)
	ctx := t.Context()
	req := testkit.Write()
	ns := req.Namespace
	result, err := a.Write(ctx, req)
	testkit.Check(t, err)
	pos, err := engine.DecodeToken(result.CommitToken)
	testkit.Check(t, err)
	covered := func() {
		awaitReplication(t, a, func(s jlite.NodeStatus) bool { return len(s.Standbys) == 1 && s.Standbys[0].Applied == pos.K })
	}
	covered()
	p, err := a.Placement(ctx, ns)
	testkit.Check(t, err)
	nominated, err := a.NominateStandby(ctx, ns, "replica", p.Revision)
	testkit.Check(t, err)
	covered()
	testkit.Check(t, a.Drain(ctx))
	stop := func(at string) func() {
		halt := func(stage string) error {
			if stage == at {
				return errors.New("halted at " + stage)
			}
			return nil
		}
		promotionFault.Store(&halt)
		return func() { promotionFault.Store(nil) }
	}
	release := stop("checked")
	fence, err := a.Switchover(ctx, ns, "replica", nominated.Revision)
	testkit.Check(t, err)
	if err = b.RetryOpen(ns); !errors.Is(err, jlite.ErrNodeBlocked) {
		t.Fatalf("halted promotion: %v", err)
	}
	testkit.Check(t, b.Close())
	release()
	release = stop("enabled")
	b = managedOpen(t, bd, managedConfig("replica"), o)
	if err = b.RetryOpen(ns); !errors.Is(err, jlite.ErrNodeBlocked) {
		t.Fatalf("halted promotion: %v", err)
	}
	if terminal, e := b.Placement(ctx, ns); e != nil || terminal.Revision != fence.Revision {
		t.Fatal("recorded before enabling", e)
	}
	testkit.Check(t, b.Close())
	release()
	b = managedOpen(t, bd, managedConfig("replica"), o)
	active, err := b.Placement(ctx, ns)
	testkit.Check(t, err)
	if active.Owner != "replica" || active.Revision <= fence.Revision || active.Grant == nil || active.Grant.Revision != fence.Revision {
		t.Fatal(active)
	}
	again, err := b.Write(ctx, req)
	testkit.Check(t, err)
	if again.Sequence != result.Sequence {
		t.Fatal("duplicated prior request")
	}
	// Simulate a privileged replay of the terminal record. It takes the
	// namespace offline; neither the successor nor the retired owner serves.
	stream, err := b.control(ctx, false)
	testkit.Check(t, err)
	msg, err := stream.GetLastMsgForSubject(ctx, placementSubject(ns))
	testkit.Check(t, err)
	fence.Revision = 0
	data, err := json.Marshal(fence)
	testkit.Check(t, err)
	testkit.Check(t, b.publishControl(ctx, placementSubject(ns), data, msg.Sequence))
	if err = b.RetryOpen(ns); err == nil {
		t.Fatal("replayed terminal record promoted again")
	}
	if _, err = b.Write(ctx, req); err == nil {
		t.Fatal("successor served under a replayed terminal record")
	}
	testkit.Check(t, a.RetryOpen(ns))
	if _, err = a.Write(ctx, req); err == nil {
		t.Fatal("retired owner served under a replayed terminal record")
	}
}
