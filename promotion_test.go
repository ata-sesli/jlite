package jlite

import (
	"context"
	"encoding/base64"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

func lineageConfig(node string) Config {
	c := managedConfig(node)
	c.Nodes = append(c.Nodes, "fourth")
	c.Namespaces[0].Replicas = []string{"replica", "other"}
	c.Namespaces[0].Policy = NamespacePolicy{Read: "at_least", Write: "applied", RequiredStandbys: 1, TimeoutMS: 15000}.normalized()
	c.Namespaces[0].Tracking = []TrackingSpec{{}}
	return c
}

// A planned switchover, a membership change on the successor, then an
// unplanned promotion after revoking that successor while it is isolated and
// still committing locally. Nothing the revoked owner commits after its cut
// reaches the next lineage or the change stream.
func TestPromotionLineage(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, lineageConfig("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()
	dirs := map[string]string{"owner": t.TempDir(), "replica": t.TempDir(), "other": t.TempDir(), "fourth": t.TempDir()}
	isolated, isolate := partitionBroker(t, o)
	a := managedOpen(t, dirs["owner"], lineageConfig("owner"), o)
	b := managedOpen(t, dirs["replica"], lineageConfig("replica"), isolated)
	c := managedOpen(t, dirs["other"], lineageConfig("other"), o)
	ns := testWrite().Namespace
	retry := func(what string, f func() error) {
		t.Helper()
		for {
			err := f()
			if err == nil {
				return
			}
			if ctx.Err() != nil {
				t.Fatalf("%s: %v", what, err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	write := func(r *Runtime, id string) WriteResult {
		t.Helper()
		req := testWrite()
		req.RequestID, req.Mutations[0].Key = id, id
		var result WriteResult
		retry("write "+id, func() (err error) { result, err = r.Write(ctx, req); return err })
		return result
	}
	applied := func(r *Runtime, token string) {
		t.Helper()
		retry("apply", func() error { return r.WaitApplied(ctx, ns, token) })
	}
	nominate := func(r *Runtime, node string, p Placement) Placement {
		t.Helper()
		retry("nominate "+node, func() (err error) {
			if p, err = r.Placement(ctx, ns); err == nil {
				p, err = r.NominateStandby(ctx, ns, node, p.Revision)
			}
			return err
		})
		return p
	}
	found := func(r *Runtime, key, token string) bool {
		t.Helper()
		v, err := r.Get(ReadRequest{Namespace: ns, Key: key, CommitToken: token})
		checkNative(t, err)
		return v.Found
	}

	checkNative(t, a.ProvisionChanges(ctx, ChangeStreamOptions{}))
	sub, err := c.Subscribe(ctx, SubscribeOptions{Namespace: ns, Name: "lineage"})
	checkNative(t, err)
	changes := mirror(t, sub)
	changes.until(ctx, func() bool { return changes.resets == 1 })

	// 1. Planned switchover from the seed owner to replica.
	w1 := write(a, "w1")
	applied(b, w1.CommitToken)
	applied(c, w1.CommitToken)
	p := nominate(a, "replica", Placement{})
	checkNative(t, a.Drain(ctx))
	var terminal Placement
	retry("switchover", func() (err error) { terminal, err = a.Switchover(ctx, ns, "replica", p.Revision); return err })
	var pb Placement
	retry("promotion", func() (err error) {
		if err = b.RetryOpen(ns); err == nil {
			if pb, err = b.Placement(ctx, ns); err == nil && pb.Owner != "replica" {
				err = ErrPlacementConflict
			}
		}
		return err
	})
	if g := pb.Grant; g == nil || g.Source != "owner" || g.Revision != terminal.Revision || pb.OwnershipEpoch != p.OwnershipEpoch+1 || !slices.Equal(pb.Replicas, []string{"other"}) {
		t.Fatal(pb)
	}
	w2 := write(b, "w2")
	if w2.Sequence != w1.Sequence+1 {
		t.Fatal(w2)
	}
	applied(c, w2.CommitToken)

	// 2. The successor changes its membership like any owner.
	d := managedOpen(t, dirs["fourth"], lineageConfig("fourth"), o)
	retry("add standby", func() (err error) {
		if pb, err = b.Placement(ctx, ns); err == nil {
			pb, err = b.AddStandby(ctx, ns, "fourth", pb.Revision)
		}
		return err
	})
	w3 := write(b, "w3")
	applied(c, w3.CommitToken)
	applied(d, w3.CommitToken)
	pb = nominate(b, "other", pb)
	w4 := write(b, "w4")
	applied(c, w4.CommitToken)
	applied(d, w4.CommitToken)
	pb, err = b.Placement(ctx, ns)
	checkNative(t, err)

	// 3. Isolate the successor, then revoke it. It still commits locally.
	stale, err := b.node(ns)
	checkNative(t, err)
	isolate()
	revoked, err := c.RevokeOwner(ctx, ns, pb.Revision)
	checkNative(t, err)
	// The cut covers w4. The publisher's confirmed tracking commits may follow it.
	fence, err := decodeToken(revoked.FenceToken)
	checkNative(t, err)
	last, err := decodeToken(w4.CommitToken)
	checkNative(t, err)
	if fence.HistoryID != last.HistoryID || fence.K < last.K || revoked.OwnershipEpoch != pb.OwnershipEpoch+1 {
		t.Fatal(revoked)
	}
	short, stop := context.WithTimeout(ctx, 2*time.Second)
	req := testWrite()
	req.RequestID, req.Mutations[0].Key = "stale", "stale"
	if _, err = stale.Write(short, req); err == nil {
		t.Fatal("revoked owner acknowledged a write")
	}
	stop()
	stale.writer.mu.Lock()
	beyond, err := stale.writer.db.CommitToken()
	stale.writer.mu.Unlock()
	checkNative(t, err)
	cut, err := decodeToken(revoked.FenceToken)
	checkNative(t, err)
	if pos, e := decodeToken(base64.RawURLEncoding.EncodeToString(beyond[:])); e != nil || pos.HistoryID != cut.HistoryID || pos.K <= cut.K {
		t.Fatalf("no stale local commit: %v %v", pos, e)
	}

	// 4. Only a nominated candidate at the revoked cut may promote.
	if _, err = d.Promote(ctx, ns, revoked.Revision); !errors.Is(err, ErrNotStandby) {
		t.Fatalf("unnominated standby: %v", err)
	}
	if _, err = c.Promote(ctx, ns, pb.Revision); !errors.Is(err, ErrPlacementConflict) {
		t.Fatalf("stale revision: %v", err)
	}
	var pc Placement
	retry("promote", func() (err error) { pc, err = c.Promote(ctx, ns, revoked.Revision); return err })
	if g := pc.Grant; pc.Owner != "other" || g == nil || g.Source != "replica" || g.Cut != revoked.FenceToken || g.Revision <= revoked.Revision ||
		g.History == cut.HistoryID || pc.OwnershipEpoch != revoked.OwnershipEpoch || !slices.Equal(pc.Replicas, []string{"fourth"}) {
		t.Fatal(pc)
	}
	if _, err = c.Promote(ctx, ns, pc.Revision); !errors.Is(err, ErrNotPromotable) {
		t.Fatalf("promoted an active owner: %v", err)
	}

	// 5. The stale commit stays on the abandoned history.
	w5 := write(c, "w5")
	if w5.Sequence != w4.Sequence+1 {
		t.Fatalf("successor sequence %d after %d", w5.Sequence, w4.Sequence)
	}
	applied(d, w5.CommitToken)
	// The change sequence continues across both transfers and never
	// carries the stale commit.
	changes.until(ctx, changes.has("w5", string(testWrite().Mutations[0].Value)))
	for _, key := range []string{"w1", "w2", "w3", "w4"} {
		if _, ok := changes.records[key]; !ok {
			t.Fatalf("change stream missed %s: %v", key, changes.records)
		}
	}
	if _, ok := changes.records["stale"]; ok || changes.resets != 1 {
		t.Fatalf("change stream contaminated or reset: %v %d", changes.records, changes.resets)
	}
	for _, r := range []*Runtime{c, d} {
		if found(r, "stale", w5.CommitToken) || !found(r, "w4", w5.CommitToken) || !found(r, "w5", w5.CommitToken) {
			t.Fatal("successor lineage contaminated or incomplete")
		}
	}
	old := testWrite()
	old.RequestID, old.OwnershipEpoch = "old-epoch", pb.OwnershipEpoch
	if _, err = c.Write(ctx, old); !errors.Is(err, ErrOwnershipEpoch) {
		t.Fatalf("revoked epoch accepted: %v", err)
	}
	base, err := namespacePath(b.dir, ns, false)
	checkNative(t, err)
	path, err := b.controller.promotedPath(pb, base)
	checkNative(t, err)
	checkNative(t, b.Close())
	db, err := zova.OpenWithOptions(path, zova.OpenOptions{ReadOnly: true})
	checkNative(t, err)
	kept := queryInt(t, db, "SELECT count(*) FROM jlite_records WHERE key='stale'")
	checkNative(t, db.Close())
	if kept != 1 {
		t.Fatal("stale commit not retained locally")
	}

	// 6. Both retired owners stay out after restart.
	b = managedOpen(t, dirs["replica"], lineageConfig("replica"), o)
	checkNative(t, a.Close())
	a = managedOpen(t, dirs["owner"], lineageConfig("owner"), o)
	for _, r := range []*Runtime{a, b} {
		if _, err = r.node(ns); !errors.Is(err, ErrNotAssigned) {
			t.Fatalf("retired owner hosts: %v", err)
		}
	}
	w6 := write(c, "w6")
	applied(d, w6.CommitToken)

	// 7. The revoked owner rejoins as a new standby of the current lineage.
	// Its copy, with the stale commit, moves aside and is never served.
	rel, err := filepath.Rel(filepath.Join(b.dir, "namespaces", ns), path)
	checkNative(t, err)
	pc, err = c.Placement(ctx, ns)
	checkNative(t, err)
	_, err = c.AddStandby(ctx, ns, "replica", pc.Revision)
	checkNative(t, err)
	w7 := write(c, "w7")
	applied(b, w7.CommitToken)
	if found(b, "stale", w7.CommitToken) || !found(b, "w4", w7.CommitToken) || !found(b, "w7", w7.CommitToken) {
		t.Fatal("rejoined standby contaminated or incomplete")
	}
	retired, err := filepath.Glob(filepath.Join(b.dir, "retired", ns+".*", rel))
	if err != nil || len(retired) != 1 {
		t.Fatalf("retired copy: %v %v", retired, err)
	}
	db, err = zova.OpenWithOptions(retired[0], zova.OpenOptions{ReadOnly: true})
	checkNative(t, err)
	kept = queryInt(t, db, "SELECT count(*) FROM jlite_records WHERE key='stale'")
	checkNative(t, db.Close())
	if kept != 1 {
		t.Fatal("stale commit not kept in the retired copy")
	}
}
