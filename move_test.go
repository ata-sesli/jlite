package jlite

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

// moveConfig places a second namespace on the same owner and standby.
func moveConfig(node string) Config {
	cfg := managedConfig(node)
	cfg.Namespaces = append(cfg.Namespaces, Assignment{Namespace: "project:beta", Owner: "owner", Replicas: []string{"replica"}})
	return cfg.normalized()
}

func TestNamespaceMove(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, moveConfig("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	adir := t.TempDir()
	a := managedOpen(t, adir, moveConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), moveConfig("replica"), o)
	moved := testWrite().Namespace
	put := func(ns, id string) WriteRequest {
		return WriteRequest{RequestID: id, Namespace: ns, Mutations: []Mutation{{Operation: Put, Key: id, Value: []byte(id)}}}
	}
	sendWrite(t, ctx, a, put("project:beta", "beta-1"))
	mark := sendWrite(t, ctx, a, put(moved, "before"))
	cut, err := decodeToken(mark.CommitToken)
	checkNative(t, err)
	awaitReplication(t, a, func(s NodeStatus) bool { return len(s.Standbys) == 1 && s.Standbys[0].Applied >= cut.K })
	p, err := a.Placement(ctx, moved)
	checkNative(t, err)
	p, err = a.NominateStandby(ctx, moved, "replica", p.Revision)
	checkNative(t, err)
	if _, err = a.Switchover(ctx, moved, "replica", p.Revision); !errors.Is(err, ErrDrainRequired) {
		t.Fatalf("switchover before a drain: %v", err)
	}
	if err = b.DrainNamespace(ctx, moved); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("standby drain: %v", err)
	}
	checkNative(t, a.DrainNamespace(ctx, moved))
	if _, err = a.Write(ctx, put(moved, "drained")); !errors.Is(err, ErrDraining) {
		t.Fatalf("write to a drained namespace: %v", err)
	}
	if _, err = a.WithdrawStandby(ctx, moved, "replica", p.Revision); !errors.Is(err, ErrDraining) {
		t.Fatalf("membership change on a drained namespace: %v", err)
	}
	// The other namespace keeps serving and takes no part in the move.
	sendWrite(t, ctx, a, put("project:beta", "beta-2"))
	if s, err := a.Status("project:beta"); err != nil || s.Draining {
		t.Fatalf("other namespace drained: %+v %v", s, err)
	}
	if _, err = a.Switchover(ctx, "project:beta", "replica", p.Revision); !errors.Is(err, ErrDrainRequired) {
		t.Fatalf("switchover of an undrained namespace: %v", err)
	}
	awaitReplication(t, a, func(s NodeStatus) bool {
		return s.Draining && s.Published > 0 && len(s.Standbys) == 1 && s.Standbys[0].Applied >= s.Published
	})
	for {
		if _, err = a.Switchover(ctx, moved, "replica", p.Revision); !errors.Is(err, ErrStandbyBehind) || ctx.Err() != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	checkNative(t, err)
	// The successor owns the namespace; the old owner forwards to it.
	sendWrite(t, ctx, b, put(moved, "after"))
	sendWrite(t, ctx, a, put(moved, "forwarded"))
	got, err := b.Read(ctx, ReadRequest{Namespace: moved, Key: "forwarded"})
	if err != nil || string(got.Value) != "forwarded" {
		t.Fatalf("forwarded write: %+v %v", got, err)
	}
	sendWrite(t, ctx, a, put("project:beta", "beta-3"))
	if s, err := a.Status("project:beta"); err != nil || s.Draining || s.LocalSequence != 3 {
		t.Fatalf("other namespace after the move: %+v %v", s, err)
	}

	// The retired owner rejoins as a new standby: its old copy moves aside
	// and it bootstraps from the successor's history.
	pb, err := b.Placement(ctx, moved)
	checkNative(t, err)
	pb, err = b.AddStandby(ctx, moved, "owner", pb.Revision)
	checkNative(t, err)
	mark = sendWrite(t, ctx, b, put(moved, "rejoined"))
	cut, err = decodeToken(mark.CommitToken)
	checkNative(t, err)
	for {
		s, err := a.Status(moved)
		if err == nil && s.Role == "standby" && s.Applied >= cut.K && s.AssignmentRevision == pb.Revision {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("rejoin: %+v %v", s, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	got, err = a.Read(ctx, ReadRequest{Namespace: moved, Key: "after", MinSequence: 1})
	if err != nil || string(got.Value) != "after" {
		t.Fatalf("rejoined standby read: %+v %v", got, err)
	}
	retired, err := filepath.Glob(filepath.Join(adir, "retired", moved+".*", "main.zova"))
	if err != nil || len(retired) != 1 {
		t.Fatalf("retired copy: %v %v", retired, err)
	}
	if m, err := a.Metrics(); err != nil || m.Ownership.Switchovers != 1 || m.Ownership.Rejoins != 1 || m.Bootstrap.Completed != 1 {
		t.Fatalf("old owner metrics: %+v %v", m.Ownership, err)
	}
	if m, err := b.Metrics(); err != nil || m.Ownership.Promotions != 1 || m.Ownership.Promotion.Count != 1 {
		t.Fatalf("successor metrics: %+v %v", m.Ownership, err)
	}

	// The namespace moves back to it.
	awaitStandby := func() {
		for {
			s, err := b.Status(moved)
			checkNative(t, err)
			if s.Draining && s.Published > 0 && len(s.Standbys) == 1 && s.Standbys[0].Applied >= s.Published {
				return
			}
			if ctx.Err() != nil {
				t.Fatalf("standby behind: %+v", s)
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	for {
		s, err := b.Status(moved)
		checkNative(t, err)
		if len(s.Standbys) == 1 && s.Standbys[0].NodeID == "owner" && s.Standbys[0].Applied >= cut.K {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("successor's report of the rejoined standby: %+v", s)
		}
		time.Sleep(25 * time.Millisecond)
	}
	pb, err = b.NominateStandby(ctx, moved, "owner", pb.Revision)
	checkNative(t, err)
	checkNative(t, b.DrainNamespace(ctx, moved))
	awaitStandby()
	for {
		if _, err = b.Switchover(ctx, moved, "owner", pb.Revision); !errors.Is(err, ErrStandbyBehind) || ctx.Err() != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	checkNative(t, err)
	sendWrite(t, ctx, a, put(moved, "back"))
	for _, key := range []string{"before", "after", "rejoined", "back"} {
		got, err := a.Read(ctx, ReadRequest{Namespace: moved, Key: key})
		if err != nil || string(got.Value) != key {
			t.Fatalf("%s after moving back: %+v %v", key, got, err)
		}
	}
	if s, err := a.Status(moved); err != nil || s.Role != "owner" {
		t.Fatalf("owner after moving back: %+v %v", s, err)
	}
}
