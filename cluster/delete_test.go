package cluster

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
)

func streamNames(t *testing.T, r *Runtime) []string {
	t.Helper()
	js, err := r.controlBroker(t.Context())
	testkit.Check(t, err)
	list := js.StreamNames(t.Context())
	var names []string
	for name := range list.Name() {
		names = append(names, name)
	}
	testkit.Check(t, list.Err())
	slices.Sort(names)
	return names
}

// setAside reports whether dir holds no live copy of a namespace, and how
// many retired ones.
func setAside(t *testing.T, dir, namespace string) (gone bool, retired int) {
	t.Helper()
	_, err := os.Stat(filepath.Join(dir, "namespaces", namespace))
	copies, e := filepath.Glob(filepath.Join(dir, "retired", namespace+".*"))
	testkit.Check(t, e)
	for _, c := range copies {
		// A standby keeps its database in a subdirectory.
		found := false
		testkit.Check(t, filepath.WalkDir(c, func(_ string, e fs.DirEntry, err error) error {
			found = found || err == nil && e.Name() == "main.zova"
			return err
		}))
		if found {
			retired++
		}
	}
	return errors.Is(err, os.ErrNotExist), retired
}

func checkSetAside(t *testing.T, dir, namespace string) {
	t.Helper()
	if gone, retired := setAside(t, dir, namespace); !gone || retired != 1 {
		t.Fatalf("%s: live copy gone %v, retired copies %d", dir, gone, retired)
	}
}

// Under writes, and with a standby offline, one namespace is deleted while
// another keeps serving. Every node then refuses the deleted one, also after
// it restarts, and its name stays taken.
func TestDeleteNamespace(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	dirs := map[string]string{"owner": t.TempDir(), "replica": t.TempDir(), "other": t.TempDir()}
	open := func(node string) *Runtime { return managedOpen(t, dirs[node], managedConfig(node), o) }
	owner, replica, other := open("owner"), open("replica"), open("other")
	ns := testkit.Write().Namespace
	w, err := owner.Write(ctx, policyWrite("warm"))
	testkit.Check(t, err)
	eventually(t, ctx, "seed standby", func() error { return replica.WaitApplied(ctx, ns, w.CommitToken) })
	testkit.Check(t, owner.ProvisionChanges(ctx, jlite.ChangeStreamOptions{}))
	streams := streamNames(t, owner)

	a := createdAssignment("owner", "replica")
	a.Tracking = []jlite.TrackingSpec{{}}
	p, err := owner.CreateNamespace(ctx, a)
	testkit.Check(t, err)
	w, err = other.Write(ctx, createdWrite("first"))
	testkit.Check(t, err)
	eventually(t, ctx, "created standby", func() error { return replica.WaitApplied(ctx, createdName, w.CommitToken) })
	if len(streamNames(t, owner)) <= len(streams) {
		t.Fatal("the created namespace has no streams")
	}
	sub, err := other.Subscribe(ctx, jlite.SubscribeOptions{Namespace: createdName, Name: "mirror"})
	testkit.Check(t, err)
	batch, err := sub.Next(ctx)
	testkit.Check(t, err)

	if _, err = other.DeleteNamespace(ctx, createdName, p.Revision); !errors.Is(err, jlite.ErrNotOwner) {
		t.Fatalf("delete on another node: %v", err)
	}
	if _, err = owner.DeleteNamespace(ctx, createdName, p.Revision-1); !errors.Is(err, jlite.ErrPlacementConflict) {
		t.Fatalf("delete at an old revision: %v", err)
	}
	if _, err = owner.DeleteNamespace(ctx, "missing", 1); !errors.Is(err, jlite.ErrUnknownNamespace) {
		t.Fatalf("delete of no namespace: %v", err)
	}
	// Refused deletes change nothing.
	_, err = other.Write(ctx, createdWrite("second"))
	testkit.Check(t, err)

	testkit.Check(t, replica.Close())
	stop := make(chan struct{})
	reports := make(chan error, 3)
	for i, r := range []*Runtime{owner, other} {
		go func() {
			for n := 0; ; n++ {
				if _, err := r.Write(ctx, createdWrite(fmt.Sprintf("writer-%d-%d", i, n))); errors.Is(err, jlite.ErrNamespaceDeleted) || ctx.Err() != nil {
					reports <- ctx.Err()
					return
				}
			}
		}()
	}
	go func() {
		for n := 0; ; n++ {
			select {
			case <-stop:
				reports <- nil
				return
			default:
			}
			if _, err := other.Write(ctx, policyWrite(fmt.Sprintf("neighbour-%d", n))); err != nil {
				reports <- fmt.Errorf("another namespace: %w", err)
				return
			}
		}
	}()
	time.Sleep(200 * time.Millisecond)
	deleted, err := owner.DeleteNamespace(ctx, createdName, p.Revision)
	if err != nil || !deleted.Deleted || deleted.Revision <= p.Revision {
		t.Fatalf("delete: %+v %v", deleted, err)
	}
	time.Sleep(200 * time.Millisecond)
	close(stop)
	for range 3 {
		testkit.Check(t, <-reports)
	}

	refuses := func(r *Runtime) {
		t.Helper()
		_, write := r.Write(ctx, createdWrite("late"))
		_, read := r.Read(ctx, jlite.ReadRequest{Namespace: createdName, Key: "first"})
		_, policy := r.ChangePolicy(ctx, createdName, jlite.NamespacePolicy{}, deleted.Revision)
		_, revoke := r.RevokeOwner(ctx, createdName, deleted.Revision)
		held, create := r.CreateNamespace(ctx, createdAssignment(r.cfg.NodeID))
		for what, err := range map[string]error{"write": write, "read": read, "policy": policy, "revoke": revoke, "create": create} {
			if !errors.Is(err, jlite.ErrNamespaceDeleted) {
				t.Fatalf("%s on %s: %v", what, r.cfg.NodeID, err)
			}
		}
		if !reflect.DeepEqual(held, deleted) {
			t.Fatalf("placement holding the name: %+v", held)
		}
		if slices.Contains(r.Namespaces(), createdName) {
			t.Fatalf("%s hosts a deleted namespace", r.cfg.NodeID)
		}
		// Repeating the delete reports the record.
		if again, err := r.DeleteNamespace(ctx, createdName, p.Revision); err != nil || !reflect.DeepEqual(again, deleted) {
			t.Fatalf("repeated delete: %+v %v", again, err)
		}
	}
	refuses(owner)
	refuses(other)
	checkSetAside(t, dirs["owner"], createdName)
	if left := streamNames(t, owner); !slices.Equal(left, streams) {
		t.Fatalf("streams %v, want %v", left, streams)
	}
	// Published changes stay readable until the change stream discards them.
	testkit.Check(t, sub.Ack(ctx, batch))
	sub, err = other.Subscribe(ctx, jlite.SubscribeOptions{Namespace: createdName, Name: "mirror"})
	testkit.Check(t, err)
	if next, err := sub.Next(ctx); err != nil || next.Previous != batch.Sequence {
		t.Fatalf("published change after the delete: %+v %v", next, err)
	}

	replica = open("replica")
	refuses(replica)
	checkSetAside(t, dirs["replica"], createdName)
	eventually(t, ctx, "seed standby again", func() error { _, err := replica.node(ns); return err })

	// A seed namespace can go too, also once it is drained; the seed does not
	// bring it back.
	testkit.Check(t, owner.DrainNamespace(ctx, ns))
	seed, err := owner.Placement(ctx, ns)
	testkit.Check(t, err)
	_, err = owner.DeleteNamespace(ctx, ns, seed.Revision)
	testkit.Check(t, err)
	for _, r := range []*Runtime{owner, replica, other} {
		testkit.Check(t, r.Close())
	}
	for _, node := range []string{"other", "replica", "owner"} {
		r := open(node)
		refuses(r)
		if _, err = r.Write(ctx, policyWrite("late")); !errors.Is(err, jlite.ErrNamespaceDeleted) {
			t.Fatalf("write to the seed namespace on %s: %v", node, err)
		}
		if got := r.Namespaces(); len(got) != 0 {
			t.Fatalf("%s hosts %v", node, got)
		}
		if node != "other" {
			checkSetAside(t, dirs[node], ns)
			checkSetAside(t, dirs[node], createdName)
		}
	}
}

// An owner that dies after any step of a delete finishes it when it starts.
func TestDeleteNamespaceInterrupted(t *testing.T) {
	if dir := os.Getenv("JLITE_DELETE_DIR"); dir != "" {
		steps, err := strconv.Atoi(os.Getenv("JLITE_DELETE_STEPS"))
		testkit.Check(t, err)
		o := DefaultNodeOptions()
		o.Broker.URL, o.Broker.Username, o.Broker.Password = os.Getenv("JLITE_DELETE_URL"), "test", "password"
		r := managedOpen(t, dir, managedConfig("owner"), o)
		_, err = r.Write(t.Context(), createdWrite("last"))
		testkit.Check(t, err)
		r.reconcile.Lock()
		s, err := r.control(t.Context(), false)
		testkit.Check(t, err)
		p, err := r.fetchPlacement(t.Context(), s, createdName)
		testkit.Check(t, err)
		history, err := r.controller.ownedHistory(createdName, "owner")
		testkit.Check(t, err)
		if history == "" {
			t.Fatal("no history")
		}
		p.Deleted = true
		_, err = r.storePlacement(t.Context(), s, p)
		testkit.Check(t, err)
		if steps > 0 {
			testkit.Check(t, r.detach(createdName))
			testkit.Check(t, r.retireFiles(createdName))
		}
		if steps > 1 {
			js, err := r.controlBroker(t.Context())
			testkit.Check(t, err)
			if !dropHistory(t.Context(), js, createdName, history) {
				t.Fatal("streams remain")
			}
		}
		os.Exit(27)
	}
	for steps, name := range []string{"record", "files", "streams"} {
		t.Run(name, func(t *testing.T) {
			o, _ := recoveryCluster(t)
			o.RefreshBytes = 0
			dir := t.TempDir()
			r := managedOpen(t, dir, managedConfig("owner"), o)
			_, err := r.Write(t.Context(), policyWrite("warm"))
			testkit.Check(t, err)
			streams := streamNames(t, r)
			_, err = r.CreateNamespace(t.Context(), createdAssignment("owner"))
			testkit.Check(t, err)
			testkit.Check(t, r.Close())
			cmd := exec.Command(os.Args[0], "-test.run=^TestDeleteNamespaceInterrupted$", "-test.timeout=20s")
			cmd.Env = append(os.Environ(), "JLITE_DELETE_DIR="+dir, "JLITE_DELETE_URL="+o.Broker.URL, "JLITE_DELETE_STEPS="+strconv.Itoa(steps))
			out, err := cmd.CombinedOutput()
			if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 27 {
				t.Fatalf("child: %s %v", out, err)
			}
			r = managedOpen(t, dir, managedConfig("owner"), o)
			if _, err = r.Write(t.Context(), createdWrite("late")); !errors.Is(err, jlite.ErrNamespaceDeleted) {
				t.Fatalf("write after the restart: %v", err)
			}
			checkSetAside(t, dir, createdName)
			if left := streamNames(t, r); !slices.Equal(left, streams) {
				t.Fatalf("streams %v, want %v", left, streams)
			}
			if history, err := r.controller.ownedHistory(createdName, "owner"); err != nil || history != "" {
				t.Fatalf("local history %q %v", history, err)
			}
			_, err = r.Write(t.Context(), policyWrite("neighbour"))
			testkit.Check(t, err)
		})
	}
}

// A broker that forbids deleting the streams does not bring the namespace
// back, or keep the node from starting.
func TestDeleteNamespaceDenied(t *testing.T) {
	deny := &server.Permissions{Publish: &server.SubjectPermission{Deny: []string{"$JS.API.STREAM.DELETE.>"}}}
	s, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true,
		Users: []*server.User{{Username: "test", Password: "password", Permissions: deny}}})
	testkit.Check(t, err)
	go s.Start()
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	if !s.ReadyForConnections(5 * time.Second) {
		t.Fatal("broker startup")
	}
	o := DefaultNodeOptions()
	o.Broker.URL, o.Broker.Username, o.Broker.Password, o.Broker.RequestTimeout = s.ClientURL(), "test", "password", time.Second
	dir := t.TempDir()
	r := managedOpen(t, dir, managedConfig("owner"), o)
	p, err := r.CreateNamespace(t.Context(), createdAssignment("owner"))
	testkit.Check(t, err)
	if p, err = r.DeleteNamespace(t.Context(), createdName, p.Revision); !errors.Is(err, jlite.ErrNodeBlocked) || !p.Deleted {
		t.Fatalf("denied delete: %+v %v", p, err)
	}
	for range 2 {
		if _, err = r.Write(t.Context(), createdWrite("late")); !errors.Is(err, jlite.ErrNamespaceDeleted) {
			t.Fatalf("write: %v", err)
		}
		_, err = r.Write(t.Context(), policyWrite("neighbour"))
		testkit.Check(t, err)
		checkSetAside(t, dir, createdName)
		testkit.Check(t, r.Close())
		r = managedOpen(t, dir, managedConfig("owner"), o)
	}
}

// A prepared transaction keeps its namespaces. One that has not prepared
// aborts everywhere, and none can begin on a deleted namespace.
func TestDeleteNamespacePrepared(t *testing.T) {
	x := openFixed(t)
	ctx := t.Context()
	remove := func() error {
		p, err := x.a.Placement(ctx, "alpha")
		testkit.Check(t, err)
		_, err = x.a.DeleteNamespace(ctx, "alpha", p.Revision)
		return err
	}
	d, err := x.left.begin(ctx, newXID(), txBatch("one"))
	testkit.Check(t, err)
	x.prepare(t, d.key())
	if err = remove(); !errors.Is(err, engine.ErrTxHeld) {
		t.Fatalf("delete while a transaction holds the namespace: %v", err)
	}
	if done := txProgress(t, d.key(), x.left, x.right); done.Decision != txCommit {
		t.Fatalf("transaction after the refused delete: %+v", done)
	}
	txRead(t, x.left, "alpha", "one")

	d, err = x.left.begin(ctx, newXID(), txBatch("two"))
	testkit.Check(t, err)
	testkit.Check(t, remove())
	if done := txProgress(t, d.key(), x.left, x.right); done.Decision != txAbort {
		t.Fatalf("transaction on a deleted namespace: %+v", done)
	}
	txRead(t, x.right, "beta", "one")
	if _, err = x.right.begin(ctx, newXID(), txBatch("three")); !errors.Is(err, jlite.ErrNamespaceDeleted) {
		t.Fatalf("begin on a deleted namespace: %v", err)
	}
}

// A successor that deletes the namespace before it recorded its share of an
// inherited transaction still completes that transaction. The old owner,
// which holds it prepared, sets its copy aside.
func TestDeleteNamespaceInherited(t *testing.T) {
	x := openLostOwner(t)
	d := x.run(x.left, txBatch("value"), lostDecided)
	testkit.Check(t, x.a.Close())
	x.failover("replica")
	_, err := x.b.Write(x.ctx, lostOwnerWrite("alpha", "next"))
	testkit.Check(t, err)
	p, err := x.b.Placement(x.ctx, "alpha")
	testkit.Check(t, err)
	_, err = x.b.DeleteNamespace(x.ctx, "alpha", p.Revision)
	testkit.Check(t, err)
	x.start(x.b)
	x.start(x.c)
	if result := awaitComplete(t, x.c, d.key()); result.Decision != txCommit || result.Tokens["alpha"] != "" {
		t.Fatalf("inherited transaction %+v", result)
	}
	x.value(x.c, "beta", "value")
	x.a = managedOpen(t, x.ad, lostOwnerConfig("owner"), x.o)
	x.start(x.a)
	checkSetAside(t, x.ad, "alpha")
	awaitFree(t, x.a, "alpha")
}
