package cluster

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"jlite"
	"jlite/internal/testkit"
)

const createdName = "notes"

func createdAssignment(owner string, replicas ...string) jlite.Assignment {
	s := testkit.SchemaConfig().Namespaces[0]
	return jlite.Assignment{Namespace: createdName, Owner: owner, Replicas: replicas, Stores: s.Stores, Tables: s.Tables}
}

func createdWrite(id string) jlite.WriteRequest {
	req := policyWrite(id)
	req.Namespace = createdName
	return req
}

// eventually retries f until it succeeds or ctx ends.
func eventually(t *testing.T, ctx context.Context, what string, f func() error) {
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

// A namespace that no seed file names is served by every node, including one
// that was offline when it was created, and survives a restart of them all.
func TestCreateNamespace(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	dirs := map[string]string{"owner": t.TempDir(), "replica": t.TempDir(), "other": t.TempDir()}
	open := func(node string) *Runtime { return managedOpen(t, dirs[node], managedConfig(node), o) }
	owner, replica, other := open("owner"), open("replica"), open("other")
	if _, err := other.Write(ctx, createdWrite("early")); !errors.Is(err, jlite.ErrUnknownNamespace) {
		t.Fatalf("write before the create: %v", err)
	}
	if _, err := other.Placement(ctx, createdName); !errors.Is(err, jlite.ErrUnknownNamespace) {
		t.Fatalf("placement before the create: %v", err)
	}
	testkit.Check(t, replica.Close())

	a := createdAssignment("owner", "replica")
	a.Policy = jlite.NamespacePolicy{Read: "at_least"}
	refused := map[string]struct {
		node *Runtime
		edit func(*jlite.Assignment)
		want error
	}{
		"another owner":   {other, func(*jlite.Assignment) {}, jlite.ErrNotOwner},
		"seed name":       {owner, func(a *jlite.Assignment) { a.Namespace = testkit.Write().Namespace }, jlite.ErrInvalidConfig},
		"unsafe name":     {owner, func(a *jlite.Assignment) { a.Namespace = "a.b" }, jlite.ErrInvalidConfig},
		"unknown replica": {owner, func(a *jlite.Assignment) { a.Replicas = []string{"stranger"} }, jlite.ErrInvalidConfig},
		"missing backup":  {owner, func(a *jlite.Assignment) { a.Restore = filepath.Join(t.TempDir(), "none.zova") }, os.ErrNotExist},
	}
	for name, tc := range refused {
		bad := a
		tc.edit(&bad)
		if _, err := tc.node.CreateNamespace(ctx, bad); !errors.Is(err, tc.want) {
			t.Fatalf("%s: %v, want %v", name, err, tc.want)
		}
	}
	if _, err := other.Placement(ctx, createdName); !errors.Is(err, jlite.ErrUnknownNamespace) {
		t.Fatalf("a refused create left a record: %v", err)
	}

	p, err := owner.CreateNamespace(ctx, a)
	testkit.Check(t, err)
	if p.Owner != "owner" || p.Revision == 0 || !slices.Equal(p.Replicas, a.Replicas) || p.Policy != a.Policy.Normalized() {
		t.Fatalf("created %+v", p)
	}
	// The call returns once the owner serves the namespace; any node routes to it.
	first, err := other.Write(ctx, createdWrite("first"))
	testkit.Check(t, err)
	// Repeating the call reports the namespace; another definition conflicts.
	if again, err := owner.CreateNamespace(ctx, a); err != nil || !reflect.DeepEqual(again, p) {
		t.Fatalf("repeated create: %+v %v", again, err)
	}
	wider := a
	wider.Tables = nil
	if got, err := owner.CreateNamespace(ctx, wider); !errors.Is(err, jlite.ErrPlacementConflict) || got.Revision != p.Revision {
		t.Fatalf("conflicting create: %+v %v", got, err)
	}

	replica = open("replica")
	eventually(t, ctx, "replica applies", func() error { return replica.WaitApplied(ctx, createdName, first.CommitToken) })
	read := func(r *Runtime) error {
		got, err := r.Read(ctx, jlite.ReadRequest{Namespace: createdName, Key: "first", CommitToken: first.CommitToken})
		if err == nil && !got.Found {
			err = errors.New("not found")
		}
		return err
	}
	for _, r := range []*Runtime{owner, replica, other} {
		testkit.Check(t, read(r))
	}
	backup, err := owner.Backup(ctx, createdName, filepath.Join(t.TempDir(), "notes.zova"))
	if err != nil || len(backup.Stores) != len(a.Stores) {
		t.Fatalf("backup %+v %v", backup, err)
	}
	p, err = owner.ChangePolicy(ctx, createdName, jlite.NamespacePolicy{}, p.Revision)
	testkit.Check(t, err)

	for _, r := range []*Runtime{owner, replica, other} {
		testkit.Check(t, r.Close())
	}
	other, replica, owner = open("other"), open("replica"), open("owner")
	want := []string{testkit.Write().Namespace, createdName}
	for _, r := range []*Runtime{owner, replica} {
		eventually(t, ctx, "hosted after the restart", func() error {
			if got := r.Namespaces(); !slices.Equal(got, want) {
				return errors.New("hosted: " + r.cfg.NodeID)
			}
			_, err := r.node(createdName)
			return err
		})
	}
	for _, r := range []*Runtime{owner, replica, other} {
		if now, err := r.Placement(ctx, createdName); err != nil || !reflect.DeepEqual(now, p) {
			t.Fatalf("placement after the restart: %+v %v", now, err)
		}
		testkit.Check(t, read(r))
	}
	_, err = other.Write(ctx, createdWrite("second"))
	testkit.Check(t, err)

	static, err := OpenRuntime(t.TempDir(), testkit.LocalConfig(), DefaultNodeOptions())
	testkit.Check(t, err)
	defer static.Close()
	if _, err = static.CreateNamespace(ctx, a); !errors.Is(err, jlite.ErrStaticPlacement) {
		t.Fatalf("static: %v", err)
	}
}

// The broker must already permit the namespace's subjects. Without the
// record's, the call fails and leaves no namespace.
func TestCreateNamespaceDenied(t *testing.T) {
	deny := &server.Permissions{Publish: &server.SubjectPermission{Deny: []string{placementSubject(createdName)}}}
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
	r := managedOpen(t, t.TempDir(), managedConfig("owner"), o)
	if p, err := r.CreateNamespace(t.Context(), createdAssignment("owner")); err == nil || p.Revision != 0 {
		t.Fatalf("denied create: %+v %v", p, err)
	}
	if _, err = r.Placement(t.Context(), createdName); !errors.Is(err, jlite.ErrUnknownNamespace) {
		t.Fatalf("placement: %v", err)
	}
}

// Of two owners creating one name at once, one gets it and the other learns who.
func TestCreateNamespaceRace(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	nodes := []*Runtime{managedOpen(t, t.TempDir(), managedConfig("owner"), o), managedOpen(t, t.TempDir(), managedConfig("other"), o)}
	type outcome struct {
		p   jlite.Placement
		err error
	}
	results := make([]chan outcome, len(nodes))
	start := make(chan struct{})
	for i, r := range nodes {
		results[i] = make(chan outcome, 1)
		go func() {
			<-start
			p, err := r.CreateNamespace(ctx, createdAssignment(r.cfg.NodeID))
			results[i] <- outcome{p, err}
		}()
	}
	close(start)
	a, b := <-results[0], <-results[1]
	winner, loser := nodes[0], nodes[1]
	if a.err != nil {
		a, b, winner, loser = b, a, loser, winner
	}
	if a.err != nil || !errors.Is(b.err, jlite.ErrPlacementConflict) || a.p.Owner != winner.cfg.NodeID || !reflect.DeepEqual(a.p, b.p) {
		t.Fatalf("race: %+v %v; %+v %v", a.p, a.err, b.p, b.err)
	}
	_, err := loser.Write(ctx, createdWrite("routed"))
	testkit.Check(t, err)
	if s, err := winner.Status(createdName); err != nil || s.LocalSequence != 1 {
		t.Fatalf("winner %+v %v", s, err)
	}
	if slices.Contains(loser.Namespaces(), createdName) {
		t.Fatal("the loser hosts the namespace")
	}
}

// An owner that dies after the record and before the files creates them,
// here from a backup, when it starts again.
func TestCreateNamespaceInterrupted(t *testing.T) {
	if dir := os.Getenv("JLITE_CREATE_DIR"); dir != "" {
		o := DefaultNodeOptions()
		o.Broker.URL, o.Broker.Username, o.Broker.Password = os.Getenv("JLITE_CREATE_URL"), "test", "password"
		r := managedOpen(t, dir, managedConfig("owner"), o)
		r.reconcile.Lock()
		s, err := r.control(t.Context(), false)
		testkit.Check(t, err)
		testkit.Check(t, r.controller.setRestore(createdName, os.Getenv("JLITE_CREATE_BACKUP")))
		c := r.cfg
		c.Namespaces = []jlite.Assignment{createdAssignment("owner")}
		_, err = r.storePlacement(t.Context(), s, r.newPlacement(c.Normalized().Namespaces[0]))
		testkit.Check(t, err)
		os.Exit(27)
	}
	backup, object, last := backupSource(t)
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCreateNamespaceInterrupted$", "-test.timeout=20s")
	cmd.Env = append(os.Environ(), "JLITE_CREATE_DIR="+dir, "JLITE_CREATE_URL="+o.Broker.URL, "JLITE_CREATE_BACKUP="+backup)
	out, err := cmd.CombinedOutput()
	if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 27 {
		t.Fatalf("child: %s %v", out, err)
	}
	if _, err = os.Stat(filepath.Join(dir, "namespaces", createdName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the child created files: %v", err)
	}
	r := managedOpen(t, dir, managedConfig("owner"), o)
	if s, err := r.Status(createdName); err != nil || s.LocalSequence != last.Sequence || s.SchemaVersion != 1 {
		t.Fatalf("resumed %+v %v", s, err)
	}
	got, err := r.Get(jlite.ReadRequest{Namespace: createdName, Store: "media", Object: object, Length: 16})
	if err != nil || string(got.Value) != "photo" {
		t.Fatalf("restored object %+v %v", got, err)
	}
	// The interrupted caller's retry succeeds; another backup is a conflict.
	a := createdAssignment("owner")
	a.Restore = backup
	_, err = r.CreateNamespace(t.Context(), a)
	testkit.Check(t, err)
	a.Restore = ""
	if _, err = r.CreateNamespace(t.Context(), a); !errors.Is(err, jlite.ErrPlacementConflict) {
		t.Fatalf("retry without the backup: %v", err)
	}
}

// A created namespace takes part in transactions with a seed namespace, and
// its tracked changes keep flowing through an automatic failover.
func TestCreatedNamespaceFailover(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, managedConfig("owner"))
	txWorkerOff = false
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	isolated, isolate := partitionBroker(t, o)
	auto := o
	auto.FailoverAfter = time.Second
	seedOwner := managedOpen(t, t.TempDir(), managedConfig("owner"), o)
	standby := managedOpen(t, t.TempDir(), managedConfig("replica"), auto)
	creator := managedOpen(t, t.TempDir(), managedConfig("other"), isolated)
	a := createdAssignment("other", "replica")
	a.Tracking = []jlite.TrackingSpec{{}}
	p, err := creator.CreateNamespace(ctx, a)
	testkit.Check(t, err)

	testkit.Check(t, seedOwner.ProvisionChanges(ctx, jlite.ChangeStreamOptions{}))
	sub, err := seedOwner.Subscribe(ctx, jlite.SubscribeOptions{Namespace: createdName, Name: "mirror"})
	testkit.Check(t, err)
	m := mirror(t, sub)
	m.until(ctx, func() bool { return m.resets == 1 })
	if _, err = seedOwner.Subscribe(ctx, jlite.SubscribeOptions{Namespace: "missing", Name: "mirror"}); !errors.Is(err, jlite.ErrUnknownNamespace) {
		t.Fatalf("subscription to an unknown namespace: %v", err)
	}

	testkit.Check(t, seedOwner.ProvisionTransactions(ctx))
	eventually(t, ctx, "transaction", func() error {
		tx := jlite.TransactionRequest{ID: jlite.NewTransactionID()}
		for _, ns := range []string{testkit.Write().Namespace, createdName} {
			tx.Writes = append(tx.Writes, jlite.TransactionWrite{Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.Put, Key: "tx", Value: []byte("1")}}})
		}
		result, err := seedOwner.Transact(ctx, tx)
		if err == nil && result.Decision == txCommit {
			awaitComplete(t, seedOwner, tx.ID)
		}
		return err
	})
	m.until(ctx, m.has("tx", "1"))

	eventually(t, ctx, "nominate", func() (err error) {
		if p, err = creator.Placement(ctx, createdName); err == nil {
			p, err = creator.NominateStandby(ctx, createdName, "replica", p.Revision)
		}
		return err
	})
	isolate()
	eventually(t, ctx, "failover", func() error {
		p, err := seedOwner.Placement(ctx, createdName)
		if err == nil && (p.Owner != "replica" || fenced(p)) {
			err = jlite.ErrPlacementConflict
		}
		return err
	})
	eventually(t, ctx, "write after the failover", func() error {
		_, err := seedOwner.Write(ctx, createdWrite("after"))
		return err
	})
	m.owner = standby
	m.until(ctx, m.has("after", string(testkit.Write().Mutations[0].Value)))
}
