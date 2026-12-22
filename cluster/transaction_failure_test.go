package cluster

import (
	"context"
	"encoding/hex"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	nats "github.com/nats-io/nats.go"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
	"jlite/internal/transfer"
)

// Abrupt exit after the first yes and after commit, before any resolution.
// No deferred Close runs in either child.
func TestTransactionProcessRecovery(t *testing.T) {
	if stage := os.Getenv("JLITE_TX_STAGE"); stage != "" {
		// The child steps by hand; a worker would adopt and abort its work.
		txWorkerOff = true
		o := DefaultNodeOptions()
		o.Broker.URL, o.Broker.Username, o.Broker.Password = os.Getenv("JLITE_TX_URL"), "test", "password"
		site := txOpen(t, managedOpen(t, os.Getenv("JLITE_TX_DIR"), txConfig("owner"), o))
		key := os.Getenv("JLITE_TX_KEY")
		ctx := t.Context()
		if stage == "prepare" {
			var id zova.PreparedXID
			_, err := hex.Decode(id[:], []byte(key))
			testkit.Check(t, err)
			_, err = site.begin(ctx, id, txBatch("recovered"))
			testkit.Check(t, err)
			testkit.Check(t, site.step(ctx, key))
		} else {
			d, err := site.read(ctx, key)
			testkit.Check(t, err)
			_, err = site.takeover(ctx, key, d.revision)
			testkit.Check(t, err)
			testkit.Check(t, site.step(ctx, key))
		}
		os.Exit(37)
	}
	o, _ := txBrokers(t)
	dir := t.TempDir()
	owner := managedOpen(t, dir, txConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), txConfig("other"), o)
	provisionDecisions(t, b)
	right := txOpen(t, b)
	testkit.Check(t, owner.Close())
	key := txRecord{ID: newXID()}.key()
	child := func(stage string) {
		t.Helper()
		cmd := exec.Command(os.Args[0], "-test.run=^TestTransactionProcessRecovery$", "-test.timeout=25s")
		cmd.Env = append(os.Environ(), "JLITE_TX_STAGE="+stage, "JLITE_TX_DIR="+dir, "JLITE_TX_KEY="+key, "JLITE_TX_URL="+o.Broker.URL)
		out, err := cmd.CombinedOutput()
		if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 37 {
			t.Fatalf("child %s: %s %v", stage, out, err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	child("prepare")
	recovered(t, ctx, right)
	d, err := right.read(ctx, key)
	testkit.Check(t, err)
	if d.Decision != "" || d.Parts[0].PrepareToken == "" || d.Parts[1].PrepareToken == "" {
		t.Fatalf("votes lost: %+v", d)
	}
	child("decide")
	d, err = right.read(ctx, key)
	testkit.Check(t, err)
	if d.Decision != txCommit || d.Parts[0].Resolved {
		t.Fatal(d)
	}
	_, err = right.takeover(ctx, key, d.revision)
	testkit.Check(t, err)
	recovered(t, ctx, right)
	txRead(t, right, "beta", "recovered")
	left := txOpen(t, managedOpen(t, dir, txConfig("owner"), o))
	txRead(t, left, "alpha", "")
	running, stop := context.WithCancel(ctx)
	results := make(chan error, 2)
	go func() { results <- right.run(running) }()
	go func() { results <- left.run(running) }()
	for {
		d, err = right.read(ctx, key)
		testkit.Check(t, err)
		if d.Complete {
			break
		}
		select {
		case err := <-results:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	stop()
	for range 2 {
		if err = <-results; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
	recovered(t, ctx, left)
	recovered(t, ctx, right)
	txRead(t, left, "alpha", "recovered")
	for _, r := range []*Runtime{left.r, right.r} {
		for _, s := range r.Statuses() {
			if s.LocalSequence != 1 {
				t.Fatalf("replayed mutation: %+v", s)
			}
			testkit.Check(t, r.controller.requireFree(s.Namespace))
		}
	}
}

func TestTransactionCompetingDecisions(t *testing.T) {
	o, _ := txBrokers(t)
	a := managedOpen(t, t.TempDir(), txConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), txConfig("other"), o)
	provisionDecisions(t, a)
	left, right := txOpen(t, a), txOpen(t, b)
	ctx := t.Context()
	d, err := left.begin(ctx, newXID(), txBatch("winner"))
	testkit.Check(t, err)
	testkit.Check(t, left.step(ctx, d.key()))
	testkit.Check(t, right.step(ctx, d.key()))
	d, err = left.read(ctx, d.key())
	testkit.Check(t, err)
	start := make(chan struct{})
	results := make(chan error, 2)
	go func() { <-start; _, err := left.decide(ctx, d, txCommit); results <- err }()
	go func() { <-start; _, err := right.takeover(ctx, d.key(), d.revision); results <- err }()
	close(start)
	x, y := <-results, <-results
	if x != nil {
		x, y = y, x
	}
	if x != nil || !errors.Is(y, errTxConflict) {
		t.Fatalf("CAS results %v, %v", x, y)
	}
	current, err := right.read(ctx, d.key())
	testkit.Check(t, err)
	want := "winner"
	if current.Session == right.session {
		if current.Decision != "" {
			t.Fatal("decision changed on takeover")
		}
		_, err = right.decide(ctx, current, txAbort)
		testkit.Check(t, err)
		want = ""
	} else if current.Decision != txCommit {
		t.Fatal("missing winning commit")
	}
	if _, err = left.decide(ctx, d, txAbort); !errors.Is(err, errTxConflict) {
		t.Fatalf("late decision: %v", err)
	}
	txProgress(t, d.key(), left, right)
	txRead(t, left, "alpha", want)
	txRead(t, right, "beta", want)
}

// A participant aborts a transaction whose coordinator is gone and that
// nobody replaces. A coordinator that is only silent keeps it, and a
// recorded commit stands.
func TestTransactionLostCoordinator(t *testing.T) {
	for _, tc := range []struct {
		name            string
		decided, silent bool
		decision        string
	}{
		{"undecided", false, false, txAbort},
		{"committed", true, false, txCommit},
		{"silent", false, true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, _ := txBrokers(t)
			o.Broker.RequestTimeout = 2 * time.Second
			ad := t.TempDir()
			a := managedOpen(t, ad, txConfig("owner"), o)
			b := managedOpen(t, t.TempDir(), txConfig("other"), o)
			provisionDecisions(t, a)
			left, right := txOpen(t, a), txOpen(t, b)
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			defer cancel()
			d, err := left.begin(ctx, newXID(), txBatch("value"))
			testkit.Check(t, err)
			testkit.Check(t, right.step(ctx, d.key()))
			testkit.Check(t, left.step(ctx, d.key()))
			if tc.decided {
				testkit.Check(t, left.step(ctx, d.key()))
			}
			d, err = right.read(ctx, d.key())
			testkit.Check(t, err)
			if (d.Decision != "") != tc.decided || d.Parts[1].PrepareToken == "" {
				t.Fatalf("setup: %+v", d)
			}
			testkit.Check(t, a.Close())
			if tc.silent {
				nc, _, err := transfer.ConnectBroker(o.Broker, "_JLITE_REPLY.silent")
				testkit.Check(t, err)
				defer nc.Close()
				_, err = nc.Subscribe(rpcSubject("owner"), func(*nats.Msg) {})
				testkit.Check(t, err)
				testkit.Check(t, nc.Flush())
			}
			b.retries.Add(1)
			go b.runTransactions()
			if tc.silent {
				time.Sleep(3 * o.Broker.RequestTimeout)
				if d, err = right.read(ctx, d.key()); err != nil || d.Decision != "" || d.Coordinator != "owner" {
					t.Fatalf("silent coordinator replaced: %+v %v", d, err)
				}
				return
			}
			awaitFree(t, b, "beta")
			want := ""
			if tc.decision == txCommit {
				want = "value"
			}
			txRead(t, right, "beta", want)
			_, err = b.Write(ctx, lostOwnerWrite("beta", "next"))
			testkit.Check(t, err)

			// The coordinator returns, accepts the outcome and applies it.
			a = managedOpen(t, ad, txConfig("owner"), o)
			a.retries.Add(1)
			go a.runTransactions()
			if result := awaitComplete(t, a, d.key()); result.Decision != tc.decision {
				t.Fatalf("decision %q, want %q", result.Decision, tc.decision)
			}
			awaitFree(t, a, "alpha")
			if v, err := a.Get(jlite.ReadRequest{Namespace: "alpha", Key: "key"}); err != nil || string(v.Value) != want {
				t.Fatalf("alpha: %+v %v", v, err)
			}
		})
	}
}

func TestTransactionQuorumLoss(t *testing.T) {
	o, brokers := txBrokers(t)
	a := managedOpen(t, t.TempDir(), txConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), txConfig("other"), o)
	provisionDecisions(t, a)
	left, right := txOpen(t, a), txOpen(t, b)
	ctx := t.Context()
	d, err := left.begin(ctx, newXID(), txBatch("in doubt"))
	testkit.Check(t, err)
	testkit.Check(t, left.step(ctx, d.key()))
	testkit.Check(t, right.step(ctx, d.key()))
	d, err = left.read(ctx, d.key())
	testkit.Check(t, err)
	for _, s := range brokers[1:] {
		s.Shutdown()
		s.WaitForShutdown()
	}
	deadline, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if _, err = left.decide(deadline, d, txCommit); err == nil {
		t.Fatal("committed without quorum")
	}
	for _, s := range []*txSite{left, right} {
		bounded, stop := context.WithTimeout(ctx, time.Second)
		_ = s.step(bounded, d.key())
		stop()
		for _, ns := range s.r.Namespaces() {
			n, err := s.r.node(ns)
			testkit.Check(t, err)
			got, err := n.writer.DB().PreparedOutcome(d.ID)
			testkit.Check(t, err)
			if got != zova.PreparedOutcomePrepared {
				t.Fatalf("lost hold for %s: %v", ns, got)
			}
			if !errors.Is(s.r.controller.requireFree(ns), engine.ErrTxHeld) {
				t.Fatal("membership no longer pinned")
			}
		}
	}
}

func TestTransactionLineageAndStorage(t *testing.T) {
	o, _ := txBrokers(t)
	ctx := t.Context()
	a := managedOpen(t, t.TempDir(), txConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), txConfig("other"), o)
	provisionDecisions(t, a)
	left, right := txOpen(t, a), txOpen(t, b)
	d, err := left.begin(ctx, newXID(), txBatch("pinned"))
	testkit.Check(t, err)
	testkit.Check(t, left.step(ctx, d.key()))
	d, err = right.read(ctx, d.key())
	testkit.Check(t, err)
	n, err := a.node("alpha")
	testkit.Check(t, err)
	status, err := n.Status()
	testkit.Check(t, err)
	p := d.Parts[0]
	pos, err := engine.DecodeToken(p.PrepareToken)
	testkit.Check(t, err)
	p.Placement.Candidates = []jlite.PromotionCandidate{
		{Node: "one", Identity: "first", AppliedToken: p.PrepareToken},
		{Node: "two", Identity: "second", AppliedToken: p.PrepareToken},
	}
	status.Standbys = []jlite.StandbyProgress{{NodeID: "one", Identity: "first", Received: pos.K}, {NodeID: "two", Identity: "stale", Received: pos.K}}
	if !errors.Is(replicatedProof(p, status), errTxPending) {
		t.Fatal("counted another registration")
	}
	status.Standbys[1].Identity = "second"
	testkit.Check(t, replicatedProof(p, status))
	p.Placement.Candidates[1].AppliedToken = ""
	if !errors.Is(replicatedProof(p, status), engine.ErrTxInvariant) {
		t.Fatal("accepted missing candidate lineage")
	}
	p.Placement.Candidates[1].AppliedToken = p.PrepareToken
	status.OwnershipEpoch++
	if !errors.Is(replicatedProof(p, status), engine.ErrTxInvariant) {
		t.Fatal("counted stale grant")
	}
	// An owner crash cannot turn removal of the authoritative log into an
	// empty transaction history, even when the replacement policy is identical.
	js, err := a.controlBroker(ctx)
	testkit.Check(t, err)
	testkit.Check(t, js.DeleteStream(ctx, txStream))
	provisionDecisions(t, a)
	if err = left.step(ctx, d.key()); !errors.Is(err, jlite.ErrStreamIdentity) {
		t.Fatalf("replacement accepted: %v", err)
	}
	if _, err = openTxSite(ctx, b); !errors.Is(err, jlite.ErrStreamIdentity) {
		t.Fatalf("lost durable binding: %v", err)
	}
	result, err := n.writer.DB().PreparedOutcome(d.ID)
	testkit.Check(t, err)
	if result != zova.PreparedOutcomePrepared {
		t.Fatal(result)
	}
}
