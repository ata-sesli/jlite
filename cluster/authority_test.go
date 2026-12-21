package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
	"jlite/internal/transfer"
)

const authNS = "project:alpha"

var errLostReply = errors.New("test: reply lost")

func authWrite(id string) jlite.WriteRequest {
	r := testkit.Write()
	r.RequestID = id
	r.Mutations[0].Key = id
	return r
}

func setAuthorityFault(t *testing.T, f func(authorityRecord, bool) error) {
	t.Helper()
	authorityFault.Store(&f)
	t.Cleanup(func() { authorityFault.Store(nil) })
}

func commitK(t *testing.T, token string) uint64 {
	t.Helper()
	pos, err := engine.DecodeToken(token)
	testkit.Check(t, err)
	return pos.K
}

func awaitNode(t *testing.T, n *Node, ok func(jlite.NodeStatus) bool) jlite.NodeStatus {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		s, err := n.Status()
		testkit.Check(t, err)
		if ok(s) {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("status timed out: %+v", s)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// pausableBroker proxies one runtime's broker connections. While paused it
// drops every connection and refuses new ones, isolating that runtime only.
func pausableBroker(t *testing.T, o NodeOptions) (NodeOptions, func(bool)) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	testkit.Check(t, err)
	t.Cleanup(func() { listener.Close() })
	target := strings.TrimPrefix(o.Broker.URL, "nats://")
	var mu sync.Mutex
	paused := false
	conns := map[net.Conn]bool{}
	set := func(p bool) {
		mu.Lock()
		defer mu.Unlock()
		paused = p
		if p {
			for c := range conns {
				c.Close()
			}
			clear(conns)
		}
	}
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			upstream, err := net.DialTimeout("tcp", target, time.Second)
			if paused || err != nil {
				mu.Unlock()
				client.Close()
				if upstream != nil {
					upstream.Close()
				}
				continue
			}
			conns[client], conns[upstream] = true, true
			mu.Unlock()
			pipe := func(dst, src net.Conn) {
				io.Copy(dst, src)
				dst.Close()
				src.Close()
			}
			go pipe(upstream, client)
			go pipe(client, upstream)
		}
	}()
	o.Broker.URL = "nats://" + listener.Addr().String()
	return o, set
}

// authorityRig opens the owner on its own broker options and a peer that
// performs revocations. The owner's reconcile lock is held, so the owner
// keeps its node attached and learns of a revocation only from its chain.
// awaitCut waits until the owner publishes the cut holding a commit, so the
// next write lands in a later cut and needs a confirmation of its own.
func awaitCut(t *testing.T, n *Node, token string) {
	t.Helper()
	k := commitK(t, token)
	deadline := time.Now().Add(10 * time.Second)
	for {
		s, err := n.Status()
		testkit.Check(t, err)
		if s.Published >= k {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("cut %d not published: %+v", k, s)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func authorityRig(t *testing.T, o, ownerOptions NodeOptions) (owner, other *Runtime, n *Node) {
	t.Helper()
	other = managedOpen(t, t.TempDir(), managedConfig("other"), o)
	owner = managedOpen(t, t.TempDir(), managedConfig("owner"), ownerOptions)
	n, err := owner.node(authNS)
	testkit.Check(t, err)
	owner.reconcile.Lock()
	t.Cleanup(owner.reconcile.Unlock)
	return owner, other, n
}

// checkQuarantined verifies that nothing past the revoked cut left the owner.
func checkQuarantined(t *testing.T, n *Node, cut uint64) {
	t.Helper()
	time.Sleep(300 * time.Millisecond)
	s, err := n.Status()
	testkit.Check(t, err)
	if !s.Revoked || s.Confirmed != cut || s.Published > cut {
		t.Fatalf("unconfirmed state left the owner: cut %d %+v", cut, s)
	}
	if _, err = n.Write(t.Context(), authWrite("after")); !errors.Is(err, jlite.ErrOwnerRevoked) {
		t.Fatalf("revoked owner admitted: %v", err)
	}
	if _, err = n.Get(jlite.ReadRequest{Namespace: authNS, Key: "one"}); !errors.Is(err, jlite.ErrOwnerRevoked) {
		t.Fatalf("revoked owner served a read: %v", err)
	}
}

func checkRevoked(t *testing.T, p, grant jlite.Placement, cut string) {
	t.Helper()
	if p.Revoked == 0 || p.OwnershipEpoch != grant.OwnershipEpoch+1 || p.Successor != "" || !sameCut(p.FenceToken, cut) {
		t.Fatalf("revocation: %+v", p)
	}
}

func TestAuthorityConfirmsAcrossRestart(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	dir := t.TempDir()
	cfg := managedConfig("owner")
	r := managedOpen(t, dir, cfg, o)
	ctx := t.Context()
	one, err := r.Write(ctx, authWrite("one"))
	testkit.Check(t, err)
	if !one.Confirmed || one.Acknowledged != "local" {
		t.Fatalf("local commit, confirmation and durability: %+v", one)
	}
	seq, head, err := r.authorityHead(ctx, authNS)
	testkit.Check(t, err)
	if head.Kind != confirmRecord || head.Owner != "owner" || head.Identity != r.controller.identity || commitK(t, head.Token) < commitK(t, one.CommitToken) || head.Sequence < one.Sequence {
		t.Fatalf("confirmation binding: %+v", head)
	}
	testkit.Check(t, r.Close())
	r = managedOpen(t, dir, cfg, o)
	two, err := r.Write(ctx, authWrite("two"))
	testkit.Check(t, err)
	next, last, err := r.authorityHead(ctx, authNS)
	testkit.Check(t, err)
	if !two.Confirmed || next <= seq || last.Prev < seq || last.Sequence != two.Sequence {
		t.Fatalf("chain after restart: %d %+v %d %+v", seq, last, next, two)
	}
}

func TestAuthorityRevokeBeforeCommit(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	_, other, n := authorityRig(t, o, o)
	ctx := t.Context()
	one, err := n.Write(ctx, authWrite("one"))
	testkit.Check(t, err)
	awaitCut(t, n, one.CommitToken)
	grant, err := other.Placement(ctx, authNS)
	testkit.Check(t, err)
	revoked, err := other.RevokeOwner(ctx, authNS, grant.Revision)
	testkit.Check(t, err)
	checkRevoked(t, revoked, grant, one.CommitToken)
	// The owner has not observed the revocation. It commits locally and
	// learns from its own conditional append that it lost authority.
	two, err := n.Write(ctx, authWrite("two"))
	if !errors.Is(err, jlite.ErrOwnerRevoked) || two.Confirmed || two.CommitToken == "" {
		t.Fatalf("unconfirmed commit: %+v %v", two, err)
	}
	if s, _ := n.Status(); s.LocalSequence != 2 {
		t.Fatalf("local commit: %+v", s)
	}
	checkQuarantined(t, n, commitK(t, one.CommitToken))
}

func TestAuthorityRevokeBeforeConfirmation(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	_, other, n := authorityRig(t, o, o)
	ctx := t.Context()
	one, err := n.Write(ctx, authWrite("one"))
	testkit.Check(t, err)
	awaitCut(t, n, one.CommitToken)
	cut := commitK(t, one.CommitToken)
	reached, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	setAuthorityFault(t, func(a authorityRecord, stored bool) error {
		if a.Kind == confirmRecord && !stored && commitK(t, a.Token) > cut {
			once.Do(func() { close(reached) })
			<-release
		}
		return nil
	})
	done := make(chan error, 1)
	go func() { _, err := n.Write(ctx, authWrite("two")); done <- err }()
	<-reached
	grant, err := other.Placement(ctx, authNS)
	testkit.Check(t, err)
	revoked, err := other.RevokeOwner(ctx, authNS, grant.Revision)
	testkit.Check(t, err)
	checkRevoked(t, revoked, grant, one.CommitToken)
	close(release)
	if err = <-done; !errors.Is(err, jlite.ErrOwnerRevoked) {
		t.Fatalf("confirmation after revocation: %v", err)
	}
	checkQuarantined(t, n, cut)
}

func TestAuthorityRevokeAfterConfirmation(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	_, other, n := authorityRig(t, o, o)
	ctx := t.Context()
	one, err := n.Write(ctx, authWrite("one"))
	testkit.Check(t, err)
	awaitCut(t, n, one.CommitToken)
	reached, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	setAuthorityFault(t, func(a authorityRecord, stored bool) error {
		lost := false
		if a.Kind == confirmRecord && stored && commitK(t, a.Token) > commitK(t, one.CommitToken) {
			once.Do(func() {
				close(reached)
				<-release
				lost = true
			})
		}
		if lost {
			return errLostReply
		}
		return nil
	})
	done := make(chan jlite.WriteResult, 1)
	go func() {
		v, err := n.Write(ctx, authWrite("two"))
		if err != nil {
			t.Error(err)
		}
		done <- v
	}()
	<-reached
	// The confirmation is stored but its reply is not yet delivered.
	grant, err := other.Placement(ctx, authNS)
	testkit.Check(t, err)
	revoked, err := other.RevokeOwner(ctx, authNS, grant.Revision)
	testkit.Check(t, err)
	close(release)
	two := <-done
	if !two.Confirmed {
		t.Fatalf("stored confirmation: %+v", two)
	}
	checkRevoked(t, revoked, grant, two.CommitToken)
	if _, err = n.Write(ctx, authWrite("three")); !errors.Is(err, jlite.ErrOwnerRevoked) {
		t.Fatalf("after revocation: %v", err)
	}
	checkQuarantined(t, n, commitK(t, two.CommitToken))
}

// A record stored without its reply is found again after the deduplication
// window: the retry is rejected and the head is the record itself.
func TestAuthorityLostReplyOutsideDedup(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	r, _, n := authorityRig(t, o, o)
	ctx := t.Context()
	one, err := n.Write(ctx, authWrite("one"))
	testkit.Check(t, err)
	awaitCut(t, n, one.CommitToken)
	nc, js, err := transfer.ConnectBroker(o.Broker, "_JLITE_REPLY.dedup")
	testkit.Check(t, err)
	defer nc.Close()
	var once sync.Once
	setAuthorityFault(t, func(a authorityRecord, stored bool) error {
		lost := false
		if a.Kind == confirmRecord && !stored && commitK(t, a.Token) > commitK(t, one.CommitToken) {
			once.Do(func() {
				data, err := json.Marshal(a)
				testkit.Check(t, err)
				_, err = js.Publish(ctx, authoritySubject(a.Namespace), data, jetstream.WithExpectLastSequencePerSubject(a.Prev), jetstream.WithMsgID("expired"))
				testkit.Check(t, err)
				lost = true
			})
		}
		if lost {
			return errLostReply
		}
		return nil
	})
	two, err := n.Write(ctx, authWrite("two"))
	testkit.Check(t, err)
	_, head, err := r.authorityHead(ctx, authNS)
	testkit.Check(t, err)
	if !two.Confirmed || head.Sequence != two.Sequence {
		t.Fatalf("adopted stored record: %+v %+v", two, head)
	}
	three, err := n.Write(ctx, authWrite("three"))
	testkit.Check(t, err)
	if !three.Confirmed {
		t.Fatal(three)
	}
}

func TestAuthorityPartitionedOwner(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	isolated, pause := pausableBroker(t, o)
	_, other, n := authorityRig(t, o, isolated)
	ctx := t.Context()
	one, err := n.Write(ctx, authWrite("one"))
	testkit.Check(t, err)
	awaitCut(t, n, one.CommitToken)
	pause(true)
	// Admitted and committed locally, but never confirmed.
	if _, err = n.Write(ctx, authWrite("two")); !errors.Is(err, jlite.ErrUnconfirmed) {
		t.Fatalf("isolated owner: %v", err)
	}
	grant, err := other.Placement(ctx, authNS)
	testkit.Check(t, err)
	revoked, err := other.RevokeOwner(ctx, authNS, grant.Revision)
	testkit.Check(t, err)
	checkRevoked(t, revoked, grant, one.CommitToken)
	pause(false)
	awaitNode(t, n, func(s jlite.NodeStatus) bool { return s.Revoked })
	// A retry of the same request never turns into a success.
	if _, err = n.Write(ctx, authWrite("two")); !errors.Is(err, jlite.ErrOwnerRevoked) {
		t.Fatalf("retried request: %v", err)
	}
	checkQuarantined(t, n, commitK(t, one.CommitToken))
}

// A stale view of the head can never make a revoked grant append after its
// revocation: the conditional append is checked against the committed head.
func TestAuthorityStaleHead(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	r, other, n := authorityRig(t, o, o)
	ctx := t.Context()
	one, err := n.Write(ctx, authWrite("one"))
	testkit.Check(t, err)
	awaitCut(t, n, one.CommitToken)
	seq, own, err := r.authorityHead(ctx, authNS)
	testkit.Check(t, err)
	two, err := n.Write(ctx, authWrite("two"))
	testkit.Check(t, err)
	grant, err := other.Placement(ctx, authNS)
	testkit.Check(t, err)
	_, err = other.RevokeOwner(ctx, authNS, grant.Revision)
	testkit.Check(t, err)
	pos, err := engine.DecodeToken(one.CommitToken)
	testkit.Check(t, err)
	g := authorityGrant{namespace: authNS, owner: "owner", identity: r.controller.identity, epoch: grant.OwnershipEpoch}
	for _, stale := range []struct {
		seq  uint64
		last authorityRecord
	}{{0, authorityRecord{}}, {seq, own}} {
		a := &authority{r: r, grant: g, history: pos.HistoryID}
		testkit.Check(t, a.follow(stale.seq, stale.last))
		if err = a.confirm(ctx, n.writer, commitK(t, two.CommitToken)); !errors.Is(err, jlite.ErrOwnerRevoked) {
			t.Fatalf("appended from stale head %d: %v", stale.seq, err)
		}
	}
	// Another lineage's record is never adopted either.
	a := &authority{r: r, grant: g, history: pos.HistoryID}
	foreign := own
	foreign.Identity = other.controller.identity
	if err = a.follow(seq, foreign); !errors.Is(err, jlite.ErrOwnerFenced) {
		t.Fatal(err)
	}
}

// The revoker stops after the authority record. The owner restarts and stays
// offline. Completing the revocation is idempotent.
func TestAuthorityInterruptedRevocation(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	other := managedOpen(t, t.TempDir(), managedConfig("other"), o)
	dir := t.TempDir()
	cfg := managedConfig("owner")
	owner := managedOpen(t, dir, cfg, o)
	ctx := t.Context()
	one, err := owner.Write(ctx, authWrite("one"))
	testkit.Check(t, err)
	grant, err := other.Placement(ctx, authNS)
	testkit.Check(t, err)
	g := authorityGrant{namespace: authNS, owner: grant.Owner, identity: grant.OwnerIdentity, epoch: grant.OwnershipEpoch}
	seq, rec, err := other.revoke(ctx, g)
	testkit.Check(t, err)
	again, _, err := other.revoke(ctx, g)
	testkit.Check(t, err)
	if again != seq || !sameCut(rec.Token, one.CommitToken) {
		t.Fatalf("revocation record: %d %d %+v", seq, again, rec)
	}
	testkit.Check(t, owner.Close())
	owner = managedOpen(t, dir, cfg, o)
	if _, err = owner.Write(ctx, authWrite("two")); !errors.Is(err, jlite.ErrOwnerRevoked) {
		t.Fatalf("reopened under a revoked grant: %v", err)
	}
	// A concurrent second revoker completes the same revocation.
	results := make(chan jlite.Placement, 2)
	for _, r := range []*Runtime{other, managedOpen(t, t.TempDir(), managedConfig("replica"), o)} {
		go func() {
			p, err := r.RevokeOwner(ctx, authNS, grant.Revision)
			if err != nil {
				t.Error(err)
			}
			results <- p
		}()
	}
	a, b := <-results, <-results
	checkRevoked(t, a, grant, one.CommitToken)
	if a.Revoked != seq || a.Revision != b.Revision || a.FenceToken != b.FenceToken || a.Revoked != b.Revoked {
		t.Fatalf("concurrent revocations: %+v %+v", a, b)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, err = owner.Write(ctx, authWrite("three"))
		if errors.Is(err, jlite.ErrOwnerFenced) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("owner after revocation: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if _, err = other.FenceOwner(ctx, authNS, a.Revision); err == nil {
		t.Fatal("fenced a revoked placement")
	}
	if _, err = other.NominateStandby(ctx, authNS, "replica", a.Revision); !errors.Is(err, jlite.ErrNotOwner) && !errors.Is(err, jlite.ErrOwnerFenced) {
		t.Fatalf("membership change on a revoked placement: %v", err)
	}
}

// Writes race a revocation. Every acknowledged write is inside the revoked
// cut, every definite refusal is outside it, and nothing past the cut is
// published.
func TestAuthorityRevocationDuringTraffic(t *testing.T) {
	o, _ := recoveryCluster(t)
	o.RefreshBytes = 0
	_, other, n := authorityRig(t, o, o)
	ctx := t.Context()
	grant, err := other.Placement(ctx, authNS)
	testkit.Check(t, err)
	type outcome struct {
		v   jlite.WriteResult
		err error
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var results []outcome
	for c := range 8 {
		wg.Go(func() {
			// Write until refused, so the revocation always lands mid-traffic.
			for i := 0; i < 100000; i++ {
				v, err := n.Write(ctx, authWrite(fmt.Sprintf("c%d-%d", c, i)))
				mu.Lock()
				results = append(results, outcome{v, err})
				mu.Unlock()
				if err != nil {
					return
				}
			}
		})
	}
	awaitNode(t, n, func(s jlite.NodeStatus) bool { return s.Confirmed >= 5 })
	revoked, err := other.RevokeOwner(ctx, authNS, grant.Revision)
	testkit.Check(t, err)
	wg.Wait()
	cut := uint64(0)
	if revoked.FenceToken != "" {
		cut = commitK(t, revoked.FenceToken)
	}
	var confirmed, refused int
	for _, o := range results {
		switch {
		case o.err == nil:
			if !o.v.Confirmed || commitK(t, o.v.CommitToken) > cut {
				t.Fatalf("acknowledged past the cut %d: %+v", cut, o.v)
			}
			confirmed++
		case errors.Is(o.err, jlite.ErrOwnerRevoked):
			if o.v.CommitToken != "" && commitK(t, o.v.CommitToken) <= cut {
				t.Fatalf("refused a confirmed commit: %+v", o.v)
			}
			refused++
		default:
			t.Fatalf("unexpected outcome: %+v %v", o.v, o.err)
		}
	}
	if confirmed == 0 || refused == 0 {
		t.Fatalf("race not exercised: %d confirmed, %d refused", confirmed, refused)
	}
	checkQuarantined(t, n, cut)
}

// The control stream's leader fails while the owner confirms. Confirmations
// resume under the new leader, and revocation still ends the chain.
func TestAuthorityControlLeaderLoss(t *testing.T) {
	o, brokers := threeBrokers(t)
	cfg := managedConfig("owner")
	replicatedControl(t, o, cfg)
	o.RefreshBytes = 0
	o.Broker.RequestTimeout = 2 * time.Second
	_, other, n := authorityRig(t, o, o)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	one, err := n.Write(ctx, authWrite("one"))
	testkit.Check(t, err)
	awaitCut(t, n, one.CommitToken)
	nc, js, err := transfer.ConnectBroker(o.Broker, "_JLITE_REPLY.leader")
	testkit.Check(t, err)
	defer nc.Close()
	s, err := js.Stream(ctx, controlName)
	testkit.Check(t, err)
	leader := s.CachedInfo().Cluster.Leader
	// Clients connect through brokers[0], so move leadership off it first.
	for leader == brokers[0].Name() || leader == "" {
		if leader != "" {
			_, err = nc.Request("$JS.API.STREAM.LEADER.STEPDOWN."+controlName, nil, 5*time.Second)
			testkit.Check(t, err)
		}
		time.Sleep(200 * time.Millisecond)
		if s, err = js.Stream(ctx, controlName); err == nil && s.CachedInfo().Cluster != nil {
			leader = s.CachedInfo().Cluster.Leader
		}
	}
	for _, b := range brokers {
		if b.Name() == leader {
			b.Shutdown()
			b.WaitForShutdown()
		}
	}
	var two jlite.WriteResult
	for {
		two, err = n.Write(ctx, authWrite("two"))
		if err == nil {
			break
		}
		if !errors.Is(err, jlite.ErrUnconfirmed) || ctx.Err() != nil {
			t.Fatalf("confirmation after leader loss: %v", err)
		}
	}
	if !two.Confirmed || commitK(t, two.CommitToken) <= commitK(t, one.CommitToken) {
		t.Fatal(two)
	}
	var grant, revoked jlite.Placement
	for {
		if grant, err = other.Placement(ctx, authNS); err == nil {
			if revoked, err = other.RevokeOwner(ctx, authNS, grant.Revision); err == nil {
				break
			}
		}
		if ctx.Err() != nil {
			t.Fatal(err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	checkRevoked(t, revoked, grant, two.CommitToken)
	if _, err = n.Write(ctx, authWrite("three")); !errors.Is(err, jlite.ErrOwnerRevoked) {
		t.Fatalf("after revocation: %v", err)
	}
	checkQuarantined(t, n, commitK(t, two.CommitToken))
}

// Revoking a participant's owner keeps its prepared transaction held. The
// coordinator cannot commit across the revoked participant, and the revoked
// owner applies nothing. Nothing decides abort yet either: the transaction
// stays undecided and every hold stays in place.
func TestAuthorityRevokePreparedParticipant(t *testing.T) {
	o, _ := txBrokers(t)
	ctx := t.Context()
	ad := t.TempDir()
	a := managedOpen(t, ad, txConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), txConfig("other"), o)
	provisionDecisions(t, a)
	left, right := txOpen(t, a), txOpen(t, b)
	d, err := left.begin(ctx, newXID(), txBatch("held"))
	testkit.Check(t, err)
	testkit.Check(t, left.step(ctx, d.key()))
	testkit.Check(t, right.step(ctx, d.key()))
	prepared, err := left.read(ctx, d.key())
	testkit.Check(t, err)
	if prepared.Parts[0].PrepareToken == "" || prepared.Parts[1].PrepareToken == "" || prepared.Decision != "" {
		t.Fatalf("prepare: %+v", prepared)
	}
	grant, err := b.Placement(ctx, "alpha")
	testkit.Check(t, err)
	revoked, err := b.RevokeOwner(ctx, "alpha", grant.Revision)
	testkit.Check(t, err)
	checkRevoked(t, revoked, grant, revoked.FenceToken)
	held := func(stage string, r *Runtime, name string) {
		t.Helper()
		h, err := r.controller.hold(name)
		if err != nil || h.Key != d.key() {
			t.Fatalf("%s: %s hold %+v %v", stage, name, h, err)
		}
	}
	held("after revocation", a, "alpha")
	held("after revocation", b, "beta")
	// The coordinator cannot commit across the revoked vote, so it aborts.
	testkit.Check(t, left.step(ctx, d.key()))
	decided, err := left.read(ctx, d.key())
	testkit.Check(t, err)
	if decided.Decision != txAbort {
		t.Fatalf("decision across a revoked participant: %+v", decided)
	}
	// The healthy participant resolves and reclaims its hold.
	resolved := txAwait(t, right, d.key(), func(d txRecord) bool { return d.Parts[1].Resolved })
	if resolved.Parts[0].Resolved || resolved.Complete {
		t.Fatalf("revoked participant resolved: %+v", resolved)
	}
	testkit.Check(t, right.step(ctx, d.key()))
	if h, err := b.controller.hold("beta"); err != nil || h.Key != "" {
		t.Fatalf("beta hold after resolution: %+v %v", h, err)
	}
	_, err = b.Write(ctx, jlite.WriteRequest{RequestID: "after", Namespace: "beta", Mutations: []jlite.Mutation{{Operation: jlite.Put, Key: "after", Value: []byte("x")}}})
	testkit.Check(t, err)
	txRead(t, right, "beta", "")
	// The revoked holder stays offline with its hold and native prepare.
	for range 3 {
		testkit.Check(t, left.step(ctx, d.key()))
	}
	held("after steps", a, "alpha")
	late := jlite.WriteRequest{RequestID: "late", Namespace: "alpha", Mutations: []jlite.Mutation{{Operation: jlite.Put, Key: "late", Value: []byte("x")}}}
	if _, err = a.Write(ctx, late); err == nil {
		t.Fatal("revoked participant admitted a write")
	}
	// The revoked holder restarts with the namespace offline.
	testkit.Check(t, a.Close())
	a = managedOpen(t, ad, txConfig("owner"), o)
	held("after restart", a, "alpha")
	if _, err = a.Write(ctx, late); !errors.Is(err, jlite.ErrOwnerFenced) {
		t.Fatalf("reopened revoked participant: %v", err)
	}
	final, err := right.read(ctx, d.key())
	testkit.Check(t, err)
	if final.Decision != txAbort || final.Parts[0].Resolved || final.Complete {
		t.Fatalf("final record: %+v", final)
	}
}
