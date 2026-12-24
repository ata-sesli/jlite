package cluster

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
)

func txRequest(id, value string) jlite.TransactionRequest {
	return jlite.TransactionRequest{ID: id, Writes: []jlite.TransactionWrite{
		{Namespace: "beta", Mutations: []jlite.Mutation{{Operation: jlite.Put, Key: "key", Value: []byte(value)}}},
		{Namespace: "alpha", Mutations: []jlite.Mutation{{Operation: jlite.Put, Key: "key", Value: []byte(value)}}},
	}}
}

// txTableConfig gives both transaction namespaces a users table.
func txTableConfig(node string) jlite.Config {
	c := txConfig(node)
	for i := range c.Namespaces {
		c.Namespaces[i].Tables = []jlite.TableSpec{{Name: "users", PrimaryKey: []string{"id"},
			Columns: []jlite.ColumnSpec{{Name: "id", Type: "integer"}, {Name: "name", Type: "text"}}}}
	}
	return c
}

func awaitFree(t *testing.T, r *Runtime, namespace string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for errors.Is(r.controller.requireFree(namespace), engine.ErrTxHeld) {
		if time.Now().After(deadline) {
			t.Fatalf("%s still held", namespace)
		}
		time.Sleep(50 * time.Millisecond)
	}
	testkit.Check(t, r.controller.requireFree(namespace))
}

func awaitComplete(t *testing.T, r *Runtime, id string) jlite.TransactionResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for {
		result, err := r.TransactionStatus(ctx, id)
		testkit.Check(t, err)
		if result.Complete {
			return result
		}
		select {
		case <-ctx.Done():
			t.Fatalf("incomplete: %+v", result)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// lostRecords loses the first try of every transaction record: the request on
// its way to the stream, or with stored set, the stream's reply.
type lostRecords struct {
	jetstream.JetStream
	stored bool
	mu     sync.Mutex
	seen   map[string]bool
}

func (l *lostRecords) Publish(ctx context.Context, subject string, data []byte, o ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	l.mu.Lock()
	first := strings.HasPrefix(subject, txPrefix) && !l.seen[string(data)]
	l.seen[string(data)] = true
	l.mu.Unlock()
	if !first {
		return l.JetStream.Publish(ctx, subject, data, o...)
	}
	if l.stored {
		if _, err := l.JetStream.Publish(ctx, subject, data, o...); err != nil {
			return nil, err
		}
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

// The recovery worker has no deadline, and it still learns about decisions
// from notifications instead of its fallback timer.
func TestTransactionNotifications(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, txConfig("owner"))
	a := managedOpen(t, t.TempDir(), txConfig("owner"), o)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	testkit.Check(t, a.listenTx(ctx))
	changed := a.txChanged.Wait()
	testkit.Check(t, a.ProvisionTransactions(t.Context()))
	js, err := a.controlBroker(t.Context())
	testkit.Check(t, err)
	_, err = js.Publish(t.Context(), txPrefix+"none", []byte("changed"))
	testkit.Check(t, err)
	select {
	case <-changed:
	case <-time.After(10 * time.Second):
		t.Fatal("no notification")
	}
}

// A schema or store change gets its turn while transactions keep holding its
// namespace one after another.
func TestSchemaChangeUnderTransactions(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, txConfig("owner"))
	txWorkerOff = false
	a := managedOpen(t, t.TempDir(), txConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), txConfig("other"), o)
	testkit.Check(t, a.ProvisionTransactions(t.Context()))
	ctx, stop := context.WithCancel(t.Context())
	var load sync.WaitGroup
	defer load.Wait()
	defer stop()
	var committed atomic.Int64
	for i := range 4 {
		r := []*Runtime{a, b}[i%2]
		load.Go(func() {
			for ctx.Err() == nil {
				if _, err := r.Transact(ctx, txRequest(jlite.NewTransactionID(), "value")); err == nil {
					committed.Add(1)
				}
			}
		})
	}
	stores := []jlite.StoreSpec{{Role: "graph"}}
	for i := range 6 {
		before := committed.Load()
		for committed.Load() == before {
			time.Sleep(time.Millisecond)
		}
		change := a.AddStores
		if i%2 == 1 {
			change = a.RemoveStores
		}
		limit, cancel := context.WithTimeout(ctx, 10*time.Second)
		start := time.Now()
		_, err := change(limit, "alpha", stores)
		cancel()
		t.Logf("change %d: %s, %d transactions, %v", i, time.Since(start).Round(time.Millisecond), committed.Load()-before, err)
		testkit.Check(t, err)
	}
}

// A record that gets no reply, as when the server leading the decision stream
// freezes, is sent again instead of holding the transaction until its
// deadline. One that was stored after all is not stored twice.
func TestTransactionUnansweredRecord(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, txConfig("owner"))
	txWorkerOff = false
	a := managedOpen(t, t.TempDir(), txConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), txConfig("other"), o)
	testkit.Check(t, a.ProvisionTransactions(t.Context()))
	js, err := a.controlBroker(t.Context())
	testkit.Check(t, err)
	for name, stored := range map[string]bool{"request": false, "reply": true} {
		t.Run(name, func(t *testing.T) {
			awaitFree(t, a, "alpha")
			awaitFree(t, b, "beta")
			a.cluster.mu.Lock()
			a.cluster.js = &lostRecords{JetStream: js, stored: stored, seen: map[string]bool{}}
			a.cluster.mu.Unlock()
			// a loses its first record, its vote and its decision once each.
			ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
			defer cancel()
			result, err := a.Transact(ctx, txRequest(jlite.NewTransactionID(), name))
			if err != nil || result.Decision != txCommit {
				t.Fatalf("%+v %v", result, err)
			}
			awaitComplete(t, a, result.ID)
			for namespace, r := range map[string]*Runtime{"alpha": a, "beta": b} {
				v, err := r.Get(jlite.ReadRequest{Namespace: namespace, Key: "key"})
				if err != nil || string(v.Value) != name {
					t.Fatalf("%s: %+v %v", namespace, v, err)
				}
			}
		})
	}
}

func TestTransactionAPI(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, txTableConfig("owner"))
	txWorkerOff = false
	ad, bd := t.TempDir(), t.TempDir()
	a := managedOpen(t, ad, txTableConfig("owner"), o)
	b := managedOpen(t, bd, txTableConfig("other"), o)
	ctx := t.Context()

	if err := (jlite.TransactionRequest{ID: "XYZ", Writes: txRequest("", "one").Writes}).Validate(a.cfg.Limits); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("bad ID: %v", err)
	}
	if err := (jlite.TransactionRequest{ID: jlite.NewTransactionID(), Writes: txRequest("", "one").Writes[:1]}).Validate(a.cfg.Limits); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("one namespace: %v", err)
	}
	if _, err := a.TransactionStatus(ctx, jlite.NewTransactionID()); err == nil {
		t.Fatal("status before provisioning")
	}
	testkit.Check(t, a.ProvisionTransactions(ctx))

	// Commit, then a retry of the same request reports the same outcome.
	one := txRequest(jlite.NewTransactionID(), "one")
	result, err := a.Transact(ctx, one)
	if err != nil || result.Decision != txCommit {
		t.Fatalf("commit: %+v %v", result, err)
	}
	awaitComplete(t, a, one.ID)
	for name, r := range map[string]*Runtime{"alpha": a, "beta": b} {
		v, err := r.Get(jlite.ReadRequest{Namespace: name, Key: "key"})
		if err != nil || string(v.Value) != "one" {
			t.Fatalf("%s: %+v %v", name, v, err)
		}
	}
	if result, err = a.Transact(ctx, one); err != nil || result.Decision != txCommit || !result.Complete {
		t.Fatalf("retry: %+v %v", result, err)
	}
	if result, err = b.TransactionStatus(ctx, one.ID); err != nil || result.Decision != txCommit {
		t.Fatalf("status on participant: %+v %v", result, err)
	}

	// Rows commit across namespaces; a rejected row aborts every participant.
	rows := func(op jlite.Operation) jlite.TransactionRequest {
		m := jlite.Mutation{Operation: op, Table: "users", Row: testkit.Row(map[string]string{"id": "1", "name": `"ann"`})}
		return jlite.TransactionRequest{ID: jlite.NewTransactionID(), Writes: []jlite.TransactionWrite{
			{Namespace: "beta", Mutations: []jlite.Mutation{m}}, {Namespace: "alpha", Mutations: []jlite.Mutation{m}}}}
	}
	// A participant votes no while it still holds a completed transaction.
	awaitFree(t, a, "alpha")
	awaitFree(t, b, "beta")
	insert := rows(jlite.Insert)
	if result, err = a.Transact(ctx, insert); err != nil || result.Decision != txCommit {
		t.Fatalf("row commit: %+v %v", result, err)
	}
	awaitComplete(t, a, insert.ID)
	for name, r := range map[string]*Runtime{"alpha": a, "beta": b} {
		v, err := r.Get(jlite.ReadRequest{Namespace: name, Table: "users", PrimaryKey: testkit.Row(map[string]string{"id": "1"})})
		if err != nil || !v.Found || string(v.Row["name"]) != `"ann"` {
			t.Fatalf("%s row: %+v %v", name, v, err)
		}
	}
	dup := rows(jlite.Insert)
	if result, err = a.Transact(ctx, dup); !errors.Is(err, jlite.ErrTransactionAborted) || result.Decision != txAbort {
		t.Fatalf("duplicate row: %+v %v", result, err)
	}
	awaitComplete(t, a, dup.ID)

	// Each participant checks rows against its own current schema.
	withEmail := txTableConfig("owner").Namespaces[0].Tables
	withEmail[0].Columns = append(withEmail[0].Columns, jlite.ColumnSpec{Name: "email", Type: "text"})
	_, err = a.ChangeSchema(ctx, "alpha", withEmail)
	testkit.Check(t, err)
	email := func() jlite.TransactionRequest {
		m := jlite.Mutation{Operation: jlite.Insert, Table: "users", Row: testkit.Row(map[string]string{"id": "2", "email": `"bo@x"`})}
		return jlite.TransactionRequest{ID: jlite.NewTransactionID(), Writes: []jlite.TransactionWrite{
			{Namespace: "beta", Mutations: []jlite.Mutation{m}}, {Namespace: "alpha", Mutations: []jlite.Mutation{m}}}}
	}
	lacking := email()
	if result, err = a.Transact(ctx, lacking); !errors.Is(err, jlite.ErrTransactionAborted) || result.Decision != txAbort {
		t.Fatalf("column beta lacks: %+v %v", result, err)
	}
	awaitComplete(t, a, lacking.ID)
	_, err = b.ChangeSchema(ctx, "beta", withEmail)
	testkit.Check(t, err)
	awaitFree(t, a, "alpha")
	awaitFree(t, b, "beta")
	added := email()
	if result, err = a.Transact(ctx, added); err != nil || result.Decision != txCommit {
		t.Fatalf("added column: %+v %v", result, err)
	}
	awaitComplete(t, a, added.ID)
	for name, r := range map[string]*Runtime{"alpha": a, "beta": b} {
		v, err := r.Get(jlite.ReadRequest{Namespace: name, Table: "users", PrimaryKey: testkit.Row(map[string]string{"id": "2"})})
		if err != nil || !v.Found || string(v.Row["email"]) != `"bo@x"` {
			t.Fatalf("%s added row: %+v %v", name, v, err)
		}
	}

	// With beta's owner down, the vote never arrives and the deadline aborts.
	testkit.Check(t, b.Close())
	two := txRequest(jlite.NewTransactionID(), "two")
	wait, cancel := context.WithTimeout(ctx, 2*time.Second)
	result, err = a.Transact(wait, two)
	cancel()
	if !errors.Is(err, jlite.ErrTransactionAborted) || result.Decision != txAbort || result.Complete {
		t.Fatalf("deadline: %+v %v", result, err)
	}
	conflict := txRequest(two.ID, "other")
	if _, err = a.Transact(ctx, conflict); !errors.Is(err, jlite.ErrRequestConflict) {
		t.Fatalf("reused ID: %v", err)
	}
	b = managedOpen(t, bd, txTableConfig("other"), o)
	if done := awaitComplete(t, b, two.ID); done.Decision != txAbort {
		t.Fatal(done)
	}
	v, err := a.Get(jlite.ReadRequest{Namespace: "alpha", Key: "key"})
	testkit.Check(t, err)
	if string(v.Value) != "one" {
		t.Fatalf("aborted value visible: %+v", v)
	}
	if result, err = a.Transact(ctx, two); !errors.Is(err, jlite.ErrTransactionAborted) || !result.Complete {
		t.Fatalf("retry after abort: %+v %v", result, err)
	}
	m, err := a.Metrics()
	testkit.Check(t, err)
	if x := m.Transactions; x.Committed < 3 || x.Aborted < 3 || x.Decision.Count != x.Committed+x.Aborted+x.Undecided || x.Prepare.Count == 0 {
		t.Fatalf("coordinator transaction metrics: %+v", x)
	}
	if m, err = b.Metrics(); err != nil || m.Transactions.Prepare.Count == 0 || m.Transactions.Committed != 0 {
		t.Fatalf("participant transaction metrics: %+v %v", m.Transactions, err)
	}
}

// A committed transaction returns a commit token per namespace once every
// participant applied it. A read with that token waits for the namespace,
// also on a standby whose delivery is paused. An abort returns none.
func TestTransactionTokens(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, txTableConfig("owner"))
	txWorkerOff = false
	a := managedOpen(t, t.TempDir(), txTableConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), txTableConfig("other"), o)
	sd := t.TempDir()
	s := managedOpen(t, sd, txTableConfig("replica"), o)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	testkit.Check(t, a.ProvisionTransactions(ctx))
	n, err := s.node("alpha")
	testkit.Check(t, err)
	l := n.link
	l.cancel()
	<-l.done

	one := txRequest(jlite.NewTransactionID(), "one")
	result, err := a.Transact(ctx, one)
	if err != nil || result.Decision != txCommit {
		t.Fatalf("commit: %+v %v", result, err)
	}
	// Any runtime can wait, also a participant that did not coordinate.
	result, err = b.AwaitTransaction(ctx, one.ID)
	if err != nil || len(result.Tokens) != 2 || result.Tokens["alpha"] == "" || result.Tokens["beta"] == "" {
		t.Fatalf("await: %+v %v", result, err)
	}
	read := func(namespace string) jlite.ReadRequest {
		return jlite.ReadRequest{Namespace: namespace, Key: "key", CommitToken: result.Tokens[namespace]}
	}
	if _, err = s.Get(read("alpha")); !errors.Is(err, jlite.ErrNotApplied) {
		t.Fatalf("paused standby: %v", err)
	}
	if v, err := s.Read(ctx, read("beta")); err != nil || string(v.Value) != "one" {
		t.Fatalf("beta standby: %+v %v", v, err)
	}
	testkit.Check(t, s.Close())
	s = managedOpen(t, sd, txTableConfig("replica"), o)
	if v, err := s.Read(ctx, read("alpha")); err != nil || string(v.Value) != "one" {
		t.Fatalf("alpha standby: %+v %v", v, err)
	}
	status, err := a.TransactionStatus(ctx, one.ID)
	if err != nil || !reflect.DeepEqual(status.Tokens, result.Tokens) {
		t.Fatalf("status: %+v %v", status, err)
	}

	testkit.Check(t, b.Close())
	two := txRequest(jlite.NewTransactionID(), "two")
	wait, stop := context.WithTimeout(ctx, 2*time.Second)
	_, err = a.Transact(wait, two)
	stop()
	if !errors.Is(err, jlite.ErrTransactionAborted) {
		t.Fatalf("deadline: %v", err)
	}
	if result, err = a.AwaitTransaction(ctx, two.ID); !errors.Is(err, jlite.ErrTransactionAborted) || result.Decision != txAbort || result.Tokens != nil {
		t.Fatalf("abort: %+v %v", result, err)
	}
}
