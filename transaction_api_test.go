package jlite

import (
	"context"
	"errors"
	"testing"
	"time"
)

func txRequest(id, value string) TransactionRequest {
	return TransactionRequest{ID: id, Writes: []TransactionWrite{
		{Namespace: "beta", Mutations: []Mutation{{Operation: Put, Key: "key", Value: []byte(value)}}},
		{Namespace: "alpha", Mutations: []Mutation{{Operation: Put, Key: "key", Value: []byte(value)}}},
	}}
}

// txTableConfig gives both transaction namespaces a users table.
func txTableConfig(node string) Config {
	c := txConfig(node)
	for i := range c.Namespaces {
		c.Namespaces[i].Tables = []TableSpec{{Name: "users", PrimaryKey: []string{"id"},
			Columns: []ColumnSpec{{Name: "id", Type: "integer"}, {Name: "name", Type: "text"}}}}
	}
	return c
}

func awaitFree(t *testing.T, r *Runtime, namespace string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for errors.Is(r.controller.requireFree(namespace), errTxHeld) {
		if time.Now().After(deadline) {
			t.Fatalf("%s still held", namespace)
		}
		time.Sleep(50 * time.Millisecond)
	}
	checkNative(t, r.controller.requireFree(namespace))
}

func awaitComplete(t *testing.T, r *Runtime, id string) TransactionResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for {
		result, err := r.TransactionStatus(ctx, id)
		checkNative(t, err)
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

func TestTransactionAPI(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, txTableConfig("owner"))
	txWorkerOff = false
	ad, bd := t.TempDir(), t.TempDir()
	a := managedOpen(t, ad, txTableConfig("owner"), o)
	b := managedOpen(t, bd, txTableConfig("other"), o)
	ctx := t.Context()

	if err := (TransactionRequest{ID: "XYZ", Writes: txRequest("", "one").Writes}).Validate(a.cfg.Limits); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("bad ID: %v", err)
	}
	if err := (TransactionRequest{ID: NewTransactionID(), Writes: txRequest("", "one").Writes[:1]}).Validate(a.cfg.Limits); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("one namespace: %v", err)
	}
	if _, err := a.TransactionStatus(ctx, NewTransactionID()); err == nil {
		t.Fatal("status before provisioning")
	}
	checkNative(t, a.ProvisionTransactions(ctx))

	// Commit, then a retry of the same request reports the same outcome.
	one := txRequest(NewTransactionID(), "one")
	result, err := a.Transact(ctx, one)
	if err != nil || result.Decision != txCommit {
		t.Fatalf("commit: %+v %v", result, err)
	}
	awaitComplete(t, a, one.ID)
	for name, r := range map[string]*Runtime{"alpha": a, "beta": b} {
		v, err := r.Get(ReadRequest{Namespace: name, Key: "key"})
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
	rows := func(op Operation) TransactionRequest {
		m := Mutation{Operation: op, Table: "users", Row: row(map[string]string{"id": "1", "name": `"ann"`})}
		return TransactionRequest{ID: NewTransactionID(), Writes: []TransactionWrite{
			{Namespace: "beta", Mutations: []Mutation{m}}, {Namespace: "alpha", Mutations: []Mutation{m}}}}
	}
	insert := rows(Insert)
	if result, err = a.Transact(ctx, insert); err != nil || result.Decision != txCommit {
		t.Fatalf("row commit: %+v %v", result, err)
	}
	awaitComplete(t, a, insert.ID)
	for name, r := range map[string]*Runtime{"alpha": a, "beta": b} {
		v, err := r.Get(ReadRequest{Namespace: name, Table: "users", PrimaryKey: row(map[string]string{"id": "1"})})
		if err != nil || !v.Found || string(v.Row["name"]) != `"ann"` {
			t.Fatalf("%s row: %+v %v", name, v, err)
		}
	}
	dup := rows(Insert)
	if result, err = a.Transact(ctx, dup); !errors.Is(err, ErrTransactionAborted) || result.Decision != txAbort {
		t.Fatalf("duplicate row: %+v %v", result, err)
	}
	awaitComplete(t, a, dup.ID)

	// Each participant checks rows against its own current schema.
	withEmail := txTableConfig("owner").Namespaces[0].Tables
	withEmail[0].Columns = append(withEmail[0].Columns, ColumnSpec{Name: "email", Type: "text"})
	_, err = a.ChangeSchema(ctx, "alpha", withEmail)
	checkNative(t, err)
	email := func() TransactionRequest {
		m := Mutation{Operation: Insert, Table: "users", Row: row(map[string]string{"id": "2", "email": `"bo@x"`})}
		return TransactionRequest{ID: NewTransactionID(), Writes: []TransactionWrite{
			{Namespace: "beta", Mutations: []Mutation{m}}, {Namespace: "alpha", Mutations: []Mutation{m}}}}
	}
	lacking := email()
	if result, err = a.Transact(ctx, lacking); !errors.Is(err, ErrTransactionAborted) || result.Decision != txAbort {
		t.Fatalf("column beta lacks: %+v %v", result, err)
	}
	awaitComplete(t, a, lacking.ID)
	_, err = b.ChangeSchema(ctx, "beta", withEmail)
	checkNative(t, err)
	// A participant votes no while it still holds a completed transaction.
	awaitFree(t, a, "alpha")
	awaitFree(t, b, "beta")
	added := email()
	if result, err = a.Transact(ctx, added); err != nil || result.Decision != txCommit {
		t.Fatalf("added column: %+v %v", result, err)
	}
	awaitComplete(t, a, added.ID)
	for name, r := range map[string]*Runtime{"alpha": a, "beta": b} {
		v, err := r.Get(ReadRequest{Namespace: name, Table: "users", PrimaryKey: row(map[string]string{"id": "2"})})
		if err != nil || !v.Found || string(v.Row["email"]) != `"bo@x"` {
			t.Fatalf("%s added row: %+v %v", name, v, err)
		}
	}

	// With beta's owner down, the vote never arrives and the deadline aborts.
	checkNative(t, b.Close())
	two := txRequest(NewTransactionID(), "two")
	wait, cancel := context.WithTimeout(ctx, 2*time.Second)
	result, err = a.Transact(wait, two)
	cancel()
	if !errors.Is(err, ErrTransactionAborted) || result.Decision != txAbort || result.Complete {
		t.Fatalf("deadline: %+v %v", result, err)
	}
	conflict := txRequest(two.ID, "other")
	if _, err = a.Transact(ctx, conflict); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("reused ID: %v", err)
	}
	b = managedOpen(t, bd, txTableConfig("other"), o)
	if done := awaitComplete(t, b, two.ID); done.Decision != txAbort {
		t.Fatal(done)
	}
	v, err := a.Get(ReadRequest{Namespace: "alpha", Key: "key"})
	checkNative(t, err)
	if string(v.Value) != "one" {
		t.Fatalf("aborted value visible: %+v", v)
	}
	if result, err = a.Transact(ctx, two); !errors.Is(err, ErrTransactionAborted) || !result.Complete {
		t.Fatalf("retry after abort: %+v %v", result, err)
	}
	m, err := a.Metrics()
	checkNative(t, err)
	if x := m.Transactions; x.Committed < 3 || x.Aborted < 3 || x.Decision.Count != x.Committed+x.Aborted+x.Undecided || x.Prepare.Count == 0 {
		t.Fatalf("coordinator transaction metrics: %+v", x)
	}
	if m, err = b.Metrics(); err != nil || m.Transactions.Prepare.Count == 0 || m.Transactions.Committed != 0 {
		t.Fatalf("participant transaction metrics: %+v %v", m.Transactions, err)
	}
}
