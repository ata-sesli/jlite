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
	o, _ := txBrokers(t)
	txWorkerOff = false
	ad, bd := t.TempDir(), t.TempDir()
	a := managedOpen(t, ad, txConfig("owner"), o)
	b := managedOpen(t, bd, txConfig("other"), o)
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
	b = managedOpen(t, bd, txConfig("other"), o)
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
}
