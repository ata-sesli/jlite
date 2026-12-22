package jlite

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

// Experimental. Distributed transactions run under fixed ownership: each
// participant keeps its current owner while the transaction is open, and
// unplanned promotion stays disabled. A participant that becomes unavailable
// after a decision blocks completion rather than weakening atomicity.

// ErrTransactionAborted reports a durable abort decision.
var ErrTransactionAborted = errors.New("transaction aborted")

// ErrTransactionUndecided reports a transaction without a durable decision
// yet. Retry with the same ID, or read it with TransactionStatus.
var ErrTransactionUndecided = errors.New("transaction outcome not decided")

// TransactionRequest applies one bounded mutation batch to each of 2–16
// namespaces, all or none. ID is 32 lowercase hex characters, chosen by the
// caller before the first attempt and never reused for different content.
type TransactionRequest struct {
	ID     string             `json:"id"`
	Writes []TransactionWrite `json:"writes"`
}

// TransactionWrite is one participant's ordered mutations of one member:
// main or one store.
type TransactionWrite struct {
	Namespace string     `json:"namespace"`
	Mutations []Mutation `json:"mutations"`
}

// TransactionResult reports the durable decision. Complete means every
// participant resolved it; until then, participants can show different
// stages of the outcome. Tokens maps each namespace that has applied a
// committed transaction to a commit token: a read of that namespace with the
// token waits until it includes the transaction.
type TransactionResult struct {
	ID       string            `json:"id"`
	Decision string            `json:"decision,omitempty"`
	Complete bool              `json:"complete,omitempty"`
	Tokens   map[string]string `json:"tokens,omitempty"`
}

// NewTransactionID returns a random transaction ID.
func NewTransactionID() string {
	id := RandomTransactionID()
	return hex.EncodeToString(id[:])
}

// RandomTransactionID returns a random nonzero transaction ID.
func RandomTransactionID() [16]byte {
	var id [16]byte
	for id == ([16]byte{}) {
		rand.Read(id[:])
	}
	return id
}

// ParseTransactionID parses an ID in the lowercase hex form NewTransactionID
// returns.
func ParseTransactionID(s string) ([16]byte, error) {
	var id [16]byte
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != len(id) || s != strings.ToLower(s) {
		return id, fmt.Errorf("%w: transaction ID must be 32 lowercase hex characters", ErrInvalidRequest)
	}
	copy(id[:], b)
	if id == ([16]byte{}) {
		return id, fmt.Errorf("%w: zero transaction ID", ErrInvalidRequest)
	}
	return id, nil
}

// Validate checks the request shape and each participant's batch.
func (r TransactionRequest) Validate(l Limits) error {
	if _, err := ParseTransactionID(r.ID); err != nil {
		return err
	}
	if len(r.Writes) < 2 || len(r.Writes) > 16 {
		return fmt.Errorf("%w: a transaction spans 2 to 16 namespaces", ErrInvalidRequest)
	}
	seen := map[string]bool{}
	for _, w := range r.Writes {
		if seen[w.Namespace] {
			return fmt.Errorf("%w: namespace %s appears twice", ErrInvalidRequest, w.Namespace)
		}
		seen[w.Namespace] = true
		write := WriteRequest{Namespace: w.Namespace, RequestID: r.ID, Mutations: w.Mutations}
		if err := write.Validate(l); err != nil {
			return err
		}
		if len(write.Members()) != 1 {
			return fmt.Errorf("%w: a transaction changes one member of a namespace", ErrInvalidRequest)
		}
	}
	return nil
}
