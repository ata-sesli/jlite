package main

import (
	"context"
	"errors"
	"time"

	"jlite"
	"jlite/cluster"
)

type command struct {
	OwnershipEpoch uint64 `json:"ownership_epoch,omitempty"`
	Standby        string `json:"standby,omitempty"`
	Revision       uint64 `json:"revision,omitempty"`
	CommitToken    string `json:"commit_token,omitempty"`
	RequestEpoch   uint64 `json:"request_epoch,omitempty"`
	Operation      string `json:"operation"`
	Namespace      string `json:"namespace,omitempty"`
	RequestID      string `json:"request_id,omitempty"`
	Key            string `json:"key,omitempty"`
	Value          string `json:"value,omitempty"`
	MinSequence    uint64 `json:"min_sequence,omitempty"`
	// Transaction is set by "transact"; TransactionID by "transaction" and
	// "await-transaction".
	Transaction   *jlite.TransactionRequest `json:"transaction,omitempty"`
	TransactionID string                    `json:"transaction_id,omitempty"`
	// Subscription and Table name a change subscription.
	Subscription string `json:"subscription,omitempty"`
	Table        string `json:"table,omitempty"`
	// Write is set by "write", Read by "read", Snapshot by "read-snapshot",
	// Searches and Limit by "search", Tables by "change-schema" and Stores
	// by "add-stores" and "remove-stores".
	Write    *jlite.WriteRequest `json:"write,omitempty"`
	Read     *jlite.ReadRequest  `json:"read,omitempty"`
	Snapshot []jlite.ReadRequest `json:"snapshot,omitempty"`
	Searches []jlite.ReadRequest `json:"searches,omitempty"`
	Limit    int                 `json:"limit,omitempty"`
	Tables   []jlite.TableSpec   `json:"tables,omitempty"`
	Stores   []jlite.StoreSpec   `json:"stores,omitempty"`
	// Policy is set by "change-policy".
	Policy *jlite.NamespacePolicy `json:"policy,omitempty"`
	// Assignment is set by "create-namespace".
	Assignment *jlite.Assignment `json:"assignment,omitempty"`
}

func (c command) longWait() bool {
	switch c.Operation {
	case "fence-owner", "revoke-owner", "switchover", "promote", "drain", "put", "delete", "add-standby", "remove-standby", "nominate-standby", "withdraw-standby", "change-policy", "create-namespace", "delete-namespace", "provision-transactions", "provision-changes", "transact", "await-transaction", "write", "change-schema", "add-stores", "remove-stores":
		return true
	}
	return false
}

type response struct {
	Placement *jlite.Placement   `json:"placement,omitempty"`
	Error     string             `json:"error,omitempty"`
	Write     *jlite.WriteResult `json:"write,omitempty"`
	Read      *jlite.ReadResult  `json:"read,omitempty"`
	Status    *jlite.NodeStatus  `json:"status,omitempty"`
	// Transaction is set by the transaction commands, also with an error.
	Transaction *jlite.TransactionResult `json:"transaction,omitempty"`
	// Changes is set by "changes" when a batch arrived.
	Changes *jlite.ChangeBatch `json:"changes,omitempty"`
	// Namespaces is set only by the "namespaces" operation.
	Namespaces []jlite.NodeStatus `json:"namespaces,omitempty"`
	// Metrics is set only by the "metrics" operation.
	Metrics *jlite.Metrics `json:"metrics,omitempty"`
	// Snapshot is set by "read-snapshot".
	Snapshot []jlite.ReadResult `json:"snapshot,omitempty"`
	// Matches is set by "search".
	Matches []jlite.VectorMatch `json:"matches,omitempty"`
	// Schema is set by "schema", SchemaChange by "change-schema",
	// "add-stores" and "remove-stores".
	Schema       *jlite.Schema       `json:"schema,omitempty"`
	SchemaChange *jlite.SchemaResult `json:"schema_change,omitempty"`
}

// readWait bounds a get with a minimum sequence; it stays inside the socket deadline.
const readWait = 3 * time.Second

func applyCommand(ctx context.Context, n *cluster.Runtime, c command) response {
	if r, ok := applyNodeCommand(ctx, n, c); ok {
		return r
	}
	return applyNamespaceCommand(ctx, n, c)
}

// applyNodeCommand applies the commands that need no namespace, and reports
// whether c was one.
func applyNodeCommand(ctx context.Context, n *cluster.Runtime, c command) (response, bool) {
	var r response
	var err error
	switch c.Operation {
	case "drain":
		wait, cancel := context.WithTimeout(ctx, 62*time.Second)
		defer cancel()
		if c.Namespace == "" {
			if err = n.Drain(wait); err == nil {
				r.Namespaces = n.Statuses()
			}
			break
		}
		if err = n.DrainNamespace(wait, c.Namespace); err == nil {
			var s jlite.NodeStatus
			s, err = n.Status(c.Namespace)
			r.Status = &s
		}
	case "create-namespace":
		// The assignment names its namespace. A conflict reports the
		// placement that holds the name.
		if c.Assignment == nil {
			return response{Error: "assignment required"}, true
		}
		var p jlite.Placement
		p, err = n.CreateNamespace(ctx, *c.Assignment)
		if p.Revision != 0 {
			r.Placement = &p
		}
		if err != nil {
			r.Error = err.Error()
		}
		return r, true
	case "namespaces":
		r.Namespaces = n.Statuses()
	case "metrics":
		var m jlite.Metrics
		m, err = n.Metrics()
		r.Metrics = &m
	// Transactions span namespaces and take no namespace argument.
	case "provision-transactions":
		wait, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()
		err = n.ProvisionTransactions(wait)
	case "provision-changes":
		wait, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()
		err = n.ProvisionChanges(wait, jlite.ChangeStreamOptions{})
	case "transact", "transaction", "await-transaction":
		return applyTransactionCommand(ctx, n, c), true
	case "search":
		// Each search names its namespace.
		wait, cancel := context.WithTimeout(ctx, readWait)
		defer cancel()
		r.Matches, err = n.SearchVectors(wait, c.Searches, c.Limit)
	case "read-snapshot":
		// Each read names its namespace.
		wait, cancel := context.WithTimeout(ctx, readWait)
		defer cancel()
		r.Snapshot, err = n.ReadSnapshot(wait, c.Snapshot)
	default:
		return r, false
	}
	if err != nil {
		return response{Error: err.Error()}, true
	}
	return r, true
}

// applyTransactionCommand runs, looks up or waits for a transaction. Its
// result is reported also with an error.
func applyTransactionCommand(ctx context.Context, n *cluster.Runtime, c command) response {
	var t jlite.TransactionResult
	var err error
	switch c.Operation {
	case "transact":
		if c.Transaction == nil {
			return response{Error: "transaction required"}
		}
		// End before the socket deadline so an undecided transaction aborts.
		wait, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()
		t, err = n.Transact(wait, *c.Transaction)
	case "await-transaction":
		wait, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()
		t, err = n.AwaitTransaction(wait, c.TransactionID)
	default:
		wait, cancel := context.WithTimeout(ctx, readWait)
		defer cancel()
		t, err = n.TransactionStatus(wait, c.TransactionID)
	}
	r := response{Transaction: &t}
	if err != nil {
		r.Error = err.Error()
	}
	return r
}

// applyNamespaceCommand applies a command to one namespace; a node hosting
// one namespace needs no namespace argument. An error replaces the reply,
// unless the reply carries a write, a placement or a change batch.
func applyNamespaceCommand(ctx context.Context, n *cluster.Runtime, c command) response {
	if hosted := n.Namespaces(); c.Namespace == "" {
		switch len(hosted) {
		case 0:
			return response{Error: "this node hosts no namespace"}
		case 1:
			c.Namespace = hosted[0]
		default:
			return response{Error: "namespace required: this node hosts several"}
		}
	}
	var r response
	var err error
	switch c.Operation {
	case "placement", "fence-owner", "revoke-owner", "switchover", "promote", "nominate-standby", "withdraw-standby", "add-standby", "remove-standby", "change-policy", "delete-namespace":
		err = applyPlacementCommand(ctx, n, c, &r)
	case "status", "retry-open", "wait-received", "wait-applied":
		err = applyStatusCommand(ctx, n, c, &r)
	case "get", "read":
		err = applyReadCommand(ctx, n, c, &r)
	case "put", "delete", "write":
		err = applyWriteCommand(ctx, n, c, &r)
	case "schema", "change-schema", "add-stores", "remove-stores":
		err = applySchemaCommand(ctx, n, c, &r)
	case "changes", "unsubscribe":
		err = applyChangesCommand(ctx, n, c, &r)
	default:
		err = errors.New("unsupported command")
	}
	if err != nil {
		if r.Write == nil && r.Placement == nil && r.Changes == nil {
			return response{Error: err.Error()}
		}
		r.Error = err.Error()
	}
	return r
}

// applyPlacementCommand reads or changes the namespace's placement.
func applyPlacementCommand(ctx context.Context, n *cluster.Runtime, c command, r *response) error {
	var p jlite.Placement
	var err error
	switch c.Operation {
	case "placement":
		p, err = n.Placement(ctx, c.Namespace)
	case "fence-owner":
		p, err = n.FenceOwner(ctx, c.Namespace, c.Revision)
	case "revoke-owner":
		p, err = n.RevokeOwner(ctx, c.Namespace, c.Revision)
	case "switchover":
		p, err = n.Switchover(ctx, c.Namespace, c.Standby, c.Revision)
	case "promote":
		p, err = n.Promote(ctx, c.Namespace, c.Revision)
	case "nominate-standby":
		p, err = n.NominateStandby(ctx, c.Namespace, c.Standby, c.Revision)
	case "withdraw-standby":
		p, err = n.WithdrawStandby(ctx, c.Namespace, c.Standby, c.Revision)
	case "add-standby":
		p, err = n.AddStandby(ctx, c.Namespace, c.Standby, c.Revision)
	case "remove-standby":
		p, err = n.RemoveStandby(ctx, c.Namespace, c.Standby, c.Revision)
	case "change-policy":
		if c.Policy == nil {
			return errors.New("policy required")
		}
		p, err = n.ChangePolicy(ctx, c.Namespace, *c.Policy, c.Revision)
	case "delete-namespace":
		p, err = n.DeleteNamespace(ctx, c.Namespace, c.Revision)
	}
	if p.Revision != 0 {
		r.Placement = &p
	}
	return err
}

// applyStatusCommand reports the namespace's status, after retrying its open
// or waiting for a commit token.
func applyStatusCommand(ctx context.Context, n *cluster.Runtime, c command, r *response) error {
	switch c.Operation {
	case "retry-open":
		if err := n.RetryOpen(c.Namespace); err != nil {
			return err
		}
	case "wait-received", "wait-applied":
		wait, cancel := context.WithTimeout(ctx, readWait)
		defer cancel()
		var err error
		if c.Operation == "wait-received" {
			err = n.WaitReceived(wait, c.Namespace, c.CommitToken)
		} else {
			err = n.WaitApplied(wait, c.Namespace, c.CommitToken)
		}
		if err != nil {
			return err
		}
	}
	s, err := n.Status(c.Namespace)
	r.Status = &s
	return err
}

// applyReadCommand reads a key, or the read request of "read".
func applyReadCommand(ctx context.Context, n *cluster.Runtime, c command, r *response) error {
	q := jlite.ReadRequest{OwnershipEpoch: c.OwnershipEpoch, Namespace: c.Namespace, Key: c.Key, MinSequence: c.MinSequence, CommitToken: c.CommitToken}
	if c.Operation == "read" {
		if c.Read == nil {
			return errors.New("read request required")
		}
		q = *c.Read
		if q.Namespace == "" {
			q.Namespace = c.Namespace
		}
	}
	wait, cancel := context.WithTimeout(ctx, readWait)
	defer cancel()
	s, err := n.Read(wait, q)
	r.Read = &s
	return err
}

// applyWriteCommand writes a key, deletes one, or applies the write request
// of "write". A committed write is reported also with an error.
func applyWriteCommand(ctx context.Context, n *cluster.Runtime, c command, r *response) error {
	w := jlite.WriteRequest{OwnershipEpoch: c.OwnershipEpoch, Namespace: c.Namespace, RequestID: c.RequestID, RequestEpoch: c.RequestEpoch, Mutations: []jlite.Mutation{{Operation: jlite.Operation(c.Operation), Key: c.Key, Value: []byte(c.Value)}}}
	if c.Operation == "write" {
		if c.Write == nil {
			return errors.New("write request required")
		}
		w = *c.Write
		if w.Namespace == "" {
			w.Namespace = c.Namespace
		}
	}
	s, err := n.Write(ctx, w)
	if s.Sequence > 0 {
		r.Write = &s
	}
	return err
}

// applySchemaCommand reads or changes the namespace's tables and stores.
func applySchemaCommand(ctx context.Context, n *cluster.Runtime, c command, r *response) error {
	if c.Operation == "schema" {
		s, err := n.Schema(c.Namespace)
		r.Schema = &s
		return err
	}
	wait, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	var s jlite.SchemaResult
	var err error
	switch c.Operation {
	case "change-schema":
		s, err = n.ChangeSchema(wait, c.Namespace, c.Tables)
	case "add-stores":
		s, err = n.AddStores(wait, c.Namespace, c.Stores)
	case "remove-stores":
		s, err = n.RemoveStores(wait, c.Namespace, c.Stores)
	}
	r.SchemaChange = &s
	return err
}

// applyChangesCommand delivers and acknowledges one batch of a change
// subscription, or removes the subscription.
func applyChangesCommand(ctx context.Context, n *cluster.Runtime, c command, r *response) error {
	o := jlite.SubscribeOptions{Namespace: c.Namespace, Table: c.Table, Name: c.Subscription}
	if c.Operation == "unsubscribe" {
		return n.Unsubscribe(ctx, o)
	}
	sub, err := n.Subscribe(ctx, o)
	if err != nil {
		return err
	}
	wait, cancel := context.WithTimeout(ctx, readWait)
	b, err := sub.Next(wait)
	cancel()
	switch {
	case errors.Is(err, jlite.ErrNoChange):
		return nil
	case err != nil:
		return err
	}
	r.Changes = &b
	return sub.Ack(ctx, b)
}
