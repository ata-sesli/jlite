// jlite serves local namespaces over a Unix control socket.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	"jlite"
)

const demoNamespace = "project:alpha"
const defaultSocket = "/run/jlite/control.sock"

func demoConfig(node string) jlite.Config {
	return jlite.Config{NodeID: node, Nodes: []string{"owner"}, Namespaces: []jlite.Assignment{{Namespace: demoNamespace, Owner: "owner"}}, Limits: jlite.DefaultLimits()}
}

// loadConfig returns the cluster file's assignments, or the demo's when path is empty.
func loadConfig(path, node string) (jlite.Config, error) {
	if path == "" {
		c := demoConfig(node)
		return c, c.Validate()
	}
	return jlite.LoadConfig(path, node)
}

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
	// Transaction is set by "transact"; TransactionID by "transaction".
	Transaction   *jlite.TransactionRequest `json:"transaction,omitempty"`
	TransactionID string                    `json:"transaction_id,omitempty"`
	// Subscription and Table name a change subscription.
	Subscription string `json:"subscription,omitempty"`
	Table        string `json:"table,omitempty"`
	// Write is set by "write", Read by "read", Searches and Limit by
	// "search", Tables by "change-schema" and Stores by "add-stores".
	Write    *jlite.WriteRequest `json:"write,omitempty"`
	Read     *jlite.ReadRequest  `json:"read,omitempty"`
	Searches []jlite.ReadRequest `json:"searches,omitempty"`
	Limit    int                 `json:"limit,omitempty"`
	Tables   []jlite.TableSpec   `json:"tables,omitempty"`
	Stores   []jlite.StoreSpec   `json:"stores,omitempty"`
}

func (c command) longWait() bool {
	switch c.Operation {
	case "fence-owner", "revoke-owner", "switchover", "promote", "drain", "put", "delete", "add-standby", "remove-standby", "nominate-standby", "withdraw-standby", "provision-transactions", "provision-changes", "transact", "write", "change-schema", "add-stores":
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
	// Transaction is set by "transact" and "transaction", also with an error.
	Transaction *jlite.TransactionResult `json:"transaction,omitempty"`
	// Changes is set by "changes" when a batch arrived.
	Changes *jlite.ChangeBatch `json:"changes,omitempty"`
	// Namespaces is set only by the "namespaces" operation.
	Namespaces []jlite.NodeStatus `json:"namespaces,omitempty"`
	// Metrics is set only by the "metrics" operation.
	Metrics *jlite.Metrics `json:"metrics,omitempty"`
	// Matches is set by "search".
	Matches []jlite.VectorMatch `json:"matches,omitempty"`
	// Schema is set by "schema", SchemaChange by "change-schema" and
	// "add-stores".
	Schema       *jlite.Schema       `json:"schema,omitempty"`
	SchemaChange *jlite.SchemaResult `json:"schema_change,omitempty"`
}

// readWait bounds a get with a minimum sequence; it stays inside the socket deadline.
const readWait = 3 * time.Second

func applyCommand(ctx context.Context, n *jlite.Runtime, c command) response {
	r := response{}
	if c.Operation == "drain" {
		wait, cancel := context.WithTimeout(ctx, 62*time.Second)
		defer cancel()
		if c.Namespace != "" {
			if err := n.DrainNamespace(wait, c.Namespace); err != nil {
				return response{Error: err.Error()}
			}
			s, err := n.Status(c.Namespace)
			if err != nil {
				return response{Error: err.Error()}
			}
			r.Status = &s
			return r
		}
		if err := n.Drain(wait); err != nil {
			return response{Error: err.Error()}
		}
		r.Namespaces = n.Statuses()
		return r
	}
	if c.Operation == "namespaces" {
		r.Namespaces = n.Statuses()
		return r
	}
	if c.Operation == "metrics" {
		m, err := n.Metrics()
		if err != nil {
			return response{Error: err.Error()}
		}
		r.Metrics = &m
		return r
	}
	// Transactions span namespaces and take no namespace argument.
	switch c.Operation {
	case "provision-transactions":
		wait, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()
		if err := n.ProvisionTransactions(wait); err != nil {
			return response{Error: err.Error()}
		}
		return r
	case "provision-changes":
		wait, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()
		if err := n.ProvisionChanges(wait, jlite.ChangeStreamOptions{}); err != nil {
			return response{Error: err.Error()}
		}
		return r
	case "transact", "transaction":
		var t jlite.TransactionResult
		var err error
		if c.Operation == "transact" {
			if c.Transaction == nil {
				return response{Error: "transaction required"}
			}
			// End before the socket deadline so an undecided transaction aborts.
			wait, cancel := context.WithTimeout(ctx, 60*time.Second)
			defer cancel()
			t, err = n.Transact(wait, *c.Transaction)
		} else {
			wait, cancel := context.WithTimeout(ctx, readWait)
			defer cancel()
			t, err = n.TransactionStatus(wait, c.TransactionID)
		}
		r.Transaction = &t
		if err != nil {
			r.Error = err.Error()
		}
		return r
	case "search":
		// Each search names its namespace.
		wait, cancel := context.WithTimeout(ctx, readWait)
		defer cancel()
		m, err := n.SearchVectors(wait, c.Searches, c.Limit)
		if err != nil {
			return response{Error: err.Error()}
		}
		r.Matches = m
		return r
	}
	// A node hosting one namespace needs no namespace argument.
	if hosted := n.Namespaces(); c.Namespace == "" && len(hosted) == 1 {
		c.Namespace = hosted[0]
	}
	if c.Namespace == "" {
		return response{Error: "namespace required: this node hosts several"}
	}
	var err error
	switch c.Operation {
	case "placement", "fence-owner", "revoke-owner", "switchover", "promote", "nominate-standby", "withdraw-standby", "add-standby", "remove-standby":
		var p jlite.Placement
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
		}
		if p.Revision != 0 {
			r.Placement = &p
		}
	case "status", "retry-open":
		if c.Operation == "retry-open" {
			if err := n.RetryOpen(c.Namespace); err != nil {
				return response{Error: err.Error()}
			}
		}
		var s jlite.NodeStatus
		s, err = n.Status(c.Namespace)
		r.Status = &s
	case "get":
		var s jlite.ReadResult
		wait, cancel := context.WithTimeout(ctx, readWait)
		s, err = n.Read(wait, jlite.ReadRequest{OwnershipEpoch: c.OwnershipEpoch, Namespace: c.Namespace, Key: c.Key, MinSequence: c.MinSequence, CommitToken: c.CommitToken})
		cancel()
		r.Read = &s
	case "wait-received", "wait-applied":
		wait, cancel := context.WithTimeout(ctx, readWait)
		defer cancel()
		if c.Operation == "wait-received" {
			err = n.WaitReceived(wait, c.Namespace, c.CommitToken)
		} else {
			err = n.WaitApplied(wait, c.Namespace, c.CommitToken)
		}
		if err == nil {
			var s jlite.NodeStatus
			s, err = n.Status(c.Namespace)
			r.Status = &s
		}
	case "put", "delete":
		var s jlite.WriteResult
		value := []byte(c.Value)
		s, err = n.Write(ctx, jlite.WriteRequest{OwnershipEpoch: c.OwnershipEpoch, Namespace: c.Namespace, RequestID: c.RequestID, RequestEpoch: c.RequestEpoch, Mutations: []jlite.Mutation{{Operation: jlite.Operation(c.Operation), Key: c.Key, Value: value}}})
		if s.Sequence > 0 {
			r.Write = &s
		}
	case "write":
		if c.Write == nil {
			return response{Error: "write request required"}
		}
		w := *c.Write
		if w.Namespace == "" {
			w.Namespace = c.Namespace
		}
		var s jlite.WriteResult
		s, err = n.Write(ctx, w)
		if s.Sequence > 0 {
			r.Write = &s
		}
	case "read":
		if c.Read == nil {
			return response{Error: "read request required"}
		}
		q := *c.Read
		if q.Namespace == "" {
			q.Namespace = c.Namespace
		}
		var s jlite.ReadResult
		wait, cancel := context.WithTimeout(ctx, readWait)
		s, err = n.Read(wait, q)
		cancel()
		r.Read = &s
	case "schema":
		var s jlite.Schema
		s, err = n.Schema(c.Namespace)
		r.Schema = &s
	case "change-schema":
		wait, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()
		var s jlite.SchemaResult
		s, err = n.ChangeSchema(wait, c.Namespace, c.Tables)
		r.SchemaChange = &s
	case "add-stores":
		wait, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()
		var s jlite.SchemaResult
		s, err = n.AddStores(wait, c.Namespace, c.Stores)
		r.SchemaChange = &s
	case "changes":
		// Deliver and acknowledge one batch.
		o := jlite.SubscribeOptions{Namespace: c.Namespace, Table: c.Table, Name: c.Subscription}
		var sub *jlite.Subscription
		if sub, err = n.Subscribe(ctx, o); err != nil {
			break
		}
		wait, cancel := context.WithTimeout(ctx, readWait)
		b, nextErr := sub.Next(wait)
		cancel()
		switch {
		case errors.Is(nextErr, jlite.ErrNoChange):
		case nextErr != nil:
			err = nextErr
		default:
			r.Changes = &b
			err = sub.Ack(ctx, b)
		}
	case "unsubscribe":
		err = n.Unsubscribe(ctx, jlite.SubscribeOptions{Namespace: c.Namespace, Table: c.Table, Name: c.Subscription})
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

func serveSocket(ctx context.Context, path string, n *jlite.Runtime) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return err
	}
	defer listener.Close()
	if err := os.Chmod(path, 0600); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { listener.Close() })
	defer stop()
	var workers sync.WaitGroup
	defer workers.Wait()
	slots := make(chan struct{}, 16)
	for {
		conn, err := listener.AcceptUnix()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		select {
		case slots <- struct{}{}:
		default:
			conn.Close()
			continue
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			defer func() { <-slots }()
			defer conn.Close()
			cancel := context.AfterFunc(ctx, func() { conn.Close() })
			defer cancel()
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			// A transaction carries up to 16 batches.
			decoder := json.NewDecoder(io.LimitReader(conn, 2<<20+1))
			decoder.DisallowUnknownFields()
			var c command
			err := decoder.Decode(&c)
			if err == nil {
				var extra any
				if e := decoder.Decode(&extra); e != io.EOF {
					err = errors.New("expected one command")
				}
			}
			reply := response{}
			if err != nil {
				reply.Error = "invalid command JSON"
			} else {
				if c.longWait() {
					_ = conn.SetDeadline(time.Now().Add(65 * time.Second))
				}
				reply = applyCommand(ctx, n, c)
			}
			_ = json.NewEncoder(conn).Encode(reply)
		}()
	}
}

// readTransaction reads a TransactionRequest from a file, or "-" for stdin.
// A missing ID is generated; the result reports it for retries.
func readTransaction(path string) (jlite.TransactionRequest, error) {
	var t jlite.TransactionRequest
	if err := readJSON(path, "transaction", &t); err != nil {
		return t, err
	}
	if t.ID == "" {
		t.ID = jlite.NewTransactionID()
	}
	return t, nil
}

// readJSON decodes one JSON value of the named kind from a file, or "-" for
// stdin.
func readJSON(path, kind string, v any) error {
	in := os.Stdin
	if path != "-" {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		in = f
	}
	decoder := json.NewDecoder(io.LimitReader(in, 2<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(v); err != nil {
		return fmt.Errorf("invalid %s JSON: %w", kind, err)
	}
	return nil
}

func requestSocket(path string, c command) (response, error) {
	conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return response{}, err
	}
	defer conn.Close()
	timeout := 6 * time.Second
	if c.longWait() {
		timeout = 66 * time.Second
	}
	_ = conn.SetDeadline(time.Now().Add(timeout))
	if err := json.NewEncoder(conn).Encode(c); err != nil {
		return response{}, err
	}
	if err := conn.CloseWrite(); err != nil {
		return response{}, err
	}
	var r response
	err = json.NewDecoder(io.LimitReader(conn, 2<<20)).Decode(&r)
	return r, err
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: jlite serve|ctl")
	}
	f := flag.NewFlagSet(args[0], flag.ContinueOnError)
	data := f.String("data", "/data", "persistent database directory")
	socket := f.String("socket", defaultSocket, "local Unix control socket")
	node := f.String("node", "", "local node identity (demo: owner)")
	config := f.String("config", "", "cluster configuration file; the built-in demo when empty")
	metricsAddr := f.String("metrics-addr", "", "serve: address for a Prometheus /metrics endpoint; none when empty")
	failoverAfter := f.Duration("failover-after", 0, "serve: take over a namespace whose owner has been unreachable this long, when nominated; off when zero")
	namespace := f.String("namespace", "", "ctl: target namespace; optional when the node hosts one")
	token := f.String("token", "", "ctl: minimum native commit token for get")
	grant := f.Uint64("ownership-epoch", 0, "ctl: expected ownership epoch for get, put or delete")
	epoch := f.Uint64("request-epoch", 0, "ctl: request epoch for put and delete")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	switch args[0] {
	case "serve":
		if err := os.MkdirAll(*data, 0700); err != nil {
			return err
		}
		o := jlite.DefaultNodeOptions()
		o.Broker.URL = os.Getenv("JLITE_NATS_URL")
		o.Broker.Username = os.Getenv("JLITE_NATS_USER")
		o.Broker.Password = os.Getenv("JLITE_NATS_PASSWORD")
		o.FailoverAfter = *failoverAfter
		cfg, err := loadConfig(*config, *node)
		if err != nil {
			return err
		}
		n, err := jlite.OpenRuntime(*data, cfg, o)
		if err != nil {
			return err
		}
		for _, s := range n.Statuses() {
			if s.Blocked != "" {
				fmt.Fprintf(os.Stderr, "namespace %s unavailable: %s\n", s.Namespace, s.Blocked)
			}
		}
		if *metricsAddr != "" {
			ln, err := net.Listen("tcp", *metricsAddr)
			if err != nil {
				return errors.Join(err, n.Close())
			}
			defer serveMetrics(ln, n)()
		}
		err = serveSocket(ctx, *socket, n)
		return errors.Join(err, n.Close())
	case "ctl":
		a := f.Args()
		if len(a) == 0 {
			return errors.New("usage: jlite ctl [--socket path] [--namespace name] namespaces|metrics|drain|status|placement|nominate-standby node revision|withdraw-standby node revision|fence-owner revision|revoke-owner revision|switchover node revision|promote revision|add-standby node revision|remove-standby node revision|retry-open|get key [min-sequence]|wait-received token|wait-applied token|put request-id key value|delete request-id key|provision-transactions|transact file|transaction id|provision-changes|changes subscription [table]|unsubscribe subscription [table]|write file|read file|search limit file|schema|change-schema file|add-stores file")
		}
		if *grant != 0 && a[0] != "get" && a[0] != "put" && a[0] != "delete" {
			return errors.New("--ownership-epoch requires get, put or delete")
		}
		c := command{OwnershipEpoch: *grant, Operation: a[0], Namespace: *namespace, CommitToken: *token, RequestEpoch: *epoch}
		if *token != "" && a[0] != "get" {
			return errors.New("--token requires get")
		}
		if *epoch != 0 && a[0] != "put" && a[0] != "delete" {
			return errors.New("--request-epoch requires put or delete")
		}
		switch {
		case (a[0] == "namespaces" || a[0] == "metrics" || a[0] == "drain" || a[0] == "provision-transactions" || a[0] == "provision-changes") && len(a) == 1:
		case (a[0] == "changes" || a[0] == "unsubscribe") && (len(a) == 2 || len(a) == 3):
			c.Subscription = a[1]
			if len(a) == 3 {
				c.Table = a[2]
			}
		case a[0] == "transact" && len(a) == 2:
			t, err := readTransaction(a[1])
			if err != nil {
				return err
			}
			c.Transaction = &t
		case a[0] == "transaction" && len(a) == 2:
			c.TransactionID = a[1]
		case a[0] == "write" && len(a) == 2:
			c.Write = new(jlite.WriteRequest)
			if err := readJSON(a[1], "write", c.Write); err != nil {
				return err
			}
		case a[0] == "read" && len(a) == 2:
			c.Read = new(jlite.ReadRequest)
			if err := readJSON(a[1], "read", c.Read); err != nil {
				return err
			}
		case a[0] == "search" && len(a) == 3:
			limit, err := strconv.Atoi(a[1])
			if err != nil || limit <= 0 {
				return errors.New("invalid search limit")
			}
			c.Limit = limit
			if err := readJSON(a[2], "search", &c.Searches); err != nil {
				return err
			}
		case a[0] == "change-schema" && len(a) == 2:
			if err := readJSON(a[1], "schema", &c.Tables); err != nil {
				return err
			}
		case a[0] == "add-stores" && len(a) == 2:
			if err := readJSON(a[1], "stores", &c.Stores); err != nil {
				return err
			}
		case a[0] == "schema" && len(a) == 1:
		case (a[0] == "fence-owner" || a[0] == "revoke-owner" || a[0] == "promote") && len(a) == 2:
			rev, err := strconv.ParseUint(a[1], 10, 64)
			if err != nil || rev == 0 {
				return errors.New("invalid assignment revision")
			}
			c.Revision = rev
		case (a[0] == "nominate-standby" || a[0] == "withdraw-standby" || a[0] == "add-standby" || a[0] == "remove-standby" || a[0] == "switchover") && len(a) == 3:
			rev, err := strconv.ParseUint(a[2], 10, 64)
			if err != nil || rev == 0 {
				return errors.New("invalid assignment revision")
			}
			c.Standby, c.Revision = a[1], rev
		case (a[0] == "status" || a[0] == "placement" || a[0] == "retry-open") && len(a) == 1:
		case (a[0] == "wait-received" || a[0] == "wait-applied") && len(a) == 2:
			c.CommitToken = a[1]
		case a[0] == "get" && len(a) == 2:
			c.Key = a[1]
		case a[0] == "get" && len(a) == 3:
			c.Key = a[1]
			var err error
			if c.MinSequence, err = strconv.ParseUint(a[2], 10, 64); err != nil {
				return errors.New("invalid minimum sequence")
			}
		case a[0] == "put" && len(a) == 4:
			c.RequestID, c.Key, c.Value = a[1], a[2], a[3]
		case a[0] == "delete" && len(a) == 3:
			c.RequestID, c.Key = a[1], a[2]
		default:
			return errors.New("invalid control arguments")
		}
		r, err := requestSocket(*socket, c)
		if err != nil {
			return err
		}
		if err := json.NewEncoder(os.Stdout).Encode(r); err != nil {
			return err
		}
		if r.Error != "" {
			return errors.New(r.Error)
		}
		return nil
	default:
		return errors.New("usage: jlite serve|ctl")
	}
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// serveMetrics serves the runtime's metrics in the Prometheus text format at
// /metrics until stop is called.
func serveMetrics(ln net.Listener, n *jlite.Runtime) (stop func()) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		m, err := n.Metrics()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_ = m.WritePrometheus(w)
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	return func() { _ = srv.Close() }
}
