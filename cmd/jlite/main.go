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
	"jlite/cluster"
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
	// "search", Tables by "change-schema" and Stores by "add-stores" and
	// "remove-stores".
	Write    *jlite.WriteRequest `json:"write,omitempty"`
	Read     *jlite.ReadRequest  `json:"read,omitempty"`
	Searches []jlite.ReadRequest `json:"searches,omitempty"`
	Limit    int                 `json:"limit,omitempty"`
	Tables   []jlite.TableSpec   `json:"tables,omitempty"`
	Stores   []jlite.StoreSpec   `json:"stores,omitempty"`
}

func (c command) longWait() bool {
	switch c.Operation {
	case "fence-owner", "revoke-owner", "switchover", "promote", "drain", "put", "delete", "add-standby", "remove-standby", "nominate-standby", "withdraw-standby", "provision-transactions", "provision-changes", "transact", "write", "change-schema", "add-stores", "remove-stores":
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
	case "transact", "transaction":
		var t jlite.TransactionResult
		if c.Operation == "transact" {
			if c.Transaction == nil {
				return response{Error: "transaction required"}, true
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
		return r, true
	case "search":
		// Each search names its namespace.
		wait, cancel := context.WithTimeout(ctx, readWait)
		defer cancel()
		r.Matches, err = n.SearchVectors(wait, c.Searches, c.Limit)
	default:
		return r, false
	}
	if err != nil {
		return response{Error: err.Error()}, true
	}
	return r, true
}

// applyNamespaceCommand applies a command to one namespace; a node hosting
// one namespace needs no namespace argument.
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
	r := response{}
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
	case "remove-stores":
		wait, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()
		var s jlite.SchemaResult
		s, err = n.RemoveStores(wait, c.Namespace, c.Stores)
		r.SchemaChange = &s
	case "changes":
		// Deliver and acknowledge one batch.
		o := jlite.SubscribeOptions{Namespace: c.Namespace, Table: c.Table, Name: c.Subscription}
		var sub *cluster.Subscription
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
	if p.Revision != 0 {
		r.Placement = &p
	}
	if err != nil {
		if r.Write == nil && r.Placement == nil && r.Changes == nil {
			return response{Error: err.Error()}
		}
		r.Error = err.Error()
	}
	return r
}

func serveSocket(ctx context.Context, path string, n *cluster.Runtime) error {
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

const usage = "usage: jlite serve|ctl|provision-control"

const ctlUsage = "usage: jlite ctl [--socket path] [--namespace name] namespaces|metrics|drain|status|placement|nominate-standby node revision|withdraw-standby node revision|fence-owner revision|revoke-owner revision|switchover node revision|promote revision|add-standby node revision|remove-standby node revision|retry-open|get key [min-sequence]|wait-received token|wait-applied token|put request-id key value|delete request-id key|provision-transactions|transact file|transaction id|provision-changes|changes subscription [table]|unsubscribe subscription [table]|write file|read file|search limit file|schema|change-schema file|add-stores file|remove-stores file"

// serveOptions are the serve command's flags.
type serveOptions struct {
	data, socket, config, node, metricsAddr string
	failoverAfter                           time.Duration
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	var s serveOptions
	f := flag.NewFlagSet(args[0], flag.ContinueOnError)
	f.StringVar(&s.data, "data", "/data", "persistent database directory")
	f.StringVar(&s.socket, "socket", defaultSocket, "local Unix control socket")
	f.StringVar(&s.node, "node", "", "local node identity (demo: owner)")
	f.StringVar(&s.config, "config", "", "cluster configuration file; the built-in demo when empty")
	f.StringVar(&s.metricsAddr, "metrics-addr", "", "serve: address for a Prometheus /metrics endpoint; none when empty")
	f.DurationVar(&s.failoverAfter, "failover-after", 0, "serve: take over a namespace whose owner has been unreachable this long, when nominated; off when zero")
	var c command
	f.StringVar(&c.Namespace, "namespace", "", "ctl: target namespace; optional when the node hosts one")
	f.StringVar(&c.CommitToken, "token", "", "ctl: minimum native commit token for get")
	f.Uint64Var(&c.OwnershipEpoch, "ownership-epoch", 0, "ctl: expected ownership epoch for get, put or delete")
	f.Uint64Var(&c.RequestEpoch, "request-epoch", 0, "ctl: request epoch for put and delete")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	switch args[0] {
	case "serve":
		return serve(ctx, s)
	case "ctl":
		if err := parseCtl(f.Args(), &c); err != nil {
			return err
		}
		return ctl(s.socket, c)
	case "provision-control":
		if s.config == "" {
			return errors.New("usage: jlite provision-control --config file --node name")
		}
		cfg, err := loadConfig(s.config, s.node)
		if err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		return cluster.ProvisionControl(ctx, cfg, brokerOptions())
	}
	return errors.New(usage)
}

// brokerOptions connects to the broker that JLITE_NATS_URL,
// JLITE_NATS_USER and JLITE_NATS_PASSWORD name.
func brokerOptions() jlite.ConnectionOptions {
	o := cluster.DefaultNodeOptions().Broker
	o.URL = os.Getenv("JLITE_NATS_URL")
	o.Username = os.Getenv("JLITE_NATS_USER")
	o.Password = os.Getenv("JLITE_NATS_PASSWORD")
	return o
}

func serve(ctx context.Context, s serveOptions) error {
	if err := os.MkdirAll(s.data, 0700); err != nil {
		return err
	}
	o := cluster.DefaultNodeOptions()
	o.Broker = brokerOptions()
	o.FailoverAfter = s.failoverAfter
	cfg, err := loadConfig(s.config, s.node)
	if err != nil {
		return err
	}
	n, err := cluster.OpenRuntime(s.data, cfg, o)
	if err != nil {
		return err
	}
	for _, st := range n.Statuses() {
		if st.Blocked != "" {
			fmt.Fprintf(os.Stderr, "namespace %s unavailable: %s\n", st.Namespace, st.Blocked)
		}
	}
	if s.metricsAddr != "" {
		ln, err := net.Listen("tcp", s.metricsAddr)
		if err != nil {
			return errors.Join(err, n.Close())
		}
		defer serveMetrics(ln, n)()
	}
	err = serveSocket(ctx, s.socket, n)
	return errors.Join(err, n.Close())
}

// parseCtl completes c, which holds the ctl flags, from the operation and
// its arguments.
func parseCtl(a []string, c *command) error {
	if len(a) == 0 {
		return errors.New(ctlUsage)
	}
	op, n := a[0], len(a)
	c.Operation = op
	if c.OwnershipEpoch != 0 && op != "get" && op != "put" && op != "delete" {
		return errors.New("--ownership-epoch requires get, put or delete")
	}
	if c.CommitToken != "" && op != "get" {
		return errors.New("--token requires get")
	}
	if c.RequestEpoch != 0 && op != "put" && op != "delete" {
		return errors.New("--request-epoch requires put or delete")
	}
	var err error
	switch {
	case (op == "namespaces" || op == "metrics" || op == "drain" || op == "provision-transactions" || op == "provision-changes") && n == 1:
	case (op == "status" || op == "placement" || op == "retry-open" || op == "schema") && n == 1:
	case (op == "changes" || op == "unsubscribe") && (n == 2 || n == 3):
		c.Subscription = a[1]
		if n == 3 {
			c.Table = a[2]
		}
	case op == "transact" && n == 2:
		var t jlite.TransactionRequest
		t, err = readTransaction(a[1])
		c.Transaction = &t
	case op == "transaction" && n == 2:
		c.TransactionID = a[1]
	case op == "write" && n == 2:
		c.Write = new(jlite.WriteRequest)
		err = readJSON(a[1], "write", c.Write)
	case op == "read" && n == 2:
		c.Read = new(jlite.ReadRequest)
		err = readJSON(a[1], "read", c.Read)
	case op == "search" && n == 3:
		if c.Limit, err = strconv.Atoi(a[1]); err != nil || c.Limit <= 0 {
			return errors.New("invalid search limit")
		}
		err = readJSON(a[2], "search", &c.Searches)
	case op == "change-schema" && n == 2:
		err = readJSON(a[1], "schema", &c.Tables)
	case (op == "add-stores" || op == "remove-stores") && n == 2:
		err = readJSON(a[1], "stores", &c.Stores)
	case (op == "fence-owner" || op == "revoke-owner" || op == "promote") && n == 2:
		c.Revision, err = parseRevision(a[1])
	case (op == "nominate-standby" || op == "withdraw-standby" || op == "add-standby" || op == "remove-standby" || op == "switchover") && n == 3:
		c.Standby = a[1]
		c.Revision, err = parseRevision(a[2])
	case (op == "wait-received" || op == "wait-applied") && n == 2:
		c.CommitToken = a[1]
	case op == "get" && (n == 2 || n == 3):
		c.Key = a[1]
		if n == 3 {
			if c.MinSequence, err = strconv.ParseUint(a[2], 10, 64); err != nil {
				return errors.New("invalid minimum sequence")
			}
		}
	case op == "put" && n == 4:
		c.RequestID, c.Key, c.Value = a[1], a[2], a[3]
	case op == "delete" && n == 3:
		c.RequestID, c.Key = a[1], a[2]
	default:
		return errors.New("invalid control arguments")
	}
	return err
}

func parseRevision(s string) (uint64, error) {
	rev, err := strconv.ParseUint(s, 10, 64)
	if err != nil || rev == 0 {
		return 0, errors.New("invalid assignment revision")
	}
	return rev, nil
}

// ctl sends c to the node's socket and prints the reply; a reply error
// fails the command.
func ctl(socket string, c command) error {
	r, err := requestSocket(socket, c)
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
func serveMetrics(ln net.Listener, n *cluster.Runtime) (stop func()) {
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
