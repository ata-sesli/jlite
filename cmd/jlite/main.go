// jlite serves local namespaces over a Unix control socket.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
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

const usage = "usage: jlite serve|ctl|provision-control"

// serveOptions are the serve command's flags.
type serveOptions struct {
	data, socket, config, node, metricsAddr string
	failoverAfter                           time.Duration
	tlsCert, tlsKey, tlsCA                  string
	maxStore                                int64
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
	f.StringVar(&s.tlsCert, "tls-cert", "", "serve: PEM file with this node's certificate for its embedded NATS server")
	f.StringVar(&s.tlsKey, "tls-key", "", "serve: PEM file with the certificate's private key")
	f.StringVar(&s.tlsCA, "tls-ca", "", "serve: PEM file with the authority of all nodes' certificates")
	f.Int64Var(&s.maxStore, "max-store", 0, "serve: bytes the embedded NATS server may store; from the free disk space when zero")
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

// brokerOptions connects to the external broker, if any, that JLITE_NATS_URL,
// JLITE_NATS_USER and JLITE_NATS_PASSWORD name.
func brokerOptions() jlite.ConnectionOptions {
	o := cluster.DefaultNodeOptions().Broker
	o.URL = os.Getenv("JLITE_NATS_URL")
	o.Username = os.Getenv("JLITE_NATS_USER")
	o.Password = os.Getenv("JLITE_NATS_PASSWORD")
	return o
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
