package cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/testkit"
	"jlite/internal/transfer"
)

// Three independent storage directories and real Raft peers, with a single
// process failure domain. No external account or production credentials.
func txBrokers(t *testing.T) (NodeOptions, []*server.Server) {
	t.Helper()
	o, brokers := threeBrokers(t)
	replicatedControl(t, o, txConfig("owner"))
	return o, brokers
}

// Tests on these brokers step transactions by hand unless they call
// txWorkerOn.
func threeBrokers(t *testing.T) (NodeOptions, []*server.Server) {
	t.Helper()
	txWorkerOff = true
	t.Cleanup(func() { txWorkerOff = false })
	var brokers []*server.Server
	var routes []*url.URL
	var listeners []net.Listener
	for range 3 {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		testkit.Check(t, err)
		listeners = append(listeners, l)
		routes = append(routes, &url.URL{Scheme: "nats-route", Host: l.Addr().String()})
	}

	for i := 0; i < 3; i++ {
		port := listeners[i].Addr().(*net.TCPAddr).Port
		testkit.Check(t, listeners[i].Close())
		opts := &server.Options{ServerName: fmt.Sprintf("tx%d", i), Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), SyncAlways: true, NoLog: true, NoSigs: true, Username: "test", Password: "password", Routes: routes, Cluster: server.ClusterOpts{Name: "tx", Host: "127.0.0.1", Port: port}}
		s, err := server.NewServer(opts)
		testkit.Check(t, err)
		go s.Start()
		t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
		if !s.ReadyForConnections(5 * time.Second) {
			t.Fatal("broker startup")
		}
		brokers = append(brokers, s)

	}
	o := DefaultNodeOptions()
	o.Broker.URL, o.Broker.Username, o.Broker.Password = brokers[0].ClientURL(), "test", "password"
	nc, js, err := transfer.ConnectBroker(o.Broker, "_JLITE_REPLY.setup")
	testkit.Check(t, err)
	defer nc.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	for {
		step, stop := context.WithTimeout(ctx, 2*time.Second)
		_, err = js.CreateStream(step, jetstream.StreamConfig{Name: "TX_READY", Replicas: 3, Subjects: []string{"ready"}})
		stop()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Log("three JetStream peers ready")
	return o, brokers
}

func txConfig(node string) jlite.Config {
	cfg := managedConfig(node)
	cfg.Namespaces = []jlite.Assignment{{Namespace: "alpha", Owner: "owner", Replicas: []string{"replica"}}, {Namespace: "beta", Owner: "other", Replicas: []string{"replica"}}}
	return cfg.Normalized()
}

func provisionDecisions(t *testing.T, r *Runtime) {
	t.Helper()
	js, err := r.controlBroker(t.Context())
	testkit.Check(t, err)
	_, err = js.CreateStream(t.Context(), decisionConfig(r))
	testkit.Check(t, err)
}

func TestTransactionRejectsSingleReplica(t *testing.T) {
	o, _ := txBrokers(t)
	r := managedOpen(t, t.TempDir(), txConfig("owner"), o)
	js, err := r.controlBroker(t.Context())
	testkit.Check(t, err)
	cfg := decisionConfig(r)
	cfg.Replicas = 1
	_, err = js.CreateStream(t.Context(), cfg)
	testkit.Check(t, err)
	site := txSite{r: r}
	if _, err = site.log(t.Context()); !errors.Is(err, jlite.ErrStreamPolicy) {
		t.Fatal(err)
	}
}
