package cluster

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"jlite"
	"jlite/internal/testkit"
)

// embeddedNodes are the nodes of managedConfig, each with its own server.
var embeddedNodes = []string{"owner", "replica", "other"}

func serverOptions(t *testing.T) ServerOptions {
	return ServerOptions{Password: "peers", MaxStore: 64 << 30, Log: t.Logf}
}

// authorityTLS returns a function that issues the certificate of one node
// for loopback, and accepts only peers of the same new authority.
func authorityTLS(t *testing.T) func(node string) *tls.Config {
	t.Helper()
	issue := testkit.Authority(t)
	return func(node string) *tls.Config {
		cert, key, ca := issue(node)
		pair, err := tls.X509KeyPair(cert, key)
		testkit.Check(t, err)
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM(ca)
		return &tls.Config{RootCAs: pool, Certificates: []tls.Certificate{pair}}
	}
}

// openEmbedded opens the nodes at once, since each waits for the others.
func openEmbedded(t *testing.T, ctx context.Context, dirs map[string]string, open func(node string) (jlite.Config, ServerOptions)) map[string]*Runtime {
	t.Helper()
	var mu sync.Mutex
	var wg sync.WaitGroup
	nodes := map[string]*Runtime{}
	for node, dir := range dirs {
		wg.Go(func() {
			cfg, s := open(node)
			r, err := OpenEmbedded(ctx, dir, cfg, DefaultNodeOptions(), s)
			if err != nil {
				t.Errorf("open %s: %v", node, err)
				return
			}
			t.Cleanup(func() {
				if err := r.Close(); err != nil {
					t.Error(err)
				}
			})
			mu.Lock()
			nodes[node] = r
			mu.Unlock()
		})
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	return nodes
}

// Three nodes form their own JetStream cluster: no broker is started or
// provisioned for them, the cluster survives one node, and a node that comes
// back finds its streams.
func TestEmbeddedCluster(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	addresses, issue := testkit.LoopbackAddresses(t, embeddedNodes...), authorityTLS(t)
	open := func(node string) (jlite.Config, ServerOptions) {
		cfg, s := managedConfig(node), serverOptions(t)
		cfg.Addresses, s.TLS = addresses, issue(node)
		s.Log = func(format string, args ...any) {
			line := fmt.Sprintf(format, args...)
			t.Logf("%s: %s", node, line)
			// Servers must find each other by the names in the certificates,
			// not by the addresses they see.
			if strings.Contains(line, "TLS") {
				t.Errorf("%s: route refused", node)
			}
		}
		return cfg, s
	}
	dirs := map[string]string{}
	for _, node := range embeddedNodes {
		dirs[node] = t.TempDir()
	}
	nodes := openEmbedded(t, ctx, dirs, open)
	control, err := nodes["owner"].control(ctx, false)
	testkit.Check(t, err)
	if n := control.CachedInfo().Config.Replicas; n != 3 {
		t.Fatalf("control stream has %d replicas", n)
	}
	testkit.Check(t, nodes["owner"].ProvisionTransactions(ctx))
	write := func(r *Runtime, id string) string {
		t.Helper()
		req := testkit.Write()
		req.RequestID, req.Mutations[0].Key = id, id
		var token string
		eventually(t, ctx, "write "+id, func() error {
			v, err := r.Write(ctx, req)
			token = v.CommitToken
			return err
		})
		return token
	}
	read := func(r *Runtime, key, token string) {
		t.Helper()
		eventually(t, ctx, "read "+key, func() error {
			v, err := r.Read(ctx, jlite.ReadRequest{Namespace: testkit.Write().Namespace, Key: key, CommitToken: token})
			if err == nil && !v.Found {
				err = errors.New("missing")
			}
			return err
		})
	}
	// A node without a copy forwards both over the servers' routes.
	read(nodes["replica"], "first", write(nodes["other"], "first"))

	testkit.Check(t, nodes["other"].Close())
	read(nodes["replica"], "second", write(nodes["owner"], "second"))
	back := openEmbedded(t, ctx, map[string]string{"other": dirs["other"]}, open)
	read(nodes["replica"], "third", write(back["other"], "third"))

	// All stop and start again: the streams are on the nodes' own disks.
	for _, r := range []*Runtime{back["other"], nodes["replica"], nodes["owner"]} {
		testkit.Check(t, r.Close())
	}
	nodes = openEmbedded(t, ctx, dirs, open)
	read(nodes["replica"], "fourth", write(nodes["other"], "fourth"))
	read(nodes["owner"], "first", "")
}

// Another process on the node's address fails the start at once and by name,
// instead of leaving the node to wait for its peers.
func TestEmbeddedAddressInUse(t *testing.T) {
	addresses := testkit.LoopbackAddresses(t, embeddedNodes...)
	l, err := net.Listen("tcp", addresses["owner"])
	testkit.Check(t, err)
	defer l.Close()
	var logged atomic.Bool
	cfg, s := managedConfig("owner"), serverOptions(t)
	cfg.Addresses, s.TLS = addresses, authorityTLS(t)("owner")
	s.Log = func(format string, args ...any) {
		if strings.Contains(fmt.Sprintf(format, args...), "address already in use") {
			logged.Store(true)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	r, err := OpenEmbedded(ctx, t.TempDir(), cfg, DefaultNodeOptions(), s)
	if err == nil {
		r.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "address already in use") || !logged.Load() {
		t.Fatalf("open: %v, logged %v", err, logged.Load())
	}
}

// The server looks its peers up by name without a way to cancel it. A name
// server that no longer answers, as when the other nodes are gone, must not
// hold up the stop, and the directory and the port are free after it.
func TestEmbeddedStopDuringLookup(t *testing.T) {
	looking := make(chan struct{}, 1)
	old := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		select {
		case looking <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	defer func() { net.DefaultResolver = old }()
	cfg, o := managedConfig("owner"), serverOptions(t)
	cfg.Addresses, o.TLS = testkit.LoopbackAddresses(t, embeddedNodes...), authorityTLS(t)("owner")
	cfg.Addresses["replica"], cfg.Addresses["other"] = "b.example:6222", "c.example:6222"
	o.Log = nil // The abandoned lookup may still log after the test.
	dir := t.TempDir()
	for range 2 {
		s, err := newServer(dir, cfg, o)
		testkit.Check(t, err)
		testkit.Check(t, s.start(t.Context()))
		<-looking
		start := time.Now()
		s.stop()
		if took := time.Since(start); took > 5*time.Second {
			t.Fatalf("stop took %v", took)
		}
	}
}

// A single managed node needs neither addresses nor peers.
func TestEmbeddedSingleNode(t *testing.T) {
	cfg := testkit.LocalConfig()
	cfg.ClusterID, cfg.Nodes = "east", []string{"owner"}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	r := openEmbedded(t, ctx, map[string]string{"owner": t.TempDir()}, func(string) (jlite.Config, ServerOptions) {
		return cfg, ServerOptions{MaxStore: 64 << 30, Log: t.Logf}
	})["owner"]
	_, err := r.Write(ctx, testkit.Write())
	testkit.Check(t, err)
}

// A node waits for its peers until its context ends, and then releases its
// directory and its port. Peers with another password or authority do not
// count.
func TestEmbeddedWaitsForPeers(t *testing.T) {
	issue, stranger := authorityTLS(t), authorityTLS(t)
	for name, peer := range map[string]func(s *ServerOptions, node string){
		"alone":     nil,
		"password":  func(s *ServerOptions, node string) { s.Password, s.TLS = "wrong", issue(node) },
		"authority": func(s *ServerOptions, node string) { s.TLS = stranger(node) },
	} {
		t.Run(name, func(t *testing.T) {
			addresses := testkit.LoopbackAddresses(t, embeddedNodes...)
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			var wg sync.WaitGroup
			defer wg.Wait()
			if peer != nil {
				cfg, s := managedConfig("replica"), serverOptions(t)
				cfg.Addresses = addresses
				peer(&s, "replica")
				dir := t.TempDir()
				wg.Go(func() {
					if r, err := OpenEmbedded(ctx, dir, cfg, DefaultNodeOptions(), s); err == nil {
						t.Error("a stranger joined")
						r.Close()
					}
				})
			}
			cfg, s := managedConfig("owner"), serverOptions(t)
			cfg.Addresses, s.TLS = addresses, issue("owner")
			dir := t.TempDir()
			r, err := OpenEmbedded(ctx, dir, cfg, DefaultNodeOptions(), s)
			if !errors.Is(err, context.DeadlineExceeded) || r != nil {
				t.Fatalf("opened without peers: %v", err)
			}
			l, err := net.Listen("tcp", addresses["owner"])
			testkit.Check(t, err)
			testkit.Check(t, l.Close())
			c, err := openController(dir, cfg.Normalized())
			testkit.Check(t, err)
			testkit.Check(t, c.close())
		})
	}
}

func TestEmbeddedOptions(t *testing.T) {
	cfg := managedConfig("owner")
	cfg.Addresses = map[string]string{"owner": "a.example:6222", "replica": "b.example:6222", "other": "c.example:6222"}
	secure := authorityTLS(t)("owner")
	for name, change := range map[string]func(*jlite.Config, *ServerOptions){
		"no addresses":   func(c *jlite.Config, _ *ServerOptions) { c.Addresses = nil },
		"no password":    func(_ *jlite.Config, s *ServerOptions) { s.Password = "" },
		"no TLS":         func(_ *jlite.Config, s *ServerOptions) { s.TLS = nil },
		"no certificate": func(_ *jlite.Config, s *ServerOptions) { s.TLS = &tls.Config{RootCAs: secure.RootCAs} },
		"any authority":  func(_ *jlite.Config, s *ServerOptions) { s.TLS = &tls.Config{Certificates: secure.Certificates} },
	} {
		c, s := cfg, serverOptions(t)
		s.TLS = secure
		change(&c, &s)
		if r, err := OpenEmbedded(t.Context(), t.TempDir(), c, DefaultNodeOptions(), s); !errors.Is(err, jlite.ErrInvalidConfig) {
			t.Errorf("%s: %v", name, err)
			if r != nil {
				r.Close()
			}
		}
	}
	// Peers must learn the name in the certificate, not the server's IP.
	var options server.Options
	s := serverOptions(t)
	s.TLS = secure
	testkit.Check(t, joinPeers(&options, cfg, s))
	if options.Cluster.Advertise != "a.example:6222" {
		t.Errorf("advertises %q", options.Cluster.Advertise)
	}
	// Only one process may use a directory's streams.
	dir := t.TempDir()
	c, err := openController(dir, cfg)
	testkit.Check(t, err)
	defer c.close()
	if r, err := OpenEmbedded(t.Context(), dir, cfg, DefaultNodeOptions(), s); err == nil {
		r.Close()
		t.Fatal("opened a directory in use")
	}
}
