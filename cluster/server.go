package cluster

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"path/filepath"
	"strconv"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
)

// ServerOptions configures the NATS server that OpenEmbedded runs in the
// node's process. Only the node is its client, on a loopback port with
// credentials made up at each start. The other nodes' servers connect at the
// node's address in Config.Addresses.
type ServerOptions struct {
	// Password is shared by the cluster's nodes and admits their servers.
	Password string
	// TLS holds the node's certificate and, in RootCAs, the authority that
	// must have signed every peer's. It is required unless every address is
	// loopback.
	TLS *tls.Config
	// MaxStore bounds the bytes JetStream may reserve for streams in the
	// node's directory. Zero lets NATS derive it from the free disk space.
	MaxStore int64
	// Log receives the server's warnings and errors; nil drops them.
	Log func(format string, args ...any)
}

// embeddedServer is the node's own NATS server. Its streams live in the
// node's directory, so it runs only while the node holds the directory's
// lock.
type embeddedServer struct {
	nats           *server.Server
	log            serverLog
	user, password string
	replicas       int // of the control stream and of static histories
	started        bool
}

// OpenEmbedded opens the node with a NATS server of its own instead of the
// broker in o.Broker, of which only RequestTimeout applies. The servers of all
// nodes in cfg form one JetStream cluster, so a managed node waits until a
// majority of them runs, and the very first start of three or more nodes until
// three do. ctx bounds that wait only. Close also stops the server.
func OpenEmbedded(ctx context.Context, dir string, cfg jlite.Config, o NodeOptions, s ServerOptions) (*Runtime, error) {
	return openRuntime(ctx, dir, cfg, o, &s, false)
}

func newServer(dir string, cfg jlite.Config, o ServerOptions) (*embeddedServer, error) {
	s := &embeddedServer{log: serverLog{log: o.Log, fatal: make(chan error, 1)}, user: cfg.NodeID, password: rand.Text(), replicas: 1}
	if o.MaxStore < 0 {
		return nil, fmt.Errorf("%w: negative store limit", jlite.ErrInvalidConfig)
	}
	if len(cfg.Nodes) >= 3 {
		s.replicas = 3
	}
	options := &server.Options{
		ServerName: cfg.NodeID, Host: "127.0.0.1", Port: server.RANDOM_PORT, Username: s.user, Password: s.password, NoSigs: true, NoLog: true,
		JetStream: true, StoreDir: dir, SyncAlways: true, JetStreamMaxMemory: 64 << 20, JetStreamMaxStore: o.MaxStore,
		// Each lost route is retried every second; report it once a minute.
		ReconnectErrorReports: 60,
	}
	if len(cfg.Nodes) > 1 {
		if err := joinPeers(options, cfg, o); err != nil {
			return nil, err
		}
	}
	var err error
	if s.nats, err = server.NewServer(options); err != nil {
		return nil, fmt.Errorf("%w: NATS server: %v", jlite.ErrInvalidConfig, err)
	}
	s.nats.SetLoggerV2(s.log, false, false, false)
	return s, nil
}

// joinPeers adds the routes to the other nodes' servers.
func joinPeers(options *server.Options, cfg jlite.Config, o ServerOptions) error {
	if len(cfg.Addresses) == 0 || o.Password == "" {
		return fmt.Errorf("%w: embedded NATS servers need the nodes' addresses and a shared password", jlite.ErrInvalidConfig)
	}
	name := cfg.ClusterID
	if name == "" {
		name = "jlite"
	}
	const user = "peer"
	for _, node := range cfg.Nodes {
		address := cfg.Addresses[node]
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return fmt.Errorf("%w: address of %q: %v", jlite.ErrInvalidConfig, node, err)
		}
		if o.TLS == nil && !jlite.Loopback(host) {
			return fmt.Errorf("%w: TLS required between nodes outside loopback", jlite.ErrInvalidConfig)
		}
		options.Routes = append(options.Routes, &url.URL{Scheme: "nats-route", Host: address, User: url.UserPassword(user, o.Password)})
	}
	host, service, _ := net.SplitHostPort(cfg.Addresses[cfg.NodeID])
	port, err := strconv.Atoi(service)
	if err != nil {
		return fmt.Errorf("%w: port of %q", jlite.ErrInvalidConfig, cfg.NodeID)
	}
	// Outside loopback the address can be a name only the peers resolve.
	if !jlite.Loopback(host) {
		host = "0.0.0.0"
	}
	// Without Advertise the servers pass on the IP addresses they see, and
	// routes to those fail the check of the certificate's host name.
	options.Cluster = server.ClusterOpts{Name: name, Host: host, Port: port, Advertise: cfg.Addresses[cfg.NodeID], Username: user, Password: o.Password, NoAdvertise: true}
	if o.TLS != nil {
		if o.TLS.RootCAs == nil || len(o.TLS.Certificates) == 0 && o.TLS.GetCertificate == nil {
			return fmt.Errorf("%w: TLS between nodes needs a certificate and the authority of the peers'", jlite.ErrInvalidConfig)
		}
		t := o.TLS.Clone()
		t.ClientCAs, t.ClientAuth, t.MinVersion = t.RootCAs, tls.RequireAndVerifyClientCert, max(t.MinVersion, tls.VersionTLS12)
		options.Cluster.TLSConfig = t
	}
	return nil
}

// start returns once the server accepts the node's connections. It says
// nothing about the other servers.
func (s *embeddedServer) start(ctx context.Context) error {
	s.started = true
	go s.nats.Start()
	// The server offers no event for its startup, only this timed wait.
	for !s.nats.ReadyForConnections(500 * time.Millisecond) {
		select {
		case err := <-s.log.fatal:
			return err
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
	}
	return nil
}

// stop hands the server's stream leaderships over and waits for its end. The
// server also waits for its lookups of peers' names, which it cannot cancel
// and which last up to a minute once the name server does not answer. So stop
// leaves those behind: the server closes its streams before its listener, and
// needs only moments after that to close the logs of its Raft groups.
func (s *embeddedServer) stop() {
	if !s.started {
		return
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.nats.Shutdown()
		s.nats.WaitForShutdown()
	}()
	// The server offers no event for its closed listener.
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for s.nats.JetStreamEnabled() || s.nats.Addr() != nil {
		select {
		case <-done:
			return
		case <-tick.C:
		}
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		s.log.Warnf("stopped without waiting for the lookup of a peer's name")
	}
}

// awaitControl registers the node once the cluster's servers can answer. The
// servers announce neither a quorum nor a leader to a client, so it asks again.
func (r *Runtime) awaitControl(ctx context.Context) error {
	last := ""
	for {
		step, cancel := context.WithTimeout(ctx, r.options.Broker.RequestTimeout)
		err := r.register(step)
		cancel()
		if err == nil || r.server == nil || !unformed(err) {
			return err
		}
		if ctx.Err() != nil {
			return errors.Join(ctx.Err(), err)
		}
		if err.Error() != last {
			last = err.Error()
			r.server.log.Warnf("waiting for the other nodes: %v", err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// unformed reports an answer, or its absence, that a JetStream cluster gives
// while it lacks a quorum, a leader or enough servers for a stream.
func unformed(err error) bool {
	const noPeers = 10005
	var api *jetstream.APIError
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, nats.ErrTimeout) || errors.Is(err, nats.ErrNoResponders) ||
		errors.As(err, &api) && (api.Code == 503 || api.ErrorCode == noPeers)
}

// serverLog passes on warnings and errors. A fatal error does not end the
// process, but fails the server's startup.
type serverLog struct {
	log   func(string, ...any)
	fatal chan error
}

func (l serverLog) Warnf(format string, args ...any) {
	if l.log != nil {
		l.log(format, args...)
	}
}

func (l serverLog) Errorf(format string, args ...any) { l.Warnf(format, args...) }

func (l serverLog) Fatalf(format string, args ...any) {
	l.Warnf(format, args...)
	select {
	case l.fatal <- fmt.Errorf("NATS server: "+format, args...):
	default:
	}
}

func (serverLog) Noticef(string, ...any) {}
func (serverLog) Debugf(string, ...any)  {}
func (serverLog) Tracef(string, ...any)  {}

func serverDir(dir string) string { return filepath.Join(dir, "nats") }
