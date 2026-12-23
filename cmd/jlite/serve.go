package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"jlite"
	"jlite/cluster"
)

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
	n, err := open(ctx, s, cfg, o)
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

// open runs the node with a NATS server of its own, unless JLITE_NATS_URL
// names an external broker or the node has no others to talk to.
func open(ctx context.Context, s serveOptions, cfg jlite.Config, o cluster.NodeOptions) (*cluster.Runtime, error) {
	if o.Broker.URL != "" || cfg.ClusterID == "" && len(cfg.Nodes) == 1 {
		return cluster.OpenRuntime(s.data, cfg, o)
	}
	t, err := peerTLS(s)
	if err != nil {
		return nil, err
	}
	return cluster.OpenEmbedded(ctx, s.data, cfg, o, cluster.ServerOptions{
		Password: os.Getenv("JLITE_CLUSTER_PASSWORD"), TLS: t, MaxStore: s.maxStore,
		Log: func(format string, args ...any) { fmt.Fprintf(os.Stderr, "nats: "+format+"\n", args...) },
	})
}

// peerTLS loads the certificate files, or returns nil when none is named.
func peerTLS(s serveOptions) (*tls.Config, error) {
	if s.tlsCert == "" && s.tlsKey == "" && s.tlsCA == "" {
		return nil, nil
	}
	pair, err := tls.LoadX509KeyPair(s.tlsCert, s.tlsKey)
	if err != nil {
		return nil, fmt.Errorf("%w: --tls-cert and --tls-key: %v", jlite.ErrInvalidConfig, err)
	}
	ca, err := os.ReadFile(s.tlsCA)
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("%w: --tls-ca needs a PEM certificate: %v", jlite.ErrInvalidConfig, err)
	}
	return &tls.Config{Certificates: []tls.Certificate{pair}, RootCAs: roots}, nil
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
