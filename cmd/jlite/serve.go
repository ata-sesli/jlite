package main

import (
	"context"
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
