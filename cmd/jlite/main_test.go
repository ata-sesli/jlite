package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"jlite"
)

func TestLocalSocketWriteStatusReadAndShutdown(t *testing.T) {
	o := jlite.DefaultNodeOptions()
	n, err := jlite.OpenRuntime(t.TempDir(), demoConfig("owner"), o)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dir, err := os.MkdirTemp("", "jlite-sock-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	socket := filepath.Join(dir, "control.sock")
	done := make(chan error, 1)
	go func() { done <- serveSocket(ctx, socket, n) }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		select {
		case err := <-done:
			t.Fatalf("socket startup: %v", err)
		default:
		}
		if _, err := os.Stat(socket); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("missing socket")
		}
		time.Sleep(10 * time.Millisecond)
	}
	stat, err := os.Stat(socket)
	if err != nil || stat.Mode().Perm() != 0600 {
		t.Fatalf("socket permissions: %v %v", stat, err)
	}
	reply, err := requestSocket(socket, command{Operation: "put", RequestID: "test", Key: "doc", Value: "hello"})
	if err != nil || reply.Error != "" || reply.Write == nil || reply.Write.Sequence != 1 {
		t.Fatalf("write response: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "get", Key: "doc"})
	if err != nil || reply.Error != "" || reply.Read == nil || string(reply.Read.Value) != "hello" {
		t.Fatalf("read response: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "get", Key: "doc", MinSequence: 1, Namespace: demoNamespace})
	if err != nil || reply.Error != "" || reply.Read == nil || reply.Read.AppliedSequence != 1 {
		t.Fatalf("read at sequence: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "get", Key: "doc", Namespace: "project:missing"})
	if err != nil || reply.Error == "" {
		t.Fatalf("unknown namespace: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "namespaces"})
	if err != nil || len(reply.Namespaces) != 1 || reply.Namespaces[0].Namespace != demoNamespace {
		t.Fatalf("namespaces: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "status"})
	if err != nil || reply.Status == nil || reply.Status.LocalSequence != 1 {
		t.Fatalf("status: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "metrics"})
	if err != nil || reply.Error != "" || reply.Metrics == nil || reply.Metrics.Writes.Succeeded != 1 || len(reply.Metrics.Namespaces) != 1 {
		t.Fatalf("metrics: %+v %v", reply, err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stop := serveMetrics(ln, n)
	defer stop()
	scrape, err := http.Get("http://" + ln.Addr().String() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(scrape.Body)
	scrape.Body.Close()
	if err != nil || scrape.StatusCode != http.StatusOK || !strings.Contains(string(body), `jlite_writes_total{node="owner",result="succeeded"} 1`) {
		t.Fatalf("scrape: %d %v\n%s", scrape.StatusCode, err, body)
	}
	reply, err = requestSocket(socket, command{Operation: "retry-open"})
	if err != nil || reply.Error != "" || reply.Status == nil || reply.Status.LocalSequence != 1 {
		t.Fatalf("retry on healthy node: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "invalid"})
	if err != nil || reply.Error == "" {
		t.Fatalf("invalid request: %+v %v", reply, err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("socket shutdown hung")
	}
	if _, err := os.Stat(socket); !os.IsNotExist(err) {
		t.Fatalf("socket not removed: %v", err)
	}
}
