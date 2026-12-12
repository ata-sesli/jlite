package main

import (
	"context"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
)

func TestReplicatedService(t *testing.T) {
	if node := os.Getenv("JLITE_TEST_SERVICE_CHILD"); node != "" {
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
		defer cancel()
		if err := run(ctx, []string{"serve", "--config", "cluster.json", "--node", node, "--data", node, "--socket", node + ".sock"}); err != nil {
			t.Fatal(err)
		}
		return
	}
	standbyPerms := &server.Permissions{
		Publish:   &server.SubjectPermission{Allow: []string{"$JS.API.STREAM.INFO.*", "$JS.API.STREAM.MSG.GET.*", "jlite.v3.ack.test.*.b"}},
		Subscribe: &server.SubjectPermission{Allow: []string{"_JLITE_REPLY.b.>"}},
	}
	s, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true,
		Users: []*server.User{{Username: "a", Password: "owner-test"}, {Username: "b", Password: "reader-test", Permissions: standbyPerms}},
	})
	if err != nil {
		t.Fatal(err)
	}
	go s.Start()
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	if !s.ReadyForConnections(5 * time.Second) {
		t.Fatal("broker startup")
	}
	dir, err := os.MkdirTemp("", "jlite-service-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	config := []byte(`{"nodes":["a","b"],"namespaces":[{"namespace":"test","owner":"a","replicas":["b"]}]}`)
	if err := os.WriteFile(filepath.Join(dir, "cluster.json"), config, 0600); err != nil {
		t.Fatal(err)
	}
	start := func(node, password string) string {
		t.Helper()
		cmd := exec.Command(os.Args[0], "-test.run=^TestReplicatedService$", "-test.timeout=45s")
		cmd.Dir = dir
		cmd.Stderr, cmd.Stdout = os.Stderr, os.Stdout
		cmd.Env = append(os.Environ(), "JLITE_TEST_SERVICE_CHILD="+node, "JLITE_NATS_URL="+s.ClientURL(), "JLITE_NATS_USER="+node, "JLITE_NATS_PASSWORD="+password)
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = cmd.Process.Signal(os.Interrupt)
			if err := cmd.Wait(); err != nil {
				t.Errorf("%s shutdown: %v", node, err)
			}
		})
		path := filepath.Join(dir, node+".sock")
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			res, err := requestSocket(path, command{Operation: "status"})
			if err == nil {
				if res.Status == nil || !res.Status.Ready {
					t.Fatalf("%s startup: %+v %s", node, res.Status, res.Error)
				}
				return path
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("%s service unavailable", node)
		return ""
	}
	owner := start("a", "owner-test")
	standby := start("b", "reader-test")
	res, err := requestSocket(owner, command{Operation: "put", Key: "hello", RequestID: "one", Value: "world"})
	if err != nil || res.Write == nil {
		t.Fatalf("owner write: %+v %v", res, err)
	}
	res, err = requestSocket(standby, command{Operation: "get", Key: "hello", MinSequence: res.Write.Sequence})
	if err != nil || res.Read == nil || string(res.Read.Value) != "world" {
		t.Fatalf("standby read: %+v %v", res, err)
	}
}
