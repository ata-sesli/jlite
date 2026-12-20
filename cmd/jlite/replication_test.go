package main

import (
	"context"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
)

func TestReplicatedService(t *testing.T) {
	if os.Getenv("JLITE_TEST_SERVICE_CHILD") == "" {
		t.Run("static", func(t *testing.T) { replicatedService(t, false) })
		t.Run("managed", func(t *testing.T) { replicatedService(t, true) })
		return
	}
	replicatedService(t, false)
}
func replicatedService(t *testing.T, managed bool) {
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
		Subscribe: &server.SubjectPermission{Allow: []string{"_JLITE_REPLY.b.>", "_JLITE_NOTIFY.jlite.v3.replication.test.*"}},
	}
	if managed {
		standbyPerms.Publish.Allow = append(standbyPerms.Publish.Allow, "jlite.v3.control.node.b")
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
	config := []byte(`{"nodes":["a","b"],"namespaces":[{"namespace":"test","owner":"a","replicas":["b"],"policy":{"read":"at_least","write":"applied","required_standbys":1}}]}`)
	if managed {
		config = append([]byte(`{"cluster_id":"service",`), config[1:]...)
	}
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
	// Timeout reports local success through the same socket response.
	first, err := requestSocket(owner, command{Operation: "put", Key: "hello", RequestID: "one", Value: "world"})
	if err != nil || first.Error == "" || first.Write == nil || first.Write.Sequence != 1 || first.Write.CommitToken == "" || first.Write.Acknowledged != "local" {
		t.Fatalf("timeout: %+v %v", first, err)
	}
	standby := start("b", "reader-test")
	if managed {
		p, err := requestSocket(owner, command{Operation: "placement"})
		if err != nil || p.Placement == nil || p.Placement.Revision == 0 {
			t.Fatalf("placement: %+v %v", p, err)
		}
		rev := strconv.FormatUint(p.Placement.Revision, 10)
		if err = run(t.Context(), []string{"ctl", "--socket", owner, "add-standby", "b", rev}); err == nil {
			t.Fatal("duplicate standby accepted")
		}
		if err = run(t.Context(), []string{"ctl", "--socket", owner, "remove-standby", "b", rev}); err == nil {
			t.Fatal("required standby removed")
		}
	}
	res, err := requestSocket(owner, command{Operation: "put", Key: "hello", RequestID: "one", Value: "world"})
	if err != nil || res.Write == nil {
		t.Fatalf("owner write: %+v %v", res, err)
	}
	if res.Error != "" || res.Write.Sequence != first.Write.Sequence || res.Write.CommitToken == "" || res.Write.Acknowledged != "applied" {
		t.Fatalf("missing proof: %+v", res.Write)
	}
	token := res.Write.CommitToken
	for _, op := range []string{"wait-received", "wait-applied"} {
		reply, err := requestSocket(standby, command{Operation: op, CommitToken: token})
		if err != nil || reply.Error != "" || reply.Status == nil {
			t.Fatalf("%s: %+v %v", op, reply, err)
		}
	}
	res, err = requestSocket(standby, command{Operation: "get", Key: "hello", CommitToken: token})
	if err != nil || res.Read == nil || string(res.Read.Value) != "world" {
		t.Fatalf("standby read: %+v %v", res, err)
	}
	if managed {
		ctl := func(args ...string) {
			t.Helper()
			if err := run(t.Context(), append([]string{"ctl", "--socket", owner}, args...)); err != nil {
				t.Fatal(err)
			}
		}
		revision := func() string {
			t.Helper()
			result, err := requestSocket(owner, command{Operation: "placement"})
			if err != nil || result.Placement == nil {
				t.Fatalf("placement %+v: %v", result, err)
			}
			return strconv.FormatUint(result.Placement.Revision, 10)
		}
		ctl("nominate-standby", "b", revision())
		ctl("withdraw-standby", "b", revision())
		placed, err := requestSocket(owner, command{Operation: "placement"})
		if err != nil || placed.Placement == nil {
			t.Fatalf("placement %+v: %v", placed, err)
		}
		// A namespace drain is enough to fence its owner.
		ctl("--namespace", placed.Placement.Namespace, "drain")
		ctl("fence-owner", revision())
		blocked, err := requestSocket(owner, command{Operation: "status"})
		if err != nil || blocked.Status == nil || blocked.Status.Ready || blocked.Status.Blocked == "" {
			t.Fatalf("fenced status: %+v %v", blocked, err)
		}
	}
}
