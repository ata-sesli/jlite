package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"jlite"
	"jlite/internal/testkit"
)

func TestWireErrorsRoundTrip(t *testing.T) {
	decode := func(data []byte) error {
		var reply rpcReply
		testkit.Check(t, json.Unmarshal(data, &reply))
		return reply.err()
	}
	for _, w := range wireErrors {
		err := decode(encodeReply(rpcReply{}, fmt.Errorf("remote: %w", w.err)))
		if !errors.Is(err, w.err) || err.Error() != "remote: "+w.err.Error() {
			t.Fatalf("%s: %v", w.code, err)
		}
	}
	if err := decode(encodeReply(rpcReply{}, nil)); err != nil {
		t.Fatal(err)
	}
}

func TestForwardToOwner(t *testing.T) {
	options := &server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true, Username: "test", Password: "password"}
	start := func() *server.Server {
		s, err := server.NewServer(options)
		testkit.Check(t, err)
		go s.Start()
		t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
		if !s.ReadyForConnections(5 * time.Second) {
			t.Fatal("broker startup")
		}
		return s
	}
	broker := start()
	options.Port = broker.Addr().(*net.TCPAddr).Port
	o := DefaultNodeOptions()
	o.Broker.URL, o.Broker.Username, o.Broker.Password = broker.ClientURL(), options.Username, options.Password
	cfg := testkit.Config()
	cfg.Namespaces = append(cfg.Namespaces, jlite.Assignment{Namespace: "project:beta", Owner: "owner", Replicas: []string{"replica"}, Policy: jlite.NamespacePolicy{Read: "owner"}})
	open := func(node string) *Runtime {
		cfg.NodeID = node
		r, err := OpenRuntime(t.TempDir(), cfg, o)
		testkit.Check(t, err)
		t.Cleanup(func() { _ = r.Close() })
		return r
	}
	owner, replica, other := open("owner"), open("replica"), open("other")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	// A node that hosts no copy forwards; a retry through a standby returns
	// the same commit, and a conflicting payload fails across the wire.
	req := testkit.Write()
	res, err := other.Write(ctx, req)
	if err != nil || res.Sequence != 1 {
		t.Fatalf("forwarded write: %+v %v", res, err)
	}
	if retry, err := replica.Write(ctx, req); err != nil || retry.Sequence != 1 {
		t.Fatalf("forwarded retry: %+v %v", retry, err)
	}
	conflict := testkit.Write()
	conflict.Mutations[0].Value = []byte("different")
	if _, err = other.Write(ctx, conflict); !errors.Is(err, jlite.ErrRequestConflict) {
		t.Fatalf("conflict: %v", err)
	}
	invalid := testkit.Write()
	invalid.RequestID = "invalid"
	invalid.Mutations = nil
	if _, err = other.Write(ctx, invalid); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("invalid: %v", err)
	}
	stale := testkit.Write()
	stale.RequestID, stale.OwnershipEpoch = "stale", jlite.OwnershipEpoch+1
	if _, err = other.Write(ctx, stale); !errors.Is(err, jlite.ErrOwnershipEpoch) {
		t.Fatalf("stale epoch: %v", err)
	}
	if got, err := other.Get(jlite.ReadRequest{Namespace: req.Namespace, Key: "document"}); err != nil || !got.Found || got.AppliedSequence != 1 {
		t.Fatalf("forwarded get: %+v %v", got, err)
	}
	if got, err := other.Read(ctx, jlite.ReadRequest{Namespace: req.Namespace, Key: "document", MinSequence: 1}); err != nil || !got.Found {
		t.Fatalf("forwarded read: %+v %v", got, err)
	}

	// Under the owner read policy a standby forwards reads.
	beta := testkit.Write()
	beta.Namespace = "project:beta"
	_, err = owner.Write(ctx, beta)
	testkit.Check(t, err)
	if got, err := replica.Get(jlite.ReadRequest{Namespace: "project:beta", Key: "document"}); err != nil || !got.Found {
		t.Fatalf("owner-policy read: %+v %v", got, err)
	}

	// Forwarding resumes after a broker restart.
	broker.Shutdown()
	broker.WaitForShutdown()
	start()
	again := testkit.Write()
	again.RequestID = "after-restart"
	for {
		res, err = other.Write(ctx, again)
		if err == nil {
			break
		}
		if !errors.Is(err, jlite.ErrOwnerUnreachable) || ctx.Err() != nil {
			t.Fatalf("after broker restart: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if res.Sequence != 2 {
		t.Fatalf("after broker restart: %+v", res)
	}

	testkit.Check(t, owner.Close())
	again.RequestID = "owner-down"
	if _, err = other.Write(ctx, again); !errors.Is(err, jlite.ErrOwnerUnreachable) {
		t.Fatalf("owner down: %v", err)
	}
}
