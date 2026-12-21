package cluster

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/testkit"
	"jlite/internal/transfer"
)

func testTransfer() transfer.ID {
	return transfer.ID{Namespace: "project:alpha", Owner: "owner", History: "abc123", Epoch: 1, Number: 1}
}

func testFrames(t *testing.T, id transfer.ID, data []byte) [][]byte {
	t.Helper()
	var frames [][]byte
	if err := id.Frames(bytes.NewReader(data), 4<<20, func(b []byte) error {
		frames = append(frames, b)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return frames
}

func transferStream(t *testing.T, js jetstream.JetStream, id transfer.ID) jetstream.Stream {
	t.Helper()
	stream, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: id.StreamName(), Subjects: []string{id.Subject()},
		Storage: jetstream.FileStorage, Discard: jetstream.DiscardNew, MaxBytes: 8 << 20, MaxMsgSize: transfer.Chunk + 4096, RePublish: transfer.Republish(id.Subject())})
	if err != nil {
		t.Fatal(err)
	}
	return stream
}

func TestTransferScopedPermissions(t *testing.T) {
	id := testTransfer()
	cfg := testkit.Config()
	opts := &server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true}
	opts.Users = []*server.User{{Username: "admin", Password: "admin-test"}}
	for _, node := range cfg.Nodes {
		cfg.NodeID = node
		p, err := id.Permissions(cfg)
		if node == "other" {
			if !errors.Is(err, jlite.ErrNotAssigned) {
				t.Fatalf("unassigned node: %v", err)
			}
			continue
		}
		if err != nil || slices.Contains(p.Publish, id.Subject()) != (node == id.Owner) {
			t.Fatalf("grants for %s: %+v %v", node, p, err)
		}
		opts.Users = append(opts.Users, &server.User{Username: node, Password: "test-" + node, Permissions: &server.Permissions{
			Publish: &server.SubjectPermission{Allow: p.Publish}, Subscribe: &server.SubjectPermission{Allow: p.Subscribe},
		}})
	}
	s, err := server.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	go s.Start()
	defer func() { s.Shutdown(); s.WaitForShutdown() }()
	if !s.ReadyForConnections(5 * time.Second) {
		t.Fatal("broker startup")
	}
	admin, err := nats.Connect(s.ClientURL(), nats.UserInfo("admin", "admin-test"))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	js, err := jetstream.New(admin)
	if err != nil {
		t.Fatal(err)
	}
	transferStream(t, js, id)
	connect := func(node string) jetstream.JetStream {
		cfg.NodeID = node
		o := jlite.ConnectionOptions{URL: s.ClientURL(), RequestTimeout: 2 * time.Second}
		o.Username, o.Password = node, "test-"+node
		nc, client, err := id.Connect(cfg, o)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(nc.Close)
		return client
	}
	c, err := openController(t.TempDir(), testkit.Config().Normalized())
	if err != nil {
		t.Fatal(err)
	}
	defer c.close()
	owner := connect("owner")
	base := id
	base.Number, base.Bootstrap = 0, true
	if err := c.bindPublication(t.Context(), owner, base); err != nil {
		t.Fatal(err)
	}
	if err := c.publishEnvelope(t.Context(), owner, id, []byte("opaque"), 1024); err != nil {
		t.Fatal(err)
	}
	reader := connect("replica")
	stream, err := reader.Stream(t.Context(), id.StreamName())
	if err != nil {
		t.Fatal(err)
	}
	var dst bytes.Buffer
	if _, err := id.Fetch(t.Context(), stream, 0, &dst, 1024); err != nil || dst.String() != "opaque" {
		t.Fatalf("read: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	if _, err := reader.Publish(ctx, id.Subject(), []byte("unexpected")); err == nil {
		t.Fatal("standby published")
	}
	if info, err := stream.Info(t.Context()); err != nil || info.State.Msgs != 1 {
		t.Fatalf("unauthorized append: %+v %v", info, err)
	}
}

func TestTransferRestartAndUncertainPublication(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	id := testTransfer()
	dir := t.TempDir()
	_, js := testkit.ConnectJetStream(t, testkit.StartJetStream(t, t.TempDir()).ClientURL())
	stream := transferStream(t, js, id)
	data := bytes.Repeat([]byte{0, 1, 0xff}, transfer.Chunk)
	frames := testFrames(t, id, data)
	open := func() *controller {
		c, err := openController(dir, testkit.Config().Normalized())
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	c := open()
	base := id
	base.Number, base.Bootstrap = 0, true
	if err := c.bindPublication(ctx, js, base); err != nil {
		t.Fatal(err)
	}
	// Simulate a disconnected publisher after the first accepted fragment.
	if _, err := js.Publish(ctx, id.Subject(), frames[0]); err != nil {
		t.Fatal(err)
	}
	const limit = 1 << 20
	if pos, err := id.Fetch(ctx, stream, 0, io.Discard, limit); !errors.Is(err, jlite.ErrSequenceGap) || pos != 0 {
		t.Fatalf("partial delivery: %d %v", pos, err)
	}
	if err := c.publishEnvelope(ctx, js, id, []byte("conflict"), limit); !errors.Is(err, jlite.ErrStreamIdentity) {
		t.Fatalf("conflicting prefix: %v", err)
	}
	if err := c.publishEnvelope(ctx, js, id, data, limit); err != nil {
		t.Fatal(err)
	}
	if err := c.close(); err != nil {
		t.Fatal(err)
	}
	var dst bytes.Buffer
	last, err := id.Fetch(ctx, stream, 0, &dst, limit)
	if err != nil || last != 3 || !bytes.Equal(data, dst.Bytes()) {
		t.Fatalf("receive: %d %v", last, err)
	}
	id.Number++
	// Broker accepted the entire second envelope before the local checkpoint.
	if _, err := id.Publish(ctx, js, stream, last, bytes.NewReader(nil), limit); err != nil {
		t.Fatal(err)
	}
	c = open()
	defer c.close()
	if err := c.publishEnvelope(ctx, js, id, nil, limit); err != nil {
		t.Fatal(err)
	}
	if got := testkit.QueryInt(t, c.db, "SELECT cursor FROM publication_progress"); got != 4 {
		t.Fatalf("cursor %d", got)
	}
	if info, err := stream.Info(ctx); err != nil || info.State.Msgs != 4 {
		t.Fatalf("duplicate publish: %+v %v", info, err)
	}
	id.Number = 4
	if err := c.publishEnvelope(ctx, js, id, nil, limit); !errors.Is(err, jlite.ErrSequenceGap) {
		t.Fatalf("gap: %v", err)
	}
	if err := js.DeleteStream(ctx, id.StreamName()); err != nil {
		t.Fatal(err)
	}
	transferStream(t, js, id)
	id.Number = 3
	if err := c.publishEnvelope(ctx, js, id, nil, limit); !errors.Is(err, jlite.ErrStreamIdentity) {
		t.Fatalf("replaced stream: %v", err)
	}
}
