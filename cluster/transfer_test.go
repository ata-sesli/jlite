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
)

func testTransfer() transferID {
	return transferID{namespace: "project:alpha", owner: "owner", history: "abc123", epoch: 1, number: 1}
}

func TestTransferScopedPermissions(t *testing.T) {
	id := testTransfer()
	cfg := testkit.Config()
	opts := &server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true}
	opts.Users = []*server.User{{Username: "admin", Password: "admin-test"}}
	for _, node := range cfg.Nodes {
		cfg.NodeID = node
		p, err := id.permissions(cfg)
		if node == "other" {
			if !errors.Is(err, jlite.ErrNotAssigned) {
				t.Fatalf("unassigned node: %v", err)
			}
			continue
		}
		if err != nil || slices.Contains(p.Publish, id.subject()) != (node == id.owner) {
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
		nc, client, err := id.connect(cfg, o)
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
	base.number, base.bootstrap = 0, true
	if err := c.bindPublication(t.Context(), owner, base); err != nil {
		t.Fatal(err)
	}
	if err := c.publishEnvelope(t.Context(), owner, id, []byte("opaque"), 1024); err != nil {
		t.Fatal(err)
	}
	reader := connect("replica")
	stream, err := reader.Stream(t.Context(), id.streamName())
	if err != nil {
		t.Fatal(err)
	}
	var dst bytes.Buffer
	if _, err := id.fetch(t.Context(), stream, 0, &dst, 1024); err != nil || dst.String() != "opaque" {
		t.Fatalf("read: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	if _, err := reader.Publish(ctx, id.subject(), []byte("unexpected")); err == nil {
		t.Fatal("standby published")
	}
	if info, err := stream.Info(t.Context()); err != nil || info.State.Msgs != 1 {
		t.Fatalf("unauthorized append: %+v %v", info, err)
	}
}

func testFrames(t *testing.T, id transferID, data []byte) [][]byte {
	t.Helper()
	var frames [][]byte
	if err := id.frames(bytes.NewReader(data), 4<<20, func(b []byte) error {
		frames = append(frames, b)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return frames
}

func TestTransferFrames(t *testing.T) {
	id := testTransfer()
	const limit = 2 << 20
	read := func(id transferID, parts [][]byte, max int64) ([]byte, error) {
		var dst bytes.Buffer
		err := id.receive(&dst, max, func() ([]byte, error) {
			if len(parts) == 0 {
				return nil, io.ErrUnexpectedEOF
			}
			b := parts[0]
			parts = parts[1:]
			return b, nil
		})
		return dst.Bytes(), err
	}
	for _, n := range []int{0, 1, transferChunk - 1, transferChunk, transferChunk + 1, limit} {
		data := bytes.Repeat([]byte{0, 0xff, 1}, n/3+1)[:n]
		got, err := read(id, testFrames(t, id, data), limit)
		if err != nil || !bytes.Equal(data, got) {
			t.Fatalf("size %d: %v", n, err)
		}
	}
	f := testFrames(t, id, make([]byte, transferChunk+1))
	for _, parts := range [][][]byte{{f[1], f[0]}, {f[0], f[0]}, {f[0]}, {f[0][:10]}, {f[0], f[1][:len(f[1])-1]}} {
		if _, err := read(id, parts, limit); err == nil {
			t.Fatal("accepted damaged sequence")
		}
	}
	if _, err := read(id, f, transferChunk); !errors.Is(err, errTransfer) {
		t.Fatal("accepted oversized payload")
	}
	for _, edit := range []func(*transferID){
		func(i *transferID) { i.namespace = "other" }, func(i *transferID) { i.owner = "other" },
		func(i *transferID) { i.history = "other" }, func(i *transferID) { i.number++ },
		func(i *transferID) { i.epoch++ }, func(i *transferID) { i.bootstrap = true },
	} {
		other := id
		edit(&other)
		if _, err := read(other, f, limit); !errors.Is(err, errTransfer) {
			t.Fatal("accepted foreign transfer")
		}
	}
	f[1][len(f[1])-1] ^= 1
	if _, err := read(id, f, limit); !errors.Is(err, errTransfer) {
		t.Fatal("accepted corrupt payload")
	}
}

func transferStream(t *testing.T, js jetstream.JetStream, id transferID) jetstream.Stream {
	t.Helper()
	stream, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: id.streamName(), Subjects: []string{id.subject()},
		Storage: jetstream.FileStorage, Discard: jetstream.DiscardNew, MaxBytes: 8 << 20, MaxMsgSize: transferChunk + 4096, RePublish: republish(id.subject())})
	if err != nil {
		t.Fatal(err)
	}
	return stream
}

func TestTransferRestartAndUncertainPublication(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	id := testTransfer()
	dir := t.TempDir()
	_, js := testkit.ConnectJetStream(t, testkit.StartJetStream(t, t.TempDir()).ClientURL())
	stream := transferStream(t, js, id)
	data := bytes.Repeat([]byte{0, 1, 0xff}, transferChunk)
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
	base.number, base.bootstrap = 0, true
	if err := c.bindPublication(ctx, js, base); err != nil {
		t.Fatal(err)
	}
	// Simulate a disconnected publisher after the first accepted fragment.
	if _, err := js.Publish(ctx, id.subject(), frames[0]); err != nil {
		t.Fatal(err)
	}
	const limit = 1 << 20
	if pos, err := id.fetch(ctx, stream, 0, io.Discard, limit); !errors.Is(err, jlite.ErrSequenceGap) || pos != 0 {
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
	last, err := id.fetch(ctx, stream, 0, &dst, limit)
	if err != nil || last != 3 || !bytes.Equal(data, dst.Bytes()) {
		t.Fatalf("receive: %d %v", last, err)
	}
	id.number++
	// Broker accepted the entire second envelope before the local checkpoint.
	if _, err := id.publish(ctx, js, stream, last, bytes.NewReader(nil), limit); err != nil {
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
	id.number = 4
	if err := c.publishEnvelope(ctx, js, id, nil, limit); !errors.Is(err, jlite.ErrSequenceGap) {
		t.Fatalf("gap: %v", err)
	}
	if err := js.DeleteStream(ctx, id.streamName()); err != nil {
		t.Fatal(err)
	}
	transferStream(t, js, id)
	id.number = 3
	if err := c.publishEnvelope(ctx, js, id, nil, limit); !errors.Is(err, jlite.ErrStreamIdentity) {
		t.Fatalf("replaced stream: %v", err)
	}
}
