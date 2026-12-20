package engine

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/testkit"
)

func TestObjectStoreWrites(t *testing.T) {
	cfg := testkit.SchemaConfig()
	cfg.Limits.MaxValueBytes, cfg.Limits.MaxRequestBytes = 4<<10, 8<<10
	path := filepath.Join(t.TempDir(), "main.zova")
	w := openTestWriter(t, path, cfg, jlite.DefaultWriterOptions())
	ctx := t.Context()
	ns := testkit.Write().Namespace
	get := func(_ context.Context, r jlite.ReadRequest) (jlite.ReadResult, error) { return w.Get(r) }

	small := []byte("hello object")
	smallID, reqs, err := jlite.ObjectRequests(ns, "media", "small", small, cfg.Limits)
	testkit.Check(t, err)
	if len(reqs) != 1 || reqs[0].Mutations[0].Operation != jlite.ObjectPut || smallID != jlite.ObjectID(small) {
		t.Fatalf("small upload %+v", reqs)
	}
	res, err := w.Write(ctx, reqs[0])
	testkit.Check(t, err)
	if res.Sequence != 1 {
		t.Fatalf("store sequence %d", res.Sequence)
	}

	data := testkit.Pattern(20<<10 + 123)
	id, reqs, err := jlite.ObjectRequests(ns, "media", "big", data, cfg.Limits)
	testkit.Check(t, err)
	// Six chunks: the short last one shares the fifth chunk's write.
	if len(reqs) != 6 || reqs[5].Mutations[0].Operation != jlite.ObjectAssemble || len(reqs[4].Mutations) != 2 {
		t.Fatalf("chunked upload has %d writes", len(reqs))
	}
	// Assembling before the chunks exist rejects the write and leaves no trace.
	if _, err = w.Write(ctx, reqs[5]); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("assembly without chunks: %v", err)
	}
	for _, r := range reqs {
		res, err = w.Write(ctx, r)
		testkit.Check(t, err)
	}
	if res.Sequence != 7 {
		t.Fatalf("store sequence %d after upload", res.Sequence)
	}
	again, err := w.Write(ctx, reqs[5])
	testkit.Check(t, err)
	if again.Sequence != res.Sequence {
		t.Fatalf("retried assembly applied again: %d", again.Sequence)
	}
	if got := testkit.ReadObjectBytes(t, ctx, get, "media", id, res.Sequence); !bytes.Equal(got, data) {
		t.Fatal("object bytes differ")
	}
	manifest, err := w.Get(jlite.ReadRequest{Namespace: ns, Store: "media", Object: id, Manifest: true})
	testkit.Check(t, err)
	if !manifest.Found || manifest.Object.Size != uint64(len(data)) || len(manifest.Object.Chunks) != 6 || manifest.Object.Chunks[0].ID != reqs[0].Mutations[0].Key {
		t.Fatalf("manifest %+v", manifest.Object)
	}
	part, err := w.Get(jlite.ReadRequest{Namespace: ns, Store: "media", Object: id, Offset: 4000, Length: 200})
	testkit.Check(t, err)
	if !bytes.Equal(part.Value, data[4000:4200]) || part.AppliedSequence != 7 {
		t.Fatalf("range read %d bytes at %d", len(part.Value), part.AppliedSequence)
	}
	if state, err := w.State(); err != nil || state.Sequence != 0 {
		t.Fatalf("main ledger moved: %+v %v", state, err)
	}

	for name, r := range map[string]jlite.WriteRequest{
		"unknown store": {RequestID: "x", Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.ObjectPut, Key: jlite.ObjectID(nil), Store: "nope"}}},
		"wrong key":     {RequestID: "x", Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.ObjectPut, Key: jlite.ObjectID(nil), Value: []byte("x"), Store: "media"}}},
		"two members":   {RequestID: "x", Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.ObjectDelete, Key: id, Store: "media"}, {Operation: jlite.Put, Key: "k"}}},
		"vector store":  {RequestID: "x", Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.ObjectDelete, Key: id}}},
	} {
		if _, err := w.Write(ctx, r); !errors.Is(err, jlite.ErrInvalidRequest) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	for _, bad := range []jlite.ReadRequest{
		{Namespace: ns, Store: "media", Object: "abc"},
		{Namespace: ns, Store: "media", Object: id, Length: 5 << 10},
		{Namespace: ns, Store: "media", Object: id, Manifest: true, Offset: 1},
		{Namespace: ns, Object: id},
	} {
		if _, err := w.Get(bad); !errors.Is(err, jlite.ErrInvalidRequest) {
			t.Fatalf("read %+v: %v", bad, err)
		}
	}

	del := jlite.WriteRequest{RequestID: "del", Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.ObjectDelete, Key: id, Store: "media"}}}
	_, err = w.Write(ctx, del)
	testkit.Check(t, err)
	del.RequestID = "del-again"
	_, err = w.Write(ctx, del)
	testkit.Check(t, err)
	if got, err := w.Get(jlite.ReadRequest{Namespace: ns, Store: "media", Object: id}); err != nil || got.Found || got.AppliedSequence != 9 {
		t.Fatalf("deleted object %+v %v", got, err)
	}

	// The store's ledger and objects persist across reopen.
	testkit.Check(t, w.Close())
	w = openTestWriter(t, path, cfg, jlite.DefaultWriterOptions())
	if got := testkit.ReadObjectBytes(t, ctx, get, "media", smallID, 9); !bytes.Equal(got, small) {
		t.Fatal("small object lost on reopen")
	}
	if res, err = w.Write(ctx, del); err != nil || res.Sequence != 9 {
		t.Fatalf("retry after reopen %+v %v", res, err)
	}
}

func TestStoreWriterCommitsBesideMain(t *testing.T) {
	cfg := testkit.SchemaConfig()
	w := openTestWriter(t, filepath.Join(t.TempDir(), "main.zova"), cfg, jlite.DefaultWriterOptions())
	ctx := t.Context()
	put := func(name string) jlite.WriteRequest {
		_, reqs, err := jlite.ObjectRequests(testkit.Write().Namespace, "media", name, []byte(name), cfg.Limits)
		testkit.Check(t, err)
		return reqs[0]
	}
	_, err := w.Write(ctx, put("first"))
	testkit.Check(t, err)

	// Another handle holds the main member, and the main writer's lock is
	// held too: a store write still commits.
	db, err := zova.Open(w.path)
	testkit.Check(t, err)
	defer db.Close()
	testkit.Check(t, db.BeginPreparable(zova.PreparableScope{Writes: []zova.PreparedMember{zova.PreparedMain}}))
	testkit.Check(t, db.Exec("UPDATE jlite_state SET sequence=sequence WHERE singleton=1"))
	w.mu.Lock()
	held, cancel := context.WithTimeout(ctx, 5*time.Second)
	res, err := w.Write(held, put("second"))
	cancel()
	w.mu.Unlock()
	testkit.Check(t, err)
	if res.Sequence != 2 {
		t.Fatalf("store sequence %d", res.Sequence)
	}
	if _, err = w.Write(ctx, testkit.Write()); ZovaStatus(err) != zova.StatusBusy {
		t.Fatalf("main write beside a held main member: %v", err)
	}
	testkit.Check(t, db.Rollback())
	res, err = w.Write(ctx, testkit.Write())
	testkit.Check(t, err)
	if res.Sequence != 1 {
		t.Fatalf("main sequence %d", res.Sequence)
	}
}
