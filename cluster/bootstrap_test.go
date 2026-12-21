package cluster

import (
	"archive/tar"
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/testkit"
)

func TestBootstrapDirectoryTransfer(t *testing.T) {
	ctx := t.Context()
	id := testTransfer()
	id.bootstrap = true
	id.number = 0
	_, js := testkit.ConnectJetStream(t, testkit.StartJetStream(t, t.TempDir()).ClientURL())
	stream := transferStream(t, js, id)
	export, staging := t.TempDir(), t.TempDir()
	if err := os.MkdirAll(filepath.Join(export, "stores", "empty"), 0700); err != nil {
		t.Fatal(err)
	}
	data := map[string][]byte{
		"main.zova":         bytes.Repeat([]byte{0, 1, 2, 0xff}, transferChunk),
		"stores/abc.zova":   []byte("opaque"),
		"stores/empty-file": nil,
	}
	for name, b := range data {
		if err := os.WriteFile(filepath.Join(export, name), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	const limit = 2 << 20
	end, err := id.publishBootstrap(ctx, js, stream, 0, export, staging)
	if err != nil || end < 2 {
		t.Fatalf("publish: %d %v", end, err)
	}
	retry, err := id.publishBootstrap(ctx, js, stream, 0, export, staging)
	if err != nil || retry != end {
		t.Fatalf("retry: %d %v", retry, err)
	}
	if dir, pos, err := id.stageBootstrap(ctx, stream, 0, staging, transferChunk); !errors.Is(err, errOversized) || dir != "" || pos != 0 {
		t.Fatalf("oversized: %s %d %v", dir, pos, err)
	}
	dir, pos, err := id.stageBootstrap(ctx, stream, 0, staging, limit)
	if err != nil || pos != end {
		t.Fatalf("stage: %d %v", pos, err)
	}
	for name, b := range data {
		got, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || !bytes.Equal(got, b) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if st, err := os.Stat(filepath.Join(dir, "stores", "empty")); err != nil || !st.IsDir() {
		t.Fatalf("empty directory: %v", err)
	}
	if err := os.Symlink("main.zova", filepath.Join(export, "link")); err != nil {
		t.Fatal(err)
	}
	if _, err := id.publishBootstrap(ctx, js, stream, end, export, staging); !errors.Is(err, errTransfer) {
		t.Fatalf("link: %v", err)
	}
	if err := stream.DeleteMsg(ctx, end); err != nil {
		t.Fatal(err)
	}
	if dir, pos, err := id.stageBootstrap(ctx, stream, 0, staging, limit); !errors.Is(err, jlite.ErrSequenceGap) || dir != "" || pos != 0 {
		t.Fatalf("missing tail: %s %d %v", dir, pos, err)
	}
	if entries, err := os.ReadDir(staging); err != nil || len(entries) != 1 || entries[0].Name() != filepath.Base(dir) {
		t.Fatalf("staging leak: %v %v", entries, err)
	}
}

func TestBootstrapRejectsUnsafeArtifacts(t *testing.T) {
	for _, tc := range []struct {
		name                string
		kind                byte
		duplicate, truncate bool
	}{
		{"../escape", tar.TypeReg, false, false},
		{"/absolute", tar.TypeReg, false, false},
		{"link", tar.TypeSymlink, false, false},
		{"hardlink", tar.TypeLink, false, false},
		{"duplicate", tar.TypeReg, true, false},
		{"truncated", tar.TypeReg, false, true},
	} {
		var body bytes.Buffer
		w := tar.NewWriter(&body)
		h := &tar.Header{Name: tc.name, Typeflag: tc.kind}
		if err := w.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
		if tc.duplicate {
			if err := w.WriteHeader(h); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if tc.truncate {
			body.Truncate(body.Len() - 512)
		}
		if err := extractBootstrap(t.Context(), t.TempDir(), &body, 1<<20); err == nil {
			t.Fatalf("accepted %s", tc.name)
		}
	}
}

// A bootstrap larger than its stream's capacity grows the stream instead of
// blocking replication.
func TestBootstrapLargerThanStream(t *testing.T) {
	ctx := t.Context()
	id := testTransfer()
	id.bootstrap = true
	id.number = 0
	_, js := testkit.ConnectJetStream(t, testkit.StartJetStream(t, t.TempDir()).ClientURL())
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: id.streamName(), Subjects: []string{id.subject()},
		Storage: jetstream.FileStorage, Discard: jetstream.DiscardNew, MaxBytes: 2 << 20, MaxMsgSize: transferChunk + 4096, RePublish: republish(id.subject())})
	if err != nil {
		t.Fatal(err)
	}
	export, staging := t.TempDir(), t.TempDir()
	data := bytes.Repeat([]byte{7, 1, 9}, 1<<20)
	if err := os.WriteFile(filepath.Join(export, "main.zova"), data, 0600); err != nil {
		t.Fatal(err)
	}
	first, err := id.publishBootstrap(ctx, js, stream, 0, export, staging)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	// A refresh appends a second generation before the first is purged.
	end, err := id.publishBootstrap(ctx, js, stream, first, export, staging)
	if err != nil {
		t.Fatalf("second generation: %v", err)
	}
	dir, pos, err := id.stageBootstrap(ctx, stream, first, staging, 64<<20)
	if err != nil || pos != end {
		t.Fatalf("stage: %d %v", pos, err)
	}
	if got, err := os.ReadFile(filepath.Join(dir, "main.zova")); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("content: %v", err)
	}
}
