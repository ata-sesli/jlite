package transfer

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
)

func testTransfer() ID {
	return ID{Namespace: "project:alpha", Owner: "owner", History: "abc123", Epoch: 1, Number: 1}
}

func testFrames(t *testing.T, id ID, data []byte) [][]byte {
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

func TestTransferFrames(t *testing.T) {
	id := testTransfer()
	const limit = 2 << 20
	read := func(id ID, parts [][]byte, max int64) ([]byte, error) {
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
	for _, n := range []int{0, 1, Chunk - 1, Chunk, Chunk + 1, limit} {
		data := bytes.Repeat([]byte{0, 0xff, 1}, n/3+1)[:n]
		got, err := read(id, testFrames(t, id, data), limit)
		if err != nil || !bytes.Equal(data, got) {
			t.Fatalf("size %d: %v", n, err)
		}
	}
	f := testFrames(t, id, make([]byte, Chunk+1))
	for _, parts := range [][][]byte{{f[1], f[0]}, {f[0], f[0]}, {f[0]}, {f[0][:10]}, {f[0], f[1][:len(f[1])-1]}} {
		if _, err := read(id, parts, limit); err == nil {
			t.Fatal("accepted damaged sequence")
		}
	}
	if _, err := read(id, f, Chunk); !errors.Is(err, ErrTransfer) {
		t.Fatal("accepted oversized payload")
	}
	for _, edit := range []func(*ID){
		func(i *ID) { i.Namespace = "other" }, func(i *ID) { i.Owner = "other" },
		func(i *ID) { i.History = "other" }, func(i *ID) { i.Number++ },
		func(i *ID) { i.Epoch++ }, func(i *ID) { i.Bootstrap = true },
	} {
		other := id
		edit(&other)
		if _, err := read(other, f, limit); !errors.Is(err, ErrTransfer) {
			t.Fatal("accepted foreign transfer")
		}
	}
	f[1][len(f[1])-1] ^= 1
	if _, err := read(id, f, limit); !errors.Is(err, ErrTransfer) {
		t.Fatal("accepted corrupt payload")
	}
}

func transferStream(t *testing.T, js jetstream.JetStream, id ID) jetstream.Stream {
	t.Helper()
	stream, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: id.StreamName(), Subjects: []string{id.Subject()},
		Storage: jetstream.FileStorage, Discard: jetstream.DiscardNew, MaxBytes: 8 << 20, MaxMsgSize: Chunk + 4096, RePublish: Republish(id.Subject())})
	if err != nil {
		t.Fatal(err)
	}
	return stream
}
