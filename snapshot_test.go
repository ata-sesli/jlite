package jlite

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func snapshotNodeOptions(url, node string) NodeOptions {
	o := testNodeOptions(url, node)
	o.Replica.Connection.SnapshotBytes = 4 << 10
	return o
}

// writeRecords commits count puts of distinct keys and returns the last sequence.
func writeRecords(t *testing.T, owner *Node, prefix string, count int) uint64 {
	t.Helper()
	var last uint64
	for i := range count {
		r := WriteRequest{RequestID: fmt.Sprintf("%s-%d", prefix, i), Namespace: "project:alpha", Operation: Put, Key: fmt.Sprintf("%s-%d", prefix, i), Value: bytes.Repeat([]byte{byte(i)}, 400)}
		result, err := owner.Write(context.Background(), r)
		if err != nil {
			t.Fatal(err)
		}
		last = result.Sequence
	}
	return last
}

func TestSnapshotsBoundHistoryAndBootstrapReplicas(t *testing.T) {
	s, js := publisherServer(t, t.TempDir(), replicaConfig("owner"))
	url := s.ClientURL()
	open := func(path, node string) *Node {
		t.Helper()
		n, err := OpenNode(path, "project:alpha", replicaConfig(node), snapshotNodeOptions(url, node))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { n.Close() })
		return n
	}
	firstRetained := func() uint64 {
		t.Helper()
		name, _ := StreamName("project:alpha")
		stream, err := js.Stream(context.Background(), name)
		if err != nil {
			t.Fatal(err)
		}
		info, err := stream.Info(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return info.State.FirstSeq
	}
	converged := func(n *Node, sequence uint64, key string, value byte) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		got, err := n.Read(ctx, ReadRequest{Namespace: "project:alpha", Key: key, MinSequence: sequence})
		if err != nil || !got.Found || !bytes.Equal(got.Value, bytes.Repeat([]byte{value}, 400)) {
			st, _ := n.Status()
			t.Fatalf("read %s at %d: found=%v err=%v status=%+v", key, sequence, got.Found, err, st)
		}
	}

	owner := open(filepath.Join(t.TempDir(), "owner.zova"), "owner")
	replicaPath := filepath.Join(t.TempDir(), "replica.zova")
	replica := open(replicaPath, "replica")

	// Two snapshots are needed before the stream is truncated behind the first.
	first := writeRecords(t, owner, "a", 20)
	one := waitNode(t, owner, func(s NodeStatus) bool { return s.SnapshotSequence > 0 && s.PublishedSequence == first })
	second := writeRecords(t, owner, "b", 20)
	waitNode(t, owner, func(s NodeStatus) bool {
		return s.SnapshotSequence > one.SnapshotSequence && s.PublishedSequence == second
	})
	if got := firstRetained(); got <= 1 {
		t.Fatalf("history not truncated behind a snapshot: first=%d", got)
	}
	converged(replica, second, "b-19", 19)

	// An empty replica cannot replay from the start any more.
	other := open(filepath.Join(t.TempDir(), "other.zova"), "other")
	converged(other, second, "a-0", 0)
	converged(other, second, "b-19", 19)
	if n := queryInt(t, other.replica.db, "SELECT count(*) FROM jlite_applied"); n >= int64(second) {
		t.Fatalf("fresh replica replayed the whole log: %d", n)
	}

	// A replica that falls behind the retained history restores and catches up.
	if err := replica.Close(); err != nil {
		t.Fatal(err)
	}
	third := writeRecords(t, owner, "c", 20)
	two := waitNode(t, owner, func(s NodeStatus) bool { return s.SnapshotSequence > second && s.PublishedSequence == third })
	fourth := writeRecords(t, owner, "d", 20)
	if _, err := owner.Write(context.Background(), WriteRequest{RequestID: "drop", Namespace: "project:alpha", Operation: Delete, Key: "a-0"}); err != nil {
		t.Fatal(err)
	}
	fourth++
	waitNode(t, owner, func(s NodeStatus) bool {
		return s.SnapshotSequence > two.SnapshotSequence && s.PublishedSequence == fourth
	})
	if got := firstRetained(); got <= second {
		t.Fatalf("history still reaches the stopped replica: first=%d", got)
	}
	replica = open(replicaPath, "replica")
	converged(replica, fourth, "d-19", 19)
	converged(other, fourth, "d-19", 19)
	for _, n := range []*Node{owner, replica, other} {
		got, err := n.Get(ReadRequest{Namespace: "project:alpha", Key: "a-0"})
		if err != nil || got.Found || got.AppliedSequence != fourth {
			t.Fatalf("deleted record: %+v %v", got, err)
		}
	}
	st, err := replica.Status()
	if err != nil || !st.Ready || st.Blocked != "" {
		t.Fatalf("restored replica: %+v %v", st, err)
	}

	// A restarted owner continues from the published snapshots.
	ownerPath := owner.writer.path
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	owner = open(ownerPath, "owner")
	before := waitNode(t, owner, func(s NodeStatus) bool { return s.Connected })
	fifth := writeRecords(t, owner, "e", 20)
	waitNode(t, owner, func(s NodeStatus) bool { return s.SnapshotSequence > fourth && s.PublishedSequence == fifth })
	converged(replica, fifth, "e-19", 19)
	if before.Blocked != "" {
		t.Fatalf("restarted owner: %+v", before)
	}

	// Retry results and replica ledgers follow the truncation floor. A retry
	// inside the window returns its original result; an older one is a new write.
	owner.writer.mu.Lock()
	requests := queryInt(t, owner.writer.db, "SELECT count(*) FROM jlite_requests")
	owner.writer.mu.Unlock()
	if requests >= int64(fifth) {
		t.Fatalf("retry ledger not pruned: %d rows", requests)
	}
	put := func(id string, value byte) uint64 {
		t.Helper()
		result, err := owner.Write(context.Background(), WriteRequest{RequestID: id, Namespace: "project:alpha", Operation: Put, Key: id, Value: bytes.Repeat([]byte{value}, 400)})
		if err != nil {
			t.Fatal(err)
		}
		return result.Sequence
	}
	if got := put("e-19", 19); got != fifth {
		t.Fatalf("retry inside the window: sequence %d, want %d", got, fifth)
	}
	sixth := put("a-0", 0)
	if sixth != fifth+1 {
		t.Fatalf("retry outside the window: sequence %d, want %d", sixth, fifth+1)
	}
	for _, n := range []*Node{replica, other} {
		converged(n, sixth, "a-0", 0)
		deadline := time.Now().Add(10 * time.Second)
		for {
			n.replica.mu.Lock()
			rows := queryInt(t, n.replica.db, "SELECT count(*) FROM jlite_applied")
			n.replica.mu.Unlock()
			// Both replicas restored at or before second and replayed from there.
			if rows < int64(sixth-second) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("replica ledger not pruned: %d rows", rows)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func TestReplicaFallsBackToPreviousSnapshot(t *testing.T) {
	s, js := publisherServer(t, t.TempDir(), replicaConfig("owner"))
	ctx := context.Background()
	owner, err := OpenNode(filepath.Join(t.TempDir(), "owner.zova"), "project:alpha", replicaConfig("owner"), snapshotNodeOptions(s.ClientURL(), "owner"))
	if err != nil {
		t.Fatal(err)
	}
	last := writeRecords(t, owner, "a", 20)
	waitNode(t, owner, func(s NodeStatus) bool { return s.SnapshotSequence > 0 && s.PublishedSequence == last })
	// Stop the owner so the snapshot stream is stable, then append a newer
	// snapshot whose content does not match its manifest.
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	name, _ := SnapshotStreamName("project:alpha")
	stream, err := js.Stream(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	good, err := readManifest(ctx, stream, snapshotManifests("project:alpha"))
	if err != nil || good == nil {
		t.Fatalf("published snapshot: %+v %v", good, err)
	}
	bad := *good
	bad.Sequence++
	bad.LogSequence = max(bad.LogSequence, bad.Sequence)
	bad.Previous = &snapshotRef{Sequence: good.Sequence, LogSequence: good.LogSequence, FirstChunk: good.FirstChunk}
	chunk, err := js.Publish(ctx, snapshotSubject("project:alpha", bad.Sequence, "c"), []byte("not a database"))
	if err != nil {
		t.Fatal(err)
	}
	bad.FirstChunk, bad.Chunks, bad.Size = chunk.Sequence, 1, int64(len("not a database"))
	wire, _ := json.Marshal(bad)
	if _, err := js.Publish(ctx, snapshotSubject("project:alpha", bad.Sequence, "m"), wire); err != nil {
		t.Fatal(err)
	}
	if err := fetchSnapshot(ctx, stream, &bad, filepath.Join(t.TempDir(), "bad.zova"), DefaultPublisherOptions()); !errors.Is(err, ErrSnapshot) {
		t.Fatalf("damaged snapshot accepted: %v", err)
	}
	replica, err := OpenNode(filepath.Join(t.TempDir(), "replica.zova"), "project:alpha", replicaConfig("replica"), snapshotNodeOptions(s.ClientURL(), "replica"))
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close()
	wait, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	got, err := replica.Read(wait, ReadRequest{Namespace: "project:alpha", Key: "a-19", MinSequence: last})
	if err != nil || !got.Found {
		st, _ := replica.Status()
		t.Fatalf("replica after fallback: %+v %v status=%+v", got, err, st)
	}
	if n := queryInt(t, replica.replica.db, "SELECT count(*) FROM jlite_applied"); n >= int64(last) {
		t.Fatalf("replica replayed the log instead of restoring: %d", n)
	}
}
