package cluster

import (
	"context"
	"errors"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"jlite"
	"jlite/internal/testkit"
)

func TestNodeCloseDrainsAcceptedWritesAndReportsFinalPosition(t *testing.T) {
	cfg := testkit.LocalConfig()
	cfg.Limits.BatchWait = 200 * time.Millisecond
	o := DefaultNodeOptions()
	n, err := OpenNode(filepath.Join(t.TempDir(), "owner.zova"), "project:alpha", cfg, o)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	var wg sync.WaitGroup
	results := make(chan error, 10)
	for i := range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := testkit.Write()
			req.RequestID = "drain-" + strconv.Itoa(i)
			_, err := n.Write(context.Background(), req)
			results <- err
		}()
	}
	deadline := time.Now().Add(time.Second)
	for {
		s, err := n.writer.Status(false)
		testkit.Check(t, err)
		if s.PendingOperations == 10 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("writes were not admitted")
		}
		time.Sleep(time.Millisecond)
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	st, err := n.Status()
	if err != nil || st.LocalSequence != 10 || st.PendingOperations != 0 || st.Ready {
		t.Fatalf("final shutdown progress: %+v %v", st, err)
	}
}

func TestNodeReadWaitsForLocalCommit(t *testing.T) {
	cfg := testkit.LocalConfig()
	n, err := OpenNode(filepath.Join(t.TempDir(), "owner.zova"), "project:alpha", cfg, DefaultNodeOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	req := testkit.Write()
	req.Mutations = append(req.Mutations, jlite.Mutation{Operation: jlite.Put, Key: "second", Value: []byte("committed")})
	read := jlite.ReadRequest{Namespace: req.Namespace, Key: "second", MinSequence: 1}
	if _, err := n.Get(read); !errors.Is(err, jlite.ErrNotApplied) {
		t.Fatalf("before write: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { _, err := n.Write(ctx, req); result <- err }()
	got, err := n.Read(ctx, read)
	if err != nil || got.AppliedSequence != 1 || string(got.Value) != "committed" {
		t.Fatalf("after write: %+v %v", got, err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}
