package engine

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"jlite"
	"jlite/internal/testkit"
)

// spanReads reads key from main and from every store of spanConfig.
func spanReads(key string) []jlite.ReadRequest {
	const ns = "project:alpha"
	return []jlite.ReadRequest{
		{Namespace: ns, Key: key},
		{Namespace: ns, Store: "media", Object: jlite.ObjectID([]byte(key))},
		{Namespace: ns, Collection: "docs", Key: key},
		{Namespace: ns, Graph: "links", Key: key},
		{Namespace: ns, Table: "users", Limit: 10},
	}
}

// Reads of several members come from one commit while spanning writes run.
func TestSnapshotReadsOneCommit(t *testing.T) {
	w, write := spanWriter(t)
	set := func(i int) []jlite.Mutation {
		return []jlite.Mutation{
			{Operation: jlite.Put, Key: "n", Value: fmt.Append(nil, i)},
			{Operation: jlite.VectorPut, Collection: "docs", Key: "n", Vector: []float32{float32(i), 0}},
			{Operation: jlite.Upsert, Table: "users", Row: testkit.Row(map[string]string{"id": "1", "name": `"n"`, "score": fmt.Sprint(i)})},
		}
	}
	write("n0", set(0)...)
	done := make(chan error, 1)
	go func() {
		for i := range 300 {
			if _, err := w.Write(t.Context(), testkit.RowWrite(fmt.Sprint("n", i+1), set(i+1)...)); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	seen := map[string]bool{}
	for running := true; running; {
		select {
		case err := <-done:
			testkit.Check(t, err)
			running = false
		default:
		}
		got, err := w.Snapshot([]jlite.ReadRequest{
			{Namespace: "project:alpha", Key: "n"},
			{Namespace: "project:alpha", Collection: "docs", Key: "n"},
			{Namespace: "project:alpha", Table: "users", PrimaryKey: testkit.Row(map[string]string{"id": "1"})},
		})
		testkit.Check(t, err)
		n := string(got.Results[0].Value)
		if v := fmt.Sprint(got.Results[1].Vector[0]); v != n || string(got.Results[2].Row["score"]) != n {
			t.Fatalf("record %s with vector %s and row %s", n, v, got.Results[2].Row["score"])
		}
		seen[n] = true
	}
	if len(seen) < 3 {
		t.Fatalf("the reads saw only %d commits", len(seen))
	}
}

// Marks change with everything that can change a result, and only then.
func TestSnapshotMarks(t *testing.T) {
	w, write := spanWriter(t)
	reads := spanReads("a")
	members := func(rs []jlite.ReadRequest) (out []jlite.StoreSpec) {
		for _, r := range rs {
			if st := ReadMember(r); !slices.Contains(out, st) {
				out = append(out, st)
			}
		}
		return out
	}
	users := testkit.SchemaConfig().Namespaces[0].Tables
	wider := slices.Clone(users)
	wider[0].Columns = append(slices.Clone(users[0].Columns), jlite.ColumnSpec{Name: "email", Type: "text"})
	extra := []jlite.StoreSpec{{Role: "object", Name: "extra"}}
	chunk := []byte("chunk")
	for _, tc := range []struct {
		name string
		// read is the read whose marks are compared, or -1 for all.
		read    int
		changes bool
		do      func()
	}{
		{"record", 0, true, func() { write("r1", spanPut("a")[0]) }},
		{"row", 4, true, func() {
			write("r2", jlite.Mutation{Operation: jlite.Upsert, Table: "users", Row: testkit.Row(map[string]string{"id": "1", "name": `"x"`})})
		}},
		{"object", 1, true, func() { write("r3", spanPut("a")[1]) }},
		{"object chunk", 1, true, func() {
			write("r4", jlite.Mutation{Operation: jlite.ObjectChunk, Store: "media", Key: jlite.ObjectID(chunk), Value: chunk})
		}},
		{"vector", 2, true, func() { write("r5", spanPut("a")[2]) }},
		{"graph", 3, true, func() { write("r6", spanPut("a")[3]) }},
		{"spanning write seen in main", 0, true, func() { write("r7", spanPut("b")...) }},
		{"spanning write seen in a store", 3, true, func() { write("r8", spanPut("c")...) }},
		{"write elsewhere", 0, false, func() { write("r9", spanPut("d")[2]) }},
		{"rejected write", -1, false, func() {
			rejected(t, w, "bad", jlite.Mutation{Operation: jlite.Upsert, Table: "users", Row: testkit.Row(map[string]string{"id": "3", "nope": "1"})})
		}},
		{"schema change", -1, true, func() {
			_, _, err := w.ChangeSchema(wider)
			testkit.Check(t, err)
		}},
		{"store added", 0, true, func() {
			_, _, err := w.AddStores(extra)
			testkit.Check(t, err)
		}},
		{"store removed and added back", 0, true, func() {
			_, _, err := w.RemoveStores(extra, nil)
			testkit.Check(t, err)
			_, _, err = w.AddStores(extra)
			testkit.Check(t, err)
		}},
		{"read store removed", 2, true, func() {
			_, _, err := w.RemoveStores([]jlite.StoreSpec{{Role: "vector", Name: "default"}}, nil)
			testkit.Check(t, err)
		}},
	} {
		rs := reads
		if tc.read >= 0 {
			rs = reads[tc.read : tc.read+1]
		}
		got, err := w.Snapshot(rs)
		testkit.Check(t, err)
		before, err := w.Marks(members(rs))
		testkit.Check(t, err)
		if !before.Equal(got.Marks) {
			t.Fatalf("%s: marks differ without a change: %+v %+v", tc.name, got.Marks, before)
		}
		tc.do()
		after, err := w.Marks(members(rs))
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if after.Equal(got.Marks) == tc.changes {
			t.Errorf("%s: marks %+v then %+v, want a change: %v", tc.name, got.Marks, after, tc.changes)
		}
	}
	if _, err := w.Snapshot(reads); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("read of a removed store: %v", err)
	}
}

// Each read of a snapshot keeps its own minimum.
func TestSnapshotNotApplied(t *testing.T) {
	w, _ := spanWriter(t)
	rs := spanReads("a")
	rs[2].MinSequence = 2
	if _, err := w.Snapshot(rs); !errors.Is(err, jlite.ErrNotApplied) {
		t.Fatalf("read past the store's position: %v", err)
	}
}
