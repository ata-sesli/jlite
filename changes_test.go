package jlite

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func trackedConfig(node string) Config {
	c := managedConfig(node)
	c.Namespaces[0].Tables = []TableSpec{{Name: "users", PrimaryKey: []string{"id"},
		Columns: []ColumnSpec{{Name: "id", Type: "integer"}, {Name: "name", Type: "text", NotNull: true}, {Name: "avatar", Type: "blob"}}}}
	c.Namespaces[0].Tracking = []TrackingSpec{{}, {Table: "users"}}
	return c
}

// changeMirror applies batches the way a subscriber would.
type changeMirror struct {
	t       *testing.T
	sub     *Subscription
	records map[string]string
	rows    map[string]map[string]json.RawMessage
	resets  int
	epochs  []uint64
	// owner reports the publisher's progress on failure.
	owner *Runtime
}

func mirror(t *testing.T, sub *Subscription) *changeMirror {
	return &changeMirror{t: t, sub: sub, records: map[string]string{}, rows: map[string]map[string]json.RawMessage{}}
}

// until applies batches until done holds.
func (m *changeMirror) until(ctx context.Context, done func() bool) {
	m.t.Helper()
	for !done() {
		wait, cancel := context.WithTimeout(ctx, time.Second)
		b, err := m.sub.Next(wait)
		cancel()
		if errors.Is(err, ErrNoChange) && ctx.Err() == nil {
			continue
		}
		if err != nil {
			var progress []TrackingProgress
			if m.owner != nil {
				s, _ := m.owner.Status(testWrite().Namespace)
				progress = s.Tracking
			}
			m.t.Fatalf("next: %v (records %v, tracking %+v)", err, m.records, progress)
		}
		if b.Reset {
			m.resets++
		}
		if b.CommitToken == "" && len(b.Entries) != 0 {
			m.t.Fatalf("batch without a confirmed position: %+v", b)
		}
		m.epochs = append(m.epochs, b.OwnershipEpoch)
		for _, e := range b.Entries {
			if b.Table == "" {
				if e.Deleted {
					delete(m.records, e.Key)
				} else {
					m.records[e.Key] = string(e.Value)
				}
				continue
			}
			id := string(e.PrimaryKey["id"])
			if e.Deleted {
				delete(m.rows, id)
			} else {
				m.rows[id] = e.Row
			}
		}
		checkNative(m.t, m.sub.Ack(ctx, b))
	}
}

func (m *changeMirror) has(key, value string) func() bool {
	return func() bool { v, ok := m.records[key]; return ok && v == value }
}

func putKey(t *testing.T, ctx context.Context, r *Runtime, key, value string) WriteResult {
	t.Helper()
	for {
		res, err := r.Write(ctx, WriteRequest{RequestID: "put-" + key + "-" + value, Namespace: testWrite().Namespace,
			Mutations: []Mutation{{Operation: Put, Key: key, Value: []byte(value)}}})
		if err == nil {
			return res
		}
		if ctx.Err() != nil {
			t.Fatalf("put %s: %v", key, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func awaitTracking(t *testing.T, ctx context.Context, r *Runtime, ok func([]TrackingProgress) bool) {
	t.Helper()
	ns := testWrite().Namespace
	for {
		s, err := r.Status(ns)
		if err == nil && ok(s.Tracking) {
			return
		}
		if ctx.Err() != nil {
			t.Fatalf("tracking: %+v %v", s.Tracking, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestChangeSubscription(t *testing.T) {
	o, _ := recoveryCluster(t)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	owner := managedOpen(t, t.TempDir(), trackedConfig("owner"), o)
	managedOpen(t, t.TempDir(), trackedConfig("replica"), o)
	ns := testWrite().Namespace
	records := SubscribeOptions{Namespace: ns, Name: "mirror"}
	if _, err := owner.Subscribe(ctx, records); !errors.Is(err, ErrChangesUnavailable) {
		t.Fatalf("before provisioning: %v", err)
	}
	if _, err := owner.Subscribe(ctx, SubscribeOptions{Namespace: ns, Table: "Bad-Name", Name: "x"}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("invalid table: %v", err)
	}
	awaitTracking(t, ctx, owner, func(p []TrackingProgress) bool {
		return len(p) == 2 && p[0].LastError == ErrChangesUnavailable.Error()
	})
	checkNative(t, owner.ProvisionChanges(ctx, ChangeStreamOptions{}))

	sub, err := owner.Subscribe(ctx, records)
	checkNative(t, err)
	m := mirror(t, sub)
	// Changes before the initial reset are in the table, not in batches.
	m.until(ctx, func() bool { return m.resets == 1 })
	putKey(t, ctx, owner, "a", "1")
	putKey(t, ctx, owner, "b", "2")
	_, err = owner.Write(ctx, WriteRequest{RequestID: "del-a", Namespace: ns, Mutations: []Mutation{{Operation: Delete, Key: "a"}}})
	checkNative(t, err)
	m.until(ctx, func() bool { _, ok := m.records["a"]; return !ok && m.has("b", "2")() })
	if m.resets != 1 {
		t.Fatalf("a new subscription starts with one reset, got %d", m.resets)
	}

	users, err := owner.Subscribe(ctx, SubscribeOptions{Namespace: ns, Table: "users", Name: "mirror"})
	checkNative(t, err)
	u := mirror(t, users)
	u.until(ctx, func() bool { return u.resets == 1 })
	_, err = owner.Write(ctx, WriteRequest{RequestID: "ada", Namespace: ns, Mutations: []Mutation{{Operation: Insert, Table: "users",
		Row: row(map[string]string{"id": "1", "name": `"Ada"`, "avatar": `"AAH/"`})}}})
	checkNative(t, err)
	u.until(ctx, func() bool { return u.rows["1"] != nil })
	if r := u.rows["1"]; string(r["name"]) != `"Ada"` || string(r["avatar"]) != `"AAH/"` || string(r["id"]) != "1" {
		t.Fatalf("row: %v", r)
	}
	// A column added to a tracked table reaches subscribers.
	tables := trackedConfig("owner").Namespaces[0].Tables
	tables[0].Columns = append(tables[0].Columns, ColumnSpec{Name: "email", Type: "text"})
	_, err = owner.ChangeSchema(ctx, ns, tables)
	checkNative(t, err)
	_, err = owner.Write(ctx, WriteRequest{RequestID: "bo", Namespace: ns, Mutations: []Mutation{{Operation: Insert, Table: "users",
		Row: row(map[string]string{"id": "2", "name": `"Bo"`, "email": `"bo@x"`})}}})
	checkNative(t, err)
	u.until(ctx, func() bool { return u.rows["2"] != nil })
	if r := u.rows["2"]; string(r["email"]) != `"bo@x"` {
		t.Fatalf("added column: %v", r)
	}
	// Dropping a column rebuilds the table: its history restarts, and
	// subscribers reset and read it again.
	tables[0].Columns = slices.DeleteFunc(tables[0].Columns, func(c ColumnSpec) bool { return c.Name == "avatar" })
	_, err = owner.ChangeSchema(ctx, ns, tables)
	checkNative(t, err)
	u.until(ctx, func() bool { return u.resets == 2 })
	_, err = owner.Write(ctx, WriteRequest{RequestID: "cy", Namespace: ns, Mutations: []Mutation{{Operation: Insert, Table: "users",
		Row: row(map[string]string{"id": "3", "name": `"Cy"`})}}})
	checkNative(t, err)
	u.until(ctx, func() bool { return u.rows["3"] != nil })
	if r := u.rows["3"]; string(r["name"]) != `"Cy"` || r["avatar"] != nil {
		t.Fatalf("rebuilt table row: %v", r)
	}

	// The subscription is durable: a reopened one resumes without a reset.
	sub, err = owner.Subscribe(ctx, records)
	checkNative(t, err)
	m.sub = sub
	putKey(t, ctx, owner, "c", "3")
	m.until(ctx, m.has("c", "3"))
	if m.resets != 1 {
		t.Fatalf("resumed subscription reset: %d", m.resets)
	}

	// A subscriber that misses discarded batches is told to reset.
	late, err := owner.Subscribe(ctx, SubscribeOptions{Namespace: ns, Name: "late"})
	checkNative(t, err)
	l := mirror(t, late)
	l.until(ctx, func() bool { return l.resets == 1 })
	js, s, err := owner.changes(ctx)
	checkNative(t, err)
	cfg := s.CachedInfo().Config
	cfg.MaxMsgsPerSubject = 1
	_, err = js.UpdateStream(ctx, cfg)
	checkNative(t, err)
	putKey(t, ctx, owner, "d", "4")
	m.until(ctx, m.has("d", "4"))
	putKey(t, ctx, owner, "e", "5")
	m.until(ctx, m.has("e", "5"))
	l.until(ctx, l.has("e", "5"))
	if l.resets != 2 {
		t.Fatalf("gap not reported: %d resets", l.resets)
	}
	if _, ok := l.records["d"]; ok {
		t.Fatal("discarded batch delivered")
	}
	checkNative(t, owner.Unsubscribe(ctx, SubscribeOptions{Namespace: ns, Name: "late"}))
	if _, err = s.Consumer(ctx, subscriptionName(SubscribeOptions{Namespace: ns, Name: "late"})); !errors.Is(err, jetstream.ErrConsumerNotFound) {
		t.Fatalf("unsubscribed: %v", err)
	}

	// Tracking names tables: a renamed table leaves it until the
	// configuration names the new name.
	tables[0].Name, tables[0].From = "people", "users"
	_, err = owner.ChangeSchema(ctx, ns, tables)
	checkNative(t, err)
	awaitTracking(t, ctx, owner, func(p []TrackingProgress) bool {
		return len(p) == 2 && p[0].LastError == "" && strings.Contains(p[1].LastError, "not in the namespace's schema")
	})
}

// A stalled publisher whose history passes the key budget resets its
// subscribers instead of blocking writes or skipping changes silently.
func TestChangeResetAfterExpiry(t *testing.T) {
	o, _ := recoveryCluster(t)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	cfg := func(node string) Config {
		c := trackedConfig(node)
		c.Namespaces[0].Tracking = []TrackingSpec{{MaxKeys: 4}}
		return c
	}
	owner := managedOpen(t, t.TempDir(), cfg("owner"), o)
	managedOpen(t, t.TempDir(), cfg("replica"), o)
	checkNative(t, owner.ProvisionChanges(ctx, ChangeStreamOptions{}))
	sub, err := owner.Subscribe(ctx, SubscribeOptions{Namespace: testWrite().Namespace, Name: "mirror"})
	checkNative(t, err)
	m := mirror(t, sub)
	m.owner = owner
	m.until(ctx, func() bool { return m.resets == 1 })
	putKey(t, ctx, owner, "first", "1")
	m.until(ctx, m.has("first", "1"))

	changesPaused.Store(true)
	t.Cleanup(func() { changesPaused.Store(false) })
	for i := range 12 {
		putKey(t, ctx, owner, string(rune('a'+i)), "x")
	}
	awaitTracking(t, ctx, owner, func(p []TrackingProgress) bool { return len(p) == 1 && p[0].Expired == "key_budget" })
	changesPaused.Store(false)
	m.until(ctx, func() bool { return m.resets == 2 })
	putKey(t, ctx, owner, "after", "1")
	m.until(ctx, m.has("after", "1"))
	if m.resets != 2 {
		t.Fatalf("resets: %d", m.resets)
	}
	awaitTracking(t, ctx, owner, func(p []TrackingProgress) bool {
		return len(p) == 1 && p[0].Expired == "" && p[0].Published == p[0].Head && p[0].Acknowledged == p[0].Head
	})
}

// After a planned switchover the successor continues the same change
// sequence from the last published batch, without a reset.
func TestChangeSwitchover(t *testing.T) {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, trackedConfig("owner"))
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	a := managedOpen(t, t.TempDir(), trackedConfig("owner"), o)
	b := managedOpen(t, t.TempDir(), trackedConfig("replica"), o)
	ns := testWrite().Namespace
	checkNative(t, a.ProvisionChanges(ctx, ChangeStreamOptions{}))
	sub, err := a.Subscribe(ctx, SubscribeOptions{Namespace: ns, Name: "mirror"})
	checkNative(t, err)
	m := mirror(t, sub)
	m.owner = a
	m.until(ctx, func() bool { return m.resets == 1 })
	before := putKey(t, ctx, a, "before", "1")
	m.until(ctx, m.has("before", "1"))
	covered := func(token string) {
		cut, err := decodeToken(token)
		checkNative(t, err)
		awaitReplication(t, a, func(s NodeStatus) bool { return len(s.Standbys) == 1 && s.Standbys[0].Applied >= cut.K })
	}
	covered(before.CommitToken)

	p, err := a.Placement(ctx, ns)
	checkNative(t, err)
	// Tracking commits can follow the write too: retry until the standby
	// holds the owner's current cut.
	revision := p.Revision
	for {
		if p, err = a.NominateStandby(ctx, ns, "replica", revision); !errors.Is(err, ErrStandbyBehind) || ctx.Err() != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	checkNative(t, err)
	last := putKey(t, ctx, a, "final", "1")
	checkNative(t, a.Drain(ctx))
	covered(last.CommitToken)
	// Tracking acknowledgements can follow the last write: retry until
	// the standby holds the final cut.
	for {
		if _, err = a.Switchover(ctx, ns, "replica", p.Revision); !errors.Is(err, ErrStandbyBehind) || ctx.Err() != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	checkNative(t, err)
	m.until(ctx, m.has("final", "1"))
	m.owner = b
	putKey(t, ctx, b, "after", "1")
	m.until(ctx, m.has("after", "1"))
	if m.resets != 1 {
		t.Fatalf("switchover reset the sequence: %d resets", m.resets)
	}
	if first, final := m.epochs[0], m.epochs[len(m.epochs)-1]; final <= first {
		t.Fatalf("epochs %v", m.epochs)
	}
}
