package cluster

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
)

// Only a durable local interlock. A row never authorizes commit or abort.
// Members names the members the transaction holds; the zero StoreSpec is main.
// Parts names the members it writes in every namespace, for snapshot reads.
type txHold struct {
	Key, Database, History string
	Revision               uint64
	Members                []jlite.StoreSpec
	Parts                  map[string][]jlite.StoreSpec
}

func (c *controller) txValue(key string) (value string, err error) {
	s, err := engine.PrepareSQL(c.db, "SELECT value FROM transaction_work WHERE name=?", key)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil || step == zova.StepDone {
		return "", err
	}
	value, ok, err := s.ColumnText(0)
	if !ok || value == "" {
		return "", errors.Join(engine.ErrTxInvariant, err)
	}
	return value, err
}

// Zova holds at most eight prepared transactions per set.
const maxHolds = 8

// txHolds returns the namespace's holds, which share no member. One row
// lists them; the reconcile lock serializes every change.
func (c *controller) txHolds(name string) (hs []txHold, err error) {
	data, err := c.txValue("hold." + name)
	if err != nil || data == "" {
		return nil, err
	}
	if json.Unmarshal([]byte(data), &hs) != nil || len(hs) == 0 || len(hs) > maxHolds {
		return nil, engine.ErrTxInvariant
	}
	for i, h := range hs {
		if len(h.Key) != 32 || strings.Trim(h.Key, "0123456789abcdef") != "" || h.Database == "" || h.History == "" || h.Revision == 0 || len(h.Members) == 0 ||
			slices.ContainsFunc(hs[:i], func(o txHold) bool { return o.Key == h.Key || shareMember(o.Members, h.Members) }) {
			return nil, engine.ErrTxInvariant
		}
	}
	return hs, nil
}

// setHolds replaces the namespace's holds; none deletes the row.
func (c *controller) setHolds(name string, hs []txHold) error {
	if len(hs) == 0 {
		return engine.ExecuteSQL(c.db, "DELETE FROM transaction_work WHERE name=?", "hold."+name)
	}
	data, err := json.Marshal(hs)
	if err != nil {
		return err
	}
	return engine.ExecuteSQL(c.db, "INSERT INTO transaction_work VALUES(?,?) ON CONFLICT(name) DO UPDATE SET value=excluded.value", "hold."+name, string(data))
}

// holding reports whether the namespace holds transaction key.
func (c *controller) holding(name, key string) (bool, error) {
	hs, err := c.txHolds(name)
	return slices.ContainsFunc(hs, func(h txHold) bool { return h.Key == key }), err
}

func shareMember(a, b []jlite.StoreSpec) bool {
	return slices.ContainsFunc(a, func(st jlite.StoreSpec) bool { return slices.Contains(b, st) })
}

// mayHold reports whether a new transaction may hold members beside the
// namespace's holds: it shares none with them, and Zova has a free slot.
func mayHold(hs []txHold, members []jlite.StoreSpec) bool {
	return len(hs) < maxHolds && !slices.ContainsFunc(hs, func(h txHold) bool { return shareMember(h.Members, members) })
}

// A controller hold can precede prepare or outlive resolution. The reverse
// is unsafe: an installed native prepare must always have its exact hold,
// and only the members the holds record are held. The set lists every
// member's prepared transactions.
func (n *Node) checkPrepared(hs []txHold) error {
	status, err := n.Status()
	if err != nil {
		return err
	}
	var held []*engine.TxWriter
	for _, h := range hs {
		if h.Database != status.DatabaseID || h.History != status.HistoryID || h.Revision != status.AssignmentRevision {
			return engine.ErrTxInvariant
		}
		w, err := n.writer.TxWriter(h.Members)
		if err != nil {
			return err
		}
		held = append(held, w)
	}
	for _, st := range n.writer.TxHeldMembers() {
		if !slices.ContainsFunc(hs, func(h txHold) bool { return slices.Contains(h.Members, st) }) {
			return engine.ErrTxInvariant
		}
	}
	err = n.writer.Locked(func(db *zova.DB) error {
		prepared, err := db.PreparedTransactions()
		if err != nil {
			return engine.TxNativeError(err)
		}
		for _, p := range prepared {
			key := hex.EncodeToString(p.XID[:])
			i := slices.IndexFunc(hs, func(h txHold) bool { return h.Key == key })
			if !p.Installed || i < 0 {
				return engine.ErrTxInvariant
			}
			n.setTx(key, txState{Parts: hs[i].Parts})
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, w := range held {
		w.SetHeld(true)
	}
	return nil
}

func (c *controller) requireFree(name string) error {
	hs, err := c.txHolds(name)
	if err != nil {
		return err
	}
	if len(hs) != 0 {
		return engine.ErrTxHeld
	}
	return nil
}

// Only called by the qualification harness. Pin the authority incarnation in
// controller Zova before admitting any distributed operation.
func openTxSite(ctx context.Context, r *Runtime) (*txSite, error) {
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
	return bindTxSite(ctx, r)
}

// bindTxSite is openTxSite for a caller that holds reconcile.
func bindTxSite(ctx context.Context, r *Runtime) (*txSite, error) {
	if r.closed {
		return nil, jlite.ErrNodeClosed
	}
	if r.cluster == nil {
		return nil, jlite.ErrStaticPlacement
	}
	created, err := r.controller.txValue("stream")
	if err != nil {
		return nil, err
	}
	site := &txSite{r: r, session: rand.Text(), created: created}
	s, err := site.log(ctx)
	if err != nil {
		return nil, err
	}
	if created == "" {
		site.created = s.CachedInfo().Created.UTC().Format(time.RFC3339Nano)
		if err = engine.ExecuteSQL(r.controller.db, "INSERT INTO transaction_work VALUES('stream',?)", site.created); err != nil {
			return nil, err
		}
	}
	return site, nil
}

// Only a cursor and retry keys live here. The authoritative record is
// fetched again under the placement lock for every attempt. Successful
// transitions always append a new event, including the final cleanup event.
type txWork struct {
	Cursor uint64
	Retry  map[string]bool
}

// recover reports more when catch-up or retries remain.
func (t *txSite) recover(ctx context.Context) (more bool, err error) {
	r := t.r
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
	if r.closed {
		return false, jlite.ErrNodeClosed
	}
	s, err := t.log(ctx)
	if err != nil {
		return false, err
	}
	c := r.controller
	prior, err := c.txValue("cursor")
	if err != nil {
		return false, err
	}
	work := txWork{Retry: map[string]bool{}}
	if prior != "" && (json.Unmarshal([]byte(prior), &work) != nil || work.Retry == nil) {
		return false, engine.ErrTxInvariant
	}
	last := s.CachedInfo().State.LastSeq
	if last < work.Cursor {
		return false, jlite.ErrStreamIdentity
	}
	// Bound catch-up work per pass. A crash before the single checkpoint
	// replays the same keys, which is safe even after an uncertain resolution.
	for range min(last-work.Cursor, 32) {
		msg, err := s.GetMsg(ctx, work.Cursor+1)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			// Only a newer revision of the same XID removes a message, and
			// the cursor reaches that revision later.
			work.Cursor++
			continue
		}
		if err != nil {
			return false, err
		}
		key, ok := strings.CutPrefix(msg.Subject, txPrefix)
		if !ok || msg.Sequence != work.Cursor+1 || len(key) != 32 {
			return false, engine.ErrTxInvariant
		}
		work.Retry[key] = true
		work.Cursor++
	}
	var failures []error
	for key := range work.Retry {
		err = t.stepLocked(ctx, key)
		switch {
		case err == nil:
			delete(work.Retry, key)
		case errors.Is(err, errTxConflict), errors.Is(err, errTxPending):
		default:
			failures = append(failures, err)
		}
	}
	data, err := json.Marshal(work)
	if err != nil {
		return false, err
	}
	if prior != string(data) {
		if err = engine.ExecuteSQL(c.db, "INSERT INTO transaction_work VALUES('cursor',?) ON CONFLICT(name) DO UPDATE SET value=excluded.value", string(data)); err != nil {
			return false, err
		}
	}
	return len(work.Retry) > 0 || work.Cursor < last, errors.Join(failures...)
}
