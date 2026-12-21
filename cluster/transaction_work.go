package cluster

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
)

// Only a durable local interlock. A row never authorizes commit or abort.
// Store names the store the transaction holds; nil means main.
type txHold struct {
	Key, Database, History string
	Revision               uint64
	Store                  *jlite.StoreSpec `json:",omitempty"`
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

func (c *controller) hold(name string) (h txHold, err error) {
	data, err := c.txValue("hold." + name)
	if err != nil || data == "" {
		return h, err
	}
	if json.Unmarshal([]byte(data), &h) != nil || len(h.Key) != 32 || strings.Trim(h.Key, "0123456789abcdef") != "" || h.Database == "" || h.History == "" || h.Revision == 0 {
		return h, engine.ErrTxInvariant
	}
	return h, nil
}

// A controller hold can precede prepare or outlive resolution. The reverse
// is unsafe: an installed native prepare must always have its exact hold,
// and only the member the hold records is held.
func (n *Node) checkPrepared(h txHold) error {
	status, err := n.Status()
	if err != nil {
		return err
	}
	w, err := n.writer.Member(h.Store)
	if err != nil {
		return err
	}
	for _, held := range n.writer.TxHeldMembers() {
		if held != w {
			return engine.ErrTxInvariant
		}
	}
	return w.Locked(func(db *zova.DB) error {
		if w.TxHeldLocked() && h.Key == "" || h.Key != "" && (h.Database != status.DatabaseID || h.History != status.HistoryID || h.Revision != status.AssignmentRevision) {
			return engine.ErrTxInvariant
		}
		prepared, err := db.PreparedTransactions()
		if err != nil {
			return engine.TxNativeError(err)
		}
		for _, p := range prepared {
			if !p.Installed || hex.EncodeToString(p.XID[:]) != h.Key {
				return engine.ErrTxInvariant
			}
		}
		w.SetTxHeldLocked(h.Key != "")
		return nil
	})
}

func (c *controller) requireFree(name string) error {
	h, err := c.hold(name)
	if err != nil {
		return err
	}
	if h.Key != "" {
		return engine.ErrTxHeld
	}
	return nil
}

// Only called by the qualification harness. Pin the authority incarnation in
// controller Zova before admitting any distributed operation.
func openTxSite(ctx context.Context, r *Runtime) (*txSite, error) {
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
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
