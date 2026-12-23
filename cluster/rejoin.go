package cluster

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite/internal/engine"
)

// formerOwner reports whether this node last applied a placement of name
// that made it the owner.
func (c *controller) formerOwner(name, self string) (owned bool, err error) {
	s, err := engine.PrepareSQL(c.db, "SELECT owner FROM namespace_work WHERE namespace=?", name)
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil || step == zova.StepDone {
		return false, err
	}
	owner, _, err := s.ColumnText(0)
	return owner == self, err
}

// rejoin lets a node whose ownership of name ended, by retirement or
// revocation, host the namespace again as a standby of a later lineage. Its
// copy, including any commit past the cut, moves aside to
// retired/<namespace>.<time>, and the node forgets that lineage's owner
// state, so it then bootstraps like a new standby. A transaction the copy
// still holds prepared must be decided: from then on only the later lineage's
// copy counts toward its outcome. Each step can be repeated: an interrupted
// rejoin finishes on the next reconcile. The caller holds reconcile.
func (r *Runtime) rejoin(ctx context.Context, name string) error {
	if err := r.requireDecided(ctx, name); err != nil {
		return err
	}
	if err := r.detach(name); err != nil {
		return err
	}
	if err := r.retireFiles(name); err != nil {
		return err
	}
	if err := r.controller.forget(name); err != nil {
		return err
	}
	r.metrics.rejoins.Add(1)
	return nil
}

// retireFiles moves this node's closed copy of name, if it has one, to
// retired/<namespace>.<time>.
func (r *Runtime) retireFiles(name string) error {
	dir := filepath.Join(r.dir, "namespaces", name)
	if _, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	retired := filepath.Join(r.dir, "retired")
	if err := os.MkdirAll(retired, 0700); err != nil {
		return err
	}
	if err := os.Rename(dir, filepath.Join(retired, fmt.Sprintf("%s.%d", name, time.Now().UnixNano()))); err != nil {
		return err
	}
	return errors.Join(engine.SyncDir(retired), engine.SyncDir(filepath.Dir(dir)))
}

// forget drops what this node recorded about a copy that moved aside: its
// holds, whose native prepares moved with it, its lineage's work, and its
// rows in the further tables. The fence goes last: while it remains, the next
// reconcile repeats a rejoin.
func (c *controller) forget(name string, further ...string) error {
	if err := c.setHolds(name, nil); err != nil {
		return err
	}
	for _, table := range append(further, "replication_work", "promotion_work", "bootstrap_refresh", "standby_progress", "owner_fences") {
		if err := engine.ExecuteSQL(c.db, "DELETE FROM "+table+" WHERE namespace=?", name); err != nil {
			return err
		}
	}
	return nil
}

// requireDecided returns ErrTxHeld while a transaction name holds has no
// recorded decision. It does not wait for the resolution: a successor
// records that only after every standby received it, and the node that is
// rejoining is one of them.
func (r *Runtime) requireDecided(ctx context.Context, name string) error {
	hs, err := r.controller.txHolds(name)
	if err != nil || len(hs) == 0 {
		return err
	}
	site, err := bindTxSite(ctx, r)
	if err != nil {
		return err
	}
	for _, h := range hs {
		d, err := site.read(ctx, h.Key)
		if err != nil {
			return err
		}
		if d.Decision == "" {
			return engine.ErrTxHeld
		}
	}
	return nil
}
