package cluster

import (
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
// state, so it then bootstraps like a new standby. A node still holding a
// prepared transaction keeps its copy and stays offline. Each step can be
// repeated: an interrupted rejoin finishes on the next reconcile.
func (r *Runtime) rejoin(name string) error {
	if err := r.controller.requireFree(name); err != nil {
		return err
	}
	if err := r.detach(name); err != nil {
		return err
	}
	dir := filepath.Join(r.dir, "namespaces", name)
	if _, err := os.Lstat(dir); err == nil {
		retired := filepath.Join(r.dir, "retired")
		if err = os.MkdirAll(retired, 0700); err != nil {
			return err
		}
		if err = os.Rename(dir, filepath.Join(retired, fmt.Sprintf("%s.%d", name, time.Now().UnixNano()))); err != nil {
			return err
		}
		if err = errors.Join(engine.SyncDir(retired), engine.SyncDir(filepath.Dir(dir))); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// The fence goes last: while it remains, the next reconcile repeats
	// the rejoin.
	for _, table := range []string{"replication_work", "promotion_work", "bootstrap_refresh", "standby_progress", "owner_fences"} {
		if err := engine.ExecuteSQL(r.controller.db, "DELETE FROM "+table+" WHERE namespace=?", name); err != nil {
			return err
		}
	}
	r.metrics.rejoins.Add(1)
	return nil
}
