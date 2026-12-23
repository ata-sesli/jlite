package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
)

// catalogue holds the namespaces created at runtime, as this node last read
// them from their placement records. The seed's stay in Runtime.cfg, whose
// hash identifies the cluster.
type catalogue struct {
	mu      sync.RWMutex
	created map[string]jlite.Assignment
	// deleted holds the namespaces, also of the seed, whose deletion this
	// node applied, and whether nothing of them remains here.
	deleted map[string]bool
}

func (c *catalogue) add(a jlite.Assignment) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.created == nil {
		c.created = map[string]jlite.Assignment{}
	}
	c.created[a.Namespace] = a
}

func (c *catalogue) markDeleted(name string, done bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.deleted == nil {
		c.deleted = map[string]bool{}
	}
	c.deleted[name] = done
}

// isDeleted reports whether this node applied a namespace's deletion, and
// whether it finished.
func (c *catalogue) isDeleted(name string) (deleted, done bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	done, deleted = c.deleted[name]
	return deleted, done
}

// assignment returns a namespace's seed assignment, or the last record this
// node read of one created at runtime.
func (r *Runtime) assignment(name string) (jlite.Assignment, error) {
	a, err := r.cfg.Assignment(name)
	if errors.Is(err, jlite.ErrUnknownNamespace) {
		r.created.mu.RLock()
		defer r.created.mu.RUnlock()
		if a, ok := r.created.created[name]; ok {
			return a, nil
		}
	}
	return a, err
}

// known refuses a name without a namespace. A managed node looks a name it
// has not seen up at the broker first.
func (r *Runtime) known(ctx context.Context, name string) error {
	_, err := r.assignment(name)
	if r.cluster != nil && errors.Is(err, jlite.ErrUnknownNamespace) {
		_, err = r.Placement(ctx, name)
	}
	return err
}

// names lists the seed's namespaces in configuration order, then the created
// ones by name, without the deleted ones that left nothing on this node.
func (r *Runtime) names() []string {
	var created []string
	r.created.mu.RLock()
	for name := range r.created.created {
		created = append(created, name)
	}
	r.created.mu.RUnlock()
	slices.Sort(created)
	names := make([]string, 0, len(r.cfg.Namespaces)+len(created))
	for _, a := range r.cfg.Namespaces {
		names = append(names, a.Namespace)
	}
	return slices.DeleteFunc(append(names, created...), r.gone)
}

// gone reports whether a namespace is deleted and left nothing on this node.
func (r *Runtime) gone(name string) bool {
	_, done := r.created.isDeleted(name)
	return done
}

// recordedNames is names with those of placement records this node has not
// read yet.
func (r *Runtime) recordedNames(ctx context.Context) ([]string, error) {
	names := r.names()
	s, err := r.control(ctx, false)
	if err != nil {
		return names, err
	}
	info, err := s.Info(ctx, jetstream.WithSubjectFilter(placementSubject("*")))
	if err != nil {
		return names, err
	}
	var found []string
	for subject := range info.State.Subjects {
		if name := strings.TrimPrefix(subject, placementSubject("")); !slices.Contains(names, name) && !r.gone(name) {
			found = append(found, name)
		}
	}
	slices.Sort(found)
	return append(names, found...), nil
}

// loadCreated fills the catalogue with the records this node accepted, and
// the deletions it finished, before it restarted.
func (r *Runtime) loadCreated() (err error) {
	s, err := engine.PrepareSQL(r.controller.db, "SELECT assignment FROM placements")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	for {
		step, err := s.Step()
		if err != nil || step == zova.StepDone {
			return err
		}
		data, ok, err := s.ColumnText(0)
		var p jlite.Placement
		if err != nil || !ok || json.Unmarshal([]byte(data), &p) != nil {
			return errors.Join(jlite.ErrIdentityMismatch, err)
		}
		if _, err = r.cfg.Assignment(p.Namespace); errors.Is(err, jlite.ErrUnknownNamespace) {
			r.created.add(p.Assignment)
		}
		if p.Deleted {
			r.created.markDeleted(p.Namespace, true)
		}
	}
}

// setRestore records the backup this node copies in when it creates the
// namespace's files, or that there is none.
func (c *controller) setRestore(name, source string) error {
	if source == "" {
		return engine.ExecuteSQL(c.db, "DELETE FROM restores WHERE namespace=?", name)
	}
	return engine.ExecuteSQL(c.db, `INSERT INTO restores VALUES(?,?)
 ON CONFLICT(namespace) DO UPDATE SET source=excluded.source`, name, source)
}

func (c *controller) restoreSource(name string) (source string, err error) {
	s, err := engine.PrepareSQL(c.db, "SELECT source FROM restores WHERE namespace=?", name)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil || step == zova.StepDone {
		return "", err
	}
	source, _, err = s.ColumnText(0)
	return source, err
}

// CreateNamespace adds a namespace that the seed configuration does not name.
// It runs on the assignment's owner and returns once that owner serves the
// namespace; the other nodes learn of it from its placement record. Repeating
// the call with the same assignment resumes an interrupted create and returns
// the namespace's placement. A name in use for anything else is
// ErrPlacementConflict, and a deleted one ErrNamespaceDeleted, each with the
// placement that holds it.
//
// Unlike a seed namespace's, its Tracking is part of the record, so every
// later owner publishes the same changes. Restore names a backup on this node.
func (r *Runtime) CreateNamespace(ctx context.Context, a jlite.Assignment) (jlite.Placement, error) {
	if r.cluster == nil {
		return jlite.Placement{}, jlite.ErrStaticPlacement
	}
	a, err := r.checkCreate(a)
	if err != nil {
		return jlite.Placement{}, err
	}
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
	r.mu.RLock()
	draining := r.drained != nil
	r.mu.RUnlock()
	if draining {
		return jlite.Placement{}, jlite.ErrDraining
	}
	if r.closed {
		return jlite.Placement{}, jlite.ErrNodeClosed
	}
	ctx, cancel := context.WithTimeout(ctx, r.options.Broker.RequestTimeout)
	defer cancel()
	s, err := r.control(ctx, false)
	if err != nil {
		return jlite.Placement{}, err
	}
	desired := r.newPlacement(a)
	p, err := r.fetchPlacement(ctx, s, a.Namespace)
	switch {
	case err == nil && p.Deleted:
		return p, jlite.ErrNamespaceDeleted
	case err == nil:
		// Only the owner knows the backup, and only until it made the files.
		desired.Revision = p.Revision
		if !reflect.DeepEqual(p, desired) {
			return p, jlite.ErrPlacementConflict
		}
		made, err := r.controller.initialized(a)
		if err != nil && !errors.Is(err, jlite.ErrIdentityMismatch) {
			return p, err
		}
		source, err := r.controller.restoreSource(a.Namespace)
		if err != nil {
			return p, err
		}
		if made && source != a.Restore {
			return p, fmt.Errorf("%w: %q was created from another backup", jlite.ErrPlacementConflict, a.Namespace)
		}
	case !errors.Is(err, jetstream.ErrMsgNotFound):
		return p, err
	default:
		rev, _, _, err := r.controller.checkpoint(a.Namespace)
		if err != nil {
			return jlite.Placement{}, err
		}
		if rev != 0 {
			return jlite.Placement{}, jlite.ErrStreamIdentity
		}
	}
	// Before the record, so that whoever finds the record finds the backup.
	if err = r.controller.setRestore(a.Namespace, a.Restore); err != nil {
		return p, err
	}
	if p.Revision == 0 {
		if p, err = r.storePlacement(ctx, s, desired); err != nil {
			return p, err
		}
	}
	return p, r.applyPlacement(p)
}

// checkCreate validates a new namespace's assignment and gives it the form
// it has when read back from its record.
func (r *Runtime) checkCreate(a jlite.Assignment) (jlite.Assignment, error) {
	if _, err := r.cfg.Assignment(a.Namespace); err == nil {
		return a, fmt.Errorf("%w: %q is in the seed configuration", jlite.ErrInvalidConfig, a.Namespace)
	}
	data, err := json.Marshal(a)
	if err != nil {
		return a, fmt.Errorf("%w: %w", jlite.ErrInvalidConfig, err)
	}
	c := r.cfg
	c.Namespaces = make([]jlite.Assignment, 1)
	if err = json.Unmarshal(data, &c.Namespaces[0]); err != nil {
		return a, fmt.Errorf("%w: %w", jlite.ErrInvalidConfig, err)
	}
	c = c.Normalized()
	if err = c.Validate(); err != nil {
		return a, err
	}
	a = c.Namespaces[0]
	if a.Owner != r.cfg.NodeID {
		return a, jlite.ErrNotOwner
	}
	if a.Restore != "" {
		if _, err = os.Stat(a.Restore); err != nil {
			return a, fmt.Errorf("restore source: %w", err)
		}
	}
	return a, nil
}
