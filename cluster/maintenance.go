package cluster

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"golang.org/x/sys/unix"
	"jlite"
	"jlite/internal/engine"
)

// indexRun is a build or cancellation this runtime is running.
type indexRun struct {
	cancel   chan struct{}
	once     sync.Once
	done     chan struct{}
	progress *jlite.IndexProgress // guarded by Runtime.indexMu
}

// maintained returns the namespace's owner node and its writer.
func (r *Runtime) maintained(namespace string) (*Node, *engine.Writer, error) {
	n, err := r.node(namespace)
	if err != nil {
		return nil, nil, err
	}
	if n.writer == nil {
		return nil, nil, jlite.ErrNotOwner
	}
	if n.revoked() {
		return nil, nil, jlite.ErrOwnerRevoked
	}
	return n, n.writer, nil
}

// startIndex admits a build or cancellation like a write, so a drain waits
// for it to stop, and claims the index name on this runtime.
func (r *Runtime) startIndex(namespace, name string) (*indexRun, error) {
	if err := r.admitWrite(namespace); err != nil {
		return nil, err
	}
	key := namespace + "\x00" + name
	r.indexMu.Lock()
	defer r.indexMu.Unlock()
	if r.indexRuns[key] != nil {
		r.finishWrite(namespace)
		return nil, fmt.Errorf("%w: %q is running", jlite.ErrIndexConflict, name)
	}
	if r.indexRuns == nil {
		r.indexRuns = map[string]*indexRun{}
	}
	run := &indexRun{cancel: make(chan struct{}), done: make(chan struct{})}
	r.indexRuns[key] = run
	return run, nil
}

func (r *Runtime) endIndex(namespace, name string, run *indexRun) {
	r.indexMu.Lock()
	delete(r.indexRuns, namespace+"\x00"+name)
	r.indexMu.Unlock()
	close(run.done)
	r.finishWrite(namespace)
}

// maintenanceDB opens a separate handle, so a build's pauses and a
// backup's copy never hold the writer's.
func maintenanceDB(path string, readOnly bool) (*zova.DB, error) {
	db, err := zova.OpenWithOptions(path, zova.OpenOptions{ReadOnly: readOnly, BusyTimeoutMS: 1000})
	if err != nil {
		return nil, err
	}
	return db, nil
}

// BuildIndex builds an index on a declared table of a namespace this
// runtime owns, while writes continue. Batches commit on the owner and
// reach standbys through replication. It returns when the index is
// complete. A canceled context, a drain or a close stops it between
// batches; calling BuildIndex again with the same spec resumes it, on this
// owner or a successor. A completed index of the same definition succeeds
// at once.
func (r *Runtime) BuildIndex(ctx context.Context, namespace string, spec jlite.IndexSpec) (err error) {
	n, w, err := r.maintained(namespace)
	if err != nil {
		return err
	}
	target, err := engine.IndexStatement(spec, w.LiveSchema())
	if err != nil {
		return err
	}
	run, err := r.startIndex(namespace, spec.Name)
	if err != nil {
		return err
	}
	defer r.endIndex(namespace, spec.Name, run)
	db, err := maintenanceDB(w.DataPath(), false)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	status, found, err := db.IndexBuildStatus(spec.Name)
	if err != nil {
		return err
	}
	var b *zova.IndexBuild
	switch {
	case found && status.TargetSQL != target:
		return fmt.Errorf("%w: a build of %q has another definition", jlite.ErrIndexConflict, spec.Name)
	case found && status.State != zova.IndexBuildIncomplete && status.State != zova.IndexBuildAwaitingValidation && status.State != zova.IndexBuildDeclared:
		return fmt.Errorf("%w: cancel the build of %q first", jlite.ErrIndexConflict, spec.Name)
	case found:
		b, err = db.ResumeIndexBuild(spec.Name, zova.IndexBuildOptions{})
	default:
		var existing string
		var ok bool
		if existing, ok, err = engine.IndexSQL(db, spec.Name); err != nil || ok && existing == target {
			return err
		}
		if ok {
			return fmt.Errorf("%w: %q exists with another definition", jlite.ErrIndexConflict, spec.Name)
		}
		b, err = db.StartIndexBuild(target, zova.IndexBuildOptions{})
	}
	if refused := (*zova.IndexBuildRefusedError)(nil); errors.As(err, &refused) {
		return fmt.Errorf("%w: %s", jlite.ErrIndexDuplicate, strings.Join(refused.Violation.Key, ", "))
	}
	if err != nil {
		return err
	}
	return r.stepIndex(ctx, n, db, b, spec.Name, run, false)
}

// CancelIndexBuild removes an unfinished build of an index, or finishes an
// interrupted cancellation, on a namespace this runtime owns. A build this
// runtime is running is cancelled and its BuildIndex call fails with
// ErrIndexCancelled. It succeeds when no build of the name remains; it never
// drops a completed index.
func (r *Runtime) CancelIndexBuild(ctx context.Context, namespace, name string) (err error) {
	n, w, err := r.maintained(namespace)
	if err != nil {
		return err
	}
	key := namespace + "\x00" + name
	for {
		r.indexMu.Lock()
		running := r.indexRuns[key]
		r.indexMu.Unlock()
		if running == nil {
			break
		}
		running.once.Do(func() { close(running.cancel) })
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-running.done:
		}
	}
	run, err := r.startIndex(namespace, name)
	if err != nil {
		return err
	}
	defer r.endIndex(namespace, name, run)
	db, err := maintenanceDB(w.DataPath(), false)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	if _, found, err := db.IndexBuildStatus(name); err != nil || !found {
		return err
	}
	b, err := db.CancelIndexBuild(name, zova.IndexBuildOptions{})
	if err != nil {
		return err
	}
	if err = r.stepIndex(ctx, n, db, b, name, run, true); errors.Is(err, jlite.ErrIndexCancelled) {
		return nil
	}
	return err
}

// stepIndex runs a build's steps until it is done. Every stop between steps
// leaves the build resumable.
func (r *Runtime) stepIndex(ctx context.Context, n *Node, db *zova.DB, b *zova.IndexBuild, name string, run *indexRun, cancelling bool) (err error) {
	defer func() {
		if b != nil {
			err = errors.Join(err, b.Close())
		}
	}()
	for {
		if !cancelling {
			select {
			case <-run.cancel:
				if err = b.Cancel(); err != nil {
					return err
				}
				cancelling = true
			default:
			}
		}
		if err = r.maintenanceOpen(ctx, n); err != nil {
			return err
		}
		released := n.writer.Changes()
		done, err := b.Step()
		switch engine.ZovaStatus(err) {
		case zova.StatusOK:
		case zova.StatusBusy:
			// A batch did not get main's write lock. A prepared transaction
			// or a commit in progress holds it, and main signals when either
			// ends. The timer covers a holder that commits nothing.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-released:
			case <-time.After(100 * time.Millisecond):
			}
			continue
		case zova.StatusIndexBuildExpired:
			old := b
			b = nil
			if err = old.Close(); err != nil {
				return err
			}
			if cancelling {
				b, err = db.CancelIndexBuild(name, zova.IndexBuildOptions{})
			} else {
				b, err = db.ResumeIndexBuild(name, zova.IndexBuildOptions{})
			}
			if err != nil {
				b = nil
				return err
			}
			continue
		case zova.StatusConstraint:
			v, verr := b.Violation()
			return errors.Join(fmt.Errorf("%w: %s", jlite.ErrIndexDuplicate, strings.Join(v.Key, ", ")), verr)
		default:
			return err
		}
		if p, perr := b.Progress(); perr == nil {
			r.indexMu.Lock()
			run.progress = &jlite.IndexProgress{Phase: indexPhase(p.Phase), Done: p.RunDone, Total: p.RunTotal, Batches: p.Batches, Cancelling: cancelling}
			r.indexMu.Unlock()
		}
		if done {
			if cancelling {
				return jlite.ErrIndexCancelled
			}
			return nil
		}
	}
}

// maintenanceOpen stops work between steps when the caller gives up, the
// runtime drains or closes, or the owner loses its authority.
func (r *Runtime) maintenanceOpen(ctx context.Context, n *Node) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-r.stop:
		return jlite.ErrNodeClosed
	default:
	}
	r.mu.RLock()
	draining := r.drained != nil || r.drains[n.writer.Name()] != nil
	r.mu.RUnlock()
	if draining {
		return jlite.ErrDraining
	}
	if n.revoked() {
		return jlite.ErrOwnerRevoked
	}
	return nil
}

func indexPhase(p zova.IndexBuildPhase) string {
	switch p {
	case zova.IndexBuildBuilding:
		return "building"
	case zova.IndexBuildValidating:
		return "validating"
	case zova.IndexBuildFinishing:
		return "finishing"
	case zova.IndexBuildCancelling:
		return "cancelling"
	case zova.IndexBuildDone:
		return "done"
	}
	return fmt.Sprintf("phase %d", p)
}

func indexState(s zova.IndexBuildState) string {
	switch s {
	case zova.IndexBuildIncomplete:
		return "incomplete"
	case zova.IndexBuildAwaitingValidation:
		return "awaiting_validation"
	case zova.IndexBuildDeclared:
		return "declared"
	case zova.IndexBuildCancelInterrupted:
		return "cancel_interrupted"
	case zova.IndexBuildIndexMissing:
		return "index_missing"
	case zova.IndexBuildIndexChanged:
		return "index_changed"
	}
	return fmt.Sprintf("state %d", s)
}

// Indexes lists the indexes of a namespace's declared tables and every
// unfinished build, on the owner or a standby, in name order.
func (r *Runtime) Indexes(namespace string) (out []jlite.IndexStatus, err error) {
	n, err := r.node(namespace)
	if err != nil {
		return nil, err
	}
	err = n.withDB(func(db *zova.DB, schema engine.NamespaceSchema) error {
		out, err = listIndexes(db, schema)
		return err
	})
	if err != nil {
		return nil, err
	}
	r.indexMu.Lock()
	defer r.indexMu.Unlock()
	for i := range out {
		if run := r.indexRuns[namespace+"\x00"+out[i].Name]; run != nil && run.progress != nil {
			p := *run.progress
			out[i].Progress = &p
		}
	}
	return out, nil
}

func listIndexes(db *zova.DB, schema engine.NamespaceSchema) (out []jlite.IndexStatus, err error) {
	builds, err := db.IndexBuilds()
	if err != nil {
		return nil, err
	}
	s, err := engine.PrepareSQL(db, "SELECT name, tbl_name, sql FROM sqlite_schema WHERE type='index' AND sql IS NOT NULL ORDER BY name")
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	for {
		step, err := s.Step()
		if err != nil {
			return nil, err
		}
		if step != zova.StepRow {
			break
		}
		var x jlite.IndexStatus
		if x.Name, _, err = s.ColumnText(0); err == nil {
			x.Table, _, err = s.ColumnText(1)
		}
		if err == nil {
			x.SQL, _, err = s.ColumnText(2)
		}
		if err != nil {
			return nil, err
		}
		if _, ok := schema.Table(x.Table); ok {
			x.State, x.Unique = "complete", strings.HasPrefix(x.SQL, "CREATE UNIQUE INDEX")
			out = append(out, x)
		}
	}
	for _, b := range builds {
		if _, ok := schema.Table(b.Table); !ok {
			continue
		}
		x := jlite.IndexStatus{Name: b.Name, Table: b.Table, SQL: b.TargetSQL, Unique: b.Unique, State: indexState(b.State), Batches: b.Batches}
		if i := slices.IndexFunc(out, func(o jlite.IndexStatus) bool { return o.Name == b.Name }); i >= 0 {
			out[i] = x
		} else {
			out = append(out, x)
		}
	}
	slices.SortFunc(out, func(a, b jlite.IndexStatus) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// withDB runs fn on the owner's writer handle or the standby's reader.
func (n *Node) withDB(fn func(*zova.DB, engine.NamespaceSchema) error) error {
	if w := n.writer; w != nil {
		return w.Serving(fn)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.status.Closing {
		return jlite.ErrNodeClosed
	}
	return n.link.read(func(db *zova.DB) error {
		state, err := engine.ReadState(db)
		if err != nil {
			return err
		}
		s, err := n.replicaSchema(state.Schema)
		if err != nil {
			return err
		}
		return fn(db, s)
	})
}

// path is the main member of the node's current database set. The caller
// holds n.mu when the node is a standby.
func (n *Node) pathLocked() string {
	if n.writer != nil {
		return n.writer.DataPath()
	}
	return filepath.Join(filepath.Dir(n.link.path), n.link.set, filepath.Base(n.link.path))
}

// Backup copies a namespace's database set, main and stores, to
// destination, a new .zova path, on the owner or a standby. It runs on its
// own handle at one snapshot, so writes continue. The copy has no
// replication history.
func (r *Runtime) Backup(ctx context.Context, namespace, destination string) (result jlite.BackupResult, err error) {
	n, err := r.node(namespace)
	if err != nil {
		return result, err
	}
	n.mu.Lock()
	path, closing := n.pathLocked(), n.status.Closing
	n.mu.Unlock()
	if closing {
		return result, jlite.ErrNodeClosed
	}
	a, err := r.cfg.Assignment(namespace)
	if err != nil {
		return result, err
	}
	db, err := maintenanceDB(path, true)
	if err != nil {
		return result, err
	}
	// StoreFiles copies each store into its own file even when all are named
	// default, so their request ledgers come along.
	err = db.BackupToWithProgress(destination, zova.BackupOptions{StoreFiles: true}, func(zova.Progress) error {
		select {
		case <-r.stop:
			return jlite.ErrNodeClosed
		default:
			return ctx.Err()
		}
	})
	if err = errors.Join(err, db.Close()); err != nil {
		return result, err
	}
	saved, err := maintenanceDB(destination, true)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, saved.Close()) }()
	state, err := engine.ReadState(saved)
	if err != nil {
		return result, err
	}
	result.Sequence = state.Sequence
	for _, st := range a.Schema().Stores {
		var kept bool
		if kept, err = attached(saved, engine.StoreSchema(st)); err != nil || !kept {
			continue
		}
		var seq uint64
		if seq, err = engine.MemberSequence(saved, st); err != nil {
			break
		}
		result.Stores = append(result.Stores, jlite.StoreProgress{Role: st.Role, Name: st.Name, Sequence: seq, RequestEpoch: seq / jlite.RequestWindow})
	}
	return result, err
}

// attached reports whether a database of the name is attached to db.
func attached(db *zova.DB, name string) (bool, error) {
	return engine.Exists(db, "SELECT 1 FROM pragma_database_list WHERE name=?", name)
}

// setBytes sums the files of the database set whose main member is path:
// main and its stores with their WAL, shared-memory and lock files, and the
// replication and prepare directories.
func setBytes(path string) (total uint64, err error) {
	stem := strings.TrimSuffix(filepath.Base(path), filepath.Ext(path)) + "."
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		return 0, err
	}
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), stem) {
			continue
		}
		err = filepath.WalkDir(filepath.Join(filepath.Dir(path), e.Name()), func(_ string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			info, err := d.Info()
			if err == nil && info.Mode().IsRegular() {
				total += uint64(info.Size())
			}
			return err
		})
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return 0, err
		}
	}
	return total, nil
}

func freeBytes(path string) (uint64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(filepath.Dir(path), &st); err != nil {
		return 0, err
	}
	return st.Bavail * uint64(st.Bsize), nil
}
