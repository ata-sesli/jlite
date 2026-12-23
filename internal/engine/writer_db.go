package engine

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"golang.org/x/sys/unix"
	"jlite"
)

// stateVersion 4 makes record keys NOT NULL so the records can be tracked.
const stateVersion = 4

const writerSchema = `
CREATE TABLE jlite_state (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), version INTEGER NOT NULL,
 namespace TEXT NOT NULL, node TEXT NOT NULL, owner TEXT NOT NULL, database_id TEXT NOT NULL,
 sequence INTEGER NOT NULL CHECK(sequence>=0), schema TEXT NOT NULL);
CREATE TABLE jlite_records (key TEXT NOT NULL PRIMARY KEY, value BLOB NOT NULL);
CREATE TABLE jlite_requests (request_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, sequence INTEGER NOT NULL CHECK(sequence>0));`

// WriterState reports durable namespace progress and current admission usage.
type WriterState struct {
	DatabaseID        string
	Namespace         string
	NodeID            string
	Owner             string
	Sequence          uint64
	PendingOperations int
	PendingBytes      int
	// Schema is the stored form of the schema in force.
	Schema string
}

// LockDatabase takes the exclusive advisory lock beside the database at
// path. It returns the database's absolute path and the held lock file.
func LockDatabase(path string) (string, *os.File, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", nil, err
	}
	if resolved, err := filepath.EvalSymlinks(absolute); err == nil {
		absolute = resolved
	} else {
		parent, err := filepath.EvalSymlinks(filepath.Dir(absolute))
		if err != nil {
			return "", nil, err
		}
		absolute = filepath.Join(parent, filepath.Base(absolute))
	}
	lock, err := os.OpenFile(absolute+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return "", nil, err
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = lock.Close()
		return "", nil, fmt.Errorf("%w: %v", jlite.ErrWriterBusy, err)
	}
	return absolute, lock, nil
}

const developmentABI = "2.0.0-alpha.1"

// CheckZovaABI rejects a linked Zova library of another ABI version.
func CheckZovaABI() error {
	if version := zova.ABIVersion(); version != developmentABI {
		return fmt.Errorf("%w: expected Zova ABI %s, got %s", jlite.ErrUnsupportedVersion, developmentABI, version)
	}
	return nil
}

// openWriterDB creates the namespace set with its bound stores, or reopens
// it, and returns the schema in force: the configured one, or a later
// version that extends it. A new set binds its configured stores before
// replication is enabled; Writer.AddStores binds later ones.
func openWriterDB(path, namespace string, cfg jlite.Config, schema NamespaceSchema, restore string) (*zova.DB, *os.File, string, NamespaceSchema, error) {
	if err := CheckZovaABI(); err != nil {
		return nil, nil, "", schema, err
	}
	absolute, lock, err := LockDatabase(path)
	if err != nil {
		return nil, nil, "", schema, err
	}
	// A marker beside main records a restore until the set is checked; an
	// interrupted one starts over.
	restoring := absolute + ".restoring"
	if _, e := os.Lstat(restoring); e == nil {
		err = clearSet(absolute)
	} else if !errors.Is(e, os.ErrNotExist) {
		err = e
	}
	var db *zova.DB
	_, statErr := os.Stat(absolute)
	created := errors.Is(statErr, os.ErrNotExist)
	restored := created && restore != ""
	switch {
	case err != nil:
	case statErr != nil && !created:
		err = statErr
	case restored:
		db, err = restoreSet(restore, absolute, restoring)
	case created:
		db, err = zova.Create(absolute)
		for _, st := range schema.Stores {
			if err == nil {
				err = createStore(db, absolute, st, schema.Version)
			}
		}
	default:
		db, err = zova.Open(absolute)
	}
	if err == nil {
		err = db.SetBusyTimeout(1000)
	}
	if err == nil {
		var protocol zova.CommitProtocol
		protocol, err = db.CommitProtocol()
		if err == nil && protocol != zova.CommitProtocolCWAL {
			err = fmt.Errorf("%w: namespace requires CWAL", jlite.ErrUnsupportedVersion)
		}
	}
	if err == nil && restored {
		err = adoptRestored(db, namespace, cfg)
	}
	if err == nil && created && !restored {
		err = initState(db, namespace, cfg, schema)
	}
	if err == nil {
		schema, err = checkState(db, namespace, cfg, schema)
	}
	if err == nil && !created {
		err = dropUnbound(db, absolute)
	}
	if err == nil && restored {
		if err = os.Remove(restoring); err == nil {
			err = SyncDir(filepath.Dir(absolute))
		}
	}
	if err != nil {
		if db != nil {
			_ = db.Close()
		}
		_ = lock.Close()
		return nil, nil, "", schema, err
	}
	return db, lock, absolute, schema, nil
}

// dropUnbound deletes the files beside main of stores RemoveStores unbound.
// Zova leaves them; the open has given each the plain layout, and no other
// handle holds the set yet. A file whose store is bound stays.
func dropUnbound(db *zova.DB, main string) error {
	bound, err := db.ListStores()
	if err != nil {
		return err
	}
	files, err := filepath.Glob(strings.TrimSuffix(main, filepath.Ext(main)) + ".*.*.zova*")
	if err != nil {
		return err
	}
	removed := false
	for _, f := range files {
		// A store's -wal, -shm and CWAL files follow its own name.
		store := f[:strings.LastIndex(f, ".zova")+len(".zova")]
		if slices.ContainsFunc(bound, func(e zova.StoreEntry) bool { return filepath.Clean(e.Path) == store }) {
			continue
		}
		if err = os.Remove(f); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		removed = true
	}
	if removed {
		return SyncDir(filepath.Dir(main))
	}
	return nil
}

// createStore creates the file of a store that schema version adds beside
// main and binds it to db.
func createStore(db *zova.DB, main string, st jlite.StoreSpec, version uint64) error {
	file := StorePath(main, st, version)
	if err := zova.CreateStore(storeRoles[st.Role], file); err != nil {
		return err
	}
	return db.BindNamedStore(storeRoles[st.Role], st.Name, file)
}

// initState creates the bookkeeping and tables of a new set in one
// transaction, with a new database identity.
func initState(db *zova.DB, namespace string, cfg jlite.Config, schema NamespaceSchema) (err error) {
	var id [16]byte
	if _, err = rand.Read(id[:]); err == nil {
		err = db.BeginImmediate()
	}
	if err == nil {
		err = db.Exec(writerSchema)
	}
	for _, st := range schema.Stores {
		if err == nil {
			err = db.Exec(memberBookkeeping(StoreSchema(st)))
		}
	}
	for _, t := range schema.Tables {
		if err == nil {
			err = db.Exec(tableDDL(t))
		}
	}
	if err == nil {
		err = ExecuteSQL(db, "INSERT INTO jlite_state VALUES(1,?,?,?,?,?,0,?)", int64(stateVersion), namespace, cfg.NodeID, cfg.NodeID, hex.EncodeToString(id[:]), CanonicalSchema(schema.Schema))
	}
	if err == nil {
		err = db.Commit()
	}
	if err != nil {
		_ = db.Rollback()
	}
	return err
}

// checkState checks that the set is this node's namespace and returns the
// schema in force: past version 0 the namespace's own, which may add stores
// after the configured ones.
func checkState(db *zova.DB, namespace string, cfg jlite.Config, configured NamespaceSchema) (NamespaceSchema, error) {
	s, err := ReadState(db)
	if err != nil {
		return NamespaceSchema{}, err
	}
	if s.Namespace != namespace || s.NodeID != cfg.NodeID || s.Owner != cfg.NodeID {
		return NamespaceSchema{}, jlite.ErrIdentityMismatch
	}
	live, err := ParseSchema(s.Schema)
	if err != nil {
		return live, err
	}
	created := slices.Equal(live.createdStores(), configured.Stores)
	if e := live.Validate(); e != nil || !created || live.Version == 0 && CanonicalSchema(live.Schema) != CanonicalSchema(configured.Schema) {
		return live, errors.Join(jlite.ErrIdentityMismatch, e)
	}
	return live, nil
}

// restoreSet copies the backup at source into a new set at main, CWAL like
// every namespace's. The marker at restoring stays until the caller has
// checked the restored set.
func restoreSet(source, main, restoring string) (*zova.DB, error) {
	marker, err := os.OpenFile(restoring, os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	if err = errors.Join(marker.Sync(), marker.Close()); err != nil {
		return nil, err
	}
	if err = SyncDir(filepath.Dir(main)); err != nil {
		return nil, err
	}
	if err = zova.RestoreBackup(source, main, zova.RestoreOptions{StoreFiles: true}); err != nil {
		return nil, fmt.Errorf("restore %s: %w", source, err)
	}
	db, err := zova.Open(main)
	if err != nil {
		return nil, err
	}
	if err = db.SetCommitProtocol(zova.CommitProtocolCWAL); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return db, nil
}

// adoptRestored makes a restored set this namespace's: it must hold the
// stores its schema names as bound stores, and it takes the namespace's name,
// this node as owner and a new database identity. Its records, rows,
// schema, request results and sequence stay.
func adoptRestored(db *zova.DB, namespace string, cfg jlite.Config) error {
	state, err := ReadState(db)
	if err != nil {
		return fmt.Errorf("%w: the backup is not a jlite namespace", err)
	}
	schema, err := ParseSchema(state.Schema)
	if err != nil {
		return err
	}
	bound, err := db.ListStores()
	if err != nil {
		return err
	}
	var got []jlite.StoreSpec
	for _, b := range bound {
		for role, r := range storeRoles {
			if r == b.Role {
				got = append(got, jlite.StoreSpec{Role: role, Name: b.Name})
			}
		}
	}
	key := func(s jlite.StoreSpec) string { return s.Role + "/" + s.Name }
	sorted := func(s []jlite.StoreSpec) []string {
		out := make([]string, len(s))
		for i, st := range s {
			out[i] = key(st)
		}
		slices.Sort(out)
		return out
	}
	if want := sorted(schema.Stores); !slices.Equal(sorted(got), want) {
		// Zova copies stores all named default into main without their ledgers.
		return fmt.Errorf("%w: the backup binds stores %v, its schema names %v", jlite.ErrIdentityMismatch, sorted(got), want)
	}
	var id [16]byte
	if _, err = rand.Read(id[:]); err != nil {
		return err
	}
	return ExecuteSQL(db, "UPDATE jlite_state SET namespace=?,node=?,owner=?,database_id=? WHERE singleton=1", namespace, cfg.NodeID, cfg.NodeID, hex.EncodeToString(id[:]))
}

// clearSet removes what an interrupted restore left of the set at main,
// keeping its lock and marker.
func clearSet(main string) error {
	dir, base := filepath.Dir(main), filepath.Base(main)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	stem := strings.TrimSuffix(base, filepath.Ext(base)) + "."
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, stem) || name == base+".lock" || name == base+".restoring" {
			continue
		}
		if err = os.RemoveAll(filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	return SyncDir(dir)
}

// apply applies one validated mutation inside the writer's transaction.
func (w *Writer) apply(m jlite.Mutation) error {
	if st := m.Member(); st.Role != "" {
		return w.views[st].apply(m)
	}
	return w.applyMutation(m)
}

// applyMutation applies one mutation of main.
func (w *Writer) applyMutation(m jlite.Mutation) error {
	if m.Table != "" {
		return w.schema.applyRow(w, m)
	}
	switch m.Operation {
	case jlite.Put:
		return w.exec("INSERT INTO jlite_records(key,value) VALUES(?,coalesce(?,x'')) ON CONFLICT(key) DO UPDATE SET value=excluded.value", m.Key, m.Value)
	case jlite.Delete:
		return w.exec("DELETE FROM jlite_records WHERE key=?", m.Key)
	}
	return fmt.Errorf("%w: unsupported operation", jlite.ErrInvalidRequest)
}

// maxCachedStatements bounds a writer's statement cache; row writes name
// their columns, so a table can produce many statements.
const maxCachedStatements = 128

// withStmt runs fn on the handle's statement for sql with args bound,
// prepared on first use, then resets it so it keeps no read snapshot or
// bound value. The caller holds mu. Closing the handle finalizes them;
// Reopen drops them first.
func (w *Writer) withStmt(sql string, args []any, fn func(*zova.Stmt) error) (err error) {
	s := w.stmts[sql]
	if s == nil {
		if s, err = w.db.Prepare(sql); err != nil {
			return err
		}
		if len(w.stmts) < maxCachedStatements {
			if w.stmts == nil {
				w.stmts = make(map[string]*zova.Stmt)
			}
			w.stmts[sql] = s
		} else {
			defer func() { err = errors.Join(err, s.Close()) }()
		}
	}
	if err = bindSQL(s, args); err == nil {
		err = fn(s)
	}
	// Reset repeats a failed step's error; report it once.
	if reset := errors.Join(s.Reset(), s.ClearBindings()); err == nil {
		err = reset
	}
	return err
}

// clearStmts finalizes the cached statements after a schema change, which
// can leave some naming tables that are gone. Each was reset after use, and
// Zova releases a statement even when finalizing reports an error, so there
// is nothing to report. The caller holds mu.
func (w *Writer) clearStmts() {
	for _, s := range w.stmts {
		_ = s.Close()
	}
	clear(w.stmts)
}

// exec runs a mutation through the writer's statement cache.
func (w *Writer) exec(sql string, args ...any) error {
	return w.withStmt(sql, args, stepDone)
}

// exists reports through the statement cache whether the query returns a row.
func (w *Writer) exists(sql string, args ...any) (found bool, err error) {
	err = w.withStmt(sql, args, func(s *zova.Stmt) error {
		step, err := s.Step()
		found = step == zova.StepRow
		return err
	})
	return found, err
}

// sequence reads the last sequence of the member store names, nil for main.
func (w *Writer) sequence(store *jlite.StoreSpec) (uint64, error) {
	if store == nil {
		var state WriterState
		err := w.withStmt(stateSQL, nil, func(s *zova.Stmt) (err error) {
			state, err = scanState(s)
			return err
		})
		return state.Sequence, err
	}
	var v int64
	var found bool
	err := w.withStmt("SELECT sequence FROM "+ledger(store, "jlite_progress")+" WHERE singleton=1", nil, func(s *zova.Stmt) (err error) {
		v, found, err = scanInt(s)
		return err
	})
	if err == nil && (!found || v < 0) {
		err = jlite.ErrIdentityMismatch
	}
	return uint64(v), err
}

// PrepareSQL prepares sql with args bound.
func PrepareSQL(db *zova.DB, sql string, args ...any) (*zova.Stmt, error) {
	s, err := db.Prepare(sql)
	if err != nil {
		return nil, err
	}
	if err = bindSQL(s, args); err != nil {
		return nil, errors.Join(err, s.Close())
	}
	return s, nil
}

// bindSQL binds args to s's parameters in order.
func bindSQL(s *zova.Stmt, args []any) (err error) {
	for i, arg := range args {
		switch v := arg.(type) {
		case string:
			err = s.BindText(i+1, v)
		case []byte:
			err = s.BindBlob(i+1, v)
		case int64:
			err = s.BindInt64(i+1, v)
		case float64:
			err = s.BindFloat64(i+1, v)
		case nil:
			err = s.BindNull(i + 1)
		default:
			err = errors.New("unsupported SQL argument")
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// ExecuteSQL runs sql with args bound to completion.
func ExecuteSQL(db *zova.DB, sql string, args ...any) (err error) {
	s, err := PrepareSQL(db, sql, args...)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	return stepDone(s)
}

// stepDone runs a mutation statement to completion.
func stepDone(s *zova.Stmt) error {
	step, err := s.Step()
	if err == nil && step != zova.StepDone {
		err = errors.New("SQL mutation did not complete")
	}
	return err
}

const stateSQL = `SELECT version,namespace,node,owner,database_id,sequence,schema
 FROM jlite_state WHERE singleton=1`

// ReadState reads the namespace's durable state.
func ReadState(db *zova.DB) (state WriterState, err error) {
	s, err := PrepareSQL(db, stateSQL)
	if err != nil {
		return state, fmt.Errorf("%w: %v", jlite.ErrIdentityMismatch, err)
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	return scanState(s)
}

// scanState reads the state row of a statement running stateSQL.
func scanState(s *zova.Stmt) (state WriterState, err error) {
	step, err := s.Step()
	if err != nil {
		return state, err
	}
	if step != zova.StepRow {
		return state, jlite.ErrIdentityMismatch
	}
	version, err := s.ColumnInt64(0)
	if err != nil {
		return state, err
	}
	if version != stateVersion {
		return state, jlite.ErrIdentityMismatch
	}
	for i, target := range []*string{&state.Namespace, &state.NodeID, &state.Owner, &state.DatabaseID} {
		value, ok, e := s.ColumnText(i + 1)
		if e != nil {
			return state, e
		}
		if !ok || value == "" {
			return state, jlite.ErrIdentityMismatch
		}
		*target = value
	}
	sequence, err := s.ColumnInt64(5)
	if err != nil {
		return state, err
	}
	if sequence < 0 {
		return state, jlite.ErrIdentityMismatch
	}
	state.Sequence = uint64(sequence)
	schema, ok, err := s.ColumnText(6)
	if err != nil || !ok {
		return state, errors.Join(jlite.ErrIdentityMismatch, err)
	}
	state.Schema = schema
	return state, nil
}

// findStoredWrite looks the request up in the ledger of its home member.
func (w *Writer) findStoredWrite(request jlite.WriteRequest) (stored jlite.StoredWrite, found bool, err error) {
	err = w.withStmt("SELECT fingerprint,sequence FROM "+ledger(w.store, "jlite_requests")+" WHERE request_id=?", []any{requestKey(request)}, func(s *zova.Stmt) error {
		step, err := s.Step()
		if err != nil || step == zova.StepDone {
			return err
		}
		fingerprint, ok, err := s.ColumnText(0)
		if err != nil {
			return err
		}
		if !ok {
			return jlite.ErrIdentityMismatch
		}
		seq, err := s.ColumnInt64(1)
		if err != nil {
			return err
		}
		stored, found = jlite.StoredWrite{RequestID: request.RequestID, RequestEpoch: request.RequestEpoch, Fingerprint: fingerprint, Result: jlite.WriteResult{Namespace: request.Namespace, Sequence: uint64(seq)}}, true
		return nil
	})
	return stored, found, err
}

// SyncDir syncs the directory at path, making its entries durable.
func SyncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}
