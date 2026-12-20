package jlite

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
	schema            string
}

func lockDatabase(path string) (string, *os.File, error) {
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
		return "", nil, fmt.Errorf("%w: %v", ErrWriterBusy, err)
	}
	return absolute, lock, nil
}

const developmentABI = "2.0.0-alpha.1"

func checkZovaABI() error {
	if version := zova.ABIVersion(); version != developmentABI {
		return fmt.Errorf("%w: expected Zova ABI %s, got %s", ErrUnsupportedVersion, developmentABI, version)
	}
	return nil
}

// openWriterDB creates the namespace set with its bound stores, or reopens
// it, and returns the schema in force: the configured one, or a later
// version that extends it. A new set binds its configured stores before
// replication is enabled; Writer.addStores binds later ones.
func openWriterDB(path, namespace string, cfg Config, schema namespaceSchema, restore string) (*zova.DB, *os.File, string, namespaceSchema, error) {
	if err := checkZovaABI(); err != nil {
		return nil, nil, "", schema, err
	}
	absolute, lock, err := lockDatabase(path)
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
				err = createStore(db, absolute, st)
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
			err = fmt.Errorf("%w: namespace requires CWAL", ErrUnsupportedVersion)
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
	if err == nil && restored {
		if err = os.Remove(restoring); err == nil {
			err = syncDir(filepath.Dir(absolute))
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

// createStore creates a store file beside main and binds it to db.
func createStore(db *zova.DB, main string, st StoreSpec) error {
	file := storePath(main, st)
	if err := zova.CreateStore(storeRoles[st.Role], file); err != nil {
		return err
	}
	return db.BindNamedStore(storeRoles[st.Role], st.Name, file)
}

// initState creates the bookkeeping and tables of a new set in one
// transaction, with a new database identity.
func initState(db *zova.DB, namespace string, cfg Config, schema namespaceSchema) (err error) {
	var id [16]byte
	if _, err = rand.Read(id[:]); err == nil {
		err = db.BeginImmediate()
	}
	if err == nil {
		err = db.Exec(writerSchema)
	}
	for _, st := range schema.Stores {
		if err == nil {
			err = db.Exec(memberBookkeeping(storeSchema(st)))
		}
	}
	for _, t := range schema.Tables {
		if err == nil {
			err = db.Exec(t.ddl())
		}
	}
	if err == nil {
		err = executeSQL(db, "INSERT INTO jlite_state VALUES(1,?,?,?,?,?,0,?)", int64(stateVersion), namespace, cfg.NodeID, cfg.NodeID, hex.EncodeToString(id[:]), schema.canonical())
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
func checkState(db *zova.DB, namespace string, cfg Config, configured namespaceSchema) (namespaceSchema, error) {
	s, err := readWriterState(db)
	if err != nil {
		return namespaceSchema{}, err
	}
	if s.Namespace != namespace || s.NodeID != cfg.NodeID || s.Owner != cfg.NodeID {
		return namespaceSchema{}, ErrIdentityMismatch
	}
	live, err := parseSchema(s.schema)
	if err != nil {
		return live, err
	}
	extends := len(configured.Stores) <= len(live.Stores) && slices.Equal(live.Stores[:len(configured.Stores)], configured.Stores)
	if e := live.validate(); e != nil || !extends || live.Version == 0 && live.canonical() != configured.canonical() {
		return live, errors.Join(ErrIdentityMismatch, e)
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
	if err = syncDir(filepath.Dir(main)); err != nil {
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
func adoptRestored(db *zova.DB, namespace string, cfg Config) error {
	state, err := readWriterState(db)
	if err != nil {
		return fmt.Errorf("%w: the backup is not a jlite namespace", err)
	}
	schema, err := parseSchema(state.schema)
	if err != nil {
		return err
	}
	bound, err := db.ListStores()
	if err != nil {
		return err
	}
	var got []StoreSpec
	for _, b := range bound {
		for role, r := range storeRoles {
			if r == b.Role {
				got = append(got, StoreSpec{Role: role, Name: b.Name})
			}
		}
	}
	key := func(s StoreSpec) string { return s.Role + "/" + s.Name }
	sorted := func(s []StoreSpec) []string {
		out := make([]string, len(s))
		for i, st := range s {
			out[i] = key(st)
		}
		slices.Sort(out)
		return out
	}
	if want := sorted(schema.Stores); !slices.Equal(sorted(got), want) {
		// Zova copies stores all named default into main without their ledgers.
		return fmt.Errorf("%w: the backup binds stores %v, its schema names %v", ErrIdentityMismatch, sorted(got), want)
	}
	var id [16]byte
	if _, err = rand.Read(id[:]); err != nil {
		return err
	}
	return executeSQL(db, "UPDATE jlite_state SET namespace=?,node=?,owner=?,database_id=? WHERE singleton=1", namespace, cfg.NodeID, cfg.NodeID, hex.EncodeToString(id[:]))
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
	return syncDir(dir)
}

// applyMutation applies one mutation inside the caller's transaction.
func applyMutation(db *zova.DB, schema namespaceSchema, m Mutation) error {
	if m.Table != "" {
		return schema.applyRow(db, m)
	}
	switch m.Operation {
	case Put:
		return executeSQL(db, "INSERT INTO jlite_records(key,value) VALUES(?,coalesce(?,x'')) ON CONFLICT(key) DO UPDATE SET value=excluded.value", m.Key, m.Value)
	case Delete:
		return executeSQL(db, "DELETE FROM jlite_records WHERE key=?", m.Key)
	}
	return fmt.Errorf("%w: unsupported operation", ErrInvalidRequest)
}

func prepareSQL(db *zova.DB, sql string, args ...any) (*zova.Stmt, error) {
	s, err := db.Prepare(sql)
	if err != nil {
		return nil, err
	}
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
			_ = s.Close()
			return nil, err
		}
	}
	return s, nil
}

func executeSQL(db *zova.DB, sql string, args ...any) (err error) {
	s, err := prepareSQL(db, sql, args...)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err == nil && step != zova.StepDone {
		err = errors.New("SQL mutation did not complete")
	}
	return err
}

func readWriterState(db *zova.DB) (state WriterState, err error) {
	s, err := prepareSQL(db, `SELECT version,namespace,node,owner,database_id,sequence,schema
 FROM jlite_state WHERE singleton=1`)
	if err != nil {
		return state, fmt.Errorf("%w: %v", ErrIdentityMismatch, err)
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil {
		return state, err
	}
	if step != zova.StepRow {
		return state, ErrIdentityMismatch
	}
	version, err := s.ColumnInt64(0)
	if err != nil {
		return state, err
	}
	if version != stateVersion {
		return state, ErrIdentityMismatch
	}
	for i, target := range []*string{&state.Namespace, &state.NodeID, &state.Owner, &state.DatabaseID} {
		value, ok, e := s.ColumnText(i + 1)
		if e != nil {
			return state, e
		}
		if !ok || value == "" {
			return state, ErrIdentityMismatch
		}
		*target = value
	}
	sequence, err := s.ColumnInt64(5)
	if err != nil {
		return state, err
	}
	if sequence < 0 {
		return state, ErrIdentityMismatch
	}
	state.Sequence = uint64(sequence)
	schema, ok, err := s.ColumnText(6)
	if err != nil || !ok {
		return state, errors.Join(ErrIdentityMismatch, err)
	}
	state.schema = schema
	return state, nil
}

func findStoredWrite(db *zova.DB, ledger string, request WriteRequest) (stored StoredWrite, found bool, err error) {
	s, err := prepareSQL(db, "SELECT fingerprint,sequence FROM "+ledger+" WHERE request_id=?", request.requestKey())
	if err != nil {
		return stored, false, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil || step == zova.StepDone {
		return stored, false, err
	}
	fingerprint, ok, err := s.ColumnText(0)
	if err != nil {
		return stored, false, err
	}
	if !ok {
		return stored, false, ErrIdentityMismatch
	}
	seq, err := s.ColumnInt64(1)
	if err != nil {
		return stored, false, err
	}
	return StoredWrite{RequestID: request.RequestID, RequestEpoch: request.RequestEpoch, Fingerprint: fingerprint, Result: WriteResult{Namespace: request.Namespace, Sequence: uint64(seq)}}, true, nil
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}
