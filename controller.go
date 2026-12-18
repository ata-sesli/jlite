package jlite

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

// The file or JetStream supplies authority. This database records the accepted plan
// and local work, never grants ownership or decides distributed transactions.
const controllerSchema = `
CREATE TABLE controller (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), version INTEGER NOT NULL,
 node TEXT NOT NULL, protocol INTEGER NOT NULL, revision INTEGER NOT NULL,
 config TEXT NOT NULL);
CREATE TABLE namespace_work (
 namespace TEXT PRIMARY KEY, owner TEXT NOT NULL, revision INTEGER NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('pending','opened','blocked')),
 initialized INTEGER NOT NULL CHECK(initialized IN (0,1)), failure TEXT NOT NULL);`

type controller struct {
	identity, streamCreated string
	registrationEpoch       uint64
	db                      *zova.DB
	lock                    *os.File
}

func (c *controller) close() error {
	return errors.Join(c.db.Close(), c.lock.Close())
}

func openController(dir string, cfg Config) (*controller, error) {
	if err := checkZovaABI(); err != nil {
		return nil, err
	}
	nodeDir := filepath.Join(dir, "node")
	if err := os.MkdirAll(nodeDir, 0700); err != nil {
		return nil, err
	}
	path, lock, err := lockDatabase(filepath.Join(nodeDir, "control.zova"))
	if err != nil {
		return nil, err
	}
	_, err = os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		err = createController(path, cfg.NodeID)
	}
	if err != nil {
		return nil, errors.Join(err, lock.Close())
	}
	db, err := zova.Open(path)
	if err != nil {
		return nil, errors.Join(err, lock.Close())
	}
	c := &controller{db: db, lock: lock}
	if err = db.Exec("PRAGMA synchronous=FULL"); err == nil {
		err = c.plan(cfg)
	}
	if err != nil {
		return nil, errors.Join(err, c.close())
	}
	return c, nil
}

// Publish only a fully initialized, closed controller. A crash before the
// rename leaves the next startup free to initialize it again.
func createController(path, node string) error {
	dir := filepath.Dir(path)
	stage, err := os.MkdirTemp(dir, ".init-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	tmp := filepath.Join(stage, "control.zova")
	// Only the controller uses a single plain-WAL file for staged initialization.
	db, err := zova.CreateWithOptions(tmp, zova.CreateOptions{CommitProtocol: zova.CommitProtocolPlainWAL})
	if err != nil {
		return err
	}
	if err = db.Exec(controllerSchema); err == nil {
		err = executeSQL(db, "INSERT INTO controller VALUES(1,1,?,?,0,'')", node, int64(ProtocolVersion))
	}
	if err = errors.Join(err, db.Close()); err != nil {
		return err
	}
	if err = os.Rename(tmp, path); err != nil {
		return err
	}
	return syncDir(dir)
}

// A plan revision is local to this controller. An unchanged configuration
// preserves pending work and prior observations across process restarts.
func (c *controller) plan(cfg Config) (err error) {
	data, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	if err = c.db.BeginImmediate(); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = c.db.Rollback()
		}
	}()
	if err = c.checkIdentity(cfg.NodeID); err != nil {
		return err
	}
	if err = c.db.Exec(`CREATE TABLE IF NOT EXISTS cluster_identity (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),cluster TEXT NOT NULL,identity TEXT NOT NULL,created TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS transaction_work (
 name TEXT PRIMARY KEY,value TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS owner_fences (
 namespace TEXT PRIMARY KEY, intent TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS promotion_work (
 namespace TEXT PRIMARY KEY, revision INTEGER NOT NULL, generation TEXT NOT NULL,
 database_id TEXT NOT NULL, sequence INTEGER NOT NULL);
 CREATE TABLE IF NOT EXISTS successor_work (
 namespace TEXT PRIMARY KEY, revision INTEGER NOT NULL, grant_record TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS placements (
 namespace TEXT PRIMARY KEY, revision INTEGER NOT NULL, assignment TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('pending','active','removed')));
 CREATE TABLE IF NOT EXISTS bootstrap_refresh (
 namespace TEXT PRIMARY KEY,work TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS standby_progress (
 namespace TEXT NOT NULL,node TEXT NOT NULL,history TEXT NOT NULL,received INTEGER NOT NULL,
 applied INTEGER NOT NULL,PRIMARY KEY(namespace,node));
 CREATE TABLE IF NOT EXISTS replication_work (
 namespace TEXT PRIMARY KEY, binding TEXT NOT NULL, cursor INTEGER NOT NULL CHECK(cursor>=0),
 received INTEGER NOT NULL CHECK(received>=0), pending_export TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS publication_progress (
 subject TEXT PRIMARY KEY, created TEXT NOT NULL, epoch TEXT NOT NULL,
 envelope INTEGER NOT NULL CHECK(envelope>=0), cursor INTEGER NOT NULL CHECK(cursor>=0))`); err != nil {
		return err
	}
	if err = c.bindCluster(cfg); err != nil {
		return err
	}
	if err = executeSQL(c.db, `UPDATE controller SET config=?,revision=revision+1 WHERE config<>?`,
		string(data), string(data)); err != nil {
		return err
	}
	if cfg.ClusterID != "" {
		return c.db.Commit()
	}
	for _, a := range cfg.Namespaces {
		if !a.hosts(cfg.NodeID) {
			continue
		}
		// Keep old rows as a guard against recreating a removed namespace
		// with empty storage. Only the current revision is active.
		err = executeSQL(c.db, `INSERT INTO namespace_work VALUES(?,?,(SELECT revision FROM controller),'pending',0,'')
 ON CONFLICT(namespace) DO UPDATE SET revision=excluded.revision,state='pending',failure=''
 WHERE revision<>excluded.revision`, a.Namespace, a.Owner)
		if err != nil {
			return err
		}
		// Static configuration cannot transfer an existing namespace.
		// Reject a conflicting plan before committing any of its changes.
		if _, err = c.initialized(a); err != nil {
			return fmt.Errorf("namespace %q: %w", a.Namespace, err)
		}
	}
	return c.db.Commit()
}

func (c *controller) checkIdentity(node string) (err error) {
	s, err := prepareSQL(c.db, "SELECT version=1 AND protocol=?,node=? FROM controller WHERE singleton=1", int64(ProtocolVersion), node)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil {
		return err
	}
	if step != zova.StepRow {
		return ErrIdentityMismatch
	}
	if ok, err := s.ColumnInt64(0); err != nil || ok != 1 {
		return errors.Join(ErrUnsupportedVersion, err)
	}
	if ok, err := s.ColumnInt64(1); err != nil || ok != 1 {
		return errors.Join(ErrIdentityMismatch, err)
	}
	return nil
}

func (c *controller) initialized(a Assignment) (initialized bool, err error) {
	s, err := prepareSQL(c.db, `SELECT initialized FROM namespace_work
 WHERE namespace=? AND owner=? AND revision=(SELECT revision FROM controller)`, a.Namespace, a.Owner)
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil {
		return false, err
	}
	if step != zova.StepRow {
		return false, ErrIdentityMismatch
	}
	value, err := s.ColumnInt64(0)
	return value == 1, err
}

func (c *controller) recordOpen(namespace string, failure error) error {
	if failure != nil {
		return executeSQL(c.db, "UPDATE namespace_work SET state='blocked',failure=? WHERE namespace=? AND (state<>'blocked' OR failure<>?)",
			failure.Error(), namespace, failure.Error())
	}
	return executeSQL(c.db, "UPDATE namespace_work SET state='opened',initialized=1,failure='' WHERE namespace=? AND state<>'opened'", namespace)
}

// Never create an empty database over a missing namespace or shadow old data.
func namespacePath(dir, name string, initialized bool) (string, error) {
	if _, err := os.Lstat(filepath.Join(dir, name+".zova")); err == nil {
		return "", fmt.Errorf("%w: incompatible flat database for %q", ErrIdentityMismatch, name)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	path := filepath.Join(dir, "namespaces", name, "main.zova")
	if _, err := os.Lstat(path); err == nil {
		return path, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if initialized {
		return "", fmt.Errorf("%w: missing database for %q", ErrIdentityMismatch, name)
	}
	return path, os.MkdirAll(filepath.Dir(path), 0700)
}
