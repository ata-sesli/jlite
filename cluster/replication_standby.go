package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/transfer"
)

func (l *replicationLink) openStandby(ctx context.Context, path string, found bool) error {
	if !found {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			return errors.Join(jlite.ErrIdentityMismatch, err)
		}
		return l.install(ctx, nil)
	}
	stream, err := l.stream(ctx)
	if errors.Is(err, jlite.ErrStreamIdentity) {
		return l.install(ctx, nil)
	}
	if err != nil {
		return err
	}
	st := stream.CachedInfo().State
	if l.cursor > st.LastSeq {
		return jlite.ErrStreamIdentity
	}
	if st.FirstSeq > l.cursor+1 {
		return l.install(ctx, nil)
	}
	active := filepath.Join(filepath.Dir(path), l.set, filepath.Base(path))
	if _, err = os.Stat(active); errors.Is(err, os.ErrNotExist) {
		return l.install(ctx, nil)
	}
	l.standby, err = zova.OpenStandby(active)
	if err != nil {
		var ze *zova.Error
		if errors.As(err, &ze) && ze.Status == zova.StatusReplicationNeedsBootstrap {
			return l.install(ctx, nil)
		}
		return err
	}
	p, err := l.standby.Positions()
	if err != nil {
		return err
	}
	// An interrupted receipt can put Zova one envelope ahead of our cursor.
	if p.Received.HistoryID != l.base.History || p.Received.K < l.number || p.Received.K > l.number+1 || l.number < l.base.Number {
		return jlite.ErrSequenceGap
	}
	l.readers, err = zova.OpenPool(active, zova.PoolOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	return l.verifyReaders(l.readers)
}

// read runs fn on a standby reader.
func (l *replicationLink) read(fn func(*zova.DB) error) error {
	l.readMu.RLock()
	defer l.readMu.RUnlock()
	if l.readers == nil {
		return jlite.ErrNodeClosed
	}
	return engine.WithReader(l.readers, fn)
}

func (l *replicationLink) verifyReaders(readers *zova.Pool) error {
	var state engine.WriterState
	err := engine.WithReader(readers, func(db *zova.DB) (err error) {
		state, err = engine.ReadState(db)
		return err
	})
	if err != nil {
		return err
	}
	if state.Namespace != l.base.Namespace || state.Owner != l.base.Owner || state.NodeID != l.base.Owner || state.DatabaseID != l.binding.Database {
		return jlite.ErrIdentityMismatch
	}
	return nil
}

// errBootstrapInvalid marks a downloaded copy that failed verification.
var errBootstrapInvalid = errors.New("bootstrap copy failed verification")

// install replaces the standby's set with the bootstrap the owner
// advertises. It builds and verifies a complete isolated set before
// committing its directory and both cursors in a single controller write.
// The old reader stays live throughout download. A restart chooses only the
// committed generation.
func (l *replicationLink) install(ctx context.Context, n *Node) (err error) {
	start := time.Now()
	var size uint64
	defer func() {
		switch {
		case err == nil:
			l.metrics.bootstraps.Add(1)
			l.metrics.bootstrapBytes.Add(size)
			l.metrics.bootstrap.since(start)
			if n != nil {
				l.metrics.rebootstraps.Add(1)
			}
		case errors.Is(err, transfer.ErrOversized):
		case errors.Is(err, transfer.ErrTransfer) || errors.Is(err, errBootstrapInvalid):
			l.metrics.verifyFailures.Add(1)
		}
	}()
	candidate, boot, err := l.candidate(ctx)
	if err != nil {
		return err
	}
	dir := filepath.Dir(l.path)
	tmp, err := os.MkdirTemp(dir, ".download-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	export, err := l.download(ctx, candidate, boot, tmp)
	if err != nil {
		return err
	}
	stage, err := os.MkdirTemp(dir, ".generation-")
	if err != nil {
		return err
	}
	keep := false
	defer func() {
		if !keep {
			_ = candidate.close()
			_ = os.RemoveAll(stage)
		}
	}()
	if size, err = l.stageGeneration(ctx, candidate, stage, export); err != nil {
		return err
	}
	if n != nil {
		n.mu.Lock()
		defer n.mu.Unlock()
		if candidate.binding.Cut < n.status.Received {
			return jlite.ErrSequenceGap
		}
	}
	keep = true // a failed controller commit can have an uncertain outcome
	return l.activate(n, candidate, filepath.Base(stage))
}

// candidate reads the bootstrap the owner advertises and checks it against
// this standby and the envelope stream. It returns a link for the advertised
// history, and that history's bootstrap stream.
func (l *replicationLink) candidate(ctx context.Context) (*replicationLink, jetstream.Stream, error) {
	boot, err := l.js.Stream(ctx, l.base.StreamName())
	if err != nil {
		return nil, nil, err
	}
	var b replicationBinding
	if err = json.Unmarshal([]byte(boot.CachedInfo().Config.Description), &b); err != nil {
		return nil, nil, err
	}
	if l.binding.History != "" && !l.binding.sameDatabase(b) {
		return nil, nil, jlite.ErrIdentityMismatch
	}
	c := &replicationLink{binding: b, base: l.base, js: l.js, number: b.Cut, cursor: b.Cursor}
	if err = c.setBase(); err != nil {
		return nil, nil, err
	}
	if boot, err = c.base.EnvelopeStream(ctx, l.js); err != nil {
		return nil, nil, err
	}
	stream, err := c.stream(ctx)
	if err != nil {
		return nil, nil, err
	}
	if b.Cut < l.number {
		return nil, nil, jlite.ErrSequenceGap
	}
	state := stream.CachedInfo().State
	if b.Cursor > state.LastSeq || b.Cursor+1 < state.FirstSeq {
		return nil, nil, jlite.ErrSequenceGap
	}
	return c, boot, nil
}

// download fetches the candidate's bootstrap into tmp and returns its export
// directory. The download and its extracted copy coexist until activation,
// so it accepts up to half the free disk space.
func (l *replicationLink) download(ctx context.Context, c *replicationLink, boot jetstream.Stream, tmp string) (string, error) {
	free, err := freeBytes(l.path)
	if err != nil {
		return "", err
	}
	export, _, err := c.base.StageBootstrap(ctx, boot, c.binding.Start, tmp, int64(max(free/2, 1)))
	switch {
	case err == nil:
		return export, nil
	case errors.Is(err, transfer.ErrOversized):
		// A fresh export would be no smaller. Free disk space instead.
		return "", fmt.Errorf("%w: half the free disk space", err)
	case errors.Is(err, transfer.ErrTransfer) || errors.Is(err, jlite.ErrSequenceGap):
		return "", errors.Join(err, l.requestRefresh(ctx, c.binding))
	}
	return "", err
}

// stageGeneration creates the candidate's standby from export inside the
// generation directory stage, opens it and verifies its position and
// identity. It returns the set's size.
func (l *replicationLink) stageGeneration(ctx context.Context, c *replicationLink, stage, export string) (size uint64, err error) {
	b := c.binding
	staged := filepath.Join(stage, filepath.Base(l.path))
	if err = zova.CreateStandby(staged, export); err != nil {
		var ze *zova.Error
		if errors.As(err, &ze) && (ze.Status == zova.StatusReplicationNeedsBootstrap || ze.Status == zova.StatusReplicationEnvelopeCorrupt) {
			return 0, errors.Join(errBootstrapInvalid, err, l.requestRefresh(ctx, b))
		}
		return 0, err
	}
	if c.standby, err = zova.OpenStandby(staged); err != nil {
		return 0, err
	}
	pos, err := c.standby.Positions()
	if err != nil {
		return 0, err
	}
	if pos.Applied != pos.Received || pos.Applied.HistoryID != b.History || pos.Applied.K != b.Cut {
		return 0, errors.Join(errBootstrapInvalid, jlite.ErrIdentityMismatch)
	}
	if c.readers, err = zova.OpenPool(staged, zova.PoolOptions{ReadOnly: true}); err != nil {
		return 0, err
	}
	if err = c.verifyReaders(c.readers); err != nil {
		return 0, errors.Join(errBootstrapInvalid, err)
	}
	if size, err = setBytes(staged); err != nil {
		return 0, err
	}
	if err = os.WriteFile(filepath.Join(stage, ".jlite-generation"), []byte(b.Database), 0600); err != nil {
		return 0, err
	}
	if err = engine.SyncDir(stage); err != nil {
		return 0, err
	}
	return size, engine.SyncDir(filepath.Dir(l.path))
}

// activate commits the staged generation set and the candidate's cursors in
// one controller write, swaps the candidate in and removes the old set. The
// caller holds n.mu when n is not nil.
func (l *replicationLink) activate(n *Node, c *replicationLink, set string) error {
	b := c.binding
	data, err := json.Marshal(localBinding{b, set})
	if err != nil {
		return err
	}
	if err = engine.ExecuteSQL(l.ctl.db, `INSERT INTO replication_work VALUES(?,?,?,?,'')
 ON CONFLICT(namespace) DO UPDATE SET binding=excluded.binding,cursor=excluded.cursor,received=excluded.received`,
		b.Namespace, string(data), int64(b.Cursor), int64(b.Cut)); err != nil {
		return err
	}
	l.readMu.Lock()
	oldReaders, oldStandby, oldSet := l.readers, l.standby, l.set
	l.binding, l.base, l.number, l.cursor, l.set = b, c.base, b.Cut, b.Cursor, set
	l.readers, l.standby = c.readers, c.standby
	l.readMu.Unlock()
	if n != nil {
		n.status.Received, n.status.Applied, n.status.BootstrapCut = b.Cut, b.Cut, b.Cut
		l.changed.Fire()
	}
	if oldReaders != nil {
		err = errors.Join(oldReaders.Close(), oldStandby.Close())
	}
	if err == nil && oldSet != "" {
		err = os.RemoveAll(filepath.Join(filepath.Dir(l.path), oldSet))
	}
	return err
}

func (n *Node) applyNext(ctx context.Context) (bool, error) {
	l := n.link
	stream, err := l.stream(ctx)
	if errors.Is(err, jlite.ErrStreamIdentity) {
		return true, l.install(ctx, n)
	}
	if err != nil {
		return false, err
	}
	if stream.CachedInfo().State.FirstSeq > l.cursor+1 {
		return true, l.install(ctx, n)
	}
	last := stream.CachedInfo().State.LastSeq
	if last < l.cursor {
		return false, jlite.ErrStreamIdentity
	}
	if last == l.cursor {
		if time.Since(l.lastCheck) > time.Second {
			l.lastCheck = time.Now()
			boot, err := l.base.EnvelopeStream(ctx, l.js)
			if err != nil {
				return false, err
			}
			var current replicationBinding
			if err = json.Unmarshal([]byte(boot.CachedInfo().Config.Description), &current); err != nil {
				return false, err
			}
			if current.Cut > l.number {
				return true, l.install(ctx, n)
			}
		}
		return false, nil
	}
	id := l.envelopes()
	cursor, err := id.ReceiveEnvelope(ctx, stream, l.cursor, l.standby, envelopeLimit)
	if err != nil {
		if errors.Is(err, transfer.ErrTransfer) {
			return false, errors.Join(err, l.requestRefresh(ctx, l.binding))
		}
		return false, err
	}
	n.mu.Lock()
	n.status.Received = id.Number
	l.changed.Fire()
	n.mu.Unlock()
	// Report native receipt independently of application. A failed report
	// must not stop application or the later cumulative report.
	if l.policy.Write == "replicated" {
		reportCtx, cancel := context.WithTimeout(ctx, l.broker.RequestTimeout)
		_ = l.report(reportCtx)
		cancel()
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	l.readMu.Lock()
	_, err = l.standby.Apply(0)
	l.readMu.Unlock()
	if err != nil {
		return false, err
	}
	p, err := l.standby.Positions()
	if err != nil {
		return false, err
	}
	if p.Applied != p.Received || p.Applied.K != id.Number {
		return false, jlite.ErrSequenceGap
	}
	n.status.Applied = p.Applied.K
	l.changed.Fire()
	if cursor > jlite.MaxSequence {
		return false, jlite.ErrSequenceGap
	}
	if err = engine.ExecuteSQL(l.ctl.db, "UPDATE replication_work SET cursor=?,received=? WHERE namespace=?", int64(cursor), int64(id.Number), id.Namespace); err != nil {
		return false, err
	}
	l.cursor, l.number = cursor, id.Number
	return cursor < last, nil
}

// Reap only completed sets belonging to this database. An interrupted switch
// may leave either the old set or the uncommitted candidate beside the winner.
func (l *replicationLink) cleanGenerations() error {
	dir := filepath.Dir(l.path)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), ".generation-") || e.Name() == l.set {
			continue
		}
		set := filepath.Join(dir, e.Name())
		marker, err := os.ReadFile(filepath.Join(set, ".jlite-generation"))
		if err == nil && string(marker) == l.binding.Database {
			if err = os.RemoveAll(set); err != nil {
				return err
			}
		}
	}
	return nil
}
