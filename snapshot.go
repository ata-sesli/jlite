package jlite

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"

	zova "github.com/ata-sesli/zova/bindings/go"
	"github.com/nats-io/nats.go/jetstream"
)

// ErrSnapshot reports a snapshot that is missing, damaged, or does not match
// the namespace's stream and log position.
var ErrSnapshot = errors.New("invalid snapshot")

const (
	snapshotVersion   = 1
	snapshotChunkSize = 256 << 10
)

// snapshotManifest is published after a snapshot's chunks. It fixes the log
// position the file represents and how to fetch and verify it. Previous names
// the snapshot the change stream is truncated behind.
type snapshotManifest struct {
	Version         int          `json:"version"`
	Namespace       string       `json:"namespace"`
	Owner           string       `json:"owner"`
	OwnerDatabaseID string       `json:"owner_database_id"`
	StreamID        string       `json:"stream_id"`
	Sequence        uint64       `json:"sequence"`
	LogSequence     uint64       `json:"log_sequence"`
	ChangeID        string       `json:"change_id"`
	RequestID       string       `json:"request_id"`
	WrittenBytes    int64        `json:"written_bytes"`
	Size            int64        `json:"size"`
	SHA256          string       `json:"sha256"`
	FirstChunk      uint64       `json:"first_chunk"`
	Chunks          uint64       `json:"chunks"`
	Previous        *snapshotRef `json:"previous,omitempty"`
}

type snapshotRef struct {
	Sequence    uint64 `json:"sequence"`
	LogSequence uint64 `json:"log_sequence"`
	FirstChunk  uint64 `json:"first_chunk"`
}

type pendingSnapshot struct {
	path  string
	state WriterState
	scan  uint64 // lowest stream sequence that can hold state.Sequence
}

// SnapshotStreamName deterministically names a namespace's snapshot stream.
func SnapshotStreamName(namespace string) (string, error) {
	if _, err := ChangeSubject(namespace); err != nil {
		return "", err
	}
	digest := sha256.Sum256([]byte(namespace))
	return fmt.Sprintf("JLITES_%x", digest[:16]), nil
}

func snapshotSubjects(namespace string) string { return "jlite.snapshots." + namespace + ".>" }

func snapshotManifests(namespace string) string { return "jlite.snapshots." + namespace + ".*.m" }

func snapshotSubject(namespace string, sequence uint64, kind string) string {
	return "jlite.snapshots." + namespace + "." + strconv.FormatUint(sequence, 10) + "." + kind
}

func snapshotStreamConfig(state WriterState, o PublisherOptions) jetstream.StreamConfig {
	name, _ := SnapshotStreamName(state.Namespace)
	return jetstream.StreamConfig{Name: name, Subjects: []string{snapshotSubjects(state.Namespace)}, Storage: jetstream.FileStorage, Retention: jetstream.LimitsPolicy, Discard: jetstream.DiscardNew,
		MaxBytes: o.MaxSnapshotBytes, MaxMsgs: -1, MaxMsgsPerSubject: -1, MaxMsgSize: snapshotChunkSize + 4096, Replicas: o.Replicas, DenyDelete: true,
		Metadata: map[string]string{"jlite_database_id": state.DatabaseID, "jlite_namespace": state.Namespace, "jlite_owner": state.Owner}}
}

// readManifest returns the newest manifest on subject, or nil when there is none.
func readManifest(ctx context.Context, stream jetstream.Stream, subject string) (*snapshotManifest, error) {
	msg, err := stream.GetLastMsgForSubject(ctx, subject)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var m snapshotManifest
	if err := json.Unmarshal(msg.Data, &m); err != nil || m.Version != snapshotVersion || m.Sequence == 0 || m.LogSequence < m.Sequence || m.Chunks == 0 || m.FirstChunk == 0 || m.FirstChunk+m.Chunks != msg.Sequence || msg.Subject != snapshotSubject(m.Namespace, m.Sequence, "m") {
		return nil, fmt.Errorf("%w: malformed manifest at %d", ErrSnapshot, msg.Sequence)
	}
	return &m, nil
}

// backup copies the database at one committed position while writes are held.
func (w *Writer) backup(path string) (WriterState, streamBinding, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.available(); err != nil {
		return WriterState{}, streamBinding{}, err
	}
	state, err := readWriterState(w.db)
	var b streamBinding
	if err == nil {
		b, _, err = readBinding(w.db)
	}
	if err == nil {
		err = w.db.BackupTo(path)
	}
	return state, b, err
}

// pruneRequests forgets retry results for changes before sequence. A request
// ID forgotten here is accepted as a new write if it is sent again.
func (w *Writer) pruneRequests(sequence uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.available(); err != nil {
		return err
	}
	return executeSQL(w.db, "DELETE FROM jlite_requests WHERE sequence<?", int64(sequence))
}

// stripSnapshot removes owner-only state so the file carries only namespace data.
func stripSnapshot(path string) error {
	db, err := zova.Open(path)
	if err != nil {
		return err
	}
	err = db.Exec("DROP TABLE jlite_outbox; DROP TABLE jlite_requests; DROP TABLE jlite_state; DROP TABLE IF EXISTS jlite_stream; PRAGMA journal_mode=DELETE")
	if err == nil {
		err = db.Vacuum()
	}
	return errors.Join(err, db.Close())
}

// SnapshotSequence is the logical position of the newest published snapshot
// this connection knows of, or zero.
func (p *Publisher) SnapshotSequence() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.latest == nil {
		return 0
	}
	return p.latest.Sequence
}

// MaintainSnapshot advances snapshot work by one step and reports whether it
// did any. It copies the database once SnapshotBytes have been written since
// the newest snapshot, publishes the copy when its position is in the stream,
// and then truncates the change stream behind the previous snapshot.
func (p *Publisher) MaintainSnapshot(ctx context.Context) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false, ErrPublisherClosed
	}
	state, b, bound, err := p.w.publisherSnapshot()
	if err != nil || !bound {
		return false, err
	}
	if p.snapshots == nil {
		if err := p.openSnapshots(ctx, state); err != nil {
			return false, err
		}
	}
	if p.pending == nil {
		var since int64
		if p.latest != nil {
			if p.latest.Sequence > state.Sequence || p.latest.WrittenBytes > state.WrittenBytes {
				return false, fmt.Errorf("%w: snapshot is ahead of the owner database", ErrStreamIdentity)
			}
			since = p.latest.WrittenBytes
		}
		if state.Sequence == 0 || state.WrittenBytes-since < p.options.SnapshotBytes {
			return false, nil
		}
		path := p.w.path + ".snapshot.zova"
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
		taken, tb, err := p.w.backup(path)
		if err != nil {
			return false, err
		}
		// Every logical change occupies at least one stream message.
		p.pending = &pendingSnapshot{path: path, state: taken, scan: tb.LogSequence + taken.Sequence - taken.PublishedSequence}
		return true, nil
	}
	if state.PublishedSequence < p.pending.state.Sequence {
		return false, nil
	}
	pending := p.pending
	p.pending = nil
	defer os.Remove(pending.path)
	return true, p.publishSnapshot(ctx, pending, b)
}

func (p *Publisher) openSnapshots(ctx context.Context, state WriterState) error {
	opCtx, cancel := context.WithTimeout(ctx, p.options.RequestTimeout)
	defer cancel()
	name, _ := SnapshotStreamName(state.Namespace)
	stream, err := p.js.Stream(opCtx, name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		stream, err = p.js.CreateStream(opCtx, snapshotStreamConfig(state, p.options))
	}
	if err != nil {
		return p.connectionError(err)
	}
	if id := stream.CachedInfo().Config.Metadata["jlite_database_id"]; id != state.DatabaseID {
		return fmt.Errorf("%w: snapshot stream belongs to database %q", ErrStreamIdentity, id)
	}
	latest, err := readManifest(opCtx, stream, snapshotManifests(state.Namespace))
	if err != nil {
		return p.connectionError(err)
	}
	if latest != nil && (latest.OwnerDatabaseID != state.DatabaseID || latest.Namespace != state.Namespace) {
		return fmt.Errorf("%w: snapshot belongs to another database", ErrStreamIdentity)
	}
	p.snapshots, p.latest = stream, latest
	if latest != nil && latest.Previous != nil {
		// Repeat the last prune in case the owner stopped before finishing it.
		return p.w.pruneRequests(latest.Previous.Sequence)
	}
	return nil
}

func (p *Publisher) publishSnapshot(ctx context.Context, pending *pendingSnapshot, b streamBinding) error {
	// Locate the retained message that carries the snapshot's last change.
	m := snapshotManifest{Version: snapshotVersion, Namespace: pending.state.Namespace, Owner: pending.state.Owner, OwnerDatabaseID: pending.state.DatabaseID,
		StreamID: b.ID, Sequence: pending.state.Sequence, WrittenBytes: pending.state.WrittenBytes}
	for seq := pending.scan; seq <= b.LogSequence && m.LogSequence == 0; seq++ {
		msg, err := p.historyMessage(ctx, seq)
		if err != nil {
			return err
		}
		c, err := p.decodeMessage(msg)
		if err != nil || c.Sequence > m.Sequence {
			return ErrStreamIdentity
		}
		if c.Sequence == m.Sequence {
			m.LogSequence, m.ChangeID, m.RequestID = seq, c.ID, c.Request.RequestID
		}
	}
	if m.LogSequence == 0 {
		return fmt.Errorf("%w: change %d is not in the stream", ErrStreamIdentity, m.Sequence)
	}
	if err := stripSnapshot(pending.path); err != nil {
		return err
	}
	file, err := os.Open(pending.path)
	if err != nil {
		return err
	}
	defer file.Close()
	hash, chunk := sha256.New(), make([]byte, snapshotChunkSize)
	subject := snapshotSubject(m.Namespace, m.Sequence, "c")
	for {
		n, err := io.ReadFull(file, chunk)
		if n > 0 {
			hash.Write(chunk[:n])
			opCtx, cancel := context.WithTimeout(ctx, p.options.RequestTimeout)
			ack, e := p.js.Publish(opCtx, subject, chunk[:n], jetstream.WithRetryAttempts(0))
			cancel()
			if e != nil {
				return p.connectionError(e)
			}
			if m.Chunks == 0 {
				m.FirstChunk = ack.Sequence
			}
			// Chunks must be contiguous: readers fetch them by sequence.
			if ack.Sequence != m.FirstChunk+m.Chunks {
				return fmt.Errorf("%w: snapshot chunks interleaved", ErrStreamIdentity)
			}
			m.Chunks++
			m.Size += int64(n)
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return err
		}
	}
	m.SHA256 = hex.EncodeToString(hash.Sum(nil))
	if p.latest != nil {
		m.Previous = &snapshotRef{Sequence: p.latest.Sequence, LogSequence: p.latest.LogSequence, FirstChunk: p.latest.FirstChunk}
	}
	wire, err := json.Marshal(m)
	if err != nil {
		return err
	}
	opCtx, cancel := context.WithTimeout(ctx, p.options.RequestTimeout)
	defer cancel()
	ack, err := p.js.Publish(opCtx, snapshotSubject(m.Namespace, m.Sequence, "m"), wire, jetstream.WithRetryAttempts(0))
	if err != nil {
		return p.connectionError(err)
	}
	if ack.Sequence != m.FirstChunk+m.Chunks {
		return fmt.Errorf("%w: snapshot manifest interleaved", ErrStreamIdentity)
	}
	p.latest = &m
	if m.Previous == nil {
		return nil
	}
	// Keep the two newest snapshots, and the changes after the older one. Its
	// own last change stays as the anchor a restored replica verifies.
	if err := p.snapshots.Purge(opCtx, jetstream.WithPurgeSequence(m.Previous.FirstChunk)); err != nil {
		return p.connectionError(err)
	}
	if err := p.stream.Purge(opCtx, jetstream.WithPurgeSequence(m.Previous.LogSequence)); err != nil {
		return p.connectionError(err)
	}
	// Retry results share the stream's floor: the idempotency window.
	return p.w.pruneRequests(m.Previous.Sequence)
}

// fetchSnapshot downloads and verifies one snapshot file.
func fetchSnapshot(ctx context.Context, stream jetstream.Stream, m *snapshotManifest, path string, o PublisherOptions) (err error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	hash, subject, size := sha256.New(), snapshotSubject(m.Namespace, m.Sequence, "c"), int64(0)
	for seq := m.FirstChunk; seq < m.FirstChunk+m.Chunks; seq++ {
		opCtx, cancel := context.WithTimeout(ctx, o.RequestTimeout)
		msg, e := stream.GetMsg(opCtx, seq)
		cancel()
		if errors.Is(e, jetstream.ErrMsgNotFound) {
			return fmt.Errorf("%w: chunk %d is gone", ErrSnapshot, seq)
		}
		if e != nil {
			return e
		}
		if msg.Subject != subject {
			return fmt.Errorf("%w: chunk %d belongs to another snapshot", ErrSnapshot, seq)
		}
		hash.Write(msg.Data)
		size += int64(len(msg.Data))
		if _, e := file.Write(msg.Data); e != nil {
			return e
		}
	}
	if size != m.Size || hex.EncodeToString(hash.Sum(nil)) != m.SHA256 {
		return fmt.Errorf("%w: content does not match its manifest", ErrSnapshot)
	}
	return file.Sync()
}
