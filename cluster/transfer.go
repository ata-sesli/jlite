package cluster

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
)

// Only the transport sees fragments. Standbys require a complete verified envelope.
const transferChunk = 256 << 10

// transferRead bounds one chunk read. JetStream can leave an API request
// unanswered, for example while a new stream elects its leader, so a read
// that gets no reply is sent again instead of waiting out the caller's
// whole deadline.
const transferRead = 5 * time.Second

func getChunk(ctx context.Context, stream jetstream.Stream, seq uint64) (*jetstream.RawStreamMsg, error) {
	for {
		try, cancel := context.WithTimeout(ctx, transferRead)
		msg, err := stream.GetMsg(try, seq)
		expired := try.Err() != nil
		cancel()
		if err == nil || !expired || ctx.Err() != nil {
			return msg, err
		}
	}
}

var errTransfer = errors.New("invalid or incomplete transfer")

// errOversized marks a transfer larger than its receiver accepts.
var errOversized = fmt.Errorf("%w: larger than the receiver accepts", errTransfer)

// errBootstrapInvalid marks a downloaded copy that failed verification.
var errBootstrapInvalid = errors.New("bootstrap copy failed verification")

type transferID struct {
	grant                     *jlite.SuccessorGrant
	namespace, owner, history string
	epoch, number             uint64
	bootstrap                 bool
	// replicas of an initial history: the control stream's in a managed
	// cluster, otherwise 0 for the broker's default.
	replicas int
}

func (id transferID) streamReplicas() int {
	if id.grant != nil {
		return 3
	}
	return id.replicas
}

func (id transferID) subject() string {
	kind := "replication"
	if id.bootstrap {
		kind = "bootstrap"
	}
	return fmt.Sprintf("jlite.v%d.%s.%s.%s", jlite.ProtocolVersion, kind, id.namespace, id.history)
}

func (id transferID) streamName() string {
	// A new standby knows the namespace before it knows its source history.
	// The bootstrap subject and every frame still bind the actual history.
	if id.bootstrap {
		if id.grant != nil {
			id.history = id.grant.History
		} else {
			id.history = "initial"
		}
	}
	d := sha256.Sum256([]byte(id.subject()))
	return fmt.Sprintf("JLITEV%d_%x", jlite.ProtocolVersion, d[:16])
}

// Only add these grants to a broker for an explicitly provisioned history.
// A reader may fetch frames but cannot append, delete or replace the stream.
func (id transferID) permissions(cfg jlite.Config) (jlite.SubjectPermissions, error) {
	if _, err := id.prefix(); err != nil {
		return jlite.SubjectPermissions{}, err
	}
	a, err := cfg.Assignment(id.namespace)
	if err != nil {
		return jlite.SubjectPermissions{}, err
	}
	if a.Owner != id.owner || cfg.ClusterID == "" && id.epoch != jlite.OwnershipEpoch {
		return jlite.SubjectPermissions{}, jlite.ErrIdentityMismatch
	}
	if !a.Hosts(cfg.NodeID) {
		return jlite.SubjectPermissions{}, jlite.ErrNotAssigned
	}
	name := id.streamName()
	prefix := "_JLITE_REPLY." + cfg.NodeID + "." + name
	p := jlite.SubjectPermissions{InboxPrefix: prefix, Subscribe: []string{prefix + ".>"},
		Publish: []string{"$JS.API.STREAM.INFO." + name, "$JS.API.STREAM.MSG.GET." + name}}
	if cfg.NodeID == a.Owner {
		p.Publish = append(p.Publish, id.subject())
		if !id.bootstrap {
			p.Subscribe = append(p.Subscribe, notifySubject(id.ackSubject("*")))
		}
	} else if !id.bootstrap {
		p.Publish = append(p.Publish, id.ackSubject(cfg.NodeID))
		p.Subscribe = append(p.Subscribe, notifySubject(id.subject()))
	}
	return p, nil
}

// The receiver constructs the exact prefix from its expected position. IDs
// cannot contain dots, so the encoding is unambiguous. A bootstrap may be at 0.
func (id transferID) prefix() ([]byte, error) {
	if !jlite.ValidID(id.namespace) || !jlite.ValidID(id.owner) || !jlite.ValidID(id.history) ||
		id.epoch == 0 || (!id.bootstrap && id.number == 0) {
		return nil, errTransfer
	}
	return []byte(fmt.Sprintf("%s.%s.%d.%d\n", id.subject(), id.owner, id.epoch, id.number)), nil
}

// Each frame carries a canonical identity, total byte length, byte offset,
// full payload digest and one fixed-size chunk (short only at the end).
// A zero-byte payload still consumes one stream position.
func (id transferID) frames(src io.ReadSeeker, limit int64, send func([]byte) error) error {
	prefix, err := id.prefix()
	if err != nil || limit <= 0 {
		return errTransfer
	}
	size, err := src.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	if size < 0 || size > limit {
		return errTransfer
	}
	if _, err = src.Seek(0, io.SeekStart); err != nil {
		return err
	}
	h := sha256.New()
	if _, err = io.CopyN(h, src, size); err != nil {
		return err
	}
	if _, err = src.Seek(0, io.SeekStart); err != nil {
		return err
	}
	digest := h.Sum(nil)
	h.Reset()
	for offset := int64(0); ; {
		n := min(size-offset, transferChunk)
		frame := make([]byte, 0, int64(len(prefix)+16+sha256.Size)+n)
		frame = append(frame, prefix...)
		frame = binary.BigEndian.AppendUint64(frame, uint64(size))
		frame = binary.BigEndian.AppendUint64(frame, uint64(offset))
		frame = append(frame, digest...)
		data := frame[len(frame):cap(frame)]
		if _, err = io.ReadFull(src, data); err != nil {
			return err
		}
		h.Write(data)
		offset += n
		if offset == size && !bytes.Equal(h.Sum(nil), digest) {
			return errTransfer
		}
		if err = send(frame[:cap(frame)]); err != nil || offset == size {
			return err
		}
	}
}

// receive writes only to private staging. The caller discards it on any error.
// No allocation depends on the sender's declared length.
func (id transferID) receive(dst io.Writer, limit int64, next func() ([]byte, error)) error {
	prefix, err := id.prefix()
	if err != nil || limit <= 0 {
		return errTransfer
	}
	h := sha256.New()
	var digest [sha256.Size]byte
	var size uint64
	for offset := uint64(0); ; {
		frame, err := next()
		if err != nil {
			return err
		}
		header, ok := bytes.CutPrefix(frame, prefix)
		if !ok || len(header) < 16+sha256.Size {
			return errTransfer
		}
		total := binary.BigEndian.Uint64(header)
		pos := binary.BigEndian.Uint64(header[8:])
		sum := [sha256.Size]byte(header[16:])
		data := header[16+sha256.Size:]
		if offset == 0 {
			size, digest = total, sum
			if size > uint64(limit) {
				return fmt.Errorf("%w: %d bytes, limit %d", errOversized, size, limit)
			}
		}
		if size != total || pos != offset || sum != digest ||
			uint64(len(data)) != min(size-offset, transferChunk) {
			return errTransfer
		}
		h.Write(data)
		if n, err := dst.Write(data); err != nil {
			return err
		} else if n != len(data) {
			return io.ErrShortWrite
		}
		offset += uint64(len(data))
		if offset == size {
			if !bytes.Equal(h.Sum(nil), digest[:]) {
				return errTransfer
			}
			return nil
		}
	}
}

// publish resumes from the last complete transfer's checkpoint. After an
// uncertain ack, compare every already stored fragment before appending.
// The returned checkpoint advances only after the entire transfer succeeds.
// errForeignFragment marks a stored message this owner did not publish
// where its next frame belongs.
var errForeignFragment = fmt.Errorf("%w: foreign message in the envelope stream", jlite.ErrStreamIdentity)

func (id transferID) publish(ctx context.Context, js jetstream.JetStream, stream jetstream.Stream, previous uint64, src io.ReadSeeker, limit int64) (uint64, error) {
	info, err := stream.Info(ctx)
	if err != nil {
		return previous, err
	}
	if previous > info.State.LastSeq || previous == ^uint64(0) || previous+1 < info.State.FirstSeq {
		return previous, jlite.ErrSequenceGap
	}
	cursor := previous
	err = id.frames(src, limit, func(frame []byte) error {
		if cursor == ^uint64(0) {
			return jlite.ErrSequenceGap
		}
		if cursor < info.State.LastSeq {
			msg, err := getChunk(ctx, stream, cursor+1)
			if err != nil {
				return err
			}
			if msg.Subject != id.subject() || !bytes.Equal(msg.Data, frame) {
				return errForeignFragment
			}
		} else {
			ack, err := js.Publish(ctx, id.subject(), frame, jetstream.WithExpectStream(info.Config.Name),
				jetstream.WithExpectLastSequence(cursor), jetstream.WithRetryAttempts(0))
			if err != nil {
				return err
			}
			if ack.Sequence != cursor+1 || ack.Stream != info.Config.Name || ack.Duplicate {
				return jlite.ErrStreamIdentity
			}
		}
		cursor++
		return nil
	})
	if err != nil {
		return previous, err
	}
	return cursor, nil
}

func (id transferID) fetch(ctx context.Context, stream jetstream.Stream, previous uint64, dst io.Writer, limit int64) (uint64, error) {
	cursor := previous
	err := id.receive(dst, limit, func() ([]byte, error) {
		if cursor == ^uint64(0) {
			return nil, jlite.ErrSequenceGap
		}
		cursor++
		msg, err := getChunk(ctx, stream, cursor)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			return nil, jlite.ErrSequenceGap
		}
		if err != nil {
			return nil, err
		}
		if msg.Subject != id.subject() || msg.Sequence != cursor {
			return nil, jlite.ErrStreamIdentity
		}
		return msg.Data, nil
	})
	if err != nil {
		return previous, err
	}
	return cursor, nil
}

func (id transferID) envelopeStream(ctx context.Context, js jetstream.JetStream) (jetstream.Stream, error) {
	stream, err := js.Stream(ctx, id.streamName())
	if err != nil {
		return nil, err
	}
	info := stream.CachedInfo()
	cfg := info.Config
	if id.grant != nil && cfg.Replicas != 3 {
		return nil, jlite.ErrStreamPolicy
	}
	if len(cfg.Subjects) != 1 || cfg.Subjects[0] != id.subject() || cfg.Storage != jetstream.FileStorage ||
		cfg.Discard != jetstream.DiscardNew || cfg.Retention != jetstream.LimitsPolicy || cfg.MaxBytes <= 0 ||
		cfg.MaxAge != 0 || cfg.NoAck || cfg.Mirror != nil || len(cfg.Sources) != 0 || cfg.SubjectTransform != nil ||
		cfg.RePublish == nil || *cfg.RePublish != *republish(id.subject()) {
		return nil, jlite.ErrStreamPolicy
	}
	return stream, nil
}

func (c *controller) publicationEpoch(id transferID) uint64 {
	if g := id.grant; g != nil {
		if g.Node != id.owner || g.History != id.history || g.Identity != c.identity || c.identity == "" {
			return 0
		}
		return g.Epoch
	}
	if c.identity != "" {
		return c.registrationEpoch
	}
	return jlite.OwnershipEpoch
}

// bindPublication seeds an empty envelope stream from a source export. The
// first message cannot establish its own baseline or reset an existing one.
func (c *controller) bindPublication(ctx context.Context, js jetstream.JetStream, id transferID) error {
	if _, err := id.prefix(); err != nil || !id.bootstrap || id.epoch != c.publicationEpoch(id) || id.number >= jlite.MaxSequence {
		return errTransfer
	}
	id.bootstrap = false
	stream, err := id.envelopeStream(ctx, js)
	if err != nil {
		return err
	}
	info := stream.CachedInfo()
	if info.State.LastSeq != 0 {
		return jlite.ErrStreamIdentity
	}
	created := info.Created.UTC().Format(time.RFC3339Nano)
	err = engine.ExecuteSQL(c.db, `INSERT OR IGNORE INTO publication_progress
 SELECT ?,?,?,?,0 FROM namespace_work w JOIN controller c ON w.revision=c.revision
 WHERE w.namespace=? AND w.owner=c.node AND c.node=?`, id.subject(), created, fmt.Sprint(id.epoch), int64(id.number), id.namespace, id.owner)
	if err != nil {
		return err
	}
	id.number++
	_, err = c.publicationPosition(id, created)
	return err
}

// publishEnvelope is the controller-side handoff for a single source history.
// A caller serializes publication per namespace. Never record a broker ack as
// native standby receipt. A new history gets its own stream and checkpoint.
func (c *controller) publishEnvelope(ctx context.Context, js jetstream.JetStream, id transferID, payload []byte, limit int64) error {
	if _, err := id.prefix(); err != nil || id.bootstrap || id.epoch != c.publicationEpoch(id) || id.number > jlite.MaxSequence || limit <= 0 || int64(len(payload)) > limit {
		return errTransfer
	}
	stream, err := id.envelopeStream(ctx, js)
	if err != nil {
		return err
	}
	info := stream.CachedInfo()
	created := info.Created.UTC().Format(time.RFC3339Nano)
	previous, err := c.publicationPosition(id, created)
	if err != nil {
		return err
	}
	end, err := id.publish(ctx, js, stream, previous, bytes.NewReader(payload), limit)
	if err != nil {
		return err
	}
	if end > jlite.MaxSequence {
		return jlite.ErrSequenceGap
	}
	confirmed, err := stream.Info(ctx)
	if err != nil {
		return err
	}
	if !confirmed.Created.Equal(info.Created) || confirmed.State.LastSeq != end {
		return jlite.ErrStreamIdentity
	}
	return engine.ExecuteSQL(c.db, "UPDATE publication_progress SET envelope=?,cursor=? WHERE subject=? AND envelope=?",
		int64(id.number), int64(end), id.subject(), int64(id.number-1))
}

func (c *controller) publicationPosition(id transferID, created string) (cursor uint64, err error) {
	epoch := fmt.Sprint(id.epoch)
	s, err := engine.PrepareSQL(c.db, `SELECT p.cursor,p.envelope FROM publication_progress p,namespace_work w,controller c
 WHERE p.subject=? AND p.created=? AND p.epoch=? AND w.namespace=? AND w.owner=c.node
 AND c.node=? AND w.revision=c.revision`, id.subject(), created, epoch, id.namespace, id.owner)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil {
		return 0, err
	}
	if step != zova.StepRow {
		return 0, jlite.ErrStreamIdentity
	}
	number, err := s.ColumnInt64(1)
	if err != nil || uint64(number) != id.number-1 {
		return 0, errors.Join(jlite.ErrSequenceGap, err)
	}
	position, err := s.ColumnInt64(0)
	return uint64(position), err
}

// receiveEnvelope releases a broker cursor only after Zova confirms receipt.
// A retry after a lost cursor update may repeat the same native envelope.
func (id transferID) receiveEnvelope(ctx context.Context, stream jetstream.Stream, previous uint64, standby *zova.Standby, limit int64) (uint64, error) {
	if id.bootstrap || id.epoch == 0 || id.number == 0 {
		return previous, errTransfer
	}
	pos, err := standby.Positions()
	if err != nil {
		return previous, err
	}
	if pos.Received.HistoryID != id.history {
		return previous, jlite.ErrIdentityMismatch
	}
	if pos.Received.K != id.number-1 && pos.Received.K != id.number {
		return previous, jlite.ErrSequenceGap
	}
	var dst bytes.Buffer
	end, err := id.fetch(ctx, stream, previous, &dst, limit)
	if err != nil {
		return previous, err
	}
	if err := standby.Receive(dst.Bytes()); err != nil {
		return previous, err
	}
	pos, err = standby.Positions()
	if err != nil {
		return previous, err
	}
	if pos.Received.K != id.number || pos.Received.HistoryID != id.history {
		return previous, jlite.ErrSequenceGap
	}
	return end, nil
}
