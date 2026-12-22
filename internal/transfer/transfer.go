// Package transfer moves a namespace history's bootstrap and envelopes
// through JetStream streams as verified, resumable frames.
package transfer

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
)

// Only the transport sees fragments. Standbys require a complete verified envelope.
const Chunk = 256 << 10

// transferRead bounds one attempt at a repeatable JetStream request.
const transferRead = 5 * time.Second

// Resend repeats request while it gets no reply, until ctx ends. JetStream
// can leave an API request unanswered, for example while a new stream elects
// its leader, and would otherwise use up the caller's whole deadline.
func Resend[T any](ctx context.Context, request func(context.Context) (T, error)) (T, error) {
	for {
		try, cancel := context.WithTimeout(ctx, transferRead)
		v, err := request(try)
		expired := try.Err() != nil
		cancel()
		if err == nil || !expired || ctx.Err() != nil {
			return v, err
		}
	}
}

func getChunk(ctx context.Context, stream jetstream.Stream, seq uint64) (*jetstream.RawStreamMsg, error) {
	return Resend(ctx, func(ctx context.Context) (*jetstream.RawStreamMsg, error) { return stream.GetMsg(ctx, seq) })
}

func streamInfo(ctx context.Context, stream jetstream.Stream) (*jetstream.StreamInfo, error) {
	return Resend(ctx, func(ctx context.Context) (*jetstream.StreamInfo, error) { return stream.Info(ctx) })
}

var ErrTransfer = errors.New("invalid or incomplete transfer")

// ErrOversized marks a transfer larger than its receiver accepts.
var ErrOversized = fmt.Errorf("%w: larger than the receiver accepts", ErrTransfer)

// ID names one transfer: a namespace history's bootstrap or one of its
// envelopes, published by its owner under an ownership epoch.
type ID struct {
	Grant                     *jlite.SuccessorGrant
	Namespace, Owner, History string
	Epoch, Number             uint64
	Bootstrap                 bool
	// Replicas of an initial history: the control stream's in a managed
	// cluster, otherwise 0 for the broker's default.
	Replicas int
}

func (id ID) StreamReplicas() int {
	if id.Grant != nil {
		return 3
	}
	return id.Replicas
}

func (id ID) Subject() string {
	kind := "replication"
	if id.Bootstrap {
		kind = "bootstrap"
	}
	return fmt.Sprintf("jlite.v%d.%s.%s.%s", jlite.ProtocolVersion, kind, id.Namespace, id.History)
}

func (id ID) StreamName() string {
	// A new standby knows the namespace before it knows its source history.
	// The bootstrap subject and every frame still bind the actual history.
	if id.Bootstrap {
		if id.Grant != nil {
			id.History = id.Grant.History
		} else {
			id.History = "initial"
		}
	}
	d := sha256.Sum256([]byte(id.Subject()))
	return fmt.Sprintf("JLITEV%d_%x", jlite.ProtocolVersion, d[:16])
}

// Only add these grants to a broker for an explicitly provisioned history.
// A reader may fetch frames but cannot append, delete or replace the stream.
func (id ID) Permissions(cfg jlite.Config) (jlite.SubjectPermissions, error) {
	if _, err := id.Prefix(); err != nil {
		return jlite.SubjectPermissions{}, err
	}
	a, err := cfg.Assignment(id.Namespace)
	if err != nil {
		return jlite.SubjectPermissions{}, err
	}
	if a.Owner != id.Owner || cfg.ClusterID == "" && id.Epoch != jlite.OwnershipEpoch {
		return jlite.SubjectPermissions{}, jlite.ErrIdentityMismatch
	}
	if !a.Hosts(cfg.NodeID) {
		return jlite.SubjectPermissions{}, jlite.ErrNotAssigned
	}
	name := id.StreamName()
	prefix := "_JLITE_REPLY." + cfg.NodeID + "." + name
	p := jlite.SubjectPermissions{InboxPrefix: prefix, Subscribe: []string{prefix + ".>"},
		Publish: []string{"$JS.API.STREAM.INFO." + name, "$JS.API.STREAM.MSG.GET." + name}}
	if cfg.NodeID == a.Owner {
		p.Publish = append(p.Publish, id.Subject())
		if !id.Bootstrap {
			p.Subscribe = append(p.Subscribe, NotifySubject(id.AckSubject("*")))
		}
	} else if !id.Bootstrap {
		p.Publish = append(p.Publish, id.AckSubject(cfg.NodeID))
		p.Subscribe = append(p.Subscribe, NotifySubject(id.Subject()))
	}
	return p, nil
}

// The receiver constructs the exact prefix from its expected position. IDs
// cannot contain dots, so the encoding is unambiguous. A bootstrap may be at 0.
func (id ID) Prefix() ([]byte, error) {
	if !jlite.ValidID(id.Namespace) || !jlite.ValidID(id.Owner) || !jlite.ValidID(id.History) ||
		id.Epoch == 0 || (!id.Bootstrap && id.Number == 0) {
		return nil, ErrTransfer
	}
	return []byte(fmt.Sprintf("%s.%s.%d.%d\n", id.Subject(), id.Owner, id.Epoch, id.Number)), nil
}

// Each frame carries a canonical identity, total byte length, byte offset,
// full payload digest and one fixed-size chunk (short only at the end).
// A zero-byte payload still consumes one stream position.
func (id ID) Frames(src io.ReadSeeker, limit int64, send func([]byte) error) error {
	prefix, err := id.Prefix()
	if err != nil || limit <= 0 {
		return ErrTransfer
	}
	size, err := src.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	if size < 0 || size > limit {
		return ErrTransfer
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
		n := min(size-offset, Chunk)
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
			return ErrTransfer
		}
		if err = send(frame[:cap(frame)]); err != nil || offset == size {
			return err
		}
	}
}

// receive writes only to private staging. The caller discards it on any error.
// No allocation depends on the sender's declared length.
func (id ID) receive(dst io.Writer, limit int64, next func() ([]byte, error)) error {
	prefix, err := id.Prefix()
	if err != nil || limit <= 0 {
		return ErrTransfer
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
			return ErrTransfer
		}
		total := binary.BigEndian.Uint64(header)
		pos := binary.BigEndian.Uint64(header[8:])
		sum := [sha256.Size]byte(header[16:])
		data := header[16+sha256.Size:]
		if offset == 0 {
			size, digest = total, sum
			if size > uint64(limit) {
				return fmt.Errorf("%w: %d bytes, limit %d", ErrOversized, size, limit)
			}
		}
		if size != total || pos != offset || sum != digest ||
			uint64(len(data)) != min(size-offset, Chunk) {
			return ErrTransfer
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
				return ErrTransfer
			}
			return nil
		}
	}
}

// publish resumes from the last complete transfer's checkpoint. After an
// uncertain ack, compare every already stored fragment before appending.
// The returned checkpoint advances only after the entire transfer succeeds.
// ErrForeignFragment marks a stored message this owner did not publish
// where its next frame belongs.
var ErrForeignFragment = fmt.Errorf("%w: foreign message in the envelope stream", jlite.ErrStreamIdentity)

func (id ID) Publish(ctx context.Context, js jetstream.JetStream, stream jetstream.Stream, previous uint64, src io.ReadSeeker, limit int64) (uint64, error) {
	info, err := streamInfo(ctx, stream)
	if err != nil {
		return previous, err
	}
	if previous > info.State.LastSeq || previous == ^uint64(0) || previous+1 < info.State.FirstSeq {
		return previous, jlite.ErrSequenceGap
	}
	cursor := previous
	err = id.Frames(src, limit, func(frame []byte) error {
		if cursor == ^uint64(0) {
			return jlite.ErrSequenceGap
		}
		if cursor < info.State.LastSeq {
			msg, err := getChunk(ctx, stream, cursor+1)
			if err != nil {
				return err
			}
			if msg.Subject != id.Subject() || !bytes.Equal(msg.Data, frame) {
				return ErrForeignFragment
			}
		} else {
			ack, err := js.Publish(ctx, id.Subject(), frame, jetstream.WithExpectStream(info.Config.Name),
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

func (id ID) Fetch(ctx context.Context, stream jetstream.Stream, previous uint64, dst io.Writer, limit int64) (uint64, error) {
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
		if msg.Subject != id.Subject() || msg.Sequence != cursor {
			return nil, jlite.ErrStreamIdentity
		}
		return msg.Data, nil
	})
	if err != nil {
		return previous, err
	}
	return cursor, nil
}

func (id ID) EnvelopeStream(ctx context.Context, js jetstream.JetStream) (jetstream.Stream, error) {
	stream, err := js.Stream(ctx, id.StreamName())
	if err != nil {
		return nil, err
	}
	info := stream.CachedInfo()
	cfg := info.Config
	if id.Grant != nil && cfg.Replicas != 3 {
		return nil, jlite.ErrStreamPolicy
	}
	if len(cfg.Subjects) != 1 || cfg.Subjects[0] != id.Subject() || cfg.Storage != jetstream.FileStorage ||
		cfg.Discard != jetstream.DiscardNew || cfg.Retention != jetstream.LimitsPolicy || cfg.MaxBytes <= 0 ||
		cfg.MaxAge != 0 || cfg.NoAck || cfg.Mirror != nil || len(cfg.Sources) != 0 || cfg.SubjectTransform != nil ||
		cfg.RePublish == nil || *cfg.RePublish != *Republish(id.Subject()) {
		return nil, jlite.ErrStreamPolicy
	}
	return stream, nil
}

// receiveEnvelope releases a broker cursor only after Zova confirms receipt.
// A retry after a lost cursor update may repeat the same native envelope.
func (id ID) ReceiveEnvelope(ctx context.Context, stream jetstream.Stream, previous uint64, standby *zova.Standby, limit int64) (uint64, error) {
	if id.Bootstrap || id.Epoch == 0 || id.Number == 0 {
		return previous, ErrTransfer
	}
	pos, err := standby.Positions()
	if err != nil {
		return previous, err
	}
	if pos.Received.HistoryID != id.History {
		return previous, jlite.ErrIdentityMismatch
	}
	if pos.Received.K != id.Number-1 && pos.Received.K != id.Number {
		return previous, jlite.ErrSequenceGap
	}
	var dst bytes.Buffer
	end, err := id.Fetch(ctx, stream, previous, &dst, limit)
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
	if pos.Received.K != id.Number || pos.Received.HistoryID != id.History {
		return previous, jlite.ErrSequenceGap
	}
	return end, nil
}
