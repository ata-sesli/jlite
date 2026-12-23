package cluster

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/transfer"
)

// Phase 7 qualification only. No production constructor starts this worker.
// Each authority revision is a full snapshot, conditionally appended to the
// XID subject. The stream keeps only the latest revision per XID, so mutation
// payloads go once the completion record, which every participant's recorded
// resolution precedes, replaces them. That record stays as a tombstone: no
// expiry, deletion or XID reuse.
const (
	txStream   = "JLITEV3_DECISIONS"
	txPrefix   = "jlite.v3.decision."
	txMaxBytes = 512 << 10
	txCommit   = "commit"
	txAbort    = "abort"
)

var (
	errTxConflict = errors.New("transaction authority revision changed")
	errTxPending  = errors.New("transaction awaiting durable evidence")
)

type txPart struct {
	ResolutionGrant               *jlite.SuccessorGrant `json:",omitempty"`
	Placement                     jlite.Placement
	Mutations                     []jlite.Mutation
	Database, History             string
	PrepareToken, ResolutionToken string
	Rejected, Resolved            bool
}

type txRecord struct {
	ID                   zova.PreparedXID
	Coordinator, Session string
	Parts                []txPart
	Decision             string
	Complete             bool
	revision             uint64
}

func (d txRecord) key() string { return hex.EncodeToString(d.ID[:]) }

type txSite struct {
	r       *Runtime
	session string
	created string
	adopt   bool // adopt this node's transactions from earlier processes
}

func decisionConfig(r *Runtime) jetstream.StreamConfig {
	return jetstream.StreamConfig{Name: txStream, Description: clusterSeed(r.cfg) + ":" + r.controller.streamCreated,
		Subjects: []string{txPrefix + "*"}, Storage: jetstream.FileStorage, Replicas: 3, MaxMsgsPerSubject: 1,
		Retention: jetstream.LimitsPolicy, Discard: jetstream.DiscardNew, DenyDelete: true, DenyPurge: true, MaxMsgSize: txMaxBytes,
		RePublish: transfer.Republish(txPrefix + "*")}
}

// listenTx subscribes to the decision stream's notifications on the current
// control connection, which is replaced after it closes.
func (r *Runtime) listenTx(ctx context.Context) error {
	r.txMu.Lock()
	defer r.txMu.Unlock()
	if r.txSub != nil && r.txSub.IsValid() {
		return nil
	}
	sub, err := r.subscribeControl(ctx, transfer.NotifySubject(txPrefix+"*"), &r.txChanged)
	if err == nil {
		r.txSub = sub
	}
	return err
}

// Provisioning is separate. Missing decision storage is never recreated by recovery.
func (t *txSite) log(ctx context.Context) (jetstream.Stream, error) {
	// A surviving decision log cannot compensate for lost placement authority.
	control, err := t.r.control(ctx, false)
	if err != nil {
		return nil, err
	}
	if control.CachedInfo().Config.Replicas != 3 {
		return nil, jlite.ErrStreamPolicy
	}
	js, err := t.r.controlBroker(ctx)
	if err != nil {
		return nil, err
	}
	s, err := js.Stream(ctx, txStream)
	if err != nil {
		return nil, err
	}
	info := s.CachedInfo()
	c, want := info.Config, decisionConfig(t.r)
	if c.Description != want.Description || len(c.Subjects) != 1 || c.Subjects[0] != want.Subjects[0] ||
		c.Storage != want.Storage || c.Replicas != 3 || c.Retention != want.Retention || c.Discard != want.Discard ||
		c.MaxAge != 0 || c.MaxMsgs > 0 || c.MaxMsgsPerSubject != 1 || c.MaxBytes > 0 || c.MaxMsgSize != txMaxBytes ||
		!c.DenyDelete || !c.DenyPurge || c.NoAck || c.AllowRollup || c.AllowMsgTTL || c.Mirror != nil || len(c.Sources) != 0 ||
		c.SubjectTransform != nil || c.Sealed || c.AllowDirect || info.Cluster == nil || info.Cluster.Leader == "" ||
		c.RePublish == nil || *c.RePublish != *want.RePublish {
		return nil, jlite.ErrStreamPolicy
	}
	if t.created != "" && info.Created.UTC().Format(time.RFC3339Nano) != t.created {
		return nil, jlite.ErrStreamIdentity
	}
	return s, nil
}

func (t *txSite) read(ctx context.Context, key string) (txRecord, error) {
	var d txRecord
	if len(key) != 32 || strings.Trim(key, "0123456789abcdef") != "" {
		return d, jlite.ErrInvalidRequest
	}
	s, err := t.log(ctx)
	if err != nil {
		return d, err
	}
	msg, err := transfer.Resend(ctx, func(ctx context.Context) (*jetstream.RawStreamMsg, error) {
		return s.GetLastMsgForSubject(ctx, txPrefix+key)
	})
	if err != nil {
		return d, err
	}
	if msg.Subject != txPrefix+key || json.Unmarshal(msg.Data, &d) != nil || d.key() != key || msg.Sequence == 0 {
		return txRecord{}, engine.ErrTxInvariant
	}
	d.revision = msg.Sequence
	return d, t.validate(d)
}

func (t *txSite) validate(d txRecord) error {
	if d.ID == (zova.PreparedXID{}) || !jlite.ValidID(d.Session) || !jlite.ValidID(d.Coordinator) || len(d.Parts) < 2 || len(d.Parts) > 16 ||
		(d.Decision != "" && d.Decision != txCommit && d.Decision != txAbort) {
		return engine.ErrTxInvariant
	}
	seen := map[string]bool{}
	for _, p := range d.Parts {
		a := p.Placement
		if seen[a.Namespace] || a.Revision == 0 || fenced(a) || a.Successor != "" || len(a.Prepared) != 0 || a.OwnershipEpoch == 0 || !jlite.ValidID(a.OwnerIdentity) ||
			t.r.checkPlacement(a) != nil || validateCandidates(a) != nil {
			return engine.ErrTxInvariant
		}
		seen[a.Namespace] = true
		if !d.Complete {
			request := jlite.WriteRequest{Namespace: a.Namespace, RequestID: d.key(), Mutations: p.Mutations}
			if len(p.Mutations) > t.r.cfg.Limits.MaxBatchOperations {
				return jlite.ErrInvalidRequest
			}
			wire, err := json.Marshal(request)
			if err != nil || len(wire) > t.r.cfg.Limits.MaxRequestBytes {
				return jlite.ErrInvalidRequest
			}
			// Each participant checks rows against its current schema.
			if err := request.Validate(t.r.cfg.Limits); err != nil {
				return err
			}
		}
		if p.PrepareToken != "" {
			pos, err := engine.DecodeToken(p.PrepareToken)
			if err != nil || p.Rejected || p.Database == "" || pos.HistoryID != p.History {
				return engine.ErrTxInvariant
			}
		}
		history := p.History
		if g := p.ResolutionGrant; g != nil {
			if !p.Resolved || g.Database != p.Database || g.History == p.History || g.Revision <= a.Revision || g.Epoch <= a.OwnershipEpoch {
				return engine.ErrTxInvariant
			}
			// A vote counts only once every pinned candidate received it, so
			// the first successor after it is one of them.
			if p.PrepareToken != "" && g.Epoch == a.OwnershipEpoch+1 && !slices.ContainsFunc(a.Candidates, func(m jlite.PromotionCandidate) bool { return m.Node == g.Node && m.Identity == g.Identity }) {
				return engine.ErrTxInvariant
			}
			history = g.History
		}
		if p.ResolutionToken != "" {
			pos, err := engine.DecodeToken(p.ResolutionToken)
			if err != nil || !p.Resolved || pos.HistoryID != history {
				return engine.ErrTxInvariant
			}
		}
		if d.Decision == txCommit && p.PrepareToken == "" || d.Complete && !p.Resolved || p.Resolved && (d.Decision == "" || p.PrepareToken != "" && p.ResolutionToken == "" && p.ResolutionGrant == nil) {
			return engine.ErrTxInvariant
		}
	}
	return nil
}

// On a lost publish reply, only an exact authoritative readback can establish
// success. Never retry a transition against a newer revision automatically.
func (t *txSite) append(ctx context.Context, d txRecord) (txRecord, error) {
	if err := t.validate(d); err != nil {
		return txRecord{}, err
	}
	if err := t.transition(ctx, d); err != nil {
		return txRecord{}, err
	}
	if _, err := t.log(ctx); err != nil {
		return txRecord{}, err
	}
	data, err := json.Marshal(d)
	if err != nil || len(data) > txMaxBytes {
		return txRecord{}, jlite.ErrInvalidRequest
	}
	js, err := t.r.controlBroker(ctx)
	if err != nil {
		return txRecord{}, err
	}
	// The stream accepts one record after d.revision, so sending it again is
	// safe: if only the reply was lost, the stream refuses the second and the
	// readback finds the first.
	ack, send := transfer.Resend(ctx, func(ctx context.Context) (*jetstream.PubAck, error) {
		return js.Publish(ctx, txPrefix+d.key(), data, jetstream.WithExpectStream(txStream), jetstream.WithExpectLastSequencePerSubject(d.revision), jetstream.WithRetryAttempts(0))
	})
	current, err := t.read(ctx, d.key())
	if err != nil {
		return txRecord{}, errors.Join(send, err)
	}
	if current.revision <= d.revision || ack != nil && ack.Sequence != current.revision {
		return current, errTxConflict
	}
	d.revision = current.revision
	if !reflect.DeepEqual(d, current) {
		return current, errors.Join(errTxConflict, send)
	}
	return current, nil
}

func newXID() zova.PreparedXID { return zova.PreparedXID(jlite.RandomTransactionID()) }

// Validate changes against the exact predecessor as well as using the broker
// CAS. A takeover can change authority only. A decision is never rewritten.
func (t *txSite) transition(ctx context.Context, d txRecord) error {
	mine := d.Coordinator == t.r.cfg.NodeID && d.Session == t.session
	if d.revision == 0 {
		return checkNewRecord(d, mine)
	}
	old, err := t.read(ctx, d.key())
	if err != nil {
		return err
	}
	if old.revision != d.revision {
		return errTxConflict
	}
	if old.Complete || len(old.Parts) != len(d.Parts) {
		return engine.ErrTxInvariant
	}
	if old.Session != d.Session || old.Coordinator != d.Coordinator {
		old.Coordinator, old.Session = d.Coordinator, d.Session
		if !mine || !reflect.DeepEqual(old, d) {
			return errTxConflict
		}
		return nil
	}
	if old.Decision != d.Decision {
		if old.Decision != "" || !mine || d.Complete || !reflect.DeepEqual(old.Parts, d.Parts) {
			return engine.ErrTxInvariant
		}
		return nil
	}
	if d.Complete {
		if !mine || d.Decision == "" {
			return engine.ErrTxInvariant
		}
		for i := range old.Parts {
			old.Parts[i].Mutations = nil
		}
		if !reflect.DeepEqual(old.Parts, d.Parts) {
			return engine.ErrTxInvariant
		}
		return nil
	}
	changes := 0
	for i, a := range old.Parts {
		b := d.Parts[i]
		if reflect.DeepEqual(a, b) {
			continue
		}
		changes++
		if err := t.checkPartChange(ctx, d, a, b); err != nil {
			return err
		}
	}
	if changes != 1 {
		return engine.ErrTxInvariant
	}
	return nil
}

// checkNewRecord admits a first record only from its coordinator, undecided
// and with no participant progress.
func checkNewRecord(d txRecord, mine bool) error {
	if !mine || d.Complete || d.Decision != "" {
		return engine.ErrTxInvariant
	}
	for _, p := range d.Parts {
		if p.Rejected || p.Resolved || p.PrepareToken != "" || p.ResolutionToken != "" || p.Database != "" || p.History != "" {
			return engine.ErrTxInvariant
		}
	}
	return nil
}

// checkPartChange admits the change of one participant from a to b in d: its
// vote before the decision, or its resolution after it. Only the part's owner
// may record it, or a later owner of its namespace under the active grant,
// and nothing else of the part may change.
func (t *txSite) checkPartChange(ctx context.Context, d txRecord, a, b txPart) error {
	owner, identity := a.Placement.Owner, a.Placement.OwnerIdentity
	if g := b.ResolutionGrant; g != nil {
		active, err := t.r.Placement(ctx, a.Placement.Namespace)
		if err != nil {
			return err
		}
		if active.Grant == nil || *active.Grant != *g {
			// Another node took over since the caller read its placement.
			return errTxConflict
		}
		// Only a deleted namespace has no cut that covers the resolution.
		if b.PrepareToken != "" && b.ResolutionToken == "" && !active.Deleted {
			return engine.ErrTxInvariant
		}
		if ref := transferOf(active, d.key()); ref != nil && ref.Stream != t.created {
			return engine.ErrTxInvariant
		}
		owner, identity = g.Node, g.Identity
	}
	if owner != t.r.cfg.NodeID || identity != t.r.controller.identity || a.Resolved ||
		!reflect.DeepEqual(a.Placement, b.Placement) || !reflect.DeepEqual(a.Mutations, b.Mutations) ||
		a.Database != "" && (a.Database != b.Database || a.History != b.History) {
		return engine.ErrTxInvariant
	}
	if d.Decision == "" {
		if a.Rejected || a.PrepareToken != "" || !b.Rejected && b.PrepareToken == "" {
			return engine.ErrTxInvariant
		}
	} else if !b.Resolved || b.Rejected != a.Rejected || a.PrepareToken != b.PrepareToken {
		return engine.ErrTxInvariant
	}
	return nil
}
