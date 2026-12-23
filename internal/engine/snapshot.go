package engine

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

// Marks identify the state that reads of a namespace's members saw. While
// they are equal, the same reads return the same results: every mutation
// advances the sequence of each member it changes, a schema or store change
// stores a new schema version, and a restore creates a new database.
type Marks struct {
	Database string `json:"database"`
	// Schema is a digest of the stored schema.
	Schema  string       `json:"schema"`
	Members []MemberMark `json:"members"`
}

// MemberMark is the request ledger position of one member; the zero
// StoreSpec is main.
type MemberMark struct {
	Member   jlite.StoreSpec `json:"member"`
	Sequence uint64          `json:"sequence"`
}

// Equal reports whether m and o mark the same state.
func (m Marks) Equal(o Marks) bool {
	return m.Database == o.Database && m.Schema == o.Schema && slices.Equal(m.Members, o.Members)
}

// Stores returns the members marked.
func (m Marks) Stores() []jlite.StoreSpec {
	out := make([]jlite.StoreSpec, len(m.Members))
	for i, mark := range m.Members {
		out[i] = mark.Member
	}
	return out
}

// Snapshot is what several reads of one namespace saw at one commit.
type Snapshot struct {
	Results []jlite.ReadResult
	Marks   Marks
	// Token covers every commit the reads saw. It is empty without
	// replication.
	Token string
}

// inRead runs fn in one read transaction with the state and schema it holds.
// known is the schema the caller last saw.
func inRead(db *zova.DB, known NamespaceSchema, fn func(WriterState, NamespaceSchema) error) (err error) {
	if err = db.Begin(); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Rollback()) }()
	state, err := ReadState(db)
	if err != nil {
		return err
	}
	if state.Schema != known.raw {
		if known, err = ParseSchema(state.Schema); err != nil {
			return err
		}
	}
	return fn(state, known)
}

// readMarks marks members inside a read transaction. A store the namespace
// lacks has no mark.
func readMarks(db *zova.DB, state WriterState, s NamespaceSchema, members []jlite.StoreSpec) (Marks, error) {
	m := Marks{Database: state.DatabaseID, Schema: fmt.Sprintf("%x", sha256.Sum256([]byte(state.Schema)))}
	for _, st := range members {
		sequence := state.Sequence
		if st.Role != "" {
			if !slices.Contains(s.Stores, st) {
				continue
			}
			var err error
			if sequence, err = MemberSequence(db, st); err != nil {
				return m, err
			}
		}
		m.Members = append(m.Members, MemberMark{Member: st, Sequence: sequence})
	}
	return m, nil
}

// Marks marks members as they are now.
func (w *Writer) Marks(members []jlite.StoreSpec) (m Marks, err error) {
	err = w.read(func(db *zova.DB) error {
		return inRead(db, w.LiveSchema(), func(state WriterState, s NamespaceSchema) (err error) {
			m, err = readMarks(db, state, s, members)
			return err
		})
	})
	return m, err
}

// Snapshot serves reads of one or more members at one commit, each checked
// as Get checks it. It never waits for the batch writer.
func (w *Writer) Snapshot(reads []jlite.ReadRequest) (out Snapshot, err error) {
	var members []jlite.StoreSpec
	for _, r := range reads {
		if r.Namespace != w.namespace {
			return out, jlite.ErrUnknownNamespace
		}
		if err = w.cfg.ValidateRead(r); err != nil {
			return out, err
		}
		if st := ReadMember(r); !slices.Contains(members, st) {
			members = append(members, st)
		}
	}
	err = w.read(func(db *zova.DB) error {
		for _, r := range reads {
			if err := reached(db, r.CommitToken); err != nil {
				return err
			}
		}
		err := inRead(db, w.LiveSchema(), func(state WriterState, s NamespaceSchema) (err error) {
			if out.Marks, err = readMarks(db, state, s, members); err != nil {
				return err
			}
			for _, r := range reads {
				result, err := readMember(db, s, r, w.cfg.Limits)
				if err != nil {
					return err
				}
				if result.AppliedSequence < r.MinSequence {
					return jlite.ErrNotApplied
				}
				out.Results = append(out.Results, result)
			}
			return nil
		})
		if err != nil || !w.managed {
			return err
		}
		// Zova has no token inside a transaction. This later one covers
		// the snapshot.
		token, err := db.CommitToken()
		if err != nil {
			return TokenError(err)
		}
		out.Token = base64.RawURLEncoding.EncodeToString(token[:])
		return nil
	})
	return out, err
}

// reached fails with ErrNotApplied before the commit that token names is in
// db. An empty token names none.
func reached(db *zova.DB, token string) error {
	if token == "" {
		return nil
	}
	target, err := DecodeToken(token)
	if err != nil {
		return err
	}
	current, err := db.CommitToken()
	if err != nil {
		return TokenError(err)
	}
	pos, err := current.Position()
	if err != nil {
		return err
	}
	if pos.HistoryID != target.HistoryID {
		return jlite.ErrObsoleteHistory
	}
	if pos.K < target.K {
		return jlite.ErrNotApplied
	}
	return nil
}
