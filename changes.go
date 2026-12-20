package jlite

import (
	"encoding/json"
	"errors"
	"time"
)

// ErrChangesUnavailable reports that the change stream was not provisioned.
var ErrChangesUnavailable = errors.New("change stream is not provisioned")

// ChangeEntry is one changed key with its state as of the batch snapshot.
// Keyed records use Key and Value; table rows use PrimaryKey and Row, with
// cells encoded as in Mutation.Row. A deleted entry carries only the key.
type ChangeEntry struct {
	Revision   int64                      `json:"revision"`
	Deleted    bool                       `json:"deleted,omitempty"`
	Key        string                     `json:"key,omitempty"`
	Value      []byte                     `json:"value,omitempty"`
	PrimaryKey map[string]json.RawMessage `json:"primary_key,omitempty"`
	Row        map[string]json.RawMessage `json:"row,omitempty"`
}

// ChangeBatch is one page of net changes read in one snapshot of the owner,
// published only after that snapshot was confirmed. It holds every change
// after the previous batch through Revision; a key appears once, at its
// latest change. Reset asks the subscriber to discard state derived from
// earlier batches, read the table again, then apply this batch and later
// ones. Applying batches over a newer read converges.
type ChangeBatch struct {
	Namespace      string        `json:"namespace"`
	Table          string        `json:"table,omitempty"`
	Incarnation    int64         `json:"incarnation"`
	Reset          bool          `json:"reset,omitempty"`
	Revision       int64         `json:"revision"`
	Head           int64         `json:"head"`
	Entries        []ChangeEntry `json:"entries,omitempty"`
	OwnershipEpoch uint64        `json:"ownership_epoch"`
	CommitToken    string        `json:"commit_token,omitempty"`
	// Previous is the stream sequence of the batch before this one.
	Previous uint64 `json:"previous"`
	// Cursor resumes the owner's native read after this batch.
	Cursor []byte `json:"cursor,omitempty"`
	// Sequence is the batch's stream sequence, set on delivery.
	Sequence uint64 `json:"-"`
}

// TrackingProgress reports one tracked table on its owner.
type TrackingProgress struct {
	Table       string
	Incarnation int64
	Head        int64
	// Published is the revision covered by the last published batch.
	Published int64
	// Acknowledged is the native consumer's revision; history after it is retained.
	Acknowledged     int64
	RowsRetained     int64
	BytesRetained    int64
	RowsReclaimable  int64
	BytesReclaimable int64
	Expired          string `json:",omitempty"`
	LastError        string `json:",omitempty"`
}

// ChangeStreamOptions bound the change stream. The oldest batches are
// discarded first; a subscriber that misses one receives a reset.
type ChangeStreamOptions struct {
	MaxBytes int64
	MaxAge   time.Duration
}
