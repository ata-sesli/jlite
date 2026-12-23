package jlite

import (
	"errors"
)

// Errors of ownership: authority confirmation, fencing, draining, standby
// removal, promotion and forwarding.
var (
	ErrOwnerRevoked = errors.New("ownership revoked: the commit was not confirmed and is not authoritative")
	ErrUnconfirmed  = errors.New("local commit not confirmed: authoritative outcome unknown")
	ErrOwnerFenced  = errors.New("owner fenced, namespace offline")
	// ErrNamespaceDeleted means the namespace was deleted for good. Its name
	// cannot be used again.
	ErrNamespaceDeleted = errors.New("namespace deleted")
	ErrDrainRequired    = errors.New("drain the node or the namespace before fencing")
	ErrDraining         = errors.New("node is draining")
	ErrStandbyBehind    = errors.New("standby has not confirmed application through the owner cut")
	ErrCandidate        = errors.New("withdraw standby nomination before removal")
	ErrNotPromotable    = errors.New("namespace has no revoked owner cut to promote from")
	// ErrOwnerUnreachable means a forwarded request was not delivered to the
	// namespace owner, so it did not execute there.
	ErrOwnerUnreachable = errors.New("namespace owner is unreachable")
)

// PromotionCandidate records historical evidence only. Neither nomination
// nor an applied token proves that promotion is safe.
type PromotionCandidate struct {
	Node         string `json:"node"`
	Identity     string `json:"identity"`
	AppliedToken string `json:"applied_token"`
}

// SuccessorGrant binds a successor placement to its predecessor's terminal
// record. Revision is that record's revision and Cut its final confirmed
// position; History is the successor's new history.
type SuccessorGrant struct {
	Revision, Epoch                   uint64
	Node, Identity, Database, History string
	Source, Cut                       string
}

// PreparedTransfer hands a prepared transaction across an ownership
// transfer. It carries a lookup key and the exact pre-fence assignment
// revision, and deliberately no commit/abort instruction. Members names the
// members the transaction holds; the zero StoreSpec is main. No two
// transfers of a namespace share one.
type PreparedTransfer struct {
	Key, Stream string
	Revision    uint64
	Members     []StoreSpec `json:"members"`
}
