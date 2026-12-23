package jlite

import (
	"errors"
)

var (
	ErrOwnershipEpoch    = errors.New("stale or invalid ownership grant")
	ErrStaticPlacement   = errors.New("managed placement requires cluster_id")
	ErrPlacementConflict = errors.New("assignment revision changed")
	ErrUnregistered      = errors.New("standby has not registered")
)

// Placement.Revision is the JetStream subject's last stream sequence. It
// orders placement changes independently of the owner's grant. The seed
// owner's epoch is its immutable registration sequence in this stream; a
// successor's comes from its Grant.
type Placement struct {
	Assignment
	Grant      *SuccessorGrant      `json:"grant,omitempty"`
	Candidates []PromotionCandidate `json:"candidates,omitempty"`
	FenceToken string               `json:"fence_token,omitempty"`
	Successor  string               `json:"successor,omitempty"`
	Prepared   []PreparedTransfer   `json:"prepared,omitempty"`
	Revision   uint64               `json:"revision,omitempty"`
	// Revoked is the authority record that ended the owner's grant
	// without its cooperation. FenceToken is then the confirmed cut, and is
	// empty when nothing was confirmed.
	Revoked uint64 `json:"revoked,omitempty"`
	// Deleted ends the namespace for good. Its record stays, so that the
	// name cannot be used again.
	Deleted        bool   `json:"deleted,omitempty"`
	OwnerIdentity  string `json:"owner_identity"`
	OwnershipEpoch uint64 `json:"ownership_epoch"`
}
