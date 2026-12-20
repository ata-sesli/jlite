package jlite

import (
	"errors"
	"math"
)

// ProtocolVersion identifies opaque native transfers and the controller format.
const ProtocolVersion = 3

const OwnershipEpoch = 1

// MaxSequence bounds the stream sequences, revisions and positions jlite
// accepts: the largest that SQLite stores as an integer.
const MaxSequence = math.MaxInt64

var (
	ErrUnsupportedVersion = errors.New("unsupported protocol version")
	ErrSequenceGap        = errors.New("noncontiguous transfer sequence")
	ErrStreamPolicy       = errors.New("incompatible stream policy")
	ErrStreamIdentity     = errors.New("stream identity or retained history mismatch")
)
