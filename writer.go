package jlite

import (
	"errors"
)

var (
	ErrSequenceExhausted = errors.New("namespace sequence exhausted")
	ErrWriterClosed      = errors.New("writer is closed")
	ErrWriterFailed      = errors.New("writer failed; close and reopen before retrying")
	ErrWriterBusy        = errors.New("database already has a writer")
	ErrAdmissionFull     = errors.New("writer admission capacity exhausted")
	ErrIdentityMismatch  = errors.New("database identity or state does not match")
)

// WriterOptions bounds admitted work, including in-flight batches.
type WriterOptions struct {
	MaxPendingOperations int
	MaxPendingBytes      int
}

// DefaultWriterOptions returns explicit bounded capacities.
func DefaultWriterOptions() WriterOptions {
	return WriterOptions{MaxPendingOperations: 1024, MaxPendingBytes: 4 << 20}
}
