package jlite

import (
	"crypto/tls"
	"errors"
	"time"
)

type SubjectPermissions struct {
	Publish, Subscribe []string
	InboxPrefix        string
}

type ConnectionOptions struct {
	URL, Username, Password string
	RequestTimeout          time.Duration
	TLSConfig               *tls.Config
}

var ErrTransferAuth = errors.New("transfer requires authenticated NATS")
