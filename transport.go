package jlite

import (
	"crypto/tls"
	"errors"
	"net"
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

// Loopback reports whether host is this machine only, by address or as
// localhost. Connections to anywhere else need TLS.
func Loopback(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || ip != nil && ip.IsLoopback()
}

var ErrTransferAuth = errors.New("transfer requires authenticated NATS")
