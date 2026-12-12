package jlite

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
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

func validateConnectionOptions(o ConnectionOptions) error {
	u, e := url.Parse(o.URL)
	if e != nil || u.Hostname() == "" || u.User != nil || o.Username == "" || o.Password == "" || o.RequestTimeout <= 0 {
		return ErrInvalidConfig
	}
	ip := net.ParseIP(u.Hostname())
	loopback := u.Hostname() == "localhost" || ip != nil && ip.IsLoopback()
	if u.Scheme != "tls" && (u.Scheme != "nats" || (!loopback && o.TLSConfig == nil)) {
		return fmt.Errorf("%w: TLS required outside loopback", ErrInvalidConfig)
	}
	return nil
}

func (id transferID) connect(c Config, o ConnectionOptions) (*nats.Conn, jetstream.JetStream, error) {
	if err := validateConnectionOptions(o); err != nil {
		return nil, nil, err
	}
	permissions, err := id.permissions(c)
	if err != nil {
		return nil, nil, err
	}
	return connectBroker(o, permissions.InboxPrefix)
}
func connectBroker(o ConnectionOptions, inbox string) (*nats.Conn, jetstream.JetStream, error) {
	options := []nats.Option{nats.UserInfo(o.Username, o.Password), nats.CustomInboxPrefix(inbox), nats.Timeout(o.RequestTimeout), nats.NoReconnect(), nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {})}
	if o.TLSConfig != nil {
		options = append(options, nats.Secure(o.TLSConfig.Clone()))
	}
	nc, err := nats.Connect(o.URL, options...)
	if err != nil {
		return nil, nil, err
	}
	if !nc.AuthRequired() {
		nc.Close()
		return nil, nil, ErrTransferAuth
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, nil, err
	}
	return nc, js, nil
}
