package transfer

import (
	"crypto/sha256"
	"fmt"
	"strings"

	"github.com/nats-io/nats.go/jetstream"
	"jlite"
)

func (id ID) AckSubject(node string) string {
	return fmt.Sprintf("jlite.v%d.ack.%s.%s.%s", jlite.ProtocolVersion, id.Namespace, id.History, node)
}

func (id ID) AckStream() string {
	return fmt.Sprintf("JLITEV%d_ACK_%x", jlite.ProtocolVersion, sha256.Sum256([]byte(id.AckSubject("*"))))
}

// Replication streams Republish the headers of every stored message under
// this prefix. The owner and standbys wake on it instead of polling.
func NotifySubject(subject string) string { return "_JLITE_NOTIFY." + subject }

// A wildcard source keeps its token: the acknowledging node.
func Republish(subject string) *jetstream.RePublish {
	destination := NotifySubject(strings.Replace(subject, "*", "{{wildcard(1)}}", 1))
	return &jetstream.RePublish{Source: subject, Destination: destination, HeadersOnly: true}
}
