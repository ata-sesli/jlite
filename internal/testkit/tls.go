package testkit

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"testing"
	"time"
)

// Authority creates a certificate authority and returns a function that
// issues a node's certificate for the name localhost, not for its IP address.
// All results are in PEM form.
func Authority(t *testing.T) func(node string) (cert, key, ca []byte) {
	t.Helper()
	issue := func(c, parent *x509.Certificate, signer *ecdsa.PrivateKey) ([]byte, *x509.Certificate, *ecdsa.PrivateKey) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		Check(t, err)
		c.SerialNumber, c.NotBefore, c.NotAfter = big.NewInt(time.Now().UnixNano()), time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
		if parent == nil {
			parent, signer = c, key
		}
		der, err := x509.CreateCertificate(rand.Reader, c, parent, &key.PublicKey, signer)
		Check(t, err)
		out, err := x509.ParseCertificate(der)
		Check(t, err)
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), out, key
	}
	ca, authority, signer := issue(&x509.Certificate{Subject: pkix.Name{CommonName: "ca"}, IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}, nil, nil)
	return func(node string) ([]byte, []byte, []byte) {
		t.Helper()
		cert, _, key := issue(&x509.Certificate{Subject: pkix.Name{CommonName: node}, DNSNames: []string{"localhost"}, KeyUsage: x509.KeyUsageDigitalSignature,
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}, authority, signer)
		der, err := x509.MarshalPKCS8PrivateKey(key)
		Check(t, err)
		return cert, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), ca
	}
}

// LoopbackAddresses returns a free port of localhost for every node.
func LoopbackAddresses(t *testing.T, nodes ...string) map[string]string {
	t.Helper()
	addresses := map[string]string{}
	for _, node := range nodes {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		Check(t, err)
		defer l.Close()
		addresses[node] = fmt.Sprintf("localhost:%d", l.Addr().(*net.TCPAddr).Port)
	}
	return addresses
}
