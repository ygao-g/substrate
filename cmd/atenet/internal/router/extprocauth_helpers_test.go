// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package router

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
	"go.ate.dev/substrate/internal/atenet"
)

// stubIngressHandler allows every ingress request without a header change.
type stubIngressHandler struct{}

func (stubIngressHandler) Direction() extproc.Direction { return extproc.DirectionIngress }

func (stubIngressHandler) HandleRequestHeaders(context.Context, *extproc.RequestMetadata) (extproc.Result, error) {
	return extproc.Result{Response: &extprocv3.HeadersResponse{Response: &extprocv3.CommonResponse{}}}, nil
}

// callExtproc opens an ext_proc stream to addr with creds, sends one request
// headers message and waits for its answer. It returns the first error.
func callExtproc(t *testing.T, addr string, creds credentials.TransportCredentials) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		t.Fatalf("grpc.NewClient(%q) = %v", addr, err)
	}
	defer conn.Close()
	stream, err := extprocv3.NewExternalProcessorClient(conn).Process(ctx)
	if err != nil {
		return err
	}
	err = stream.Send(&extprocv3.ProcessingRequest{Request: &extprocv3.ProcessingRequest_RequestHeaders{
		RequestHeaders: &extprocv3.HttpHeaders{Headers: &corev3.HeaderMap{Headers: []*corev3.HeaderValue{
			{Key: atenet.TargetActorHeader, RawValue: []byte("space/actor")},
		}}},
	}})
	if err != nil {
		return err
	}
	resp, err := stream.Recv()
	if err != nil {
		return err
	}
	if resp.GetRequestHeaders() == nil {
		return fmt.Errorf("ext_proc answered %T, want a request headers response", resp.GetResponse())
	}
	return nil
}

// testCA is a certificate authority that signs as the podidentity signer
// does: a leaf has one SPIFFE URI SAN and no DNS name.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newTestCA(t *testing.T, commonName string) testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generating CA key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("creating CA certificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parsing CA certificate: %v", err)
	}
	return testCA{cert: cert, key: key}
}

func (ca testCA) pool() *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	return pool
}

// leaf issues a certificate for spiffeID.
func (ca testCA) leaf(t *testing.T, spiffeID string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generating leaf key: %v", err)
	}
	uri, err := url.Parse(spiffeID)
	if err != nil {
		t.Fatalf("parsing %q: %v", spiffeID, err)
	}
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	if err != nil {
		t.Fatalf("generating serial: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: serial,
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		URIs:         []*url.URL{uri},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("creating leaf certificate: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// writeBundle writes a credential bundle for spiffeID to dir/name: the key,
// then the certificate.
func (ca testCA) writeBundle(t *testing.T, dir, name, spiffeID string) string {
	t.Helper()
	leaf := ca.leaf(t, spiffeID)
	keyDER, err := x509.MarshalPKCS8PrivateKey(leaf.PrivateKey)
	if err != nil {
		t.Fatalf("marshaling key: %v", err)
	}
	bundle := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	bundle = append(bundle, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf.Certificate[0]})...)
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, bundle, 0o600); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	return path
}

// writeTestPool writes the certificates of cas to dir/name as a trust bundle.
func writeTestPool(t *testing.T, dir, name string, cas ...testCA) string {
	t.Helper()
	var bundle []byte
	for _, ca := range cas {
		bundle = append(bundle, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.cert.Raw})...)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, bundle, 0o600); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	return path
}

// clientCreds returns client credentials that present a certificate of ca for
// clientID, or none if clientID is empty, to a server that ca signed.
func (ca testCA) clientCreds(t *testing.T, clientID, serverID string) credentials.TransportCredentials {
	t.Helper()
	return ca.clientCredsTrusting(t, clientID, ca, serverID)
}

// clientCredsTrusting is clientCreds for a server that serverCA signed. The
// client checks the server as a gateway must: the certificate has no DNS name,
// so it verifies the chain and the SPIFFE ID itself.
func (ca testCA) clientCredsTrusting(t *testing.T, clientID string, serverCA testCA, serverID string) credentials.TransportCredentials {
	t.Helper()
	return credentials.NewTLS(ca.clientTLSConfig(t, clientID, serverCA, serverID))
}

// clientCredsPresenting is clientCredsTrusting for a client that sends its
// certificate whatever CAs the server names. The Go client otherwise sends
// none when the server's CA list lacks the issuer.
func (ca testCA) clientCredsPresenting(t *testing.T, clientID string, serverCA testCA, serverID string) credentials.TransportCredentials {
	t.Helper()
	cfg := ca.clientTLSConfig(t, clientID, serverCA, serverID)
	leaf := cfg.Certificates[0]
	cfg.Certificates = nil
	cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		return &leaf, nil
	}
	return credentials.NewTLS(cfg)
}

// clientTLSConfig is the TLS config of clientCredsTrusting.
func (ca testCA) clientTLSConfig(t *testing.T, clientID string, serverCA testCA, serverID string) *tls.Config {
	t.Helper()
	roots := serverCA.pool()
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true, //nolint:gosec // VerifyConnection checks the chain and the SPIFFE ID.
		VerifyConnection: func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return fmt.Errorf("server presented no certificate")
			}
			leaf := cs.PeerCertificates[0]
			if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots}); err != nil {
				return err
			}
			for _, u := range leaf.URIs {
				if u.String() == serverID {
					return nil
				}
			}
			return fmt.Errorf("server URI SANs %v do not include %q", leaf.URIs, serverID)
		},
	}
	if clientID != "" {
		cfg.Certificates = []tls.Certificate{ca.leaf(t, clientID)}
	}
	return cfg
}
