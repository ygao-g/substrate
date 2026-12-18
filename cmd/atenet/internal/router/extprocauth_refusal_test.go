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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

// A handshake that fails is reported unless the peer left. A failure to load
// one of the server's own files is reported as an extprocFileError.
func TestExtprocServerCredsReport(t *testing.T) {
	t.Parallel()
	ca := newTestCA(t, "podidentity")
	tlsClient := func(t *testing.T, conn net.Conn) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		creds := ca.clientCreds(t, testPEPID, testExtprocServerID)
		if _, _, err := creds.ClientHandshake(ctx, "", conn); err == nil {
			t.Error("client handshake succeeded, want the server to refuse it")
		}
	}

	tests := []struct {
		name string
		// breakFiles changes the server's files after the credentials are
		// built.
		breakFiles func(t *testing.T, bundle, clientCA string)
		peer       func(t *testing.T, conn net.Conn)
		// wantReason is a substring of the reported cause. Empty means that
		// nothing is reported.
		wantReason  string
		wantFileErr bool
	}{
		{
			name: "peer closes at once",
			peer: func(*testing.T, net.Conn) {},
		},
		{
			name: "peer resets at once",
			peer: func(t *testing.T, conn net.Conn) {
				if err := conn.(*net.TCPConn).SetLinger(0); err != nil {
					t.Errorf("SetLinger(0) = %v", err)
				}
			},
		},
		{
			name: "peer closes within the ClientHello",
			peer: func(t *testing.T, conn net.Conn) {
				// The header of a handshake record that announces 256 bytes.
				if _, err := conn.Write([]byte{0x16, 0x03, 0x01, 0x01, 0x00}); err != nil {
					t.Errorf("writing a record header: %v", err)
				}
			},
		},
		{
			name: "plain text peer",
			peer: func(t *testing.T, conn net.Conn) {
				if _, err := conn.Write([]byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")); err != nil {
					t.Errorf("writing the HTTP/2 preface: %v", err)
				}
			},
			wantReason: "first record does not look like a TLS handshake",
		},
		{
			name: "client CA file removed",
			breakFiles: func(t *testing.T, _, clientCA string) {
				if err := os.Remove(clientCA); err != nil {
					t.Fatalf("removing the client CA file: %v", err)
				}
			},
			peer:        tlsClient,
			wantReason:  "loading --extproc-client-ca-file",
			wantFileErr: true,
		},
		{
			name: "credential bundle replaced by an empty file",
			breakFiles: func(t *testing.T, bundle, _ string) {
				if err := os.WriteFile(bundle, nil, 0o600); err != nil {
					t.Fatalf("emptying the credential bundle: %v", err)
				}
			},
			peer:        tlsClient,
			wantReason:  "loading --extproc-credential-bundle",
			wantFileErr: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			bundle := ca.writeBundle(t, dir, "server.pem", testExtprocServerID)
			clientCA := writeTestPool(t, dir, "client-ca.pem", ca)
			var got []error
			creds, err := newExtprocServerCreds(
				extprocAuthConfig{CredentialBundle: bundle, ClientCAFile: clientCA, AllowedSPIFFEIDs: []string{testPEPID}},
				func(_ net.Addr, err error) { got = append(got, err) },
			)
			if err != nil {
				t.Fatalf("newExtprocServerCreds() = %v", err)
			}
			if tc.breakFiles != nil {
				tc.breakFiles(t, bundle, clientCA)
			}

			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listening: %v", err)
			}
			defer lis.Close()
			client, err := net.Dial("tcp", lis.Addr().String())
			if err != nil {
				t.Fatalf("dialing: %v", err)
			}
			server, err := lis.Accept()
			if err != nil {
				t.Fatalf("accepting: %v", err)
			}
			defer server.Close()
			peerDone := make(chan struct{})
			go func() {
				defer close(peerDone)
				defer client.Close()
				tc.peer(t, client)
			}()

			// ServerHandshake calls the function before it returns.
			if _, _, err := creds.ServerHandshake(server); err == nil {
				t.Error("ServerHandshake() succeeded, want an error")
			}
			<-peerDone

			if tc.wantReason == "" {
				if len(got) != 0 {
					t.Errorf("reported %v, want no report for a peer that left", got)
				}
				return
			}
			if len(got) != 1 || !strings.Contains(got[0].Error(), tc.wantReason) {
				t.Fatalf("reported %v, want one error that contains %q", got, tc.wantReason)
			}
			var fileErr *extprocFileError
			if gotFileErr := errors.As(got[0], &fileErr); gotFileErr != tc.wantFileErr {
				t.Errorf("reported %v, an extprocFileError: %v, want %v", got[0], gotFileErr, tc.wantFileErr)
			}
		})
	}
}

func TestRefusalLogger(t *testing.T) {
	t.Parallel()
	peer := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 4242}
	callerErr := errors.New("tls: client didn't provide a certificate")
	fileErr := &extprocFileError{err: errors.New("loading --extproc-client-ca-file: no such file")}
	const (
		callerLine = "WARN Refused ext_proc caller"
		fileLine   = "ERROR Failed to load ext_proc TLS files, so the server refuses every caller"
	)

	tests := []struct {
		name string
		// errs are the refusals, all within one interval.
		errs []error
		want []string // level and message of each line
	}{
		{
			name: "one refused caller",
			errs: []error{callerErr},
			want: []string{callerLine},
		},
		{
			name: "many refused callers give one line",
			errs: slices.Repeat([]error{callerErr}, 100),
			want: []string{callerLine},
		},
		{
			name: "a failed file load is an error of the server",
			errs: slices.Repeat([]error{fileErr}, 100),
			want: []string{fileLine},
		},
		{
			name: "refused callers do not hide a failed file load",
			errs: slices.Concat(slices.Repeat([]error{callerErr}, 100), []error{fileErr, callerErr, fileErr}),
			want: []string{callerLine, fileLine},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var logs bytes.Buffer
			l := newRefusalLogger(slog.New(slog.NewJSONHandler(&logs, nil)), time.Hour)
			for _, err := range tc.errs {
				l.refused(context.Background(), peer, err)
			}

			var got []string
			dec := json.NewDecoder(&logs)
			for dec.More() {
				var line struct {
					Level string `json:"level"`
					Msg   string `json:"msg"`
				}
				if err := dec.Decode(&line); err != nil {
					t.Fatalf("decoding a log line: %v", err)
				}
				got = append(got, line.Level+" "+line.Msg)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("log lines = %q, want %q", got, tc.want)
			}
		})
	}
}
