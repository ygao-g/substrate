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
	"os"
	"strings"
	"testing"
)

func TestExtprocFilesCheck(t *testing.T) {
	t.Parallel()
	ca := newTestCA(t, "podidentity")
	tests := []struct {
		name string
		// breakFiles changes the files after the check has passed once.
		breakFiles func(t *testing.T, bundle, clientCA string)
		wantErr    string // substring; empty means the check still passes
	}{
		{
			name:       "both files load",
			breakFiles: func(*testing.T, string, string) {},
		},
		{
			name: "client CA file removed",
			breakFiles: func(t *testing.T, _, clientCA string) {
				if err := os.Remove(clientCA); err != nil {
					t.Fatalf("removing the client CA file: %v", err)
				}
			},
			wantErr: "loading --extproc-client-ca-file",
		},
		{
			name: "credential bundle replaced by an empty file",
			breakFiles: func(t *testing.T, bundle, _ string) {
				if err := os.WriteFile(bundle, nil, 0o600); err != nil {
					t.Fatalf("emptying the credential bundle: %v", err)
				}
			},
			wantErr: "loading --extproc-credential-bundle",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			bundle := ca.writeBundle(t, dir, "server.pem", testExtprocServerID)
			clientCA := writeTestPool(t, dir, "client-ca.pem", ca)
			check := extprocFilesCheck(extprocAuthConfig{CredentialBundle: bundle, ClientCAFile: clientCA})
			if err := check(context.Background()); err != nil {
				t.Fatalf("check with both files = %v, want no error", err)
			}

			tc.breakFiles(t, bundle, clientCA)
			err := check(context.Background())
			if tc.wantErr == "" {
				if err != nil {
					t.Errorf("check = %v, want no error", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("check = %v, want an error that contains %q", err, tc.wantErr)
			}
		})
	}
}
