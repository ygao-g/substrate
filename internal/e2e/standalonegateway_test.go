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

package e2e

import (
	"slices"
	"strings"
	"testing"
)

// TestRenderStandaloneExtproc renders the server from the fixture of the
// checkout, so a change of the fixture that the helper cannot follow fails here.
func TestRenderStandaloneExtproc(t *testing.T) {
	t.Parallel()
	manifest := string(readRepoFile(t, standaloneExtprocManifest))
	server := StandaloneExtproc{Namespace: "ns", Name: "extproc", ServiceAccount: "sa", AllowedCallerIDs: []string{"spiffe://cluster.local/ns/ns/sa/a", "spiffe://cluster.local/ns/ns/sa/b"}}

	tests := []struct {
		name string
		// change returns the manifest of the row. Nil keeps the fixture.
		change func(manifest string) string
		// server is the server of the row. Nil keeps server.
		server *StandaloneExtproc
		// wantErr is a part of the error. Empty wants the objects.
		wantErr string
	}{
		{name: "the server has its names, its image and its arguments"},
		{
			name:    "no allowed caller is refused",
			server:  &StandaloneExtproc{Namespace: "ns", Name: "extproc", ServiceAccount: "sa"},
			wantErr: "no allowed caller ID",
		},
		{
			name:    "a missing placeholder is refused",
			change:  func(manifest string) string { return strings.ReplaceAll(manifest, "${ALLOWED_CALLER_IDS}", "x") },
			wantErr: "no placeholder ${ALLOWED_CALLER_IDS}",
		},
		{
			name: "an unknown placeholder is refused",
			change: func(manifest string) string {
				return strings.Replace(manifest, "replicas: 1", "replicas: ${REPLICAS}", 1)
			},
			wantErr: "unknown placeholder ${REPLICAS}",
		},
		{
			name:    "an unknown kind is refused",
			change:  func(manifest string) string { return manifest + "---\napiVersion: v1\nkind: Secret\n" },
			wantErr: `unknown kind "Secret"`,
		},
		{
			name:    "an unknown field is refused",
			change:  func(manifest string) string { return strings.Replace(manifest, "  replicas: 1", "  replica: 1", 1) },
			wantErr: "while decoding the Deployment",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m, s := manifest, server
			if tc.change != nil {
				m = tc.change(manifest)
			}
			if tc.server != nil {
				s = *tc.server
			}
			service, deployment, err := renderStandaloneExtproc([]byte(m), s, "atenet:1", "dns:///api.ate-system.svc:443")
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("renderStandaloneExtproc() error = %v, want an error with %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("renderStandaloneExtproc() error = %v", err)
			}
			if service.Namespace != "ns" || service.Name != "extproc" || service.Spec.Selector["app"] != "extproc" {
				t.Errorf("Service = %s/%s with the selector %v, want ns/extproc with app=extproc", service.Namespace, service.Name, service.Spec.Selector)
			}
			pod := deployment.Spec.Template.Spec
			if deployment.Namespace != "ns" || deployment.Name != "extproc" || pod.ServiceAccountName != "sa" {
				t.Errorf("Deployment = %s/%s as %q, want ns/extproc as sa", deployment.Namespace, deployment.Name, pod.ServiceAccountName)
			}
			if got := len(pod.Containers); got != 1 {
				t.Fatalf("the server Pod has %d containers, want 1: a standalone server has no proxy", got)
			}
			container := pod.Containers[0]
			if container.Image != "atenet:1" {
				t.Errorf("image = %q, want atenet:1", container.Image)
			}
			for _, want := range []string{
				"--dataplane=standalone",
				"--namespace=ns",
				"--extproc-address=",
				"--extproc-allowed-spiffe-ids=spiffe://cluster.local/ns/ns/sa/a,spiffe://cluster.local/ns/ns/sa/b",
				"--ateapi-address=dns:///api.ate-system.svc:443",
				"--drain-delay=0s",
			} {
				if !slices.Contains(container.Args, want) {
					t.Errorf("args = %q, want %q among them", container.Args, want)
				}
			}
		})
	}
}
