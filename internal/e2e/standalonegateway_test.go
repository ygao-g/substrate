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
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestStandaloneRouter(t *testing.T) {
	t.Parallel()
	// routerDeployment returns the atenet-router Deployment of an install
	// with these containers.
	routerDeployment := func(containers ...corev1.Container) *appsv1.Deployment {
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Namespace: "system", Name: "rel-atenet-router"},
			Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				ServiceAccountName: "router-sa",
				Containers:         containers,
			}}},
		}
	}
	const notStandalone = "does not run atenet router with --dataplane=standalone"

	tests := []struct {
		name       string
		deployment *appsv1.Deployment
		want       StandaloneRouter
		// wantErr is a part of the error. Empty means no error.
		wantErr string
	}{
		{
			name: "a standalone router gives its address, its ID and its callers",
			deployment: routerDeployment(corev1.Container{Name: "atenet-router", Args: []string{
				"router", "--dataplane=standalone", "--extproc-allowed-spiffe-ids=spiffe://cluster.local/ns/a/sa/one,spiffe://cluster.local/ns/b/sa/two",
			}}),
			want: StandaloneRouter{
				Address:          "rel-atenet-router.system.svc.cluster.local",
				SPIFFEID:         "spiffe://cluster.local/ns/system/sa/router-sa",
				AllowedCallerIDs: []string{"spiffe://cluster.local/ns/a/sa/one", "spiffe://cluster.local/ns/b/sa/two"},
			},
		},
		{
			name:       "a standalone router without the caller flag has no caller",
			deployment: routerDeployment(corev1.Container{Name: "atenet-router", Args: []string{"router", "--dataplane=standalone"}}),
			want: StandaloneRouter{
				Address:  "rel-atenet-router.system.svc.cluster.local",
				SPIFFEID: "spiffe://cluster.local/ns/system/sa/router-sa",
			},
		},
		{
			name: "a router with its Envoy is refused",
			deployment: routerDeployment(
				corev1.Container{Name: "atenet-router", Args: []string{"router", "--mode=ingress"}},
				corev1.Container{Name: "envoy"},
			),
			wantErr: notStandalone,
		},
		{
			name:       "an agentgateway router is refused",
			deployment: routerDeployment(corev1.Container{Name: "agentgateway", Args: []string{"--dataplane=standalone"}}),
			wantErr:    notStandalone,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := standaloneRouter(tc.deployment)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("standaloneRouter() error = %v, want an error with %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("standaloneRouter() error = %v", err)
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("standaloneRouter() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestRenderEnvoyGateway renders the gateway from the fixture and from the
// Envoy configuration of the checkout, so a change of either file that the
// helper cannot follow fails here.
func TestRenderEnvoyGateway(t *testing.T) {
	t.Parallel()
	manifest := string(readRepoFile(t, envoyGatewayManifest))
	config := string(readRepoFile(t, envoyGatewayConfig))
	gateway := EnvoyGateway{
		Namespace: "ns", Name: "gateway", ServiceAccount: "gw",
		Router: StandaloneRouter{Address: "atenet-router.system.svc.cluster.local", SPIFFEID: "spiffe://cluster.local/ns/system/sa/atenet-router"},
	}

	tests := []struct {
		name string
		// manifest and config change the two files of the row. Nil keeps a file.
		manifest, config func(string) string
		// wantErr is a part of the error. Empty wants the objects.
		wantErr string
	}{
		{name: "the gateway has its names, its image and the address of the router"},
		{
			name:    "a configuration without the address placeholder is refused",
			config:  func(config string) string { return strings.ReplaceAll(config, "${EXTPROC_ADDRESS}", "127.0.0.1") },
			wantErr: "${EXTPROC_ADDRESS} 0 times, want 1",
		},
		{
			name:    "a configuration with two router IDs is refused",
			config:  func(config string) string { return config + "# ${EXTPROC_SPIFFE_ID}\n" },
			wantErr: "${EXTPROC_SPIFFE_ID} 2 times, want 1",
		},
		{
			name:     "a missing placeholder is refused",
			manifest: func(manifest string) string { return strings.ReplaceAll(manifest, "${SERVICE_ACCOUNT}", "x") },
			wantErr:  "no placeholder ${SERVICE_ACCOUNT}",
		},
		{
			name: "an unknown placeholder is refused",
			manifest: func(manifest string) string {
				return strings.Replace(manifest, "replicas: 1", "replicas: ${REPLICAS}", 1)
			},
			wantErr: "unknown placeholder ${REPLICAS}",
		},
		{
			name:     "an unknown kind is refused",
			manifest: func(manifest string) string { return manifest + "---\napiVersion: v1\nkind: Secret\n" },
			wantErr:  `unknown kind "Secret"`,
		},
		{
			name:     "an unknown field is refused",
			manifest: func(manifest string) string { return strings.Replace(manifest, "  replicas: 1", "  replica: 1", 1) },
			wantErr:  "while decoding the Deployment",
		},
		{
			name:     "a second Deployment is refused",
			manifest: func(manifest string) string { return manifest + "---\napiVersion: apps/v1\nkind: Deployment\n" },
			wantErr:  "2 objects of the kind Deployment",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m, c := manifest, config
			if tc.manifest != nil {
				m = tc.manifest(manifest)
			}
			if tc.config != nil {
				c = tc.config(config)
			}
			configMap, service, deployment, err := renderEnvoyGateway([]byte(m), []byte(c), gateway, "envoy:1")
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("renderEnvoyGateway() error = %v, want an error with %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("renderEnvoyGateway() error = %v", err)
			}
			envoy := configMap.Data["envoy.yaml"]
			for _, want := range []string{
				"address: atenet-router.system.svc.cluster.local\n",
				"exact: spiffe://cluster.local/ns/system/sa/atenet-router\n",
			} {
				if !strings.Contains(envoy, want) {
					t.Errorf("envoy.yaml lacks %q", want)
				}
			}
			if strings.Contains(envoy, "${") {
				t.Error("envoy.yaml still holds a placeholder")
			}
			if configMap.Namespace != "ns" || configMap.Name != "gateway" || service.Name != "gateway" || service.Spec.Selector["app"] != "gateway" {
				t.Errorf("ConfigMap %s/%s and Service %s with the selector %v, want the name gateway in ns", configMap.Namespace, configMap.Name, service.Name, service.Spec.Selector)
			}
			// 8080 is the port that the suite's requests reach a gateway on.
			if got := service.Spec.Ports[0].Port; got != 8080 {
				t.Errorf("Service port = %d, want 8080", got)
			}
			pod := deployment.Spec.Template.Spec
			if pod.ServiceAccountName != "gw" || pod.Containers[0].Image != "envoy:1" {
				t.Errorf("the gateway Pod runs as %q with the image %q, want gw and envoy:1", pod.ServiceAccountName, pod.Containers[0].Image)
			}
			if got := pod.Volumes[0].ConfigMap.Name; got != "gateway" {
				t.Errorf("the gateway Pod mounts the ConfigMap %q, want gateway", got)
			}
		})
	}
}
