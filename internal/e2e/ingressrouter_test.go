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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
)

// TestRenderIngressRouter renders the copy from the product manifest of the
// checkout, so a change of that manifest that the helper cannot follow fails here.
func TestRenderIngressRouter(t *testing.T) {
	t.Parallel()
	root, err := FindRepoRoot()
	if err != nil {
		t.Fatalf("FindRepoRoot: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(root, ingressRouterManifest))
	if err != nil {
		t.Fatalf("reading the router manifest %s: %v", ingressRouterManifest, err)
	}
	manifest := string(raw)

	const allowedID = "spiffe://cluster.local/ns/client/sa/client"
	replace := func(old, replacement string) func(string) string {
		return func(manifest string) string { return strings.ReplaceAll(manifest, old, replacement) }
	}
	tests := []struct {
		name string
		// change returns the manifest of the row. Nil keeps the product manifest.
		change func(manifest string) string
		// wantErr is a part of the error. Empty wants the copy.
		wantErr string
	}{
		{name: "the copy has its own names"},
		{
			name: "an unknown kind is refused",
			change: func(manifest string) string {
				return manifest + "---\napiVersion: v1\nkind: Secret\nmetadata:\n  name: s\n"
			},
			wantErr: `unknown kind "Secret"`,
		},
		{
			name:    "a missing argument is refused",
			change:  replace("--ateapi-address=k8s:///", "--api="),
			wantErr: `no argument with the prefix "--ateapi-address=k8s:///"`,
		},
		{
			name:    "another Envoy image is refused",
			change:  replace("${ENVOY_DATAPLANE_IMAGE}", "envoy:2"),
			wantErr: `the image of the container envoy is "envoy:2"`,
		},
		{
			name:    "a new place of the system namespace is refused",
			change:  replace("        - \"--port-xds=18000\"\n", "        - \"--port-xds=18000\"\n        - \"--peer=api.ate-system.svc\"\n"),
			wantErr: "2 times, want 1",
		},
		{
			name: "a second Deployment is refused",
			change: func(manifest string) string {
				for doc := range strings.SplitSeq(manifest, "\n---\n") {
					if strings.Contains(doc, "\nkind: Deployment\n") {
						return manifest + "---\n" + doc + "\n"
					}
				}
				return manifest
			},
			wantErr: "2 objects of the kind Deployment",
		},
		{
			name:    "a missing container is refused",
			change:  replace("\n      - name: envoy\n", "\n      - name: proxy\n"),
			wantErr: `no container "envoy"`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			manifest := manifest
			if tc.change != nil {
				manifest = tc.change(manifest)
			}
			copied, err := renderIngressRouter([]byte(manifest), IngressRouter{Namespace: "ns", Name: "byo-router", ServiceAccount: "sa"}, "router:1", "envoy:1", []string{allowedID})
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("renderIngressRouter error = %v, want an error that holds %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("renderIngressRouter: %v", err)
			}

			deployment, pod := copied.Deployment, copied.Deployment.Spec.Template
			images, args := map[string]string{}, []string{}
			for _, container := range pod.Spec.Containers {
				images[container.Name] = container.Image
				if container.Name == "atenet-router" {
					args = container.Args
				}
			}
			got := map[string]string{
				"ConfigMap":                     copied.EnvoyConfig.Namespace + "/" + copied.EnvoyConfig.Name,
				"Deployment":                    deployment.Namespace + "/" + deployment.Name,
				"Service":                       copied.Service.Namespace + "/" + copied.Service.Name,
				"metadata.labels":               deployment.Labels["app"],
				"spec.selector.matchLabels":     deployment.Spec.Selector.MatchLabels["app"],
				"spec.template.metadata.labels": pod.Labels["app"],
				"Service selector":              copied.Service.Spec.Selector["app"],
				"serviceAccountName":            pod.Spec.ServiceAccountName,
				"image of atenet-router":        images["atenet-router"],
				"image of envoy":                images["envoy"],
			}
			want := map[string]string{
				"ConfigMap":                     "ns/atenet-router-envoy-config",
				"Deployment":                    "ns/byo-router",
				"Service":                       "ns/byo-router",
				"metadata.labels":               "byo-router",
				"spec.selector.matchLabels":     "byo-router",
				"spec.template.metadata.labels": "byo-router",
				"Service selector":              "byo-router",
				"serviceAccountName":            "sa",
				"image of atenet-router":        "router:1",
				"image of envoy":                "envoy:1",
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("the copy differs (-want +got):\n%s", diff)
			}
			for _, want := range []string{"--namespace=ns", "--ateapi-address=dns:///api.ate-system.svc:443", "--ingress-allowed-spiffe-ids=" + allowedID} {
				if !slices.Contains(args, want) {
					t.Errorf("the arguments of atenet-router = %q, want them to hold %q", args, want)
				}
			}
		})
	}
}

func TestIngressRouterSettings(t *testing.T) {
	tests := []struct {
		name               string
		namespace, service string
		wantNamespace      string
		wantService        string
	}{
		{name: "empty variables give the router of the install", wantNamespace: "ate-system", wantService: "atenet-router"},
		{
			name:      "set variables give the router copy",
			namespace: "ate-e2e-byo-gateway", service: "byo-router",
			wantNamespace: "ate-e2e-byo-gateway", wantService: "byo-router",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(SystemNamespaceEnv, "")
			t.Setenv(ResourcePrefixEnv, "")
			t.Setenv(IngressRouterNamespaceEnv, tc.namespace)
			t.Setenv(IngressRouterServiceEnv, tc.service)
			if got := IngressRouterNamespace(); got != tc.wantNamespace {
				t.Errorf("IngressRouterNamespace() = %q, want %q", got, tc.wantNamespace)
			}
			if got := IngressRouterService(); got != tc.wantService {
				t.Errorf("IngressRouterService() = %q, want %q", got, tc.wantService)
			}
		})
	}
}

func TestIngressRouterPolicy(t *testing.T) {
	t.Parallel()
	port := func(number int32) networkingv1.NetworkPolicyPort {
		return networkingv1.NetworkPolicyPort{Protocol: ptr.To(corev1.ProtocolTCP), Port: ptr.To(intstr.FromInt32(number))}
	}
	want := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-ingress-router", Namespace: "pool"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "ate.dev/worker-pool", Operator: metav1.LabelSelectorOpExists}}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From:  []networkingv1.NetworkPolicyPeer{{NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": "router"}}}},
				Ports: []networkingv1.NetworkPolicyPort{port(443), port(8443)},
			}},
		},
	}
	if diff := cmp.Diff(want, IngressRouterPolicy("pool", "router")); diff != "" {
		t.Errorf("IngressRouterPolicy(pool, router) differs (-want +got):\n%s", diff)
	}
}
