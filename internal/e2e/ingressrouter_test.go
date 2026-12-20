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
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
)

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
