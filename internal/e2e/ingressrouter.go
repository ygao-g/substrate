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
	"context"
	"os"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"
)

// IngressRouterNamespaceEnv and IngressRouterServiceEnv name the router
// copy that RouterClient sends requests through, in place of the
// atenet-router of the install.
const (
	IngressRouterNamespaceEnv = "E2E_INGRESS_ROUTER_NAMESPACE"
	IngressRouterServiceEnv   = "E2E_INGRESS_ROUTER_SERVICE"
)

// IngressRouterNamespace returns the namespace of the router copy, falling
// back to the system namespace.
func IngressRouterNamespace() string {
	if ns := os.Getenv(IngressRouterNamespaceEnv); ns != "" {
		return ns
	}
	return SystemNamespace()
}

// IngressRouterService returns the Service name of the router copy, falling
// back to atenet-router as the install renders it.
func IngressRouterService() string {
	if name := os.Getenv(IngressRouterServiceEnv); name != "" {
		return name
	}
	return ResourceName("atenet-router")
}

// IngressRouterPolicyName names the NetworkPolicy that IngressRouterPolicy returns.
const IngressRouterPolicyName = "e2e-ingress-router"

// IngressRouterPolicy returns the NetworkPolicy that the docs give an
// operator, without its pod selector: it admits the whole routerNamespace to
// atunnel's two ports on each worker pod of poolNamespace.
func IngressRouterPolicy(poolNamespace, routerNamespace string) *networkingv1.NetworkPolicy {
	port := func(number int32) networkingv1.NetworkPolicyPort {
		return networkingv1.NetworkPolicyPort{Protocol: ptr.To(corev1.ProtocolTCP), Port: ptr.To(intstr.FromInt32(number))}
	}
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: IngressRouterPolicyName, Namespace: poolNamespace},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "ate.dev/worker-pool", Operator: metav1.LabelSelectorOpExists}}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From:  []networkingv1.NetworkPolicyPeer{{NamespaceSelector: metav1.SetAsLabelSelector(map[string]string{corev1.LabelMetadataName: routerNamespace})}},
				Ports: []networkingv1.NetworkPolicyPort{port(443), port(8443)},
			}},
		},
	}
}

// admitIngressRouter creates IngressRouterPolicy in poolNamespace when the
// router copy runs outside the system namespace.
func admitIngressRouter(t *testing.T, ctx context.Context, k8s kubernetes.Interface, poolNamespace string) {
	t.Helper()
	routerNamespace := IngressRouterNamespace()
	if routerNamespace == SystemNamespace() {
		return
	}
	_, err := k8s.NetworkingV1().NetworkPolicies(poolNamespace).Create(ctx, IngressRouterPolicy(poolNamespace, routerNamespace), metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("creating the NetworkPolicy %s/%s: %v", poolNamespace, IngressRouterPolicyName, err)
	}
}
