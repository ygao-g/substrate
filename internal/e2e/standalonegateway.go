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
	"fmt"
	"regexp"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go.ate.dev/substrate/internal/installdefaults"
)

// standaloneExtprocManifest is the fixture of a standalone ext_proc server,
// under the repo root.
const standaloneExtprocManifest = "internal/e2e/fixtures/standaloneextproc/standalone-extproc.yaml.tmpl"

// The fixture of an Envoy gateway and its Envoy configuration, under the repo
// root. The configuration is the golden file of cmd/atenet/internal/router,
// which a test there renders from the xDS builders.
const (
	envoyGatewayManifest = "internal/e2e/fixtures/standaloneextproc/envoy-gateway.yaml.tmpl"
	envoyGatewayConfig   = "cmd/atenet/internal/router/testdata/standalone-gateway-envoy.golden"
)

// StandaloneExtproc names a standalone atenet ext_proc server: atenet router
// with --dataplane=standalone and no proxy in its Pod.
type StandaloneExtproc struct {
	// Namespace holds the server. It must exist with the label
	// ate.dev/api-access=true, which admits its Pods to ate-api-server.
	Namespace string
	// Name is the name of the Deployment and the Service, and the value of
	// their app label.
	Name string
	// ServiceAccount is the identity of the server. It must exist in
	// Namespace, and the install must give its ID the role ingress_router.
	ServiceAccount string
	// AllowedCallerIDs are the SPIFFE IDs that may call ext_proc.
	AllowedCallerIDs []string
}

// address returns the DNS name that a caller dials.
func (s StandaloneExtproc) address() string {
	return s.Name + "." + s.Namespace + ".svc.cluster.local"
}

// EnvoyGateway names an Envoy that calls Extproc for each request and sends
// the request to the worker that the answer names.
type EnvoyGateway struct {
	// Namespace holds the gateway. It must exist.
	Namespace string
	// Name is the name of the Deployment, the Service and the ConfigMap, and
	// the value of the app label.
	Name string
	// ServiceAccount is the identity of the gateway. It must exist in
	// Namespace. Extproc must allow its ID, and the workers must admit it.
	ServiceAccount string
	// Extproc is the server that the gateway calls.
	Extproc StandaloneExtproc
}

// fillManifest replaces each placeholder of values in manifest. It returns an
// error when manifest lacks a placeholder of values, or holds another one.
func fillManifest(manifest []byte, values map[string]string) (string, error) {
	out := string(manifest)
	for placeholder, value := range values {
		if !strings.Contains(out, placeholder) {
			return "", fmt.Errorf("the manifest has no placeholder %s", placeholder)
		}
		out = strings.ReplaceAll(out, placeholder, value)
	}
	if left := regexp.MustCompile(`\$\{[A-Z_]+\}`).FindString(out); left != "" {
		return "", fmt.Errorf("the manifest has the unknown placeholder %s", left)
	}
	return out, nil
}

// renderStandaloneExtproc returns the Service and the Deployment of s from
// manifest, the file standaloneExtprocManifest. image is the atenet image, and
// ateapiAddress the gRPC target of ate-api-server.
func renderStandaloneExtproc(manifest []byte, s StandaloneExtproc, image, ateapiAddress string) (*corev1.Service, *appsv1.Deployment, error) {
	if len(s.AllowedCallerIDs) == 0 {
		return nil, nil, fmt.Errorf("no allowed caller ID")
	}
	filled, err := fillManifest(manifest, map[string]string{
		"${NAME}":               s.Name,
		"${NAMESPACE}":          s.Namespace,
		"${SERVICE_ACCOUNT}":    s.ServiceAccount,
		"${IMAGE}":              image,
		"${ALLOWED_CALLER_IDS}": strings.Join(s.AllowedCallerIDs, ","),
		"${ATEAPI_ADDRESS}":     ateapiAddress,
	})
	if err != nil {
		return nil, nil, err
	}
	service, deployment := &corev1.Service{}, &appsv1.Deployment{}
	if err := decodeManifest(filled, map[string]any{"Service": service, "Deployment": deployment}); err != nil {
		return nil, nil, err
	}
	return service, deployment, nil
}

// renderEnvoyGateway returns the ConfigMap, the Service and the Deployment of
// g from manifest, the file envoyGatewayManifest. envoyConfig is the file
// envoyGatewayConfig, and image the Envoy image.
func renderEnvoyGateway(manifest, envoyConfig []byte, g EnvoyGateway, image string) (*corev1.ConfigMap, *corev1.Service, *appsv1.Deployment, error) {
	config := string(envoyConfig)
	for placeholder, value := range map[string]string{
		"${EXTPROC_ADDRESS}":   g.Extproc.address(),
		"${EXTPROC_SPIFFE_ID}": installdefaults.SPIFFEID(g.Extproc.Namespace, g.Extproc.ServiceAccount),
	} {
		if count := strings.Count(config, placeholder); count != 1 {
			return nil, nil, nil, fmt.Errorf("the Envoy configuration holds %s %d times, want 1", placeholder, count)
		}
		config = strings.Replace(config, placeholder, value, 1)
	}
	filled, err := fillManifest(manifest, map[string]string{
		"${NAME}":            g.Name,
		"${NAMESPACE}":       g.Namespace,
		"${SERVICE_ACCOUNT}": g.ServiceAccount,
		"${IMAGE}":           image,
	})
	if err != nil {
		return nil, nil, nil, err
	}
	configMap, service, deployment := &corev1.ConfigMap{}, &corev1.Service{}, &appsv1.Deployment{}
	if err := decodeManifest(filled, map[string]any{"ConfigMap": configMap, "Service": service, "Deployment": deployment}); err != nil {
		return nil, nil, nil, err
	}
	configMap.Data = map[string]string{"envoy.yaml": config}
	return configMap, service, deployment, nil
}

// DeployStandaloneExtproc creates s and waits until its Deployment is
// available. It registers no cleanup. The caller deletes the namespace of s.
func DeployStandaloneExtproc(t *testing.T, ctx context.Context, clients *Clients, s StandaloneExtproc) {
	t.Helper()
	if gates := mustInstallGates().Enabled(); len(gates) > 0 {
		t.Fatalf("the install enables the preview gates %v, and the standalone server gets no --preview argument", gates)
	}
	image, _ := atenetImages(t, ctx, clients)
	ateapiAddress := "dns:///" + installdefaults.APIServiceHost(SystemNamespace()) + ":443"
	service, deployment, err := renderStandaloneExtproc(readRepoFile(t, standaloneExtprocManifest), s, image, ateapiAddress)
	if err != nil {
		t.Fatalf("rendering the standalone server %s/%s: %v", s.Namespace, s.Name, err)
	}
	if _, err := clients.K8s.CoreV1().Services(s.Namespace).Create(ctx, service, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the Service %s/%s: %v", s.Namespace, s.Name, err)
	}
	if _, err := clients.K8s.AppsV1().Deployments(s.Namespace).Create(ctx, deployment, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the Deployment %s/%s: %v", s.Namespace, s.Name, err)
	}
	waitForDeploymentAvailable(t, ctx, clients.K8s, s.Namespace, s.Name)
}

// DeployEnvoyGateway creates g and waits until its Deployment is available.
// It registers no cleanup. The caller deletes the namespace of g.
func DeployEnvoyGateway(t *testing.T, ctx context.Context, clients *Clients, g EnvoyGateway) {
	t.Helper()
	_, image := atenetImages(t, ctx, clients)
	configMap, service, deployment, err := renderEnvoyGateway(readRepoFile(t, envoyGatewayManifest), readRepoFile(t, envoyGatewayConfig), g, image)
	if err != nil {
		t.Fatalf("rendering the Envoy gateway %s/%s: %v", g.Namespace, g.Name, err)
	}
	if _, err := clients.K8s.CoreV1().ConfigMaps(g.Namespace).Create(ctx, configMap, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the ConfigMap %s/%s: %v", g.Namespace, g.Name, err)
	}
	if _, err := clients.K8s.CoreV1().Services(g.Namespace).Create(ctx, service, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the Service %s/%s: %v", g.Namespace, g.Name, err)
	}
	if _, err := clients.K8s.AppsV1().Deployments(g.Namespace).Create(ctx, deployment, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the Deployment %s/%s: %v", g.Namespace, g.Name, err)
	}
	waitForDeploymentAvailable(t, ctx, clients.K8s, g.Namespace, g.Name)
}
