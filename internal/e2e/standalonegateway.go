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
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"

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
	// Namespace holds the server. A NetworkPolicy must admit its Pods to
	// ate-api-server.
	Namespace string
	// Name is the name of the Deployment and the Service, and the value of
	// their app label.
	Name string
	// ServiceAccount is the identity of the server. It must exist in
	// Namespace, and its ID must hold the role ingress_router.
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
	// Namespace holds the gateway.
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

// installedRouter is what a fixture copies from the atenet-router Deployment
// of the install.
type installedRouter struct {
	serviceAccount string
	// atenetImage and envoyImage are the images of its two containers.
	atenetImage, envoyImage string
}

// readInstalledRouter reads the atenet-router Deployment of the install. The
// install must run the Envoy dataplane.
func readInstalledRouter(t *testing.T, ctx context.Context, clients *Clients) installedRouter {
	t.Helper()
	namespace, name := SystemNamespace(), ResourceName("atenet-router")
	deployment, err := clients.K8s.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reading the Deployment %s/%s: %v", namespace, name, err)
	}
	pod := deployment.Spec.Template.Spec
	container := func(name string) corev1.Container {
		i := slices.IndexFunc(pod.Containers, func(c corev1.Container) bool { return c.Name == name })
		if i < 0 {
			t.Fatalf("the Deployment %s/%s has no container %q", namespace, deployment.Name, name)
		}
		return pod.Containers[i]
	}
	return installedRouter{
		serviceAccount: pod.ServiceAccountName,
		atenetImage:    container("atenet-router").Image,
		envoyImage:     container("envoy").Image,
	}
}

// IngressRouterServiceAccount returns the ServiceAccount of the atenet-router
// of the install, in SystemNamespace. Its ID holds the role ingress_router,
// and each worker admits it as the ingress client.
func IngressRouterServiceAccount(t *testing.T, ctx context.Context, clients *Clients) string {
	t.Helper()
	return readInstalledRouter(t, ctx, clients).serviceAccount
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
// manifest, the file standaloneExtprocManifest. image is the atenet image,
// previewArg its --preview argument, and ateapiAddress the gRPC target of
// ate-api-server.
func renderStandaloneExtproc(manifest []byte, s StandaloneExtproc, image, previewArg, ateapiAddress string) (*corev1.Service, *appsv1.Deployment, error) {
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
		"${PREVIEW_ARG}":        previewArg,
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

// DeployStandaloneExtproc creates s with the atenet image and the preview
// gates of the install, and waits until its Deployment is available. It first
// removes the objects that an earlier run left. When the test ends, it prints
// the log of the server if the test failed, and removes the objects.
func DeployStandaloneExtproc(t *testing.T, ctx context.Context, clients *Clients, s StandaloneExtproc) {
	t.Helper()
	router := readInstalledRouter(t, ctx, clients)
	ateapiAddress := "dns:///" + ResourceName(installdefaults.APIServiceName) + "." + SystemNamespace() + ".svc:443"
	previewArg := "--preview=" + strings.Join(mustInstallGates().Enabled(), ",")
	service, deployment, err := renderStandaloneExtproc(readRepoFile(t, standaloneExtprocManifest), s, router.atenetImage, previewArg, ateapiAddress)
	if err != nil {
		t.Fatalf("rendering the standalone server %s/%s: %v", s.Namespace, s.Name, err)
	}
	replaceWorkload(t, ctx, clients.K8s, s.Namespace, s.Name, false)
	if _, err := clients.K8s.CoreV1().Services(s.Namespace).Create(ctx, service, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the Service %s/%s: %v", s.Namespace, s.Name, err)
	}
	if _, err := clients.K8s.AppsV1().Deployments(s.Namespace).Create(ctx, deployment, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the Deployment %s/%s: %v", s.Namespace, s.Name, err)
	}
	waitForDeploymentAvailable(t, ctx, clients.K8s, s.Namespace, s.Name)
}

// DeployEnvoyGateway creates g with the Envoy image of the install, and waits
// until its Deployment is available. It handles the objects of an earlier run
// and the end of the test as DeployStandaloneExtproc does.
func DeployEnvoyGateway(t *testing.T, ctx context.Context, clients *Clients, g EnvoyGateway) {
	t.Helper()
	router := readInstalledRouter(t, ctx, clients)
	configMap, service, deployment, err := renderEnvoyGateway(readRepoFile(t, envoyGatewayManifest), readRepoFile(t, envoyGatewayConfig), g, router.envoyImage)
	if err != nil {
		t.Fatalf("rendering the Envoy gateway %s/%s: %v", g.Namespace, g.Name, err)
	}
	replaceWorkload(t, ctx, clients.K8s, g.Namespace, g.Name, true)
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

// replaceWorkload deletes the Deployment and the Service namespace/name of an
// earlier run, and the ConfigMap if configMap is set, and waits until no Pod
// with the label app=name is left. When the test ends, it prints the last log
// lines of those Pods if the test failed, and removes the objects in the same
// way.
func replaceWorkload(t *testing.T, ctx context.Context, k8s kubernetes.Interface, namespace, name string, configMap bool) {
	t.Helper()
	selector := metav1.ListOptions{LabelSelector: "app=" + name}
	pods := k8s.CoreV1().Pods(namespace)
	remove := func(ctx context.Context) error {
		deletes := []func(context.Context, string, metav1.DeleteOptions) error{
			k8s.AppsV1().Deployments(namespace).Delete,
			k8s.CoreV1().Services(namespace).Delete,
		}
		if configMap {
			deletes = append(deletes, k8s.CoreV1().ConfigMaps(namespace).Delete)
		}
		for _, del := range deletes {
			if err := del(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("while deleting an object: %w", err)
			}
		}
		err := wait.PollUntilContextTimeout(ctx, time.Second, 3*time.Minute, true, func(ctx context.Context) (bool, error) {
			list, err := pods.List(ctx, selector)
			return err == nil && len(list.Items) == 0, err
		})
		if err != nil {
			return fmt.Errorf("while waiting for the Pods to go: %w", err)
		}
		return nil
	}
	if err := remove(ctx); err != nil {
		t.Fatalf("removing %s/%s of an earlier run: %v", namespace, name, err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			logPods(t, k8s, namespace, selector)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
		defer cancel()
		if err := remove(ctx); err != nil {
			t.Errorf("removing %s/%s: %v", namespace, name, err)
		}
	})
}

// logPods prints the last log lines of each Pod of namespace that selector
// matches.
func logPods(t *testing.T, k8s kubernetes.Interface, namespace string, selector metav1.ListOptions) {
	t.Helper()
	ctx := context.Background()
	pods := k8s.CoreV1().Pods(namespace)
	list, err := pods.List(ctx, selector)
	if err != nil {
		t.Logf("listing the Pods of %s: %v", namespace, err)
		return
	}
	for _, pod := range list.Items {
		for _, container := range pod.Spec.Containers {
			raw, err := pods.GetLogs(pod.Name, &corev1.PodLogOptions{Container: container.Name, TailLines: ptr.To(int64(40))}).DoRaw(ctx)
			if err != nil {
				t.Logf("reading the log of %s/%s, container %s: %v", namespace, pod.Name, container.Name, err)
				continue
			}
			t.Logf("log of %s/%s, container %s:\n%s", namespace, pod.Name, container.Name, raw)
		}
	}
}

// waitForDeploymentAvailable waits until each replica of the Deployment
// namespace/name is available.
func waitForDeploymentAvailable(t *testing.T, ctx context.Context, k8s kubernetes.Interface, namespace, name string) {
	t.Helper()
	var status appsv1.DeploymentStatus
	err := wait.PollUntilContextTimeout(ctx, time.Second, 5*time.Minute, true, func(ctx context.Context) (bool, error) {
		deployment, err := k8s.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, fmt.Errorf("while reading the Deployment %q: %w", name, err)
		}
		status = deployment.Status
		return status.ObservedGeneration == deployment.Generation && status.AvailableReplicas == ptr.Deref(deployment.Spec.Replicas, 1), nil
	})
	if err != nil {
		t.Fatalf("waiting for the Deployment %s/%s to be available: %v (last status: %+v)", namespace, name, err, status)
	}
}
