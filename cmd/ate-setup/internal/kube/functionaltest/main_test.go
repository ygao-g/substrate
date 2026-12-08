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

// Package functionaltest runs package kube against a real API server. It is
// a package of its own because testenv.Start ends the test binary under
// -short, and the tests of package kube on fakes run under -short.
package functionaltest

import (
	"fmt"
	"os"
	"testing"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.ate.dev/substrate/cmd/ate-setup/internal/kube"
	"go.ate.dev/substrate/internal/testenv"
)

var (
	// k8sClient writes objects as a tool other than ate-setup, and reads the
	// cluster for the test.
	k8sClient client.Client
	// setupClient is the client that ate-setup uses.
	setupClient *kube.Client
)

func TestMain(m *testing.M) {
	cfg, stopEnv := testenv.Start()

	err := newClients(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "client creation failed: %v\n", err)
		stopEnv()
		os.Exit(1)
	}

	code := m.Run()

	stopEnv()
	os.Exit(code)
}

func newClients(cfg *rest.Config) error {
	var err error
	k8sClient, err = client.New(cfg, client.Options{})
	if err != nil {
		return err
	}
	typed, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return err
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return err
	}
	setupClient = kube.NewFromClients(cfg, typed, dyn, typed.Discovery())
	return nil
}
