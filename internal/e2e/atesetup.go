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
	"strings"
	"testing"
)

// AteSetup runs this checkout's ate-setup with args.
func AteSetup(t *testing.T, args ...string) {
	t.Helper()
	name, cmd := AteSetupCommand(t, args...)
	RunCmd(t, name, cmd...)
}

// AteSetupCommand returns the command that AteSetup runs. It runs ate-setup
// with --config E2E_ATE_SETUP_CONFIG when that is set, and otherwise with
// --kind, which E2E_ATE_SETUP_FLAGS replaces.
func AteSetupCommand(t *testing.T, args ...string) (name string, cmd []string) {
	t.Helper()
	root, err := FindRepoRoot()
	if err != nil {
		t.Fatalf("FindRepoRoot: %v", err)
	}
	cmd = []string{"run", filepath.Join(root, "cmd", "ate-setup")}
	switch {
	case os.Getenv("E2E_ATE_SETUP_CONFIG") != "":
		cmd = append(cmd, "--config="+os.Getenv("E2E_ATE_SETUP_CONFIG"))
	case os.Getenv("E2E_ATE_SETUP_FLAGS") != "":
		cmd = append(cmd, strings.Fields(os.Getenv("E2E_ATE_SETUP_FLAGS"))...)
	default:
		cmd = append(cmd, "--kind")
	}
	if KubeContext != "" {
		cmd = append(cmd, "--context="+KubeContext)
	}
	// The 60 s default leaves little room on a loaded CI runner. A
	// --rollout-timeout in args comes later and wins.
	cmd = append(cmd, "--rollout-timeout=5m")
	cmd = append(cmd, args...)
	return "go", cmd
}
