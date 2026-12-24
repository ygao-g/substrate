#!/usr/bin/env bash

# Copyright 2026 The Agent Substrate Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Installs the Helm chart on the kind cluster with a standalone router, for
# the e2e package internal/e2e/standaloneextproc. The router of the release
# runs without its Envoy and serves ext_proc to the Envoy that the package
# runs in a namespace of its own. The workers admit only that Envoy.
#
#   .github/scripts/standalone-extproc-e2e/install-chart.sh SANDBOX
#
# Used by .github/workflows/standalone-extproc-e2e.yaml.

set -o errexit -o nounset -o pipefail

sandbox="${1:?usage: install-chart.sh gvisor|microvm}"

flags=()
case "${sandbox}" in
gvisor) ;;
microvm)
  # The values of the microVM lanes of helm-e2e.
  flags=(--set core.sandboxConfigs.microvm.enabled=true --set core.sandboxConfigs.microvm.assetBucket=s3://ate-snapshots)
  ;;
*)
  echo "unknown sandbox ${sandbox}, want gvisor or microvm" >&2
  exit 1
  ;;
esac

cd "$(git rev-parse --show-toplevel)"

# The ID of the package's Envoy: gatewayNamespace and listedAccount in
# internal/e2e/standaloneextproc/standaloneextproc_test.go.
envoy=spiffe://cluster.local/ns/ate-e2e-standalone-gateway/sa/envoy

# hack/e2e-chart-values points the chart at this collector.
kubectl --context "kind-${KIND_CLUSTER_NAME:-kind}" apply -f manifests/ate-install/kind/otel-collector.yaml

VALUES_OVERLAY=hack/e2e-chart-values hack/install-charts-kind.sh envoy \
  --set core.atenetRouter.standalone.enabled=true \
  --set-json "core.atenetRouter.standalone.allowedSPIFFEIDs=[\"${envoy}\"]" \
  --set "core.ateController.atunnelClientIdentity=${envoy}" \
  ${flags[@]+"${flags[@]}"}

if [[ "${sandbox}" == microvm ]]; then
  # The chart installs the SandboxConfig, and this uploads its assets.
  go run ./cmd/ate-setup --kind deploy sandboxconfig --sandbox-classes=microvm
fi
