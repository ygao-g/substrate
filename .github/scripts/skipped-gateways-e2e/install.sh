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

# Installs Agent Substrate on the kind cluster without GATEWAY, which is the
# cluster the skipped gateways suite (internal/e2e/skippedgateways) starts on.
#
#   .github/scripts/skipped-gateways-e2e/install.sh GATEWAY
#
# Runs in the root of the checkout. Used by
# .github/workflows/skipped-gateways-e2e.yaml.

set -o errexit -o nounset -o pipefail

gateway="${1:?usage: install.sh atenet-egress|atenet-router}"
# The suite's router client (internal/e2e/ingressauth.go).
client=spiffe://cluster.local/ns/ate-e2e-router-client/sa/router-client

case "${gateway}" in
atenet-egress)
  flags=(--no-atenet-egress "--ingress-allowed-spiffe-ids=${client}")
  ;;
atenet-router)
  flags=(--no-atenet-router '--credential-provider={"name":"k8s.io"}')
  ;;
*)
  echo "unknown gateway ${gateway}, want atenet-egress or atenet-router" >&2
  exit 1
  ;;
esac

# The suite runs on gVisor, so the microVM class stays out.
go run ./cmd/ate-setup --kind deploy ate-system --sandbox-classes=gvisor --rollout-timeout=5m "${flags[@]}"
