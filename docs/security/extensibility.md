---
title: "Extending Substrate"
linkTitle: "Extending Substrate"
weight: 3
description: >
  Augment or replace the built-in ingress and egress gateways with custom policy enforcement points.
---

# Extending Substrate

Substrate ships with built-in sandboxing, actor identity, and ingress and egress gateways. Security vendors and platform teams can plug their own capabilities into the gateways, either to **augment** the built-in controls or to **replace** them.

| Path | Ingress | Egress |
| --- | --- | --- |
| **Augment:** add your `ext_proc` callout to Substrate's gateway | Planned ([#3259](https://github.com/agent-substrate/substrate/issues/3259)) | Available (experimental) |
| **Replace:** bring your own gateway | Partial ([#3258](https://github.com/agent-substrate/substrate/issues/3258)) | Partial |

## Augment: add an ext_proc callout

You can add your own [`ext_proc`](https://www.envoyproxy.io/docs/envoy/latest/configuration/http/http_filters/ext_proc_filter) service. Substrate gateways call it on every request.

- **Egress:** set `--experimental-additional-egress-extproc-service` (see [Operator install](../guides/operator-install.md#settings)). This may be converted to an API in the future. Your service runs after Substrate has authenticated the actor and applied its `EgressPolicy`. It currently receives the request headers and the actor's identity, and it can deny the request or add headers; this can be changed if necessary. Today it sees headers only, not bodies.
- **Ingress:** planned.

## Replace: bring your own gateway

- **Egress:** you can point actors at your own policy enforcement point (PEP) instead of `atenet-egress`. Your PEP must meet the [egress PEP contract](../guides/egress-traffic.md#egress-pep-contract): it must verify the actor's certificate and reject any traffic it can't attribute to a running actor. Honoring Substrate's `EgressPolicy` is encouraged but not required. To install without `atenet-egress`, pass `--no-atenet-egress` and set `--default-egress-gateway-address` to your PEP (see [Operator install](../guides/operator-install.md#settings)).
- **Ingress:** you can run your own router instead of `atenet-router`. `atenet-router` does more than filter traffic: it wakes suspended actors and routes requests to their workers. A replacement router will need to call Substrate, either through the Substrate ext_proc or via the Substrate API, for those steps. To install without `atenet-router`, follow [Bring your own ingress router](#bring-your-own-ingress-router).

> [!NOTE]
> Because per-`WorkerPool` `NetworkPolicy` objects restrict worker egress to `app: atenet-egress` in the system namespace (ports 443 and 8443) and DNS, a custom PEP outside that selector needs an additive `NetworkPolicy` allowing worker pods to reach it.

> [!NOTE]
> The same `NetworkPolicy` objects restrict worker ingress to `app: atenet-router` in the system namespace (ports 443 and 8443), with or without `--no-atenet-router`. A custom router needs an additive `NetworkPolicy` allowing it to reach the worker pods, as in [Bring your own ingress router](#bring-your-own-ingress-router).

If you replace a gateway, the authentication and authorization it enforced become your responsibility.

### Bring your own ingress router

Your router runs as pods in the cluster, in place of `atenet-router`. Each worker admits one ingress client, so the two cannot serve actors side by side: `ate-setup` refuses `--atunnel-client-spiffe-id` without `--no-atenet-router`. `deploy ate-system` with that flag removes `atenet-router`, and `deploy ate-controller` alone does not.

1. Install without `atenet-router`, and pass the SPIFFE ID of your router in two settings (see [Operator install](../guides/operator-install.md#settings)):

   ```sh
   go run ./cmd/ate-setup deploy ate-system --no-atenet-router \
     --ingress-router-extra-spiffe-ids=spiffe://cluster.local/ns/my-router/sa/my-router \
     --atunnel-client-spiffe-id=spiffe://cluster.local/ns/my-router/sa/my-router
   ```

   `--ingress-router-extra-spiffe-ids` gives the ID the `ingress_router` [system role](../guides/authorization.md#system-roles) on `ate-api-server`, which lets it resume actors. `--atunnel-client-spiffe-id` names the one client that `atunnel` in each worker admits, and takes one ID. `--ingress-router-extra-spiffe-ids` takes a comma-separated list. The two settings are independent: if your proxy and its `ext_proc` server run under two ServiceAccounts, give the role to the ID that calls `ate-api-server`, and name the ID that connects to the workers as the client. Pass the three settings on every `deploy ate-system`, `deploy apiserver` and `deploy ate-controller`: a deploy without them drops your IDs.

   Without `--atunnel-client-spiffe-id`, each worker admits only the ID of `atenet-router`, with or without `--no-atenet-router`. A change to the setting changes the worker pod template, so every `WorkerPool` rolls, and a roll [evicts](../reference/api-guide.md#eviction) the actors on its workers. Until a pool finishes its roll, your router cannot reach the actors on its old workers, so plan an ingress outage for the length of the roll.
2. Run your router with a pod certificate of the `podidentity.podcert.ate.dev/identity` signer (see [Pods in the Substrate cluster](../guides/authentication.md#pods-in-the-substrate-cluster)). The certificate carries the SPIFFE ID `spiffe://cluster.local/ns/<namespace>/sa/<service-account>`, which `ate-api-server` matches against the role list and `atunnel` against the worker's client ID.
3. Label the namespace of your router, so that the install's `NetworkPolicy` admits its pods to `ate-api-server`:

   ```sh
   kubectl label namespace my-router ate.dev/api-access=true
   ```
4. Apply a `NetworkPolicy` in each namespace that holds a `WorkerPool`. It admits the pods of your router to the worker pods of that namespace on the `atunnel` ports:

   ```yaml
   apiVersion: networking.k8s.io/v1
   kind: NetworkPolicy
   metadata:
     name: worker-ingress-from-my-router
     namespace: <namespace of the WorkerPool>
   spec:
     podSelector:
       matchExpressions:
       - key: ate.dev/worker-pool
         operator: Exists
     policyTypes: [Ingress]
     ingress:
     - from:
       - namespaceSelector:
           matchLabels:
             kubernetes.io/metadata.name: my-router
         podSelector:
           matchLabels:
             app: my-router
       ports:
       - {protocol: TCP, port: 443}
       - {protocol: TCP, port: 8443}
   ```

   A namespace that gets its first `WorkerPool` later needs the policy too. Do not add the rule to `substrate-<pool>`, the policy that `ate-controller` applies for each pool: its next reconcile removes a rule that it did not write. The policy opens the network path only. `atunnel` still refuses each client other than the one that the setting names.
5. Send a request to an actor through your router. The router calls `ResumeActor` on `ate-api-server`, then connects to `atunnel` on the worker that the response names (see [Networking Stack](../concepts/architecture.md#networking-stack-atenet--atunnel)). `ResumeActor` returns `PermissionDenied` to an ID without the role, and `atunnel` fails the TLS handshake of each other client.

`ate-setup` refuses `--ingress-allowed-spiffe-ids` together with `--no-atenet-router`: that setting configures `atenet-router`. Your router decides who may call it.

## Get help with integrations

We want to help you integrate, and we're discussing other ways to extend Substrate beyond gateways. Talk to us in [#substrate-dev](https://cloud-native.slack.com/archives/C0B6M3E2J3D) on CNCF Slack, [open a GitHub issue](https://github.com/agent-substrate/substrate/issues/new), or join the weekly [community meeting](../../README.md#community).
