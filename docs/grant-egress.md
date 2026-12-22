# Grant-derived egress (#44)

An Agent can require mediation on every execution of a revision.

```yaml
spec:
  requirements: [mediated_egress]
```

Molecule runs through the server. Kata shares the pod network with the
sidecar. An anonymous HTTP or MCP service can therefore accept traffic
that bypasses tool checks (D-3). Look for `UnauthenticatedUpstream=True`
on the Agent and configure client authentication at the service and on
the grant. A policy can be applied while `MediatedEgress=False`.

In `<org>-tasks`, `daimyo-agent-<agent>` permits cluster DNS, the broker's
Daimyo API endpoint and direct grant destinations. Model, Git, S3,
Kubernetes and tunnel grants add their configured gateways. A workspace
journal includes storage access. Machine calls and credential issuers
handled by the server add no routes. HTTP paths and tool names remain
application-layer controls. All ready and still-in-use Kata revisions
share this network surface until retirement. A new revision can widen the
network for old pods. Retire unused revisions to remove their routes.
Molecule-only agents need no pod policy.

## SandboxClass

```yaml
spec:
  egress:
    - {destination: mirror.build.svc, port: 8080}
    - {destination: packages.example.org, port: 443}
    - {destination: 10.2.0.0/16, port: 123, protocol: UDP}
```

The independent `daimyo-sandbox-<class>` policy defaults to DNS only.
A class with swarm support adds the configured Git proxy (normally TCP
8082) only to swarm pods. Up to 128 exact destinations are supported.
Use a service in `name.namespace.svc[.cluster.local]` form, a fully
qualified domain name, an IP or a network-aligned CIDR. Ports are
1–65535 and default protocol is TCP. Wildcards are rejected.

## Installation and verification

1. Apply migration 0147 and the Agent and SandboxClass CRDs. Upgrade all
   controllers and executors before relying on mandatory placement.
   Verify the Cilium v2 API, DNS proxy, CoreDNS labels, enforcement mode,
   service port translations and the chart's task namespace bindings.
2. Set Helm `config.controller.grantEgress: true`. This installs baseline
   egress isolation immediately. Plan for interruption until policies
   converge. Check the generated policies and their Cilium status. Test
   allowed and forbidden destinations from representative pods. Verify
   sandbox isolation separately. Enabled classes wait for verified policy.
3. Remove any external org-wide task allowlist and overlapping allows.
   [Cilium policies are additive](https://docs.cilium.io/en/stable/security/policy/intro/).
   Confirm each reachable service actually enforces client credentials,
   including services sharing an allowed IP and port. Network rules alone
   cannot prove this. Check negative tests again after cutover.
4. Set `config.controller.egressEnforcementConfirmed: true` only after
   these checks. Both flags default to false. Check `EgressApplied` on the
   Agent and SandboxClass, then `MediatedEgress` on the Agent. Molecule can
   report mediation with `EgressApplied=False` and reason `NoPod`.

A successful API write alone cannot attest enforcement. The controller
checks policy content and positive Cilium status, refreshes at roughly
one minute intervals and expires database receipts after 150 seconds.
Drift detection is asynchronous. An unavailable API or missing positive
status withholds verification. Withdraw confirmation if any installation
assumption changes. With policy management off, existing cluster networking
governs traffic and Kata cannot satisfy a mandatory mediation requirement.
Disabling management leaves previously created Cilium policies in place.
