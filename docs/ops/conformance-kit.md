# Running the conformance kit in-cluster

`daimyoctl conformance <image>@sha256:…` (§13.7) checks an agent image against
the contract. With `--runtime kubernetes` it runs the image as a pod beside
`daimyo-sidecar conformance`. From a laptop the kit port-forwards to that pod.
Inside the cluster it dials the pod IP instead, which is what a CI job or a
Job needs. This page covers the in-cluster run.

The kit reaches the agent pod on port 8080. The chart's tasks NetworkPolicy
(`deploy/helm/daimyo/templates/networkpolicy.yaml`) admits ingress on 8080 to
every pod in `<org>-tasks` from `daimyo-system`, which is how the engine
reaches task pods. Conformance agent pods are not engine pods, so the chart
also renders `allow-conformance-kit` in each `<org>-tasks` namespace:

| Pod | Label | Policy effect |
|---|---|---|
| conformance agent (`daimyo-conformance-<id>`, created by the kit) | `daimyo.shdr.ch/conformance-agent: "true"` | selected by `allow-conformance-kit` |
| the kit itself, run in-cluster | `daimyo.shdr.ch/conformance-kit: "true"` | admitted to 8080 of the agent pods in the same namespace |

Without that rule the kit's readiness probe times out (`readiness FAIL after
120 s`) even though the agent is up. The kit must therefore run in the org's
tasks namespace, `<org>-tasks`, the namespace the rule covers. Another
namespace gets no ingress from the kit, by design.

## Run it as a Job

`deploy/conformance/kit-job.yaml` is a complete template: a ServiceAccount, a
RoleBinding to the release's tasks Role (`<release>-tasks`, which grants pods,
pods/exec, pods/log and the grant Secrets and ConfigMaps in the namespace),
and the Job. Replace the placeholders:

- `seven30` with the org, in the namespace and `--org` (the namespace is
  `<org>-tasks`);
- `daimyo-tasks` with `<release>-tasks` for your Helm release;
- both `replace-with-digest` values with the pinned digests of `daimyoctl` and
  the agent image (the kit refuses an image not pinned to a digest with
  `--attest`);
- `DAIMYO_SERVER` with the API URL.

The Job's pod template carries the kit label, and the kit's own container
declares resource limits, which the `<org>-tasks` ResourceQuota requires.

Create the token Secret the Job reads first. It holds a token that may post
attestations for the org (`attestation::write`, granted to org services in the
baseline policies):

```sh
kubectl -n seven30-tasks create secret generic conformance-kit-token \
  --from-literal=token="$TOKEN"
kubectl apply -f deploy/conformance/kit-job.yaml
kubectl -n seven30-tasks logs -f job/conformance-kit
```

The kit exits 0 only when every check passes; the attestation is posted with
`--attest` either way, so a failing run is recorded as `result: fail`.

## Checking the policy

```sh
sh deploy/helm/networkpolicy-test.sh
```

renders the chart and asserts both policies in every tasks namespace.
`kubectl -n seven30-tasks get networkpolicy` shows `allow-daimyo-engine` and
`allow-conformance-kit` on a live cluster.

## Troubleshooting

- `readiness FAIL after 120 s`, and the agent pod is `Running`: the kit pod is
  not labelled `daimyo.shdr.ch/conformance-kit: "true"`, or it runs outside
  `<org>-tasks`, or the chart predates `allow-conformance-kit`.
- `no kubernetes cluster is reachable`: the Job's ServiceAccount is missing or
  its token is not mounted; the kit uses the in-cluster config.
- `forbidden` on pods or secrets: the RoleBinding names the wrong Role or the
  wrong ServiceAccount.
