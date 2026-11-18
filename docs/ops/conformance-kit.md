# Running the conformance kit

`daimyoctl conformance <image>@sha256:…` (§13.7) checks an agent image against
the contract. With `--runtime kubernetes` it runs the image as a pod beside
`daimyo-sidecar conformance`. From a laptop the kit port-forwards to that pod.
Inside the cluster it dials the pod IP instead, which is what a CI job or a
Job needs. This page covers the in-cluster run and, under "Run it from a
laptop", the docker runtime that needs no cluster.

`--agent agent.yaml` accepts the same Agent manifest as `agents apply` or
`kubectl apply`, including map-form grant auth such as
`auth: {taskToken: {audience: deskplane}}`. Conformance decodes the manifest
through JSON, matching the Kubernetes wire format; YAML enum tags are not
required.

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

## Run it from a laptop

`--runtime docker` (the default) starts the image with the local Docker
daemon beside the kit's fake Daimyo, sidecar and model, so it needs no
cluster access. It is how the `omp-dev` harness image was attested for org
personal on 2026-11-18:

```sh
mkdir -p "$HOME/.cache/daimyo-conformance"
TMPDIR="$HOME/.cache/daimyo-conformance" daimyoctl conformance \
  registry.example/daimyo-harness-omp-dev@sha256:… \
  --agent dev-agent.yaml \
  --sample-input 'chat={"prompt":"Reply with one short sentence."}' \
  --attest --org personal
```

- The kit bind-mounts files from `TMPDIR`. A Docker daemon that runs in a VM
  (colima) shares only part of the filesystem, and macOS's default `TMPDIR`
  under `/var/folders` is outside it: the run fails at `start` with `bind
  source path does not exist`. Point `TMPDIR` at a shared directory.
- A harness agent's operation needs `--sample-input`. The Agent CR carries
  no sample, and `stream:<operation>` fails with `"prompt" is a required
  property`.
- The fake model answers once with text, so a harness turn cannot be held
  open: `events` and `cancel` are skipped (7 passed, 0 failed, 2 skipped for
  `omp-dev`), and the report still posts as a pass.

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

## Agents that call other agents

An agent with `calls` (§6.1) delegates to its children, and the kit's fake
Daimyo API answers each child call. It answers with, in order:

1. the result `--call-result <agent>.<operation>=<json>` gives (repeatable).
   The spec file's `callResults` map is the same thing.
2. a sample of the callee's output schema, when the spec lists the callee in
   its `calls` with that schema (`calls: {echo.say: <output schema>}`). An
   Agent CR's `calls` names carry no schema, so the CR alone gives none.
3. nothing: the call is refused. The failed `stream:<operation>` check names
   the `--call-result` the callee needs when the spec lists the callee in
   `calls`, as an Agent CR does; list every callee the agent calls.

The kit never answers a child call with a made-up `{"ok": true}`. An agent may
still reject the result it is given; the check then fails on the agent's own
message.

```sh
daimyoctl conformance registry.example/caller@sha256:… \
  --agent caller.yaml \
  --call-result 'echo.say={"echo":{"text":"x"}}' \
  --runtime kubernetes --namespace seven30-tasks
```

In a Job (`deploy/conformance/kit-job.yaml`), pass the same flags in `args`.
`--runtime url` checks an agent that is already running and makes its own
child calls, so no call answer reaches it.
