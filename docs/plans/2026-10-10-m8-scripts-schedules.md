# M8 — Script Workflows

Built on `m8-script-workflows` against spec §11.5. Schedules are a separate slice.

## What shipped

- `Workflow.spec.script` (`crates/daimyo-types/src/crd.rs`): exactly one of `steps` and `script`. `script.source` is inline code or a ConfigMap key, `language` is `typescript` (default) or `python`, with `phases` and `concurrency` (default 16). The Workflow CRD was regenerated.
- A script run is an ordinary workflow run whose one graph step is the built-in `workflow-runner` job. `crates/daimyo-workflow/src/script.rs` records every `agent`, `approval` and `sleep` call as a workflow-step row through the graph engine's own insert, completion, approval and timer paths. The step path is `<phase>/<index>` (the phase is `.` at the top) or `<phase>/<caller key>`.
- Replay: a repeated report of the same call returns the stored result and starts nothing. A different call that resolves to a key already used is `invalid-input` (`script-key-reused`).
- Admission: `run_script` stores an ad-hoc script as a workflow and starts it; `save_script` copies a run's script onto a named workflow.
- REST: `POST /v1/orgs/{org}/projects/{project}/workflow-scripts:run` and `:save`, plus the runner's `script-calls` report and poll routes. MCP: `workflow_run_script`, `workflow_save`. CLI: `daimyoctl workflows watch`, `run`, `save`.
- `harness/workflow-runner`: the Bun image (Python interpreter included) running `sdk/typescript/daimyo-agent-sdk/src/workflow-runner.ts`, which installs the SDK globals (`agent`, `parallel`, `approval`, `sleep`, `phase`, `log`, `fail`) and seeds `Date.now` and `Math.random`. Built by `build:workflow-runner`, added to `tag-unchanged`.

## Tests

`crates/daimyo-workflow/tests/script.rs`: replay after a crash starts no second task; an approval inside a script resolves to its decision; a timer waits until it is due; a reused key is an error.

## Not done here

Schedules (§12.6) belong to the schedules slice. The aether verification (echo twice with an approval between, killed mid-run, resumed without duplicate calls) follows the push.
