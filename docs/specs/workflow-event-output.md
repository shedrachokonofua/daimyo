# Large values in workflow events

A workflow event is one broker message, and the broker refuses a message above
1,048,576 bytes. The database stores step outputs and errors whole. Events carry
them within the limits below.

## Step output (`daimyo.workflow.step.v1`)

The size of an output is the number of UTF-8 bytes of its compact JSON text,
quotes and escapes included.

- At most 983,040 bytes: `data.output` is the value. There is no
  `data.outputRef`. A missing output is `null`, also without `outputRef`.
- More than 983,040 bytes: `data.output` is `null` and `data.outputRef` says
  where to read the value.

| `outputRef` field | Meaning |
| --- | --- |
| `path` | Relative `GET` path on the Daimyo API. It carries no credentials. |
| `bytes` | Size of the value's compact JSON text in bytes. |
| `visit` | Machine visit references only: the visit's `state.visit` number. |

Both reads need `workflow::read` on the run. A duplicate delivery of an event
resolves to the same stored value.

### Step results

```json
{
  "workflowRunId": "run123",
  "stepPath": "map/item[2]",
  "type": "call",
  "state": "succeeded",
  "attempt": 2,
  "output": null,
  "error": null,
  "outputRef": {
    "path": "/v1/workflow-runs/run123/steps/output?stepPath=map%2Fitem%5B2%5D&attempt=2",
    "bytes": 2097154
  }
}
```

`GET` the path. The response is `{"output": ..., "error": ...}` for exactly that
step path and attempt. The path is already encoded; use it as it is.

### Machine visits

A `running` event of a machine step reports the visit that the transition
appended. When it is too large, `path` names the run, not the step output route:

```json
{
  "workflowRunId": "run123",
  "stepPath": "machine",
  "attempt": 2,
  "output": null,
  "outputRef": { "path": "/v1/workflow-runs/run123", "bytes": 1100000, "visit": 3 }
}
```

The visit is selected by four values: `workflowRunId`, `stepPath`, `attempt` and
`outputRef.visit`.

1. `GET outputRef.path`.
2. Take the one `steps[]` record whose `path` equals `stepPath` and whose
   `attempt` equals `attempt`.
3. Take the one `input.visits[]` entry whose `state.visit` equals
   `outputRef.visit`. The whole entry is the value.

If a step or a visit matches nothing, or more than one record, the reference is
unresolved. Do not choose by position, by size or by being the latest.

## Errors

`data.error` of a step event and `data.failure` of a `daimyo.workflow.run.v1`
event hold at most 8,192 UTF-8 bytes. A longer string is cut between characters
and ends with `...[truncated]`, which counts toward the limit. The step output
route returns a step's complete error.

## Compatibility and upgrade order

`outputRef` is an added field of the v1 event. Small events and events published
earlier are unchanged. A reader that ignores `outputRef` sees a `null` output
for a large value.

A release that emits references needs the step output route and the
`steps[].attempt` field on every API replica that serves readers. Upgrade in two
steps:

1. Deploy the release that serves the reads and wait until every replica runs
   it.
2. Deploy the release that emits references.

Roll back no further than the first release while references can still be read.
A fresh installation can start at the second release.
