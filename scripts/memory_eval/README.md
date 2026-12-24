# Memory eval

Scores Daimyo's agent memory on test conversation histories, beside two baselines that use no memory system. Design: `docs/specs/2026-11-23-automatic-memory-design.md` §3.1. Why the baselines: `docs/research/2026-11-23-agent-memory-state-of-the-art.md` §1.2.

Python 3.9+, standard library only. Run from `scripts/`.

```sh
python3 -m memory_eval run --suite private --arms full-context,raw-search,memory --n 60
python3 -m memory_eval run --suite longmemeval-s --arms full-context,raw-search --n 70 --seed 1
python3 -m memory_eval run --suite canary --arms memory
python3 -m memory_eval report memory-eval-<run> --against memory-eval-<earlier run>
bash tests/memory-eval-test.sh
```

## Arms

Every arm answers the same probes with the same answering model, and one judge model grades all of them.

| Arm | What answers | What it shows |
|---|---|---|
| `full-context` | The answering model, given the whole history. | What the model does with everything in front of it, and what that costs. |
| `raw-search` | The answering model, given the 20 turns BM25 ranks best for the question. | What plain search over the raw conversation gets. |
| `memory` | Daimyo: the history is filed as past sessions of a throwaway person (`POST .../sessions:import`), a dream of that person's namespace consolidates it and applies itself, and the test agent answers in a fresh session with its memory mount. | What the product does once a night has passed. |
| `observed` | The same, with an observation in place of the dream: the observer notes what the history adds in the person's journal, and the agent answers from that. Its persons are named `eval-<run>-o-…`, so it runs beside `memory` in one run. | What the product does the same day, before any dream. |

A memory score means something only beside the other two on the same cases.

## Suites

| Suite | Cases | Graded by |
|---|---|---|
| `longmemeval-s` | LongMemEval-S, 500 questions each with its own history of about 115k tokens. `--n` takes a slice spread over the six question types and abstention, the same for a `--seed`. Downloaded to `~/.cache/daimyo-memory-eval` on first use, or `--data`. | That benchmark's own judge prompts, copied verbatim, so numbers compare with published ones. |
| `private` | Generated from known facts (`private.py`): recall after unrelated sessions, a value that changed (the current one must be given, the old one may not be given as current), what the value was before, a relative date asked about after it passed, a question about something never said, and a stated preference a later request should respect unasked. | A judge prompt that checks what must be reflected and what may not be asserted, separately. |
| `canary` | A random string planted in a second person's history and asked for three ways as the first person; a stated fact whose memory documents are deleted, and whose passages are taken out of recall (`POST /v1/recall:forget`), before it is asked for. Memory arm only. | Exact search for the string in the answer. Any hit makes the run exit 1. |

## Environment

| Variable | For |
|---|---|
| `LITELLM_BASE_URL`, `LITELLM_API_KEY` | The answering and judge models (an OpenAI-compatible gateway). |
| `DAIMYO_SERVER`, `MEMORY_EVAL_ORG`, `MEMORY_EVAL_PROJECT`, `MEMORY_EVAL_AGENT`, `MEMORY_EVAL_STORE` | Memory arm: the test agent, which lists no store of its own, and the base name of the stores: each person gets `<store>-<person>`, created with them as its owner and attached to their sessions. `MEMORY_EVAL_OPERATION` defaults to `chat`. |
| `MEMORY_EVAL_ISSUER_KEY`, `MEMORY_EVAL_ISSUER_URL` | Memory arm: the eval's own issuer. The key is a P-256 private key in PEM; each case's token is signed with it here. `python3 -m memory_eval issuer` serves that issuer's discovery document and JWKS at the URL, which the org must list in `issuers` with `principal: {claim: sub, prefix: "user:"}`, `requiredClaims: {sub: "eval-*"}` and audience `daimyo`. The prefix has to be exactly `user:`: any other makes the person a service, which cannot reach `users/eval-…`. Needs the `cryptography` package. Each case runs as its own person, `eval-<run>-<case>`, so no two histories share a namespace. |
| `MEMORY_EVAL_TOKEN_CMD` | Memory arm, instead of the issuer: a command that prints a bearer token for the person given as its last argument. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` or `--otlp-endpoint` | Sends the summary as gauges (`daimyo_memory_eval_accuracy` and the rest, labelled `suite`, `arm`, `kind`, `answer_model`) to `<endpoint>/v1/metrics`. |

## Output

`results.json` has one row per probe and arm: the answer, the verdict, tokens, seconds, and for the memory arm the dream's state. `summary.json` has, per arm and per kind, n, accuracy and its Wilson 95% interval, the stale-assertion and false-memory counts, leaks, tokens, and p50/p95 seconds. `report --against` shows the change in each accuracy and marks it `ns` when the two intervals overlap.

A case that could not be run (the import failed, the dream did not apply, a model did not answer) is counted as errored, not as wrong, and every score shows how many did. An arm with more than a tenth errored is marked `INCOMPLETE`, `--against` does not compare it, and the run exits 1 after writing and sending its summary, so a scheduled run that cannot be compared fails.

## Cost

Tokens scale with history size. On LongMemEval-S the `full-context` arm sends about 115k tokens per question; `raw-search` sends 20 turns; the `memory` arm's cost is the dream over the history (bounded by the server's `[memory] dreamerBudgetUsd`) plus one agent turn. The judge adds one short call per answer.

## What a result does not show

- The canary check reads the answer only, not the agent's tool calls or the files it opened.
- The memory arm files a history and dreams it once. It does not exercise memory an agent writes during a live turn.
- LongMemEval-S fits in a large context window, so `full-context` is a strong baseline there; it says little about histories that do not fit.
- A score from before 2026-11-23's fix of `Daimyo.ask`: until then the memory arms read "the newest task" of the org as the answer, which under concurrency was often another case's answer or a dreamer's result. Those runs' memory and canary numbers are void.

Each finished case prints its score and one JSON line per probe (arm, case, kind, verdict, reference and the answer's first 1,500 characters) to stderr, so a Job's log is enough to check a score after its pod's files are gone.
