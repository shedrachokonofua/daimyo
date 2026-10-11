"""Fake LiteLLM admin API for the disposable aether e2e gate.

Implements exactly the three endpoints the broker's `ModelKeys` client uses
(`crates/daimyo-broker/src/model.rs`):

- `POST /key/generate` with `{max_budget?, duration, models, metadata}` ->
  `{key, token_id}`. The `key` is a random `sk-e2e-...` string; `token_id`
  is `e2e-<ulid>`-ish. Both are remembered in memory.
- `POST /key/delete` with `{keys: [...]}` -> `{deleted_keys: [...]}`.
  Unknown keys are tolerated (the broker treats a second revoke as success,
  but LiteLLM answers 200 with whatever it deleted).
- `GET /key/info?key=<id>` -> `{info: {spend: 0}}`. A zero reading is what
  LiteLLM shows before it flushes, so the broker records the task's ledger row
  provisional and the 5-minute sweep settles it at 0 (§8.4). Unknown keys 404
  (the sweep settles the row with the figure it has).

Plus an OpenAI-compatible stub the echo agent never calls in M1 (model
grants exist but the echo operation returns its input without calling a
model):

- `POST /v1/chat/completions` -> a minimal `choices[0].message` echo.

Authentication: the broker always sends `Authorization: Bearer <admin key>`;
this fake accepts any bearer (the real admin key is still mounted into the
server pod; the fake just does not check it). Logs never include keys.

Runs on port 4000 (the `fake-litellm` Service targets it).
"""

from __future__ import annotations

import secrets
import time
from typing import Any

from flask import Flask, jsonify, request

app = Flask(__name__)

# token_id -> {"key": ..., "spend": float, "metadata": {...}}
KEYS: dict[str, dict[str, Any]] = {}
# key secret -> token_id (so /key/info works with either form)
BY_SECRET: dict[str, str] = {}


@app.get("/healthz")
def healthz() -> Any:
    return jsonify({"status": "ok"})


@app.post("/key/generate")
def key_generate() -> Any:
    body = request.get_json(force=True, silent=True) or {}
    token_id = "e2e-%s" % secrets.token_hex(8)
    key = "sk-e2e-%s" % secrets.token_hex(16)
    KEYS[token_id] = {
        "key": key,
        "spend": 0.0,
        "created_at": time.time(),
        "max_budget": body.get("max_budget"),
        "duration": body.get("duration"),
        "models": body.get("models", []),
        "metadata": body.get("metadata", {}),
    }
    BY_SECRET[key] = token_id
    return jsonify({"key": key, "token_id": token_id})


@app.post("/key/delete")
def key_delete() -> Any:
    body = request.get_json(force=True, silent=True) or {}
    deleted = []
    for kid in body.get("keys", []):
        # The broker deletes by token_id, falling back to the raw key.
        token_id = kid if kid in KEYS else BY_SECRET.get(kid)
        if token_id is not None and token_id in KEYS:
            BY_SECRET.pop(KEYS[token_id]["key"], None)
            KEYS.pop(token_id)
            deleted.append(kid)
    return jsonify({"deleted_keys": deleted})


@app.get("/key/info")
def key_info() -> Any:
    kid = request.args.get("key", "")
    token_id = kid if kid in KEYS else BY_SECRET.get(kid)
    if token_id is None or token_id not in KEYS:
        return jsonify({"error": "unknown key"}), 404
    return jsonify({"info": {"spend": KEYS[token_id]["spend"]}})


@app.post("/v1/chat/completions")
def chat_completions() -> Any:
    body = request.get_json(force=True, silent=True) or {}
    messages = body.get("messages", [])
    last = messages[-1].get("content", "") if messages else ""
    model = body.get("model", "e2e-fake")
    return jsonify(
        {
            "id": "chatcmpl-e2e-%s" % secrets.token_hex(8),
            "object": "chat.completion",
            "created": int(time.time()),
            "model": model,
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": "e2e-echo: %s" % last},
                    "finish_reason": "stop",
                }
            ],
            "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
        }
    )


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=4000)
