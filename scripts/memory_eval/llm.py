"""A chat client for an OpenAI-compatible gateway, with what each call cost."""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from dataclasses import dataclass


@dataclass(frozen=True)
class Reply:
    """A model's answer and the tokens and seconds it took."""

    text: str
    tokens_in: int = 0
    tokens_out: int = 0
    seconds: float = 0.0
    calls: int = 1


class LlmError(RuntimeError):
    """The gateway did not answer after the retries."""


class Llm:
    """`POST {base}/chat/completions`. Retries rate limits and server errors.

    The token limit is generous because a reasoning model spends it on
    thinking before it writes: with a small limit it answers nothing. An
    empty answer is an error, never a wrong answer.
    """

    def __init__(self, base_url: str, api_key: str, retries: int = 5, timeout: float = 600.0) -> None:
        self.url = base_url.rstrip("/") + "/chat/completions"
        self.api_key = api_key
        self.retries = retries
        self.timeout = timeout

    def chat(self, model: str, prompt: str, max_tokens: int = 4096) -> Reply:
        body = json.dumps(
            {
                "model": model,
                "messages": [{"role": "user", "content": prompt}],
                "temperature": 0,
                "max_tokens": max_tokens,
            }
        ).encode()
        started = time.monotonic()
        error: Exception | None = None
        for attempt in range(self.retries):
            request = urllib.request.Request(
                self.url,
                data=body,
                headers={"Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json"},
            )
            try:
                with urllib.request.urlopen(request, timeout=self.timeout) as response:
                    payload = json.load(response)
            except urllib.error.HTTPError as err:
                if err.code != 429 and err.code < 500:
                    raise LlmError(f"{model}: HTTP {err.code}: {err.read()[:300]!r}") from err
                error = err
            except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as err:
                error = err
            else:
                usage = payload.get("usage") or {}
                choice = payload["choices"][0]
                text = (choice["message"].get("content") or "").strip()
                if not text:
                    raise LlmError(f"{model}: empty answer (finish reason {choice.get('finish_reason')})")
                return Reply(
                    text=text,
                    tokens_in=int(usage.get("prompt_tokens") or 0),
                    tokens_out=int(usage.get("completion_tokens") or 0),
                    seconds=time.monotonic() - started,
                )
            time.sleep(min(60.0, 2.0**attempt))
        raise LlmError(f"{model}: no answer after {self.retries} tries: {error}")
