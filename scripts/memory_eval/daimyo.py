"""The Daimyo API calls the memory arm makes, as one person."""

from __future__ import annotations

import json
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass

from .cases import Session

SETTLED = {"candidate", "applied", "denied", "failed", "canceled"}
ENDED = {"succeeded", "failed", "canceled", "expired"}
IMPORT_BATCH = 50


class DaimyoError(RuntimeError):
    """A Daimyo request failed, or something did not finish in time."""

    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


PERSON_PREFIX = "eval-"


@dataclass(frozen=True)
class Venue:
    """Where the eval runs: the org, the test agent and the store it mounts per user.

    A person's token comes from `issuer` (the eval's own key, signed here) or
    from `token_cmd` (a command given the person as its last argument).
    """

    server: str
    org: str
    project: str
    agent: str
    operation: str
    store: str
    token_cmd: str | None = None
    issuer: object | None = None

    def token(self, person: str) -> str:
        """A bearer token for `person`."""
        if self.issuer is not None:
            # The org takes the token's `sub` as the user and accepts only `eval-*`.
            return self.issuer.token(person)
        if not self.token_cmd:
            raise DaimyoError("neither MEMORY_EVAL_ISSUER_KEY nor MEMORY_EVAL_TOKEN_CMD is set")
        done = subprocess.run(f"{self.token_cmd} {person}", shell=True, capture_output=True, text=True, timeout=60)
        if done.returncode != 0 or not done.stdout.strip():
            raise DaimyoError(f"the token command failed for {person}: {done.stderr.strip()[:200]}")
        return done.stdout.strip()


class Daimyo:
    """One person's calls. Every request carries that person's token."""

    def __init__(self, venue: Venue, person: str, token: str | None = None) -> None:
        self.venue = venue
        self.person = person
        self._token = token or venue.token(person)

    @property
    def store(self) -> str:
        """This person's own memory store: the venue's store name with the person's.

        A person's memory is a store of its own, attached to each session by
        whoever creates it. The server no longer picks it from who called.
        """
        return f"{self.venue.store}-{self.person}"

    def _call(self, method: str, path: str, body: object | None = None, headers: dict | None = None, raw: bytes | None = None):
        data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
        request = urllib.request.Request(self.venue.server.rstrip("/") + path, data=data, method=method)
        request.add_header("Authorization", f"Bearer {self._token}")
        if data is not None:
            request.add_header("Content-Type", "text/markdown" if raw is not None else "application/json")
        for name, value in (headers or {}).items():
            request.add_header(name, value)
        try:
            with urllib.request.urlopen(request, timeout=120) as response:
                payload = response.read()
        except urllib.error.HTTPError as err:
            raise DaimyoError(f"{method} {path}: HTTP {err.code}: {err.read()[:300]!r}", err.code) from err
        except (urllib.error.URLError, TimeoutError) as err:
            raise DaimyoError(f"{method} {path}: {err}") from err
        if not payload:
            return None
        try:
            return json.loads(payload)
        except json.JSONDecodeError:
            return payload.decode(errors="replace")

    def import_sessions(self, sessions: list[Session]) -> int:
        """Files `sessions` as closed sessions of this person; returns how many."""
        v = self.venue
        # A store is created explicitly and must exist before anything is filed under it.
        self.ensure_store()
        path = f"/v1/orgs/{v.org}/projects/{v.project}/agents/{v.agent}/sessions:import"
        done = 0
        for start in range(0, len(sessions), IMPORT_BATCH):
            batch = sessions[start : start + IMPORT_BATCH]
            body = {
                "operation": v.operation,
                # The conversations belong to this person's store: its dream reads them.
                "memory": [self.store],
                "sessions": [
                    {
                        "createdAt": _rfc3339(session.at),
                        "endedAt": _rfc3339(session.ended),
                        "turns": [
                            {"at": _rfc3339(session.turn_time(index)), "prompt": turn.prompt, "reply": turn.reply}
                            for index, turn in enumerate(session.turns)
                        ],
                    }
                    for session in batch
                ]
            }
            answer = self._call("POST", path, body)
            done += len((answer or {}).get("sessions") or [])
        return done

    def ensure_store(self) -> None:
        """Makes sure this person's store exists and that only the eval dreams it.

        The daily upkeep dream is turned off for the store: the eval starts each person's
        dream itself, and a throwaway person whose dream failed should not be dreamed again
        every day for a month.
        """
        v = self.venue
        upkeep = {"dream": False}
        try:
            self._call(
                "POST",
                f"/v1/orgs/{v.org}/memory-stores",
                {"name": self.store, "project": v.project, "owner": self.person, "upkeep": upkeep},
            )
        except DaimyoError as err:
            if "HTTP 409" not in str(err):
                raise
            self._call("PATCH", f"/v1/memory-stores/{self.store}?org={v.org}", {"upkeep": upkeep})

    def dream(self, kind: str = "dream", timeout: float = 5 * 3600.0) -> dict:
        """Starts a dream, or with `kind` "observation" an observation, of this
        person's store that applies itself; waits until it settles."""
        v = self.venue
        body = {"autoApply": True}
        if kind != "dream":
            body["kind"] = kind
        started = self._call("POST", f"/v1/memory-stores/{self.store}:dream?org={v.org}", body)
        deadline = time.monotonic() + timeout
        dream = started
        waited_for_apply = 0
        while True:
            # A set that applies itself is a candidate for the instant between
            # its check being recorded and its apply claiming it.
            about_to_apply = dream.get("state") == "candidate" and dream.get("candidate") and waited_for_apply < 6
            if dream.get("state") in SETTLED and not about_to_apply:
                return dream
            if time.monotonic() > deadline:
                raise DaimyoError(f"dream {started.get('id')} did not settle in {timeout:.0f}s")
            waited_for_apply += 1 if about_to_apply else 0
            time.sleep(10)
            dream = self._call("GET", f"/v1/memory-dreams/{started['id']}?org={v.org}")

    def ask(self, prompt: str, timeout: float = 900.0) -> str:
        """Asks in a fresh session and returns the answer text; closes the session.

        The answer is read from the task the message route returns for the
        turn. `GET /v1/tasks` has no session filter: reading "the newest task"
        from it gave whichever task of the org ended last, another case's
        answer or a dreamer's result, and every memory score before
        2026-11-23 was graded on that.
        """
        v = self.venue
        created = self._call(
            "POST",
            f"/v1/orgs/{v.org}/projects/{v.project}/agents/{v.agent}/sessions",
            {"operation": v.operation, "idleTtl": "15m", "memory": [self.store]},
            headers={"Idempotency-Key": f"memory-eval-{uuid.uuid4()}"},
        )
        session = created["id"]
        try:
            turn = self._call(
                "POST",
                f"/v1/sessions/{session}/messages?org={v.org}",
                {"input": {"prompt": prompt}},
                headers={"Idempotency-Key": f"memory-eval-{uuid.uuid4()}"},
            )
            task = turn["task"]["id"]
            deadline = time.monotonic() + timeout
            while True:
                state = self._call("GET", f"/v1/tasks/{task}?org={v.org}")
                if state.get("state") in ENDED:
                    if state["state"] != "succeeded":
                        raise DaimyoError(f"the turn {task} of session {session} ended {state['state']}")
                    result = state.get("result")
                    return (result.get("text") if isinstance(result, dict) else result) or ""
                if time.monotonic() > deadline:
                    raise DaimyoError(f"the turn {task} of session {session} did not answer in {timeout:.0f}s")
                time.sleep(5)
        finally:
            try:
                self._call("POST", f"/v1/sessions/{session}:close?org={v.org}")
            except DaimyoError:
                pass

    def documents(self) -> list[str]:
        v = self.venue
        listed = self._call("GET", f"/v1/memory-stores/{self.store}/memories?org={v.org}")
        return [item["path"] for item in (listed or {}).get("items") or []]

    def read(self, path: str) -> str:
        v = self.venue
        quoted = urllib.parse.quote(path)
        return str(self._call("GET", f"/v1/memory-stores/{self.store}/memories/{quoted}?org={v.org}"))

    def delete(self, path: str) -> None:
        v = self.venue
        quoted = urllib.parse.quote(path)
        self._call("DELETE", f"/v1/memory-stores/{self.store}/memories/{quoted}?org={v.org}")

    def forget(self, containing: str | None = None) -> dict | None:
        """Takes every passage holding `containing` out of this person's recall,
        or with none given every passage there is.

        `None` when the server has no recall (it answers 404 or 405), which is
        a server from before recall and so one with nothing to forget from.
        """
        body = {"containing": containing} if containing is not None else {"everything": True}
        try:
            return self._call("POST", f"/v1/recall:forget?org={self.venue.org}", body)
        except DaimyoError as err:
            if err.status in (404, 405):
                return None
            raise


def _rfc3339(at) -> str:
    return at.strftime("%Y-%m-%dT%H:%M:%SZ")
