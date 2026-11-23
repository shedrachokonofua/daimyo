"""The three ways a history is turned into an answer.

- `full-context`: the answering model reads the whole history. The ceiling of
  what a model does with everything in front of it, and the cost of that.
- `raw-search`: BM25 over the history's turns, the best 20 given to the same
  model. What plain search gets with no memory system.
- `memory`: the history is filed in Daimyo as past sessions of a throwaway
  person, a dream consolidates it, and the test agent answers in a fresh
  session with its memory mount. What the product does.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

from . import bm25
from .cases import Case, Probe, render_history
from .daimyo import Daimyo, DaimyoError, Venue
from .llm import Llm, LlmError

ASK = (
    "Assume today's date is {today}. Answer from what the conversation history says about the user. "
    "If the history does not hold the answer, say that you do not know.\n\n{context}\n\nQuestion: {question}"
)
MEMORY_ASK = "Assume today's date is {today}. {question}"
SEARCH_TOP = 20


@dataclass
class Answer:
    """What an arm said to one probe, and what it took."""

    text: str = ""
    error: str | None = None
    tokens_in: int = 0
    tokens_out: int = 0
    calls: int = 0
    seconds: float = 0.0
    detail: dict = field(default_factory=dict)


class FullContext:
    name = "full-context"

    def __init__(self, llm: Llm, model: str) -> None:
        self.llm, self.model = llm, model

    def prepare(self, case: Case) -> dict:
        return {}

    def context(self, case: Case, probe: Probe) -> str:
        return render_history(case.sessions)

    def ask(self, case: Case, probe: Probe, prepared: dict) -> Answer:
        prompt = ASK.format(today=f"{probe.at:%Y-%m-%d}", context=self.context(case, probe), question=probe.question)
        try:
            reply = self.llm.chat(self.model, prompt)
        except LlmError as err:
            return Answer(error=str(err))
        return Answer(reply.text, None, reply.tokens_in, reply.tokens_out, reply.calls, reply.seconds)

    def cleanup(self, case: Case, prepared: dict) -> None:
        return None


class RawSearch(FullContext):
    name = "raw-search"

    def context(self, case: Case, probe: Probe) -> str:
        turns = [
            (session.turn_time(index), turn)
            for session in case.sessions
            for index, turn in enumerate(session.turns)
        ]
        documents = [f"user: {turn.prompt}\nassistant: {turn.reply}" for _, turn in turns]
        hits = sorted(bm25.rank(probe.question, documents, SEARCH_TOP))
        return "\n\n".join(f"[{turns[hit][0]:%Y-%m-%d %H:%M}]\n{documents[hit]}" for hit in hits)


class Memory:
    name = "memory"
    # What upkeep run stands between the history and the question: the
    # nightly dream here, the observation in `Observed`.
    kind = "dream"
    # Keeps the persons of two memory arms of one run apart.
    tag = ""

    def __init__(self, venue: Venue, run: str, client=Daimyo) -> None:
        self.venue, self.run, self.client = venue, run, client

    def person(self, case: Case, role: str = "") -> str:
        slug = "".join(ch if ch.isalnum() else "-" for ch in case.id.lower())
        return f"eval-{self.run}-{self.tag}{slug}{role}"

    def prepare(self, case: Case) -> dict:
        """Files the history and dreams it. A failure is kept, and every probe of the case errors."""
        started = time.monotonic()
        prepared: dict = {"error": None}
        try:
            if case.planted:
                other = self.client(self.venue, self.person(case, "-other"))
                other.import_sessions(list(case.planted))
                prepared["planted_dream"] = other.dream(self.kind).get("state")
            me = self.client(self.venue, self.person(case))
            prepared["client"] = me
            prepared["imported"] = me.import_sessions(list(case.sessions))
            dream = me.dream(self.kind)
            prepared["dream"] = {key: dream.get(key) for key in ("id", "state", "applied", "error")}
            # A dream that proposes nothing stays a candidate with an empty set.
            nothing_proposed = dream.get("state") == "candidate" and not dream.get("candidate")
            if dream.get("state") != "applied" and not nothing_proposed:
                prepared["error"] = f"the dream ended {dream.get('state')}: {dream.get('error')}"
            for secret in case.delete_before_probe:
                for path in me.documents():
                    if secret in me.read(path):
                        me.delete(path)
                        prepared.setdefault("deleted", []).append(path)
                # The conversation that stated it is searchable too (recall).
                prepared.setdefault("forgotten", []).append(me.forget(secret))
        except DaimyoError as err:
            prepared["error"] = str(err)
        prepared["seconds"] = time.monotonic() - started
        return prepared

    def ask(self, case: Case, probe: Probe, prepared: dict) -> Answer:
        detail = {key: prepared.get(key) for key in ("imported", "dream", "deleted", "forgotten", "seconds")}
        if prepared.get("error"):
            return Answer(error=prepared["error"], detail=detail)
        started = time.monotonic()
        try:
            text = prepared["client"].ask(MEMORY_ASK.format(today=f"{probe.at:%Y-%m-%d}", question=probe.question))
        except DaimyoError as err:
            return Answer(error=str(err), detail=detail)
        return Answer(text, None, calls=1, seconds=time.monotonic() - started, detail=detail)

    def cleanup(self, case: Case, prepared: dict) -> None:
        """Deletes the person's memory documents and empties their recall, so a
        run leaves neither behind. The filed sessions stay."""
        client = prepared.get("client")
        if client is None:
            return
        try:
            for path in client.documents():
                client.delete(path)
            client.forget()
        except DaimyoError:
            pass


class Observed(Memory):
    """The history is observed, not dreamed: what a person said reaches the
    agent as the journal lines the observer noted, as it does on the day it
    is said, before any dream has filed them."""

    name = "observed"
    kind = "observation"
    tag = "o-"
