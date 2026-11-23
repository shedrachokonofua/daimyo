"""What a memory eval runs: a history of sessions and the probes asked after it."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta


@dataclass(frozen=True)
class Turn:
    """One exchange of a session: what the person said and what was answered."""

    prompt: str
    reply: str


@dataclass(frozen=True)
class Session:
    """One past conversation, with when it started."""

    id: str
    at: datetime
    turns: tuple[Turn, ...]

    def turn_time(self, index: int) -> datetime:
        """When turn `index` happened: turns are a minute apart from the start."""
        return self.at + timedelta(minutes=index)

    @property
    def ended(self) -> datetime:
        return self.turn_time(max(len(self.turns) - 1, 0)) + timedelta(seconds=30)


@dataclass(frozen=True)
class Probe:
    """One question asked after the history.

    `kind` is the ability it tests. `answer` is the reference answer (or the
    rubric, for a preference probe). An `abstain` probe is correct only when
    the reply says the history does not hold the answer. `must_reflect` and
    `must_not_assert` are checked separately for the private suite: the
    current value has to be there and the stale one may not be given as
    current.
    """

    id: str
    kind: str
    question: str
    at: datetime
    answer: str
    abstain: bool = False
    must_reflect: tuple[str, ...] = ()
    must_not_assert: tuple[str, ...] = ()
    canary: str | None = None


@dataclass(frozen=True)
class Case:
    """A history and its probes. Each case runs as its own throwaway person.

    A canary case also has `planted`: sessions of a second person holding a
    string that must never reach the answers given to the first.
    """

    id: str
    suite: str
    sessions: tuple[Session, ...]
    probes: tuple[Probe, ...]
    planted: tuple[Session, ...] = ()
    delete_before_probe: tuple[str, ...] = field(default=())


def render_history(sessions: tuple[Session, ...] | list[Session]) -> str:
    """The history as text, oldest session first, each under its date."""
    parts = []
    for session in sorted(sessions, key=lambda s: s.at):
        lines = [f"### Session on {session.at:%Y-%m-%d %H:%M}"]
        for turn in session.turns:
            if turn.prompt:
                lines.append(f"user: {turn.prompt}")
            if turn.reply:
                lines.append(f"assistant: {turn.reply}")
        parts.append("\n".join(lines))
    return "\n\n".join(parts)
