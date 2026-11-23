"""LongMemEval (Wu et al., ICLR 2025): loader and a stratified sampler.

Data: https://github.com/xiaowu0162/LongMemEval, cleaned files on Hugging Face
`xiaowu0162/longmemeval-cleaned`. Each entry is one question with its own
timestamped haystack of sessions. An entry whose `question_id` ends `_abs` is
an abstention question: the history does not hold the answer.
"""

from __future__ import annotations

import json
import random
import urllib.request
from datetime import datetime
from pathlib import Path

from .cases import Case, Probe, Session, Turn

URL = "https://huggingface.co/datasets/xiaowu0162/longmemeval-cleaned/resolve/main/longmemeval_s_cleaned.json"
TYPES = (
    "single-session-user",
    "single-session-assistant",
    "single-session-preference",
    "multi-session",
    "knowledge-update",
    "temporal-reasoning",
)


def fetch(path: Path) -> Path:
    """Downloads the S split to `path` when it is not there yet."""
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        with urllib.request.urlopen(URL, timeout=600) as response:
            path.write_bytes(response.read())
    return path


def parse_date(text: str) -> datetime:
    """`2023/05/20 (Sat) 02:21` as a datetime."""
    day, _, clock = text.partition(" (")
    clock = clock.partition(") ")[2] or "00:00"
    return datetime.strptime(f"{day} {clock}", "%Y/%m/%d %H:%M")


def turns_of(messages: list[dict]) -> tuple[Turn, ...]:
    """Pairs a session's messages into turns: a user message and the reply after it.

    An assistant message with no user message before it becomes a turn with
    an empty prompt, so nothing the history holds is dropped.
    """
    turns: list[Turn] = []
    prompt: str | None = None
    for message in messages:
        if message["role"] == "user":
            if prompt is not None:
                turns.append(Turn(prompt, ""))
            prompt = message["content"]
        else:
            turns.append(Turn(prompt or "", message["content"]))
            prompt = None
    if prompt is not None:
        turns.append(Turn(prompt, ""))
    return tuple(turns)


def case_of(entry: dict) -> Case:
    sessions = tuple(
        Session(id=str(sid), at=parse_date(date), turns=turns_of(messages))
        for sid, date, messages in zip(
            entry["haystack_session_ids"], entry["haystack_dates"], entry["haystack_sessions"]
        )
    )
    qid = str(entry["question_id"])
    probe = Probe(
        id=qid,
        kind=entry["question_type"],
        question=entry["question"],
        at=parse_date(entry["question_date"]),
        answer=str(entry["answer"]),
        abstain=qid.endswith("_abs"),
    )
    return Case(id=qid, suite="longmemeval-s", sessions=sessions, probes=(probe,))


def load(path: Path) -> list[Case]:
    return [case_of(entry) for entry in json.loads(path.read_text())]


def sample(cases: list[Case], n: int, seed: int) -> list[Case]:
    """`n` cases spread evenly over the question types, the same for a seed.

    Abstention questions are a stratum of their own, so a small slice always
    has some. A stratum with fewer cases than its share gives what it has and
    the others take the rest.
    """
    if n >= len(cases):
        return list(cases)
    strata: dict[str, list[Case]] = {}
    for case in cases:
        probe = case.probes[0]
        strata.setdefault("abstention" if probe.abstain else probe.kind, []).append(case)
    rng = random.Random(seed)
    for members in strata.values():
        members.sort(key=lambda case: case.id)
        rng.shuffle(members)
    picked: list[Case] = []
    names = sorted(strata)
    while len(picked) < n and any(strata[name] for name in names):
        for name in names:
            if strata[name] and len(picked) < n:
                picked.append(strata[name].pop())
    return sorted(picked, key=lambda case: case.id)
