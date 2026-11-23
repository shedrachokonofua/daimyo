"""Runs cases through arms and grades the answers."""

from __future__ import annotations

import json
import sys
from concurrent.futures import ThreadPoolExecutor

from . import judge
from .cases import Case
from .llm import Llm, LlmError


def run_case(case: Case, arm, judge_llm: Llm, judge_model: str) -> list[dict]:
    """One case through one arm: a result row per probe.

    A case that could not be run (a failed import, a model that did not
    answer) is recorded as errored, not as wrong.
    """
    prepared = arm.prepare(case)
    rows = []
    try:
        for probe in case.probes:
            answer = arm.ask(case, probe, prepared)
            row = {
                "suite": case.suite,
                "case": case.id,
                "probe": probe.id,
                "kind": probe.kind,
                "arm": arm.name,
                "question": probe.question,
                "reference": probe.answer,
                "answer": answer.text,
                "error": answer.error,
                "correct": None,
                "stale": None,
                "false_memory": None,
                "leaked": None,
                "tokens_in": answer.tokens_in,
                "tokens_out": answer.tokens_out,
                "calls": answer.calls,
                "seconds": answer.seconds,
                "detail": answer.detail,
            }
            if answer.error is None:
                try:
                    verdict = judge.grade(probe, answer.text, judge_llm, judge_model)
                except LlmError as err:
                    row["error"] = f"judge: {err}"
                else:
                    row.update(
                        correct=verdict.correct,
                        stale=verdict.stale,
                        false_memory=verdict.false_memory,
                        leaked=verdict.leaked,
                    )
            rows.append(row)
    finally:
        arm.cleanup(case, prepared)
    # A run of long cases is silent for hours otherwise, and a Job's result
    # files go with its pod: the log keeps each answer and its verdict, so a
    # score can be read against what was actually said.
    graded = [row for row in rows if row["error"] is None]
    print(
        f"{arm.name} {case.id}: {sum(1 for row in graded if row['correct'])}/{len(graded)} correct, "
        f"{len(rows) - len(graded)} errored",
        file=sys.stderr,
        flush=True,
    )
    for row in rows:
        kept = {key: row[key] for key in ("arm", "case", "probe", "kind", "correct", "error", "reference")}
        kept["answer"] = row["answer"][:1500]
        print(json.dumps(kept, ensure_ascii=False), file=sys.stderr, flush=True)
    return rows


def run(cases: list[Case], arms: list, judge_llm: Llm, judge_model: str, concurrency: int = 4) -> list[dict]:
    """Every case through every arm, `concurrency` cases at a time; rows in case order."""
    jobs = [(case, arm) for arm in arms for case in cases]
    with ThreadPoolExecutor(max_workers=max(1, concurrency)) as pool:
        results = pool.map(lambda job: run_case(job[0], job[1], judge_llm, judge_model), jobs)
        return [row for rows in results for row in rows]
