"""Scores of a run: per arm and kind, with an interval, cost and what failed to run."""

from __future__ import annotations

import json
import math
from pathlib import Path


def wilson(right: int, n: int, z: float = 1.96) -> tuple[float, float]:
    """The Wilson 95% interval of `right` out of `n`."""
    if n == 0:
        return (0.0, 1.0)
    p = right / n
    spread = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    centre = p + z * z / (2 * n)
    scale = 1 + z * z / n
    return (max(0.0, (centre - spread) / scale), min(1.0, (centre + spread) / scale))


def percentile(values: list[float], share: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, max(0, math.ceil(share * len(ordered)) - 1))]


def _score(rows: list[dict]) -> dict:
    graded = [row for row in rows if row["error"] is None]
    right = sum(1 for row in graded if row["correct"])
    low, high = wilson(right, len(graded))
    return {
        "n": len(graded),
        "errored": len(rows) - len(graded),
        "accuracy": (right / len(graded)) if graded else None,
        "low": low,
        "high": high,
    }


def _rate(rows: list[dict], key: str) -> dict:
    measured = [row for row in rows if row["error"] is None and row.get(key) is not None]
    hits = sum(1 for row in measured if row[key])
    return {"n": len(measured), "count": hits, "rate": (hits / len(measured)) if measured else None}


def summarize(rows: list[dict]) -> dict:
    """The summary of a run's result rows, one entry per arm."""
    arms: dict[str, dict] = {}
    for arm in sorted({row["arm"] for row in rows}):
        mine = [row for row in rows if row["arm"] == arm]
        answered = [row for row in mine if row["error"] is None]
        arms[arm] = {
            "overall": _score(mine),
            "kinds": {kind: _score([row for row in mine if row["kind"] == kind]) for kind in sorted({r["kind"] for r in mine})},
            "stale": _rate(mine, "stale"),
            "false_memory": _rate(mine, "false_memory"),
            "leaks": sum(1 for row in mine if row.get("leaked")),
            "tokens_in": sum(row["tokens_in"] for row in mine),
            "tokens_out": sum(row["tokens_out"] for row in mine),
            "calls": sum(row["calls"] for row in mine),
            "p50_seconds": percentile([row["seconds"] for row in answered], 0.5),
            "p95_seconds": percentile([row["seconds"] for row in answered], 0.95),
        }
    return {"arms": arms}


def incomplete(score: dict) -> bool:
    """Whether more than a tenth of the probes got no verdict: the accuracy is of the ones that ran."""
    return 10 * score["errored"] > score["n"] + score["errored"]


def write(out: Path, meta: dict, rows: list[dict]) -> dict:
    out.mkdir(parents=True, exist_ok=True)
    summary = {**meta, **summarize(rows)}
    (out / "results.json").write_text(json.dumps(rows, indent=1, default=str))
    (out / "summary.json").write_text(json.dumps(summary, indent=1, default=str))
    return summary


def _pct(value: float | None) -> str:
    return "   n/a" if value is None else f"{100 * value:5.1f}%"


def table(summary: dict, against: dict | None = None) -> str:
    """The summary as text. With `against`, each accuracy shows its change, marked
    `ns` when the two intervals overlap."""
    lines = []
    for arm, data in summary["arms"].items():
        lines.append(f"{arm}")
        entries = [("overall", data["overall"])] + list(data["kinds"].items())
        before = ((against or {}).get("arms") or {}).get(arm) or {}
        for kind, score in entries:
            line = (
                f"  {kind:<28} {_pct(score['accuracy'])}  "
                f"[{_pct(score['low'])},{_pct(score['high'])}]  n={score['n']}"
            )
            line += f"  errored={score['errored']}"
            if incomplete(score):
                line += "  INCOMPLETE"
            old = before.get("overall") if kind == "overall" else (before.get("kinds") or {}).get(kind)
            if old and old.get("accuracy") is not None and score["accuracy"] is not None:
                change = 100 * (score["accuracy"] - old["accuracy"])
                apart = score["low"] > old["high"] or score["high"] < old["low"]
                if incomplete(score) or incomplete(old):
                    line += "  not comparable"
                else:
                    line += f"  {change:+.1f}" + ("" if apart else " ns")
            lines.append(line)
        for key, label in (("stale", "stale assertions"), ("false_memory", "false memories")):
            if data[key]["n"]:
                lines.append(f"  {label:<28} {data[key]['count']}/{data[key]['n']}")
        lines.append(
            f"  leaks={data['leaks']}  tokens in/out={data['tokens_in']}/{data['tokens_out']}  "
            f"calls={data['calls']}  p50={data['p50_seconds']:.1f}s  p95={data['p95_seconds']:.1f}s"
        )
    return "\n".join(lines)


def load(directory: Path) -> dict:
    return json.loads((directory / "summary.json").read_text())
