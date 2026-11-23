"""A run's summary as OTLP gauges, so a nightly run can be charted and alerted on."""

from __future__ import annotations

import json
import time
import urllib.request

PREFIX = "daimyo_memory_eval_"


def points(summary: dict) -> list[tuple[str, float, dict]]:
    """`(metric, value, attributes)` for every number of a summary worth keeping."""
    out: list[tuple[str, float, dict]] = []
    base = {"suite": str(summary.get("suite", "")), "answer_model": str(summary.get("answer_model", ""))}
    for arm, data in summary["arms"].items():
        labels = {**base, "arm": arm}
        for kind, score in [("overall", data["overall"])] + list(data["kinds"].items()):
            kind_labels = {**labels, "kind": kind}
            out.append(("cases", float(score["n"]), kind_labels))
            out.append(("errored", float(score["errored"]), kind_labels))
            if score["accuracy"] is not None:
                out.append(("accuracy", float(score["accuracy"]), kind_labels))
                out.append(("accuracy_low", float(score["low"]), kind_labels))
                out.append(("accuracy_high", float(score["high"]), kind_labels))
        for key in ("stale", "false_memory"):
            if data[key].get("rate") is not None:
                out.append((f"{key}_rate", float(data[key]["rate"]), labels))
        out.append(("leaks", float(data["leaks"]), labels))
        out.append(("tokens_in", float(data["tokens_in"]), labels))
        out.append(("tokens_out", float(data["tokens_out"]), labels))
        out.append(("p50_seconds", float(data["p50_seconds"]), labels))
        out.append(("p95_seconds", float(data["p95_seconds"]), labels))
    return out


def payload(summary: dict, now: float | None = None) -> dict:
    """The OTLP/HTTP JSON body for a summary."""
    stamp = str(int((now if now is not None else time.time()) * 1e9))
    metrics: dict[str, list] = {}
    for name, value, attributes in points(summary):
        metrics.setdefault(name, []).append(
            {
                "timeUnixNano": stamp,
                "asDouble": value,
                "attributes": [{"key": key, "value": {"stringValue": text}} for key, text in sorted(attributes.items())],
            }
        )
    return {
        "resourceMetrics": [
            {
                "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "daimyo-memory-eval"}}]},
                "scopeMetrics": [
                    {
                        "scope": {"name": "memory_eval"},
                        "metrics": [
                            {"name": PREFIX + name, "gauge": {"dataPoints": data}} for name, data in sorted(metrics.items())
                        ],
                    }
                ],
            }
        ]
    }


def export(summary: dict, endpoint: str) -> None:
    """Posts the summary to `<endpoint>/v1/metrics`."""
    request = urllib.request.Request(
        endpoint.rstrip("/") + "/v1/metrics",
        data=json.dumps(payload(summary)).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        response.read()
