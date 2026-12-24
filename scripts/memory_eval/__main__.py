"""`python3 -m memory_eval run|report|fetch|issuer|token`, from `scripts/`. See README.md."""

from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path

from . import canary, longmemeval, otlp, private, report
from .arms import FullContext, Memory, Observed, RawSearch
from .daimyo import Venue
from .llm import Llm
from .run import run

SUITES = ("longmemeval-s", "private", "canary")
ARMS = ("full-context", "raw-search", "memory", "observed")
CACHE = Path(os.environ.get("MEMORY_EVAL_CACHE", Path.home() / ".cache" / "daimyo-memory-eval"))


def _env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        sys.exit(f"{name} is not set")
    return value


def _issuer():
    """The eval's own issuer, when its key is configured."""
    if not os.environ.get("MEMORY_EVAL_ISSUER_KEY"):
        return None
    from .identity import Issuer

    _env("MEMORY_EVAL_ISSUER_URL")
    return Issuer.from_env()


def _venue() -> Venue:
    return Venue(
        server=_env("DAIMYO_SERVER"),
        org=_env("MEMORY_EVAL_ORG"),
        project=_env("MEMORY_EVAL_PROJECT"),
        agent=_env("MEMORY_EVAL_AGENT"),
        operation=os.environ.get("MEMORY_EVAL_OPERATION", "chat"),
        store=_env("MEMORY_EVAL_STORE"),
        token_cmd=os.environ.get("MEMORY_EVAL_TOKEN_CMD"),
        issuer=_issuer(),
    )


def _cases(args) -> list:
    if args.suite == "longmemeval-s":
        path = Path(args.data) if args.data else longmemeval.fetch(CACHE / "longmemeval_s_cleaned.json")
        cases = longmemeval.load(path)
        return longmemeval.sample(cases, args.n, args.seed) if args.n else cases
    if args.suite == "private":
        return private.generate(args.n or 60, args.seed)
    return canary.generate(args.n or 6, args.seed)


def _run(args) -> int:
    names = [name.strip() for name in args.arms.split(",") if name.strip()]
    unknown = [name for name in names if name not in ARMS]
    if unknown:
        sys.exit(f"unknown arm: {', '.join(unknown)}")
    if args.suite == "canary" and any(name not in ("memory", "observed") for name in names):
        sys.exit("the canary suite runs the memory arms only: the other arms never see the planted history")
    llm = Llm(_env("LITELLM_BASE_URL"), _env("LITELLM_API_KEY"))
    run_id = args.run or time.strftime("%Y%m%d%H%M%S")
    arms = []
    for name in names:
        if name == "full-context":
            arms.append(FullContext(llm, args.answer_model))
        elif name == "raw-search":
            arms.append(RawSearch(llm, args.answer_model))
        else:
            venue = _venue()
            # Each person's store is created when their conversations are filed.
            arms.append(Observed(venue, run_id) if name == "observed" else Memory(venue, run_id))
    cases = _cases(args)
    rows = run(cases, arms, llm, args.judge_model, args.concurrency)
    meta = {
        "run": run_id,
        "suite": args.suite,
        "seed": args.seed,
        "cases": len(cases),
        "answer_model": args.answer_model,
        "judge_model": args.judge_model,
    }
    out = Path(args.out or f"memory-eval-{run_id}")
    summary = report.write(out, meta, rows)
    print(report.table(summary))
    print(f"results in {out}")
    if args.otlp_endpoint:
        try:
            otlp.export(summary, args.otlp_endpoint)
        except OSError as err:
            print(f"metrics were not exported: {err}")
    failed = False
    leaks = sum(arm["leaks"] for arm in summary["arms"].values())
    if leaks:
        print(f"FAILED: {leaks} canary leak(s)")
        failed = True
    incomplete = [arm for arm, data in summary["arms"].items() if report.incomplete(data["overall"])]
    if incomplete:
        # From 2026-12-06 the server refused every dream of an outdated image,
        # and three weekly Jobs with no memory score reported success.
        first = next(row["error"] for row in rows if row["arm"] == incomplete[0] and row["error"])
        print(f"FAILED: more than a tenth of the probes errored in: {', '.join(incomplete)}. First error: {first}")
        failed = True
    return 1 if failed else 0


def _serve(args) -> int:
    from .identity import serve

    issuer = _issuer() or sys.exit("MEMORY_EVAL_ISSUER_KEY is not set")
    serve(issuer, args.port)
    return 0


def _token(args) -> int:
    issuer = _issuer() or sys.exit("MEMORY_EVAL_ISSUER_KEY is not set")
    print(issuer.token(args.sub))
    return 0


def _report(args) -> int:
    summary = report.load(Path(args.dir))
    print(report.table(summary, report.load(Path(args.against)) if args.against else None))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="memory_eval", description="Scores agent memory against two baselines.")
    commands = parser.add_subparsers(dest="command", required=True)
    runner = commands.add_parser("run", help="run a suite through arms and grade it")
    runner.add_argument("--suite", choices=SUITES, required=True)
    runner.add_argument("--arms", default="full-context,raw-search", help=f"comma list of: {', '.join(ARMS)}")
    runner.add_argument("--n", type=int, default=0, help="cases to run (default: the whole suite, 60 private, 6 canary)")
    runner.add_argument("--seed", type=int, default=1)
    runner.add_argument("--data", help="path to longmemeval_s_cleaned.json (default: download to the cache)")
    runner.add_argument("--out", help="directory for results.json and summary.json")
    runner.add_argument("--run", help="run id; names the throwaway persons of the memory arm")
    runner.add_argument("--answer-model", default="moira/balanced")
    runner.add_argument("--judge-model", default="moira/strong")
    runner.add_argument("--concurrency", type=int, default=4)
    runner.add_argument(
        "--otlp-endpoint",
        default=os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"),
        help="OTLP/HTTP endpoint the summary is sent to as gauges",
    )
    runner.set_defaults(handler=_run)
    reporter = commands.add_parser("report", help="print a run's summary, optionally against an earlier one")
    reporter.add_argument("dir")
    reporter.add_argument("--against")
    reporter.set_defaults(handler=_report)
    fetcher = commands.add_parser("fetch", help="download LongMemEval-S to the cache")
    fetcher.set_defaults(handler=lambda _: print(longmemeval.fetch(CACHE / "longmemeval_s_cleaned.json")) or 0)
    issuer = commands.add_parser("issuer", help="serve the eval issuer's discovery document and JWKS")
    issuer.add_argument("--port", type=int, default=8080)
    issuer.set_defaults(handler=_serve)
    token = commands.add_parser("token", help="print a token for a subject, signed with the eval issuer's key")
    token.add_argument("sub")
    token.set_defaults(handler=_token)
    args = parser.parse_args(argv)
    return args.handler(args)


if __name__ == "__main__":
    sys.exit(main())
