"""Stdlib script workflow runtime; stdin is runner input, stdout one envelope."""
import asyncio
import contextlib
import datetime
import json
import random
import sys
import textwrap
import time
import types
import urllib.error
import urllib.parse
import urllib.request


# The host clock, read only to pace waits (D-Q3). Scripts read time.time, the
# seeded script clock installed in execute().
wall_time = time.time


def parse_time(text):
    return datetime.datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()


def seeded_datetime(now):
    """The datetime module whose now, utcnow and today read the script clock (§11.5)."""
    host = datetime

    class SeededDate(host.date):
        @classmethod
        def today(cls):
            return cls.fromtimestamp(now())

    class SeededDatetime(host.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls.fromtimestamp(now(), tz)

        @classmethod
        def utcnow(cls):
            return cls.fromtimestamp(now(), host.timezone.utc).replace(tzinfo=None)

        @classmethod
        def today(cls):
            return cls.fromtimestamp(now())

    module = types.ModuleType("datetime")
    module.__dict__.update(host.__dict__)
    module.date = SeededDate
    module.datetime = SeededDatetime
    return module


class RunEnded(RuntimeError):
    """The run ended while the script was still calling; it ends canceled (§11.5)."""


class ScriptCallError(RuntimeError):
    """Structured error raised when the engine rejects or fails a script call."""

    def __init__(self, status, kind, message, *, code=None, failure_reason=None, task_state=None, problem=None):
        super().__init__(message)
        self.status = status
        self.kind = kind
        self.code = code
        self.failure_reason = failure_reason
        self.task_state = task_state
        self.problem = problem if problem is not None else {}


def _rejection(status, raw_body):
    try:
        problem = json.loads(raw_body) if raw_body else {}
        if not isinstance(problem, dict):
            problem = {}
    except (ValueError, TypeError):
        problem = {}
    kind = problem["type"].rsplit("/", 1)[-1] if isinstance(problem.get("type"), str) else f"http-{status}"
    errors = problem.get("errors")
    first = errors[0] if isinstance(errors, list) and errors else None
    if isinstance(first, str):
        reason = first.split(":", 1)[0]
    elif isinstance(first, dict) and isinstance(first.get("message"), str):
        reason = first["message"]
    else:
        reason = None
    detail = problem.get("detail") if isinstance(problem.get("detail"), str) else (raw_body or None)
    message = ": ".join(part for part in (kind, reason, detail) if part)
    code = problem.get("code") if isinstance(problem.get("code"), str) else None
    failure_reason = problem.get("failureReason") if isinstance(problem.get("failureReason"), str) else None
    task_state = problem.get("taskState") if isinstance(problem.get("taskState"), str) else None
    return ScriptCallError(
        status,
        kind,
        message,
        code=code,
        failure_reason=failure_reason,
        task_state=task_state,
        problem=problem,
    )


async def execute(payload):
    counts = {}
    phases = []
    # The script-visible clock (§11.5): starts at the run's start and moves only
    # to the completion times the engine recorded for finished calls.
    clock = {"now": parse_time(payload["startedAt"])}

    def observe(outcome):
        if outcome.get("completedAt"):
            clock["now"] = max(clock["now"], parse_time(outcome["completedAt"]))

    def post(suffix, body):
        base = payload.get("apiUrl")
        if not base:
            raise RuntimeError("DAIMYO_API_URL is not set")
        url = (f"{base}/v1/orgs/{payload['org']}/projects/{payload['project']}"
               f"/workflow-runs/{suffix}")
        retry = payload["retry"]
        began = wall_time()
        attempt = 0
        while True:
            request = urllib.request.Request(url, data=json.dumps(body).encode(),
                                             headers={"content-type": "application/json"}, method="POST")
            spent = wall_time() - began >= retry["budgetMs"] / 1000
            try:
                with urllib.request.urlopen(request) as response:
                    return json.load(response)
            except urllib.error.HTTPError as error:
                raw = error.read().decode(errors="replace")
                transient = error.code == 429 or error.code >= 500
                if not transient or spent:
                    err = _rejection(error.code, raw)
                    detail = err.problem.get("detail")
                    terminal_run = (
                        error.code == 409
                        and err.kind == "conflict"
                        and (
                            err.code == "run-terminal"
                            or (err.code is None and isinstance(detail, str) and detail.endswith("is terminal"))
                        )
                    )
                    raise (RunEnded(str(err)) if terminal_run else err) from error
            except OSError as error:
                # A connect error: the engine is unreachable, so the report is retried (K-D2-2).
                if spent:
                    raise RuntimeError(f"script call failed: {error}") from error
            time.sleep(min(retry["capMs"], retry["baseMs"] * 2 ** attempt) / 1000)
            attempt += 1

    async def durable(site, call):
        outcome = await asyncio.to_thread(post, "script-calls", {
            "workflowRunId": payload["workflowRunId"], "site": site, "call": call,
        })
        while not outcome["done"]:
            due = outcome.get("dueAt")
            # Waits pace on the host clock; the script clock is replayed, not paced (D-Q3).
            target = parse_time(due) if due else wall_time() + 1
            await asyncio.sleep(max(0, min(target - wall_time(), 15)))
            suffix = "script-calls/" + urllib.parse.quote(outcome["stepPath"], safe="~()*!.'-")
            outcome = await asyncio.to_thread(post, suffix, {"workflowRunId": payload["workflowRunId"]})
        observe(outcome)
        return outcome.get("output")

    def report(key, call):
        path = ".".join(phases) if phases else "."
        index = counts.get(path, 0)
        counts[path] = index + 1
        site = {"phase": path, "index": index}
        if key is not None:
            site["key"] = key
        return durable(site, call)

    def agent(ref, args, opts=None):
        opts = opts or {}
        parts = ref.split("/")
        if len(parts) == 2 and all(parts):
            agent_name, operation = parts[0], parts[1]
        elif len(parts) == 3 and all(parts):
            agent_name, operation = f"{parts[0]}/{parts[1]}", parts[2]
        else:
            raise ValueError(
                f"agent ref {json.dumps(ref)} is not <agent>/<operation> or <project>/<agent>/<operation>"
            )
        call = {"kind": "agent", "agent": agent_name, "operation": operation, "input": args}
        for name in ("endpoint", "timeout", "model", "reasoningEffort", "retry"):
            if name in opts and opts[name] is not None:
                call[name] = opts[name]
        if "reasoningEffort" not in call and opts.get("reasoning_effort") is not None:
            call["reasoningEffort"] = opts["reasoning_effort"]
        return report(opts.get("key"), call)

    async def parallel(thunks, opts=None, *, concurrency=None):
        requested = concurrency if concurrency is not None else (opts or {}).get("concurrency", payload["concurrency"])
        limit = min(requested, payload["concurrency"], len(thunks))
        results = [None] * len(thunks)
        cursor = 0

        async def worker():
            nonlocal cursor
            while cursor < len(thunks):
                index = cursor
                cursor += 1
                results[index] = await thunks[index]()

        await asyncio.gather(*(worker() for _ in range(max(0, int(limit)))))
        return results

    def approval(req):
        call = {"kind": "approval", "title": req["title"], "assignees": req["assignees"],
                "form": {} if req.get("form") is None else req["form"], "decisions": req["decisions"]}
        if "description" in req:
            call["description"] = req["description"]
        return report(None, call)

    def wait_event(opts):
        call = {"kind": "waitEvent", "type": opts["type"], "subject": opts["subject"]}
        for name in ("filter", "timeout"):
            if name in opts:
                call[name] = opts[name]
        return report(opts.get("key"), call)

    async def sleep(duration):
        await report(None, {"kind": "sleep", "duration": duration})

    async def phase(name, fn):
        if payload.get("phases") is not None and name not in payload["phases"]:
            raise RuntimeError(f"phase {json.dumps(name)} is not declared")
        phases.append(name)
        try:
            return await fn()
        finally:
            phases.pop()

    def log(event):
        print(json.dumps(event), file=sys.stderr, flush=True)

    def fail(reason):
        raise RuntimeError(reason)

    random.seed(payload["seed"])
    time.time = lambda: clock["now"]
    # The script's datetime reads the seeded clock too, in sys.modules and its globals (§11.5).
    seeded = seeded_datetime(lambda: clock["now"])
    sys.modules["datetime"] = seeded
    namespace = {"input": payload["input"], "agent": agent, "parallel": parallel,
                 "approval": approval, "wait_event": wait_event, "sleep": sleep, "phase": phase, "log": log, "fail": fail,
                 "datetime": seeded, "ScriptCallError": ScriptCallError}
    source = "async def __daimyo_main__():\n" + textwrap.indent(payload["source"], "    ") + "\n    pass\n"
    exec(compile(source, "<workflow>", "exec"), namespace)
    return await namespace["__daimyo_main__"]()


def main():
    try:
        payload = json.load(sys.stdin)
        # Script prints must not corrupt the single stdout protocol envelope.
        with contextlib.redirect_stdout(sys.stderr):
            output = asyncio.run(execute(payload))
        envelope = json.dumps({"status": "succeeded", "output": output}, allow_nan=False)
    except RunEnded as error:
        envelope = json.dumps({"status": "canceled", "error": str(error)})
    except BaseException as error:
        envelope = json.dumps({"status": "failed", "error": str(error)})
    print(envelope, flush=True)


if __name__ == "__main__":
    main()
