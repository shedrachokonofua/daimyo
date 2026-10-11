"""Stdlib script workflow runtime; stdin is runner input, stdout one envelope."""
import asyncio
import contextlib
import datetime
import json
import random
import sys
import textwrap
import time
import urllib.error
import urllib.parse
import urllib.request


async def execute(payload):
    counts = {}
    phases = []

    def post(suffix, body):
        base = payload.get("apiUrl")
        if not base:
            raise RuntimeError("DAIMYO_API_URL is not set")
        url = (f"{base}/v1/orgs/{payload['org']}/projects/{payload['project']}"
               f"/workflow-runs/{suffix}")
        request = urllib.request.Request(url, data=json.dumps(body).encode(),
                                         headers={"content-type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(request) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            raise RuntimeError(f"script call failed: {error.code} {error.read().decode()}") from error

    async def durable(site, call):
        outcome = await asyncio.to_thread(post, "script-calls", {
            "workflowRunId": payload["workflowRunId"], "site": site, "call": call,
        })
        while not outcome["done"]:
            due = outcome.get("dueAt")
            target = datetime.datetime.fromisoformat(due.replace("Z", "+00:00")).timestamp() if due else time.time() + 1
            await asyncio.sleep(max(0, min(target - time.time(), 15)))
            suffix = "script-calls/" + urllib.parse.quote(outcome["stepPath"], safe="~()*!.'-")
            outcome = await asyncio.to_thread(post, suffix, {"workflowRunId": payload["workflowRunId"]})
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
        call = {"kind": "agent", "agent": parts[1] if len(parts) == 3 else parts[0],
                "operation": parts[-1], "input": args}
        for name in ("endpoint", "timeout"):
            if name in opts:
                call[name] = opts[name]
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
    namespace = {"input": payload["input"], "agent": agent, "parallel": parallel,
                 "approval": approval, "sleep": sleep, "phase": phase, "log": log, "fail": fail}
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
    except BaseException as error:
        envelope = json.dumps({"status": "failed", "error": str(error)})
    print(envelope, flush=True)


if __name__ == "__main__":
    main()
