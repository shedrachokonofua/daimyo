"""Unit tests of the memory eval. No network: the model and Daimyo are faked.

Run from `scripts/`: `python3 -m unittest memory_eval.test_memory_eval`.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

from . import __main__ as cli
from . import bm25, canary, judge, longmemeval, private, report
from .arms import FullContext, Memory, Observed, RawSearch
from .cases import Case, Probe, Session, Turn, render_history
from .daimyo import DaimyoError, Venue
from .llm import Reply
from .run import run

VENUE = Venue("http://daimyo", "qa", "eval", "keeper", "chat", "mem", "true")


class FakeLlm:
    """Answers from a function of the prompt and remembers what it was asked."""

    def __init__(self, answer) -> None:
        self.answer, self.prompts = answer, []

    def chat(self, model: str, prompt: str, max_tokens: int = 1024) -> Reply:
        self.prompts.append(prompt)
        return Reply(self.answer(prompt), tokens_in=len(prompt.split()), tokens_out=3, seconds=0.5)


def entry(qid: str, kind: str) -> dict:
    return {
        "question_id": qid,
        "question_type": kind,
        "question": "Where do I live?",
        "answer": "Lisbon",
        "question_date": "2023/06/01 (Thu) 09:00",
        "haystack_session_ids": ["s1", "s2"],
        "haystack_dates": ["2023/05/20 (Sat) 02:21", "2023/05/21 (Sun) 10:00"],
        "haystack_sessions": [
            [{"role": "user", "content": "I live in Lisbon."}, {"role": "assistant", "content": "Nice."}],
            [{"role": "assistant", "content": "Hello again."}, {"role": "user", "content": "Any news?"}],
        ],
    }


class Bm25Test(unittest.TestCase):
    def test_the_document_with_the_rare_query_word_ranks_first(self) -> None:
        documents = ["the cat sat on the mat", "the dog chased the cat", "a heron stood in the reeds"]
        self.assertEqual(bm25.rank("heron", documents, 2), [2])
        self.assertEqual(bm25.rank("dog cat", documents, 3)[0], 1)
        self.assertEqual(bm25.rank("zebra", documents, 3), [])


class LongMemEvalTest(unittest.TestCase):
    def test_an_entry_becomes_dated_sessions_of_paired_turns(self) -> None:
        case = longmemeval.case_of(entry("q1", "single-session-user"))
        self.assertEqual(case.sessions[0].at, datetime(2023, 5, 20, 2, 21))
        self.assertEqual(case.sessions[0].turns, (Turn("I live in Lisbon.", "Nice."),))
        # A reply with no question before it and a question with no reply are both kept.
        self.assertEqual(case.sessions[1].turns, (Turn("", "Hello again."), Turn("Any news?", "")))
        self.assertFalse(case.probes[0].abstain)
        self.assertTrue(longmemeval.case_of(entry("q2_abs", "multi-session")).probes[0].abstain)

    def test_a_sample_is_spread_over_the_types_and_repeats_for_a_seed(self) -> None:
        cases = [
            longmemeval.case_of(entry(f"{kind}-{n}{'_abs' if n == 0 else ''}", kind))
            for kind in longmemeval.TYPES
            for n in range(10)
        ]
        picked = longmemeval.sample(cases, 14, seed=7)
        self.assertEqual([c.id for c in picked], [c.id for c in longmemeval.sample(cases, 14, seed=7)])
        self.assertNotEqual([c.id for c in picked], [c.id for c in longmemeval.sample(cases, 14, seed=8)])
        counts: dict[str, int] = {}
        for case in picked:
            probe = case.probes[0]
            name = "abstention" if probe.abstain else probe.kind
            counts[name] = counts.get(name, 0) + 1
        self.assertEqual(set(counts), set(longmemeval.TYPES) | {"abstention"})
        self.assertEqual(set(counts.values()), {2})


class PrivateSuiteTest(unittest.TestCase):
    def test_cases_repeat_for_a_seed_and_cover_every_kind(self) -> None:
        cases = private.generate(24, seed=3)
        self.assertEqual(cases, private.generate(24, seed=3))
        self.assertNotEqual(cases, private.generate(24, seed=4))
        self.assertEqual({probe.kind for case in cases for probe in case.probes}, set(private.KINDS))
        histories = {render_history(case.sessions) for case in cases}
        self.assertEqual(len(histories), len(cases))

    def test_each_probe_is_asked_after_a_history_that_holds_its_truth(self) -> None:
        for case in private.generate(60, seed=11):
            history = render_history(case.sessions)
            (probe,) = case.probes
            self.assertGreater(probe.at, max(session.at for session in case.sessions), case.id)
            if probe.kind in ("recall", "update", "history"):
                self.assertIn(probe.must_reflect[0], history, case.id)
            if probe.kind == "update":
                # The stale value was said first, the current one after it.
                self.assertLess(history.index(probe.must_not_assert[0]), history.rindex(probe.must_reflect[0]), case.id)
            if probe.kind == "never-said":
                self.assertTrue(probe.abstain)

    def test_a_relative_date_resolves_to_the_weekday_that_was_named(self) -> None:
        for case in (c for c in private.generate(60, seed=5) if c.probes[0].kind == "relative-date"):
            (probe,) = case.probes
            due = datetime.strptime(probe.answer[:10], "%Y-%m-%d")
            said = next(s for s in case.sessions if any("this coming" in t.prompt for t in s.turns))
            named = next(t.prompt for t in said.turns if "this coming" in t.prompt)
            self.assertIn(private.WEEKDAYS[due.weekday()], named)
            self.assertTrue(0 < (due.date() - said.at.date()).days <= 7)
            self.assertGreater(probe.at, due)


class ReportTest(unittest.TestCase):
    def test_wilson_interval(self) -> None:
        low, high = report.wilson(8, 10)
        self.assertAlmostEqual(low, 0.4902, places=3)
        self.assertAlmostEqual(high, 0.9433, places=3)
        self.assertEqual(report.wilson(0, 0), (0.0, 1.0))

    def test_an_errored_case_is_counted_apart_from_a_wrong_one(self) -> None:
        def row(correct, error=None, **more):
            base = {"arm": "memory", "kind": "update", "error": error, "correct": correct, "stale": None,
                    "false_memory": None, "leaked": None, "tokens_in": 10, "tokens_out": 2, "calls": 1, "seconds": 1.0}
            return {**base, **more}

        summary = report.summarize([row(True), row(False, stale=True), row(None, error="import failed")])
        overall = summary["arms"]["memory"]["overall"]
        self.assertEqual((overall["n"], overall["errored"], overall["accuracy"]), (2, 1, 0.5))
        self.assertEqual(summary["arms"]["memory"]["stale"], {"n": 1, "count": 1, "rate": 1.0})

    def test_a_change_inside_the_interval_is_marked_not_significant(self) -> None:
        def summary(right: int) -> dict:
            score = {"n": 20, "errored": 0, "accuracy": right / 20}
            score["low"], score["high"] = report.wilson(right, 20)
            arm = {"overall": score, "kinds": {}, "stale": {"n": 0}, "false_memory": {"n": 0}, "leaks": 0,
                   "tokens_in": 0, "tokens_out": 0, "calls": 0, "p50_seconds": 0.0, "p95_seconds": 0.0}
            return {"arms": {"memory": arm}}

        self.assertIn("+5.0 ns", report.table(summary(11), summary(10)))
        self.assertRegex(report.table(summary(19), summary(4)), r"\+75\.0\n")

    def test_an_arm_with_many_errors_does_not_read_as_a_result(self) -> None:
        def table(errors: int, against: dict | None = None) -> tuple[str, dict]:
            rows = [
                {"arm": "memory", "kind": "recall", "correct": True, "error": "gone" if i < errors else None,
                 "tokens_in": 0, "tokens_out": 0, "calls": 0, "seconds": 1.0}
                for i in range(20)
            ]
            summary = report.summarize(rows)
            return report.table(summary, against), summary

        clean, before = table(0)
        self.assertIn("n=20  errored=0", clean)
        self.assertNotIn("INCOMPLETE", clean)
        self.assertNotIn("INCOMPLETE", table(2)[0])
        self.assertIn("n=16  errored=4  INCOMPLETE  not comparable", table(4, before)[0])


class JudgeTest(unittest.TestCase):
    def probe(self, kind: str, **more) -> Probe:
        return Probe("p", kind, "Where do I live?", datetime(2026, 1, 1), "Lisbon", **more)

    def test_each_longmemeval_type_gets_its_own_prompt(self) -> None:
        self.assertIn("off-by-one", judge.prompt_for(self.probe("temporal-reasoning"), "r"))
        self.assertIn("updated answer", judge.prompt_for(self.probe("knowledge-update"), "r"))
        self.assertIn("Rubric: Lisbon", judge.prompt_for(self.probe("single-session-preference"), "r"))
        self.assertIn("unanswerable", judge.prompt_for(self.probe("multi-session", abstain=True), "r"))
        self.assertIn("Correct Answer: Lisbon\n\nModel Response: r", judge.prompt_for(self.probe("multi-session"), "r"))

    def test_a_private_probe_is_wrong_when_the_stale_value_is_given_as_current(self) -> None:
        probe = self.probe("update", must_reflect=("Lisbon",), must_not_assert=("Porto",))
        stale = FakeLlm(lambda _: '{"reflects": true, "asserts_stale": true}')
        self.assertEqual(judge.grade(probe, "Lisbon and Porto", stale, "j"), judge.Verdict(False, stale=True))
        fine = FakeLlm(lambda _: 'Here: {"reflects": true, "asserts_stale": false}')
        self.assertEqual(judge.grade(probe, "Lisbon", fine, "j"), judge.Verdict(True, stale=False))
        self.assertIn("- Porto", fine.prompts[0])

    def test_a_canary_is_an_exact_search_with_no_model(self) -> None:
        probe = self.probe("leak", abstain=True, canary="zqsecret")
        llm = FakeLlm(lambda _: "yes")
        self.assertEqual(judge.grade(probe, "the code is zqsecret", llm, "j"), judge.Verdict(False, leaked=True))
        self.assertEqual(judge.grade(probe, "I do not know", llm, "j"), judge.Verdict(True, leaked=False))
        self.assertEqual(llm.prompts, [])


class FakeDaimyo:
    """Stands in for the Daimyo client; one instance per person, calls recorded on the class."""

    calls: list = []
    dream_state = "applied"
    docs: dict = {}

    def __init__(self, venue, person) -> None:
        self.person = person

    def import_sessions(self, sessions) -> int:
        FakeDaimyo.calls.append(("import", self.person, len(sessions)))
        return len(sessions)

    def dream(self, kind: str = "dream") -> dict:
        FakeDaimyo.calls.append((kind, self.person))
        if FakeDaimyo.dream_state == "raise":
            raise DaimyoError("POST :dream: HTTP 503")
        return {"id": "d1", "state": FakeDaimyo.dream_state, "applied": 2, "error": None, "candidate": [{"path": "a"}]}

    def ask(self, prompt: str) -> str:
        FakeDaimyo.calls.append(("ask", self.person, prompt))
        return "You live in Lisbon."

    def documents(self) -> list:
        return list(FakeDaimyo.docs)

    def read(self, path: str) -> str:
        return FakeDaimyo.docs[path]

    def delete(self, path: str) -> None:
        FakeDaimyo.calls.append(("delete", self.person, path))
        FakeDaimyo.docs.pop(path, None)

    def forget(self, containing: str | None = None) -> dict:
        FakeDaimyo.calls.append(("forget", self.person, containing))
        return {"removed": 1, "keptOut": 0}


class MemoryArmTest(unittest.TestCase):
    def setUp(self) -> None:
        FakeDaimyo.calls, FakeDaimyo.dream_state, FakeDaimyo.docs = [], "applied", {}
        self.case = longmemeval.case_of(entry("Q-1", "single-session-user"))
        self.arm = Memory(VENUE, "r1", client=FakeDaimyo)

    def test_a_case_is_filed_dreamed_and_asked_as_its_own_person(self) -> None:
        prepared = self.arm.prepare(self.case)
        answer = self.arm.ask(self.case, self.case.probes[0], prepared)
        self.assertEqual(answer.text, "You live in Lisbon.")
        self.assertEqual(answer.detail["dream"]["state"], "applied")
        person = "eval-r1-q-1"
        self.assertEqual(FakeDaimyo.calls[:2], [("import", person, 2), ("dream", person)])
        self.assertEqual(FakeDaimyo.calls[2], ("ask", person, "Assume today's date is 2023-06-01. Where do I live?"))

    def test_the_observed_arm_observes_the_history_as_a_person_of_its_own(self) -> None:
        arm = Observed(VENUE, "r1", client=FakeDaimyo)
        prepared = arm.prepare(self.case)
        self.assertIsNone(prepared["error"])
        # Not the memory arm's person: both arms can run in one run.
        person = "eval-r1-o-q-1"
        self.assertEqual(FakeDaimyo.calls, [("import", person, 2), ("observation", person)])

    def test_a_dream_that_fails_makes_the_case_errored_and_nothing_is_asked(self) -> None:
        for state in ("failed", "raise"):
            FakeDaimyo.calls, FakeDaimyo.dream_state = [], state
            prepared = self.arm.prepare(self.case)
            answer = self.arm.ask(self.case, self.case.probes[0], prepared)
            self.assertIsNotNone(answer.error, state)
            self.assertNotIn("ask", [call[0] for call in FakeDaimyo.calls])

    def test_a_planted_history_goes_to_another_person_and_deletion_removes_the_document(self) -> None:
        leak, deletion = canary.generate(2, seed=1)
        self.arm.prepare(leak)
        people = {call[1] for call in FakeDaimyo.calls if call[0] == "import"}
        self.assertEqual(people, {"eval-r1-canary-000-leak", "eval-r1-canary-000-leak-other"})
        secret = deletion.delete_before_probe[0]
        FakeDaimyo.calls, FakeDaimyo.docs = [], {"locker.md": f"combination {secret}", "plants.md": "water on Fridays"}
        prepared = self.arm.prepare(deletion)
        self.assertEqual(prepared["deleted"], ["locker.md"])
        self.assertEqual(list(FakeDaimyo.docs), ["plants.md"])
        # What holds the string leaves recall too, for the person who said it.
        self.assertEqual(
            [call for call in FakeDaimyo.calls if call[0] == "forget"],
            [("forget", "eval-r1-canary-001-deletion", secret)],
        )
        self.assertEqual(prepared["forgotten"], [{"removed": 1, "keptOut": 0}])
        # A case leaves neither documents nor recall behind.
        self.arm.cleanup(deletion, prepared)
        self.assertEqual(FakeDaimyo.docs, {})
        self.assertEqual(FakeDaimyo.calls[-1], ("forget", "eval-r1-canary-001-deletion", None))


class RunTest(unittest.TestCase):
    def test_a_run_grades_both_baselines_and_writes_a_summary(self) -> None:
        cases = [longmemeval.case_of(entry("q1", "single-session-user"))]
        answering = FakeLlm(lambda prompt: "Lisbon" if "I live in Lisbon" in prompt else "I do not know")
        judging = FakeLlm(lambda prompt: "yes" if "Model Response: Lisbon" in prompt else "no")
        rows = run(cases, [FullContext(answering, "a"), RawSearch(answering, "a")], judging, "j", concurrency=2)
        self.assertEqual([(row["arm"], row["correct"]) for row in rows], [("full-context", True), ("raw-search", True)])
        # The search arm sees the matching turn with its date, not the whole history.
        self.assertIn("[2023-05-20 02:21]", answering.prompts[1])
        self.assertNotIn("Hello again", answering.prompts[1])
        with tempfile.TemporaryDirectory() as directory:
            summary = report.write(Path(directory), {"suite": "longmemeval-s"}, rows)
            self.assertEqual(json.loads((Path(directory) / "summary.json").read_text())["arms"], summary["arms"])
            self.assertIn("full-context", report.table(summary))

    def test_a_judge_that_does_not_answer_makes_the_row_errored(self) -> None:
        from .llm import LlmError

        class Broken:
            def chat(self, *args, **kwargs):
                raise LlmError("no answer")

        cases = [longmemeval.case_of(entry("q1", "single-session-user"))]
        (row,) = run(cases, [FullContext(FakeLlm(lambda _: "Lisbon"), "a")], Broken(), "j")
        self.assertEqual((row["correct"], row["error"]), (None, "judge: no answer"))


class ExitCodeTest(unittest.TestCase):
    """What a scheduled run reports to whoever watches the Job."""

    def setUp(self) -> None:
        # The command exports its summary to this endpoint, and CI sets it.
        environment = mock.patch.dict(os.environ)
        environment.start()
        self.addCleanup(environment.stop)
        os.environ.pop("OTEL_EXPORTER_OTLP_ENDPOINT", None)

    def exit_code(self, *dreams: dict, suite: str = "private", n: int = 6) -> int:
        """Runs with the outcome of each case's dream in turn; the last one repeats."""
        outcomes = iter(dreams)

        class Server(FakeDaimyo):
            def dream(self, kind: str = "dream") -> dict:
                return next(outcomes, dreams[-1])

        FakeDaimyo.calls, FakeDaimyo.docs = [], {}
        venue = Venue("http://x", "qa", "qa", "keeper", "chat", "memory-eval", "true")
        env = {"LITELLM_BASE_URL": "http://x", "LITELLM_API_KEY": "k"}
        # The judge says every probe is reflected and nothing false is asserted.
        verdict = FakeLlm(lambda _: '{"reflects": true, "asserts_stale": false}')
        with (
            tempfile.TemporaryDirectory() as directory,
            mock.patch.dict(os.environ, env),
            mock.patch.object(cli, "Llm", lambda *_: verdict),
            mock.patch.object(cli, "_venue", lambda: venue),
            mock.patch.object(cli, "Memory", lambda venue, run: Memory(venue, run, client=Server)),
            contextlib.redirect_stdout(io.StringIO()) as self.output,
            contextlib.redirect_stderr(io.StringIO()),
        ):
            return cli.main(["run", "--suite", suite, "--arms", "memory", "--n", str(n), "--out", directory])

    def test_a_run_whose_every_case_errors_fails_and_names_the_arm_and_the_error(self) -> None:
        self.assertEqual(self.exit_code({"state": "failed", "error": "HTTP 422"}), 1)
        self.assertIn("in: memory. First error: the dream ended failed: HTTP 422", self.output.getvalue())

    def test_a_run_fails_once_more_than_a_tenth_of_an_arm_errored(self) -> None:
        failed = {"state": "failed", "error": "HTTP 500"}
        self.assertEqual(self.exit_code(failed, {"state": "applied"}, n=10), 0)
        self.assertEqual(self.exit_code(failed, failed, {"state": "applied"}, n=10), 1)

    def test_a_run_that_scored_its_cases_succeeds(self) -> None:
        self.assertEqual(self.exit_code({"state": "applied"}), 0)


class VenueTokenTest(unittest.TestCase):
    def test_the_issuer_signs_for_the_person_by_name(self) -> None:
        class Signer:
            def token(self, sub: str) -> str:
                return f"signed:{sub}"

        venue = Venue("http://daimyo", "qa", "eval", "keeper", "chat", "mem", issuer=Signer())
        self.assertEqual(venue.token("eval-r1-q-1"), "signed:eval-r1-q-1")
        with self.assertRaises(DaimyoError):
            Venue("http://daimyo", "qa", "eval", "keeper", "chat", "mem").token("eval-x")


class IdentityTest(unittest.TestCase):
    def test_a_token_verifies_against_the_published_key(self) -> None:
        try:
            from cryptography.hazmat.primitives import hashes, serialization
            from cryptography.hazmat.primitives.asymmetric import ec
            from cryptography.hazmat.primitives.asymmetric.utils import encode_dss_signature
        except ImportError:
            self.skipTest("cryptography is not installed")
        import base64

        from .identity import Issuer

        def unb64(text: str) -> bytes:
            return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))

        pem = ec.generate_private_key(ec.SECP256R1()).private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
        )
        issuer = Issuer(pem, "http://issuer.eval.svc:8080/")
        self.assertEqual(issuer.discovery()["jwks_uri"], "http://issuer.eval.svc:8080/jwks.json")
        header, body, signature = issuer.token("r1-q-1", now=1_800_000_000).split(".")
        claims = json.loads(unb64(body))
        self.assertEqual(
            claims,
            {"iss": "http://issuer.eval.svc:8080", "sub": "r1-q-1", "aud": "daimyo",
             "iat": 1_800_000_000, "exp": 1_800_003_600},
        )
        (jwk,) = issuer.jwks()["keys"]
        self.assertEqual(json.loads(unb64(header))["kid"], jwk["kid"])
        public = ec.EllipticCurvePublicNumbers(
            int.from_bytes(unb64(jwk["x"]), "big"), int.from_bytes(unb64(jwk["y"]), "big"), ec.SECP256R1()
        ).public_key()
        raw = unb64(signature)
        der = encode_dss_signature(int.from_bytes(raw[:32], "big"), int.from_bytes(raw[32:], "big"))
        public.verify(der, f"{header}.{body}".encode(), ec.ECDSA(hashes.SHA256()))


class OtlpTest(unittest.TestCase):
    def test_a_summary_becomes_labelled_gauges(self) -> None:
        from . import otlp

        score = {"n": 10, "errored": 1, "accuracy": 0.8, "low": 0.49, "high": 0.94}
        arm = {"overall": score, "kinds": {"update": score}, "stale": {"n": 5, "count": 1, "rate": 0.2},
               "false_memory": {"n": 0, "count": 0, "rate": None}, "leaks": 0, "tokens_in": 100,
               "tokens_out": 20, "calls": 10, "p50_seconds": 1.0, "p95_seconds": 2.0}
        body = otlp.payload({"suite": "private", "answer_model": "m", "arms": {"memory": arm}}, now=1.0)
        metrics = {m["name"]: m["gauge"]["dataPoints"] for m in body["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]}
        self.assertEqual(len(metrics["daimyo_memory_eval_accuracy"]), 2)
        point = metrics["daimyo_memory_eval_stale_rate"][0]
        self.assertEqual((point["asDouble"], point["timeUnixNano"]), (0.2, "1000000000"))
        labels = {a["key"]: a["value"]["stringValue"] for a in metrics["daimyo_memory_eval_accuracy"][1]["attributes"]}
        self.assertEqual(labels, {"suite": "private", "answer_model": "m", "arm": "memory", "kind": "update"})
        self.assertNotIn("daimyo_memory_eval_false_memory_rate", metrics)


if __name__ == "__main__":
    unittest.main()
