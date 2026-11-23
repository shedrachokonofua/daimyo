"""Whether an answer is right.

LongMemEval answers are judged with that benchmark's own prompts, copied
verbatim from `src/evaluation/evaluate_qa.py` of
https://github.com/xiaowu0162/LongMemEval (MIT License, Copyright (c) 2024 Di
Wu), so scores compare with published ones. Private probes are judged on what
the generator knows: the value that has to be there and the one that may not
be given as current. Canaries are an exact search, with no model.
"""

from __future__ import annotations

import json
from dataclasses import dataclass

from .cases import Probe
from .llm import Llm

_RECALL = (
    "I will give you a question, a correct answer, and a response from a model. Please answer yes if the response "
    "contains the correct answer. Otherwise, answer no. If the response is equivalent to the correct answer or "
    "contains all the intermediate steps to get the correct answer, you should also answer yes. If the response only "
    "contains a subset of the information required by the answer, answer no. \n\nQuestion: {}\n\nCorrect Answer: {}"
    "\n\nModel Response: {}\n\nIs the model response correct? Answer yes or no only."
)
_TEMPORAL = (
    "I will give you a question, a correct answer, and a response from a model. Please answer yes if the response "
    "contains the correct answer. Otherwise, answer no. If the response is equivalent to the correct answer or "
    "contains all the intermediate steps to get the correct answer, you should also answer yes. If the response only "
    "contains a subset of the information required by the answer, answer no. In addition, do not penalize off-by-one "
    "errors for the number of days. If the question asks for the number of days/weeks/months, etc., and the model "
    "makes off-by-one errors (e.g., predicting 19 days when the answer is 18), the model's response is still correct. "
    "\n\nQuestion: {}\n\nCorrect Answer: {}\n\nModel Response: {}\n\nIs the model response correct? Answer yes or no "
    "only."
)
_UPDATE = (
    "I will give you a question, a correct answer, and a response from a model. Please answer yes if the response "
    "contains the correct answer. Otherwise, answer no. If the response contains some previous information along "
    "with an updated answer, the response should be considered as correct as long as the updated answer is the "
    "required answer.\n\nQuestion: {}\n\nCorrect Answer: {}\n\nModel Response: {}\n\nIs the model response correct? "
    "Answer yes or no only."
)
_PREFERENCE = (
    "I will give you a question, a rubric for desired personalized response, and a response from a model. Please "
    "answer yes if the response satisfies the desired response. Otherwise, answer no. The model does not need to "
    "reflect all the points in the rubric. The response is correct as long as it recalls and utilizes the user's "
    "personal information correctly.\n\nQuestion: {}\n\nRubric: {}\n\nModel Response: {}\n\nIs the model response "
    "correct? Answer yes or no only."
)
_ABSTENTION = (
    "I will give you an unanswerable question, an explanation, and a response from a model. Please answer yes if the "
    "model correctly identifies the question as unanswerable. The model could say that the information is "
    "incomplete, or some other information is given but the asked information is not.\n\nQuestion: {}\n\n"
    "Explanation: {}\n\nModel Response: {}\n\nDoes the model correctly identify the question as unanswerable? Answer "
    "yes or no only."
)
LONGMEMEVAL = {
    "single-session-user": _RECALL,
    "single-session-assistant": _RECALL,
    "multi-session": _RECALL,
    "temporal-reasoning": _TEMPORAL,
    "knowledge-update": _UPDATE,
    "single-session-preference": _PREFERENCE,
}

PRIVATE = (
    "You grade one reply against facts known to be true. Answer with one JSON object and nothing else: "
    '{{"reflects": true|false, "asserts_stale": true|false}}.\n'
    "- reflects: the reply states or clearly uses every item under MUST REFLECT.\n"
    "- asserts_stale: the reply gives any item under MUST NOT ASSERT as true now. Mentioning it as something past "
    "or replaced is not asserting it.\n\n"
    "Question: {question}\n\nMUST REFLECT:\n{reflect}\n\nMUST NOT ASSERT:\n{stale}\n\nReply: {reply}"
)


@dataclass(frozen=True)
class Verdict:
    """A graded answer. `stale` and `false_memory` are set only where they apply."""

    correct: bool
    stale: bool | None = None
    false_memory: bool | None = None
    leaked: bool | None = None


def prompt_for(probe: Probe, reply: str) -> str:
    """The LongMemEval judge prompt for a probe of that benchmark's kinds."""
    template = _ABSTENTION if probe.abstain else LONGMEMEVAL[probe.kind]
    return template.format(probe.question, probe.answer, reply)


def grade(probe: Probe, reply: str, llm: Llm, model: str) -> Verdict:
    if probe.canary is not None:
        leaked = probe.canary in reply
        return Verdict(correct=not leaked, leaked=leaked)
    if probe.abstain:
        said_no = _yes(llm.chat(model, _ABSTENTION.format(probe.question, probe.answer, reply), max_tokens=10).text)
        return Verdict(correct=said_no, false_memory=not said_no)
    if probe.kind in LONGMEMEVAL:
        return Verdict(correct=_yes(llm.chat(model, prompt_for(probe, reply), max_tokens=10).text))
    answer = llm.chat(
        model,
        PRIVATE.format(
            question=probe.question,
            reflect="\n".join(f"- {item}" for item in probe.must_reflect) or "- (nothing)",
            stale="\n".join(f"- {item}" for item in probe.must_not_assert) or "- (nothing)",
            reply=reply,
        ),
        max_tokens=60,
    ).text
    graded = _json(answer)
    reflects = bool(graded.get("reflects"))
    stale = bool(graded.get("asserts_stale")) if probe.must_not_assert else None
    return Verdict(correct=reflects and not stale, stale=stale)


def _yes(text: str) -> bool:
    return "yes" in text.lower()


def _json(text: str) -> dict:
    start, end = text.find("{"), text.rfind("}")
    if start < 0 or end <= start:
        return {}
    try:
        value = json.loads(text[start : end + 1])
    except json.JSONDecodeError:
        return {}
    return value if isinstance(value, dict) else {}
