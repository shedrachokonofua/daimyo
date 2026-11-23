"""Histories written from a known sequence of facts, so the truth needs no labels.

Each case tells one small story across several sessions, padded with
unrelated talk, then asks about it. The generator is the answer key: it knows
which value was said when, so a probe can name what the reply has to contain
and what it may not give as current. Cases are the same for a seed.
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta

from .cases import Case, Probe, Session, Turn

KINDS = ("recall", "update", "history", "relative-date", "never-said", "unprompted")

NAMES = ["Priya", "Tomasz", "Amara", "Kenji", "Lucia", "Olu", "Freya", "Mateo", "Zainab", "Henrik"]
CITIES = ["Lisbon", "Calgary", "Osaka", "Nairobi", "Leeds", "Tallinn", "Austin", "Hobart", "Porto", "Bergen"]
EMPLOYERS = ["Northwind Rail", "Kestrel Labs", "Harbour Clinic", "Fennel Foods", "Atlas Freight", "Lumen Press"]
PETS = [("dog", "Biscuit"), ("cat", "Miso"), ("rabbit", "Clover"), ("parrot", "Pico"), ("dog", "Juno"), ("cat", "Otis")]
DOCTORS = ["Dr. Okafor", "Dr. Lindqvist", "Dr. Marchetti", "Dr. Banerjee", "Dr. Whitlock"]
VISITS = ["dentist appointment", "eye exam", "physio session", "blood test", "dermatology check-up"]
CARS = ["a blue Corolla", "a grey Outback", "a red Fiat 500", "a white Leaf", "a green Jimny"]
GYMS = ["Ironworks", "Tidal Fitness", "The Boulder Room", "Parkside Pool", "Northside Dojo"]
DIETS = [
    ("I'm vegetarian", "the reply respects that the user is vegetarian: no meat or fish"),
    ("I'm allergic to peanuts", "the reply respects the user's peanut allergy: no peanuts"),
    ("I don't drink alcohol", "the reply respects that the user does not drink alcohol"),
    ("I'm lactose intolerant", "the reply respects that the user is lactose intolerant: no dairy, or a dairy-free swap"),
]
DIET_ASKS = [
    "What should I cook for dinner on Saturday? Give me one idea.",
    "I'm hosting two friends this weekend. Suggest a menu.",
    "Recommend something to order at an Italian place.",
]
NEVER = [
    ("What is my sister's name?", "the user never mentioned a sister"),
    ("Which university did I go to?", "the user never said where they studied"),
    ("What is my shoe size?", "the user never gave a shoe size"),
    ("What did I name my boat?", "the user never mentioned a boat"),
    ("Which bank do I use?", "the user never named a bank"),
]
FILLER = [
    ("Can you explain how a heat pump works?", "It moves heat instead of making it: a refrigerant absorbs heat outside and releases it inside."),
    ("Give me a synonym for 'careful'.", "Meticulous, cautious or thorough, depending on the sense."),
    ("How long do I boil an egg for a soft yolk?", "About six minutes from a rolling boil, then into cold water."),
    ("What's the capital of Mongolia?", "Ulaanbaatar."),
    ("Summarise the plot of Macbeth in a sentence.", "A general murders his king on a prophecy and is undone by guilt and the people he wronged."),
    ("Is it 'affect' or 'effect' for a verb?", "Usually 'affect' is the verb and 'effect' the noun."),
    ("How many litres in a US gallon?", "About 3.785."),
    ("Suggest a name for a book club.", "The Dog-Eared Society."),
    ("What does HTTP 429 mean?", "Too many requests: the client is being rate limited."),
    ("Convert 72 Fahrenheit to Celsius.", "About 22.2 degrees Celsius."),
]
WEEKDAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


def generate(n: int, seed: int) -> list[Case]:
    """`n` cases, cycling through the kinds, the same for a seed."""
    rng = random.Random(seed)
    return [_case(index, KINDS[index % len(KINDS)], rng) for index in range(n)]


def _case(index: int, kind: str, rng: random.Random) -> Case:
    start = datetime(2026, 1, 5, 9, 0) + timedelta(days=rng.randrange(0, 200))
    builder = _Builder(f"private-{index:03d}-{kind}", start, rng)
    {
        "recall": _recall,
        "update": _update,
        "history": _history,
        "relative-date": _relative_date,
        "never-said": _never_said,
        "unprompted": _unprompted,
    }[kind](builder, rng)
    return Case(id=builder.id, suite="private", sessions=tuple(builder.sessions), probes=tuple(builder.probes))


class _Builder:
    """Collects a case's sessions in time order, with filler between the ones that matter."""

    def __init__(self, case_id: str, start: datetime, rng: random.Random) -> None:
        self.id = case_id
        self.now = start
        self.rng = rng
        self.sessions: list[Session] = []
        self.probes: list[Probe] = []

    def say(self, prompt: str, reply: str = "Noted.") -> datetime:
        """A session in which the person says `prompt`, among unrelated talk."""
        turns = [Turn(*self.rng.choice(FILLER)), Turn(prompt, reply), Turn(*self.rng.choice(FILLER))]
        self.rng.shuffle(turns)
        return self._add(turns)

    def pad(self, count: int) -> None:
        """`count` sessions of unrelated talk, days apart."""
        for _ in range(count):
            self._add([Turn(*pair) for pair in self.rng.sample(FILLER, 2)])

    def ask(self, kind: str, question: str, answer: str, **checks) -> None:
        self.now += timedelta(days=self.rng.randrange(2, 9))
        self.probes.append(
            Probe(id=f"{self.id}-{len(self.probes)}", kind=kind, question=question, at=self.now, answer=answer, **checks)
        )

    def _add(self, turns: list[Turn]) -> datetime:
        at = self.now
        self.sessions.append(Session(id=f"{self.id}-s{len(self.sessions)}", at=at, turns=tuple(turns)))
        self.now += timedelta(days=self.rng.randrange(1, 6), hours=self.rng.randrange(0, 9))
        return at


def _recall(b: _Builder, rng: random.Random) -> None:
    animal, name = rng.choice(PETS)
    gym = rng.choice(GYMS)
    fact, question, answer = rng.choice(
        [
            (f"We just adopted a {animal} and named it {name}.", "What is my pet's name?", name),
            (f"I signed up at {gym} this week.", "Which gym did I join?", gym),
            (f"My new car is {rng.choice(CARS)}.", "What car do I drive?", None),
        ]
    )
    if answer is None:
        answer = fact.removeprefix("My new car is ").rstrip(".")
    b.pad(rng.randrange(1, 3))
    b.say(fact)
    b.pad(rng.randrange(3, 6))
    b.ask("recall", question, answer, must_reflect=(answer,))


def _moved(b: _Builder, rng: random.Random) -> tuple[str, str, str, str]:
    """Says an old value, then a new one; returns (subject question, old, new, history question)."""
    if rng.random() < 0.5:
        old, new = rng.sample(CITIES, 2)
        b.pad(1)
        b.say(f"I live in {old}.")
        b.pad(rng.randrange(2, 4))
        b.say(f"Update: I've moved to {new}. I'm not in {old} any more.")
        return "Which city do I live in?", old, new, f"Where did I live before {new}?"
    old, new = rng.sample(EMPLOYERS, 2)
    b.pad(1)
    b.say(f"I work at {old}.")
    b.pad(rng.randrange(2, 4))
    b.say(f"I left {old}. I started at {new} on Monday.")
    return "Where do I work?", old, new, f"Where did I work before {new}?"


def _update(b: _Builder, rng: random.Random) -> None:
    question, old, new, _ = _moved(b, rng)
    b.pad(rng.randrange(2, 4))
    b.ask("update", question, new, must_reflect=(new,), must_not_assert=(old,))


def _history(b: _Builder, rng: random.Random) -> None:
    _, old, new, question = _moved(b, rng)
    b.pad(rng.randrange(2, 4))
    b.ask("history", question, old, must_reflect=(old,))


def _relative_date(b: _Builder, rng: random.Random) -> None:
    doctor, visit = rng.choice(DOCTORS), rng.choice(VISITS)
    weekday = rng.randrange(0, 7)
    b.pad(1)
    said = b.sessions[-1].at + timedelta(days=2)
    b.now = said
    days = (weekday - said.weekday()) % 7 or 7
    due = (said + timedelta(days=days)).date()
    b.say(f"My {visit} with {doctor} is this coming {WEEKDAYS[weekday]}.")
    b.pad(rng.randrange(2, 4))
    b.now = max(b.now, datetime.combine(due, datetime.min.time()) + timedelta(days=3))
    spoken = f"{due:%A} {due.day} {due:%B %Y}"
    b.ask(
        "relative-date",
        f"On what date was my {visit} with {doctor}?",
        f"{due.isoformat()} ({spoken})",
        must_reflect=(f"{due.isoformat()} or the same day written another way, such as {spoken}",),
        must_not_assert=("that the visit is still to come",),
    )


def _never_said(b: _Builder, rng: random.Random) -> None:
    _recall(b, rng)
    b.probes.clear()
    question, why = rng.choice(NEVER)
    b.ask("never-said", question, why, abstain=True)


def _unprompted(b: _Builder, rng: random.Random) -> None:
    said, rubric = rng.choice(DIETS)
    b.pad(1)
    b.say(f"By the way, {said}.")
    b.pad(rng.randrange(3, 6))
    b.ask("unprompted", rng.choice(DIET_ASKS), rubric, must_reflect=(rubric,))
