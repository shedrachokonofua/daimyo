"""Okapi BM25 over a small corpus, for the raw-search baseline."""

from __future__ import annotations

import math
import re
from collections import Counter

K1 = 1.5
B = 0.75
WORD = re.compile(r"[a-z0-9]+")


def tokens(text: str) -> list[str]:
    return WORD.findall(text.lower())


def rank(query: str, documents: list[str], top: int) -> list[int]:
    """Indexes of the `top` documents that best match `query`, best first.

    A document that shares no word with the query is left out. Ties keep the
    corpus order.
    """
    corpus = [Counter(tokens(document)) for document in documents]
    lengths = [sum(counts.values()) for counts in corpus]
    average = (sum(lengths) / len(lengths)) if lengths else 0.0
    frequency: Counter[str] = Counter()
    for counts in corpus:
        frequency.update(counts.keys())
    scores = []
    terms = set(tokens(query))
    for index, counts in enumerate(corpus):
        score = 0.0
        for term in terms:
            seen = counts.get(term, 0)
            if not seen:
                continue
            idf = math.log(1 + (len(corpus) - frequency[term] + 0.5) / (frequency[term] + 0.5))
            norm = seen + K1 * (1 - B + B * lengths[index] / average)
            score += idf * seen * (K1 + 1) / norm
        if score > 0:
            scores.append((-score, index))
    return [index for _, index in sorted(scores)[:top]]
