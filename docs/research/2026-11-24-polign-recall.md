# Polign Recall, read against Daimyo's memory

Read 2026-11-24 from the repository itself: [README](https://github.com/Polign/recall/blob/main/README.md),
[developer reference](https://github.com/Polign/recall/blob/main/docs/reference.md),
[LongMemEval harness](https://github.com/Polign/recall/blob/main/eval/longmemeval/README.md) and
[corrections eval](https://github.com/Polign/recall/tree/main/eval/corrections). Nothing was run. The
repository was created 2026-09-12, had 16 stars and is Apache 2.0; its numbers are its authors' own.

## What it is

A Go library, a `recall` binary (MCP and HTTP) and a Python client over a database the operator runs
(its own, PostgreSQL with pgvector, MongoDB or Qdrant). Two halves:

- **Memory.** A memory is a subject, a predicate and a typed value. Writes append assertions and
  retractions to a log; a `Fold` derives current beliefs by the predicate registry's rules: a
  single-valued predicate keeps the newest value, a multi-valued one accumulates, and predicates paired
  under `excludes` (`likes`/`dislikes`) end the same value under the other. Nothing is deleted.
  `history`, `as_of` and `diff` read the log; every belief returns what it replaced and when
  (reference, "Memory records and corrections").
- **State.** Working state, verbatim turns, pointers and an action journal (a tool call recorded before
  it runs and closed with its result), read back as one briefing under a lease when a process resumes
  (README, "State").

## What its own measurements say

- LongMemEval, the 267 user-fact questions, Claude Sonnet 5.5 reading and judging: nothing 6.0, full
  history 88.0, BM25 over sessions top 10 89.9, Recall with word search 88.8, Recall with a model
  embedder 92.9, only the answering sessions 96.6. Tokens handed to the reader per question: Recall
  about 28k, BM25 44k, full history 168k (README, "Benchmark").
- So typed, corrected memory ties plain retrieval over the raw sessions and passes it by three points
  with an embedder. Its gain is in tokens, not in answers. This agrees with what Daimyo measured on one
  person's history the same day: the conversations held 77 of 89 lasting facts and the consolidated
  documents 54.
- The README's comparison with mem0 and Zep is six questions asked three times (18).

## Where it differs from Daimyo

| | Recall | Daimyo (Helm 151) |
|---|---|---|
| Unit of memory | typed fact with history | Markdown documents, and passages of past conversations |
| What was said | kept whole as an episode each fact links to | kept whole (the archive) and searched (`recall_search`, and beside the documents in `memory_search`) |
| A correction | a rule replaces the old value; the answer carries what it replaced and when | the dreamer rewrites the document ("the newer wins"); document versions are kept, a line's history is not |
| Who reconciles | rules; a model only files a statement, never ends one | a model (dreamer), checked by a second model |
| Cost of keeping | about 3.0k tokens to save a message, by its README | observer per conversation plus a nightly dream (about 0.5M fresh input tokens a night for one person) |
| Past moments | `as_of`, `diff` | `since`/`until` on conversation search; documents have versions |

## Worth taking

1. **A stale passage must not answer as current.** Recall folds search results, "so a superseded
   statement ranking top of the search still cannot come back as a live belief" (reference, "Using
   it"). Daimyo's conversation passages carry their date and nothing says a later conversation
   corrected them. Daimyo's private suite does ask this (`update` and `history` cases in
   `scripts/memory_eval/private.py`: the current value has to be given and the stale one may not be
   given as current), on written histories, and the memory arms passed them. It has not been asked of
   a person's real history, nor since `memory_search` began returning conversation passages beside
   the documents, which is where an old passage could now sit next to the current line.
2. **Its corrections eval adds the trap**: say one thing, later say another; a correction must end the
   first ("I love mangoes", "I can't stand mangoes anymore"), and a trap must not ("I also like
   papayas") (`eval/corrections`). Daimyo's `update` cases have the first half and no trap, so a
   consolidation that drops a line it should have kept is not caught by them.
3. **Evidence beside the fact.** Each fact carries the verbatim excerpt it came from and the id of the
   whole text. A consolidated line in a Daimyo document names no conversation; a pointer (conversation
   and date) would let an agent check a line and let the checker verify one without rereading.
4. **Report tokens per answer and an oracle arm.** Its table gives the ceiling (only the answering
   sessions) and what each method costs to read. Daimyo's eval has the full-context and raw-search
   arms and neither of these.

## Not worth taking

- **Typed facts as the store.** By its own table they do not answer better than retrieval over what
  was said, and Daimyo's documents exist for a different job: the index every agent starts with.
- **Running it as a service.** Two months old, state API beta, and release builds send a usage
  heartbeat unless turned off (README, "Usage statistics").
- **Its state half.** Daimyo's tasks, sessions and their archive already own resume.
