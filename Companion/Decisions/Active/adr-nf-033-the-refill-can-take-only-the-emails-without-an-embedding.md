# ADR-NF-033: The Refill Can Take Only the Emails Without an Embedding

**Status:** Accepted (2026-12-30, issue #104).

## Context

Some emails can stay without an embedding while others have one: indexed in a session without the model, followed by a
start of the helper alone that indexes new mail with it (ADR-NF-032), or a refill that was stopped. The add-on refills
only when no email has one, and a refill begins with `rebuildEmbeddingsStart`, which clears all of them. So these emails
were found by their words only, until a "Full Reindex".

## Decision

1. `rebuildEmbeddingsBatch` takes `onlyMissing: true` for emails: the same walk by row id, with the added condition that
   the email has no embedding. The caller sends it without `rebuildEmbeddingsStart`, from `lastRowid` 0 until `done`.
2. The condition reads `messages_vec_rowids`, sqlite-vec's own table of the rows it holds, by row id. It is not part of
   sqlite-vec's documented interface. The alternative, asking `messages_vec` for each email, goes through the vector
   table and took 0.4 to 2.7 s for the index measured below, instead of about 0.2 s. A test against the real table fails
   if an update of sqlite-vec changes it.
3. No stored value, index or migration. An email that cannot be embedded is passed once in a walk and asked again in the
   next one.
4. Capability `rebuildOnlyMissingV1`. An older helper ignores the option and embeds every email again, so a caller must
   not send it without the flag.

## Consequences

- A caller sees a gap by comparing `docs` with `vecDocs` in `stats`. Removing an email removes its embedding in the same
  transaction (tested), so a removal leaves nothing that would hide one. Two helpers at work on one index are the exception:
  a refill reads its emails before its transaction begins, so one that the other helper removes in that moment leaves an
  embedding without an email. The refill of all emails has the same window.
- Memory rows keep the walk over all of them: `onlyMissing` is not read for `target: "memory"`.
- An email whose text is gone from its shard is taken in each walk and gets nothing, as in the refill of all emails.

## Measured

300,000 made-up emails (1.08 GB), 500 per request, Apple silicon, a busy machine; the file out of the system's cache, then
in it:

| Emails without an embedding | One request, median | Finding all of them |
|---|---|---|
| 0 or 60 | one request for the whole index | 208 / 37 ms |
| 150,000 | 0.7 / 0.15 ms | 217 / 45 ms |
| 299,000 | 0.3 / 0.05 ms | 170 / 30 ms |

Embedding one email took 54 to 70 ms on the same machine. Memory: 14 to 20 MB more, SQLite's page cache.
