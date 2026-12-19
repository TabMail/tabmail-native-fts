# ADR-NF-029: Memory Rows Keep Their Private-Value Entries

**Status:** Accepted (2026-12-18). Callers: the Thunderbird add-on and TabMail Voice, which store AI text with each
private value written as a token (`[CODE_<id>]`) and the values beside it.

## Context

The add-on and Voice store a chat turn's text with its private values replaced by tokens, and the values in a list of
`{kind, id, value}` entries beside the text. A memory row outlives its turn (the add-on drops turns past its
limit while the rows stay; a Voice `remember` row has no turn), so the entries have to live with the row in the
helper, or a row read later has tokens and no values.

## Decision

- `memory_meta` gains `privacyValues TEXT`: an `ALTER TABLE ... ADD COLUMN` when it is missing (constant time, no
  rewrite), run by `create_memory_tables`, which every writer open calls (the start's open, the writer's reopen after
  a failed one, a clear's rebuild); in the create statement for a new database. It is not an FTS5 column and never indexed, so a
  search by a value finds nothing; it goes with its row on every remove, trim and clear.
- `memoryIndexBatch` takes `rows[i].privacyValues`, an array. Only entries whose `kind`, `id` and `value` are
  all strings are kept, with only those fields; none kept stores NULL.
- Every memory read and search returns `privacyValues` on each row that has entries (listing, keyword, hybrid,
  meaning-only, read by time); a row with none has no field. A `previewChars` cut keeps only the entries whose id
  (any letter case) still appears in its cut text. A value has no maximum length (a link), so the cut alone does not
  bound the reply: the reply's rows, in result order, are charged for the entries they keep against a budget of
  `PREVIEW_ENTRY_BUDGET_BYTES` (256 KiB, a quarter of Thunderbird's 1 MiB cap). A row whose entries do not fit in what
  is left returns none and shows its ids as ids; a later row with fewer may still fit.
- `readSources` and the debug sample return content only.
- Opening an older memory takes the write lock once, for the ALTER. If another helper holds it past the busy
  timeout at that moment, or the disk is full, the open fails as any open does, and memory reads fail on the missing
  column until the next writer request reopens the memory and adds it. Accepted: once per memory, healed by the next
  writer request, no data lost.
- No capability flag: a row an older helper indexed without entries shows its ids as ids, which is visible and never
  a value, and the helper releases before its callers.

## Evidence

`fts::memory_db::tests`: every path returns the row's entries, malformed entries are dropped, an existing database
gains the column on open, remove, trim and clear leave none, entries are never indexed, a preview keeps only the
entries it shows (in the content or the snippet), a 50-row preview listing whose whole entries pass 1 MiB stays under
the cap, and 100 previews of ten 1 KB links each stay under it by the budget.
