# ADR-NF-015: Memory Dates Are Indexed

**Status:** Accepted (2026-10-22, owner: "add an index as immediate followup pr"). Follows ADR-NF-012
item 3, which left each `memoryRead` scanning every entry's date.

## Context

`memory_meta` (`rowid`, `dateMs`, `sessionId`, `turnIndex`) had no index on `dateMs`. Since ADR-NF-012
items 2 and 3, the memory listing (`memorySearch` with no query) and `memoryRead`
(`memory_read_by_timestamp`) pick their rows from `memory_meta` by date before reading any content.
That removed the content scan, but each request still scanned every entry's date. Thunderbird's
`memory_read` (#151) and Chat History issue one `memoryRead` per listed millisecond, so the scan was
paid many times per call, on the reader thread email search also uses. Measured with a cold reader:
a one-entry read in a memory of 20,000 short entries read about 170 pages from disk, against 6 in a
memory of 200.

## Decision

`memory_meta` gets an index on `dateMs` (`memory_meta_dateMs`, `MEMORY_META_DATE_INDEX` in
`memory_db.rs`). `init_memory_database` creates it with the schema, which also covers memoryClear's
fresh database and the writer's reopen after a failed clear. `open_or_create_memory_db` creates it on
the first open of a memory written before it (`CREATE INDEX IF NOT EXISTS`). That open now decides
"existing memory" by `memory_meta`, the table the index is on, not by `memory_fts`: a memory whose
creation stopped between the two (a full disk, a crash) goes through `init_memory_database` again,
whose `IF NOT EXISTS` statements complete it, instead of failing the index, and so every start. Reader connections use it once it exists, because SQLite re-prepares a statement after a schema change.

- **Queries that use it** (checked with `EXPLAIN QUERY PLAN` on the bundled SQLite 3.46.0):
  - `memoryRead`'s date subquery: a covering-index range search.
  - The listing, with and without dates.
  - The oldest-first removal (`ORDER BY dateMs ASC, rowid ASC`; the index carries the rowid).
  - The hybrid search's vector date filter (ADR-NF-016, #26): its eligible rowids come from a
    `memory_meta` date range, now a covering-index range search.
- **Queries whose plan is unchanged:** the keyword searches with dates still start from the
  `memory_fts` MATCH and look up `memory_meta` by rowid.
- **`memoryDebugSample`** scanned `memory_fts` on SQLite 3.46.0. On 3.54.1 the same query starts
  from this index and reads only its ten entries; a test pins that plan. Each entry's text is cut to
  `config::sqlite::DEBUG_SAMPLE_PREVIEW_CHARS`, as ten whole ones could pass the 1 MiB cap (#32).

Results are unchanged, including the order of entries sharing a millisecond: the listing and
`memoryRead` now order them by `rowid` (the order they were written), as the oldest-first removal
already did. Without that tiebreak the listing returned them in reverse, because the index is read
backwards for `dateMs DESC`; SQLite leaves the order of tied rows to the plan. The protocol is
unchanged.

**Compatibility:** an older helper (or Voice's bundled one) opening a memory with the index keeps it
up to date, and its queries may use it, with no tiebreak. After a downgrade to 0.11.8 (Voice's pin
and Thunderbird's latest release), only its listing with both `from` and `to` returns entries
sharing a millisecond in reverse write order; its other listings and its `memoryRead` keep their
order. Unreleased builds from #34 on reverse ties in every listing shape. Its
memoryClear recreates the memory without the index, and the next newer helper's open builds it. No schema version is involved (`SCHEMA_VERSION` is the email
index's).

## Consequences

- **A read by date costs about the same whatever the memory's size.** A one-entry `memoryRead` or a
  three-entry dated listing page reads 8 pages from disk at 20,000 entries and 6 at 200 (about 170
  at 20,000 without the index). Tests:
  - `a_read_by_date_costs_the_same_whatever_the_memorys_size` (on memories memoryClear rebuilt)
  - `a_memory_written_before_the_date_index_gets_it_on_open`
  - `entries_sharing_a_millisecond_keep_the_order_they_were_written_in` (listing and `memoryRead`;
    listing pages cut inside a group of tied entries, and a read's 50-entry cap inside one)
  - `a_memory_whose_creation_stopped_after_its_first_table_opens_and_works`
  - `a_new_memory_whose_date_index_cannot_be_built_fails_init_and_keeps_its_entries` and
    `an_older_memory_whose_date_index_cannot_be_built_fails_open_and_the_next_open_builds_it`
    (a failed build fails init or the open visibly, keeps every entry, and the next one builds it;
    *since the 2026-10-25 amendment below, a failed open no longer fails init*)
- **A build that fails stops init**, as any init statement does: the helper exits, and the next
  start tries again. If a `memory_meta` page is already corrupt at the first open of an older
  memory, every start fails until the memory is removed (Thunderbird's Clear chat history runs
  through the helper, so it cannot help; Voice's clear deletes the folder). No TabMail code writes
  such a page, and a corrupt `memory_fts` page already stops init. The owner chose to ship this
  as is on 2026-10-22; tracked in #41.
  *Amended 2026-10-25 (#41, raised to P2 by the owner): init no longer fails for a memory it
  cannot open. Any failure of `open_or_create_memory_db` on start (a corrupt schema page, a corrupt
  `memory_meta` page that stops the index build, a corrupt `memory_fts` page that stops its count, a
  full disk) leaves the memory closed: `handle_init` puts an in-memory stand-in in its place, as a
  failed clear does, and so does the reader's memory open at thread start. Each request tries to
  open it again (`reopen_stand_in`); memory requests answer an error until it opens, memoryClear
  (Clear chat history) rebuilds it, date index included, and email search is unaffected. Nothing is
  deleted until the user clears. `memoryDocs` is null exactly when the memory was left closed (only
  a Voice test stub reads it). The open itself is unchanged, so a failed index build on an older
  memory still fails the open, and the next start that can builds the index. A first attempt
  (7509dee) made the index build and the counts non-fatal inside the open; Codex r2 found the
  schema page failing earlier, at the FTS5 probe, so the one stand-in replaced those catches.
  Test: the process test `test_a_corrupt_memory_page_never_stops_init_and_clear_recovers_it` (a
  healthy control and a corrupt schema page, `memory_meta`, `memory_fts_content`, `_data`,
  `_docsize`, `_idx`, `_config`; two starts, entries kept before the clear, then recovery).*
  *Amended 2026-11-27 (#42): deciding "existing memory" by `memory_meta` left one narrower window. A
  first setup that stopped after `memory_meta` but before `memory_ids` (each schema statement
  commits on its own) counted as existing, so `memory_ids` was never created and every write failed
  with "no such table: memory_ids" until the user cleared the memory. Every open of an existing
  memory now also runs the three entry tables' `CREATE … IF NOT EXISTS` statements
  (`create_memory_tables`, shared with `init_memory_database`), so such a memory is completed on its
  next open and keeps whatever it held. That open already added `memory_vec` when it was missing
  (`ensure_memory_vector_tables`, with `embed_cache` alongside) and builds the date index. A setup
  that stopped between `memory_vec` and `embed_cache` stays without `embed_cache`, which is
  harmless: memory embeddings are computed directly and the memory's two cache deletes ignore a
  missing table. Such a memory keeps FTS5's default merge settings, because the setup stopped before
  `init_memory_database` set them. That changes how often index segments merge (I/O and file size),
  never what a write stores; under a size limit a trim may also reach the oldest entries slightly
  sooner, as it already could on a setup that stopped after `memory_ids`. On an intact memory the
  statements change nothing. Considered and not taken: deciding "existing" by `memory_ids` instead
  (one word, but it ties the check to whichever table is created last), and one transaction around
  the first setup (it closes every window for new memories but cannot repair a file already left
  broken). Tests: `a_memory_whose_creation_stopped_after_memory_meta_opens_and_takes_writes` (the
  disk fills right after `memory_meta`) and
  `a_memory_an_earlier_open_left_without_memory_ids_opens_and_takes_writes` (an earlier helper that
  also decides by `memory_meta` already opened it and added the vector tables and the date index; a
  helper that decides by `memory_fts` adds only the vector tables); in both the next open takes
  writes, and the writer and a separate reader read them back.*
- **Build cost on an existing memory:** once, on the first open. It reads the dates alone: about
  0.1 s for 300,000 dates on an Apple Silicon Mac.
- **Ongoing cost:** each memory write and removal also updates the index. The index takes about 15
  bytes per entry on disk, which counts toward the client's `maxBytes` (ADR-NF-008) like the rest
  of the memory.

## Alternatives considered

- **Keep the date scan (ADR-NF-012 item 3 as merged):** linear in the number of entries, but dates
  only. The owner chose the index.
