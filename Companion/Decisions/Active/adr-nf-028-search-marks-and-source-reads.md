# ADR-NF-028: Search Marks on Request, and a Source Read for a Result Page

**Status:** Accepted (2026-12-14). Caller: Thunderbird's `email_search` and `memory_search` chat
tools, which filter private values out of what they send the model. TabMail Voice, the Chat History tab
and `memory_read` send neither option and are unchanged.

## Context

The add-on now filters every text it sends the model, and a search snippet is a cut of a longer text:
the filter has to read the text around the snippet to know whether a value runs across the snippet's
edge. The helper answers `search` and `memorySearch` with a snippet only (email bodies are not in the
reply; memory results are cut to `previewChars`), and marks matches with `[` and `]`, which the caller
cannot tell from brackets in the text itself, nor a cut from the text's own end.

## Decision

1. **`marks: true`** on `search` and `memorySearch`: `snippet()` marks a match with U+0001 and U+0002
   instead of `[` and `]`, in every path (keyword only, and the hybrid relevance and date sorts). With
   `previewChars`, a memory result's `content` or `snippet` that was cut is its first `previewChars`
   characters followed by `…`, the ellipsis `snippet()` writes. Without the option, or with any value but `true`, every reply is as before.
2. **`readSources`** (reader): `{ msgIds: [...], maxUnits }` or `{ memIds: [...], maxUnits }`, exactly
   one of the two lists, at most `READ_SOURCES_MAX_IDS` (100) ids, `maxUnits` a positive integer of at
   most `READ_SOURCES_MAX_UNITS` (100,000). It answers `{ ok, results, next }`, one result per id in
   request order:
   - an email hit: `msgId` and the other columns its snippet can come from (`subject, from_, to_, cc,
     bcc, body, attachmentNames`), read as `getMessageByMsgId` reads them. `msgId` is an indexed column
     too, so a free search term can match it and the snippet can be cut from it: the result's `msgId` is
     one of its sources;
   - a memory hit: `memId` and `content`, found by its rowid in `memory_ids`;
   - `missing: true` when the id is not indexed (removed since the search);
   - `tooLong: true`, with no text, when the hit's columns hold more than `maxUnits` UTF-16 units
     together (the caller withholds that excerpt).
   One read transaction per request.
3. **Byte bound.** Results stop before their serialized size passes `READ_SOURCES_REPLY_MAX_BYTES`
   (768 KiB), so the reply stays under Thunderbird's 1 MiB native-messaging cap; `next` is then the
   index of the first id not answered (null when all were). JSON writes a UTF-16 unit in at most 6
   bytes, so one hit at `READ_SOURCES_MAX_UNITS` always fits and every request answers at least one.
4. **Capability** `excerptSourcesV1` in `hello` covers both: an add-on that meets a helper without it
   withholds search excerpts rather than send them unfiltered.

## Consequences

- One new read by memId of a memory row's content; the email read reuses `getMessageByMsgId`'s.
- No stored data changes, no schema change, no new crate.

## Tests

`search_marks_matches_with_controls_only_when_asked` (keyword and, with the model, hybrid in all three
sorts; red with brackets in any path), `memory_search_marks_and_ends_a_cut_with_an_ellipsis_when_asked`,
`read_email_sources_returns_each_hits_columns_or_why_not` (UTF-16 count at and over the bound),
`read_email_sources_stops_at_the_reply_budget`, `read_memory_sources_returns_each_turns_content_or_why_not`,
`test_dispatch_read_sources_routes_and_validates`, and the `hello` capability test.
