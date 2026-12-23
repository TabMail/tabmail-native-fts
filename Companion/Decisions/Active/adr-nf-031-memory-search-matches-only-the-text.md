# ADR-NF-031: Memory Search Matches Only the Text

**Status:** Accepted (2026-12-22, native-fts #15). Callers: Thunderbird (memory search tool, Chat History search),
TabMail Voice (memory search).

## Context

`memory_fts` indexes four columns: `memId`, `role`, `content` and `sessionId`. A search word matched in any of them.
Thunderbird and Voice store `role: "session"` with every chat, and the `meeting` synonym group holds `session`, so
`meeting`, `call` or `sync` matched every stored chat. Words like `turn` or `chat` matched by id.

## Decision

- The whole keyword expression, the ids of a searched value (ADR-NF-030) included, is written
  `{content} : (<expression>)` (`memory_fts_query`): FTS5 matches it in the text alone. Both keyword reads use it (the
  search without the model and the hybrid search's keyword candidates).
- Nothing stored changes and no index is rebuilt: the labels stay indexed, unread by a search.
- No capability flag and no wire change: a caller sends the same query and gets fewer wrong rows.

No caller searched by a label: each sends what a user typed or a model wrote, or an empty query, which lists by date.
Reading an entry by its id does not go through the search.

## Rejected

- Taking `session` out of the synonym group: `turn`, `chat` and the ids would still match.
- Making the labels `UNINDEXED`: a rebuild of every stored memory for the same result.
- The same for mail (`msgId`): not part of this decision; see native-fts #15.

## Evidence

`fts::memory_db::tests::memory_search_matches_only_the_text` (words, synonyms, a phrase, a prefix, operators, both
spellings of an apostrophe, ids) and its twin with the model. Both fail without
the filter. The memory test of a match by `memId` alone (ADR-NF-020) was removed: that match is what this decision ends.
