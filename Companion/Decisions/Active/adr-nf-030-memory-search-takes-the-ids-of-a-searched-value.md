# ADR-NF-030: Memory Search Takes the Ids of a Searched Value

**Status:** Accepted (2026-12-19). Caller: the Thunderbird add-on's Chat History search. Follows ADR-NF-029.

## Context

Stored AI text writes each private value as a token, `[CODE_<id>]`, with a 10-character keyed id (lower-case letters
and digits) that the caller computes from the value; the value itself lives beside the row (ADR-NF-029) and is never
indexed. The tokenizer indexes the id as a word. So a user who searches their chat history for a value finds the
rows that hold it as text, and none of the rows that hold its token.

## Decision

- `memorySearch` takes an optional `ids`, an array of strings: the keyed ids of what the user typed, one per kind.
  Only strings of exactly 10 ASCII lower-case letters and digits are taken, each once, at most
  `MEMORY_SEARCH_MAX_IDS` (100) in the order sent; anything else is left out.
- Each id is ORed into the keyword expression as an exact word (quoted, no prefix star, so an id never finds a longer
  word): `(<the query's expression>) OR "id1" OR "id2"` (all of it matched in the text alone, ADR-NF-031). A
  query with no keyword term searches the ids alone.
- The vector leg embeds the query alone. An empty query lists by date and ignores `ids`.
- A query that keeps a capital `NOT` gets no id alternatives: `(a NOT b) OR "id"` would bring back an entry the query
  excludes (ADR-NF-019). It answers as it did, by keyword.
- Every keyword match is a hybrid result (ADR-NF-020), so an id match is answered within the candidate pool
  (`limit` x `CANDIDATE_MULTIPLIER`, ADR-NF-013) like any keyword match.
- No capability flag: an older helper ignores the field, and the search then finds what it found before.

## Rejected

- Replacing only the value's term with `(term OR "id")`: the caller sends ids for the whole query and for each word,
  so it does not say which term each id belongs to, and the OR over the whole expression finds the rows a user means.
- Indexing the values: a stored value must never be in an index (ADR-NF-029).

## Evidence

`fts::memory_db::tests::memory_search_finds_the_ids_of_a_searched_value` (keyword only) and
`..._with_the_model` (hybrid): the id finds the row holding its token and not a longer word starting with it;
duplicates, upper case, wrong lengths, punctuation, non-ASCII and non-strings are left out; an id past the cap is not
searched; a query with a kept `NOT` excludes as before; a query of only punctuation searches the ids; an empty query
lists by date.
