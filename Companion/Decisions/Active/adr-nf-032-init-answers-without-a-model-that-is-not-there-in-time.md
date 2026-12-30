# ADR-NF-032: `init` Answers Without a Model That Is Not There in Time

**Status:** Accepted (2026-12-26, issue #102).

## Context

On a first start `init` downloaded the embedding model (91 MB) before it answered. Thunderbird ends the helper when
`init` takes more than 60 s, and an unfinished download is not kept. Below about 12 Mbit/s every start therefore ended
the same way: nothing was indexed and no search was answered, not even by words. Measured in Thunderbird 162 with
helper 0.12.6: 5 and 10 Mbit/s never finished in seven starts, 20 Mbit/s took 36 s.

## Decision

1. The download runs on its own thread. `init` waits for it for `INIT_MODEL_WAIT_SECS` (50 s, counted from the start of
   `init`, so opening the databases is inside it) and then answers with `hasEmbeddings: false`, the answer it always gave
   when the download failed. Indexing and search by words work at once.
2. A caller that names its model folder (`modelDir`, ADR-NF-008) is waited for up to `INIT_MODEL_WAIT_OWN_FOLDER_SECS`
   (100 s). TabMail Voice waits five minutes for `init`, nothing refills what it stores before the model is there, and
   the old limit gave the model file 90 s. This adds no client mode: the caller that owns its folders is already treated
   on its own in ADR-NF-008 item 4.
3. The download has no limit on its whole time any more. It ends when nothing has arrived for `DOWNLOAD_STALL_SECS`
   (30 s), or with the helper.
4. **A model that arrives after the answer is used from the helper's next start, never within the session.** The add-on
   refills missing embeddings at a start only when no email has any (`vecDocs` 0). If the model came into use in
   mid-session, new mail would get embeddings and the mail indexed before it would stay without them for good.
5. The checks are as before: each file's SHA-256 is compared before anything is written, and the file is renamed into
   place, now with `write_replacing`, as the notices are. The temporary file carries the process id, because two helpers can download at once and one could put the
   other's unfinished file in place.
6. The download of a new helper (`updateRequest`) gets 45 s instead of 30 s. The add-on waits 60 s for the answer and
   then sends `init` to the same helper, which cannot answer it before the download has ended. So a limit on standing
   still alone would leave a slow line without search for some minutes at that start, and the whole time stays limited.

## Consequences

- On a slow line the first session searches by words only; the next start has the model and refills.
- The add-on refills when its own engine starts, with Thunderbird. It sees an email with embeddings as a sign that nothing
  is missing, so mail stays without them when the helper alone starts again after the download and then indexes new mail,
  or when Thunderbird quits in a refill's first 5,000 emails. "Full Reindex" in the settings fills them in. (The helper can
  now fill in only the missing ones, ADR-NF-033; the add-on has to ask for it.)
- `rebuildEmbeddingsStart` without a model answers an error, as before; the add-on asks again at its next start.
- An index that already has embeddings, whose model file is gone: mail indexed in a session without the model stays
  without embeddings, as before when the download failed ("Full Reindex" fills them in). New with this decision only for a
  download of 50 to 60 s, about 12 to 14.6 Mbit/s, which `init` used to wait for.
- A session shorter than the download keeps nothing of it, and the next start begins from zero.
- Not done: keeping part of a download, and using the model within the session.

## Measured

Opening a made-up index (helper 0.12.6, Apple silicon, a busy machine, the model in place): 400,050 emails with the file
not in the system's cache 0.54 s, then 0.04 s. So 50 s leave 10 s for loading the model and the answer. Two helpers started
at once at 10 Mbit/s, one of them killed in mid-download: nothing half-written was left, the other finished with whole
files, and the next start had the model in 0.1 s.

Thunderbird 162 with a new profile of six emails, the model served locally at a fixed speed:

| Speed | First session | Model complete after | After a restart |
|---|---|---|---|
| 2 Mbit/s | six emails indexed and found by words | 364 s | embeddings for all six |
| 5 Mbit/s | the same | 145 s | the same |
| 10 Mbit/s | the same | 73 s | the same |
| 20 Mbit/s | embeddings at once, as before | 36 s | unchanged |

## Tests

`embeddings::download::tests`: an answer in time while the download goes on beside it, a download that stands still, a
wrong hash, a folder that lacks one file, a file that cannot be put in place, and a second helper's temporary file, against a local server.
