# ADR-NF-026: The Idle Writer Gives the Email Index's Freed Space Back to the Disk

**Status:** Accepted (2026-12-04, issue #83, P3). Amends ADR-NF-021 (the compaction is now shared
by both databases) and ADR-NF-022 (the email writer's open and reader settings).

## Context

The email index (`fts.db`) was created with SQLite's default `auto_vacuum = NONE`. Removed mail
goes to the free list and is reused by new mail, so the file does not keep growing from deletions,
but it never gets smaller: after a large removal the space stays taken on the user's disk. The
memory database has given its space back since #11 (ADR-NF-021), and the iOS app does the same for
its databases from 1.11.8 (ADR-IOS-121).

## Decision

1. **A new email index is created with `auto_vacuum = INCREMENTAL`**: a first open, a clear's
   rebuild, and the writer's reopen after a failed clear. The writer's open is shared with the
   memory database (`db::open_writer_file`, formerly the memory's `open_memory_file`): the mode is
   set right after the file opens, before the FTS5 probe creates the file's first table.
2. **The idle writer gives the email index's free pages back in steps**, as it does the memory's:
   `compact_email_step`, run from the writer's idle hook after the shard conversion and the
   memory's work, through the shared `db::compact_step` (formerly `compact_memory_step`'s body).
   It starts once at least 10% of the file is free (`config::sqlite::COMPACT_MIN_FREE_PERCENT`),
   frees 2048 pages per step (`COMPACT_STEP_PAGES`) until none is, then cuts the log with
   `wal_checkpoint(TRUNCATE)`. A request waits for at most one step.
3. **An older email index (`auto_vacuum = NONE`) is converted once by one `VACUUM`, at the first
   idle moment, whatever its free share** (owner 2026-11-27, "Convert when idle", no prompt to the
   user; master ruling 2026-12-04 on the free share). The VACUUM writes the INCREMENTAL mode the
   writer's open set on the connection, with `temp_store = FILE` during it (restored to `MEMORY`
   after, also on error). Unlike the memory database, there is no free-share condition: removing
   mail frees few pages until FTS5 merges the segments it is in, and sqlite-vec only marks a
   removed vector's slot (measured: 15% of the messages removed left 1.6% of a 4.6 GB index free),
   so a 10% condition would leave most indexes unconverted and the feature would do nothing.
4. **The conversion runs only when the disks have room** (`disk_space::room_to_convert`): the
   volume holding `fts.db` and the volume holding SQLite's temporary folder must each have 2.3
   times the index's used size free (`CONVERT_FREE_SPACE_TENTHS`). The temporary folder is found
   as the bundled SQLite finds it (`SQLITE_TMPDIR`, `TMPDIR`, `/var/tmp`, `/usr/tmp`, `/tmp`, the
   working folder; `GetTempPathW` on Windows). Free space is read with `statvfs` (nix) on Unix and
   `GetDiskFreeSpaceExW` (windows-sys) on Windows, its folder ending in a backslash, which the
   call requires for a UNC folder (a redirected AppData). windows-sys with that feature was
   already in the Windows build, and nix with `fs` in the macOS build (through zip, which takes it
   on macOS and the BSDs only), so neither adds a crate there; on Linux nix and its build helper
   `cfg_aliases` are new. nix is chosen over our own `statvfs` call because it is already in the
   lockfile (and so in `cargo audit`) and its safe wrappers avoid new unsafe libc code. The writer
   passes its own `fts.db` path, not the connection's, which is missing for a folder name that is
   not UTF-8 (Linux folder names are bytes; such a folder is reached through a symlink, for one). No room: nothing is done and a later idle moment asks again (logged). A check that
   fails is an error, which stops compaction until the next start.
5. **The conversion stops once the client has closed the helper** (#75), as the memory's does:
   the step runs under `stopped_once_client_gone`, the VACUUM rolls back, and the next start
   converts.
6. **The email reader maps none of the file on Windows** (`EMAIL_READER_MMAP_SIZE_BYTES`, 0 on
   Windows, the writer's mapping elsewhere): a file another handle maps cannot be cut shorter
   there, and SQLite's `winTruncate` reports that as done (ADR-NF-021's reason for the memory
   reader). macOS and Linux keep the mapping for search speed.

The new statements are the PRAGMAs `auto_vacuum = INCREMENTAL`, `page_count`, `freelist_count`,
`page_size`, `auto_vacuum` (read), `incremental_vacuum(2048)`, `temp_store`, `wal_checkpoint(TRUNCATE)`,
and the one `VACUUM`. No schema change, no new table, column or index.

## Why the conversion keeps every rowid

As ADR-NF-021 for the memory: the bundled SQLite's VACUUM copies each table with
`xferOptimization`, which writes a new rowid only for a table with neither an INTEGER PRIMARY KEY
nor an index. `message_ids` (`msgId TEXT PRIMARY KEY`) has the implicit rowid that joins the year
shards, `message_meta` and `messages_vec`, and its PRIMARY KEY's index; sqlite-vec's vector chunks
have theirs; `message_meta` has an INTEGER PRIMARY KEY; FTS5's shadow tables have INTEGER PRIMARY
KEYs or are WITHOUT ROWID; `message_folder_membership` is WITHOUT ROWID.
`test_an_older_email_index_converts_once_whatever_its_free_share_keeping_every_row_and_rowid` pins
it: every row of every ordinary table with its `_rowid_`, and what a search finds by meaning and by
word, are identical before and after (and after a reopen), with rowid gaps from removed mail.

## Measured (2026-12-04)

A synthetic `fts.db` with the email schema (15 year shards with the shipped tokenizer, prefixes and
merge settings, `message_meta`, `message_ids`, the folder relation and its index, `embed_cache`;
`messages_vec`'s 1024-row chunks stood in by an ordinary table of the same blobs, as sqlite-vec does
not load in Python), 307,200 messages, 15% removed, SQLite 3.54.1 (the bundled version), warm disk
cache, Apple silicon Mac:

| used | VACUUM | per GB used | peak extra disk | after |
|---|---|---|---|---|
| 4.61 GB | 76.5 s | 16.6 s | 9.03 GB (1.96 times used) | file = used, INCREMENTAL, checkpoint 0.2 s |

## Consequences

- Every existing install converts once. The VACUUM takes about 17 s per GB used (a cold cache
  can be slower); a request that arrives meanwhile waits for it, so over about 3.6 GB used one
  request can pass the client's 60 s timeout, once per index. **Accepted by the owner
  (2026-11-27, "Accept the one-time wait for Thunderbird")**, as for the memory database: the
  request still runs afterwards and a retry is harmless. Installs with little to give back pay it
  too; that is the price of not gating on a free share that rarely comes.
- After the conversion, `fts.db` comes down to about the pages in use while the helper is idle,
  once 10% of it is free.
- The conversion needs about twice the used size free for the copy and its log; the 2.3 times
  check leaves room over the measured 1.96.
- On Windows the email reader no longer maps the file, so its reads go through SQLite's page
  cache only.
- `incremental_vacuum` moves pages but does not defragment (ADR-NF-021); the email index is read
  through FTS5 segments and rowids, so this is not measured to matter.

## Rejected

- **The memory's 10% free-share condition for the conversion**: most indexes would never reach
  it (see above).
- **Asking the user first with a time estimate, as iOS does**: the owner chose "Convert when idle"
  with no prompt (2026-11-27).
- **No disk check, letting a full disk fail the VACUUM** (the memory database): a large index's
  VACUUM fails only after minutes of copying, with the writer held all that time.
- **`auto_vacuum = FULL`**: frees at every commit, inside the batches' transactions, unbounded.
