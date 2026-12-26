/* This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

// IMPORTANT:
// Keep ALL numeric values centralized here (repo rule: no hardcoded numeric values scattered around).

// NOTE: HOST_VERSION must stay in sync with the `version` field in Cargo.toml.
pub const HOST_VERSION: &str = "0.12.6";

/// Schema version: bump ONLY for changes that genuinely require a FULL re-index
/// from Thunderbird (the addon re-feeds every message through native messaging —
/// hours on big archives; see nativeEngine.js checkSchemaVersionChange). DB schema
/// and FTS tokenizer changes must instead migrate IN PLACE host-side whenever the
/// FTS tables still hold the content (see db.rs rebuild_next_stale_shard —
/// the 2026-06 tokenchars drop migrated this way with NO version bump).
pub const SCHEMA_VERSION: u32 = 1;

pub mod logging {
    pub const LOG_DIR_REL: &str = ".tabmail/logs";
    pub const LOG_FILE_NAME: &str = "fts_helper.log";

    pub const LOG_ROTATE_SIZE_BYTES: u64 = 10 * 1024 * 1024;
    pub const LOG_ROTATE_KEEP_FILES: usize = 5;

    // `--log-level`: the file log's level, chosen by the caller (ADR-NF-008).
    // "off" writes no log file. Absent: DEFAULT_LOG_LEVEL.
    pub const LOG_LEVELS: [&str; 5] = ["off", "error", "warn", "info", "debug"];
    pub const DEFAULT_LOG_LEVEL: &str = "debug";
}

pub mod native_messaging {
    pub const MAX_MESSAGE_SIZE_BYTES: u32 = 128 * 1024 * 1024;
}

pub mod update {
    // When the host downloads a new binary, it is staged with this suffix (needed for Windows
    // because you cannot overwrite a running .exe).
    pub const STAGED_SUFFIX: &str = ".new";

    // The whole download of a new helper. The add-on waits 60 s for the update's answer and then sends
    // `init` to the same helper, which cannot answer it before the download has ended.
    pub const DOWNLOAD_TIMEOUT_SECS: u64 = 45;

    /// The third-party notices file every installer puts next to the helper (ADR-NF-024).
    pub const NOTICES_FILE_NAME: &str = "fts_helper-THIRD_PARTY_NOTICES.txt";

    /// The line start under which the notices credit the helper itself at its version.
    pub const NOTICES_HELPER_CREDIT_PREFIX: &str = "- tabmail-native-fts ";

    /// Run with this as its only argument, the helper writes its compiled-in notices to
    /// stdout and exits. The updater reads a downloaded helper's notices this way.
    pub const PRINT_NOTICES_ARG: &str = "--print-third-party-notices";

    /// How long the updater waits for a downloaded helper to print its notices.
    pub const NOTICES_READ_TIMEOUT_SECS: u64 = 30;

    /// How often the updater checks whether that helper has exited.
    pub const NOTICES_READ_POLL_MS: u64 = 20;

    /// The installed notices are kept under this suffix while an update replaces them.
    pub const NOTICES_BACKUP_SUFFIX: &str = ".backup";

    /// The file name of the Windows apply-update copy. Windows UAC installer detection treats an
    /// executable without an elevation manifest whose name contains an installer word ("update",
    /// "setup", "install", "patch") as an installer, and refuses to start it for a standard user
    /// (os error 740; documented for 32-bit executables, measured with the x64 build under
    /// emulation on ARM64), so this name carries none (ADR-NF-025).
    pub const APPLY_COPY_FILE_NAME: &str = "fts_helper_apply.exe";
}

pub mod sqlite {
    pub const PRAGMA_BUSY_TIMEOUT_MS: i64 = 2000;
    pub const PRAGMA_CACHE_SIZE_KIB_NEG: i64 = -64000;
    pub const PRAGMA_MMAP_SIZE_BYTES: i64 = 268_435_456;
    /// The email reader's mapping. None on Windows: a file that another handle maps cannot be cut
    /// shorter there, and SQLite's `winTruncate` reports that as done, so a mapping reader would
    /// keep `fts.db` at its peak after the writer gives pages back (#83, as the memory reader,
    /// ADR-NF-021). Elsewhere the writer's mapping.
    pub const EMAIL_READER_MMAP_SIZE_BYTES: i64 = if cfg!(windows) { 0 } else { PRAGMA_MMAP_SIZE_BYTES };
    /// The email database's write-ahead log: checkpoint once it holds 1000 pages (SQLite's default;
    /// 200,000 let it reach about 800 MB, measured no faster for a full index, #55), and cut it
    /// back to this many bytes when it starts again.
    pub const PRAGMA_WAL_AUTOCHECKPOINT_PAGES: i64 = 1000;
    pub const PRAGMA_JOURNAL_SIZE_LIMIT_BYTES: i64 = 12 * 1024 * 1024;
    /// How often, in SQLite virtual-machine instructions, an idle shard conversion or memory
    /// VACUUM checks whether the client has closed the helper (#75). A check is one atomic load;
    /// a thousand instructions take microseconds for email rows and most memory rows, but a VACUUM
    /// spends about four per row, so about 250 of sqlite-vec's 1.5 MB vector chunks are copied
    /// between checks, and a chunk table under about 250 rows is copied with no check at all.
    pub const IDLE_STOP_CHECK_INSTRUCTIONS: i32 = 1000;
    /// The email index gives free pages back to the disk while the writer is idle (#83), as the
    /// memory database does (`config::memory`): once at least this share of the file is free (fewer
    /// are left to later writes, which reuse them), then until none is, this many pages per step,
    /// so a request waits for at most one step.
    pub const COMPACT_MIN_FREE_PERCENT: i64 = 10;
    pub const COMPACT_STEP_PAGES: i64 = 2048;
    /// An older email index (`auto_vacuum` NONE) is converted by one VACUUM only when the
    /// profile's volume and the temporary folder's volume each have this many tenths of its used
    /// size free; otherwise a later idle moment tries again. The VACUUM writes a copy of what is used
    /// to the temporary folder and then about as much to the log: measured peak 1.96 times the used
    /// size (4.61 GB used, 2026-12-04).
    pub const CONVERT_FREE_SPACE_TENTHS: u64 = 23;

    pub const FTS_PREFIXES: &str = "2 3 4";
    /// No tokenchars (ADR-024): unicode61 treats ALL non-alphanumeric characters
    /// as separators by default; the old `tokenchars '-_.@'` option made exactly
    /// those four token-INTERNAL, gluing addresses into single tokens that could
    /// only be prefix-matched from the token start. Without it, addresses index
    /// as parts and any part is matchable. Changing this string triggers
    /// the in-place shard rebuild in db.rs (NO SCHEMA_VERSION bump — see above).
    /// Keep in lockstep with tabmail-ios SearchConfig.ftsTokenize.
    pub const FTS_TOKENIZE: &str = "porter unicode61 remove_diacritics 2";

    pub const SEARCH_DEFAULT_LIMIT: i64 = 50;
    /// Capital `NOT` operators a search query keeps. FTS5 nests each `NOT` (it flattens `AND`
    /// and `OR` chains) and refuses an expression deeper than 256, so a query with more answered
    /// an error (#22). Well below 256, to leave room for the groups and column filters around
    /// them; an exclusion past it is left out of the query.
    pub const SEARCH_MAX_KEPT_NOTS: usize = 100;
    /// Keyed ids a `memorySearch` takes in `ids` (the ids of the value a user searched, one per
    /// kind); the rest are left out. Enough for several values at every kind, and it keeps the
    /// keyword expression small whatever a caller sends.
    pub const MEMORY_SEARCH_MAX_IDS: usize = 100;
    /// A keyed id: 10 lower-case letters and digits (Crockford base32 is a subset).
    pub const MEMORY_SEARCH_ID_LENGTH: usize = 10;
    pub const SEARCH_SNIPPET_TOKENS: i64 = 16;
    pub const SEARCH_DEBUG_SAMPLE_LIMIT: i64 = 10;
    /// Characters of an entry's text one `memoryDebugSample` row returns: an entry has no maximum
    /// length, and a reply past Thunderbird's 1 MiB native-message cap ends the connection (#32).
    pub const DEBUG_SAMPLE_PREVIEW_CHARS: usize = 200;
    pub const QUERY_BY_DATE_RANGE_DEFAULT_LIMIT: i64 = 1000;
    /// Default page size for `listMsgIdRange` when the caller omits `limit`
    /// (the addon normally passes its own FOLDER_RECON_KEYS_CHUNK).
    pub const LIST_MSG_ID_RANGE_DEFAULT_LIMIT: i64 = 500;
    /// Folder-membership reconciliation is unbounded overall and advances through
    /// bounded pages so each reader request remains responsive.
    pub const FOLDER_MEMBERSHIP_PAGE_DEFAULT_LIMIT: i64 = 500;
    pub const FOLDER_MEMBERSHIP_PAGE_MAX_LIMIT: i64 = 2_000;
    pub const ASSIGN_FOLDER_MEMBERSHIP_BATCH_MAX: usize = 1_000;
    /// Most msgIds one `getAttachmentFlags` request may ask about.
    pub const GET_ATTACHMENT_FLAGS_MAX_IDS: usize = 1_000;
    /// Most ids one `readSources` request may ask about (one search page and some).
    pub const READ_SOURCES_MAX_IDS: usize = 100;
    /// Largest `maxUnits` a `readSources` request may give: a hit's text is returned only up to it,
    /// and JSON writes a UTF-16 unit in at most 6 bytes, so one hit always fits the reply budget.
    pub const READ_SOURCES_MAX_UNITS: u64 = 100_000;
    /// The serialized `readSources` results stop before passing this, so the whole reply stays under
    /// Thunderbird's 1 MiB native-messaging cap; the caller asks again from `next`.
    pub const READ_SOURCES_REPLY_MAX_BYTES: usize = 768 * 1024;

    // Year-based FTS sharding
    pub const SHARD_MIN_YEAR: i32 = 2000;
    pub const FTS_AUTOMERGE: i32 = 2;
    pub const FTS_USERMERGE: i32 = 2;
}

pub mod embedding {
    pub const EMBEDDING_DIMS: usize = 384;

    // Max word-piece tokens for all-MiniLM-L6-v2 (model context limit is 256).
    // We pre-truncate to control what gets embedded.
    pub const MAX_TOKENS: usize = 256;

    // Model download URL base (lazy download on first use).
    // Hosted on CF R2 bucket (tabmail-cdn) at cdn.tabmail.ai.
    pub const MODEL_CDN_BASE: &str = "https://cdn.tabmail.ai/releases/models/all-MiniLM-L6-v2";

    // SHA256 hashes for integrity verification
    pub const MODEL_SAFETENSORS_SHA256: &str =
        "53aa51172d142c89d9012cce15ae4d6cc0ca6895895114379cacb4fab128d9db";
    pub const TOKENIZER_JSON_SHA256: &str =
        "be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037";
    pub const CONFIG_JSON_SHA256: &str =
        "953f9c0d463486b10a6871cc2fd59f223b2c70184f49815e7efbcab5d8908b41";

    // How long `init` waits for a model that is still being downloaded, counted from its start; then it
    // answers without it, and the download goes on. The add-on ends the helper after 60 s, so 10 s are
    // left for loading the model and the answer. (Opening the databases is inside it: 0.5 s measured
    // for 400,000 emails.)
    pub const INIT_MODEL_WAIT_SECS: u64 = 50;
    // The same for a caller that names its own model folder (`modelDir`): it waits longer for `init`, and
    // nothing refills what it stores before the model is there (ADR-NF-032).
    pub const INIT_MODEL_WAIT_OWN_FOLDER_SECS: u64 = 100;
    // A model download ends only once nothing has arrived for this long, however long it takes in all.
    pub const DOWNLOAD_STALL_SECS: u64 = 30;

    // Local model storage directory (relative to home)
    pub const MODEL_DIR_REL: &str = ".tabmail/models/all-MiniLM-L6-v2";
}

pub mod memory {
    // Memory size limit (client-supplied `maxBytes`). Size = pages in use
    // ((page_count - freelist_count) * page_size): freed pages are reused for
    // new rows, so the file keeps its largest size and memory stays within the
    // limit inside it.

    // A trim removes oldest rows until the used size is at or below this
    // percentage of the limit, so the next few batches do not each trim again.
    pub const TRIM_TARGET_PERCENT: i64 = 95;
    // Wall-time budget for one trim, checked after every row removed; well
    // under the add-on's native RPC timeout (60 s). A trim cut short keeps the
    // rows it removed, reports `withinLimit: false`, and, for a `memoryTrim`, the
    // writer continues it while idle (#12) in steps of this same budget; the
    // writer checks for requests between steps, so a request waits for at most
    // one step, as it would behind a request's own trim.
    pub const TRIM_TIME_BUDGET_MS: u64 = 20_000;
    // Pages one FTS merge step writes; the budget is checked between steps.
    // The trim starts its merge once (negative) after removing rows and
    // continues it with positive steps, so a merge cut short survives the
    // next write's new segment.
    pub const TRIM_MERGE_STEP_PAGES: i64 = 256;
    // A trim estimates each row's share of the used size from its content
    // length plus this many bytes, for its index entries, metadata and vector
    // row. Only how rows compare matters: the estimates are scaled to the
    // measured used size, and the trim re-measures after each pass.
    pub const TRIM_ROW_OVERHEAD_BYTES: i64 = 512;

    // Bytes of `privacyValues` entries one `previewChars` memorySearch reply returns, all rows
    // together, in result order. The cut keeps a row's entries only for the ids its preview shows,
    // but a value (a link) has no maximum length; past this budget a row returns no entries and
    // shows its ids. A quarter of Thunderbird's 1 MiB native-message cap, so the text of 100
    // previews of 400 characters (at most about 480 KiB, 6 bytes a character escaped) and the
    // entries together stay under it (ADR-NF-029).
    pub const PREVIEW_ENTRY_BUDGET_BYTES: usize = 256 * 1024;

    // The writer's write-ahead log (#11): checkpointed every this many pages (SQLite's default;
    // chat turns are small writes), and cut back to this size each time it restarts, about three
    // checkpoints' worth (Firefox's ratio). Without the limit the log keeps its largest size.
    pub const WAL_AUTOCHECKPOINT_PAGES: i64 = 1000;
    pub const JOURNAL_SIZE_LIMIT_BYTES: i64 = 12 * 1024 * 1024;
    // Free pages (a trim, removed rows) go back to the disk once they are at least this share of
    // the file, while the writer is idle (`compact_memory_step`), so the file stays within about
    // this much of the used size.
    pub const COMPACT_MIN_FREE_PERCENT: i64 = 10;
    // Pages one idle `incremental_vacuum` step frees; the writer checks for requests between
    // steps, so a request waits for at most one.
    pub const COMPACT_STEP_PAGES: i64 = 2048;
}

pub mod hybrid {
    // Hybrid search weights: how much each engine contributes to final score.
    // Semantic dominant — the LLM crafts queries blind (doesn't know user's email vocabulary).
    pub const EMAIL_VECTOR_WEIGHT: f64 = 0.7;
    pub const EMAIL_TEXT_WEIGHT: f64 = 0.3;

    pub const MEMORY_VECTOR_WEIGHT: f64 = 0.7;
    pub const MEMORY_TEXT_WEIGHT: f64 = 0.3;

    // Fetch N× candidates from each engine, merge to final limit.
    pub const CANDIDATE_MULTIPLIER: i64 = 4;

    // The most nearest vectors sqlite-vec answers in one query (`SQLITE_VEC_VEC0_K_MAX`): it
    // refuses a larger k.
    pub const VEC_K_MAX: i64 = 4096;

    // The most results a search with a query returns, at any positive `limit` (one cap for every
    // search, owner 2026-10-21, ADR-NF-013). Its vector candidates (CANDIDATE_MULTIPLIER per result)
    // stay within what sqlite-vec answers, so every search is fully hybrid at any positive limit asked.
    pub const SEARCH_LIMIT_MAX: i64 = 512;
    const _: () = assert!(SEARCH_LIMIT_MAX * CANDIDATE_MULTIPLIER <= VEC_K_MAX);

    // Candidates each leg of a date-sorted email search takes per date window (ADR-NF-017,
    // ADR-NF-023): a window holds about this many matches, so a larger pool walks fewer windows.
    // sqlite-vec's maximum; a single pool of it cost about what one of 2,048 did on a
    // 300,000-message archive (2026-10-22).
    pub const DATE_SORT_POOL: i64 = VEC_K_MAX;

    // Minimum combined score of a candidate found by meaning alone (filters noise). A keyword match
    // is a result whatever its score (#51).
    pub const MIN_SCORE: f64 = 0.1;

    // Vector score threshold for rescaling. Scores below this map to 0;
    // scores above are rescaled to 0..1 via max(0, (score - th) / (1 - th)).
    // Prevents weak semantic associations from inflating final scores.
    pub const VECTOR_SCORE_THRESHOLD: f64 = 0.45;
}
