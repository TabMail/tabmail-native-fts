/* This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

// memory_db.rs - Separate memory database for chat history and learned facts
// This is stored in a separate file from the email FTS database so that:
// 1. Re-indexing emails doesn't wipe memory
// 2. No major version bump required for email FTS schema changes

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use anyhow::Context;

use crate::embeddings::engine::EmbeddingEngine;
use crate::fts::db::SnippetMarks;
use crate::fts::query::build_fts_match;
use crate::fts::synonyms::SynonymLookup;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde_json::Value;

use crate::config;

/// The index the reads by date use (memoryRead, the listing, the oldest-first removal), so a read
/// finds its dates without scanning every entry's (ADR-NF-015). Created with the schema, and on the
/// first open of a memory written before it.
const MEMORY_META_DATE_INDEX: &str = "CREATE INDEX IF NOT EXISTS memory_meta_dateMs ON memory_meta(dateMs);";

/// The writer connection's settings, set at every open: all but `journal_mode` last only as long
/// as the connection, so an existing memory needs them as much as a new one. The write-ahead log
/// is checkpointed every `WAL_AUTOCHECKPOINT_PAGES` and cut back to `JOURNAL_SIZE_LIMIT_BYTES`
/// when it restarts; without the limit it keeps its largest size (#11).
fn set_memory_writer_pragmas(conn: &Connection) -> anyhow::Result<()> {
    conn.execute_batch(&format!(
        "\
PRAGMA journal_mode = WAL;\n\
PRAGMA synchronous = NORMAL;\n\
PRAGMA temp_store = MEMORY;\n\
PRAGMA cache_size = {cache_size};\n\
PRAGMA mmap_size = {mmap_size};\n\
PRAGMA busy_timeout = {busy_timeout};\n\
PRAGMA wal_autocheckpoint = {wal_autocheckpoint};\n\
PRAGMA journal_size_limit = {journal_size_limit};\n\
",
        cache_size = config::sqlite::PRAGMA_CACHE_SIZE_KIB_NEG,
        mmap_size = config::sqlite::PRAGMA_MMAP_SIZE_BYTES,
        busy_timeout = config::sqlite::PRAGMA_BUSY_TIMEOUT_MS,
        wal_autocheckpoint = config::memory::WAL_AUTOCHECKPOINT_PAGES,
        journal_size_limit = config::memory::JOURNAL_SIZE_LIMIT_BYTES,
    ))?;
    Ok(())
}

/// Initialize the memory database schema
pub fn init_memory_database(conn: &Connection) -> anyhow::Result<()> {
    log::info!("Initializing memory database schema");

    set_memory_writer_pragmas(conn)?;
    create_memory_tables(conn)?;
    conn.execute_batch(MEMORY_META_DATE_INDEX)?;

    // FTS5 automerge settings
    conn.execute(
        "INSERT INTO memory_fts(memory_fts, rank) VALUES('automerge', 2)",
        [],
    )?;
    conn.execute(
        "INSERT INTO memory_fts(memory_fts, rank) VALUES('usermerge', 2)",
        [],
    )?;

    // Vector tables for semantic search (sqlite-vec).
    // memory_vec rowids match memory_fts rowids for joining.
    conn.execute_batch(&format!(
        r#"
        CREATE VIRTUAL TABLE IF NOT EXISTS memory_vec USING vec0(
            embedding FLOAT[{dims}] distance_metric=cosine
        );

        CREATE TABLE IF NOT EXISTS embed_cache (
            content_hash TEXT PRIMARY KEY,
            embedding BLOB NOT NULL,
            model TEXT NOT NULL,
            created_at INTEGER NOT NULL
        );
        "#,
        dims = config::embedding::EMBEDDING_DIMS,
    ))?;

    log::info!("Memory database schema initialized (5 tables: memory_fts, memory_meta, memory_ids, memory_vec, embed_cache)");
    Ok(())
}

/// Creates the memory's three entry tables, each only if it is missing. A new memory gets them in
/// `init_memory_database`; every open of an existing one runs them again, so a memory whose first
/// setup stopped partway (a full disk, a crash: each statement commits on its own) is completed
/// instead of failing every write (#42).
fn create_memory_tables(conn: &Connection) -> anyhow::Result<()> {
    // Memory schema: simpler than email (no cc, bcc, attachments, etc.)
    // Fields:
    // - memId: unique identifier (e.g., "chat:sessionId:turnIndex" or "kb:hash")
    // - role: "user" or "assistant" (or "kb" for knowledge base entries)
    // - content: the actual text content
    // - sessionId: chat session identifier (for grouping turns)
    conn.execute_batch(&format!(
        r#"
        CREATE VIRTUAL TABLE IF NOT EXISTS memory_fts USING fts5(
            memId,
            role,
            content,
            sessionId,
            tokenize = "{tokenize}",
            prefix = '{prefix}'
        );

        CREATE TABLE IF NOT EXISTS memory_meta (
            rowid INTEGER PRIMARY KEY,
            dateMs INTEGER NOT NULL,
            sessionId TEXT,
            turnIndex INTEGER,
            privacyValues TEXT
        );

        CREATE TABLE IF NOT EXISTS memory_ids (
            memId TEXT PRIMARY KEY
        );
        "#,
        tokenize = config::sqlite::FTS_TOKENIZE,
        prefix = config::sqlite::FTS_PREFIXES
    ))?;
    // Here, not in one open path: every writer open runs this (the start's open, the writer's
    // reopen after a failed one, a clear's rebuild), so none can leave an existing memory without it.
    ensure_memory_privacy_values_column(conn)
}

/// Open or create the memory database
/// In-place tokenizer migration for memory_fts (mirrors db.rs
/// rebuild_next_stale_shard — see ADR-024). Stale = the stored CREATE
/// statement still carries `tokenchars`. The FTS5 table stores its content, so
/// a rowid-preserving copy re-tokenizes locally; memory_meta / memory_vec
/// rowid alignment is untouched. memory.db is small (chat turns) — one
/// transaction, no time budget needed. NO schema-version involvement.
fn rebuild_memory_fts_if_stale_tokenizer(conn: &mut Connection) -> anyhow::Result<()> {
    let sql: Option<String> = conn
        .query_row(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='memory_fts'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    let Some(create_sql) = sql else { return Ok(()) };
    if !create_sql.contains("tokenchars") {
        return Ok(());
    }
    log::info!("Memory tokenizer migration: rebuilding memory_fts in place");
    let tx = conn.transaction()?;
    tx.execute_batch("DROP TABLE IF EXISTS memory_fts_retok")?;
    tx.execute_batch(&format!(
        r#"CREATE VIRTUAL TABLE memory_fts_retok USING fts5(
            memId,
            role,
            content,
            sessionId,
            tokenize = "{tokenize}",
            prefix = '{prefix}'
        )"#,
        tokenize = config::sqlite::FTS_TOKENIZE,
        prefix = config::sqlite::FTS_PREFIXES,
    ))?;
    // rowid-preserving copy; SQLite streams rows internally
    tx.execute_batch(
        "INSERT INTO memory_fts_retok(rowid, memId, role, content, sessionId)
         SELECT rowid, memId, role, content, sessionId FROM memory_fts",
    )?;
    tx.execute_batch("DROP TABLE memory_fts")?;
    tx.execute_batch("ALTER TABLE memory_fts_retok RENAME TO memory_fts")?;
    // Re-apply the write tuning init_memory_database sets on creation
    tx.execute(
        "INSERT INTO memory_fts(memory_fts, rank) VALUES('automerge', 2)",
        [],
    )?;
    tx.execute(
        "INSERT INTO memory_fts(memory_fts, rank) VALUES('usermerge', 2)",
        [],
    )?;
    tx.commit()?;
    log::info!("Memory tokenizer migration complete");
    Ok(())
}

/// The memory database's file in `fts_dir`.
pub fn memory_db_path(fts_dir: &Path) -> PathBuf {
    fts_dir.join("memory.db")
}

pub fn open_or_create_memory_db(fts_dir: &Path) -> anyhow::Result<(PathBuf, Connection)> {
    let db_path = memory_db_path(fts_dir);

    log::info!("Initializing memory database");
    log::info!("  Memory DB Path: {}", db_path.display());

    let mut conn = super::db::open_writer_file(&db_path)?;

    // Check if schema exists. memory_meta is created after memory_fts, so a memory whose creation
    // stopped between them (a full disk, a crash) is completed by init's IF NOT EXISTS statements
    // instead of failing the date index below on every start. One that stopped after memory_meta
    // is completed by `create_memory_tables` below (#42).
    let exists: Option<String> = conn
        .query_row(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='memory_meta'",
            [],
            |r| r.get(0),
        )
        .optional()?;

    if exists.is_none() {
        log::info!("Creating new memory database schema");
        init_memory_database(&conn)?;
    } else {
        log::info!("Using existing memory database schema");
        set_memory_writer_pragmas(&conn)?;
        // A first setup that stopped after memory_meta left memory_ids out, and every write needs it;
        // a memory written before memory_meta.privacyValues gets the column (its rows keep no entries).
        create_memory_tables(&conn)?;
        // Migrate: add vector tables if missing (pre-v0.7.0 databases)
        ensure_memory_vector_tables(&conn)?;
        // A memory written before the date index gets it here, built once from the dates alone.
        conn.execute_batch(MEMORY_META_DATE_INDEX)?;
        // In-place tokenizer migration (ADR-024) — same lockstep change as the
        // email shards; without this, memory search would tokenize differently
        // from email search on pre-existing profiles.
        rebuild_memory_fts_if_stale_tokenizer(&mut conn)?;
    }

    let count: i64 = conn.query_row("SELECT COUNT(*) FROM memory_fts", [], |r| r.get(0))?;
    log::info!("Memory database initialized: {} entries indexed", count);

    Ok((db_path, conn))
}

/// Adds `memory_meta.privacyValues` to a memory written before it. The column holds each row's hidden
/// values as a JSON array (`[{kind, id, value}]`, the entries of the ids its `content` holds): never
/// indexed, never logged, removed with its row. A plain ALTER: SQLite adds a nullable column without
/// rewriting the table.
fn ensure_memory_privacy_values_column(conn: &Connection) -> anyhow::Result<()> {
    let present: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM pragma_table_info('memory_meta') WHERE name = 'privacyValues'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if present.is_none() {
        log::info!("Migrating memory DB: adding memory_meta.privacyValues");
        conn.execute_batch("ALTER TABLE memory_meta ADD COLUMN privacyValues TEXT")?;
    }
    Ok(())
}

/// A row's `privacyValues` as stored: the entries of the index row that are objects with a string
/// `kind`, `id` and `value`, as a JSON array; None when it has none (the column stays NULL).
fn stored_privacy_values(row: &Value) -> Option<String> {
    let entries: Vec<Value> = row
        .get("privacyValues")?
        .as_array()?
        .iter()
        .filter(|entry| ["kind", "id", "value"].iter().all(|key| entry.get(key).is_some_and(Value::is_string)))
        .map(|entry| serde_json::json!({ "kind": entry["kind"], "id": entry["id"], "value": entry["value"] }))
        .collect();
    if entries.is_empty() {
        return None;
    }
    serde_json::to_string(&entries).ok()
}

/// `result` with `privacyValues` set to the stored entries; a row with none gets no field.
fn with_privacy_values(mut result: Value, stored: Option<String>) -> Value {
    if let Some(entries) = stored.and_then(|text| serde_json::from_str::<Value>(&text).ok()).filter(Value::is_array) {
        result["privacyValues"] = entries;
    }
    result
}

/// Keeps only the entries whose id stands in the result's (cut) `content` or `snippet`, compared
/// without letter case; drops the field when none is left. A cut row then carries no entry for an id
/// it no longer shows. `budget` is what the reply has left for entries
/// (`config::memory::PREVIEW_ENTRY_BUDGET_BYTES`): a row whose kept entries do not fit returns none,
/// so a reply stays within the native-message cap whatever the values hold.
fn cut_privacy_values(result: &mut Value, budget: &mut usize) {
    let Some(entries) = result.get("privacyValues").and_then(Value::as_array) else { return };
    let shown: String = ["content", "snippet"]
        .iter()
        .filter_map(|key| result.get(*key).and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("\n")
        .to_lowercase();
    let kept: Vec<Value> = entries
        .iter()
        .filter(|entry| entry.get("id").and_then(Value::as_str).is_some_and(|id| shown.contains(&id.to_lowercase())))
        .cloned()
        .collect();
    // A value has no maximum length (a link), so the cut alone does not bound the reply: a row keeps its
    // entries only while the reply's entry budget lasts, all or none, and past it shows its ids as ids.
    let bytes: usize = kept.iter().map(|entry| entry.to_string().len()).sum();
    let fits = bytes <= *budget;
    if fits {
        *budget -= bytes;
    }
    let Some(object) = result.as_object_mut() else { return };
    if kept.is_empty() || !fits {
        object.remove("privacyValues");
    } else {
        object.insert("privacyValues".into(), Value::Array(kept));
    }
}

/// Add vector tables to an existing memory database (migration for pre-v0.7.0 databases).
/// Also handles migration from L2 to cosine distance metric (v0.7.0-dev → v0.7.0).
fn ensure_memory_vector_tables(conn: &Connection) -> anyhow::Result<()> {
    let vec_exists: Option<String> = conn
        .query_row(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='memory_vec'",
            [],
            |r| r.get(0),
        )
        .optional()?;

    if vec_exists.is_none() {
        log::info!("Migrating memory DB: adding vector tables (memory_vec, embed_cache)");
        conn.execute_batch(&format!(
            r#"
            CREATE VIRTUAL TABLE IF NOT EXISTS memory_vec USING vec0(
                embedding FLOAT[{dims}] distance_metric=cosine
            );
            CREATE TABLE IF NOT EXISTS embed_cache (
                content_hash TEXT PRIMARY KEY,
                embedding BLOB NOT NULL,
                model TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );
            "#,
            dims = config::embedding::EMBEDDING_DIMS,
        ))?;
        log::info!("Vector tables added to memory database");
    } else {
        // Check if existing vec0 table uses cosine distance (v0.7.0-dev had L2 by mistake).
        let needs_cosine_migration = super::db::needs_vec_cosine_migration(conn, "memory_vec")?;
        if needs_cosine_migration {
            log::info!("Migrating memory_vec: L2 → cosine distance metric (dropping and recreating)");
            conn.execute_batch(&format!(
                r#"
                DROP TABLE IF EXISTS memory_vec;
                CREATE VIRTUAL TABLE memory_vec USING vec0(
                    embedding FLOAT[{dims}] distance_metric=cosine
                );
                "#,
                dims = config::embedding::EMBEDDING_DIMS,
            ))?;
            // Clear embed_cache so embeddings get regenerated on next memoryIndexBatch
            conn.execute("DELETE FROM embed_cache", []).ok(); // ok() in case embed_cache doesn't exist
            log::info!("memory_vec recreated with cosine distance. Embeddings will regenerate on next memoryIndexBatch.");
        }
    }

    Ok(())
}

/// Open a read-only connection to an existing memory database.
/// Used by the reader thread in multi-threaded mode. It does not map the file: on Windows a file
/// that another handle maps cannot be cut shorter (SQLite reports the truncation as done), so a
/// mapping reader would keep the file at its peak after the writer compacts it (#11).
pub fn open_read_only_memory_connection(db_path: &Path) -> anyhow::Result<Connection> {
    let conn = Connection::open_with_flags(
        db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
            | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .with_context(|| format!("open read-only memory db {}", db_path.display()))?;

    conn.execute_batch(&format!(
        "\
PRAGMA cache_size = {cache_size};\n\
PRAGMA busy_timeout = {busy_timeout};\n\
",
        cache_size = config::sqlite::PRAGMA_CACHE_SIZE_KIB_NEG,
        busy_timeout = config::sqlite::PRAGMA_BUSY_TIMEOUT_MS,
    ))?;

    log::info!("Opened read-only memory connection to {}", db_path.display());
    Ok(conn)
}

/// Get count of entries in memory database
pub fn memory_db_count(conn: &Connection) -> anyhow::Result<i64> {
    Ok(conn.query_row("SELECT COUNT(*) FROM memory_fts", [], |r| r.get(0))?)
}

/// Count rows in the memory vector embedding table (0 if table missing or query fails).
pub fn memory_vec_count(conn: &Connection) -> i64 {
    conn.query_row("SELECT COUNT(*) FROM memory_vec", [], |r| r.get(0)).unwrap_or(0)
}

/// Index a batch of memory entries
/// Each row should have: memId, role, content, sessionId, dateMs, turnIndex
pub fn memory_index_batch(conn: &mut Connection, rows: &[Value], engine: Option<&EmbeddingEngine>) -> anyhow::Result<(i64, i64)> {
    log::info!("Indexing batch of {} memory entries (embeddings={})", rows.len(), engine.is_some());

    let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;

    let mut inserted: i64 = 0;
    let mut skipped_duplicates: i64 = 0;
    let mut embedded: i64 = 0;

    for row in rows {
        let Some(mem_id_val) = row.get("memId").and_then(|v| v.as_str()) else { continue };
        if mem_id_val.is_empty() {
            continue;
        }

        // Check for duplicates
        let changed = tx.execute(
            "INSERT OR IGNORE INTO memory_ids (memId) VALUES (?1)",
            params![mem_id_val],
        )?;
        if changed == 0 {
            skipped_duplicates += 1;
            log::debug!("Skipping duplicate memId: {}...", truncate_for_log(mem_id_val));
            continue;
        }

        let row_id: i64 = tx.query_row(
            "SELECT rowid FROM memory_ids WHERE memId = ?1",
            params![mem_id_val],
            |r| r.get(0),
        )?;

        let role = row.get("role").and_then(|v| v.as_str()).unwrap_or("");
        let content = row.get("content").and_then(|v| v.as_str()).unwrap_or("");
        let session_id = row.get("sessionId").and_then(|v| v.as_str()).unwrap_or("");

        tx.execute(
            r#"
            INSERT INTO memory_fts (rowid, memId, role, content, sessionId)
            VALUES (?1, ?2, ?3, ?4, ?5)
            "#,
            params![row_id, mem_id_val, role, content, session_id],
        )?;

        let date_ms = row.get("dateMs").and_then(|v| v.as_i64()).unwrap_or(0);
        let turn_index = row.get("turnIndex").and_then(|v| v.as_i64()).unwrap_or(0);

        let privacy_values = stored_privacy_values(row);

        tx.execute(
            r#"
            INSERT INTO memory_meta (rowid, dateMs, sessionId, turnIndex, privacyValues)
            VALUES (?1, ?2, ?3, ?4, ?5)
            "#,
            params![row_id, date_ms, session_id, turn_index, privacy_values],
        )?;

        // Generate and store embedding if engine is available
        if let Some(engine) = engine {
            let embed_text = crate::embeddings::text_prep::prepare_memory_text(role, content);
            match engine.embed(&embed_text) {
                Ok(embedding) => {
                    let blob = super::db::f32_vec_to_blob(&embedding);
                    tx.execute(
                        "INSERT INTO memory_vec (rowid, embedding) VALUES (?1, ?2)",
                        params![row_id, blob],
                    )?;
                    embedded += 1;
                }
                Err(e) => {
                    log::warn!("Failed to embed memory {}: {}", truncate_for_log(mem_id_val), e);
                }
            }
        }

        inserted += 1;
    }

    tx.commit()?;
    if engine.is_some() {
        log::info!(
            "Indexed {} memory entries ({} embedded), {} duplicates skipped",
            inserted, embedded, skipped_duplicates
        );
    } else if skipped_duplicates > 0 {
        log::info!(
            "Indexed {} memory entries successfully, {} duplicates skipped",
            inserted,
            skipped_duplicates
        );
    } else {
        log::info!("Indexed {} memory entries successfully", inserted);
    }

    Ok((inserted, skipped_duplicates))
}

// Internal struct for memory FTS candidate data during hybrid merge.
struct MemoryFtsCandidate {
    rowid: i64,
    mem_id: String,
    role: String,
    content: String,
    session_id: String,
    date_ms: i64,
    snippet: String,
    rank: f64,
    privacy_values: Option<String>,
}

// Lightweight metadata for vector-only memory results.
struct MemoryMeta {
    mem_id: String,
    role: String,
    content: String,
    session_id: String,
    date_ms: i64,
    privacy_values: Option<String>,
}

/// Search memory database (uses same FTS5/BM25/synonyms as email search)
/// If query is empty, returns all entries sorted by date (for browsing)
///
/// With `previewChars` (a positive integer), each result's `content` and `snippet` come back cut to
/// that many characters (code points): a caller that shows only the start of each exchange keeps its reply small
/// whatever the rows hold (Thunderbird refuses a native message over 1 MiB, and memory rows are kept
/// in full). The stored rows are unchanged; without it every result is whole, as before. With `marks`
/// (`SnippetMarks`), a cut ends with `…`.
pub fn memory_search(
    conn: &Connection,
    q: &str,
    params: &Value,
    synonyms: &SynonymLookup,
    engine: Option<&EmbeddingEngine>,
) -> anyhow::Result<Vec<Value>> {
    // One read transaction, so the search's queries all read the memory as it was when it began: a
    // write landing between them (an exchange removed and its rowid reused) can't put another
    // exchange, or one outside the dates, in its results.
    let tx = conn.unchecked_transaction()?;
    let mut results = memory_search_rows(&tx, q, params, synonyms, engine)?;
    drop(tx);
    let preview_chars = params.get("previewChars").and_then(|v| v.as_u64()).filter(|&n| n > 0);
    // With `marks`, a cut ends with the ellipsis `snippet()` writes, so the caller can tell where the
    // producer cut from where the text ends.
    let marked = SnippetMarks::from_params(params) == SnippetMarks::Controls;
    if let Some(max) = preview_chars {
        let max = usize::try_from(max).unwrap_or(usize::MAX);
        let mut entry_budget = config::memory::PREVIEW_ENTRY_BUDGET_BYTES;
        for result in &mut results {
            for key in ["content", "snippet"] {
                if let Some(Value::String(text)) = result.get_mut(key) {
                    if let Some((end, _)) = text.char_indices().nth(max) {
                        text.truncate(end);
                        if marked {
                            text.push('…');
                        }
                    }
                }
            }
            cut_privacy_values(result, &mut entry_budget);
        }
    }
    Ok(results)
}

fn memory_search_rows(
    conn: &Connection,
    q: &str,
    params: &Value,
    synonyms: &SynonymLookup,
    engine: Option<&EmbeddingEngine>,
) -> anyhow::Result<Vec<Value>> {
    let query = q.trim();
    let ignore_date = params.get("ignoreDate").and_then(|v| v.as_bool()).unwrap_or(false);
    let limit = params
        .get("limit")
        .and_then(|v| v.as_i64())
        .unwrap_or(config::sqlite::SEARCH_DEFAULT_LIMIT);

    // Empty query = list all by date (for browsing mode)
    if query.is_empty() {
        return memory_list_all(conn, params, ignore_date, limit);
    }
    let limit = super::db::cap_search_limit(limit);

    // By keyword without the model, and for a query that excludes a word: the vector leg would return
    // the nearest by meaning, the excluded entries among them (issue #21).
    let typed_query = build_fts_match(Some(query), &[], true, synonyms);
    let engine = match engine {
        Some(e) if !super::db::query_excludes(&typed_query) => e,
        _ => return memory_search_fts_only(conn, query, params, synonyms, ignore_date, limit),
    };

    let from_ts = if !ignore_date {
        params.get("from").and_then(|v| super::db::parse_date_param(v).ok().flatten())
    } else {
        None
    };
    let to_ts = if !ignore_date {
        params.get("to").and_then(|v| super::db::parse_date_param(v).ok().flatten())
    } else {
        None
    };

    let candidate_limit = limit * config::hybrid::CANDIDATE_MULTIPLIER;
    // The keyword leg also finds the ids the caller sent; the vector leg searches the query alone.
    let fts_query = memory_fts_query(typed_query, params);

    // --- FTS5 candidates ---
    log::info!(
        "Memory hybrid search: \"{}\" -> FTS \"{}\"",
        query,
        fts_query
    );
    let fts_candidates = if !fts_query.is_empty() {
        memory_search_fts_candidates(conn, &fts_query, from_ts, to_ts, candidate_limit, SnippetMarks::from_params(params))?
    } else {
        vec![]
    };

    // --- Vector candidates ---
    let query_embedding = engine.embed(query)?;
    let query_blob = super::db::f32_vec_to_blob(&query_embedding);
    let vec_candidates = super::db::search_vec_candidates(conn, "memory_vec", "memory_meta", &query_blob, candidate_limit, from_ts, to_ts, None)
        .unwrap_or_else(|e| {
            log::warn!("Memory vector search failed, searching by keyword only: {e}");
            vec![]
        });

    // Fall back to FTS-only when there are no vector candidates: the vec table is empty (e.g., during
    // embedding rebuild), or no vector is within the dates.
    if vec_candidates.is_empty() {
        log::info!("No memory vector candidates (vec table may be empty, or none within the dates), falling back to FTS-only search");
        return memory_search_fts_only(conn, query, params, synonyms, ignore_date, limit);
    }

    // --- Merge ---
    // Memory search has no sort option: the best match first, ties newer first.
    let text_pairs: Vec<(i64, f64)> = fts_candidates.iter().map(|c| (c.rowid, c.rank)).collect();
    let mut dates: HashMap<i64, i64> = fts_candidates.iter().map(|c| (c.rowid, c.date_ms)).collect();
    let vector_only = vec_candidates.iter().map(|&(rowid, _)| rowid).filter(|rowid| !dates.contains_key(rowid));
    let vector_only_dates = super::db::fetch_dates(conn, "memory_meta", vector_only)?;
    dates.extend(vector_only_dates);
    let merged = crate::fts::hybrid::merge_results(
        &text_pairs,
        &vec_candidates,
        &dates,
        config::hybrid::MEMORY_VECTOR_WEIGHT,
        config::hybrid::MEMORY_TEXT_WEIGHT,
        crate::fts::hybrid::SearchSort::Relevance,
        limit as usize,
    );

    // --- Assemble results ---
    let mut fts_map: HashMap<i64, MemoryFtsCandidate> =
        fts_candidates.into_iter().map(|c| (c.rowid, c)).collect();
    let mut results = Vec::with_capacity(merged.len());

    for hr in &merged {
        if let Some(fts_c) = fts_map.remove(&hr.rowid) {
            results.push(with_privacy_values(serde_json::json!({
                "memId": fts_c.mem_id,
                "role": fts_c.role,
                "content": fts_c.content,
                "sessionId": fts_c.session_id,
                "dateMs": fts_c.date_ms,
                "snippet": fts_c.snippet,
                "rank": -hr.final_score
            }), fts_c.privacy_values));
        } else {
            // Vector-only result (within the dates: sqlite-vec searched only those)
            if let Some(meta) = fetch_memory_meta(conn, hr.rowid)? {
                results.push(with_privacy_values(serde_json::json!({
                    "memId": meta.mem_id,
                    "role": meta.role,
                    "content": meta.content,
                    "sessionId": meta.session_id,
                    "dateMs": meta.date_ms,
                    "snippet": "",
                    "rank": -hr.final_score
                }), meta.privacy_values));
            }
        }
    }

    log::info!(
        "Memory hybrid search completed: {} results (FTS cands: {}, Vec cands: {})",
        results.len(),
        text_pairs.len(),
        vec_candidates.len()
    );
    Ok(results)
}

/// The search's ids (`params.ids`): the keyed ids of the value a user searched (ADR-NF-030: stored AI text
/// holds `[KIND_id]` where the value was, and the tokenizer indexes the id as a word). Only strings of
/// `MEMORY_SEARCH_ID_LENGTH` ASCII lower-case letters and digits are taken, at most
/// `MEMORY_SEARCH_MAX_IDS`, each once; anything else is left out. An older helper ignores the field.
fn search_ids(params: &Value) -> Vec<String> {
    let mut ids: Vec<String> = Vec::new();
    for id in params.get("ids").and_then(|v| v.as_array()).into_iter().flatten().filter_map(|v| v.as_str()) {
        let valid = id.len() == config::sqlite::MEMORY_SEARCH_ID_LENGTH && id.bytes().all(|b| b.is_ascii_digit() || b.is_ascii_lowercase());
        if valid && !ids.iter().any(|x| x == id) {
            ids.push(id.to_string());
        }
        if ids.len() == config::sqlite::MEMORY_SEARCH_MAX_IDS {
            break;
        }
    }
    ids
}

/// A memory search's keyword expression, matched in an entry's text alone: its id, role and session id
/// are indexed too, and every Thunderbird chat has the role `session`, a synonym of `meeting` (#15).
/// It is the query's own expression, ORed with each of the search's ids as an exact
/// word (no prefix star, so an id never finds a longer word). A query that keeps a `NOT` stays as it
/// is: an id alternative would bring back an entry the query excludes (ADR-NF-019). A query with no
/// keyword term searches the ids alone.
fn memory_fts_query(fts_query: String, params: &Value) -> String {
    let ids = search_ids(params);
    let alternatives = ids.iter().map(|id| format!("\"{id}\"")).collect::<Vec<_>>().join(" OR ");
    let query = if ids.is_empty() || super::db::query_excludes(&fts_query) {
        fts_query
    } else if fts_query.is_empty() {
        alternatives
    } else {
        format!("({fts_query}) OR {alternatives}")
    };
    if query.is_empty() { query } else { format!("{{content}} : ({query})") }
}

/// List all memory entries by date (empty query browsing mode).
fn memory_list_all(
    conn: &Connection,
    params: &Value,
    ignore_date: bool,
    limit: i64,
) -> anyhow::Result<Vec<Value>> {
    log::info!("Memory search with empty query - listing all by date (limit={})", limit);

    // The page's rows are chosen from memory_meta (dates only) before any content is read: sorting
    // the join itself read every row's content, the whole memory, for each request. CROSS JOIN keeps
    // that order: with a plain JOIN, SQLite scans memory_fts and looks each row up in the page.
    let mut sql = r#"
        SELECT rowid, dateMs FROM memory_meta
        WHERE 1=1
    "#
    .to_string();

    let mut bind: Vec<rusqlite::types::Value> = vec![];

    if !ignore_date {
        if let Some(from_v) = params.get("from") {
            if let Some(ts) = super::db::parse_date_param(from_v)? {
                sql.push_str(" AND dateMs >= ?");
                bind.push(rusqlite::types::Value::from(ts));
            }
        }
        if let Some(to_v) = params.get("to") {
            if let Some(ts) = super::db::parse_date_param(to_v)? {
                sql.push_str(" AND dateMs <= ?");
                bind.push(rusqlite::types::Value::from(ts));
            }
        }
    }

    // Entries sharing a millisecond go in the order they were written (rowid), as the trim's
    // oldest-first order does; without it their order follows the plan (the date index reads them
    // backwards).
    sql.push_str(" ORDER BY dateMs DESC, rowid ASC LIMIT ?");
    bind.push(rusqlite::types::Value::from(limit));
    let sql = format!(
        r#"
        SELECT fts.memId, fts.role, fts.content, fts.sessionId, meta.dateMs,
            (SELECT privacyValues FROM memory_meta entries WHERE entries.rowid = meta.rowid)
        FROM ({sql}) meta
        CROSS JOIN memory_fts fts ON fts.rowid = meta.rowid
        ORDER BY meta.dateMs DESC, meta.rowid ASC
        "#
    );

    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(rusqlite::params_from_iter(bind.iter()), |r| {
        let mem_id: String = r.get(0)?;
        let role: String = r.get(1)?;
        let content: String = r.get(2)?;
        let session_id: String = r.get(3)?;
        let date_ms: i64 = r.get(4)?;
        let privacy_values: Option<String> = r.get(5)?;

        Ok(with_privacy_values(serde_json::json!({
            "memId": mem_id,
            "role": role,
            "content": content,
            "sessionId": session_id,
            "dateMs": date_ms,
            "snippet": null,
            "rank": 0.0
        }), privacy_values))
    })?;

    let mut results: Vec<Value> = vec![];
    for r in rows {
        results.push(r?);
    }
    log::info!("Memory list completed: found {} results", results.len());
    Ok(results)
}

/// Original FTS-only memory search (used when embedding engine is not available).
fn memory_search_fts_only(
    conn: &Connection,
    query: &str,
    params: &Value,
    synonyms: &SynonymLookup,
    ignore_date: bool,
    limit: i64,
) -> anyhow::Result<Vec<Value>> {
    let fts_query = memory_fts_query(build_fts_match(Some(query), &[], true, synonyms), params);
    log::info!(
        "Memory query transformation (with synonyms): \"{}\" -> \"{}\"",
        query,
        fts_query
    );
    if fts_query.is_empty() {
        log::info!("Empty memory FTS query after normalization");
        return Ok(vec![]);
    }
    let (open, close) = SnippetMarks::from_params(params).sql();

    let mut sql = format!(
        r#"
        SELECT
            fts.memId, fts.role, fts.content, fts.sessionId, meta.dateMs,
            snippet(memory_fts, 2, {open}, {close}, '…', {snippet_tokens}) AS snippet,
            bm25(memory_fts, 0.0, 1.0, 5.0, 0.0) AS rank,
            meta.privacyValues
        FROM memory_fts fts
        JOIN memory_meta meta ON fts.rowid = meta.rowid
        WHERE memory_fts MATCH ?1
        "#,
        snippet_tokens = config::sqlite::SEARCH_SNIPPET_TOKENS,
        open = open,
        close = close,
    );

    let mut bind: Vec<rusqlite::types::Value> =
        vec![rusqlite::types::Value::from(fts_query.clone())];

    if !ignore_date {
        if let Some(from_v) = params.get("from") {
            if let Some(ts) = super::db::parse_date_param(from_v)? {
                sql.push_str(" AND meta.dateMs >= ?");
                bind.push(rusqlite::types::Value::from(ts));
            }
        }
        if let Some(to_v) = params.get("to") {
            if let Some(ts) = super::db::parse_date_param(to_v)? {
                sql.push_str(" AND meta.dateMs <= ?");
                bind.push(rusqlite::types::Value::from(ts));
            }
        }
    }

    sql.push_str(" ORDER BY rank ASC, meta.dateMs DESC LIMIT ?");
    bind.push(rusqlite::types::Value::from(limit));

    log::info!("Memory search SQL: {}", sql);
    log::info!("Memory search params: {:?}", bind);

    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(rusqlite::params_from_iter(bind.iter()), |r| {
        let mem_id: String = r.get(0)?;
        let role: String = r.get(1)?;
        let content: String = r.get(2)?;
        let session_id: String = r.get(3)?;
        let date_ms: i64 = r.get(4)?;
        let snippet: String = r.get(5)?;
        let rank: f64 = r.get(6)?;
        let privacy_values: Option<String> = r.get(7)?;

        Ok(with_privacy_values(serde_json::json!({
            "memId": mem_id,
            "role": role,
            "content": content,
            "sessionId": session_id,
            "dateMs": date_ms,
            "snippet": snippet,
            "rank": rank
        }), privacy_values))
    })?;

    let mut results: Vec<Value> = vec![];
    for r in rows {
        results.push(r?);
    }

    log::info!("Memory search completed: found {} results", results.len());
    Ok(results)
}

/// Get FTS5 candidates with full metadata for memory hybrid merge.
fn memory_search_fts_candidates(
    conn: &Connection,
    fts_query: &str,
    from_ts: Option<i64>,
    to_ts: Option<i64>,
    limit: i64,
    marks: SnippetMarks,
) -> anyhow::Result<Vec<MemoryFtsCandidate>> {
    let (open, close) = marks.sql();
    let mut sql = format!(
        r#"
        SELECT
            fts.rowid,
            fts.memId, fts.role, fts.content, fts.sessionId, meta.dateMs,
            snippet(memory_fts, 2, {open}, {close}, '…', {snippet_tokens}) AS snippet,
            bm25(memory_fts, 0.0, 1.0, 5.0, 0.0) AS rank,
            meta.privacyValues
        FROM memory_fts fts
        JOIN memory_meta meta ON fts.rowid = meta.rowid
        WHERE memory_fts MATCH ?1
        "#,
        snippet_tokens = config::sqlite::SEARCH_SNIPPET_TOKENS,
        open = open,
        close = close,
    );

    let mut bind: Vec<rusqlite::types::Value> =
        vec![rusqlite::types::Value::from(fts_query.to_string())];

    if let Some(from) = from_ts {
        sql.push_str(" AND meta.dateMs >= ?");
        bind.push(rusqlite::types::Value::from(from));
    }
    if let Some(to) = to_ts {
        sql.push_str(" AND meta.dateMs <= ?");
        bind.push(rusqlite::types::Value::from(to));
    }

    // Equal ranks newer first, as `memory_search_fts_only` orders them: every keyword candidate is a
    // result (#51), so the pool decides which tied matches are answered.
    sql.push_str(" ORDER BY rank ASC, meta.dateMs DESC LIMIT ?");
    bind.push(rusqlite::types::Value::from(limit));

    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(rusqlite::params_from_iter(bind.iter()), |r| {
        Ok(MemoryFtsCandidate {
            rowid: r.get(0)?,
            mem_id: r.get(1)?,
            role: r.get(2)?,
            content: r.get(3)?,
            session_id: r.get(4)?,
            date_ms: r.get(5)?,
            snippet: r.get(6)?,
            rank: r.get(7)?,
            privacy_values: r.get(8)?,
        })
    })?;

    rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
}

/// Fetch metadata for a single memory entry by rowid (used for vector-only results).
fn fetch_memory_meta(conn: &Connection, rowid: i64) -> anyhow::Result<Option<MemoryMeta>> {
    conn.query_row(
        r#"
        SELECT fts.memId, fts.role, fts.content, fts.sessionId, meta.dateMs, meta.privacyValues
        FROM memory_fts fts
        JOIN memory_meta meta ON fts.rowid = meta.rowid
        WHERE fts.rowid = ?1
        "#,
        params![rowid],
        |r| {
            Ok(MemoryMeta {
                mem_id: r.get(0)?,
                role: r.get(1)?,
                content: r.get(2)?,
                session_id: r.get(3)?,
                date_ms: r.get(4)?,
                privacy_values: r.get(5)?,
            })
        },
    )
    .optional()
    .map_err(Into::into)
}

/// Remove entries from memory database by memId
pub fn memory_remove_batch(conn: &mut Connection, ids: &[Value]) -> anyhow::Result<i64> {
    if ids.is_empty() {
        return Ok(0);
    }

    let ids: Vec<String> = ids
        .iter()
        .filter_map(|v| v.as_str().map(|s| s.to_string()))
        .collect();

    log::info!("Removing {} entries from memory index", ids.len());

    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut removed: i64 = 0;

    for mem_id_val in ids {
        if mem_id_val.is_empty() {
            continue;
        }
        let row_id: Option<i64> = tx
            .query_row(
                "SELECT rowid FROM memory_ids WHERE memId = ?1",
                params![mem_id_val],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(row_id) = row_id {
            tx.execute("DELETE FROM memory_fts WHERE rowid = ?1", params![row_id])?;
            tx.execute("DELETE FROM memory_meta WHERE rowid = ?1", params![row_id])?;
            tx.execute("DELETE FROM memory_vec WHERE rowid = ?1", params![row_id])?;
            tx.execute("DELETE FROM memory_ids WHERE memId = ?1", params![mem_id_val])?;
            removed += 1;
        }
    }

    tx.commit()?;
    log::info!("Removed {} memory entries", removed);
    // Start the merge that drops the removed rows' FTS entries and frees
    // their pages, as the trim does after its own removals: a later trim's
    // positive steps can only continue a merge, so without this it would
    // count the dead entries against the rows still kept and remove more of
    // them than the limit needs. A negative step restarts a merge in
    // progress, so this suits occasional removals, not one before every write.
    if removed > 0 {
        merge_memory_fts_step(conn, -config::memory::TRIM_MERGE_STEP_PAGES)?;
    }
    Ok(removed)
}

/// Bytes the memory database uses: pages in use times the page size. Freed
/// pages stay in the file (the freelist) and are reused, so this is the size
/// the limit applies to, not the file length.
pub fn memory_used_bytes(conn: &Connection) -> anyhow::Result<i64> {
    super::db::used_bytes(conn)
}

/// One step of giving the memory's free pages back to the disk (#11), which the writer runs while
/// no request waits: `compact_step` with the memory's numbers (`config::memory::COMPACT_*`). An
/// older memory (`auto_vacuum = NONE`) is converted by one VACUUM at the first idle moment with at
/// least `COMPACT_MIN_FREE_PERCENT` of it free (a trim frees whole pages). Answers whether it did
/// work: the writer passes that back as `started` and asks again.
pub fn compact_memory_step(conn: &Connection, started: bool) -> anyhow::Result<bool> {
    super::db::compact_step(
        conn,
        started,
        "memory database",
        config::memory::COMPACT_MIN_FREE_PERCENT,
        config::memory::COMPACT_STEP_PAGES,
        super::db::Conversion::AtFreeShare,
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryTrimResult {
    pub removed: i64,
    pub used_bytes: i64,
    pub within_limit: bool,
}

/// Remove the oldest memory rows (by dateMs, then rowid) until the used size is
/// at or below `max_bytes`. Each pass removes the oldest rows whose estimated
/// share of the used size covers the excess, then re-measures. Stops when
/// within the limit, when no rows are left, or when `budget` runs out
/// (`within_limit` false; the next call continues, even after rows are written
/// in between: see `trim_until`). Callers pass
/// `config::memory::TRIM_TIME_BUDGET_MS`.
pub fn memory_trim_to_bytes(
    conn: &mut Connection,
    max_bytes: i64,
    budget: std::time::Duration,
) -> anyhow::Result<MemoryTrimResult> {
    memory_trim_to_bytes_unless(conn, max_bytes, budget, &|| false)
}

/// `memory_trim_to_bytes`, also stopping, as when `budget` runs out, once `stop` answers true.
pub fn memory_trim_to_bytes_unless(
    conn: &mut Connection,
    max_bytes: i64,
    budget: std::time::Duration,
    stop: &dyn Fn() -> bool,
) -> anyhow::Result<MemoryTrimResult> {
    let deadline = std::time::Instant::now() + budget;
    trim_until(conn, max_bytes, &mut || stop() || std::time::Instant::now() >= deadline)
}

/// `memory_trim_to_bytes`, stopping once `out_of_time` answers true. It is
/// asked after every row removed and every positive merge step. Past the
/// deadline a call can still commit its removals, start the merge for them
/// (one negative step) and run one more positive step before it stops. FTS5
/// does not bound a step's work by its page count; measured at 5 GiB, a step
/// took at most 0.23 s and a call ran at most 1.7 s past the deadline (see
/// ADR-NF-008). The rows removed before it stopped stay removed.
///
/// Sizing a pass: a row's share of the used size is estimated from its
/// content length plus `config::memory::TRIM_ROW_OVERHEAD_BYTES`, scaled so
/// all rows' estimates add up to the used size. Rows differ widely in size
/// (a whole-session row can be a hundred times an exchange), so counting rows
/// instead would remove far more than needed when the oldest are the largest.
/// The estimate only sizes a pass; the loop re-measures after each one.
///
/// FTS5 merge sign discipline: a negative `merge` merges every segment into
/// one, and restarts from the first term whenever a segment was added since
/// the last step; a positive `merge` continues a merge in progress even after
/// new segments arrive. So the merge that drops removed rows' entries is
/// started once, negative, right after they are removed, and every later step
/// is positive. A merge cut short by the budget is then continued by the next
/// call, though each memory write adds a segment first.
fn trim_until(
    conn: &mut Connection,
    max_bytes: i64,
    out_of_time: &mut dyn FnMut() -> bool,
) -> anyhow::Result<MemoryTrimResult> {
    let mut removed: i64 = 0;
    // The rows' estimated weights added up, once a pass needs it.
    let mut total_weight: Option<i64> = None;
    loop {
        let used = memory_used_bytes(conn)?;
        if used <= max_bytes {
            if removed > 0 {
                log::info!("Memory trim: removed {} oldest entries, {} bytes used (limit {})", removed, used, max_bytes);
            }
            return Ok(MemoryTrimResult { removed, used_bytes: used, within_limit: true });
        }
        // Rows already removed keep their FTS entries, and the pages holding
        // them, until the segments are merged: free that space before
        // counting it against the rows still kept.
        if merge_memory_fts_step(conn, config::memory::TRIM_MERGE_STEP_PAGES)? {
            if out_of_time() {
                log::warn!("Memory trim stopped while merging: {} bytes used, limit {}, removed {}", used, max_bytes, removed);
                return Ok(MemoryTrimResult { removed, used_bytes: used, within_limit: false });
            }
            continue;
        }
        let count: i64 = conn.query_row("SELECT COUNT(*) FROM memory_meta", [], |r| r.get(0))?;
        if count == 0 || out_of_time() {
            log::warn!(
                "Memory trim stopped above the limit: {} bytes used, limit {}, {} entries left, removed {}",
                used, max_bytes, count, removed
            );
            return Ok(MemoryTrimResult { removed, used_bytes: used, within_limit: false });
        }
        let target = max_bytes * config::memory::TRIM_TARGET_PERCENT / 100;
        let total = match total_weight {
            Some(total) => total,
            None => memory_total_weight(conn)?,
        };
        // The weight whose share of the used size is the excess.
        let excess = (used - target) as i128;
        let needed = ((total as i128 * excess + used as i128 - 1) / used as i128) as i64;
        let (n, weight) = remove_oldest_memory_rows(conn, needed, out_of_time)?;
        removed += n;
        total_weight = Some(total - weight);
        merge_memory_fts_step(conn, -config::memory::TRIM_MERGE_STEP_PAGES)?;
    }
}

/// One FTS5 `merge` step of about `pages.abs()` pages written: negative starts
/// merging every segment into one, positive continues a merge in progress (see
/// `trim_until`). The merge drops removed rows' entries and frees their pages.
/// Answers whether there was work to do: FTS5 makes fewer than two changes
/// when there is none.
fn merge_memory_fts_step(conn: &Connection, pages: i64) -> anyhow::Result<bool> {
    let before = conn.total_changes();
    conn.execute(
        "INSERT INTO memory_fts(memory_fts, rank) VALUES('merge', ?1)",
        params![pages],
    )?;
    Ok(conn.total_changes() - before >= 2)
}

/// The estimated weights of all memory rows added up (see `trim_until`).
fn memory_total_weight(conn: &Connection) -> anyhow::Result<i64> {
    let (count, content): (i64, i64) = conn.query_row(
        "SELECT COUNT(*), COALESCE(SUM(octet_length(content)), 0) FROM memory_fts",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    Ok(content + count * config::memory::TRIM_ROW_OVERHEAD_BYTES)
}

/// Removes the oldest rows from all four tables in one transaction, until
/// their estimated weights reach `weight` (at least one row), committing early
/// once `out_of_time` answers true. Answers the rows removed and their weight.
fn remove_oldest_memory_rows(
    conn: &mut Connection,
    weight: i64,
    out_of_time: &mut dyn FnMut() -> bool,
) -> anyhow::Result<(i64, i64)> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let (mut removed, mut removed_weight): (i64, i64) = (0, 0);
    {
        let mut oldest = tx.prepare("SELECT rowid FROM memory_meta ORDER BY dateMs ASC, rowid ASC")?;
        let mut length = tx.prepare("SELECT octet_length(content) FROM memory_fts WHERE rowid = ?1")?;
        let mut rows = oldest.query([])?;
        while removed_weight < weight {
            let Some(row) = rows.next()? else { break };
            let row_id: i64 = row.get(0)?;
            let content: Option<i64> = length.query_row(params![row_id], |r| r.get(0)).optional()?.flatten();
            tx.execute("DELETE FROM memory_fts WHERE rowid = ?1", params![row_id])?;
            tx.execute("DELETE FROM memory_meta WHERE rowid = ?1", params![row_id])?;
            tx.execute("DELETE FROM memory_vec WHERE rowid = ?1", params![row_id])?;
            tx.execute("DELETE FROM memory_ids WHERE rowid = ?1", params![row_id])?;
            removed += 1;
            removed_weight += content.unwrap_or(0) + config::memory::TRIM_ROW_OVERHEAD_BYTES;
            if out_of_time() {
                break;
            }
        }
    }
    tx.commit()?;
    Ok((removed, removed_weight))
}

/// Start rebuilding memory vector embeddings: clear vec tables and return total count.
/// Call this once, then call `rebuild_memory_embeddings_batch` repeatedly until done.
pub fn rebuild_memory_embeddings_start(conn: &mut Connection) -> anyhow::Result<i64> {
    log::info!("Starting memory embedding rebuild — clearing vector tables");
    conn.execute("DELETE FROM memory_vec", [])?;
    conn.execute("DELETE FROM embed_cache", []).ok(); // ok() in case embed_cache doesn't exist
    let total: i64 = conn.query_row("SELECT COUNT(*) FROM memory_fts", [], |r| r.get(0))?;
    log::info!("Cleared memory_vec and embed_cache, {} entries to embed", total);
    Ok(total)
}

/// Process one batch of memory embedding rebuild.
/// Returns (last_rowid, processed_in_batch, embedded_in_batch, done).
pub fn rebuild_memory_embeddings_batch(
    conn: &mut Connection,
    engine: &EmbeddingEngine,
    last_rowid: i64,
    batch_size: i64,
) -> anyhow::Result<(i64, i64, i64, bool)> {
    let batch: Vec<(i64, String, String)> = {
        let mut stmt = conn.prepare(
            "SELECT rowid, role, content FROM memory_fts WHERE rowid > ?1 ORDER BY rowid ASC LIMIT ?2"
        )?;
        let rows = stmt.query_map(params![last_rowid, batch_size], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };

    if batch.is_empty() {
        return Ok((last_rowid, 0, 0, true));
    }

    let mut new_last_rowid = last_rowid;
    let mut embedded: i64 = 0;
    let processed = batch.len() as i64;
    let done = (batch.len() as i64) < batch_size;

    let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
    for (rowid, role, content) in &batch {
        let embed_text = crate::embeddings::text_prep::prepare_memory_text(role, content);
        match engine.embed(&embed_text) {
            Ok(embedding) => {
                let blob = super::db::f32_vec_to_blob(&embedding);
                // vec0 virtual tables don't support INSERT OR REPLACE,
                // so delete first to handle checkpoint-resume overlaps.
                tx.execute("DELETE FROM memory_vec WHERE rowid = ?1", params![rowid])?;
                tx.execute(
                    "INSERT INTO memory_vec (rowid, embedding) VALUES (?1, ?2)",
                    params![rowid, blob],
                )?;
                embedded += 1;
            }
            Err(e) => {
                log::warn!("Failed to embed memory rowid {}: {}", rowid, e);
            }
        }
        new_last_rowid = *rowid;
    }
    tx.commit()?;

    Ok((new_last_rowid, processed, embedded, done))
}

/// Clear and rebuild memory database.
/// Takes ownership of the writer's connection to close it. The caller must have closed every
/// other connection to the file first (the reader's): Windows refuses to delete an open file.
/// Returns the writer's new connection and whether the files were deleted. When they were not,
/// the new connection is to the old database with every row still in it.
pub fn memory_clear_rebuild_standalone(db_path: &Path, conn: Connection) -> anyhow::Result<(Connection, anyhow::Result<()>)> {
    log::info!("Clearing memory database by deleting database file (rebuild from scratch)");
    drop(conn);
    log::info!("Memory database connection closed");

    let deleted = super::db::delete_database_files(db_path);

    log::info!("Recreating memory database...");
    let new_conn = open_memory_writer_connection(db_path)?;
    log::info!("Memory database recreated and initialized successfully");
    Ok((new_conn, deleted))
}

/// The writer's connection to the memory database at `db_path`, created empty when the file is
/// not there: what memoryClear opens after deleting the files, and what the writer opens again
/// when a memoryClear failed before it could.
pub fn open_memory_writer_connection(db_path: &Path) -> anyhow::Result<Connection> {
    let conn = super::db::open_writer_file(db_path)?;
    init_memory_database(&conn)?;
    Ok(conn)
}

/// `readSources` for memory hits: each memId's `content`, the column a memory snippet is taken from,
/// found by its rowid in `memory_ids`. One read transaction; the reply is `db::bounded_sources`'s.
pub fn read_memory_sources(conn: &Connection, mem_ids: &[&str], max_units: usize) -> anyhow::Result<Value> {
    let tx = conn.unchecked_transaction()?;
    let reply = {
        let mut stmt = tx.prepare_cached(
            "SELECT content FROM memory_fts WHERE rowid = (SELECT rowid FROM memory_ids WHERE memId = ?1)",
        )?;
        crate::fts::db::bounded_sources(mem_ids, "memId", |mem_id| {
            let content: Option<String> = stmt.query_row(params![mem_id], |r| r.get(0)).optional()?;
            Ok(content.map(|text| {
                let mut source = serde_json::Map::new();
                source.insert("content".into(), Value::String(text));
                source
            }))
        }, max_units)?
    };
    drop(tx);
    Ok(reply)
}

/// Read memory entries around a given timestamp (±tolerance_ms)
/// Returns full conversation content for entries within the time window
pub fn memory_read_by_timestamp(
    conn: &Connection,
    timestamp_ms: i64,
    tolerance_ms: i64,
) -> anyhow::Result<Vec<Value>> {
    let from_ms = timestamp_ms - tolerance_ms;
    let to_ms = timestamp_ms + tolerance_ms;

    log::info!(
        "Memory read by timestamp: {} (±{}ms = {} to {})",
        timestamp_ms,
        tolerance_ms,
        from_ms,
        to_ms
    );

    // The rows are chosen from memory_meta by its date index before any content is read, as the
    // listing does. Joined from
    // memory_fts, as this query used to be, SQLite read every row's content for each read, and
    // Thunderbird reads each entry it shows at its own millisecond. CROSS JOIN makes memory_meta
    // the outer loop by rule rather than by the planner's estimate.
    let mut stmt = conn.prepare(
        r#"
        SELECT fts.memId, fts.role, fts.content, fts.sessionId, meta.dateMs,
            (SELECT privacyValues FROM memory_meta entries WHERE entries.rowid = meta.rowid)
        FROM (
            SELECT rowid, dateMs FROM memory_meta
            WHERE dateMs >= ?1 AND dateMs <= ?2
            ORDER BY dateMs ASC, rowid ASC
            LIMIT 50
        ) meta
        CROSS JOIN memory_fts fts ON fts.rowid = meta.rowid
        ORDER BY meta.dateMs ASC, meta.rowid ASC
        "#,
    )?;

    let rows = stmt.query_map(params![from_ms, to_ms], |r| {
        let mem_id: String = r.get(0)?;
        let role: String = r.get(1)?;
        let content: String = r.get(2)?;
        let session_id: String = r.get(3)?;
        let date_ms: i64 = r.get(4)?;
        let privacy_values: Option<String> = r.get(5)?;

        Ok(with_privacy_values(serde_json::json!({
            "memId": mem_id,
            "role": role,
            "content": content,
            "sessionId": session_id,
            "dateMs": date_ms
        }), privacy_values))
    })?;

    let mut results: Vec<Value> = vec![];
    for r in rows {
        results.push(r?);
    }

    log::info!(
        "Memory read by timestamp: found {} entries in time window",
        results.len()
    );
    Ok(results)
}

/// SQLite takes the entries from the date index, and only theirs from `memory_fts`.
const MEMORY_DEBUG_SAMPLE_SQL: &str = r#"
        SELECT fts.memId, fts.role, fts.content, meta.dateMs
        FROM memory_fts fts
        JOIN memory_meta meta ON fts.rowid = meta.rowid
        ORDER BY meta.dateMs DESC
        LIMIT ?1
        "#;

/// The newest entries, each with the start of its text (`config::sqlite::DEBUG_SAMPLE_PREVIEW_CHARS`).
pub fn memory_debug_sample(conn: &Connection) -> anyhow::Result<Vec<Value>> {
    log::info!("Getting memory debug sample");
    let mut stmt = conn.prepare(MEMORY_DEBUG_SAMPLE_SQL)?;

    let mut rows = stmt.query(params![config::sqlite::SEARCH_DEBUG_SAMPLE_LIMIT])?;
    let mut out: Vec<Value> = vec![];
    while let Some(r) = rows.next()? {
        let mem_id: String = r.get(0)?;
        let role: String = r.get(1)?;
        let mut content: String = r.get(2)?;
        if let Some((end, _)) = content.char_indices().nth(config::sqlite::DEBUG_SAMPLE_PREVIEW_CHARS) {
            content.truncate(end);
        }
        let date_ms: i64 = r.get(3)?;
        out.push(serde_json::json!({
            "memId": mem_id,
            "role": role,
            "content": content,
            "dateMs": date_ms
        }));
    }
    Ok(out)
}

fn truncate_for_log(s: &str) -> String {
    let max = 80usize;
    if s.len() <= max {
        return s.to_string();
    }
    s.chars().take(max).collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// Registers sqlite-vec, as main() does before opening any connection; twice is a no-op.
    pub(crate) fn register_vec() {
        type ExtensionInit = unsafe extern "C" fn(
            *mut rusqlite::ffi::sqlite3,
            *mut *mut std::os::raw::c_char,
            *const rusqlite::ffi::sqlite3_api_routines,
        ) -> std::os::raw::c_int;
        unsafe {
            rusqlite::ffi::sqlite3_auto_extension(Some(std::mem::transmute::<*const (), ExtensionInit>(
                sqlite_vec::sqlite3_vec_init as *const (),
            )));
        }
    }

    /// A fresh on-disk memory database (WAL, like the helper's) in its own temp folder.
    fn temp_memory_db(name: &str) -> (PathBuf, Connection) {
        register_vec();
        let dir = std::env::temp_dir().join(format!("tabmail-memory-trim-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (_path, conn) = open_or_create_memory_db(&dir).unwrap();
        (dir, conn)
    }

    /// Index `n` exchanges whose dateMs follows `date_of(i)`, each with a vector row.
    fn fill(conn: &mut Connection, n: usize, date_of: impl Fn(usize) -> i64) {
        let filler = "planning notes for the quarterly review meeting ".repeat(20);
        let rows: Vec<Value> = (0..n)
            .map(|i| serde_json::json!({
                "memId": format!("turn:{i}"), "role": "session",
                "content": format!("[USER]: question {i}\n\n[AGENT]: {filler}"),
                "sessionId": "persistent_chat", "turnIndex": 0, "dateMs": date_of(i),
            }))
            .collect();
        memory_index_batch(conn, &rows, None).unwrap();
        let blob = crate::fts::db::f32_vec_to_blob(&vec![0.5f32; config::embedding::EMBEDDING_DIMS]);
        let ids: Vec<i64> = conn
            .prepare("SELECT rowid FROM memory_ids").unwrap()
            .query_map([], |r| r.get(0)).unwrap()
            .collect::<Result<_, _>>().unwrap();
        for id in ids {
            conn.execute("INSERT INTO memory_vec (rowid, embedding) VALUES (?1, ?2)", params![id, blob]).unwrap();
        }
    }

    fn table_counts(conn: &Connection) -> [i64; 4] {
        ["memory_fts", "memory_meta", "memory_vec", "memory_ids"].map(|t| {
            conn.query_row(&format!("SELECT COUNT(*) FROM {t}"), [], |r| r.get(0)).unwrap()
        })
    }

    fn budget() -> std::time::Duration {
        std::time::Duration::from_millis(config::memory::TRIM_TIME_BUDGET_MS)
    }

    fn kept_dates(conn: &Connection) -> Vec<i64> {
        conn.prepare("SELECT dateMs FROM memory_meta ORDER BY dateMs").unwrap()
            .query_map([], |r| r.get(0)).unwrap()
            .collect::<Result<_, _>>().unwrap()
    }

    fn rowids(conn: &Connection, table: &str) -> Vec<i64> {
        conn.prepare(&format!("SELECT rowid FROM {table} ORDER BY rowid")).unwrap()
            .query_map([], |r| r.get(0)).unwrap()
            .collect::<Result<_, _>>().unwrap()
    }

    /// Every table holds the same exchanges: equal counts are not enough, as
    /// vectors removed for the wrong rows leave the counts equal.
    fn assert_tables_hold(conn: &Connection, expected: &[i64]) {
        for table in ["memory_fts", "memory_meta", "memory_vec", "memory_ids"] {
            assert_eq!(rowids(conn, table), expected, "{table}");
        }
    }

    #[test]
    fn test_a_trim_removes_each_exchange_from_every_table_and_keeps_the_rest_whole() {
        let (dir, mut conn) = temp_memory_db("identity");
        let n = 3000;
        fill(&mut conn, n, |i| i as i64);
        let all = rowids(&conn, "memory_meta");
        assert_tables_hold(&conn, &all);
        let limit = memory_used_bytes(&conn).unwrap() * 9 / 10;

        let trim = memory_trim_to_bytes(&mut conn, limit, budget()).unwrap();

        assert!(trim.within_limit && trim.removed > 0 && trim.removed < n as i64);
        drop(conn);
        let (_path, conn) = open_or_create_memory_db(&dir).unwrap();
        // The oldest (lowest dates, so lowest rowids) went; the rest kept their
        // text, metadata, vector and id.
        assert_tables_hold(&conn, &all[trim.removed as usize..]);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_a_trim_that_fails_partway_through_an_exchange_leaves_every_table_whole() {
        let (dir, mut conn) = temp_memory_db("failure");
        let n = 3000;
        fill(&mut conn, n, |i| i as i64);
        let all = rowids(&conn, "memory_meta");
        let limit = memory_used_bytes(&conn).unwrap() / 2;
        // A storage error on an exchange's last table, after its other rows
        // were deleted.
        conn.execute_batch(
            "CREATE TRIGGER fail_id_delete BEFORE DELETE ON memory_ids
             BEGIN SELECT RAISE(ABORT, 'injected storage failure'); END",
        ).unwrap();

        let error = memory_trim_to_bytes(&mut conn, limit, budget()).unwrap_err();

        assert!(error.to_string().contains("injected storage failure"), "{error}");
        drop(conn);
        let (_path, mut conn) = open_or_create_memory_db(&dir).unwrap();
        assert_tables_hold(&conn, &all);
        // Once the storage works again, the next trim removes the oldest whole.
        conn.execute_batch("DROP TRIGGER fail_id_delete").unwrap();
        let retry = memory_trim_to_bytes(&mut conn, limit, budget()).unwrap();
        assert!(retry.within_limit && retry.removed > 0);
        assert_tables_hold(&conn, &all[retry.removed as usize..]);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_trim_brings_used_size_within_limit_keeping_the_newest() {
        let (dir, mut conn) = temp_memory_db("limit");
        // Dates run against rowid order, so "oldest" can only mean dateMs.
        let n = 3000;
        fill(&mut conn, n, |i| 1_000_000 - i as i64);
        let before = memory_used_bytes(&conn).unwrap();
        let limit = before / 2;

        let trim = memory_trim_to_bytes(&mut conn, limit, budget()).unwrap();

        assert!(trim.within_limit);
        let used = memory_used_bytes(&conn).unwrap();
        assert_eq!(trim.used_bytes, used);
        assert!(used <= limit, "used {used} > limit {limit}");
        let counts = table_counts(&conn);
        let kept = counts[0];
        assert_eq!(counts, [kept; 4], "FTS, meta, vector and id rows are removed together");
        assert_eq!(trim.removed, n as i64 - kept);
        // Kept rows are exactly the newest `kept` dates.
        let expected: Vec<i64> = ((1_000_000 - kept + 1)..=1_000_000).collect();
        assert_eq!(kept_dates(&conn), expected);
        // Half the size should keep a fair share, not empty the memory.
        assert!(kept * 100 >= n as i64 * 30, "kept only {kept} of {n}");
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Merges the FTS index fully, as the trim does: started once, then continued.
    fn merge_all(conn: &Connection) {
        if merge_memory_fts_step(conn, -config::memory::TRIM_MERGE_STEP_PAGES).unwrap() {
            while merge_memory_fts_step(conn, config::memory::TRIM_MERGE_STEP_PAGES).unwrap() {}
        }
    }

    /// Answers true from its `k`th question on.
    fn out_of_time_after(k: usize) -> impl FnMut() -> bool {
        let mut asked = 0;
        move || {
            asked += 1;
            asked >= k
        }
    }

    #[test]
    fn test_trim_cut_short_keeps_its_progress_and_the_next_call_continues() {
        let (dir, mut conn) = temp_memory_db("budget");
        let n = 3000;
        fill(&mut conn, n, |i| i as i64);
        let limit = memory_used_bytes(&conn).unwrap() / 4;
        // Index merged first, so the trim's first question about time comes
        // just before it removes rows.
        merge_all(&conn);

        // Time runs out after the 100th row of a pass that wanted far more:
        // the call stops there, over the limit, and those 100 rows (the
        // oldest) are gone from every table, durably.
        let cut_short = trim_until(&mut conn, limit, &mut out_of_time_after(101)).unwrap();
        assert!(!cut_short.within_limit);
        assert!(cut_short.used_bytes > limit);
        assert_eq!(cut_short.removed, 100);
        drop(conn);
        let (_path, mut conn) = open_or_create_memory_db(&dir).unwrap();
        assert_eq!(table_counts(&conn), [n as i64 - 100; 4]);
        assert_eq!(kept_dates(&conn), (100..n as i64).collect::<Vec<_>>());

        // Out of time while merging the removed rows' entries: nothing more
        // is removed until that space is freed.
        let merging = trim_until(&mut conn, limit, &mut out_of_time_after(1)).unwrap();
        assert_eq!(merging.removed, 0);
        assert_eq!(table_counts(&conn), [n as i64 - 100; 4]);
        // Out of time once rows are being removed: a call removes one and stops.
        merge_all(&conn);
        let one = trim_until(&mut conn, limit, &mut out_of_time_after(2)).unwrap();
        assert_eq!(one.removed, 1);
        assert_eq!(kept_dates(&conn).first(), Some(&101));

        // The next call, with the normal budget, finishes the job.
        let finished = memory_trim_to_bytes(&mut conn, limit, budget()).unwrap();
        assert!(finished.within_limit);
        assert!(memory_used_bytes(&conn).unwrap() <= limit);
        let kept = table_counts(&conn)[0];
        assert!(kept > 0);
        assert_eq!(table_counts(&conn), [kept; 4]);
        assert_eq!(kept_dates(&conn), ((n as i64 - kept)..n as i64).collect::<Vec<_>>());
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Index `batches` batches of `per_batch` exchanges of varied words, as
    /// that many index calls (so the FTS index holds several segments), with
    /// no vectors: the helper's mode when the model can't load.
    fn fill_text_only(conn: &mut Connection, batches: usize, per_batch: usize, words: usize) {
        let mut seed: u64 = 7;
        let mut word = move || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            format!("w{}", (seed >> 33) % 20_000)
        };
        for b in 0..batches {
            let rows: Vec<Value> = (0..per_batch)
                .map(|j| {
                    let i = b * per_batch + j;
                    let text: Vec<String> = (0..words).map(|_| word()).collect();
                    serde_json::json!({
                        "memId": format!("turn:{i}"), "role": "session",
                        "content": format!("[USER]: question {i}\n\n[AGENT]: {}", text.join(" ")),
                        "sessionId": "persistent_chat", "turnIndex": 0, "dateMs": i as i64,
                    })
                })
                .collect();
            memory_index_batch(conn, &rows, None).unwrap();
        }
    }

    #[test]
    fn test_trim_keeps_the_newest_rows_that_fit_rather_than_emptying_memory() {
        let (dir, mut conn) = temp_memory_db("fts-only");
        let (batches, per_batch) = (10, 200);
        let n = (batches * per_batch) as i64;
        fill_text_only(&mut conn, batches, per_batch, 400);
        let full = memory_used_bytes(&conn).unwrap();
        // The newest twentieth of the rows fits in about a twentieth of the
        // space, so the trim keeps rows; a deleted row's index entries are
        // freed as it goes, not left behind to be counted against the rest.
        let limit = full / 20;

        let trim = memory_trim_to_bytes(&mut conn, limit, budget()).unwrap();

        assert!(trim.within_limit, "{trim:?}, limit {limit}, was {full}");
        assert!(memory_used_bytes(&conn).unwrap() <= limit);
        let kept = table_counts(&conn)[0];
        assert_eq!(&table_counts(&conn)[..2], &[kept; 2]);
        assert!(kept * 100 >= n * 2, "kept {kept} of {n}");
        assert_eq!(kept_dates(&conn), ((n - kept)..n).collect::<Vec<_>>());
        // Already within the limit: a second trim removes nothing.
        assert_eq!(memory_trim_to_bytes(&mut conn, limit, budget()).unwrap().removed, 0);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }


    /// Whatever a user types in the chat history search or a model asks memory, search never
    /// fails and every word is text: memory has no fields, so `from:` is a word too.
    #[test]
    fn memory_search_reads_any_query_text_as_text() {
        let (dir, mut conn) = temp_memory_db("query-text");
        let row = serde_json::json!({
            "memId": "turn:1", "role": "session",
            "content": "[USER]: from: alice@example.com, the café plan\n\n[AGENT]: R&D is 50% off the budget",
            "sessionId": "persistent_chat", "turnIndex": 0,
            "dateMs": chrono::Utc::now().timestamp_millis(),
        });
        let other = serde_json::json!({
            "memId": "turn:2", "role": "session",
            "content": "[USER]: 日本語 हिन्दी Привет\n\n[AGENT]: Greetings.",
            "sessionId": "persistent_chat", "turnIndex": 1,
            "dateMs": chrono::Utc::now().timestamp_millis(),
        });
        memory_index_batch(&mut conn, &[row, other], None).unwrap();
        let synonyms = SynonymLookup::new();
        let params = serde_json::json!({"ignoreDate": true});
        let found = |q: &str| -> usize {
            memory_search(&conn, q, &params, &synonyms, None)
                .unwrap_or_else(|e| panic!("memory search for {q:?} failed: {e:?}"))
                .len()
        };
        for q in ["50% off", "a/b", "#plan", "NOT plan", "(plan", "plan OR", "\"unclosed", "x^y", "subject:plan", "plan\u{0}", "\"a\u{0}b\""] {
            found(q);
        }
        for q in crate::fts::db::tests::random_queries(3000) {
            found(&q);
        }
        assert_eq!(found("plan\u{0}"), 1, "a NUL separates words");
        for q in ["日本語", "हिन्दी", "Привет"] {
            assert_eq!(found(q), 1, "{q}");
        }
        assert_eq!(found("from: alice"), 1, "from: is text in memory");
        assert_eq!(found("from:alice@example.com"), 1);
        assert_eq!(found("café"), 1, "non-ASCII word");
        assert_eq!(found("R&D"), 1);
        assert_eq!(found("50% off"), 1);
        // Capital AND, OR and NOT between two terms are operators; elsewhere dropped.
        assert_eq!(found("café OR greetings"), 2);
        assert_eq!(found("café AND greetings"), 0);
        assert_eq!(found("café NOT greetings"), 1);
        assert_eq!(found("NOT café"), 1);
        assert_eq!(found("greetings OR"), 1);
        // Any whitespace separates words: found apart, not as the phrase "plan café".
        assert_eq!(found("\"plan café\""), 0);
        for q in ["plan\tcafé", "plan\u{a0}café", "plan\u{3000}café"] {
            assert_eq!(found(q), 1, "{q:?}");
        }
        // A word with no letter or digit beside a word with synonyms (an AND join).
        assert_eq!(found("budget ?"), 1);
        assert_eq!(found("budget -- \"\""), 1);
        // Letters the tokenizer does not index (enclosed-letter symbols, a lone mark) too.
        for q in ["budget \u{24d0}", "budget \u{1f17f}\u{fe0f}", "\"\u{24d0}\" budget", "budget AND \u{24d0}", "budget \u{93e}"] {
            assert_eq!(found(q), 1, "{q:?}");
        }
        drop(conn);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A word with an inner apostrophe finds both spellings: the text it was written as
    /// (`o` + `brien`) and the joined word.
    #[test]
    fn memory_search_finds_words_with_apostrophes() {
        let (dir, mut conn) = temp_memory_db("apostrophe");
        let rows: Vec<_> = ["[USER]: lunch with O'Brien\n\n[AGENT]: Don't forget the receipts.",
            "[USER]: lunch with OBrien\n\n[AGENT]: Dont forget the receipts.",
            "[USER]: what is the team budget?\n\n[AGENT]: Notesheet from Jane Doe: roadmapping for the meeting.",
            "[USER]: plan \u{e000} launch\n\n[AGENT]: Noted.",
            "[USER]: plan launch\n\n[AGENT]: Noted.",
            "[USER]: Notesheet for the client\n\n[AGENT]: Noted.",
            "[USER]: notes for the customer\n\n[AGENT]: Noted.",
            "[USER]: Tommy sent the files\n\n[AGENT]: Noted.",
            "[USER]: Don took the bus\n\n[AGENT]: Noted.",
            "[USER]: lunch at noon\n\n[AGENT]: Noted.",
            "[USER]: L'\u{e9}tudiant arrives\n\n[AGENT]: Noted.",
            "[USER]: L\u{e9}tude draft\n\n[AGENT]: Noted."]
            .iter()
            .enumerate()
            .map(|(i, content)| serde_json::json!({
                "memId": format!("turn:{i}"), "role": "session", "content": content,
                "sessionId": "persistent_chat", "turnIndex": i,
                "dateMs": chrono::Utc::now().timestamp_millis(),
            }))
            .collect();
        memory_index_batch(&mut conn, &rows, None).unwrap();
        let synonyms = SynonymLookup::new();
        let params = serde_json::json!({"ignoreDate": true});
        let found = |q: &str| -> Vec<String> {
            let found = memory_search(&conn, q, &params, &synonyms, None)
                .unwrap_or_else(|e| panic!("memory search for {q:?} failed: {e:?}"));
            let mut ids: Vec<_> = found.iter().map(|r| r["memId"].as_str().unwrap_or_default().to_string()).collect();
            ids.sort();
            ids
        };
        // Never "Don took": a one-letter last part is not a prefix. A word beside it keeps its
        // prefix star, and a kept NOT excludes both spellings.
        for q in ["O'Brien", "O\u{2019}Brien", "don't forget", "Don't", "Don\u{2019}t", "don't forg", "forg don't"] {
            assert_eq!(found(q), ["turn:0", "turn:1"], "{q:?}");
        }
        // The marks that end a sentence are not part of its last word (#38).
        for q in ["don't forget!", "O'Brien.", "O'Brien,", "don't."] {
            assert_eq!(found(q), ["turn:0", "turn:1"], "{q:?}");
        }
        assert_eq!(found("lunch NOT don't"), ["turn:9"]);
        // A joined spelling of 4 bytes is a prefix, counted in bytes: "lét" finds "Létude".
        assert_eq!(found("l'\u{e9}t"), ["turn:10", "turn:11"]);
        // More capital NOTs than FTS5's expression depth allows (#22): the first ones exclude,
        // the rest are left out, and the query answers.
        let nots = |n: usize| (0..n).map(|k| format!(" NOT qz{k:03}")).collect::<String>();
        for n in [255, 256, 257, 300] {
            assert_eq!(found(&format!("don't NOT obrien{}", nots(n))), ["turn:0"], "{n} NOTs");
            assert_eq!(found(&format!("budget{}", nots(n))), found("budget"), "{n} NOTs");
        }
        // A possessive finds what it names; a word in a run without synonyms keeps its prefix
        // star (`notes` finds "Notesheet"), and so does one beside a possessive, which does not
        // expand; a private-use character is indexed and kept.
        for (q, want) in [("team's budget", "turn:2"), ("notes \"Jane Doe\" roadmapping budget", "turn:2"), ("plan \u{e000}", "turn:3"), ("client's notes", "turn:5"), ("Tom's", "turn:7"), ("Tom's.", "turn:7")] {
            let found = memory_search(&conn, q, &params, &synonyms, None)
                .unwrap_or_else(|e| panic!("memory search for {q:?} failed: {e:?}"));
            let ids: Vec<_> = found.iter().map(|r| r["memId"].as_str().unwrap_or_default()).collect();
            assert_eq!(ids, [want], "{q:?}");
        }
        drop(conn);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A possessive looks up its word with the `s`: `comment's` gets the synonyms of `comments`,
    /// in either apostrophe and either case.
    #[test]
    fn memory_search_possessive_of_a_plural_synonym_key_expands() {
        let (dir, mut conn) = temp_memory_db("possessive-synonyms");
        let rows: Vec<_> = ["[USER]: thoughts on the deck\n\n[AGENT]: My feedback on the slides.",
            "[USER]: lunch plans\n\n[AGENT]: Pizza on Friday."]
            .iter()
            .enumerate()
            .map(|(i, content)| serde_json::json!({
                "memId": format!("turn:{i}"), "role": "session", "content": content,
                "sessionId": "persistent_chat", "turnIndex": i,
                "dateMs": chrono::Utc::now().timestamp_millis(),
            }))
            .collect();
        memory_index_batch(&mut conn, &rows, None).unwrap();
        let params = serde_json::json!({"ignoreDate": true});
        for q in ["comment's", "COMMENT'S", "comment\u{2019}s", "COMMENT\u{2019}S"] {
            let found = memory_search(&conn, q, &params, &SynonymLookup::new(), None)
                .unwrap_or_else(|e| panic!("memory search for {q:?} failed: {e:?}"));
            let ids: Vec<_> = found.iter().map(|r| r["memId"].as_str().unwrap_or_default()).collect();
            assert_eq!(ids, ["turn:0"], "{q:?}");
        }
        drop(conn);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Indexes one text-only exchange dated `i`, as one memory write does.
    fn add_text(conn: &mut Connection, i: usize) {
        let row = serde_json::json!({
            "memId": format!("turn:{i}"), "role": "session",
            "content": format!("[USER]: question {i}\n\n[AGENT]: answer {i} about the launch"),
            "sessionId": "persistent_chat", "turnIndex": 0, "dateMs": i as i64,
        });
        memory_index_batch(conn, &[row], None).unwrap();
    }

    /// Where a full merge takes longer than one call's budget, each call cut
    /// short and each followed by a memory write (as `memoryIndexBatch` writes
    /// before it trims), the calls still continue the merge and go on removing
    /// the oldest rows; restarting the merge at every write would remove none.
    #[test]
    fn test_trims_cut_short_while_merging_keep_removing_the_oldest_across_writes() {
        let (dir, mut conn) = temp_memory_db("merge-across-writes");
        let (batches, per_batch) = (10, 200);
        let n = batches * per_batch;
        fill_text_only(&mut conn, batches, per_batch, 400);
        let limit = memory_used_bytes(&conn).unwrap() / 20;

        let (mut removed, mut cut_short_merging) = (0, 0);
        for round in 0..30 {
            let trim = trim_until(&mut conn, limit, &mut out_of_time_after(4)).unwrap();
            if trim.removed == 0 && !trim.within_limit {
                cut_short_merging += 1;
            }
            removed += trim.removed;
            add_text(&mut conn, n + round);
        }
        // The budget really did cut merges short, and rows still went.
        assert!(cut_short_merging > 0);
        assert!(removed > 0, "no row removed in 30 calls");
        let kept = table_counts(&conn)[0];
        assert_eq!(&table_counts(&conn)[..2], &[kept; 2]);
        let newest = (n + 29) as i64;
        assert_eq!(kept_dates(&conn), ((newest + 1 - kept)..=newest).collect::<Vec<_>>());
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Out of time while merging, a call stops there, with the merge unfinished:
    /// one call never runs a whole merge past its budget.
    #[test]
    fn test_trim_out_of_time_while_merging_stops_with_the_merge_unfinished() {
        let (dir, mut conn) = temp_memory_db("merge-budget");
        fill_text_only(&mut conn, 10, 200, 400);
        let limit = memory_used_bytes(&conn).unwrap() / 20;
        // A merge in progress, as one a call cut short leaves.
        assert!(merge_memory_fts_step(&conn, -config::memory::TRIM_MERGE_STEP_PAGES).unwrap());

        let trim = trim_until(&mut conn, limit, &mut out_of_time_after(1)).unwrap();

        assert_eq!(trim.removed, 0);
        assert!(!trim.within_limit);
        assert!(merge_memory_fts_step(&conn, config::memory::TRIM_MERGE_STEP_PAGES).unwrap(), "the merge was finished past the budget");
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A trim aims below the limit, so the writes right after it don't each
    /// trim again: memory can grow by a few percent of the limit first.
    #[test]
    fn test_the_writes_just_after_a_trim_remove_nothing() {
        let (dir, mut conn) = temp_memory_db("aim");
        let n = 2000;
        fill_text_only(&mut conn, 10, n / 10, 400);
        let limit = memory_used_bytes(&conn).unwrap() / 2;
        assert!(memory_trim_to_bytes(&mut conn, limit, budget()).unwrap().within_limit);
        let kept = table_counts(&conn)[0];
        let grown_to = memory_used_bytes(&conn).unwrap() + limit * 3 / 100;

        let mut i = n;
        while memory_used_bytes(&conn).unwrap() < grown_to {
            let words: Vec<String> = (0..400).map(|k| format!("x{i}y{k}")).collect();
            let row = serde_json::json!({
                "memId": format!("turn:{i}"), "role": "session",
                "content": format!("[USER]: question {i}\n\n[AGENT]: {}", words.join(" ")),
                "sessionId": "persistent_chat", "turnIndex": 0, "dateMs": i as i64,
            });
            memory_index_batch(&mut conn, &[row], None).unwrap();
            let trim = memory_trim_to_bytes(&mut conn, limit, budget()).unwrap();
            assert_eq!((trim.removed, trim.within_limit), (0, true), "after exchange {i}");
            i += 1;
        }
        assert_eq!(table_counts(&conn)[0], kept + (i - n) as i64);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Keeps exchange `i` (dated `i`) with its vector row, as one index call.
    fn add(conn: &mut Connection, i: usize) {
        let row = serde_json::json!({
            "memId": format!("turn:{i}"), "role": "session",
            "content": format!("[USER]: question {i}\n\n[AGENT]: {}", "planning notes for the quarterly review meeting ".repeat(20)),
            "sessionId": "persistent_chat", "turnIndex": 0, "dateMs": i as i64,
        });
        memory_index_batch(conn, &[row], None).unwrap();
        let id: i64 = conn.query_row("SELECT max(rowid) FROM memory_ids", [], |r| r.get(0)).unwrap();
        let blob = crate::fts::db::f32_vec_to_blob(&vec![0.5f32; config::embedding::EMBEDDING_DIMS]);
        conn.execute("INSERT INTO memory_vec (rowid, embedding) VALUES (?1, ?2)", params![id, blob]).unwrap();
    }

    /// At the limit, as each new exchange is kept and trimmed for, only the
    /// oldest go and memory stays near the limit, never emptied. The vector
    /// index frees its space a chunk at a time (sqlite-vec's 1,024 rows) and
    /// adds only to its newest chunk, so exchanges kept in date order empty
    /// the oldest chunk first: a trim removes at most a chunk's worth more
    /// than the text alone would need.
    #[test]
    fn test_at_the_limit_each_new_exchange_removes_only_the_oldest() {
        const CHUNK_ROWS: i64 = 1_024;
        let (dir, mut conn) = temp_memory_db("steady");
        let n = 3000;
        fill(&mut conn, n, |i| i as i64);
        let limit = memory_used_bytes(&conn).unwrap() * 9 / 10;
        assert!(memory_trim_to_bytes(&mut conn, limit, budget()).unwrap().within_limit);
        let fitted = table_counts(&conn)[0];
        let mut fewest = fitted;

        for i in n..n + CHUNK_ROWS as usize + 200 {
            add(&mut conn, i);
            let trim = memory_trim_to_bytes(&mut conn, limit, budget()).unwrap();
            assert!(trim.within_limit, "{trim:?} after exchange {i}");
            let kept = table_counts(&conn)[0];
            assert_eq!(table_counts(&conn), [kept; 4]);
            // The newest `kept`, the new one among them.
            assert_eq!(kept_dates(&conn), ((i as i64 + 1 - kept)..=i as i64).collect::<Vec<_>>());
            fewest = fewest.min(kept);
        }
        assert!(fewest >= fitted - CHUNK_ROWS, "kept as few as {fewest}; {fitted} fitted the limit");
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Keeps `count` text-only rows of about `words` words each, dated
    /// `first..first + count`, in one index call.
    fn add_sized(conn: &mut Connection, first: usize, count: usize, words: usize) {
        let rows: Vec<Value> = (first..first + count)
            .map(|i| {
                let text: Vec<String> = (0..words).map(|k| format!("w{}", (i * 7919 + k * 104_729) % 50_000)).collect();
                serde_json::json!({
                    "memId": format!("turn:{i}"), "role": "session",
                    "content": format!("[USER]: question {i}\n\n[AGENT]: {}", text.join(" ")),
                    "sessionId": "persistent_chat", "turnIndex": 0, "dateMs": i as i64,
                })
            })
            .collect();
        memory_index_batch(conn, &rows, None).unwrap();
    }

    /// Memory where the oldest rows are much larger than the newer ones, as
    /// whole-session rows written before per-exchange rows are: 300 rows of
    /// about 6,000 words, then 3,000 of about 60. Answers the number of rows.
    fn fill_large_then_small(conn: &mut Connection) -> usize {
        for b in 0..3 {
            add_sized(conn, b * 100, 100, 6_000);
        }
        for b in 0..3 {
            add_sized(conn, 300 + b * 1_000, 1_000, 60);
        }
        merge_all(conn);
        3_300
    }

    /// The trim removes only as many of the oldest rows as the limit needs,
    /// even when they are far larger than the rest: memory lands near its aim
    /// below the limit, and every newer row that fits is kept.
    #[test]
    fn test_trim_keeps_every_newer_row_that_fits_when_the_oldest_are_largest() {
        let (dir, mut conn) = temp_memory_db("skew");
        let n = fill_large_then_small(&mut conn) as i64;
        let limit = memory_used_bytes(&conn).unwrap() * 8 / 10;

        let trim = memory_trim_to_bytes(&mut conn, limit, budget()).unwrap();

        assert!(trim.within_limit, "{trim:?}");
        let used = memory_used_bytes(&conn).unwrap();
        assert!(used <= limit);
        assert!(used * 100 >= limit * 85, "used {used} of the limit {limit} after removing {}", trim.removed);
        let kept = table_counts(&conn)[0];
        assert_eq!(kept_dates(&conn), ((n - kept)..n).collect::<Vec<_>>());
        // Only large rows went: all 3,000 newer small ones are kept.
        assert!(kept >= 3_000, "kept {kept}, removed {}", trim.removed);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// At the limit with the oldest rows largest, one new exchange removes
    /// about one old row, not a share of every row.
    #[test]
    fn test_at_the_limit_a_new_exchange_removes_only_what_it_needs_when_the_oldest_are_largest() {
        let (dir, mut conn) = temp_memory_db("skew-steady");
        let n = fill_large_then_small(&mut conn);
        let limit = memory_used_bytes(&conn).unwrap() * 99 / 100;
        add_sized(&mut conn, n, 1, 60);
        let used_before = memory_used_bytes(&conn).unwrap();
        assert!(used_before > limit);

        let trim = memory_trim_to_bytes(&mut conn, limit, budget()).unwrap();

        assert!(trim.within_limit, "{trim:?}");
        let used = memory_used_bytes(&conn).unwrap();
        assert!(used * 100 >= limit * 90, "used {used} of the limit {limit} after removing {}", trim.removed);
        let kept = table_counts(&conn)[0];
        assert_eq!(kept_dates(&conn), ((n as i64 + 1 - kept)..=n as i64).collect::<Vec<_>>());
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// 2,000 text-only exchanges of about 400 words, in ten index calls,
    /// merged. Answers the used size.
    fn fill_merged_text_only(conn: &mut Connection) -> i64 {
        fill_text_only(conn, 10, 200, 400);
        merge_all(conn);
        memory_used_bytes(conn).unwrap()
    }

    /// A trim that needs several passes reclaims the space of each pass's
    /// removed rows before sizing the next, so memory lands near its aim
    /// below the limit rather than far under it.
    #[test]
    fn test_a_trim_of_several_passes_lands_near_its_aim() {
        let (dir, mut conn) = temp_memory_db("passes");
        let full = fill_merged_text_only(&mut conn);
        let limit = full / 2;

        let trim = memory_trim_to_bytes(&mut conn, limit, budget()).unwrap();

        assert!(trim.within_limit, "{trim:?}");
        merge_all(&conn);
        let used = memory_used_bytes(&conn).unwrap();
        assert!(used <= limit);
        assert!(used * 100 >= limit * 85, "used {used} of the limit {limit} after removing {}", trim.removed);
        let kept = table_counts(&conn)[0];
        assert!(kept >= 900, "kept {kept} of 2000");
        assert_eq!(kept_dates(&conn), ((2_000 - kept)..2_000).collect::<Vec<_>>());
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Rows removed by id free their space before a later trim measures it:
    /// the trim removes only what the rows still kept need, as many as if
    /// the removed rows had never been written.
    #[test]
    fn test_a_trim_after_rows_were_removed_removes_only_what_the_limit_needs() {
        let (dir, mut conn) = temp_memory_db("removed-then-trim");
        let full = fill_merged_text_only(&mut conn);
        let oldest: Vec<Value> = (0..1_000).map(|i| Value::from(format!("turn:{i}"))).collect();
        assert_eq!(memory_remove_batch(&mut conn, &oldest).unwrap(), 1_000);

        let trim = memory_trim_to_bytes(&mut conn, full / 2, budget()).unwrap();

        assert!(trim.within_limit, "{trim:?}");
        let kept = table_counts(&conn)[0];
        assert!(kept >= 900, "kept {kept} of the 1000 left, removed {}", trim.removed);
        assert_eq!(kept_dates(&conn), ((2_000 - kept)..2_000).collect::<Vec<_>>());
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The trim removes only as many of the oldest rows as the limit needs
    /// when they are small next to their fixed cost and the newest are large.
    #[test]
    fn test_trim_keeps_every_newer_row_that_fits_when_the_oldest_are_smallest() {
        let (dir, mut conn) = temp_memory_db("skew-small");
        for b in 0..10 {
            add_sized(&mut conn, b * 1_000, 1_000, 20);
        }
        for b in 0..3 {
            add_sized(&mut conn, 10_000 + b * 100, 100, 6_000);
        }
        merge_all(&conn);
        let n = 10_300;
        let limit = memory_used_bytes(&conn).unwrap() * 9 / 10;

        let trim = memory_trim_to_bytes(&mut conn, limit, budget()).unwrap();

        assert!(trim.within_limit, "{trim:?}");
        let kept = table_counts(&conn)[0];
        assert_eq!(kept_dates(&conn), ((n - kept)..n).collect::<Vec<_>>());
        assert!(kept >= 4_000, "kept {kept}, removed {}", trim.removed);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A trim with no time left removes nothing and says it is over the
    /// limit; given time, the same trim finishes. The wall clock is what
    /// bounds a request, not only the size of the work.
    #[test]
    fn test_a_trim_with_no_time_left_removes_nothing() {
        let (dir, mut conn) = temp_memory_db("no-time");
        fill_text_only(&mut conn, 3, 100, 50);
        merge_all(&conn);
        let limit = memory_used_bytes(&conn).unwrap() / 2;

        let none = memory_trim_to_bytes(&mut conn, limit, std::time::Duration::ZERO).unwrap();

        assert!(!none.within_limit, "{none:?}");
        assert_eq!(none.removed, 0);
        assert_eq!(&table_counts(&conn)[..2], &[300; 2]);
        let given_time = memory_trim_to_bytes(&mut conn, limit, budget()).unwrap();
        assert!(given_time.within_limit && given_time.removed > 0, "{given_time:?}");
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Rows with the same date go in the order they were written.
    #[test]
    fn test_trim_removes_rows_of_the_same_date_first_written_first() {
        let (dir, mut conn) = temp_memory_db("same-date");
        let rows: Vec<Value> = (0..40)
            .map(|i| serde_json::json!({
                "memId": format!("turn:{i}"), "role": "session",
                "content": format!("[USER]: question {i}\n\n[AGENT]: {}", "notes for the launch review ".repeat(40)),
                "sessionId": "persistent_chat", "turnIndex": 0, "dateMs": 5,
            }))
            .collect();
        memory_index_batch(&mut conn, &rows, None).unwrap();
        merge_all(&conn);
        let limit = memory_used_bytes(&conn).unwrap() - 1;

        let trim = memory_trim_to_bytes(&mut conn, limit, budget()).unwrap();

        assert!(trim.within_limit && trim.removed > 0, "{trim:?}");
        let kept: Vec<String> = conn
            .prepare("SELECT memId FROM memory_ids ORDER BY rowid").unwrap()
            .query_map([], |r| r.get(0)).unwrap()
            .collect::<Result<_, _>>().unwrap();
        let expected: Vec<String> = (trim.removed..40).map(|i| format!("turn:{i}")).collect();
        assert_eq!(kept, expected);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    fn pragma(conn: &Connection, name: &str) -> i64 {
        conn.query_row(&format!("PRAGMA {name}"), [], |r| r.get(0)).unwrap()
    }

    /// The memory's files on disk: the database and its log.
    fn files_size(dir: &Path) -> u64 {
        ["memory.db", "memory.db-wal"].iter().map(|f| std::fs::metadata(dir.join(f)).map(|m| m.len()).unwrap_or(0)).sum()
    }

    /// Compacts as the idle writer does, a step at a time, and answers how many steps did work.
    fn compact_until_done(conn: &Connection) -> usize {
        let mut steps = 0;
        while compact_memory_step(conn, steps > 0).unwrap() {
            steps += 1;
            assert!(steps < 1000, "compaction must finish");
        }
        steps
    }

    /// Every ordinary table's rows, each with its real rowid (`_rowid_`, which a column named
    /// rowid, as in sqlite-vec's vector chunks, does not hide).
    pub(crate) fn every_row(conn: &Connection) -> Vec<(String, Vec<String>)> {
        let tables: Vec<(String, String)> = conn
            .prepare("SELECT name, sql FROM sqlite_master WHERE type = 'table' AND sql NOT LIKE 'CREATE VIRTUAL%' ORDER BY name").unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap()
            .collect::<Result<_, _>>().unwrap();
        tables.into_iter().map(|(table, sql)| {
            let select = if sql.contains("WITHOUT ROWID") {
                format!(r#"SELECT * FROM "{table}""#)
            } else {
                format!(r#"SELECT _rowid_, * FROM "{table}" ORDER BY _rowid_"#)
            };
            let mut stmt = conn.prepare(&select).unwrap();
            let columns = stmt.column_count();
            let rows = stmt
                .query_map([], |r| Ok((0..columns).map(|i| format!("{:?}", r.get_ref(i).unwrap())).collect::<Vec<_>>().join("|"))).unwrap()
                .collect::<Result<_, _>>().unwrap();
            (table, rows)
        }).collect()
    }

    /// What a search finds, by meaning and by word, each match named by its memId.
    fn found(conn: &Connection, query: &[f32]) -> (Vec<(String, String)>, Vec<String>) {
        let blob = crate::fts::db::f32_vec_to_blob(query);
        let by_meaning = conn
            .prepare("SELECT i.memId, v.distance FROM memory_vec v JOIN memory_ids i ON i.rowid = v.rowid WHERE v.embedding MATCH ?1 AND k = 25 ORDER BY v.distance").unwrap()
            .query_map(params![blob], |r| Ok((r.get(0)?, format!("{:.6}", r.get::<_, f64>(1)?)))).unwrap()
            .collect::<Result<_, _>>().unwrap();
        let by_word = conn
            .prepare("SELECT i.memId FROM memory_fts f JOIN memory_ids i ON i.rowid = f.rowid WHERE memory_fts MATCH 'question' ORDER BY i.memId").unwrap()
            .query_map([], |r| r.get(0)).unwrap()
            .collect::<Result<_, _>>().unwrap();
        (by_meaning, by_word)
    }

    /// `n` exchanges, each with its own vector, then every third removed so the rowids have gaps.
    pub(crate) fn fill_distinct_with_gaps(conn: &mut Connection, n: usize) {
        let filler = "planning notes for the quarterly review meeting ".repeat(20);
        let rows: Vec<Value> = (0..n)
            .map(|i| serde_json::json!({
                "memId": format!("turn:{i}"), "role": "session",
                "content": format!("[USER]: question {i}\n\n[AGENT]: {filler}"),
                "sessionId": "persistent_chat", "turnIndex": 0, "dateMs": i as i64,
            }))
            .collect();
        memory_index_batch(conn, &rows, None).unwrap();
        let ids: Vec<i64> = conn
            .prepare("SELECT rowid FROM memory_ids ORDER BY rowid").unwrap()
            .query_map([], |r| r.get(0)).unwrap()
            .collect::<Result<_, _>>().unwrap();
        for (i, id) in ids.into_iter().enumerate() {
            let vector: Vec<f32> = (0..config::embedding::EMBEDDING_DIMS).map(|j| ((i * 7 + j * 3) % 29) as f32 + 1.0).collect();
            conn.execute("INSERT INTO memory_vec (rowid, embedding) VALUES (?1, ?2)", params![id, crate::fts::db::f32_vec_to_blob(&vector)]).unwrap();
        }
        let every_third: Vec<Value> = (0..n).step_by(3).map(|i| serde_json::json!(format!("turn:{i}"))).collect();
        memory_remove_batch(conn, &every_third).unwrap();
    }

    #[test]
    fn test_a_new_memory_can_give_space_back_and_every_open_sets_the_log_bounds() {
        let (dir, conn) = temp_memory_db("pragmas");
        assert_eq!(pragma(&conn, "auto_vacuum"), 2, "a new memory frees pages a step at a time");
        drop(conn);
        // An existing memory's open, which once kept SQLite's defaults.
        let (_path, conn) = open_or_create_memory_db(&dir).unwrap();
        assert_eq!(pragma(&conn, "journal_size_limit"), config::memory::JOURNAL_SIZE_LIMIT_BYTES);
        assert_eq!(pragma(&conn, "wal_autocheckpoint"), config::memory::WAL_AUTOCHECKPOINT_PAGES);
        assert_eq!(pragma(&conn, "busy_timeout"), config::sqlite::PRAGMA_BUSY_TIMEOUT_MS as i64);
        assert_eq!(pragma(&conn, "synchronous"), 1, "NORMAL");
        assert_eq!(pragma(&conn, "temp_store"), 2, "MEMORY");
        // memoryClear's rebuild, and the writer's reopen after a failed clear, make a new memory the same way.
        let (conn, deleted) = memory_clear_rebuild_standalone(&memory_db_path(&dir), conn).unwrap();
        deleted.unwrap();
        assert_eq!(pragma(&conn, "auto_vacuum"), 2, "a cleared memory frees pages a step at a time");
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
        std::fs::create_dir_all(&dir).unwrap();
        let conn = open_memory_writer_connection(&memory_db_path(&dir)).unwrap();
        assert_eq!(pragma(&conn, "auto_vacuum"), 2);
        assert_eq!(pragma(&conn, "journal_size_limit"), config::memory::JOURNAL_SIZE_LIMIT_BYTES);
        assert_eq!(pragma(&conn, "wal_autocheckpoint"), config::memory::WAL_AUTOCHECKPOINT_PAGES);
        // The reader maps none of the file once it has read: a mapping would stop the file from
        // shrinking on Windows (see open_read_only_memory_connection).
        let reader = open_read_only_memory_connection(&memory_db_path(&dir)).unwrap();
        assert_eq!(reader.query_row("SELECT COUNT(*) FROM memory_meta", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
        assert_eq!(pragma(&reader, "mmap_size"), 0);
        drop(reader);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_idle_compaction_gives_a_trimmed_memory_back_to_the_disk_in_bounded_steps() {
        let (dir, mut conn) = temp_memory_db("compact");
        fill(&mut conn, 6000, |i| i as i64);
        let limit = memory_used_bytes(&conn).unwrap() / 2;
        assert!(memory_trim_to_bytes(&mut conn, limit, budget()).unwrap().within_limit);
        let kept = rowids(&conn, "memory_meta");
        let free = pragma(&conn, "freelist_count");
        assert!(free * 100 >= pragma(&conn, "page_count") * config::memory::COMPACT_MIN_FREE_PERCENT, "the trim must leave space to give back");
        assert!(free > config::memory::COMPACT_STEP_PAGES, "{free} free pages: too few for two steps");
        let peak = files_size(&dir);
        assert_eq!(pragma(&conn, "auto_vacuum"), 2);

        // One step frees its share of pages, no more (the request waiting is served after it).
        assert!(compact_memory_step(&conn, false).unwrap());
        assert_eq!(pragma(&conn, "freelist_count"), free - config::memory::COMPACT_STEP_PAGES);
        let mut steps = 1;
        while compact_memory_step(&conn, true).unwrap() {
            steps += 1;
            assert!(steps < 1000, "compaction must finish");
        }

        assert_eq!(steps as i64, (free + config::memory::COMPACT_STEP_PAGES - 1) / config::memory::COMPACT_STEP_PAGES);
        assert_eq!(pragma(&conn, "freelist_count"), 0);
        let page_size = pragma(&conn, "page_size") as u64;
        let db_len = std::fs::metadata(dir.join("memory.db")).unwrap().len();
        assert_eq!(db_len, pragma(&conn, "page_count") as u64 * page_size, "the file holds only the pages in use");
        assert_eq!(std::fs::metadata(dir.join("memory.db-wal")).map(|m| m.len()).unwrap_or(0), 0, "the log is cut");
        assert!(files_size(&dir) <= peak - free as u64 * page_size, "freed pages go back: {} of {peak}", files_size(&dir));
        assert_tables_hold(&conn, &kept);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_idle_compaction_leaves_a_few_free_pages_for_the_next_writes() {
        let (dir, mut conn) = temp_memory_db("compact-few");
        fill(&mut conn, 3000, |i| i as i64);
        let few: Vec<Value> = (0..30).map(|i| serde_json::json!(format!("turn:{i}"))).collect();
        memory_remove_batch(&mut conn, &few).unwrap();
        let (free, pages) = (pragma(&conn, "freelist_count"), pragma(&conn, "page_count"));
        assert!(free > 0 && free * 100 < pages * config::memory::COMPACT_MIN_FREE_PERCENT, "{free} free of {pages}");

        assert!(!compact_memory_step(&conn, false).unwrap());

        assert_eq!((pragma(&conn, "freelist_count"), pragma(&conn, "page_count")), (free, pages));
        // Started by a larger share, it goes on until none is free.
        assert!(compact_memory_step(&conn, true).unwrap());
        assert_eq!(pragma(&conn, "freelist_count"), 0);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_idle_compaction_converts_an_older_memory_once_keeping_every_row_and_rowid() {
        let dir = std::env::temp_dir().join(format!("tabmail-memory-trim-convert-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // A memory from before #11: auto_vacuum NONE, fixed by its first table.
        let older = Connection::open(memory_db_path(&dir)).unwrap();
        older.execute_batch("PRAGMA auto_vacuum = NONE; CREATE TABLE fixes_the_mode (a); DROP TABLE fixes_the_mode;").unwrap();
        drop(older);
        register_vec();
        let (_path, mut conn) = open_or_create_memory_db(&dir).unwrap();
        assert_eq!(pragma(&conn, "auto_vacuum"), 0, "the fixture is an older memory");
        fill_distinct_with_gaps(&mut conn, 3000);
        let limit = memory_used_bytes(&conn).unwrap() / 2;
        assert!(memory_trim_to_bytes(&mut conn, limit, budget()).unwrap().within_limit);
        let free = pragma(&conn, "freelist_count");
        assert!(free * 100 >= pragma(&conn, "page_count") * config::memory::COMPACT_MIN_FREE_PERCENT);
        let rows = every_row(&conn);
        let query: Vec<f32> = (0..config::embedding::EMBEDDING_DIMS).map(|j| ((j * 5) % 17) as f32 + 1.0).collect();
        let results = found(&conn, &query);
        assert!(!results.0.is_empty() && !results.1.is_empty());
        let peak = files_size(&dir);

        assert_eq!(compact_until_done(&conn), 1, "one VACUUM converts it");

        assert_eq!(pragma(&conn, "auto_vacuum"), 2, "later trims free a step at a time");
        assert_eq!(pragma(&conn, "temp_store"), 2, "MEMORY again after the VACUUM");
        assert_eq!(pragma(&conn, "freelist_count"), 0);
        assert!(files_size(&dir) <= peak - free as u64 * pragma(&conn, "page_size") as u64);
        // Every row of every table, the vector chunks too, with the rowids that join them.
        assert!(every_row(&conn) == rows, "VACUUM changed a row or a rowid");
        assert_eq!(found(&conn, &query), results);
        drop(conn);
        let (_path, conn) = open_or_create_memory_db(&dir).unwrap();
        assert!(every_row(&conn) == rows);
        assert_eq!(found(&conn, &query), results);
        // A later start has nothing to give back (the FTS5 probe's dropped table leaves a few pages).
        assert!(!compact_memory_step(&conn, false).unwrap());
        assert_eq!(pragma(&conn, "auto_vacuum"), 2);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The memory's log on disk. The bound #11 asks for is a log of a few MB, not one that keeps
    /// its peak (it was free to reach about 800 MB): stated here, not taken from the config.
    const WAL_CEILING_BYTES: u64 = 16 * 1024 * 1024;

    fn wal_size(dir: &Path) -> u64 {
        std::fs::metadata(dir.join("memory.db-wal")).map(|m| m.len()).unwrap_or(0)
    }

    #[test]
    fn test_the_log_comes_back_down_after_one_large_write() {
        let (dir, mut conn) = temp_memory_db("wal-peak");
        // One transaction grows the log past any limit while it is open.
        add_sized(&mut conn, 0, 3000, 600);
        assert!(wal_size(&dir) > 2 * WAL_CEILING_BYTES, "the fixture must grow the log: {}", wal_size(&dir));

        // The next write starts the log again, cut back to its limit.
        add_sized(&mut conn, 3000, 1, 600);

        assert!(wal_size(&dir) <= WAL_CEILING_BYTES, "the log kept {} bytes", wal_size(&dir));
        assert_eq!(table_counts(&conn)[0], 3001);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_small_writes_keep_the_log_small() {
        let (dir, mut conn) = temp_memory_db("wal-small");
        let mut largest = 0;
        for batch in 0..60 {
            add_sized(&mut conn, batch * 50, 50, 600);
            largest = largest.max(wal_size(&dir));
        }
        let written = std::fs::metadata(dir.join("memory.db")).unwrap().len() + wal_size(&dir);
        assert!(written > 2 * WAL_CEILING_BYTES, "the fixture must write more than the bound: {written}");
        assert!(largest <= WAL_CEILING_BYTES, "the log reached {largest} bytes");
        assert_eq!(table_counts(&conn)[0], 3000);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// An older (auto_vacuum NONE) memory filled with `n` exchanges, then trimmed to half its size.
    fn older_trimmed_memory(name: &str, n: usize) -> (PathBuf, Connection) {
        let dir = std::env::temp_dir().join(format!("tabmail-memory-trim-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // A memory from before #11: auto_vacuum NONE, fixed by its first table.
        let older = Connection::open(memory_db_path(&dir)).unwrap();
        older.execute_batch("PRAGMA auto_vacuum = NONE; CREATE TABLE fixes_the_mode (a); DROP TABLE fixes_the_mode;").unwrap();
        drop(older);
        register_vec();
        let (_path, mut conn) = open_or_create_memory_db(&dir).unwrap();
        assert_eq!(pragma(&conn, "auto_vacuum"), 0);
        fill(&mut conn, n, |i| i as i64);
        let limit = memory_used_bytes(&conn).unwrap() / 2;
        assert!(memory_trim_to_bytes(&mut conn, limit, budget()).unwrap().within_limit);
        (dir, conn)
    }

    #[test]
    fn test_a_conversion_that_fails_keeps_every_row_and_the_next_start_converts() {
        let (dir, conn) = older_trimmed_memory("convert-fails", 3000);
        let rows = every_row(&conn);
        let free = pragma(&conn, "freelist_count");
        // The VACUUM cannot write (as on a full or failing disk).
        let read_only = Connection::open_with_flags(memory_db_path(&dir), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();

        assert!(compact_memory_step(&read_only, false).is_err(), "a failed conversion is an error, not done");

        assert_eq!(pragma(&read_only, "temp_store"), 2, "MEMORY again after a failed VACUUM");
        drop(read_only);
        assert!(every_row(&conn) == rows, "a failed conversion changed a row");
        assert_eq!((pragma(&conn, "auto_vacuum"), pragma(&conn, "freelist_count")), (0, free));
        // The next start's writer converts it.
        assert_eq!(compact_until_done(&conn), 1);
        assert_eq!(pragma(&conn, "auto_vacuum"), 2);
        assert!(every_row(&conn) == rows);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A VACUUM's copy goes to disk, so the conversion's memory does not grow with the memory kept.
    /// SQLite's heap high-water mark counts every connection in the process, so the measure runs
    /// alone in a process of its own (`conversion_memory_measure`).
    #[test]
    fn test_a_conversion_copies_to_disk_not_to_memory() {
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "fts::memory_db::tests::conversion_memory_measure", "--ignored", "--test-threads=1", "--nocapture"])
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success() && stdout.contains("1 passed"), "{stdout}{}", String::from_utf8_lossy(&out.stderr));
    }

    #[test]
    #[ignore = "run alone in its own process by test_a_conversion_copies_to_disk_not_to_memory"]
    fn conversion_memory_measure() {
        let (dir, conn) = older_trimmed_memory("convert-memory", 6000);
        let kept = memory_used_bytes(&conn).unwrap();
        // A small cache, so pages held for the copy show against the memory kept.
        conn.execute_batch("PRAGMA cache_size = -1024;").unwrap();
        let used = unsafe { rusqlite::ffi::sqlite3_memory_used() };
        unsafe { rusqlite::ffi::sqlite3_memory_highwater(1) };

        assert_eq!(compact_until_done(&conn), 1);

        let peak = unsafe { rusqlite::ffi::sqlite3_memory_highwater(0) } - used;
        println!("conversion: kept {kept} bytes, SQLite heap peak {peak} bytes over the start");
        assert!(peak < kept / 3, "the VACUUM held {peak} bytes for {kept} kept");
        assert_eq!(pragma(&conn, "auto_vacuum"), 2);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_trim_within_limit_removes_nothing() {
        let (dir, mut conn) = temp_memory_db("noop");
        fill(&mut conn, 50, |i| i as i64);
        let used = memory_used_bytes(&conn).unwrap();
        let trim = memory_trim_to_bytes(&mut conn, used, budget()).unwrap();
        assert_eq!(trim, MemoryTrimResult { removed: 0, used_bytes: used, within_limit: true });
        assert_eq!(table_counts(&conn), [50; 4]);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_trim_below_the_empty_schema_removes_everything_and_reports_over_limit() {
        let (dir, mut conn) = temp_memory_db("tiny");
        fill(&mut conn, 20, |i| i as i64);
        let trim = memory_trim_to_bytes(&mut conn, 1, budget()).unwrap();
        assert!(!trim.within_limit);
        assert_eq!(trim.removed, 20);
        assert_eq!(table_counts(&conn), [0; 4]);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_memory_fts_tokenizer_rebuild_in_place() {
        // Existing memory.db with the OLD tokenchars tokenizer must be
        // rebuilt in place (rowid preserved, parts matchable) — NO schema
        // version involvement (ADR-024).
        let mut conn = Connection::open_in_memory().unwrap();
        let old_tokenize = "porter unicode61 remove_diacritics 2 tokenchars '-_.@'";
        conn.execute_batch(&format!(
            r#"CREATE VIRTUAL TABLE memory_fts USING fts5(
                memId, role, content, sessionId,
                tokenize = "{old_tokenize}", prefix = '2 3 4')"#
        )).unwrap();
        conn.execute(
            "INSERT INTO memory_fts(rowid, memId, role, content, sessionId)
             VALUES (3, 'chat:s1:0', 'user', 'ask billing-alerts@domain.com about the invoice', 's1')",
            [],
        ).unwrap();

        // Old tokenizer: part query cannot match the glued address token
        let n: i64 = conn.query_row(
            "SELECT count(*) FROM memory_fts WHERE memory_fts MATCH 'billing'",
            [], |r| r.get(0),
        ).unwrap();
        assert_eq!(n, 0, "precondition: glued token must not part-match");

        rebuild_memory_fts_if_stale_tokenizer(&mut conn).unwrap();

        let sql: String = conn.query_row(
            "SELECT sql FROM sqlite_master WHERE name='memory_fts'",
            [], |r| r.get(0),
        ).unwrap();
        assert!(!sql.contains("tokenchars"), "rebuilt memory_fts still has tokenchars: {sql}");

        let (rowid, content): (i64, String) = conn.query_row(
            "SELECT rowid, content FROM memory_fts WHERE memory_fts MATCH 'billing'",
            [], |r| Ok((r.get(0)?, r.get(1)?)),
        ).unwrap();
        assert_eq!(rowid, 3, "rowid must be preserved");
        assert!(content.contains("invoice"), "content must survive rebuild");

        // Idempotent: second run no-ops
        rebuild_memory_fts_if_stale_tokenizer(&mut conn).unwrap();
        let n: i64 = conn.query_row(
            "SELECT count(*) FROM memory_fts WHERE memory_fts MATCH 'billing'",
            [], |r| r.get(0),
        ).unwrap();
        assert_eq!(n, 1);
    }

    /// A listing (no query) gives the newest entries within the dates asked, newest first, at most
    /// `limit` of them, each whole; both bounds include their millisecond and `ignoreDate` wins.
    #[test]
    fn memory_listing_gives_the_newest_within_the_dates_each_whole() {
        let (dir, mut conn) = temp_memory_db("listing");
        let base = chrono::Utc::now().timestamp_millis() - 100_000;
        // Kept out of date order, so an order the table happens to hold shows.
        let order = [4, 9, 0, 7, 2, 5, 8, 1, 6, 3];
        let rows: Vec<Value> = order
            .iter()
            .map(|&i| serde_json::json!({
                "memId": format!("turn:{i}"), "role": "session",
                "content": format!("[USER]: question {i}\n\n[AGENT]: answer {i}"),
                "sessionId": format!("session-{i}"), "turnIndex": i, "dateMs": base + i * 1_000,
            }))
            .collect();
        memory_index_batch(&mut conn, &rows, None).unwrap();
        let synonyms = SynonymLookup::new();
        let list = |params: Value| -> Vec<i64> {
            let results = memory_search(&conn, "", &params, &synonyms, None).unwrap();
            for r in &results {
                let i = r["memId"].as_str().unwrap().strip_prefix("turn:").unwrap().parse::<i64>().unwrap();
                assert_eq!(r["content"], format!("[USER]: question {i}\n\n[AGENT]: answer {i}"));
                assert_eq!(r["sessionId"], format!("session-{i}"));
                assert_eq!(r["role"], "session");
                assert_eq!(r["dateMs"], base + i * 1_000);
                assert!(r["snippet"].is_null());
            }
            results.iter().map(|r| (r["dateMs"].as_i64().unwrap() - base) / 1_000).collect()
        };
        assert_eq!(list(serde_json::json!({ "ignoreDate": true, "limit": 3 })), vec![9, 8, 7]);
        assert_eq!(list(serde_json::json!({ "ignoreDate": true, "limit": 50 })), vec![9, 8, 7, 6, 5, 4, 3, 2, 1, 0]);
        // Both bounds include their millisecond.
        let within = serde_json::json!({ "from": base + 2_000, "to": base + 6_000, "limit": 3 });
        assert_eq!(list(within), vec![6, 5, 4]);
        let within = serde_json::json!({ "from": base + 2_000, "to": base + 6_000, "limit": 50 });
        assert_eq!(list(within), vec![6, 5, 4, 3, 2]);
        assert_eq!(list(serde_json::json!({ "to": base + 1_000, "limit": 50 })), vec![1, 0]);
        // ignoreDate wins over the dates.
        assert_eq!(list(serde_json::json!({ "ignoreDate": true, "from": base + 2_000, "to": base + 6_000, "limit": 2 })), vec![9, 8]);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A caller that asks for previews gets each result's text and snippet cut to that many
    /// characters (never inside a character), in a listing and in a search; the stored rows stay
    /// whole, and without the parameter (or with one that isn't a positive integer) every result is
    /// whole, as before.
    #[test]
    fn memory_search_cuts_results_to_the_preview_asked_for() {
        let (dir, mut conn) = temp_memory_db("preview");
        let long = format!("[USER]: 日本語 plan {}\n\n[AGENT]: done", "word ".repeat(2_000));
        let now = chrono::Utc::now().timestamp_millis();
        // Every other field longer than the cut asked for below, so a cut reaching one shows.
        let long_id = format!("turn:long:{}", "x".repeat(40));
        let long_session = format!("persistent_chat:{}", "s".repeat(40));
        let rows = [
            serde_json::json!({
                "memId": long_id, "role": "session", "content": long,
                "sessionId": long_session, "turnIndex": 0, "dateMs": now,
            }),
            // Shorter than every cut asked for below: returned whole.
            serde_json::json!({
                "memId": "turn:short", "role": "session", "content": "plan ok",
                "sessionId": "persistent_chat", "turnIndex": 1, "dateMs": now - 1_000,
            }),
        ];
        memory_index_batch(&mut conn, &rows, None).unwrap();
        let synonyms = SynonymLookup::new();
        let search = |q: &str, extra: Value| {
            let mut params = serde_json::json!({ "ignoreDate": true, "limit": 10 });
            for (k, v) in extra.as_object().unwrap() {
                params[k] = v.clone();
            }
            memory_search(&conn, q, &params, &synonyms, None).unwrap()
        };
        // 10 characters: "[USER]: 日本" ends inside the multi-byte word, on a character.
        for q in ["", "plan"] {
            let whole = search(q, serde_json::json!({}));
            let cut = search(q, serde_json::json!({ "previewChars": 10 }));
            assert_eq!(cut.len(), 2, "{q:?}");
            assert_eq!(whole.len(), 2, "{q:?}");
            let long_cut = cut.iter().find(|r| r["memId"] == long_id.as_str()).unwrap();
            let long_whole = whole.iter().find(|r| r["memId"] == long_id.as_str()).unwrap();
            assert_eq!(long_cut["content"], "[USER]: 日本", "{q:?}");
            assert_eq!(long_whole["content"], long.as_str(), "{q:?}");
            if let Some(snippet) = long_whole["snippet"].as_str() {
                assert_eq!(long_cut["snippet"], snippet.chars().take(10).collect::<String>().as_str(), "{q:?}");
            }
            let short_cut = cut.iter().find(|r| r["memId"] == "turn:short").unwrap();
            let short_whole = whole.iter().find(|r| r["memId"] == "turn:short").unwrap();
            assert_eq!(short_cut["content"], "plan ok", "{q:?}");
            // Only content and snippet differ, and only where they were longer than the cut.
            for (c, w) in cut.iter().zip(whole.iter()) {
                let mut c = c.clone();
                let mut w = w.clone();
                for key in ["content", "snippet"] {
                    c.as_object_mut().unwrap().remove(key);
                    w.as_object_mut().unwrap().remove(key);
                }
                assert_eq!(c, w, "{q:?}");
            }
            assert_eq!(short_cut, short_whole, "{q:?}");
            assert_eq!(long_cut["sessionId"], long_session.as_str());
            for extra in [serde_json::json!({ "previewChars": 0 }), serde_json::json!({ "previewChars": -5 }), serde_json::json!({ "previewChars": "10" })] {
                assert_eq!(search(q, extra.clone()), whole, "{q:?} {extra}");
            }
        }
        // The snippet of a match is cut too.
        let snippet_of = |results: Vec<Value>| results.into_iter().find(|r| r["memId"] == long_id.as_str()).unwrap()["snippet"].as_str().unwrap().to_string();
        let snippet_whole = snippet_of(search("plan", serde_json::json!({})));
        assert!(snippet_whole.chars().count() > 3);
        let snippet_cut = snippet_of(search("plan", serde_json::json!({ "previewChars": 3 })));
        assert_eq!(snippet_cut, snippet_whole.chars().take(3).collect::<String>());
        // Stored whole.
        let stored: String = conn.query_row("SELECT content FROM memory_fts WHERE memId = ?1", [&long_id], |r| r.get(0)).unwrap();
        assert_eq!(stored, long);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// What a write landing during a search does, at its `at`-th VM step (counted from 1): the
    /// exchange the search finds by meaning is removed and another, outside the dates, is kept in its
    /// rowid. `at` 0 only counts the steps.
    struct WriteDuringSearch {
        writer: Connection,
        engine: *const EmbeddingEngine,
        at: usize,
        steps: usize,
        written: bool,
    }

    extern "C" fn write_during_search(state: *mut std::os::raw::c_void) -> std::os::raw::c_int {
        let state = unsafe { &mut *(state as *mut WriteDuringSearch) };
        state.steps += 1;
        if state.steps == state.at {
            state.written = true;
            let engine = unsafe { &*state.engine };
            let replacement = serde_json::json!({ "memId": "replacement", "role": "session", "sessionId": "persistent_chat",
                "content": "A completely unrelated exchange", "dateMs": chrono::Utc::now().timestamp_millis() + 86_400_000, "turnIndex": 1 });
            assert_eq!(memory_remove_batch(&mut state.writer, &[serde_json::json!("found")]).unwrap(), 1);
            memory_index_batch(&mut state.writer, &[replacement], Some(engine)).unwrap();
        }
        0
    }

    /// The embedding model from its usual folder (not downloaded here); without it, a test that
    /// needs it is skipped.
    pub(crate) fn embedding_engine() -> Option<EmbeddingEngine> {
        let model = crate::embeddings::download::model_dir(None).unwrap();
        let engine = EmbeddingEngine::load(&model).ok();
        if engine.is_none() {
            eprintln!("skipped: no embedding model in {}", model.display());
        }
        engine
    }

    /// A match found by meaning alone (no keyword in it) is cut to the preview asked for too.
    #[test]
    fn memory_search_cuts_a_match_by_meaning_to_the_preview_asked_for() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("meaning-preview");
        let content = "Here is the vacation itinerary";
        let row = serde_json::json!({ "memId": "found", "role": "session", "sessionId": "persistent_chat",
            "content": content, "dateMs": chrono::Utc::now().timestamp_millis(), "turnIndex": 0 });
        memory_index_batch(&mut conn, &[row], Some(&engine)).unwrap();
        let search = |params: Value| memory_search(&conn, "plan the vacation itinerary", &params, &SynonymLookup::new(), Some(&engine)).unwrap();
        let whole = search(serde_json::json!({ "ignoreDate": true }));
        assert_eq!(whole.len(), 1);
        assert_eq!(whole[0]["snippet"], "", "found by meaning, not by its words");
        assert_eq!(whole[0]["content"], content);
        let cut = search(serde_json::json!({ "ignoreDate": true, "previewChars": 10 }));
        assert_eq!(cut.len(), 1);
        assert_eq!(cut[0]["content"], &content[..10]);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A search that excludes a word (a kept NOT) returns no entry with it: what an entry means
    /// can't exclude it, so the search answers by keyword. Issue #21.
    #[test]
    fn memory_search_excluding_a_word_returns_none_of_it() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("not");
        let now = chrono::Utc::now().timestamp_millis();
        let row = |id: &str, content: &str, turn: i64| serde_json::json!({ "memId": id, "role": "session",
            "sessionId": "persistent_chat", "content": content, "dateMs": now, "turnIndex": turn });
        let rows = [row("itinerary", "The vacation itinerary and hotels", 0), row("plans", "Vacation plans for the summer", 1)];
        memory_index_batch(&mut conn, &rows, Some(&engine)).unwrap();
        let params = serde_json::json!({ "ignoreDate": true });
        // An operator after the NOT leaves it excluding.
        for q in ["vacation NOT itinerary", "vacation NOT itinerary AND summer", "vacation NOT itinerary OR summer"] {
            let results = memory_search(&conn, q, &params, &SynonymLookup::new(), Some(&engine)).unwrap();
            let ids: Vec<&str> = results.iter().map(|r| r["memId"].as_str().unwrap()).collect();
            assert_eq!(ids, vec!["plans"], "{q}");
        }
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A search of a value also finds the stored exchanges holding the value's keyed id (`ids`, ADR-NF-030):
    /// as an exact word, ORed with the query. Malformed ids are left out, at most
    /// `MEMORY_SEARCH_MAX_IDS` are taken, a query that keeps a `NOT` excludes as before, and an empty
    /// query still lists by date. By keyword only here; the hybrid twin follows.
    #[test]
    fn memory_search_finds_the_ids_of_a_searched_value() {
        let (dir, mut conn) = temp_memory_db("search-ids");
        let now = chrono::Utc::now().timestamp_millis();
        let row = |id: &str, content: &str, turn: i64| serde_json::json!({ "memId": id, "role": "session",
            "sessionId": "persistent_chat", "content": content, "dateMs": now - turn, "turnIndex": turn });
        let rows = [
            row("stored", "[USER]: keep my locker code [CODE_k3m9q2x7wd] for later", 0),
            row("plain", "[AGENT]: the door code is 482913", 1),
            row("longer", "[AGENT]: reference k3m9q2x7wdab is not the id", 2),
            row("other", "[USER]: plan the vacation itinerary", 3),
        ];
        memory_index_batch(&mut conn, &rows, None).unwrap();
        let synonyms = SynonymLookup::new();
        let found = |q: &str, ids: Value| -> Vec<String> {
            let params = serde_json::json!({ "ignoreDate": true, "ids": ids });
            let mut got: Vec<String> = memory_search(&conn, q, &params, &synonyms, None).unwrap().iter().map(|r| r["memId"].as_str().unwrap().to_string()).collect();
            got.sort();
            got
        };
        assert_eq!(found("482913", serde_json::json!([])), vec!["plain"]);
        assert_eq!(found("482913", serde_json::json!(["k3m9q2x7wd"])), vec!["plain", "stored"], "the id is ORed in");
        assert_eq!(found("482913", serde_json::json!(["k3m9q2x7wd", "k3m9q2x7wd"])), vec!["plain", "stored"]);
        // Exact word: no prefix star, so the longer word is not found by the id.
        assert!(!found("482913", serde_json::json!(["k3m9q2x7wd"])).contains(&"longer".to_string()));
        // Malformed ids are left out.
        for bad in [serde_json::json!(["K3M9Q2X7WD"]), serde_json::json!(["k3m9q2x7w"]), serde_json::json!(["k3m9q2x7wdx"]),
            serde_json::json!(["k3m9q2x7w_"]), serde_json::json!(["k3m9q2x7w*"]), serde_json::json!([7]), serde_json::json!("k3m9q2x7wd"),
            serde_json::json!(["k3m9q2x7w\""]), serde_json::json!(["k3m9q2x7wé"]),
            // Indexed words of the wrong length: found if the length were not checked.
            serde_json::json!(["vacation"]), serde_json::json!(["k3m9q2x7wdab"])] {
            assert_eq!(found("482913", bad.clone()), vec!["plain"], "{bad}");
        }
        // At most 100 ids (MEMORY_SEARCH_MAX_IDS), in the order sent: the 100th is searched, the 101st is not.
        assert_eq!(config::sqlite::MEMORY_SEARCH_MAX_IDS, 100);
        let fillers = |n: usize| -> Vec<String> { (0..n).map(|i| format!("{i:0>10}")).collect() };
        let mut at_cap = fillers(99);
        at_cap.push("k3m9q2x7wd".to_string());
        assert_eq!(found("482913", serde_json::json!(at_cap)), vec!["plain", "stored"], "the 100th id is searched");
        let mut past_cap = fillers(100);
        past_cap.push("k3m9q2x7wd".to_string());
        assert_eq!(found("482913", serde_json::json!(past_cap)), vec!["plain"], "the 101st id is not");
        // Each id once: repeats do not use up the cap.
        let mut repeated = vec!["0000000000".to_string(); 150];
        repeated.push("k3m9q2x7wd".to_string());
        assert_eq!(found("482913", serde_json::json!(repeated)), vec!["plain", "stored"]);
        // A query that keeps a NOT excludes as before: no id alternative brings an excluded entry back.
        assert_eq!(found("locker NOT later", serde_json::json!(["k3m9q2x7wd"])), Vec::<String>::new());
        // A query with no keyword term searches the ids alone; an empty query lists by date.
        assert_eq!(found("!!!", serde_json::json!(["k3m9q2x7wd"])), vec!["stored"]);
        assert_eq!(found("", serde_json::json!(["k3m9q2x7wd"])).len(), 4);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Four chats and a base entry whose id, role and session id hold words their text does not (#15).
    fn labelled_rows() -> Vec<Value> {
        let now = chrono::Utc::now().timestamp_millis();
        let row = |id: &str, role: &str, session: &str, content: &str, turn: i64| serde_json::json!({ "memId": id, "role": role,
            "sessionId": session, "content": content, "dateMs": now - turn, "turnIndex": turn });
        vec![
            row("chat:zebra:1", "session", "persistent_chat", "[USER]: plan the vacation itinerary", 0),
            row("chat:zebra:2", "session", "persistent_chat", "[USER]: the meeting with Ana moved to noon", 1),
            row("chat:zebra:3", "session", "persistent_chat", "[AGENT]: the training session is full", 2),
            row("chat:zebra:4", "session", "persistent_chat", "[USER]: keep my locker code [CODE_k3m9q2x7wd] for later", 3),
            row("kb:zebra", "assistant", "k3m9q2x7wd", "the printer is on the second floor", 4),
        ]
    }

    /// The ids `memory_search` finds for a query, sorted.
    fn found_ids(conn: &Connection, q: &str, ids: Value, engine: Option<&EmbeddingEngine>) -> Vec<String> {
        let params = serde_json::json!({ "ignoreDate": true, "ids": ids });
        let mut got: Vec<String> = memory_search(conn, q, &params, &SynonymLookup::new(), engine).unwrap().iter()
            .map(|r| r["memId"].as_str().unwrap().to_string()).collect();
        got.sort();
        got
    }

    /// Only the words of an entry's text match, never its id, role or session id (#15): Thunderbird stores
    /// the role `session` with every chat, and `session` is a synonym of `meeting`, so a search for a
    /// meeting found every chat. Whatever the query's form: words, synonyms, a phrase, a prefix,
    /// operators, both spellings of an apostrophe, and the ids of a searched value.
    #[test]
    fn memory_search_matches_only_the_text() {
        let (dir, mut conn) = temp_memory_db("text-only");
        memory_index_batch(&mut conn, &labelled_rows(), None).unwrap();
        let none = serde_json::json!([]);
        let found = |q: &str| found_ids(&conn, q, none.clone(), None);
        let both = vec!["chat:zebra:2", "chat:zebra:3"];
        assert_eq!(found("meeting"), both, "the word and its synonym, in the text");
        assert_eq!(found("session"), both);
        for label in ["zebra", "chat", "kb", "persistent", "persistent_chat", "assistant", "assist*", "\"persistent chat\"", "zebra's", "zeb'ra",
            "chat:zebra:1", "zebra OR persistent"] {
            assert_eq!(found(label), Vec::<String>::new(), "{label}");
        }
        assert_eq!(found("vacation OR zebra"), vec!["chat:zebra:1"], "each side of an OR");
        assert_eq!(found("zebra OR vacation"), vec!["chat:zebra:1"]);
        assert_eq!(found("printer NOT assistant"), vec!["kb:zebra"], "a label excludes nothing");
        assert_eq!(found("printer NOT floor"), Vec::<String>::new());
        // An id finds the entry that holds it in the text, not the one whose session id it is.
        let id = serde_json::json!(["k3m9q2x7wd"]);
        assert_eq!(found_ids(&conn, "zebra", id.clone(), None), vec!["chat:zebra:4"]);
        assert_eq!(found_ids(&conn, "!!!", id, None), vec!["chat:zebra:4"], "the ids alone");
        assert_eq!(found("").len(), 5, "an empty query lists every entry");
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The hybrid twin: an entry the keyword leg finds is always a result (ADR-NF-020), so it must match in
    /// the text there too. A result with an excerpt is one the keyword leg found, an entry it matched by a
    /// label alone included; one found by meaning alone has none.
    #[test]
    fn memory_search_matches_only_the_text_with_the_model() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("text-only-hybrid");
        memory_index_batch(&mut conn, &labelled_rows(), Some(&engine)).unwrap();
        let by_word = |q: &str, ids: Value| -> Vec<String> {
            let params = serde_json::json!({ "ignoreDate": true, "ids": ids });
            let mut got: Vec<String> = memory_search(&conn, q, &params, &SynonymLookup::new(), Some(&engine)).unwrap().iter()
                .filter(|r| r["snippet"].as_str().is_some_and(|s| !s.is_empty())).map(|r| r["memId"].as_str().unwrap().to_string()).collect();
            got.sort();
            got
        };
        assert_eq!(by_word("meeting", serde_json::json!([])), vec!["chat:zebra:2", "chat:zebra:3"]);
        assert_eq!(by_word("zebra", serde_json::json!([])), Vec::<String>::new());
        assert_eq!(by_word("zebra", serde_json::json!(["k3m9q2x7wd"])), vec!["chat:zebra:4"]);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The hybrid twin: with the model loaded the id still finds its exchange (every keyword match is
    /// a result, ADR-NF-020), and a query that keeps a NOT still answers without it.
    #[test]
    fn memory_search_finds_the_ids_of_a_searched_value_with_the_model() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("search-ids-hybrid");
        let now = chrono::Utc::now().timestamp_millis();
        let row = |id: &str, content: &str, turn: i64| serde_json::json!({ "memId": id, "role": "session",
            "sessionId": "persistent_chat", "content": content, "dateMs": now - turn, "turnIndex": turn });
        let rows = [
            row("stored", "[USER]: keep my locker code [CODE_k3m9q2x7wd] for later", 0),
            row("plain", "[AGENT]: the door code is 482913", 1),
            row("other", "[USER]: plan the vacation itinerary", 2),
        ];
        memory_index_batch(&mut conn, &rows, Some(&engine)).unwrap();
        let synonyms = SynonymLookup::new();
        let found = |q: &str, ids: Value| -> Vec<String> {
            let params = serde_json::json!({ "ignoreDate": true, "ids": ids, "limit": 2 });
            memory_search(&conn, q, &params, &synonyms, Some(&engine)).unwrap().iter().map(|r| r["memId"].as_str().unwrap().to_string()).collect()
        };
        let with = found("482913", serde_json::json!(["k3m9q2x7wd"]));
        assert!(with.contains(&"stored".to_string()) && with.contains(&"plain".to_string()), "{with:?}");
        // Two-sided: without the id the stored exchange is not found (by meaning it is under the floor), so
        // it is the keyword leg's id alternative that finds it.
        assert!(!found("482913", serde_json::json!([])).contains(&"stored".to_string()));
        assert!(!found("locker NOT later", serde_json::json!(["k3m9q2x7wd"])).contains(&"stored".to_string()));
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A search answers from the memory as it was when it began: wherever in it a write lands, it
    /// gives the exchange it found, never one that took its rowid meanwhile, outside the dates. With
    /// dates or without: a search without them could give that other exchange the same way.
    #[test]
    fn memory_search_answers_from_the_memory_as_it_began() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("search-snapshot");
        let synonyms = SynonymLookup::new();
        let now = chrono::Utc::now().timestamp_millis();
        let found = serde_json::json!({ "memId": "found", "role": "session", "sessionId": "persistent_chat",
            "content": "Here is the vacation itinerary", "dateMs": now, "turnIndex": 0 });
        let query = "plan the vacation itinerary";
        let ids = |rows: &[Value]| rows.iter().map(|r| r["memId"].as_str().unwrap().to_string()).collect::<Vec<_>>();
        let mut state = WriteDuringSearch {
            writer: open_memory_writer_connection(&dir.join("memory.db")).unwrap(),
            engine: &engine,
            at: 0,
            steps: 0,
            written: false,
        };
        let search_with_write_at = |conn: &Connection, state: &mut WriteDuringSearch, params: &Value, at: usize| {
            (state.at, state.steps, state.written) = (at, 0, false);
            unsafe {
                rusqlite::ffi::sqlite3_progress_handler(conn.handle(), 1, Some(write_during_search), state as *mut WriteDuringSearch as *mut std::os::raw::c_void);
            }
            let rows = memory_search(conn, query, params, &synonyms, Some(&engine)).unwrap();
            unsafe { rusqlite::ffi::sqlite3_progress_handler(conn.handle(), 0, None, std::ptr::null_mut()) };
            rows
        };
        let listing = serde_json::json!({ "ignoreDate": true });

        memory_index_batch(&mut conn, &[found.clone()], Some(&engine)).unwrap();
        for params in [serde_json::json!({ "from": now - 1, "to": now + 1, "limit": 10 }), serde_json::json!({ "ignoreDate": true, "limit": 10 })] {
            // Found by meaning only (no keyword match), so the vector leg answers it.
            let before = search_with_write_at(&conn, &mut state, &params, 0);
            assert_eq!(ids(&before), ["found"], "{params}");
            assert_eq!(before[0]["snippet"], "");
            // How many steps a search takes, its query's embedding kept from the first.
            search_with_write_at(&conn, &mut state, &params, 0);
            let steps = state.steps;
            assert!(steps > 100, "a search took {steps} steps");

            // From past the transaction's start to the search's last step.
            for at in (20..=steps).step_by((steps / 40).max(1)) {
                let during = search_with_write_at(&conn, &mut state, &params, at);
                assert!(state.written, "the write landed at step {at} of {steps}");
                assert_eq!(ids(&during), ["found"], "with the write at step {at} of {steps}, {params}");
                assert_eq!(during[0]["dateMs"], now);
                // The write took the found exchange's rowid, and the next request reads it.
                let reused: i64 = conn.query_row("SELECT rowid FROM memory_ids WHERE memId = 'replacement'", [], |r| r.get(0)).unwrap();
                assert_eq!(reused, 1);
                assert_eq!(ids(&memory_search(&conn, "", &listing, &synonyms, Some(&engine)).unwrap()), ["replacement"]);
                // As it was, for the next step.
                assert_eq!(memory_remove_batch(&mut conn, &[serde_json::json!("replacement")]).unwrap(), 1);
                memory_index_batch(&mut conn, &[found.clone()], Some(&engine)).unwrap();
            }
        }
        drop(state);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A search with one date bound keeps a match inside it found by meaning alone, scored as
    /// without dates: the vector candidates are filtered by either bound on its own.
    #[test]
    fn memory_search_with_one_date_scores_a_match_by_meaning_as_without() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("one-date-meaning");
        let now = chrono::Utc::now().timestamp_millis();
        let row = serde_json::json!({ "memId": "found", "role": "session", "sessionId": "persistent_chat",
            "content": "Here is the vacation itinerary", "dateMs": now, "turnIndex": 0 });
        memory_index_batch(&mut conn, &[row], Some(&engine)).unwrap();
        let search = |params: Value| memory_search(&conn, "plan the vacation itinerary", &params, &SynonymLookup::new(), Some(&engine)).unwrap();
        let whole = search(serde_json::json!({ "ignoreDate": true }));
        assert_eq!(whole.len(), 1);
        assert_eq!(whole[0]["snippet"], "", "found by meaning, not by its words");
        for params in [serde_json::json!({ "from": now - 1 }), serde_json::json!({ "to": now + 1 })] {
            assert_eq!(search(params.clone()), whole, "{params}");
        }
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// With the model loaded, text that leaves no keyword term (`-- ?`, `AND`, `""`) still
    /// searches, by meaning.
    #[test]
    fn hybrid_memory_search_reads_any_query_text_as_text() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("hybrid-any-text");
        let row = serde_json::json!({ "memId": "turn:1", "role": "session", "sessionId": "persistent_chat",
            "content": "the budget plan for the meeting", "dateMs": chrono::Utc::now().timestamp_millis(), "turnIndex": 0 });
        memory_index_batch(&mut conn, &[row], Some(&engine)).unwrap();
        let params = serde_json::json!({ "ignoreDate": true });
        let synonyms = SynonymLookup::new();
        for q in ["-- ?", "_", "AND", "OR", "NOT", "\"\"", "ⓐ", "nobody: cares", "don't forg", "meeting NOT don't"] {
            memory_search(&conn, q, &params, &synonyms, Some(&engine))
                .unwrap_or_else(|e| panic!("hybrid memory search for {q:?} failed: {e:?}"));
        }
        let many_nots = format!("budget don't{}", (0..300).map(|k| format!(" NOT qz{k:03}")).collect::<String>());
        memory_search(&conn, &many_nots, &params, &synonyms, Some(&engine))
            .unwrap_or_else(|e| panic!("hybrid memory search with 300 NOTs failed: {e:?}"));
        let results = memory_search(&conn, "budget", &params, &synonyms, Some(&engine)).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0]["memId"], "turn:1");
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A partial word of 4+ bytes gets the prefix star, in any script.
    #[test]
    fn memory_search_finds_short_partial_words_in_any_script() {
        let (dir, mut conn) = temp_memory_db("short-partial");
        let now = chrono::Utc::now().timestamp_millis();
        let rows: Vec<_> = ["会議は明日です", "Привет", "Zürich trip"].iter().enumerate().map(|(i, c)| serde_json::json!({
            "memId": format!("turn:{i}"), "role": "session", "sessionId": "persistent_chat",
            "content": c, "dateMs": now, "turnIndex": i,
        })).collect();
        memory_index_batch(&mut conn, &rows, None).unwrap();
        let params = serde_json::json!({ "ignoreDate": true });
        for (q, id) in [("会議", "turn:0"), ("При", "turn:1"), ("Zür", "turn:2")] {
            let results = memory_search(&conn, q, &params, &SynonymLookup::new(), None).unwrap();
            assert_eq!(results.len(), 1, "{q}");
            assert_eq!(results[0]["memId"], id, "{q}");
        }
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A hybrid memory search asks sqlite-vec for `limit` x CANDIDATE_MULTIPLIER nearest vectors,
    /// which it refuses past VEC_K_MAX; the `limit` is capped at SEARCH_LIMIT_MAX to keep within it
    /// (TabMail Voice asks for 2,000). At any `limit` asked, a match by meaning alone is still
    /// found: the search stays hybrid.
    #[test]
    fn memory_search_with_a_large_limit_finds_a_match_by_meaning() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("large-limit");
        let row = serde_json::json!({ "memId": "found", "role": "session", "sessionId": "persistent_chat",
            "content": "Here is the vacation itinerary", "dateMs": chrono::Utc::now().timestamp_millis(), "turnIndex": 0 });
        memory_index_batch(&mut conn, &[row], Some(&engine)).unwrap();
        let most = config::hybrid::SEARCH_LIMIT_MAX;
        for limit in [10, most, most + 1, 2_000, 4_000] {
            let params = serde_json::json!({ "ignoreDate": true, "limit": limit });
            let results = memory_search(&conn, "plan the vacation itinerary", &params, &SynonymLookup::new(), Some(&engine)).unwrap();
            assert_eq!(results.len(), 1, "at limit {limit}");
            assert_eq!(results[0]["memId"], "found");
            assert_eq!(results[0]["snippet"], "", "found by meaning, not by its words");
        }
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A memory search with dates finds an entry inside them by meaning alone however many nearer
    /// entries lie outside them (more than the vector candidates it asks for) (#26).
    #[test]
    fn memory_search_finds_a_match_by_meaning_past_nearer_entries_outside_the_dates() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("past-nearer");
        let day = 86_400_000;
        let start = chrono::Utc::now().timestamp_millis() - 30 * day;
        let end = start + day;
        let limit = 2;
        let nearer = limit * config::hybrid::CANDIDATE_MULTIPLIER + 4;
        let turn = |i: i64, content: &str, date_ms: i64| serde_json::json!({ "memId": format!("turn:{i}"), "role": "session",
            "sessionId": "persistent_chat", "content": content, "dateMs": date_ms, "turnIndex": i });
        let mut rows = vec![turn(0, "Here is the vacation itinerary", start + day / 2)];
        for i in 1..=nearer {
            rows.push(turn(i, "plan the vacation itinerary", start - day - i));
            rows.push(turn(nearer + i, "plan the vacation itinerary", end + day + i));
        }
        memory_index_batch(&mut conn, &rows, Some(&engine)).unwrap();
        // The nearer entries are more than the vector candidates a search asks for, and all nearer.
        let inside: i64 = conn.query_row("SELECT rowid FROM memory_ids WHERE memId = 'turn:0'", [], |r| r.get(0)).unwrap();
        let query = super::super::db::f32_vec_to_blob(&engine.embed("plan the vacation itinerary").unwrap());
        let nearest = super::super::db::search_vec_candidates(&conn, "memory_vec", "memory_meta", &query, nearer * 2, None, None, None).unwrap();
        assert!(nearest.len() as i64 == nearer * 2 && nearest.iter().all(|c| c.0 != inside));
        for params in [
            serde_json::json!({ "from": start, "to": end, "limit": limit }),
            serde_json::json!({ "from": start, "to": end + day / 2, "limit": limit }),
        ] {
            let results = memory_search(&conn, "plan the vacation itinerary", &params, &SynonymLookup::new(), Some(&engine)).unwrap();
            assert_eq!(results.iter().map(|r| r["memId"].as_str().unwrap()).collect::<Vec<_>>(), ["turn:0"], "{params}");
            assert_eq!(results[0]["snippet"], "", "found by meaning, not by its words");
        }
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Refuses every read of memory_meta, counting them.
    extern "C" fn deny_meta_reads(
        denied: *mut std::os::raw::c_void,
        action: std::os::raw::c_int,
        table: *const std::os::raw::c_char,
        _column: *const std::os::raw::c_char,
        _db: *const std::os::raw::c_char,
        _trigger: *const std::os::raw::c_char,
    ) -> std::os::raw::c_int {
        if action == rusqlite::ffi::SQLITE_READ && !table.is_null() && unsafe { std::ffi::CStr::from_ptr(table) }.to_bytes() == b"memory_meta" {
            unsafe { *(denied as *mut usize) += 1 };
            return rusqlite::ffi::SQLITE_DENY;
        }
        rusqlite::ffi::SQLITE_OK
    }

    /// A search that fails part way ends its read transaction: the next request on the connection
    /// is answered, whole.
    #[test]
    fn memory_search_after_a_failed_one_is_answered() {
        let (dir, mut conn) = temp_memory_db("failed-search");
        let content = "[USER]: a question\n\n[AGENT]: an answer";
        let row = serde_json::json!({ "memId": "turn:a", "role": "session", "sessionId": "persistent_chat",
            "content": content, "dateMs": chrono::Utc::now().timestamp_millis(), "turnIndex": 0 });
        memory_index_batch(&mut conn, &[row], None).unwrap();
        let params = serde_json::json!({ "ignoreDate": true });
        let mut denied = 0usize;
        unsafe { rusqlite::ffi::sqlite3_set_authorizer(conn.handle(), Some(deny_meta_reads), &mut denied as *mut usize as *mut std::os::raw::c_void) };
        let failed = memory_search(&conn, "", &params, &SynonymLookup::new(), None);
        unsafe { rusqlite::ffi::sqlite3_set_authorizer(conn.handle(), None, std::ptr::null_mut()) };
        assert!(denied > 0 && failed.is_err(), "the search failed on a read inside it");
        let next = memory_search(&conn, "", &params, &SynonymLookup::new(), None).unwrap();
        assert_eq!(next.len(), 1);
        assert_eq!(next[0]["memId"], "turn:a");
        assert_eq!(next[0]["content"], content);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A page of the listing reads only its own rows' content, not the whole memory's: three rows
    /// of a hundred long ones read a few pages from disk, well under the hundred they take.
    #[test]
    fn memory_listing_reads_only_its_pages_content() {
        let (dir, mut conn) = temp_memory_db("listing-reads");
        let now = chrono::Utc::now().timestamp_millis();
        let rows: Vec<Value> = (0..100)
            .map(|i| serde_json::json!({ "memId": format!("turn:{i}"), "role": "session", "sessionId": "persistent_chat",
                "content": format!("exchange {i} {}", "word ".repeat(1000)), "dateMs": now + i, "turnIndex": i }))
            .collect();
        memory_index_batch(&mut conn, &rows, None).unwrap();
        drop(conn);
        // A cold reader with a tiny cache and no memory map, so each page it needs is a miss.
        let conn = open_read_only_memory_connection(&dir.join("memory.db")).unwrap();
        conn.execute_batch("PRAGMA mmap_size = 0; PRAGMA cache_size = 8;").unwrap();
        let misses = || {
            let (mut current, mut high) = (0, 0);
            assert_eq!(unsafe { rusqlite::ffi::sqlite3_db_status(conn.handle(), rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS, &mut current, &mut high, 0) }, rusqlite::ffi::SQLITE_OK);
            current
        };
        let before = misses();
        let page = memory_search(&conn, "", &serde_json::json!({ "ignoreDate": true, "limit": 3 }), &SynonymLookup::new(), None).unwrap();
        let read = misses() - before;
        assert_eq!(page.iter().map(|r| r["memId"].as_str().unwrap()).collect::<Vec<_>>(), ["turn:99", "turn:98", "turn:97"]);
        assert_eq!(page[0]["content"], rows[99]["content"]);
        assert!(read > 0, "the cold reader read from disk");
        assert!(read < 30, "a three-row page read {read} pages");
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A read gives the entries within the dates, oldest first, each whole, at most 50, and reads
    /// only those entries' content, not the whole memory's: one of 200 long ones reads a few pages
    /// from disk, and 50 of them about 50 entries' worth, well under the 200 the window holds. The
    /// entries are written newest first (a re-feed of older history writes against the dates), so
    /// the oldest by date are not the first written.
    #[test]
    fn memory_read_gives_the_entries_within_the_dates_and_reads_only_their_content() {
        let (dir, mut conn) = temp_memory_db("read-reads");
        let now = chrono::Utc::now().timestamp_millis();
        let rows: Vec<Value> = (0..200)
            .map(|i| serde_json::json!({ "memId": format!("turn:{i}"), "role": "session", "sessionId": "persistent_chat",
                "content": format!("exchange {i} {}", "word ".repeat(1000)), "dateMs": now + i, "turnIndex": i }))
            .collect();
        let written: Vec<Value> = rows.iter().rev().cloned().collect();
        memory_index_batch(&mut conn, &written, None).unwrap();
        let ids = |read: &[Value]| read.iter().map(|r| r["memId"].as_str().unwrap().to_string()).collect::<Vec<_>>();
        // Both bounds inclusive, oldest first, each whole.
        let window = memory_read_by_timestamp(&conn, now + 10, 2).unwrap();
        assert_eq!(ids(&window), ["turn:8", "turn:9", "turn:10", "turn:11", "turn:12"]);
        for (row, i) in window.iter().zip(8..) {
            assert_eq!(row["content"], rows[i]["content"]);
            assert_eq!(row["sessionId"], "persistent_chat");
            assert_eq!(row["role"], "session");
            assert_eq!(row["dateMs"], now + i as i64);
        }
        // At most 50, the oldest within the dates.
        let wide = memory_read_by_timestamp(&conn, now + 100, 1000).unwrap();
        assert_eq!(ids(&wide), (0..50).map(|i| format!("turn:{i}")).collect::<Vec<_>>());
        drop(conn);
        // A cold reader with a tiny cache and no memory map, so each page it needs is a miss.
        let conn = open_read_only_memory_connection(&dir.join("memory.db")).unwrap();
        conn.execute_batch("PRAGMA mmap_size = 0; PRAGMA cache_size = 8;").unwrap();
        let misses = || {
            let (mut current, mut high) = (0, 0);
            assert_eq!(unsafe { rusqlite::ffi::sqlite3_db_status(conn.handle(), rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS, &mut current, &mut high, 0) }, rusqlite::ffi::SQLITE_OK);
            current
        };
        let before = misses();
        let one = memory_read_by_timestamp(&conn, now + 42, 0).unwrap();
        let read = misses() - before;
        assert_eq!(ids(&one), ["turn:42"]);
        assert_eq!(one[0]["content"], rows[42]["content"]);
        assert!(read > 0, "the cold reader read from disk");
        assert!(read < 30, "a read of one entry read {read} pages");
        let before = misses();
        let wide = memory_read_by_timestamp(&conn, now + 100, 1000).unwrap();
        let read = misses() - before;
        assert_eq!(wide.len(), 50);
        assert!(read > 0, "the cold reader read from disk");
        assert!(read < 130, "a read of 50 of 200 entries read {read} pages");
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// What a cold reader reads from disk for a one-entry `memoryRead` and, on another cold reader, a
    /// dated listing page, in a memory of `n` short entries a millisecond apart.
    fn cold_reads_by_date(db: &Path, now: i64, n: i64) -> (i32, i32) {
        let cold = |read: &dyn Fn(&Connection)| {
            let conn = open_read_only_memory_connection(db).unwrap();
            conn.execute_batch("PRAGMA mmap_size = 0; PRAGMA cache_size = 8;").unwrap();
            let misses = || {
                let (mut current, mut high) = (0, 0);
                assert_eq!(unsafe { rusqlite::ffi::sqlite3_db_status(conn.handle(), rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS, &mut current, &mut high, 0) }, rusqlite::ffi::SQLITE_OK);
                current
            };
            let before = misses();
            read(&conn);
            let pages = misses() - before;
            assert!(pages > 0, "the cold reader read from disk");
            pages
        };
        let at = now + n / 2;
        let read = cold(&|conn| {
            let one = memory_read_by_timestamp(conn, at, 0).unwrap();
            assert_eq!(one.iter().map(|r| r["memId"].as_str().unwrap()).collect::<Vec<_>>(), [format!("turn:{}", n / 2)]);
            assert_eq!(one[0]["content"], format!("exchange {}", n / 2));
        });
        let listed = cold(&|conn| {
            let page = memory_search(conn, "", &serde_json::json!({ "from": at - 2, "to": at, "limit": 3 }), &SynonymLookup::new(), None).unwrap();
            assert_eq!(page.iter().map(|r| r["memId"].as_str().unwrap().to_string()).collect::<Vec<_>>(), (0..3).map(|i| format!("turn:{}", n / 2 - i)).collect::<Vec<_>>());
        });
        (read, listed)
    }

    fn short_entries(conn: &mut Connection, now: i64, n: i64) {
        let rows: Vec<Value> = (0..n)
            .map(|i| serde_json::json!({ "memId": format!("turn:{i}"), "role": "session", "sessionId": "persistent_chat",
                "content": format!("exchange {i}"), "dateMs": now + i, "turnIndex": i }))
            .collect();
        memory_index_batch(conn, &rows, None).unwrap();
    }

    /// A read by date finds its entries by the date index, not by scanning every entry's date: a
    /// one-entry `memoryRead` and a three-entry dated listing page read about as many pages from
    /// disk in a memory of 20,000 entries as in one of 200 (ADR-NF-015; without the index the
    /// large memory's dates alone take over a hundred pages). Each memory is one memoryClear has
    /// rebuilt, as the writer's own reopen builds it too.
    #[test]
    fn a_read_by_date_costs_the_same_whatever_the_memorys_size() {
        let now = chrono::Utc::now().timestamp_millis();
        let mut cost = vec![];
        for n in [200, 20_000] {
            let (dir, conn) = temp_memory_db(&format!("date-index-{n}"));
            let (mut conn, deleted) = memory_clear_rebuild_standalone(&dir.join("memory.db"), conn).unwrap();
            deleted.unwrap();
            short_entries(&mut conn, now, n);
            drop(conn);
            cost.push(cold_reads_by_date(&dir.join("memory.db"), now, n));
            let _ = std::fs::remove_dir_all(dir);
        }
        let ((small_read, small_listed), (large_read, large_listed)) = (cost[0], cost[1]);
        assert!(large_read <= small_read + 4, "a one-entry read: {small_read} pages at 200 entries, {large_read} at 20,000");
        assert!(large_listed <= small_listed + 4, "a listing page: {small_listed} pages at 200 entries, {large_listed} at 20,000");
    }

    /// A memory written before the date index gets it when the helper next opens it, and its reads
    /// by date are then as cheap as a new memory's.
    #[test]
    fn a_memory_written_before_the_date_index_gets_it_on_open() {
        let now = chrono::Utc::now().timestamp_millis();
        let n = 20_000;
        let (dir, mut conn) = temp_memory_db("date-index-migrate");
        short_entries(&mut conn, now, n);
        conn.execute_batch("DROP INDEX memory_meta_dateMs;").unwrap();
        drop(conn);
        let db = dir.join("memory.db");
        let (before_read, before_listed) = cold_reads_by_date(&db, now, n);
        let (_path, conn) = open_or_create_memory_db(&dir).unwrap();
        drop(conn);
        let (read, listed) = cold_reads_by_date(&db, now, n);
        assert!(read * 5 < before_read, "a one-entry read: {before_read} pages before the open, {read} after");
        assert!(listed * 5 < before_listed, "a listing page: {before_listed} pages before the open, {listed} after");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// An index build that fails (here: the disk is full) fails init visibly, keeps every entry,
    /// and the next init builds it.
    #[test]
    fn a_new_memory_whose_date_index_cannot_be_built_fails_init_and_keeps_its_entries() {
        let now = chrono::Utc::now().timestamp_millis();
        let (dir, mut conn) = temp_memory_db("date-index-full");
        short_entries(&mut conn, now, 200);
        conn.execute_batch("DROP INDEX memory_meta_dateMs; VACUUM;").unwrap();
        let pages: i64 = conn.query_row("PRAGMA page_count", [], |r| r.get(0)).unwrap();
        let free: i64 = conn.query_row("PRAGMA freelist_count", [], |r| r.get(0)).unwrap();
        assert_eq!(free, 0, "no free page the index could use");
        conn.execute_batch(&format!("PRAGMA max_page_count={pages}")).unwrap();
        let error = init_memory_database(&conn).expect_err("init without the date index").to_string();
        assert!(error.contains("full"), "{error}");
        assert_eq!(memory_db_count(&conn).unwrap(), 200);
        assert_eq!(memory_read_by_timestamp(&conn, now + 100, 0).unwrap()[0]["content"], "exchange 100");
        conn.execute_batch(&format!("PRAGMA max_page_count={}", pages + 100)).unwrap();
        init_memory_database(&conn).unwrap();
        drop(conn);
        let (_path, conn) = open_or_create_memory_db(&dir).unwrap();
        assert_eq!(memory_db_count(&conn).unwrap(), 200);
        assert_eq!(memory_read_by_timestamp(&conn, now + 100, 0).unwrap()[0]["content"], "exchange 100");
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// When an older memory's index cannot be built on open, the open fails visibly and keeps
    /// every entry, and the next open builds it.
    #[test]
    fn an_older_memory_whose_date_index_cannot_be_built_fails_open_and_the_next_open_builds_it() {
        let now = chrono::Utc::now().timestamp_millis();
        let n = 20_000;
        let (dir, mut conn) = temp_memory_db("date-index-open-fails");
        short_entries(&mut conn, now, n);
        // A table holding the index's name makes the build fail.
        conn.execute_batch("DROP INDEX memory_meta_dateMs; CREATE TABLE memory_meta_dateMs (x);").unwrap();
        drop(conn);
        let db = dir.join("memory.db");
        let (before_read, before_listed) = cold_reads_by_date(&db, now, n);
        let error = open_or_create_memory_db(&dir).err().expect("open without the date index").to_string();
        assert!(error.contains("memory_meta_dateMs"), "{error}");
        Connection::open(&db).unwrap().execute_batch("DROP TABLE memory_meta_dateMs;").unwrap();
        let (_path, conn) = open_or_create_memory_db(&dir).unwrap();
        assert_eq!(memory_db_count(&conn).unwrap(), n);
        assert_eq!(memory_read_by_timestamp(&conn, now + n / 2, 0).unwrap()[0]["content"], format!("exchange {}", n / 2));
        drop(conn);
        let (read, listed) = cold_reads_by_date(&db, now, n);
        assert!(read * 5 < before_read, "a one-entry read: {before_read} pages before, {read} after");
        assert!(listed * 5 < before_listed, "a listing page: {before_listed} pages before, {listed} after");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Entries that share a millisecond come back in the order they were written, in the listing
    /// (newest millisecond first, whichever page cuts the group) and in memoryRead (oldest first).
    #[test]
    fn entries_sharing_a_millisecond_keep_the_order_they_were_written_in() {
        let t = chrono::Utc::now().timestamp_millis();
        let (dir, mut conn) = temp_memory_db("date-ties");
        // Written a..g; b, d and f a millisecond after a, c, e and g.
        let rows: Vec<Value> = ["a", "b", "c", "d", "e", "f", "g"]
            .iter()
            .enumerate()
            .map(|(i, id)| serde_json::json!({ "memId": format!("turn:{id}"), "role": "session", "sessionId": "persistent_chat",
                "content": format!("exchange {id}"), "dateMs": t + (i as i64 % 2), "turnIndex": i }))
            .collect();
        memory_index_batch(&mut conn, &rows, None).unwrap();
        let ids = |found: Vec<Value>| found.iter().map(|r| r["memId"].as_str().unwrap().trim_start_matches("turn:").to_string()).collect::<Vec<_>>().join(",");
        let list = |params: Value| ids(memory_search(&conn, "", &params, &SynonymLookup::new(), None).unwrap());
        for (params, want) in [
            (serde_json::json!({ "ignoreDate": true, "limit": 10 }), "b,d,f,a,c,e,g"),
            (serde_json::json!({ "from": t, "to": t + 1, "limit": 10 }), "b,d,f,a,c,e,g"),
            (serde_json::json!({ "ignoreDate": true, "limit": 1 }), "b"),
            (serde_json::json!({ "ignoreDate": true, "limit": 4 }), "b,d,f,a"),
            (serde_json::json!({ "to": t, "limit": 2 }), "a,c"),
        ] {
            assert_eq!(list(params.clone()), want, "{params}");
        }
        assert_eq!(ids(memory_read_by_timestamp(&conn, t, 0).unwrap()), "a,c,e,g");
        assert_eq!(ids(memory_read_by_timestamp(&conn, t, 1).unwrap()), "a,c,e,g,b,d,f");
        // A read keeps at most 50 entries: when more share one millisecond, the first 50 written.
        let t2 = t + 10_000;
        let many: Vec<Value> = (0..60)
            .map(|i| serde_json::json!({ "memId": format!("turn:{i}"), "role": "session", "sessionId": "persistent_chat",
                "content": format!("exchange {i}"), "dateMs": t2, "turnIndex": i }))
            .collect();
        memory_index_batch(&mut conn, &many, None).unwrap();
        let want = (0..50).map(|i| i.to_string()).collect::<Vec<_>>().join(",");
        assert_eq!(ids(memory_read_by_timestamp(&conn, t2, 0).unwrap()), want);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A memory whose creation stopped after its first table (the disk filled, or the helper died
    /// between the statements) opens on the next start, and works.
    #[test]
    fn a_memory_whose_creation_stopped_after_its_first_table_opens_and_works() {
        let (dir, conn) = temp_memory_db("half-created");
        drop(conn);
        let db = dir.join("memory.db");
        crate::fts::db::delete_database_files(&db).unwrap();
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch("PRAGMA max_page_count = 6;").unwrap();
        assert!(init_memory_database(&conn).is_err(), "the disk fills during creation");
        let tables: Vec<String> = conn
            .prepare("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('memory_fts', 'memory_meta', 'memory_ids')").unwrap()
            .query_map([], |r| r.get(0)).unwrap().map(|r| r.unwrap()).collect();
        assert_eq!(tables, ["memory_fts"], "the creation stopped after memory_fts");
        drop(conn);

        let (_path, mut conn) = open_or_create_memory_db(&dir).unwrap();
        let now = chrono::Utc::now().timestamp_millis();
        short_entries(&mut conn, now, 2);
        let listed = memory_search(&conn, "", &serde_json::json!({ "ignoreDate": true, "limit": 10 }), &SynonymLookup::new(), None).unwrap();
        assert_eq!(listed.iter().map(|r| r["memId"].as_str().unwrap()).collect::<Vec<_>>(), ["turn:1", "turn:0"]);
        assert_eq!(memory_read_by_timestamp(&conn, now, 0).unwrap()[0]["content"], "exchange 0");
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The names of the schema objects of `kind` among `names` in `conn`'s file, sorted.
    fn schema_names(conn: &Connection, kind: &str, names: &[&str]) -> Vec<String> {
        let mut found: Vec<String> = conn
            .prepare("SELECT name FROM sqlite_master WHERE type = ?1").unwrap()
            .query_map([kind], |r| r.get(0)).unwrap().map(|r| r.unwrap())
            .filter(|name: &String| names.contains(&name.as_str()))
            .collect();
        found.sort();
        found
    }

    /// A memory whose first setup stopped after `memory_meta`: the disk filled before `memory_ids`.
    /// Returns its folder and its file.
    fn memory_stopped_after_meta(name: &str) -> (PathBuf, PathBuf) {
        let (dir, conn) = temp_memory_db(name);
        drop(conn);
        let db = dir.join("memory.db");
        crate::fts::db::delete_database_files(&db).unwrap();
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch("PRAGMA max_page_count = 7;").unwrap();
        assert!(init_memory_database(&conn).is_err(), "the disk fills during creation");
        let tables = schema_names(&conn, "table", &["memory_fts", "memory_meta", "memory_ids"]);
        assert_eq!(tables, ["memory_fts", "memory_meta"], "the creation stopped after memory_meta");
        (dir, db)
    }

    /// The writer's open of the memory in `dir` takes two entries; the writer and a separate reader
    /// both read them back.
    fn open_takes_writes_and_a_reader_sees_them(dir: &Path, db: &Path) {
        let (_path, mut conn) = open_or_create_memory_db(dir).unwrap();
        let now = chrono::Utc::now().timestamp_millis();
        short_entries(&mut conn, now, 2);
        let listing = serde_json::json!({ "ignoreDate": true, "limit": 10 });
        let listed = memory_search(&conn, "", &listing, &SynonymLookup::new(), None).unwrap();
        assert_eq!(listed.iter().map(|r| r["memId"].as_str().unwrap()).collect::<Vec<_>>(), ["turn:1", "turn:0"]);
        assert_eq!(memory_read_by_timestamp(&conn, now + 1, 0).unwrap()[0]["content"], "exchange 1");
        let reader = open_read_only_memory_connection(db).unwrap();
        let seen = memory_search(&reader, "", &listing, &SynonymLookup::new(), None).unwrap();
        assert_eq!(seen.iter().map(|r| r["memId"].as_str().unwrap()).collect::<Vec<_>>(), ["turn:1", "turn:0"],
            "a separate reader sees the committed entries");
    }

    /// A memory whose first setup stopped after `memory_meta` counts as an existing memory, so the
    /// open must still give it the tables every write needs: the next open takes writes, without a
    /// clear (#42).
    #[test]
    fn a_memory_whose_creation_stopped_after_memory_meta_opens_and_takes_writes() {
        let (dir, db) = memory_stopped_after_meta("stopped-after-meta");
        open_takes_writes_and_a_reader_sees_them(&dir, &db);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The same memory after an earlier helper's open, which added the vector tables and the date
    /// index but still left `memory_ids` out: a file users may already have. The open completes it
    /// too (#42).
    #[test]
    fn a_memory_an_earlier_open_left_without_memory_ids_opens_and_takes_writes() {
        let (dir, db) = memory_stopped_after_meta("opened-without-ids");
        let conn = Connection::open(&db).unwrap();
        ensure_memory_vector_tables(&conn).unwrap();
        conn.execute_batch(MEMORY_META_DATE_INDEX).unwrap();
        let tables = schema_names(&conn, "table", &["memory_vec", "embed_cache", "memory_ids"]);
        assert_eq!(tables, ["embed_cache", "memory_vec"], "the earlier open added the vector tables, not memory_ids");
        assert_eq!(schema_names(&conn, "index", &["memory_meta_dateMs"]), ["memory_meta_dateMs"], "and the date index");
        drop(conn);
        open_takes_writes_and_a_reader_sees_them(&dir, &db);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A memory search with a query returns at most 512 results, whatever `limit` it is given (owner
    /// 2026-10-21; the expected counts are the decided numbers, not derived from the config they
    /// pin); a listing (no query) returns the page it asks for.
    #[test]
    fn memory_search_returns_at_most_search_limit_max_results() {
        let (dir, mut conn) = temp_memory_db("limit-max");
        let now = chrono::Utc::now().timestamp_millis();
        let rows: Vec<Value> = (0..600)
            .map(|i| serde_json::json!({ "memId": format!("turn:{i}"), "role": "session", "sessionId": "persistent_chat",
                "content": "the quarterly budget", "dateMs": now + i, "turnIndex": i }))
            .collect();
        memory_index_batch(&mut conn, &rows, None).unwrap();
        for (limit, expected) in [(10, 10), (512, 512), (513, 512), (2_000, 512), (4_000, 512)] {
            let params = serde_json::json!({ "ignoreDate": true, "limit": limit });
            let results = memory_search(&conn, "budget", &params, &SynonymLookup::new(), None).unwrap();
            assert_eq!(results.len(), expected, "at limit {limit}");
        }
        let listing = memory_search(&conn, "", &serde_json::json!({ "ignoreDate": true, "limit": 600 }), &SynonymLookup::new(), None).unwrap();
        assert_eq!(listing.len(), 600);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A memory search with dates whose vector candidates are all outside them answers by keyword,
    /// as it does with no vectors at all: every keyword match within the dates, however weak.
    #[test]
    fn memory_search_with_no_vector_within_the_dates_answers_by_keyword() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("no-vector-within");
        let day = 86_400_000;
        let now = chrono::Utc::now().timestamp_millis();
        let turn = |i: i64, content: &str, date_ms: i64| serde_json::json!({ "memId": format!("turn:{i}"), "role": "session",
            "sessionId": "persistent_chat", "content": content, "dateMs": date_ms, "turnIndex": i });
        // Within the dates, no vectors yet; "budget" in each, so it weighs little by keyword.
        let within: Vec<Value> = (0..20).map(|i| turn(i, &format!("the quarterly budget, item {i}"), now - i)).collect();
        memory_index_batch(&mut conn, &within, None).unwrap();
        let outside: Vec<Value> = (20..25).map(|i| turn(i, "rain tomorrow", now - (30 + i) * day)).collect();
        memory_index_batch(&mut conn, &outside, Some(&engine)).unwrap();
        let params = serde_json::json!({ "from": now - day, "to": now + day, "limit": 100 });
        let mut found: Vec<String> = memory_search(&conn, "budget", &params, &SynonymLookup::new(), Some(&engine)).unwrap()
            .iter().map(|r| r["memId"].as_str().unwrap().to_string()).collect();
        found.sort();
        let mut expected: Vec<String> = (0..20).map(|i| format!("turn:{i}")).collect();
        expected.sort();
        assert_eq!(found, expected);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A memory search whose merge keeps nothing although words match answers by keyword: a word in
    /// most entries scores about 0 by keyword, and a one-word query's vector scores are weak (#28).
    #[test]
    fn memory_search_whose_merge_keeps_nothing_answers_by_keyword() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("merge-keeps-nothing");
        let hour = 3_600_000;
        let now = chrono::Utc::now().timestamp_millis();
        let turn = |i: i64, content: &str, date_ms: i64| serde_json::json!({ "memId": format!("turn:{i}"), "role": "session",
            "sessionId": "persistent_chat", "content": content, "dateMs": date_ms, "turnIndex": i });
        // "budget" once among other topics: in at least half the entries, so it weighs little by keyword, and far
        // from the one-word query by meaning.
        let mut rows: Vec<Value> = (0..30).map(|i| turn(i, &format!("we talked about the parking, the lunch order {i}, the weather, the train schedule and the budget"), now - i * hour)).collect();
        rows.extend((30..40).map(|i| turn(i, "rain tomorrow", now - (100 + i) * hour)));
        memory_index_batch(&mut conn, &rows, Some(&engine)).unwrap();
        let turns = |range: std::ops::Range<i64>| -> Vec<String> { range.map(|i| format!("turn:{i}")).collect() };
        let search_with = |params: Value| -> Vec<String> {
            memory_search(&conn, "budget", &params, &SynonymLookup::new(), Some(&engine)).unwrap()
                .iter().map(|r| r["memId"].as_str().unwrap().to_string()).collect()
        };

        let mut found = search_with(serde_json::json!({ "ignoreDate": true, "limit": 100 }));
        found.sort();
        let mut expected = turns(0..30);
        expected.sort();
        assert_eq!(found, expected);
        // Within dates: only the matches within them, with matches both before and after them.
        let mut dated = search_with(serde_json::json!({ "from": now - 9 * hour - hour / 2, "to": now - 4 * hour - hour / 2, "limit": 100 }));
        dated.sort();
        let mut expected = turns(5..10);
        expected.sort();
        assert_eq!(dated, expected);
        // Fewer than the matches: `limit` of them, best keyword match first (equal here, so newest first).
        assert_eq!(search_with(serde_json::json!({ "ignoreDate": true, "limit": 5 })), turns(0..5));
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A query whose words match an entry answers by the merge when it keeps something: an entry
    /// found by meaning alone, without the words, is among the results.
    #[test]
    fn memory_search_whose_merge_keeps_results_answers_by_meaning_too() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("merge-keeps-results");
        let now = chrono::Utc::now().timestamp_millis();
        let turn = |i: i64, content: &str| serde_json::json!({ "memId": format!("turn:{i}"), "role": "session",
            "sessionId": "persistent_chat", "content": content, "dateMs": now - i, "turnIndex": i });
        let rows = vec![turn(0, "plan the vacation itinerary for the team"), turn(1, "Here is the vacation itinerary")];
        memory_index_batch(&mut conn, &rows, Some(&engine)).unwrap();
        let params = serde_json::json!({ "ignoreDate": true, "limit": 10 });
        let mut found: Vec<String> = memory_search(&conn, "plan the vacation itinerary", &params, &SynonymLookup::new(), Some(&engine)).unwrap()
            .iter().map(|r| r["memId"].as_str().unwrap().to_string()).collect();
        found.sort();
        assert_eq!(found, vec!["turn:0".to_string(), "turn:1".to_string()]);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The keyword candidates of equal rank are the newest, whatever order the entries were indexed
    /// in: each one is a result (#51), so the candidate limit picks which tied matches are answered.
    #[test]
    fn memory_keyword_candidates_of_equal_rank_are_the_newest() {
        let (dir, mut conn) = temp_memory_db("tied-candidates");
        let hour = 3_600_000;
        let now = chrono::Utc::now().timestamp_millis();
        // Indexed oldest first: the oldest have the lowest rowids.
        let rows: Vec<Value> = (0..12).rev().map(|i| serde_json::json!({ "memId": format!("session:s{i}"), "role": "session",
            "content": "the quarterly budget", "sessionId": format!("s{i}"), "turnIndex": 0, "dateMs": now - i * hour })).collect();
        memory_index_batch(&mut conn, &rows, None).unwrap();
        let mut ids: Vec<String> = memory_search_fts_candidates(&conn, "budget", None, None, 4, SnippetMarks::Brackets).unwrap().into_iter().map(|c| c.mem_id).collect();
        ids.sort();
        assert_eq!(ids, ["session:s0", "session:s1", "session:s2", "session:s3"]);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// With more keyword matches than the candidates a search takes, the best match is among them
    /// even when the weaker ones are newer: candidates are taken by rank, then date (#51).
    #[test]
    fn memory_search_keeps_the_best_keyword_match_over_newer_weaker_ones_at_a_small_limit() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("best-over-newer");
        let now = chrono::Utc::now().timestamp_millis();
        let hour = 3_600_000;
        let row = |id: &str, content: String, date: i64| serde_json::json!({ "memId": id, "role": "session", "sessionId": "s1", "turnIndex": 0, "dateMs": date, "content": content });
        let mut rows = vec![row("turn:best", "budget ".repeat(50), now - 24 * hour)];
        rows.extend((0..12).map(|i| row(&format!("turn:weak-{i}"), format!("budget {}", "padding ".repeat(200)), now - i * hour)));
        memory_index_batch(&mut conn, &rows, None).unwrap();
        // One vector, of an unrelated entry (an embedding rebuild partway), keeps the search hybrid.
        memory_index_batch(&mut conn, &[row("turn:other", "The penguin walks across the ice and eats fish.".to_string(), now + hour)], Some(&engine)).unwrap();
        assert!(rows.len() > config::hybrid::CANDIDATE_MULTIPLIER as usize);
        let params = serde_json::json!({ "ignoreDate": true, "limit": 1 });
        for engine in [None, Some(&engine)] {
            let found: Vec<Value> = memory_search(&conn, "budget", &params, &SynonymLookup::new(), engine).unwrap();
            assert_eq!(found.len(), 1, "engine: {}", engine.is_some());
            assert_eq!(found[0]["memId"], "turn:best", "engine: {}", engine.is_some());
        }
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A hybrid memory search never returns fewer keyword matches than a keyword-only search with the
    /// same dates and limit: the release smoke test's 8 entries all say "meeting" and "notes", and
    /// a search for either returned 1 (#51).
    #[test]
    fn memory_search_returns_every_keyword_match_of_a_word_in_most_entries() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("common-word");
        let day = 86_400_000;
        let now = chrono::Utc::now().timestamp_millis();
        let topics = crate::fts::db::tests::COMMON_WORD_TOPICS;
        let rows: Vec<Value> = topics.iter().enumerate().map(|(i, topic)| serde_json::json!({ "memId": format!("session:s{i}"),
            "role": "session", "content": format!("User: tell me about {topic}\nAgent: we talked about {topic} and the meeting notes"),
            "sessionId": format!("s{i}"), "turnIndex": 0, "dateMs": now - (8 - i as i64) * day })).collect();
        memory_index_batch(&mut conn, &rows, Some(&engine)).unwrap();
        let ids = |q: &str, params: &Value, engine: Option<&EmbeddingEngine>| -> Vec<String> {
            memory_search(&conn, q, params, &SynonymLookup::new(), engine).unwrap()
                .iter().map(|r| r["memId"].as_str().unwrap().to_string()).collect()
        };
        for q in ["meeting", "notes", "talked"] {
            assert_eq!(ids(q, &serde_json::json!({ "ignoreDate": true }), None).len(), 8, "every entry has {q}");
            for (params, room) in [
                (serde_json::json!({ "ignoreDate": true, "limit": 100 }), true),
                (serde_json::json!({ "from": now - 4 * day - day / 2, "to": now, "limit": 100 }), true),
                (serde_json::json!({ "ignoreDate": true, "limit": 3 }), false),
            ] {
                let keyword = ids(q, &params, None);
                let hybrid = ids(q, &params, Some(&engine));
                assert!(hybrid.len() >= keyword.len(), "{q} {params}: {hybrid:?} < {keyword:?}");
                if room {
                    assert!(keyword.iter().all(|id| hybrid.contains(id)), "{q} {params}: {hybrid:?} lacks some of {keyword:?}");
                }
            }
        }
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Keyword matches that score about 0 both ways are results too, after a match by meaning that
    /// scores higher: the words of the query are in 30 entries but past the embedding input, and one
    /// entry without the words is near it by meaning (#51; until then only that one was returned).
    #[test]
    fn memory_search_ranks_keyword_matches_scoring_about_0_after_a_match_by_meaning() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("merge-keeps-one");
        let now = chrono::Utc::now().timestamp_millis();
        let query = "plan the vacation itinerary";
        let long = format!("{} {query}", "rain tomorrow ".repeat(160));
        let turn = |i: i64, content: &str| serde_json::json!({ "memId": format!("turn:{i}"), "role": "session",
            "sessionId": "persistent_chat", "content": content, "dateMs": now - i, "turnIndex": i });
        let mut rows: Vec<Value> = (0..30).map(|i| turn(i, &long)).collect();
        rows.extend((30..40).map(|i| turn(i, "rain tomorrow")));
        rows.push(turn(40, "Here is the vacation itinerary"));
        memory_index_batch(&mut conn, &rows, Some(&engine)).unwrap();
        let params = serde_json::json!({ "ignoreDate": true, "limit": 100 });
        let found: Vec<String> = memory_search(&conn, query, &params, &SynonymLookup::new(), Some(&engine)).unwrap()
            .iter().map(|r| r["memId"].as_str().unwrap().to_string()).collect();
        let mut expected = vec!["turn:40".to_string()];
        expected.extend((0..30).map(|i| format!("turn:{i}")));
        assert_eq!(found, expected, "the match by meaning first, then the keyword matches newest first");
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Equal memory matches (the same text, so the same score both ways) come newer first, whatever
    /// order they were written in, and the limit keeps the newest of them.
    #[test]
    fn memory_search_puts_equal_matches_newer_first() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("equal-newer-first");
        let hour = 3_600_000;
        let now = chrono::Utc::now().timestamp_millis();
        let turn = |id: String, content: &str, date_ms: i64, i: i64| serde_json::json!({ "memId": id, "role": "session",
            "sessionId": "persistent_chat", "content": content, "dateMs": date_ms, "turnIndex": i });
        let ages = [5, 2, 7, 0, 3, 6, 1, 4];
        let mut rows: Vec<Value> = ages.iter().enumerate().map(|(i, &h)| turn(format!("same-{h}"), "the quarterly budget review", now - h * hour, i as i64)).collect();
        rows.extend((0..20).map(|i| turn(format!("other-{i}"), "rain tomorrow", now - (100 + i) * hour, 8 + i)));
        memory_index_batch(&mut conn, &rows, Some(&engine)).unwrap();
        let search_with = |limit: i64| memory_search(&conn, "quarterly budget review", &serde_json::json!({ "ignoreDate": true, "limit": limit }), &SynonymLookup::new(), Some(&engine)).unwrap();
        let ids = |results: &[Value]| -> Vec<String> { results.iter().map(|r| r["memId"].as_str().unwrap().to_string()).collect() };
        let all = search_with(100);
        let newest_first: Vec<String> = (0..8).map(|h| format!("same-{h}")).collect();
        assert_eq!(ids(&all[..8]), newest_first);
        assert!(all[..8].iter().all(|r| r["rank"] == all[0]["rank"]), "an exact tie");
        assert_eq!(ids(&search_with(3)), newest_first[..3]);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Memory search puts the best match first, before a newer weaker one (it has no date sort).
    #[test]
    fn memory_search_puts_the_best_match_before_a_newer_weaker_one() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("best-before-newer");
        let hour = 3_600_000;
        let now = chrono::Utc::now().timestamp_millis();
        let turn = |id: String, content: &str, date_ms: i64, i: i64| serde_json::json!({ "memId": id, "role": "session",
            "sessionId": "persistent_chat", "content": content, "dateMs": date_ms, "turnIndex": i });
        let mut rows: Vec<Value> = (0..4).map(|i| turn(format!("best-{i}"), "the quarterly budget review", now - (10 + i) * hour, i)).collect();
        rows.push(turn("weak-new".to_string(), "the quarterly budget", now, 4));
        rows.extend((0..20).map(|i| turn(format!("other-{i}"), "rain tomorrow", now - (100 + i) * hour, 5 + i)));
        memory_index_batch(&mut conn, &rows, Some(&engine)).unwrap();
        let found: Vec<String> = memory_search(&conn, "quarterly budget review", &serde_json::json!({ "ignoreDate": true, "limit": 100 }), &SynonymLookup::new(), Some(&engine))
            .unwrap().iter().map(|r| r["memId"].as_str().unwrap().to_string()).collect();
        assert_eq!(found[..5], ["best-0", "best-1", "best-2", "best-3", "weak-new"]);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// With `marks`, a memory search marks its matches with U+0001/U+0002, and a `previewChars` cut
    /// of the text or the snippet ends with the producer's `…`; a result shorter than the cut is
    /// whole, with no `…`.
    #[test]
    fn memory_search_marks_and_ends_a_cut_with_an_ellipsis_when_asked() {
        let (dir, mut conn) = temp_memory_db("marks");
        let now = chrono::Utc::now().timestamp_millis();
        let long = format!("[USER]: 日本語 plan {}", "word ".repeat(50));
        let rows = [
            serde_json::json!({ "memId": "turn:long", "role": "session", "content": long, "sessionId": "persistent_chat", "turnIndex": 0, "dateMs": now }),
            serde_json::json!({ "memId": "turn:short", "role": "session", "content": "plan ok", "sessionId": "persistent_chat", "turnIndex": 1, "dateMs": now - 1_000 }),
        ];
        memory_index_batch(&mut conn, &rows, None).unwrap();
        let synonyms = SynonymLookup::new();
        let search = |q: &str, params: Value| {
            let mut results = memory_search(&conn, q, &params, &synonyms, None).unwrap();
            results.sort_by(|a, b| a["memId"].as_str().cmp(&b["memId"].as_str()));
            results
        };
        let plain = search("plan", serde_json::json!({ "ignoreDate": true }));
        let marked = search("plan", serde_json::json!({ "ignoreDate": true, "marks": true }));
        for (p, m) in plain.iter().zip(&marked) {
            let (p, m) = (p["snippet"].as_str().unwrap(), m["snippet"].as_str().unwrap());
            assert!(p.contains("[plan]") && m.contains("\u{1}plan\u{2}") && !m.contains("[plan]"), "{m:?}");
            assert_eq!(m.replace('\u{1}', "[").replace('\u{2}', "]"), p);
        }
        for q in ["", "plan"] {
            let cut = search(q, serde_json::json!({ "ignoreDate": true, "marks": true, "previewChars": 10 }));
            assert_eq!(cut[0]["memId"], "turn:long");
            assert_eq!(cut[0]["content"], "[USER]: 日本…", "{q:?}");
            assert_eq!(cut[1]["content"], "plan ok", "{q:?}");
            let unmarked = search(q, serde_json::json!({ "ignoreDate": true, "previewChars": 10 }));
            assert_eq!(unmarked[0]["content"], "[USER]: 日本", "{q:?}");
        }
        let snippet = search("plan", serde_json::json!({ "ignoreDate": true, "marks": true, "previewChars": 3 }))[0]["snippet"].clone();
        let whole = marked[0]["snippet"].as_str().unwrap();
        assert_eq!(snippet, format!("{}…", whole.chars().take(3).collect::<String>()).as_str());
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The hybrid path marks as the keyword path does: the candidates write the marks they are given,
    /// and a search with the model (the path the add-on takes once turns have vectors) asks for them
    /// with `marks` and only then.
    #[test]
    fn memory_hybrid_search_marks_matches_with_controls_only_when_asked() {
        let (dir, mut conn) = temp_memory_db("hybrid-marks");
        let now = chrono::Utc::now().timestamp_millis();
        let rows: Vec<Value> = (0..24).map(|i| {
            let content = if i < 4 { format!("the quarterly budget plan, item {i}") } else { format!("rain tomorrow and the weather, note {i}") };
            serde_json::json!({ "memId": format!("turn:{i}"), "role": "session", "content": content, "sessionId": "persistent_chat", "turnIndex": i, "dateMs": now - i })
        }).collect();
        let engine = embedding_engine();
        memory_index_batch(&mut conn, &rows, engine.as_ref()).unwrap();
        let marked = memory_search_fts_candidates(&conn, "budget", None, None, 100, SnippetMarks::Controls).unwrap();
        let plain = memory_search_fts_candidates(&conn, "budget", None, None, 100, SnippetMarks::Brackets).unwrap();
        assert_eq!(marked.len(), 4);
        for (m, p) in marked.iter().zip(&plain) {
            assert!(m.snippet.contains("\u{1}budget\u{2}") && !m.snippet.contains("[budget]"), "{:?}", m.snippet);
            assert_eq!(m.snippet.replace('\u{1}', "[").replace('\u{2}', "]"), p.snippet);
        }
        let Some(engine) = engine else {
            println!("memory_hybrid_search_marks_matches_with_controls_only_when_asked: model not loaded, hybrid search skipped");
            drop(conn);
            let _ = std::fs::remove_dir_all(dir);
            return;
        };
        let search = |params: Value| -> Vec<String> {
            memory_search(&conn, "budget", &params, &SynonymLookup::new(), Some(&engine)).unwrap()
                .iter().filter_map(|r| r["snippet"].as_str().filter(|s| !s.is_empty()).map(str::to_string)).collect()
        };
        let marked = search(serde_json::json!({ "ignoreDate": true, "marks": true }));
        let plain = search(serde_json::json!({ "ignoreDate": true }));
        assert_eq!((marked.len(), plain.len()), (4, 4));
        assert!(marked.iter().all(|s| s.contains("\u{1}budget\u{2}") && !s.contains("[budget]")), "{marked:?}");
        assert!(plain.iter().all(|s| s.contains("[budget]") && !s.contains('\u{1}')), "{plain:?}");
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// `readSources` for memory: each memId's whole `content` in request order, `missing` for one not
    /// stored, `tooLong` (no text) past `maxUnits` UTF-16 units.
    #[test]
    fn read_memory_sources_returns_each_turns_content_or_why_not() {
        let (dir, mut conn) = temp_memory_db("sources");
        let now = chrono::Utc::now().timestamp_millis();
        let content = format!("[USER]: 😀 {}", "word ".repeat(30));
        let rows = [serde_json::json!({ "memId": "turn:a", "role": "session", "content": content, "sessionId": "persistent_chat", "turnIndex": 0, "dateMs": now })];
        memory_index_batch(&mut conn, &rows, None).unwrap();
        let units = content.encode_utf16().count();
        let reply = read_memory_sources(&conn, &["turn:gone", "turn:a"], units).unwrap();
        assert_eq!(reply, serde_json::json!({ "ok": true, "next": null, "results": [
            { "memId": "turn:gone", "missing": true },
            { "memId": "turn:a", "content": content },
        ] }));
        assert_eq!(read_memory_sources(&conn, &["turn:a"], units - 1).unwrap()["results"][0], serde_json::json!({ "memId": "turn:a", "tooLong": true }));
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The entries a test row hides: each id stands in its content as `[CODE_<id>]`.
    fn entries(ids: &[&str]) -> Value {
        Value::Array(ids.iter().map(|id| serde_json::json!({ "kind": "CODE", "id": id, "value": format!("value-of-{id}") })).collect())
    }

    fn privacy_row(id: &str, content: &str, date_ms: i64, turn: i64, values: Option<Value>) -> Value {
        let mut row = serde_json::json!({ "memId": id, "role": "session", "sessionId": "persistent_chat",
            "content": content, "dateMs": date_ms, "turnIndex": turn });
        if let Some(values) = values {
            row["privacyValues"] = values;
        }
        row
    }

    fn stored_entries(conn: &Connection) -> Vec<Option<String>> {
        conn.prepare("SELECT privacyValues FROM memory_meta ORDER BY rowid").unwrap()
            .query_map([], |r| r.get(0)).unwrap()
            .collect::<Result<_, _>>().unwrap()
    }

    /// Every result builder that answers without the model (the listing, a search by keyword, a read
    /// by time) returns a row's entries as it stored them, and a row with none gets no field.
    #[test]
    fn every_result_without_the_model_returns_the_rows_entries() {
        let (dir, mut conn) = temp_memory_db("privacy-values");
        let now = chrono::Utc::now().timestamp_millis();
        let rows = [
            privacy_row("hides", "[USER]: my door code is [CODE_jeb8351j14]\n\n[AGENT]: noted", now, 0, Some(entries(&["jeb8351j14"]))),
            privacy_row("plain", "[USER]: my door is blue\n\n[AGENT]: noted", now + 1, 1, None),
        ];
        memory_index_batch(&mut conn, &rows, None).unwrap();
        let check = |results: &[Value], builder: &str| {
            let by_id = |id: &str| results.iter().find(|r| r["memId"] == id).unwrap_or_else(|| panic!("{builder}: no {id}"));
            assert_eq!(by_id("hides")["privacyValues"], entries(&["jeb8351j14"]), "{builder}");
            assert!(by_id("plain").get("privacyValues").is_none(), "{builder}");
        };
        let synonyms = SynonymLookup::new();
        let params = serde_json::json!({ "ignoreDate": true });
        check(&memory_search(&conn, "", &params, &synonyms, None).unwrap(), "listing");
        check(&memory_search(&conn, "door", &params, &synonyms, None).unwrap(), "keyword");
        check(&memory_read_by_timestamp(&conn, now, 10).unwrap(), "read by time");
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// With the model loaded, a hybrid result (keyword and meaning) and a result by meaning alone
    /// return the row's entries too.
    #[test]
    fn hybrid_and_meaning_only_results_return_the_rows_entries() {
        let Some(engine) = embedding_engine() else { return };
        let (dir, mut conn) = temp_memory_db("privacy-values-hybrid");
        let now = chrono::Utc::now().timestamp_millis();
        let row = privacy_row("found", "Here is the vacation itinerary, booking [CODE_jeb8351j14]", now, 0, Some(entries(&["jeb8351j14"])));
        memory_index_batch(&mut conn, &[row], Some(&engine)).unwrap();
        let params = serde_json::json!({ "ignoreDate": true });
        for (q, by_meaning) in [("vacation itinerary", false), ("plan the vacation itinerary", true)] {
            let results = memory_search(&conn, q, &params, &SynonymLookup::new(), Some(&engine)).unwrap();
            assert_eq!(results.len(), 1, "{q}");
            assert_eq!(results[0]["snippet"] == "", by_meaning, "{q}");
            assert_eq!(results[0]["privacyValues"], entries(&["jeb8351j14"]), "{q}");
        }
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The index keeps only entries with a string kind, id and value, and only those fields; a row
    /// with none left, an empty list or no list stores NULL.
    #[test]
    fn index_keeps_only_well_formed_entries() {
        let (dir, mut conn) = temp_memory_db("privacy-values-shape");
        let now = chrono::Utc::now().timestamp_millis();
        let mixed = serde_json::json!([
            { "kind": "CODE", "id": "jeb8351j14", "value": "482193", "extra": 1 },
            { "kind": "CODE", "id": 7, "value": "482193" },
            { "kind": "CODE", "id": "y0ecdrzxvr" },
            "jeb8351j14",
            null,
        ]);
        let rows = [
            privacy_row("mixed", "a", now, 0, Some(mixed)),
            privacy_row("none-left", "b", now, 1, Some(serde_json::json!([{ "kind": 1, "id": "x", "value": "y" }]))),
            privacy_row("empty", "c", now, 2, Some(serde_json::json!([]))),
            privacy_row("not-a-list", "d", now, 3, Some(serde_json::json!({ "kind": "CODE" }))),
            privacy_row("absent", "e", now, 4, None),
        ];
        memory_index_batch(&mut conn, &rows, None).unwrap();
        let stored = stored_entries(&conn);
        assert_eq!(stored[0].as_deref(), Some(r#"[{"id":"jeb8351j14","kind":"CODE","value":"482193"}]"#));
        assert_eq!(stored[1..], [None, None, None, None]);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A memory written before the column gets it on open: its rows are kept and come back with no
    /// entries, and a row indexed after holds its own. Opening again changes nothing.
    #[test]
    fn an_existing_memory_gains_the_column_on_open() {
        let (dir, mut conn) = temp_memory_db("privacy-values-migration");
        conn.execute_batch("ALTER TABLE memory_meta DROP COLUMN privacyValues").unwrap();
        let now = chrono::Utc::now().timestamp_millis();
        // Written as a helper without the column writes it.
        memory_index_batch_without_entries(&mut conn, &privacy_row("old", "[USER]: old turn", now, 0, None));
        drop(conn);
        let (_path, mut conn) = open_or_create_memory_db(&dir).unwrap();
        let columns: Vec<String> = conn.prepare("SELECT name FROM pragma_table_info('memory_meta')").unwrap()
            .query_map([], |r| r.get(0)).unwrap().collect::<Result<_, _>>().unwrap();
        assert_eq!(columns, ["rowid", "dateMs", "sessionId", "turnIndex", "privacyValues"]);
        memory_index_batch(&mut conn, &[privacy_row("new", "[USER]: new [CODE_jeb8351j14]", now + 1, 1, Some(entries(&["jeb8351j14"])))], None).unwrap();
        let results = memory_search(&conn, "", &serde_json::json!({ "ignoreDate": true }), &SynonymLookup::new(), None).unwrap();
        let ids: Vec<&str> = results.iter().map(|r| r["memId"].as_str().unwrap()).collect();
        assert_eq!(ids, ["new", "old"]);
        assert_eq!(results[0]["privacyValues"], entries(&["jeb8351j14"]));
        assert!(results[1].get("privacyValues").is_none());
        drop(conn);
        let (_path, conn) = open_or_create_memory_db(&dir).unwrap();
        assert_eq!(stored_entries(&conn).len(), 2);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The INSERT a helper without the column runs.
    fn memory_index_batch_without_entries(conn: &mut Connection, row: &Value) {
        conn.execute("INSERT INTO memory_ids (memId) VALUES (?1)", params![row["memId"].as_str().unwrap()]).unwrap();
        let rowid = conn.last_insert_rowid();
        conn.execute("INSERT INTO memory_fts (rowid, memId, role, content, sessionId) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![rowid, row["memId"].as_str(), row["role"].as_str(), row["content"].as_str(), row["sessionId"].as_str()]).unwrap();
        conn.execute("INSERT INTO memory_meta (rowid, dateMs, sessionId, turnIndex) VALUES (?1, ?2, ?3, ?4)",
            params![rowid, row["dateMs"].as_i64(), row["sessionId"].as_str(), row["turnIndex"].as_i64()]).unwrap();
    }

    /// A row's entries go with it: remove, trim and clear leave none behind.
    #[test]
    fn remove_trim_and_clear_leave_no_entry() {
        let (dir, mut conn) = temp_memory_db("privacy-values-delete");
        let now = chrono::Utc::now().timestamp_millis();
        let filler = "planning notes for the quarterly review meeting ".repeat(40);
        let rows: Vec<Value> = (0..20)
            .map(|i| privacy_row(&format!("turn:{i}"), &format!("[USER]: code [CODE_jeb8351j{i:02}] {filler}"), now + i, i,
                Some(entries(&[&format!("jeb8351j{i:02}")]))))
            .collect();
        memory_index_batch(&mut conn, &rows, None).unwrap();
        let held = |conn: &Connection| -> i64 {
            conn.query_row("SELECT COUNT(*) FROM memory_meta WHERE privacyValues IS NOT NULL", [], |r| r.get(0)).unwrap()
        };
        assert_eq!(held(&conn), 20);
        assert_eq!(memory_remove_batch(&mut conn, &[serde_json::json!("turn:0"), serde_json::json!("turn:1")]).unwrap(), 2);
        assert_eq!(held(&conn), 18);
        let before = memory_used_bytes(&conn).unwrap();
        let trimmed = memory_trim_to_bytes(&mut conn, before / 2, budget()).unwrap();
        assert!(trimmed.removed > 0);
        let kept: i64 = conn.query_row("SELECT COUNT(*) FROM memory_meta", [], |r| r.get(0)).unwrap();
        assert_eq!(held(&conn), kept);
        let path = memory_db_path(&dir);
        let (conn, deleted) = memory_clear_rebuild_standalone(&path, conn).unwrap();
        deleted.unwrap();
        assert_eq!(held(&conn), 0);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The entries are in no index and no search reads them: a search by a hidden value finds
    /// nothing, while a search by its id finds the row that holds the id.
    #[test]
    fn entries_are_never_indexed() {
        let (dir, mut conn) = temp_memory_db("privacy-values-index");
        let now = chrono::Utc::now().timestamp_millis();
        let row = privacy_row("hides", "[USER]: my door code is [CODE_jeb8351j14]", now, 0,
            Some(serde_json::json!([{ "kind": "CODE", "id": "jeb8351j14", "value": "zebracorn482193" }])));
        memory_index_batch(&mut conn, &[row], None).unwrap();
        let indexed: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND sql LIKE '%privacyValues%'", [], |r| r.get(0)).unwrap();
        assert_eq!(indexed, 0);
        let synonyms = SynonymLookup::new();
        let params = serde_json::json!({ "ignoreDate": true });
        assert!(memory_search(&conn, "zebracorn482193", &params, &synonyms, None).unwrap().is_empty());
        let by_id = memory_search(&conn, "jeb8351j14", &params, &synonyms, None).unwrap();
        assert_eq!(by_id.len(), 1);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// With `previewChars`, a result keeps only the entries whose id its cut text still shows (in any
    /// letter case), and none at all when the cut shows no id.
    #[test]
    fn a_preview_keeps_only_the_entries_it_shows() {
        let (dir, mut conn) = temp_memory_db("privacy-values-preview");
        let now = chrono::Utc::now().timestamp_millis();
        let content = format!("[USER]: [CODE_AAAAAAAAAA] then {} [CODE_bbbbbbbbbb]", "x".repeat(200));
        let rows = [
            privacy_row("both", &content, now, 0, Some(entries(&["aaaaaaaaaa", "bbbbbbbbbb"]))),
            privacy_row("late", &format!("[USER]: {} [CODE_cccccccccc]", "y".repeat(200)), now - 1, 1, Some(entries(&["cccccccccc"]))),
        ];
        memory_index_batch(&mut conn, &rows, None).unwrap();
        let list = |params: Value| memory_search(&conn, "", &params, &SynonymLookup::new(), None).unwrap();
        let cut = list(serde_json::json!({ "ignoreDate": true, "previewChars": 40 }));
        assert_eq!(cut[0]["memId"], "both");
        assert_eq!(cut[0]["privacyValues"], entries(&["aaaaaaaaaa"]));
        assert!(cut[1].get("privacyValues").is_none());
        let whole = list(serde_json::json!({ "ignoreDate": true }));
        assert_eq!(whole[0]["privacyValues"], entries(&["aaaaaaaaaa", "bbbbbbbbbb"]));
        assert_eq!(whole[1]["privacyValues"], entries(&["cccccccccc"]));
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Values have no maximum length (a link): 100 previews that each show ten 1 KB links would pass
    /// Thunderbird's 1 MiB cap with every shown entry, and stay under it with the entry budget. Rows
    /// keep their entries whole, in result order, while the budget lasts; later rows show their ids.
    #[test]
    fn a_preview_reply_with_long_values_stays_under_the_cap() {
        const THUNDERBIRD_REPLY_CAP: usize = 1 << 20;
        let (dir, mut conn) = temp_memory_db("privacy-values-long");
        let now = chrono::Utc::now().timestamp_millis();
        let link = format!("https://example.com/track?{}", "p".repeat(1000));
        let rows: Vec<Value> = (0..100)
            .map(|i| {
                let ids: Vec<String> = (0..10).map(|k| format!("{i:03}x{k:06}")).collect();
                let content = format!("[AGENT]: {}", ids.iter().map(|id| format!("[LINK_{id} example.com]")).collect::<Vec<_>>().join(" "));
                let values: Vec<Value> = ids.iter().map(|id| serde_json::json!({ "kind": "LINK", "id": id, "value": link })).collect();
                privacy_row(&format!("turn:{i}"), &content, now - i, i, Some(Value::Array(values)))
            })
            .collect();
        memory_index_batch(&mut conn, &rows, None).unwrap();
        let params = serde_json::json!({ "ignoreDate": true, "limit": 100, "previewChars": 400 });
        let results = memory_search(&conn, "", &params, &SynonymLookup::new(), None).unwrap();
        assert_eq!(results.len(), 100);
        // Every row's preview shows all ten of its links, so without the budget every entry would come back.
        let shown: usize = rows.iter().map(|row| row["privacyValues"].as_array().unwrap().iter().map(|e| e.to_string().len()).sum::<usize>()).sum();
        assert!(shown > THUNDERBIRD_REPLY_CAP);
        assert!(results.iter().all(|r| r["content"].as_str().unwrap().matches("[LINK_").count() == 10));
        let reply = serde_json::to_string(&results).unwrap().len();
        assert!(reply < THUNDERBIRD_REPLY_CAP, "reply {reply} bytes");
        let returned: usize = results.iter().filter_map(|r| r.get("privacyValues")).flat_map(|v| v.as_array().unwrap()).map(|e| e.to_string().len()).sum();
        assert!(returned <= config::memory::PREVIEW_ENTRY_BUDGET_BYTES);
        // Whole rows, the first ones first: each row has all ten entries or none.
        let kept: Vec<bool> = results.iter().map(|r| r.get("privacyValues").is_some()).collect();
        assert!(kept[0] && !kept[99]);
        assert!(kept.windows(2).all(|pair| pair[0] || !pair[1]), "{kept:?}");
        assert!(results.iter().filter_map(|r| r.get("privacyValues")).all(|v| v.as_array().unwrap().len() == 10));
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A keyword search's preview keeps an entry whose id shows only in the cut snippet (the window
    /// around the match), not in the cut content, which ends before it.
    #[test]
    fn a_preview_keeps_an_entry_whose_id_shows_only_in_the_snippet() {
        let (dir, mut conn) = temp_memory_db("privacy-values-snippet");
        let now = chrono::Utc::now().timestamp_millis();
        let content = format!("[USER]: {} zebrafish [CODE_dddddddddd] tail", "alpha ".repeat(60));
        memory_index_batch(&mut conn, &[privacy_row("far", &content, now, 0, Some(entries(&["dddddddddd"])))], None).unwrap();
        let found = memory_search(&conn, "zebrafish", &serde_json::json!({ "ignoreDate": true, "previewChars": 200 }),
            &SynonymLookup::new(), None).unwrap();
        assert_eq!(found.len(), 1);
        let shown = |field: &str| found[0][field].as_str().unwrap_or("").contains("dddddddddd");
        assert!(!shown("content"), "the cut content ends before the id: {}", found[0]["content"]);
        assert!(shown("snippet"), "the cut snippet holds the id: {}", found[0]["snippet"]);
        assert_eq!(found[0]["privacyValues"], entries(&["dddddddddd"]));
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The writer's own reopen (after a failed open, and a clear's rebuild) opens through
    /// `init_memory_database`, not the start's open: an existing memory without the column gains it
    /// there too, and a row indexed after keeps its entries, read back through a reader.
    #[test]
    fn the_writers_reopen_gives_an_existing_memory_the_column() {
        let (dir, mut conn) = temp_memory_db("privacy-values-reopen");
        conn.execute_batch("ALTER TABLE memory_meta DROP COLUMN privacyValues").unwrap();
        let now = chrono::Utc::now().timestamp_millis();
        memory_index_batch_without_entries(&mut conn, &privacy_row("old", "[USER]: old turn", now, 0, None));
        drop(conn);
        let path = memory_db_path(&dir);
        let mut writer = open_memory_writer_connection(&path).unwrap();
        memory_index_batch(&mut writer, &[privacy_row("new", "[USER]: new [CODE_jeb8351j14]", now + 1, 1,
            Some(entries(&["jeb8351j14"])))], None).unwrap();
        let reader = open_read_only_memory_connection(&path).unwrap();
        let results = memory_search(&reader, "", &serde_json::json!({ "ignoreDate": true }), &SynonymLookup::new(), None).unwrap();
        let ids: Vec<&str> = results.iter().map(|r| r["memId"].as_str().unwrap()).collect();
        assert_eq!(ids, ["new", "old"]);
        assert_eq!(results[0]["privacyValues"], entries(&["jeb8351j14"]));
        assert!(results[1].get("privacyValues").is_none());
        drop(reader);
        drop(writer);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A listing of rows with many entries stays under Thunderbird's 1 MiB native-message cap with
    /// `previewChars`, where the whole rows' entries alone would pass it.
    #[test]
    fn a_preview_listing_with_many_entries_stays_under_the_cap() {
        const THUNDERBIRD_REPLY_CAP: usize = 1 << 20;
        let (dir, mut conn) = temp_memory_db("privacy-values-cap");
        let now = chrono::Utc::now().timestamp_millis();
        let rows: Vec<Value> = (0..50)
            .map(|i| {
                let ids: Vec<String> = (0..400).map(|k| format!("{i:03}x{k:06}")).collect();
                let content = format!("[USER]: turn {i} {}", ids.iter().map(|id| format!("[CODE_{id}]")).collect::<Vec<_>>().join(" "));
                let values: Vec<Value> = ids.iter().map(|id| serde_json::json!({ "kind": "CODE", "id": id, "value": "v".repeat(60) })).collect();
                privacy_row(&format!("turn:{i}"), &content, now - i, i, Some(Value::Array(values)))
            })
            .collect();
        memory_index_batch(&mut conn, &rows, None).unwrap();
        let reply = |params: Value| serde_json::to_string(&memory_search(&conn, "", &params, &SynonymLookup::new(), None).unwrap()).unwrap().len();
        assert!(reply(serde_json::json!({ "ignoreDate": true, "limit": 50 })) > THUNDERBIRD_REPLY_CAP);
        let params = serde_json::json!({ "ignoreDate": true, "limit": 50, "previewChars": 200 });
        assert!(reply(params.clone()) < THUNDERBIRD_REPLY_CAP / 8);
        // The budget is charged only for the entries a preview shows: every row keeps exactly the
        // entries whose ids its cut content holds.
        let cut = memory_search(&conn, "", &params, &SynonymLookup::new(), None).unwrap();
        assert_eq!(cut.len(), 50);
        for row in &cut {
            let content = row["content"].as_str().unwrap();
            let kept: Vec<&str> = row["privacyValues"].as_array().unwrap().iter().map(|e| e["id"].as_str().unwrap()).collect();
            let shown: Vec<&str> = content.split("[CODE_").skip(1).filter_map(|rest| rest.split_once(']').map(|(id, _)| id)).collect();
            assert!(!shown.is_empty());
            assert_eq!(kept, shown, "{}", row["memId"]);
        }
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The debug sample is the newest entries, newest first (one written later before one of the same
    /// time), each with the start of its text: ten entries of any length stay far below the
    /// native-message cap (#32). Only the entries it returns are read from `memory_fts`.
    #[test]
    fn the_debug_sample_is_the_start_of_the_newest_entries() {
        let (dir, mut conn) = temp_memory_db("debug-sample");
        let limit = config::sqlite::SEARCH_DEBUG_SAMPLE_LIMIT as usize;
        let max = config::sqlite::DEBUG_SAMPLE_PREVIEW_CHARS;
        let now = chrono::Utc::now().timestamp_millis();
        let long = "é".repeat(200_000);
        // The older an entry, the later it is written; the two newest share a time.
        let rows: Vec<Value> = (0..limit + 5)
            .rev()
            .map(|age| serde_json::json!({
                "memId": format!("turn:{age}"), "role": "session", "sessionId": "s", "turnIndex": 0,
                "content": if age == 1 { "short é".to_string() } else { long.clone() },
                "dateMs": now - age.max(1) as i64 * 1000,
            }))
            .collect();
        memory_index_batch(&mut conn, &rows, None).unwrap();

        let sample = memory_debug_sample(&conn).unwrap();
        let ids: Vec<&str> = sample.iter().map(|row| row["memId"].as_str().unwrap()).collect();
        assert_eq!(ids, (0..limit).map(|age| format!("turn:{age}")).collect::<Vec<_>>());
        for (age, row) in sample.iter().enumerate() {
            let expected = if age == 1 { "short é".to_string() } else { "é".repeat(max) };
            assert_eq!(*row, serde_json::json!({
                "memId": format!("turn:{age}"), "role": "session", "content": expected, "dateMs": now - age.max(1) as i64 * 1000,
            }));
        }

        let plan: Vec<String> = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {MEMORY_DEBUG_SAMPLE_SQL}")).unwrap()
            .query_map(params![limit as i64], |r| r.get(3)).unwrap()
            .collect::<Result<_, _>>().unwrap();
        // The entries by the date index, then one memory_fts row each ("0:=" is a lookup by rowid).
        assert_eq!(plan, ["SCAN meta USING COVERING INDEX memory_meta_dateMs", "SCAN fts VIRTUAL TABLE INDEX 0:="]);
        let _ = std::fs::remove_dir_all(dir);
    }
}
