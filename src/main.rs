/* This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

mod config;
mod embeddings;
mod fts;
mod install_paths;
mod logging;
mod native_messaging;
mod protocol;
mod self_update;
mod update_signature;

use std::collections::HashSet;
use std::io::{stdin, stdout, Stdin, Stdout, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex, MutexGuard, PoisonError};

use anyhow::{bail, Context};
use rusqlite::Connection;
use serde_json::Value;

use crate::embeddings::engine::EmbeddingEngine;
use crate::fts::db::{DbState, open_or_create_db};
use crate::fts::memory_db;
use crate::fts::synonyms::SynonymLookup;

fn main() {
    if let Err(e) = real_main() {
        // Keep stderr noisy for user bug reports; logs also go to file.
        eprintln!("[TabMail FTS] fatal error: {e:?}");
        log::error!("Fatal error: {:?}", e);
        std::process::exit(1);
    }
}

fn real_main() -> anyhow::Result<()> {
    // `--log-dir <absolute path>`: the caller names the log folder. It is an
    // argument, not an init parameter, because logging starts before the first message.
    let args: Vec<String> = std::env::args().collect();
    // Which binary file this process runs from, before anything can replace it: `hello` writes
    // this build's notices only while the file at the helper's path is still this one (#62).
    self_update::remember_started_binary();
    // An updater reads a downloaded helper's notices this way (#62). It runs before logging and
    // touches no files.
    if args.len() == 2 && args[1] == config::update::PRINT_NOTICES_ARG {
        stdout().write_all(self_update::THIRD_PARTY_NOTICES.as_bytes())?;
        stdout().flush()?;
        return Ok(());
    }
    // `--log-level <level>`: the file log's level ("off" writes none), so a
    // caller whose policy keeps user content out of logs can turn it off.
    // `--log-dir=<path>` and `--log-level=<level>` are not the documented form;
    // refusing them keeps a slip from logging into the default folder.
    if args.iter().any(|a| a.starts_with("--log-dir=") || a.starts_with("--log-level=")) {
        anyhow::bail!("--log-dir and --log-level take their value as the next argument");
    }
    let log_dir = match args.iter().any(|a| a == "--log-dir") {
        true => Some(parse_absolute_dir(read_arg_value(&args, "--log-dir").as_deref(), "--log-dir")?),
        false => None,
    };
    let log_level = match args.iter().any(|a| a == "--log-level") {
        true => match read_arg_value(&args, "--log-level") {
            Some(v) if config::logging::LOG_LEVELS.contains(&v.as_str()) => v,
            v => anyhow::bail!("--log-level must be one of {:?}, got {v:?}", config::logging::LOG_LEVELS),
        },
        false => config::logging::DEFAULT_LOG_LEVEL.to_string(),
    };
    logging::init_logging(log_dir.as_deref(), &log_level)?;

    // Special mode used by Windows self-update: run as a short-lived helper that swaps files.
    // This must happen BEFORE we start native-messaging framing.
    if let Some(apply) = self_update::parse_apply_update_args(&args)? {
        return self_update::apply_update_mode(&apply.target, &apply.staged, &apply.staged_notices);
    }

    // Register sqlite-vec as an auto-extension before any DB connections are opened.
    // This makes vec0 virtual tables available in all connections.
    unsafe {
        rusqlite::ffi::sqlite3_auto_extension(Some(std::mem::transmute(
            sqlite_vec::sqlite3_vec_init as *const (),
        )));
    }

    log::info!("=== TabMail FTS Helper Started ===");
    log::info!("Waiting for messages from Thunderbird extension...");

    let mut state = DbState::new();
    let mut in_stream = stdin();
    let mut out_stream = stdout();

    // ========================================================================
    // Phase A: Pre-init (single-threaded)
    // Handle hello, updateCheck, updateRequest, and init before spawning threads.
    // ========================================================================
    let mut message_count: u64 = 0;
    loop {
        let req = match native_messaging::read_message(&mut in_stream) {
            Ok(Some(r)) => r,
            Ok(None) => {
                log::info!("EOF during pre-init after {} messages, exiting", message_count);
                return Ok(());
            }
            Err(e) => {
                log::error!("Error reading message during pre-init: {:?}", e);
                return Ok(());
            }
        };

        message_count += 1;
        log::info!(
            "Pre-init message #{}: {} (id: {})",
            message_count,
            req.method,
            req.id
        );

        match req.method.as_str() {
            "hello" => {
                let resp = handle_hello(&req.id, &req.params)?;
                native_messaging::write_json(&mut out_stream, &resp)?;
            }
            "updateCheck" => {
                let resp = response_or_error(&req.id, handle_update_check(&req.id, &req.params));
                native_messaging::write_json(&mut out_stream, &resp)?;
            }
            "updateRequest" => {
                let resp = response_or_error(&req.id, handle_update_request(&req.id, &req.params));
                native_messaging::write_json(&mut out_stream, &resp)?;
                // updateRequest with success means process should exit for restart
                if resp.get("result").and_then(|r| r.get("success")).and_then(|v| v.as_bool()).unwrap_or(false) {
                    log::info!("Update successful, exiting to allow restart with new version");
                    return Ok(());
                }
            }
            "init" => {
                let resp = handle_init(&mut state, &req.id, &req.params)?;
                native_messaging::write_json(&mut out_stream, &resp)?;
                // A rejected init (invalid parameters) opened nothing; wait for another.
                if resp.get("error").is_some() {
                    continue;
                }
                // init done — transition to Phase B (multi-threaded)
                break;
            }
            other => {
                let err = serde_json::json!({ "id": req.id, "error": format!("Must call 'init' first, got '{other}'") });
                native_messaging::write_json(&mut out_stream, &err)?;
            }
        }
    }

    // ========================================================================
    // Phase B: Multi-threaded operation
    // Reader thread (read-only ops) + Writer thread (write ops) + Main (stdin dispatch)
    // ========================================================================
    run_multi_threaded(state, in_stream, out_stream, message_count)
}

// ============================================================================
// Thread types and dispatch
// ============================================================================

/// Message sent from main thread to reader/writer threads.
struct ThreadMessage {
    method: String,
    id: String,
    params: Value,
}

enum MethodTarget {
    Reader,
    Writer,
    Unknown,
}

fn classify_method(method: &str) -> MethodTarget {
    match method {
        // Read-only email operations
        "search" | "stats" | "filterNewMessages" | "getMessageByMsgId" | "getAttachmentFlags"
        | "findByHeaderMessageId" | "queryByDateRange" | "debugSample"
        | "countMsgIdRange" | "fingerprintMsgIdRange" | "listMsgIdRange"
        | "listFolderMembership" | "listFolderMembershipState"
        | "folderMembershipSummary" | "readSources" => MethodTarget::Reader,

        // Read-only memory operations
        "memorySearch" | "memoryStats" | "memoryDebugSample" | "memoryRead" => MethodTarget::Reader,

        // Write email operations
        "indexBatch" | "removeBatch" | "optimize" | "clear"
        | "rebuildEmbeddingsStart" | "rebuildEmbeddingsBatch"
        | "assignFolderMembershipBatch" => MethodTarget::Writer,

        // Write memory operations
        "memoryIndexBatch" | "memoryRemoveBatch" | "memoryClear" | "memoryTrim" => MethodTarget::Writer,

        _ => MethodTarget::Unknown,
    }
}

fn run_multi_threaded(
    state: DbState,
    mut in_stream: Stdin,
    out_stream: Stdout,
    mut message_count: u64,
) -> anyhow::Result<()> {
    // Extract resources from init state
    let email_db_path = state.db_path.context("email DB path missing after init")?;
    let memory_db_path = state.memory_db_path.context("memory DB path missing after init")?;
    let writer_email_conn = state.conn.context("email conn missing after init")?;
    let writer_memory_conn = state.memory_conn.context("memory conn missing after init")?;
    let writer_known_years = state.known_years;
    let engine: Option<Arc<EmbeddingEngine>> = state.embedding_engine.map(Arc::new);
    let synonyms = Arc::new(state.synonyms);

    // Read-only connections for the reader thread. The writer locks one for the whole of a
    // clear, to close it before the files are deleted and open it again after.
    let reader_email_conn = Arc::new(Mutex::new(crate::fts::db::open_read_only_connection(&email_db_path)?));
    // A memory that cannot be opened is left closed, as at init: the reader opens it again at each request.
    let reader_memory_conn = match memory_db::open_read_only_memory_connection(&memory_db_path) {
        Ok(conn) => conn,
        Err(e) => {
            log::warn!("Reader's memory connection left closed, it could not be opened: {:?}", e);
            Connection::open_in_memory()?
        }
    };
    let reader_memory_conn = Arc::new(Mutex::new(reader_memory_conn));

    // Shared stdout for writing responses from both threads
    let shared_stdout: Arc<Mutex<dyn Write + Send>> = Arc::new(Mutex::new(out_stream));

    // Channels: main → reader, main → writer
    let (reader_tx, reader_rx) = mpsc::channel::<ThreadMessage>();
    let (writer_tx, writer_rx) = mpsc::channel::<ThreadMessage>();
    let idle = IdleWork::new();
    let writer_tx = WriterSender { tx: writer_tx, client_gone: Arc::clone(&idle.client_gone) };

    // Spawn reader thread
    let reader_handle = {
        let stdout = Arc::clone(&shared_stdout);
        let engine = engine.clone();
        let synonyms = Arc::clone(&synonyms);
        let email_path = email_db_path.clone();
        let memory_path = memory_db_path.clone();
        let email_conn = Arc::clone(&reader_email_conn);
        let memory_conn = Arc::clone(&reader_memory_conn);

        std::thread::Builder::new()
            .name("fts-reader".to_string())
            .spawn(move || {
                reader_thread_main(
                    reader_rx,
                    email_conn,
                    memory_conn,
                    engine,
                    synonyms,
                    stdout,
                    email_path,
                    memory_path,
                );
            })?
    };

    // Spawn writer thread
    let writer_handle = {
        let stdout = Arc::clone(&shared_stdout);
        let engine = engine.clone();
        let email_path = email_db_path.clone();
        let memory_path = memory_db_path.clone();
        let reader_email_conn = Arc::clone(&reader_email_conn);
        let reader_memory_conn = Arc::clone(&reader_memory_conn);

        std::thread::Builder::new()
            .name("fts-writer".to_string())
            .spawn(move || {
                writer_thread_main(
                    writer_rx,
                    writer_email_conn,
                    writer_memory_conn,
                    writer_known_years,
                    engine,
                    stdout,
                    email_path,
                    memory_path,
                    reader_email_conn,
                    reader_memory_conn,
                    idle,
                );
            })?
    };

    // Only the threads hold the reader's connections from here on.
    drop(reader_email_conn);
    drop(reader_memory_conn);
    log::info!("Multi-threaded mode active: reader + writer threads spawned");

    // Main thread: stdin dispatch loop
    loop {
        let req = match native_messaging::read_message(&mut in_stream) {
            Ok(Some(r)) => r,
            Ok(None) => {
                log::info!("EOF after {} messages, shutting down", message_count);
                break;
            }
            Err(e) => {
                log::error!("Error reading message: {:?}", e);
                break;
            }
        };

        message_count += 1;
        log::info!(
            "Dispatching message #{}: {} (id: {})",
            message_count,
            req.method,
            req.id
        );

        // Handle update methods on main thread (stateless, no DB needed).
        // These can arrive post-init when the user triggers a manual update check.
        match req.method.as_str() {
            "updateCheck" => {
                let resp = response_or_error(&req.id, handle_update_check(&req.id, &req.params));
                let mut out = shared_stdout.lock().unwrap();
                native_messaging::write_json(&mut *out, &resp)?;
                continue;
            }
            "updateRequest" => {
                let resp = response_or_error(&req.id, handle_update_request(&req.id, &req.params));
                let mut out = shared_stdout.lock().unwrap();
                native_messaging::write_json(&mut *out, &resp)?;
                if resp.get("result").and_then(|r| r.get("success")).and_then(|v| v.as_bool()).unwrap_or(false) {
                    log::info!("Update successful, exiting to allow restart with new version");
                    break;
                }
                continue;
            }
            _ => {}
        }

        let msg = ThreadMessage {
            method: req.method.clone(),
            id: req.id.clone(),
            params: req.params,
        };

        match classify_method(&req.method) {
            MethodTarget::Reader => {
                if reader_tx.send(msg).is_err() {
                    log::error!("Reader thread channel closed");
                    break;
                }
            }
            MethodTarget::Writer => {
                if writer_tx.send(msg).is_err() {
                    log::error!("Writer thread channel closed");
                    break;
                }
            }
            MethodTarget::Unknown => {
                let err =
                    serde_json::json!({ "id": req.id, "error": format!("Unknown method: {}", req.method) });
                let mut out = shared_stdout.lock().unwrap();
                let _ = native_messaging::write_json(&mut *out, &err);
            }
        }
    }

    // Shutdown: drop senders so threads exit their recv() loops
    drop(reader_tx);
    drop(writer_tx);
    let _ = reader_handle.join();
    let _ = writer_handle.join();

    log::info!("=== TabMail FTS Helper Stopped ===");
    Ok(())
}

// ============================================================================
// Reader thread
// ============================================================================

/// A connection shared by the reader and the writer's clear. A panic while it was held
/// leaves the connection itself usable, so the lock is taken regardless.
fn lock_conn(conn: &Mutex<Connection>) -> MutexGuard<'_, Connection> {
    conn.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whether `conn` is the in-memory stand-in a clear puts in a connection's place while it
/// replaces the files (or init in place of a memory it could not open), rather than a connection
/// to the database: SQLite names an in-memory database with an empty name. A name rusqlite can't
/// give (one not in UTF-8, as on Linux under a folder whose name isn't) is a database's.
fn is_stand_in(conn: &Connection) -> bool {
    matches!(conn.path(), Some(""))
}

/// Opens the database again in place of a stand-in that a failed clear left (`open` failed, the
/// files couldn't be opened) or that init left for a memory it could not open, so the first
/// request after the fault ends is served from the database. It never deletes anything: rows
/// written since stay. Failing, it is tried again at the next request. When the clear deleted the
/// files but couldn't create them, only the writer's open creates the database: reads fail until
/// the next write.
fn reopen_stand_in(conn: &mut Connection, what: &str, open: impl FnOnce() -> anyhow::Result<Connection>) {
    if !is_stand_in(conn) {
        return;
    }
    match open() {
        Ok(new_conn) => {
            log::info!("Reopened the {what} connection a failed clear or open left closed");
            *conn = new_conn;
        }
        Err(e) => log::error!("Failed to reopen the {what} connection a failed clear or open left closed: {:?}", e),
    }
}

fn reader_thread_main(
    rx: mpsc::Receiver<ThreadMessage>,
    email_conn: Arc<Mutex<Connection>>,
    memory_conn: Arc<Mutex<Connection>>,
    engine: Option<Arc<EmbeddingEngine>>,
    synonyms: Arc<SynonymLookup>,
    stdout: Arc<Mutex<dyn Write + Send>>,
    email_db_path: PathBuf,
    memory_db_path: PathBuf,
) {
    log::info!("[reader] Thread started");

    while let Ok(msg) = rx.recv() {
        // A clear holds one of these while it replaces the files, so a read waits for it.
        let mut email_conn = lock_conn(&email_conn);
        let mut memory_conn = lock_conn(&memory_conn);
        reopen_stand_in(&mut email_conn, "reader's email", || crate::fts::db::open_read_only_connection(&email_db_path));
        reopen_stand_in(&mut memory_conn, "reader's memory", || memory_db::open_read_only_memory_connection(&memory_db_path));

        let engine_ref = engine.as_deref();
        let resp = handle_read_request(
            &email_conn,
            &memory_conn,
            &email_db_path,
            &memory_db_path,
            engine_ref,
            &synonyms,
            &msg.method,
            &msg.id,
            &msg.params,
        );

        drop(memory_conn);
        drop(email_conn);
        write_response(&stdout, &msg.id, resp);
    }

    log::info!("[reader] Thread stopped (channel closed)");
}

fn handle_read_request(
    email_conn: &Connection,
    memory_conn: &Connection,
    email_db_path: &Path,
    memory_db_path: &Path,
    engine: Option<&EmbeddingEngine>,
    synonyms: &SynonymLookup,
    method: &str,
    msg_id: &str,
    params: &Value,
) -> anyhow::Result<Value> {
    match method {
        "search" => {
            let q = params
                .get("q")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            // Discover current year shards from sqlite_master (sees latest WAL state)
            let known_years = crate::fts::db::load_known_years(email_conn)?;
            let results = crate::fts::db::search(email_conn, &q, params, synonyms, engine, &known_years)?;
            Ok(serde_json::json!({ "id": msg_id, "result": results }))
        }
        "stats" => {
            let docs = crate::fts::db::db_count(email_conn)?;
            let vec_docs = crate::fts::db::vec_count(email_conn);
            let db_bytes = std::fs::metadata(email_db_path)
                .ok()
                .map(|m| m.len() as i64)
                .unwrap_or(0);
            Ok(serde_json::json!({
                "id": msg_id,
                "result": { "ok": true, "docs": docs, "vecDocs": vec_docs, "dbBytes": db_bytes }
            }))
        }
        "filterNewMessages" => {
            let rows = params
                .get("rows")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let result = crate::fts::db::filter_new_messages(email_conn, &rows)?;
            Ok(serde_json::json!({ "id": msg_id, "result": result }))
        }
        "getMessageByMsgId" => {
            let target = params
                .get("msgId")
                .and_then(|v| v.as_str())
                .context("msgId parameter is required and must be a string")?;
            log::info!("Getting message by msgId: {}", target);
            let res = crate::fts::db::get_message_by_msgid(email_conn, target)?;
            Ok(serde_json::json!({ "id": msg_id, "result": res }))
        }
        "getAttachmentFlags" => {
            let msg_ids = params
                .get("msgIds")
                .and_then(|v| v.as_array())
                .context("msgIds parameter is required and must be an array")?;
            if msg_ids.len() > config::sqlite::GET_ATTACHMENT_FLAGS_MAX_IDS {
                anyhow::bail!(
                    "msgIds has {} entries; at most {} are allowed",
                    msg_ids.len(),
                    config::sqlite::GET_ATTACHMENT_FLAGS_MAX_IDS
                );
            }
            let msg_ids = msg_ids
                .iter()
                .map(|v| v.as_str().context("every msgIds entry must be a string"))
                .collect::<anyhow::Result<Vec<&str>>>()?;
            let res = crate::fts::db::get_attachment_flags(email_conn, &msg_ids)?;
            Ok(serde_json::json!({ "id": msg_id, "result": res }))
        }
        "findByHeaderMessageId" => {
            let account_id = params
                .get("accountId")
                .and_then(|v| v.as_str())
                .context("accountId parameter is required")?;
            let header_message_id = params
                .get("headerMessageId")
                .and_then(|v| v.as_str())
                .context("headerMessageId parameter is required")?;
            log::info!("Finding by headerMessageId: {} (account={})", header_message_id, account_id);
            let res = crate::fts::db::find_by_header_message_id(email_conn, account_id, header_message_id)?;
            Ok(serde_json::json!({ "id": msg_id, "result": res }))
        }
        "countMsgIdRange" => {
            let start_key = params
                .get("startKey")
                .and_then(|v| v.as_str())
                .context("startKey parameter is required and must be a string")?;
            let end_key = params
                .get("endKey")
                .and_then(|v| v.as_str())
                .context("endKey parameter is required and must be a string")?;
            let count = crate::fts::db::count_msg_id_range(email_conn, start_key, end_key)?;
            Ok(serde_json::json!({ "id": msg_id, "result": { "ok": true, "count": count } }))
        }
        "fingerprintMsgIdRange" => {
            let start_key = params
                .get("startKey")
                .and_then(|v| v.as_str())
                .context("startKey parameter is required and must be a string")?;
            let end_key = params
                .get("endKey")
                .and_then(|v| v.as_str())
                .context("endKey parameter is required and must be a string")?;
            let res = crate::fts::db::fingerprint_msg_id_range(email_conn, start_key, end_key)?;
            Ok(serde_json::json!({ "id": msg_id, "result": res }))
        }
        "listMsgIdRange" => {
            let start_key = params
                .get("startKey")
                .and_then(|v| v.as_str())
                .context("startKey parameter is required and must be a string")?;
            let end_key = params
                .get("endKey")
                .and_then(|v| v.as_str())
                .context("endKey parameter is required and must be a string")?;
            let after_key = params.get("afterKey").and_then(|v| v.as_str());
            let limit = params
                .get("limit")
                .and_then(|v| v.as_i64())
                .unwrap_or(config::sqlite::LIST_MSG_ID_RANGE_DEFAULT_LIMIT);
            let res = crate::fts::db::list_msg_id_range(email_conn, start_key, end_key, after_key, limit)?;
            Ok(serde_json::json!({ "id": msg_id, "result": res }))
        }
        "listFolderMembership" => {
            let folder_id = required_nonempty_string(params, "folderId")?;
            let after_msg_id = optional_string(params, "afterMsgId")?;
            let limit = folder_membership_page_limit(params)?;
            let res = crate::fts::db::list_folder_membership(
                email_conn,
                folder_id,
                after_msg_id,
                limit,
            )?;
            Ok(serde_json::json!({ "id": msg_id, "result": res }))
        }
        "listFolderMembershipState" => {
            let after_msg_id = optional_string(params, "afterMsgId")?;
            let limit = folder_membership_page_limit(params)?;
            let res = crate::fts::db::list_folder_membership_state(
                email_conn,
                after_msg_id,
                limit,
            )?;
            Ok(serde_json::json!({ "id": msg_id, "result": res }))
        }
        "folderMembershipSummary" => {
            let folder_ids = string_array(params, "folderIds")?;
            let trusted_account_ids = string_array(params, "trustedAccountIds")?;
            let res = crate::fts::db::folder_membership_summary(
                email_conn,
                &folder_ids,
                &trusted_account_ids,
            )?;
            Ok(serde_json::json!({ "id": msg_id, "result": res }))
        }
        "queryByDateRange" => {
            let from_v = params.get("from").context("from and to parameters are required")?;
            let to_v = params.get("to").context("from and to parameters are required")?;
            let limit = params
                .get("limit")
                .and_then(|v| v.as_i64())
                .unwrap_or(config::sqlite::QUERY_BY_DATE_RANGE_DEFAULT_LIMIT);
            let known_years = crate::fts::db::load_known_years(email_conn)?;
            let res = crate::fts::db::query_by_date_range(email_conn, from_v, to_v, limit, &known_years)?;
            Ok(serde_json::json!({ "id": msg_id, "result": res }))
        }
        "debugSample" => {
            let known_years = crate::fts::db::load_known_years(email_conn)?;
            let res = crate::fts::db::debug_sample(email_conn, &known_years)?;
            Ok(serde_json::json!({ "id": msg_id, "result": res }))
        }
        "readSources" => {
            let max_units = params
                .get("maxUnits")
                .and_then(|v| v.as_u64())
                .filter(|&n| n > 0 && n <= config::sqlite::READ_SOURCES_MAX_UNITS)
                .with_context(|| {
                    format!("maxUnits must be a positive integer of at most {}", config::sqlite::READ_SOURCES_MAX_UNITS)
                })? as usize;
            let (key, ids) = match (params.get("msgIds"), params.get("memIds")) {
                (Some(ids), None) => ("msgIds", ids),
                (None, Some(ids)) => ("memIds", ids),
                _ => anyhow::bail!("readSources takes exactly one of msgIds and memIds"),
            };
            let ids = ids.as_array().with_context(|| format!("{key} must be an array"))?;
            if ids.len() > config::sqlite::READ_SOURCES_MAX_IDS {
                anyhow::bail!("{key} has {} entries; at most {} are allowed", ids.len(), config::sqlite::READ_SOURCES_MAX_IDS);
            }
            let ids = ids
                .iter()
                .map(|v| v.as_str().with_context(|| format!("every {key} entry must be a string")))
                .collect::<anyhow::Result<Vec<&str>>>()?;
            let res = if key == "msgIds" {
                crate::fts::db::read_email_sources(email_conn, &ids, max_units)?
            } else {
                memory_db::read_memory_sources(memory_conn, &ids, max_units)?
            };
            Ok(serde_json::json!({ "id": msg_id, "result": res }))
        }
        "memorySearch" => {
            let q = params
                .get("q")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let results = memory_db::memory_search(memory_conn, &q, params, synonyms, engine)?;
            Ok(serde_json::json!({ "id": msg_id, "result": results }))
        }
        "memoryStats" => {
            let docs = memory_db::memory_db_count(memory_conn)?;
            let vec_docs = memory_db::memory_vec_count(memory_conn);
            let db_bytes = std::fs::metadata(memory_db_path)
                .ok()
                .map(|m| m.len() as i64)
                .unwrap_or(0);
            // usedBytes is what the size limit counts (pages in use).
            let used_bytes = memory_db::memory_used_bytes(memory_conn)?;
            Ok(serde_json::json!({
                "id": msg_id,
                "result": {
                    "ok": true, "docs": docs, "vecDocs": vec_docs,
                    "dbBytes": db_bytes, "usedBytes": used_bytes
                }
            }))
        }
        "memoryDebugSample" => {
            let res = memory_db::memory_debug_sample(memory_conn)?;
            Ok(serde_json::json!({ "id": msg_id, "result": res }))
        }
        "memoryRead" => {
            const DEFAULT_TOLERANCE_MS: i64 = 600_000;
            let timestamp_ms = params.get("timestampMs").and_then(|v| v.as_i64()).unwrap_or(0);
            let tolerance_ms = params
                .get("toleranceMs")
                .and_then(|v| v.as_i64())
                .unwrap_or(DEFAULT_TOLERANCE_MS);
            if timestamp_ms == 0 {
                return Ok(
                    serde_json::json!({ "id": msg_id, "error": "Missing or invalid timestampMs parameter" }),
                );
            }
            let results = memory_db::memory_read_by_timestamp(memory_conn, timestamp_ms, tolerance_ms)?;
            Ok(serde_json::json!({ "id": msg_id, "result": results }))
        }
        _ => Ok(serde_json::json!({ "id": msg_id, "error": format!("Unknown reader method: {method}") })),
    }
}

// ============================================================================
// Writer thread
// ============================================================================

/// The writer thread: answers the requests on `rx` in turn and does `idle` work while none
/// waits. The caller builds `idle` (`IdleWork::new()`), so a test can drive this loop itself.
fn writer_thread_main(
    rx: mpsc::Receiver<ThreadMessage>,
    mut email_conn: Connection,
    mut memory_conn: Connection,
    mut known_years: HashSet<i32>,
    engine: Option<Arc<EmbeddingEngine>>,
    stdout: Arc<Mutex<dyn Write + Send>>,
    email_db_path: PathBuf,
    memory_db_path: PathBuf,
    reader_email_conn: Arc<Mutex<Connection>>,
    reader_memory_conn: Arc<Mutex<Connection>>,
    mut idle: IdleWork,
) {
    log::info!("[writer] Thread started");

    loop {
        let next = next_write_request(&rx, || idle.step(&mut email_conn, &email_db_path, &mut memory_conn));
        let Some(msg) = next else { break };
        reopen_stand_in(&mut email_conn, "writer's email", || crate::fts::db::open_writer_connection(&email_db_path));
        reopen_stand_in(&mut memory_conn, "writer's memory", || memory_db::open_memory_writer_connection(&memory_db_path));
        let engine_ref = engine.as_deref();
        let resp = handle_write_request(
            &mut email_conn,
            &mut memory_conn,
            &mut known_years,
            &email_db_path,
            &memory_db_path,
            engine_ref,
            &reader_email_conn,
            &reader_memory_conn,
            &msg.method,
            &msg.id,
            &msg.params,
            &mut idle.memory_trim,
        );

        write_response(&stdout, &msg.id, resp);
    }

    log::info!("[writer] Thread stopped (channel closed)");
    // Its copies of the reader's connections go before its own connections.
    drop(reader_email_conn);
    drop(reader_memory_conn);
    drop(email_conn);
    drop(memory_conn);
}

/// The writer's memory trim (#12). Every trim, a request's or an idle step's, gets `budget`. A
/// `memoryTrim` (sent when the client changes its limit) that ends above its limit leaves that
/// limit `pending`, and the idle writer finishes it; one that ends within its limit, or a clear,
/// leaves nothing pending. A refused request changes nothing; a `memoryTrim` whose own trim fails
/// still ends any older pending limit. A batch's own limit never sets or
/// ends it: a batch can carry a limit read before the client changed it, and an older limit must
/// never outlive a newer one.
struct MemoryTrimWork {
    budget: std::time::Duration,
    pending: Option<i64>,
}

/// The writer's work while no request waits, one step at a time.
struct IdleWork {
    attempted_shards: HashSet<i32>,
    shards_left: bool,
    /// The writer's memory trim (#12), set by the requests and finished here.
    memory_trim: MemoryTrimWork,
    memory_compacting: bool,
    memory_compaction_stopped: bool,
    email_compacting: bool,
    email_compaction_stopped: bool,
    /// Set once the client has closed stdin (`WriterSender`): a trim step under way stops at its
    /// next row, as when its time runs out, and a shard conversion or memory compaction step is
    /// interrupted (`stopped_once_client_gone`, #75), so the helper exits at once instead of
    /// holding the write lock until the step ends, where a helper the client started in its place
    /// would fail its writes.
    client_gone: Arc<AtomicBool>,
}

impl IdleWork {
    fn new() -> Self {
        IdleWork {
            attempted_shards: HashSet::new(),
            shards_left: true,
            memory_trim: MemoryTrimWork { budget: trim_budget(), pending: None },
            memory_compacting: false,
            memory_compaction_stopped: false,
            email_compacting: false,
            email_compaction_stopped: false,
            client_gone: Arc::new(AtomicBool::new(false)),
        }
    }

    /// One step: a stale shard, else a step of a trim left above its limit, else a step of giving
    /// the memory's freed space back (the trim first, so the space it frees goes back too), else a
    /// step of giving the email index's freed space back (#83; the shards first, so a converted
    /// shard's space goes back too). True while there is more to do. Nothing to convert, trim or
    /// compact in a failed clear's stand-in; the next request reopens it. `email_db_path` is the
    /// writer's own `fts.db` path, whose volumes the email index's conversion checks for room: the
    /// connection's path would be missing for a folder name that is not UTF-8 (Linux folder names
    /// are bytes; such a folder is reached through a symlink, for one).
    fn step(&mut self, email_conn: &mut Connection, email_db_path: &Path, memory_conn: &mut Connection) -> bool {
        let gone = &self.client_gone;
        (!is_stand_in(email_conn)
            && stopped_once_client_gone(email_conn, gone, |conn| convert_one_shard_when_idle(conn, &mut self.attempted_shards, &mut self.shards_left)))
            || (!is_stand_in(memory_conn) && trim_memory_when_idle(memory_conn, &mut self.memory_trim.pending, self.memory_trim.budget, gone))
            || (!is_stand_in(memory_conn)
                && stopped_once_client_gone(memory_conn, gone, |conn| {
                    compact_when_idle(conn, "Memory", &mut self.memory_compacting, &mut self.memory_compaction_stopped, memory_db::compact_memory_step)
                }))
            || (!is_stand_in(email_conn)
                && stopped_once_client_gone(email_conn, gone, |conn| {
                    compact_when_idle(conn, "Email index", &mut self.email_compacting, &mut self.email_compaction_stopped, |conn, started| {
                        crate::fts::db::compact_email_step(conn, started, &|used| crate::fts::disk_space::room_to_convert(email_db_path, used))
                    })
                }))
    }
}

/// Runs an idle step that cannot stop part way on its own (a shard copied in one transaction, a
/// memory compaction step: the full VACUUM that converts an older memory, or an incremental step
/// and its checkpoint) so that SQLite interrupts it once the client has closed the helper (#75):
/// the statement under way fails and its transaction rolls back, leaving the shard stale or the
/// memory unconverted for the next start, and the helper exits at once instead of holding the
/// write lock until the step ends, where a helper started in its place would fail its writes.
/// Only the step runs under the check: a request already sent is answered in full.
fn stopped_once_client_gone<T>(conn: &mut Connection, client_gone: &Arc<AtomicBool>, step: impl FnOnce(&mut Connection) -> T) -> T {
    let gone = Arc::clone(client_gone);
    // rusqlite keeps the handler as SQLite client data, which only running out of memory can fail.
    conn.progress_handler(crate::config::sqlite::IDLE_STOP_CHECK_INSTRUCTIONS, Some(move || gone.load(Ordering::Relaxed)))
        .expect("install idle cancellation handler");
    let result = step(conn);
    conn.progress_handler(0, None::<fn() -> bool>)
        .expect("clear idle cancellation handler before serving requests");
    result
}

/// One idle step of the shard migration: converts the next stale shard and
/// returns true, or returns false once nothing is left. An error stops the
/// migration for this process (logged; the next start retries) so the idle
/// writer can never spin on it.
fn convert_one_shard_when_idle(conn: &mut Connection, attempted: &mut HashSet<i32>, shards_left: &mut bool) -> bool {
    if !*shards_left {
        return false;
    }
    match crate::fts::db::rebuild_next_stale_shard(conn, attempted) {
        Ok(true) => true,
        Ok(false) => {
            *shards_left = false;
            false
        }
        Err(e) => {
            log::error!("[writer] Shard migration stopped until next start: {:?}", e);
            *shards_left = false;
            false
        }
    }
}

/// One idle step of a trim a request left above its limit (#12): true while there is more to do.
/// It ends within the limit, once no rows are left to remove (a limit below the empty memory's
/// size), or on an error (logged; the next limited write trims again), so the idle writer can
/// never spin on it.
fn trim_memory_when_idle(conn: &mut Connection, pending: &mut Option<i64>, budget: std::time::Duration, client_gone: &AtomicBool) -> bool {
    let Some(max_bytes) = *pending else {
        return false;
    };
    let stop = || client_gone.load(Ordering::Relaxed);
    let more = match memory_db::memory_trim_to_bytes_unless(conn, max_bytes, budget, &stop) {
        Ok(trim) if trim.within_limit => false,
        Ok(_) => match memory_db::memory_db_count(conn) {
            Ok(rows) => rows > 0,
            Err(e) => {
                log::error!("[writer] Idle memory trim stopped: {:?}", e);
                false
            }
        },
        Err(e) => {
            log::error!("[writer] Idle memory trim stopped: {:?}", e);
            false
        }
    };
    if !more {
        *pending = None;
    }
    more
}

/// One idle step of giving a database's freed space back (`step`: the memory's, #11, or the email
/// index's, #83): true while there is more to do. `compacting` carries a compaction already begun
/// across steps and the requests between them. An error stops it for this process (logged; the
/// next start retries), as for the shards.
fn compact_when_idle(
    conn: &Connection,
    what: &str,
    compacting: &mut bool,
    stopped: &mut bool,
    step: impl FnOnce(&Connection, bool) -> anyhow::Result<bool>,
) -> bool {
    if *stopped {
        return false;
    }
    match step(conn, *compacting) {
        Ok(more) => {
            *compacting = more;
            more
        }
        Err(e) => {
            log::error!("[writer] {what} compaction stopped until next start: {:?}", e);
            *stopped = true;
            false
        }
    }
}

/// The dispatcher's sender to the writer. Dropping it, whichever way the dispatch loop ends, tells
/// the writer the client has gone: its idle work stops (a trim at its next row, a conversion or
/// compaction step at SQLite's next check, `IdleWork`), and it exits once the requests already
/// sent are answered.
struct WriterSender {
    tx: mpsc::Sender<ThreadMessage>,
    client_gone: Arc<AtomicBool>,
}

impl WriterSender {
    fn send(&self, msg: ThreadMessage) -> Result<(), mpsc::SendError<ThreadMessage>> {
        self.tx.send(msg)
    }
}

impl Drop for WriterSender {
    fn drop(&mut self) {
        // Before `tx` is dropped, so the writer sees the flag by the time it sees the disconnect.
        self.client_gone.store(true, Ordering::Relaxed);
    }
}

/// The writer's next request. While none is waiting, `convert_one_shard` runs one
/// stale-shard conversion at a time (returning false once nothing is left), and
/// the queue is checked again after each, so a request waits for at most the one
/// shard in progress. None once the channel closes.
fn next_write_request<T>(rx: &mpsc::Receiver<T>, mut convert_one_shard: impl FnMut() -> bool) -> Option<T> {
    loop {
        match rx.try_recv() {
            Ok(msg) => return Some(msg),
            Err(mpsc::TryRecvError::Disconnected) => return None,
            Err(mpsc::TryRecvError::Empty) => {
                if !convert_one_shard() {
                    return rx.recv().ok();
                }
            }
        }
    }
}

fn handle_write_request(
    email_conn: &mut Connection,
    memory_conn: &mut Connection,
    known_years: &mut HashSet<i32>,
    email_db_path: &Path,
    memory_db_path: &Path,
    engine: Option<&EmbeddingEngine>,
    reader_email_conn: &Mutex<Connection>,
    reader_memory_conn: &Mutex<Connection>,
    method: &str,
    msg_id: &str,
    params: &Value,
    trim: &mut MemoryTrimWork,
) -> anyhow::Result<Value> {
    match method {
        "indexBatch" => {
            // Not into a failed clear's stand-in: the shards it would create there are remembered
            // as made, and the database would lack them once it opens again.
            anyhow::ensure!(!is_stand_in(email_conn), "the database could not be opened after a failed clear");
            let rows = params
                .get("rows")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let (count, skipped) = crate::fts::db::index_batch(email_conn, &rows, engine, known_years)?;
            Ok(serde_json::json!({
                "id": msg_id,
                "result": { "ok": true, "count": count, "skippedDuplicates": skipped }
            }))
        }
        "removeBatch" => {
            let ids = params
                .get("ids")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let removed = crate::fts::db::remove_batch(email_conn, &ids)?;
            Ok(serde_json::json!({
                "id": msg_id,
                "result": {
                    "ok": true,
                    "count": removed.count,
                    "removedFolderIds": removed.removed_folder_ids,
                    "removedOwnerless": removed.removed_ownerless
                }
            }))
        }
        "assignFolderMembershipBatch" => {
            let assignments = params
                .get("assignments")
                .context("assignments parameter is required and must be an array")?;
            let (assigned, already_assigned, missing) =
                crate::fts::db::assign_folder_membership_batch(email_conn, assignments)?;
            Ok(serde_json::json!({
                "id": msg_id,
                "result": {
                    "ok": true,
                    "assigned": assigned,
                    "alreadyAssigned": already_assigned,
                    "missing": missing
                }
            }))
        }
        "optimize" => {
            crate::fts::db::optimize(email_conn, known_years)?;
            Ok(serde_json::json!({ "id": msg_id, "result": { "ok": true } }))
        }
        "clear" => {
            // Hold the reader's connection for the whole clear: a read waits, and the reader's
            // file handle can be closed first, since Windows refuses to delete an open file.
            let mut reader_conn = lock_conn(reader_email_conn);
            drop(std::mem::replace(&mut *reader_conn, Connection::open_in_memory()?));
            // Clear known years first, so a clear that fails after deleting the files leaves none
            // the new database lacks: shards are created lazily during the next indexing (a shard
            // that is still there is only verified again).
            known_years.clear();
            // Swap connection with a temporary in-memory one, clear + rebuild, swap back. A clear
            // that fails on the way leaves a stand-in, which the next request opens again.
            let old_conn = std::mem::replace(email_conn, Connection::open_in_memory()?);
            let (new_conn, deleted) = crate::fts::db::clear_rebuild_standalone(email_db_path, old_conn)?;
            *email_conn = new_conn;
            *reader_conn = crate::fts::db::open_read_only_connection(email_db_path)?;
            // Files not deleted: every row is still there, so say so rather than answer ok.
            deleted.context("clear")?;
            Ok(serde_json::json!({ "id": msg_id, "result": { "ok": true } }))
        }
        "rebuildEmbeddingsStart" => {
            engine.context("Embedding engine not available — cannot rebuild embeddings")?;
            let email_total = crate::fts::db::rebuild_embeddings_start(email_conn)?;
            let memory_total = memory_db::rebuild_memory_embeddings_start(memory_conn)?;
            Ok(serde_json::json!({
                "id": msg_id,
                "result": { "ok": true, "emailTotal": email_total, "memoryTotal": memory_total }
            }))
        }
        "rebuildEmbeddingsBatch" => {
            let target = params.get("target").and_then(|v| v.as_str()).unwrap_or("email");
            let last_rowid = params.get("lastRowid").and_then(|v| v.as_i64()).unwrap_or(0);
            let batch_size = params.get("batchSize").and_then(|v| v.as_i64()).unwrap_or(500);
            // Emails only: take those that have no embedding. Asked without a start, which clears them all.
            let only_missing = params.get("onlyMissing").and_then(|v| v.as_bool()).unwrap_or(false);
            let eng = engine.context("Embedding engine not available — cannot rebuild embeddings")?;
            let (new_last, processed, embedded, done) = match target {
                "memory" => {
                    memory_db::rebuild_memory_embeddings_batch(memory_conn, eng, last_rowid, batch_size)?
                }
                _ => crate::fts::db::rebuild_embeddings_batch(email_conn, eng, last_rowid, batch_size, only_missing)?,
            };
            Ok(serde_json::json!({
                "id": msg_id,
                "result": {
                    "ok": true, "target": target,
                    "lastRowid": new_last, "processed": processed,
                    "embedded": embedded, "done": done
                }
            }))
        }
        "memoryIndexBatch" => {
            let rows = params
                .get("rows")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            // Optional size limit: older clients send none and keep no limit.
            let max_bytes = match params.get("maxBytes") {
                None | Some(Value::Null) => None,
                Some(v) => Some(parse_memory_max_bytes(v)?),
            };
            let (count, skipped) = memory_db::memory_index_batch(memory_conn, &rows, engine)?;
            let mut result = serde_json::json!({ "ok": true, "count": count, "skippedDuplicates": skipped });
            // The batch's limit trims now but leaves nothing to trim while idle: it can be older
            // than the client's latest `memoryTrim` (see `MemoryTrimWork`).
            if let Some(max_bytes) = max_bytes {
                let trim = memory_db::memory_trim_to_bytes(memory_conn, max_bytes, trim.budget)?;
                result["trimmed"] = serde_json::json!(trim.removed);
                result["usedBytes"] = serde_json::json!(trim.used_bytes);
                result["withinLimit"] = serde_json::json!(trim.within_limit);
            }
            Ok(serde_json::json!({ "id": msg_id, "result": result }))
        }
        "memoryTrim" => {
            // Sent when the client lowers its limit.
            let max_bytes = parse_memory_max_bytes(params.get("maxBytes").unwrap_or(&Value::Null))?;
            // The client's latest limit replaces any older one, even when its own trim fails.
            trim.pending = None;
            let trim_result = memory_db::memory_trim_to_bytes(memory_conn, max_bytes, trim.budget)?;
            trim.pending = (!trim_result.within_limit).then_some(max_bytes);
            let trim = trim_result;
            Ok(serde_json::json!({
                "id": msg_id,
                "result": {
                    "ok": true, "trimmed": trim.removed, "usedBytes": trim.used_bytes,
                    "withinLimit": trim.within_limit
                }
            }))
        }
        "memoryRemoveBatch" => {
            let ids = params
                .get("ids")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let removed = memory_db::memory_remove_batch(memory_conn, &ids)?;
            Ok(serde_json::json!({ "id": msg_id, "result": { "ok": true, "count": removed } }))
        }
        "memoryClear" => {
            // As in clear: hold and close the reader's connection before deleting the files. A
            // failure on the way leaves a stand-in, which the next request opens again.
            let mut reader_conn = lock_conn(reader_memory_conn);
            drop(std::mem::replace(&mut *reader_conn, Connection::open_in_memory()?));
            let old_conn = std::mem::replace(memory_conn, Connection::open_in_memory()?);
            let (new_conn, deleted) = memory_db::memory_clear_rebuild_standalone(memory_db_path, old_conn)?;
            *memory_conn = new_conn;
            *reader_conn = memory_db::open_read_only_memory_connection(memory_db_path)?;
            deleted.context("memoryClear")?;
            trim.pending = None;
            Ok(serde_json::json!({ "id": msg_id, "result": { "ok": true } }))
        }
        _ => Ok(serde_json::json!({ "id": msg_id, "error": format!("Unknown writer method: {method}") })),
    }
}

// ============================================================================
// Shared helpers
// ============================================================================

/// A request that fails is answered with `{ id, error }`; the helper keeps running.
fn response_or_error(msg_id: &str, result: anyhow::Result<Value>) -> Value {
    match result {
        Ok(v) => v,
        Err(e) => {
            log::error!("Handler error for {}: {:?}", msg_id, e);
            serde_json::json!({ "id": msg_id, "error": format!("{e}") })
        }
    }
}

fn write_response(stdout: &Arc<Mutex<dyn Write + Send>>, msg_id: &str, result: anyhow::Result<Value>) {
    let value = response_or_error(msg_id, result);

    let mut out = stdout.lock().unwrap();
    if let Err(e) = native_messaging::write_json(&mut *out, &value) {
        log::error!("Error writing response for {}: {:?}", msg_id, e);
    }
}

// ============================================================================
// Pre-init handlers (run on main thread before spawning reader/writer)
// ============================================================================

fn handle_hello(msg_id: &str, params: &Value) -> anyhow::Result<Value> {
    let addon_version = params
        .get("addonVersion")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    log::info!(
        "Hello from addon version {}, responding with host version {}",
        addon_version,
        config::HOST_VERSION
    );

    // Auto-migrate to user-local if running from system install (non-blocking; parity with Python helper).
    let migrated = match self_update::auto_migrate_to_user_local() {
        Ok(v) => v,
        Err(e) => {
            log::error!("Auto-migration failed (non-fatal): {:?}", e);
            false
        }
    };

    let current_path = install_paths::current_exe_path();

    // The notices next to the helper are this build's while this process is still the binary
    // installed there; this repairs any update that left them different (non-fatal, like the
    // migration above).
    match self_update::reconcile_notices(&current_path, self_update::started_binary()) {
        Ok(true) => log::info!("Installed this build's third-party notices next to {}", current_path.display()),
        Ok(false) => {}
        Err(e) => log::error!("Installing third-party notices failed (non-fatal): {:?}", e),
    }

    let user_dir =
        install_paths::get_user_install_dir().unwrap_or_else(|_| PathBuf::from("unknown"));
    let is_user_install = install_paths::is_relative_to(&current_path, &user_dir);
    let is_system_install = install_paths::is_in_system_install_dir(&current_path);
    let can_self_update = current_path
        .parent()
        .map(|p| install_paths::can_write_dir(&p.to_path_buf()))
        .unwrap_or(false);

    Ok(serde_json::json!({
        "id": msg_id,
        "result": {
            "type": "hello-response",
            "hostImpl": "rust",
            "hostVersion": config::HOST_VERSION,
            "schemaVersion": config::SCHEMA_VERSION,
            "capabilities": hello_capabilities(),
            "installPath": current_path.to_string_lossy(),
            "isUserInstall": is_user_install,
            "isSystemInstall": is_system_install,
            "canSelfUpdate": can_self_update,
            "userLocalReady": migrated,
            "addonVersion": addon_version
        }
    }))
}

fn hello_capabilities() -> Value {
    // memoryPreviewV1, memoryFilterBeforeLimitV1 and searchSortV1 name behaviour a 0.11.8
    // helper lacks while reporting the same version, so a caller can refuse a request whose
    // answer would be wrong (ADR-NF-018). excerptSourcesV1: the `marks` option and
    // `readSources` (ADR-NF-028). rebuildOnlyMissingV1: `rebuildEmbeddingsBatch` with
    // `onlyMissing` (ADR-NF-033); an older helper ignores it and embeds every email again.
    serde_json::json!({
        "folderMembershipV1": true,
        "folderMembershipSummaryV1": true,
        "memorySizeLimitV1": true,
        "memoryPreviewV1": true,
        "memoryFilterBeforeLimitV1": true,
        "searchSortV1": true,
        "excerptSourcesV1": true,
        "rebuildOnlyMissingV1": true
    })
}

fn trim_budget() -> std::time::Duration {
    std::time::Duration::from_millis(config::memory::TRIM_TIME_BUDGET_MS)
}

fn required_nonempty_string<'a>(params: &'a Value, name: &str) -> anyhow::Result<&'a str> {
    params
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .with_context(|| format!("{name} parameter is required and must be a non-empty string"))
}

fn optional_string<'a>(params: &'a Value, name: &str) -> anyhow::Result<Option<&'a str>> {
    match params.get(name) {
        None => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.as_str())),
        Some(_) => anyhow::bail!("{name} parameter must be a string when present"),
    }
}

fn string_array<'a>(params: &'a Value, name: &str) -> anyhow::Result<Vec<&'a str>> {
    params
        .get(name)
        .and_then(Value::as_array)
        .with_context(|| format!("{name} parameter is required and must be an array"))?
        .iter()
        .map(|value| {
            value
                .as_str()
                .with_context(|| format!("every {name} entry must be a string"))
        })
        .collect()
}

fn folder_membership_page_limit(params: &Value) -> anyhow::Result<i64> {
    match params.get("limit") {
        None => Ok(config::sqlite::FOLDER_MEMBERSHIP_PAGE_DEFAULT_LIMIT),
        Some(value) => value
            .as_i64()
            .context("limit parameter must be an integer"),
    }
}

fn handle_update_check(msg_id: &str, params: &Value) -> anyhow::Result<Value> {
    let target_version = params
        .get("targetVersion")
        .and_then(|v| v.as_str())
        .context("Missing required parameters: targetVersion")?;
    let (needs_update, can_update) = self_update::update_check(target_version)?;
    Ok(serde_json::json!({
        "id": msg_id,
        "result": {
            "currentVersion": config::HOST_VERSION,
            "targetVersion": target_version,
            "needsUpdate": needs_update,
            "canUpdate": can_update
        }
    }))
}

fn handle_update_request(msg_id: &str, params: &Value) -> anyhow::Result<Value> {
    let target_version = params
        .get("targetVersion")
        .and_then(|v| v.as_str())
        .context("Missing required parameters: targetVersion")?;
    let update_url = params
        .get("updateUrl")
        .and_then(|v| v.as_str())
        .context("Missing required parameters: updateUrl")?;
    let sha256_hex = params
        .get("sha256")
        .and_then(|v| v.as_str())
        .context("Missing required parameters: sha256")?;
    let platform = params
        .get("platform")
        .and_then(|v| v.as_str())
        .context("Missing required parameters: platform")?;
    let signature = params
        .get("signature")
        .and_then(|v| v.as_str())
        .context("Missing required parameters: signature")?;

    log::info!("Update request: {} → {}", config::HOST_VERSION, target_version);

    let result = self_update::update_request(self_update::UpdateParams {
        target_version,
        update_url,
        sha256_hex,
        platform,
        signature_base64: signature,
    })?;

    Ok(serde_json::json!({
        "id": msg_id,
        "result": {
            "success": result.success,
            "oldVersion": result.old_version,
            "newVersion": result.new_version,
            "installPath": result.install_path.to_string_lossy(),
            "requiresRestart": result.requires_restart,
            "message": result.message
        }
    }))
}

fn handle_init(state: &mut DbState, msg_id: &str, params: &Value) -> anyhow::Result<Value> {
    let started = std::time::Instant::now();
    // Validate before touching any folder; an invalid value is answered, not fatal.
    let model_dir = match params.get("modelDir") {
        None | Some(Value::Null) => None,
        Some(v) => match parse_absolute_dir(v.as_str(), "modelDir") {
            Ok(dir) => Some(dir),
            Err(e) => return Ok(serde_json::json!({ "id": msg_id, "error": format!("{e}") })),
        },
    };

    // profilePath: the client names its data directory. Without it there is no
    // profile to open; the helper never guesses one (ADR-NF-007 amendment).
    let data_dir = match parse_absolute_dir(params.get("profilePath").and_then(|v| v.as_str()), "profilePath") {
        Ok(dir) => dir,
        Err(e) => return Ok(serde_json::json!({ "id": msg_id, "error": format!("{e}") })),
    };
    log::info!("Using profilePath: {}", data_dir.display());
    std::fs::create_dir_all(&data_dir)?;
    // A caller that names its model folder owns every location it uses
    // and is not the add-on: it never adopts or removes the indexes an
    // earlier add-on release left in a guessed profile.
    if model_dir.is_none() {
        adopt_or_remove_orphaned_indexes(&data_dir, &guessed_profile_dirs());
    }

    // Initialize email FTS DB
    let (db_path, conn, known_years) = open_or_create_db(&data_dir)?;
    state.db_path = Some(db_path.clone());
    state.conn = Some(conn);
    state.known_years = known_years;

    let docs = {
        let conn = state
            .conn
            .as_ref()
            .context("db connection missing after init")?;
        crate::fts::db::db_count(conn)?
    };

    // Initialize memory DB (separate database file, inside tabmail_fts/ subdir)
    let fts_subdir = data_dir.join("tabmail_fts");
    std::fs::create_dir_all(&fts_subdir)?;
    // A memory that cannot be opened (a corrupt page, a full disk) is left closed rather than failing
    // init: a failed init fails every start, taking email search down and leaving Clear chat history,
    // which runs through the helper, unable to recover the memory (#41). As after a failed clear, a
    // stand-in takes its place, which each request tries to open again: memory requests answer an
    // error until it opens, and memoryClear rebuilds it. `memoryDocs` is then null.
    let memory_db_path = memory_db::memory_db_path(&fts_subdir);
    let memory_conn = match memory_db::open_or_create_memory_db(&fts_subdir) {
        Ok((_, conn)) => conn,
        Err(e) => {
            log::warn!("Memory database left closed, it could not be opened: {:?}", e);
            Connection::open_in_memory()?
        }
    };
    state.memory_db_path = Some(memory_db_path.clone());
    state.memory_conn = Some(memory_conn);

    let memory_docs = {
        let conn = state
            .memory_conn
            .as_ref()
            .context("memory db connection missing after init")?;
        // Null for a memory left closed.
        if is_stand_in(conn) { None } else { Some(memory_db::memory_db_count(conn)?) }
    };

    log::info!(
        "Both databases initialized: {} email docs, {:?} memory entries",
        docs,
        memory_docs
    );

    // Initialize embedding engine (lazy model download on first init).
    // If the download fails or is not done in time, or the load fails, we continue in FTS-only mode
    // (graceful degradation). A model that arrives later is used from the next start, never within this
    // session: the add-on refills missing embeddings only while no email has any (ADR-NF-032).
    // modelDir: the caller names the model folder; without it, ~/.tabmail/models/….
    let has_embeddings = match crate::embeddings::download::ensure_model_files(model_dir.as_deref(), started) {
        Ok(model_dir) => match crate::embeddings::engine::EmbeddingEngine::load(&model_dir) {
            Ok(engine) => {
                log::info!("Embedding engine loaded successfully");
                state.embedding_engine = Some(engine);
                true
            }
            Err(e) => {
                log::warn!("Failed to load embedding engine (FTS-only mode): {:?}", e);
                false
            }
        },
        Err(e) => {
            log::warn!("No model for this session (FTS-only mode): {:?}", e);
            false
        }
    };

    Ok(serde_json::json!({
        "id": msg_id,
        "result": {
            "ok": true,
            "dbPath": db_path.to_string_lossy(),
            "memoryDbPath": memory_db_path.to_string_lossy(),
            "persistent": true,
            "docs": docs,
            "memoryDocs": memory_docs,
            "vfs": "native",
            "tbProfile": data_dir.to_string_lossy(),
            "addonDataDir": data_dir.to_string_lossy(),
            "hasEmbeddings": has_embeddings
        }
    }))
}

// ============================================================================
// Utility functions
// ============================================================================

/// A caller-named folder (`--log-dir`, `modelDir`, `profilePath`) must be a non-empty absolute path.
fn parse_absolute_dir(value: Option<&str>, name: &str) -> anyhow::Result<PathBuf> {
    match value {
        Some(v) if !v.is_empty() && Path::new(v).is_absolute() => Ok(PathBuf::from(v)),
        _ => anyhow::bail!("{name} must be an absolute path, got {value:?}"),
    }
}

/// A memory size limit must be a positive whole number of bytes.
fn parse_memory_max_bytes(v: &Value) -> anyhow::Result<i64> {
    match v.as_i64() {
        Some(n) if n > 0 => Ok(n),
        _ => anyhow::bail!("maxBytes must be a positive integer, got {v}"),
    }
}

fn read_arg_value(args: &[String], key: &str) -> Option<String> {
    args.iter()
        .position(|a| a == key)
        .and_then(|i| args.get(i + 1))
        .cloned()
}

/// The directory holding Thunderbird profiles on this OS; None on an OS the
/// helper does not know.
fn thunderbird_profiles_dir() -> anyhow::Result<Option<PathBuf>> {
    Ok(match std::env::consts::OS {
        "macos" => Some(home_dir()?.join("Library/Thunderbird/Profiles")),
        "linux" => Some(home_dir()?.join(".thunderbird")),
        "windows" => {
            let appdata = std::env::var("APPDATA").unwrap_or_default();
            Some(PathBuf::from(appdata).join("Thunderbird/Profiles"))
        }
        _ => None,
    })
}

/// Where the old profile guess landed when it found no profile.
fn fallback_profile_dir() -> anyhow::Result<PathBuf> {
    Ok(home_dir()?.join(".tabmail"))
}

/// The non-hidden subdirectories of `profiles_dir`, any of which
/// the old profile guess may have taken for a profile.
fn profile_dir_candidates(profiles_dir: &Path) -> std::io::Result<Vec<PathBuf>> {
    Ok(std::fs::read_dir(profiles_dir)?
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .filter(|p| {
            p.file_name()
                .and_then(|s| s.to_str())
                .map(|s| !s.starts_with('.'))
                .unwrap_or(false)
        })
        .collect())
}

/// Every directory the old profile guess could return.
fn guessed_profile_dirs() -> Vec<PathBuf> {
    let Ok(fallback) = fallback_profile_dir() else {
        return Vec::new();
    };
    let mut dirs = vec![fallback];
    if let Ok(Some(profiles_dir)) = thunderbird_profiles_dir() {
        dirs.extend(profile_dir_candidates(&profiles_dir).unwrap_or_default());
    }
    dirs
}

/// Before the add-on named its data directory (`profilePath`), the helper
/// guessed the profile, and a wrong guess left an index where no profile
/// reads it: `~/.tabmail`, a non-profile directory beside the profiles, or a
/// profile without the add-on installed. When this profile has no index yet,
/// the most recently written of those moves here, so its mail and chat memory
/// carry over and the add-on's reconciliation repairs the mail index; the rest
/// are removed. An index in another profile that has the add-on installed is
/// that profile's own and is left alone.
fn adopt_or_remove_orphaned_indexes(data_dir: &Path, guessed_profiles: &[PathBuf]) {
    let mut orphans = orphaned_guessed_indexes(data_dir, guessed_profiles);
    let own_fts_dir = data_dir.join("tabmail_fts");
    if std::fs::symlink_metadata(&own_fts_dir).is_err() {
        orphans.sort_by_key(|fts_dir| {
            std::fs::metadata(fts_dir.join("fts.db"))
                .and_then(|m| m.modified())
                .ok()
        });
        if let Some(newest) = orphans.pop() {
            match std::fs::rename(&newest, &own_fts_dir) {
                Ok(()) => {
                    log::info!("Moved orphaned index {} to {}", newest.display(), own_fts_dir.display());
                    remove_empty_parents(&newest);
                }
                // Typically another volume. A copy there could outlast the
                // init RPC, so the index is rebuilt instead.
                Err(e) => {
                    log::warn!("Could not move orphaned index {}: {}", newest.display(), e);
                    orphans.push(newest);
                }
            }
        }
    }
    for fts_dir in orphans {
        match std::fs::remove_dir_all(&fts_dir) {
            Ok(()) => {
                log::info!("Removed orphaned index at {}", fts_dir.display());
                remove_empty_parents(&fts_dir);
            }
            Err(e) => log::warn!("Could not remove orphaned index at {}: {}", fts_dir.display(), e),
        }
    }
}

/// The `tabmail_fts` directories, in the directories the guess could return,
/// that no profile reads: not this profile's own, and not in a directory with
/// the add-on installed.
fn orphaned_guessed_indexes(data_dir: &Path, guessed_profiles: &[PathBuf]) -> Vec<PathBuf> {
    let Some(addon_id) = data_dir.file_name() else {
        return Vec::new();
    };
    let own = std::fs::canonicalize(data_dir).ok();
    let xpi_name = {
        let mut name = addon_id.to_os_string();
        name.push(".xpi");
        name
    };
    guessed_profiles
        .iter()
        .filter_map(|profile| {
            let all_extension_data = profile.join("browser-extension-data");
            let extension_data = all_extension_data.join(addon_id);
            let fts_dir = extension_data.join("tabmail_fts");
            // The index must physically live in this directory: a symlink on
            // the way to it could lead into another profile, so none is followed.
            let is_real_dir = [&all_extension_data, &extension_data, &fts_dir].iter().all(|dir| {
                std::fs::symlink_metadata(dir)
                    .map(|m| m.file_type().is_dir())
                    .unwrap_or(false)
            });
            let orphaned = is_real_dir
                && std::fs::canonicalize(&extension_data).ok() != own
                && !profile.join("extensions").join(&xpi_name).exists();
            orphaned.then_some(fts_dir)
        })
        .collect()
}

/// Removes the add-on's data directory and `browser-extension-data` above a
/// moved or removed index, only while they are empty.
fn remove_empty_parents(fts_dir: &Path) {
    for dir in fts_dir.ancestors().skip(1).take(2) {
        if std::fs::remove_dir(dir).is_err() {
            break;
        }
    }
}

fn home_dir() -> anyhow::Result<PathBuf> {
    if let Ok(v) = std::env::var("HOME") {
        if !v.is_empty() {
            return Ok(PathBuf::from(v));
        }
    }
    if let Ok(v) = std::env::var("USERPROFILE") {
        if !v.is_empty() {
            return Ok(PathBuf::from(v));
        }
    }
    bail!("Cannot determine home directory")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fts::synonyms::SynonymLookup;

    /// The `fts.db` path the idle step gets beside an in-memory email connection: that connection
    /// is a stand-in, so the step never reads the path.
    const NO_EMAIL_FILE: &str = "";

    // ------------------------------------------------------------------
    // Orphaned indexes left by the profile guess (adopt_or_remove_orphaned_indexes).
    // ------------------------------------------------------------------

    const ADDON_ID: &str = "thunderbird@tabmail.ai";

    fn guess_test_root(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!(
            "tabmail-guess-test-{}-{}",
            name,
            std::process::id()
        ));
        if root.exists() {
            std::fs::remove_dir_all(&root).unwrap();
        }
        std::fs::create_dir_all(&root).unwrap();
        root
    }

    fn data_dir_of(profile: &Path) -> PathBuf {
        profile.join("browser-extension-data").join(ADDON_ID)
    }

    /// Writes an index (fts.db and memory.db) into `profile`'s add-on data directory.
    fn write_index(profile: &Path) -> PathBuf {
        let fts_dir = data_dir_of(profile).join("tabmail_fts");
        std::fs::create_dir_all(&fts_dir).unwrap();
        std::fs::write(fts_dir.join("fts.db"), b"index").unwrap();
        std::fs::write(fts_dir.join("memory.db"), b"memory").unwrap();
        fts_dir
    }

    fn install_addon(profile: &Path) {
        std::fs::create_dir_all(profile.join("extensions")).unwrap();
        std::fs::write(profile.join("extensions").join(format!("{ADDON_ID}.xpi")), b"xpi").unwrap();
    }

    #[test]
    fn removes_guessed_indexes_no_profile_reads() {
        let root = guess_test_root("orphans");
        let own = root.join("Profiles/own.default");
        install_addon(&own);
        let own_index = write_index(&own);
        // The helper's fallback home also holds its models; only the index goes.
        let fallback = root.join(".tabmail");
        let fallback_index = write_index(&fallback);
        std::fs::create_dir_all(fallback.join("models")).unwrap();
        let crash_reports = root.join("Profiles/Crash Reports");
        write_index(&crash_reports);
        let unused_profile = root.join("Profiles/unused.default");
        write_index(&unused_profile);
        std::fs::write(unused_profile.join("prefs.js"), b"").unwrap();

        adopt_or_remove_orphaned_indexes(
            &data_dir_of(&own),
            &[fallback.clone(), crash_reports.clone(), unused_profile.clone(), own.clone()],
        );

        assert!(!fallback_index.exists());
        assert!(!fallback.join("browser-extension-data").exists());
        assert!(fallback.join("models").is_dir());
        assert!(!crash_reports.join("browser-extension-data").exists());
        assert!(crash_reports.is_dir());
        assert!(!unused_profile.join("browser-extension-data").exists());
        assert!(unused_profile.join("prefs.js").exists());
        assert!(own_index.join("fts.db").exists());
        assert!(own_index.join("memory.db").exists());
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn keeps_indexes_a_profile_reads() {
        let root = guess_test_root("kept");
        // This profile's own index, even with the add-on loaded from elsewhere
        // (no xpi in the profile) and reached through a symlinked candidate.
        let own = root.join("custom/own");
        let own_index = write_index(&own);
        let profiles = root.join("Profiles");
        std::fs::create_dir_all(&profiles).unwrap();
        let own_link = profiles.join("own-link");
        std::os::unix::fs::symlink(&own, &own_link).unwrap();
        // Another profile with the add-on installed owns its index.
        let other = profiles.join("other.default");
        install_addon(&other);
        let other_index = write_index(&other);
        // Files beside an orphaned index are not the helper's and stay.
        let shared = profiles.join("shared");
        write_index(&shared);
        std::fs::write(data_dir_of(&shared).join("storage.js"), b"{}").unwrap();

        adopt_or_remove_orphaned_indexes(
            &data_dir_of(&own),
            &[own.clone(), own_link, other.clone(), shared.clone()],
        );

        assert!(own_index.join("fts.db").exists());
        assert!(other_index.join("fts.db").exists());
        assert!(!data_dir_of(&shared).join("tabmail_fts").exists());
        assert!(data_dir_of(&shared).join("storage.js").exists());
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn never_follows_or_removes_a_symlinked_index() {
        let root = guess_test_root("symlink");
        let own = root.join("own");
        std::fs::create_dir_all(data_dir_of(&own)).unwrap();
        let elsewhere = root.join("elsewhere");
        std::fs::create_dir_all(&elsewhere).unwrap();
        std::fs::write(elsewhere.join("fts.db"), b"index").unwrap();
        let linked = root.join("linked");
        std::fs::create_dir_all(data_dir_of(&linked)).unwrap();
        let link = data_dir_of(&linked).join("tabmail_fts");
        std::os::unix::fs::symlink(&elsewhere, &link).unwrap();

        adopt_or_remove_orphaned_indexes(&data_dir_of(&own), &[linked]);

        assert!(std::fs::symlink_metadata(&link).unwrap().file_type().is_symlink());
        assert!(elsewhere.join("fts.db").exists());
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn never_follows_a_symlink_on_the_way_to_an_index() {
        let root = guess_test_root("symlinked-parent");
        let own = root.join("own");
        std::fs::create_dir_all(data_dir_of(&own)).unwrap();
        // `reader` has the add-on and reads its index; `linked` has no add-on
        // but reaches that index through a symlinked parent directory.
        let reader = root.join("reader");
        install_addon(&reader);
        let reader_index = write_index(&reader);
        let linked_whole = root.join("linked-whole");
        std::fs::create_dir_all(&linked_whole).unwrap();
        std::os::unix::fs::symlink(reader.join("browser-extension-data"), linked_whole.join("browser-extension-data")).unwrap();
        let linked_addon = root.join("linked-addon");
        std::fs::create_dir_all(linked_addon.join("browser-extension-data")).unwrap();
        std::os::unix::fs::symlink(data_dir_of(&reader), data_dir_of(&linked_addon)).unwrap();

        adopt_or_remove_orphaned_indexes(&data_dir_of(&own), &[linked_whole, linked_addon]);

        assert!(reader_index.join("fts.db").exists());
        assert!(reader_index.join("memory.db").exists());
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn an_index_that_cannot_be_removed_does_not_stop_the_rest() {
        use std::os::unix::fs::PermissionsExt;
        let root = guess_test_root("locked");
        let own = root.join("own");
        write_index(&own);
        let locked = root.join("locked");
        let locked_index = write_index(&locked);
        std::fs::set_permissions(&locked_index, std::fs::Permissions::from_mode(0o500)).unwrap();
        let removable = root.join("removable");
        let removable_index = write_index(&removable);

        adopt_or_remove_orphaned_indexes(&data_dir_of(&own), &[locked, removable]);

        assert!(locked_index.join("fts.db").exists());
        assert!(!removable_index.exists());
        std::fs::set_permissions(&locked_index, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
    }

    fn set_age(file: &Path, seconds_ago: u64) {
        let when = std::time::SystemTime::now() - std::time::Duration::from_secs(seconds_ago);
        std::fs::File::options().write(true).open(file).unwrap().set_modified(when).unwrap();
    }

    #[test]
    fn moves_the_orphan_with_the_newest_mail_index_into_a_profile_without_one() {
        let root = guess_test_root("adopt");
        let own = root.join("Profiles/own.default");
        install_addon(&own);
        std::fs::create_dir_all(data_dir_of(&own)).unwrap();
        // The newest mail index is created first, sorts first by path and has
        // the older chat memory, so only its fts.db age selects it.
        let fallback = root.join(".tabmail");
        let newest = write_index(&fallback);
        std::fs::write(newest.join("fts.db"), b"newest index").unwrap();
        set_age(&newest.join("fts.db"), 60);
        set_age(&newest.join("memory.db"), 3600);
        let crash_reports = root.join("Profiles/Crash Reports");
        let older = write_index(&crash_reports);
        set_age(&older.join("fts.db"), 3600);
        set_age(&older.join("memory.db"), 60);

        adopt_or_remove_orphaned_indexes(&data_dir_of(&own), &[fallback.clone(), crash_reports.clone(), own.clone()]);

        let own_index = data_dir_of(&own).join("tabmail_fts");
        assert_eq!(std::fs::read(own_index.join("fts.db")).unwrap(), b"newest index");
        assert_eq!(std::fs::read(own_index.join("memory.db")).unwrap(), b"memory");
        assert!(!fallback.join("browser-extension-data").exists());
        assert!(!older.exists());
        assert!(!crash_reports.join("browser-extension-data").exists());
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn never_moves_an_index_a_profile_reads() {
        let root = guess_test_root("adopt-read");
        let own = root.join("own");
        std::fs::create_dir_all(data_dir_of(&own)).unwrap();
        let other = root.join("other");
        install_addon(&other);
        let other_index = write_index(&other);

        adopt_or_remove_orphaned_indexes(&data_dir_of(&own), &[other]);

        assert!(other_index.join("fts.db").exists());
        assert!(!data_dir_of(&own).join("tabmail_fts").exists());
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn an_orphan_that_cannot_be_moved_is_removed() {
        use std::os::unix::fs::PermissionsExt;
        let root = guess_test_root("adopt-fail");
        let own = root.join("own");
        std::fs::create_dir_all(data_dir_of(&own)).unwrap();
        std::fs::set_permissions(data_dir_of(&own), std::fs::Permissions::from_mode(0o500)).unwrap();
        let orphan = root.join("orphan");
        let orphan_index = write_index(&orphan);

        adopt_or_remove_orphaned_indexes(&data_dir_of(&own), &[orphan]);

        std::fs::set_permissions(data_dir_of(&own), std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(!orphan_index.exists());
        assert!(!data_dir_of(&own).join("tabmail_fts").exists());
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn profile_candidates_are_the_non_hidden_directories() {
        let root = guess_test_root("candidates");
        std::fs::create_dir_all(root.join("a.default")).unwrap();
        std::fs::create_dir_all(root.join("Crash Reports")).unwrap();
        std::fs::create_dir_all(root.join(".hidden")).unwrap();
        std::fs::write(root.join("profiles.ini"), b"").unwrap();

        let mut names: Vec<String> = profile_dir_candidates(&root)
            .unwrap()
            .iter()
            .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
            .collect();
        names.sort();

        assert_eq!(names, vec!["Crash Reports".to_string(), "a.default".to_string()]);
        assert!(profile_dir_candidates(&root.join("missing")).is_err());
        std::fs::remove_dir_all(&root).unwrap();
    }

    // ------------------------------------------------------------------
    // Dispatch-layer tests for the msgId key-range RPCs (tabmail-thunderbird
    // ADR-021). The db-layer semantics are covered in
    // fts::db::tests; these pin the JSON-RPC surface the addon actually
    // talks to: method routing, param validation, envelope shape, and the
    // unknown-method error the addon's feature-detection relies on.
    // ------------------------------------------------------------------

    fn test_conns() -> (Connection, Connection) {
        let email = Connection::open_in_memory().unwrap();
        email
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS message_ids (msgId TEXT PRIMARY KEY);\
                 CREATE TABLE IF NOT EXISTS message_folder_membership (\
                     msgId TEXT PRIMARY KEY, folderId TEXT NOT NULL\
                 ) WITHOUT ROWID;\
                 CREATE INDEX idx_message_folder_membership_folder_msg \
                     ON message_folder_membership(folderId, msgId);",
            )
            .unwrap();
        let memory = Connection::open_in_memory().unwrap();
        (email, memory)
    }

    fn insert_keys(conn: &Connection, keys: &[&str]) {
        for key in keys {
            conn.execute(
                "INSERT OR IGNORE INTO message_ids (msgId) VALUES (?1)",
                rusqlite::params![key],
            )
            .unwrap();
        }
    }

    fn insert_memberships(conn: &Connection, rows: &[(&str, Option<&str>)]) {
        for (msg_id, folder_id) in rows {
            conn.execute(
                "INSERT INTO message_ids (msgId) VALUES (?1)",
                rusqlite::params![msg_id],
            )
            .unwrap();
            if let Some(folder_id) = folder_id {
                conn.execute(
                    "INSERT INTO message_folder_membership (msgId, folderId) VALUES (?1, ?2)",
                    rusqlite::params![msg_id, folder_id],
                )
                .unwrap();
            }
        }
    }

    fn dispatch_read(
        email: &Connection,
        memory: &Connection,
        method: &str,
        params: Value,
    ) -> anyhow::Result<Value> {
        let synonyms = SynonymLookup::new();
        handle_read_request(
            email,
            memory,
            Path::new("/nonexistent/email.db"),
            Path::new("/nonexistent/memory.db"),
            None,
            &synonyms,
            method,
            "test-1",
            &params,
        )
    }

    fn dispatch_write(
        email: &mut Connection,
        memory: &mut Connection,
        method: &str,
        params: Value,
    ) -> anyhow::Result<Value> {
        let mut known_years = HashSet::new();
        let reader_email = Mutex::new(Connection::open_in_memory().unwrap());
        let reader_memory = Mutex::new(Connection::open_in_memory().unwrap());
        handle_write_request(
            email,
            memory,
            &mut known_years,
            Path::new("/nonexistent/email.db"),
            Path::new("/nonexistent/memory.db"),
            None,
            &reader_email,
            &reader_memory,
            method,
            "test-write-1",
            &params,
            &mut MemoryTrimWork { budget: trim_budget(), pending: None },
        )
    }

    #[test]
    fn test_idle_step_converts_until_nothing_is_left() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE VIRTUAL TABLE messages_fts_2005 USING fts5(msgId, subject, from_, to_, cc, bcc, body)").unwrap();
        let (mut attempted, mut shards_left) = (HashSet::new(), true);
        assert!(convert_one_shard_when_idle(&mut conn, &mut attempted, &mut shards_left));
        assert!(!convert_one_shard_when_idle(&mut conn, &mut attempted, &mut shards_left));
        assert!(!shards_left);
    }

    #[test]
    fn test_idle_step_stops_for_this_process_on_an_error() {
        let mut conn = Connection::open_in_memory().unwrap();
        // A shard-like name the column check cannot query: listing stale shards fails.
        conn.execute_batch(r#"CREATE TABLE "messages_fts_2005 x" (a TEXT)"#).unwrap();
        assert!(crate::fts::db::rebuild_next_stale_shard(&mut conn, &mut HashSet::new()).is_err());
        let (mut attempted, mut shards_left) = (HashSet::new(), true);
        for _ in 0..3 {
            assert!(!convert_one_shard_when_idle(&mut conn, &mut attempted, &mut shards_left), "an error must not keep the writer busy");
        }
        assert!(!shards_left);
    }

    #[test]
    fn test_memory_compaction_stops_for_this_process_on_an_error() {
        let dir = std::env::temp_dir().join(format!("tabmail-compact-error-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("memory.db");
        let writer = Connection::open(&path).unwrap();
        writer
            .execute_batch(
                "PRAGMA auto_vacuum = INCREMENTAL; CREATE TABLE t (a);
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 500) INSERT INTO t SELECT zeroblob(4000) FROM n;
                 DELETE FROM t;",
            )
            .unwrap();
        drop(writer);
        // Space to give back, on a connection that cannot write it.
        let conn = Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        assert!(memory_db::compact_memory_step(&conn, false).is_err());
        let (mut compacting, mut stopped) = (false, false);
        for _ in 0..3 {
            assert!(!compact_when_idle(&conn, "Memory", &mut compacting, &mut stopped, memory_db::compact_memory_step), "an error must not keep the writer busy");
        }
        drop(conn);
        // Once the fault is gone, this process still does not try again (a failing VACUUM can take
        // seconds per GB) ...
        let writer = Connection::open(&path).unwrap();
        let free = || -> i64 { writer.query_row("PRAGMA freelist_count", [], |r| r.get(0)).unwrap() };
        let before = free();
        assert!(!compact_when_idle(&writer, "Memory", &mut compacting, &mut stopped, memory_db::compact_memory_step));
        assert_eq!(free(), before, "a stopped compaction must not run");
        // ... and the next start does.
        let (mut compacting, mut stopped) = (false, false);
        while compact_when_idle(&writer, "Memory", &mut compacting, &mut stopped, memory_db::compact_memory_step) {}
        assert_eq!(free(), 0);
        drop(writer);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_idle_memory_compaction_once_begun_frees_every_page() {
        let dir = std::env::temp_dir().join(format!("tabmail-compact-begun-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let conn = Connection::open(dir.join("memory.db")).unwrap();
        conn.execute_batch(
            "PRAGMA auto_vacuum = INCREMENTAL; CREATE TABLE t (a);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 20000) INSERT INTO t SELECT zeroblob(3000) FROM n;
             DELETE FROM t WHERE rowid <= 2600;",
        )
        .unwrap();
        let pragma = |name: &str| -> i64 { conn.query_row(&format!("PRAGMA {name}"), [], |r| r.get(0)).unwrap() };
        let (free, pages, step) = (pragma("freelist_count"), pragma("page_count"), config::memory::COMPACT_STEP_PAGES);
        // Due to start, and after one step fewer than the starting share are free but some are.
        assert!(free * 100 >= pages * config::memory::COMPACT_MIN_FREE_PERCENT, "{free} of {pages}");
        assert!(free > step && (free - step) * 100 < (pages - step) * config::memory::COMPACT_MIN_FREE_PERCENT, "{free} of {pages}");

        let (mut compacting, mut stopped) = (false, false);
        let mut steps = 0;
        while compact_when_idle(&conn, "Memory", &mut compacting, &mut stopped, memory_db::compact_memory_step) {
            steps += 1;
            assert!(steps < 100, "compaction must finish");
        }

        assert_eq!(pragma("freelist_count"), 0, "a compaction begun goes on until no page is free");
        assert!(!compacting && !stopped);
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_writer_serves_a_waiting_request_after_at_most_one_shard() {
        let (tx, rx) = mpsc::channel();
        let mut conversions = 0;
        // The request arrives while the first shard converts.
        let next = next_write_request(&rx, || {
            conversions += 1;
            tx.send("request").unwrap();
            conversions < 10 // more shards remain; bounded so a regression fails instead of spinning
        });
        assert_eq!(next, Some("request"));
        assert_eq!(conversions, 1, "the request must not wait for the next shard");
    }

    /// A memory in a temporary folder holding `n` text-only exchanges, oldest first.
    fn memory_with_exchanges(name: &str, n: usize) -> (PathBuf, Connection) {
        let (dir, _path, conn) = memory_file_with_exchanges(name, n);
        (dir, conn)
    }

    /// `memory_with_exchanges`, also giving the memory file's path.
    fn memory_file_with_exchanges(name: &str, n: usize) -> (PathBuf, PathBuf, Connection) {
        unsafe {
            rusqlite::ffi::sqlite3_auto_extension(Some(std::mem::transmute(
                sqlite_vec::sqlite3_vec_init as *const (),
            )));
        }
        let dir = std::env::temp_dir().join(format!("tabmail-idle-trim-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (path, mut conn) = memory_db::open_or_create_memory_db(&dir).unwrap();
        let filler = "planning notes for the quarterly review meeting ".repeat(20);
        let rows: Vec<Value> = (0..n)
            .map(|i| serde_json::json!({
                "memId": format!("turn:{i}"), "role": "session", "content": format!("[USER]: {i} {filler}"),
                "sessionId": "persistent_chat", "turnIndex": 0, "dateMs": i as i64,
            }))
            .collect();
        memory_db::memory_index_batch(&mut conn, &rows, None).unwrap();
        (dir, path, conn)
    }

    /// A memory request as the writer serves it, with this writer's memory trim.
    fn memory_write(memory: &mut Connection, memory_db: &Path, trim: &mut MemoryTrimWork, method: &str, params: Value) -> anyhow::Result<Value> {
        let mut email = Connection::open_in_memory().unwrap();
        let reader_email = Mutex::new(Connection::open_in_memory().unwrap());
        let reader_memory = Mutex::new(Connection::open_in_memory().unwrap());
        handle_write_request(&mut email, memory, &mut HashSet::new(), Path::new("/nonexistent/email.db"), memory_db, None,
            &reader_email, &reader_memory, method, "m", &params, trim)
    }

    fn oldest_and_newest(memory: &Connection) -> (i64, i64) {
        memory.query_row("SELECT MIN(dateMs), MAX(dateMs) FROM memory_meta", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap()
    }

    /// A memory request cut short after 1 ms, as the writer serves one whose own trim runs out of time.
    fn cut_short(memory: &mut Connection, memory_db: &Path, trim: &mut MemoryTrimWork, method: &str, params: Value) {
        trim.budget = std::time::Duration::from_millis(1);
        let answer = memory_write(memory, memory_db, trim, method, params).unwrap();
        assert_eq!(answer["result"]["withinLimit"], false, "{method}: the request's own trim must be cut short");
    }

    #[test]
    fn test_a_memory_trim_cut_short_is_finished_by_the_idle_writer_one_bounded_step_at_a_time() {
        // A `memoryTrim` whose own trim runs out of time, and no request follows.
        let (dir, memory_db, mut memory) = memory_file_with_exchanges("handoff", 3000);
        let limit = memory_db::memory_used_bytes(&memory).unwrap() / 4;
        let mut idle = IdleWork::new();

        cut_short(&mut memory, &memory_db, &mut idle.memory_trim, "memoryTrim", serde_json::json!({ "maxBytes": limit }));
        assert_eq!(idle.memory_trim.pending, Some(limit));
        let mut email = Connection::open_in_memory().unwrap();
        let mut left = memory_db::memory_db_count(&memory).unwrap();
        // On a busy machine a step's time can be over before it removes a row (here: no time at all).
        idle.memory_trim.budget = std::time::Duration::ZERO;
        assert!(idle.step(&mut email, Path::new(NO_EMAIL_FILE), &mut memory), "a step out of time leaves the trim to the next");
        assert_eq!(memory_db::memory_db_count(&memory).unwrap(), left);
        // One idle step has the trim's own budget (here 1 ms), not more: the writer looks for
        // requests between steps, so a step must never run the whole trim.
        idle.memory_trim.budget = std::time::Duration::from_millis(1);
        let (mut steps, mut removing_steps) = (0, 0);
        loop {
            let more = idle.step(&mut email, Path::new(NO_EMAIL_FILE), &mut memory);
            let now = memory_db::memory_db_count(&memory).unwrap();
            removing_steps += i32::from(now < left);
            left = now;
            steps += 1;
            if steps == 1 {
                assert!(more, "more is left after one step");
                assert!(memory_db::memory_used_bytes(&memory).unwrap() > limit, "one step must not run the whole trim");
            }
            if !more {
                break;
            }
            assert!(steps < 100_000, "the idle writer must finish the trim and stop");
        }
        assert!(removing_steps > 1, "the steps share the trim: {removing_steps} of {steps} removed rows");

        assert!(memory_db::memory_used_bytes(&memory).unwrap() <= limit);
        assert_eq!(idle.memory_trim.pending, None);
        // The oldest exchanges went, and every newer one stayed.
        let kept = memory_db::memory_db_count(&memory).unwrap();
        assert!(kept > 0);
        assert_eq!(oldest_and_newest(&memory), (3000 - kept, 2999));
        // The space it freed went back too: compaction runs once the trim ends.
        let free: i64 = memory.query_row("PRAGMA freelist_count", [], |r| r.get(0)).unwrap();
        assert_eq!(free, 0);
        drop(memory);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_a_batch_cut_short_leaves_nothing_for_the_idle_writer() {
        // A batch's limit can be older than the client's latest `memoryTrim`, so only that batch
        // trims for it; the idle writer removes nothing more.
        let (dir, memory_db, mut memory) = memory_file_with_exchanges("batch-handoff", 3000);
        let limit = memory_db::memory_used_bytes(&memory).unwrap() / 4;
        let mut idle = IdleWork::new();
        let params = serde_json::json!({
            "rows": [{
                "memId": "turn:3000", "role": "session", "content": "[USER]: 3000",
                "sessionId": "persistent_chat", "turnIndex": 0, "dateMs": 3000,
            }],
            "maxBytes": limit,
        });

        cut_short(&mut memory, &memory_db, &mut idle.memory_trim, "memoryIndexBatch", params);
        assert_eq!(idle.memory_trim.pending, None);
        let count = memory_db::memory_db_count(&memory).unwrap();
        let mut email = Connection::open_in_memory().unwrap();
        let mut steps = 0;
        while idle.step(&mut email, Path::new(NO_EMAIL_FILE), &mut memory) {
            steps += 1;
            assert!(steps < 100_000, "the idle writer must stop");
        }
        assert_eq!(memory_db::memory_db_count(&memory).unwrap(), count, "the idle writer removes nothing");
        assert!(memory_db::memory_used_bytes(&memory).unwrap() > limit);
        drop(memory);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_the_writer_finishes_a_trim_its_request_left_while_no_request_follows() {
        // The writer thread itself: a `memoryTrim`'s own trim runs out of time, the client stays
        // connected and sends nothing more (or only an unrelated write, queued right behind it),
        // and memory still settles within the limit.
        for then_unrelated in [false, true] {
            let case = if then_unrelated { "memoryTrim then memoryRemoveBatch" } else { "memoryTrim" };
            let (dir, memory_db, memory) = memory_file_with_exchanges(&format!("writer-{then_unrelated}"), 3000);
            let limit = memory_db::memory_used_bytes(&memory).unwrap() / 4;
            drop(memory);
            let (email_db, email, known_years) = crate::fts::db::open_or_create_db(&dir.join("email")).unwrap();
            let memory = memory_db::open_memory_writer_connection(&memory_db).unwrap();
            let answers = Arc::new(Mutex::new(Vec::<u8>::new()));
            let out: Arc<Mutex<dyn Write + Send>> = answers.clone();
            let mut idle = IdleWork::new();
            idle.memory_trim.budget = std::time::Duration::from_millis(1);
            let (tx, rx) = mpsc::channel();
            let writer = {
                let memory_db = memory_db.clone();
                std::thread::spawn(move || {
                    writer_thread_main(rx, email, memory, known_years, None, out, email_db, memory_db,
                        Arc::new(Mutex::new(Connection::open_in_memory().unwrap())),
                        Arc::new(Mutex::new(Connection::open_in_memory().unwrap())), idle)
                })
            };
            let params = serde_json::json!({ "maxBytes": limit });
            tx.send(ThreadMessage { method: "memoryTrim".to_string(), id: "m".to_string(), params }).unwrap();
            if then_unrelated {
                let params = serde_json::json!({ "ids": [] });
                tx.send(ThreadMessage { method: "memoryRemoveBatch".to_string(), id: "u".to_string(), params }).unwrap();
            }

            // Generous deadlines: on a loaded machine the writer is slow, not wrong.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
            let expected = if then_unrelated { 2 } else { 1 };
            let answers = loop {
                let bytes = answers.lock().unwrap().clone();
                let mut frames = Vec::new();
                let mut rest = &bytes[..];
                while rest.len() >= 4 {
                    let len = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
                    if rest.len() < 4 + len {
                        break;
                    }
                    frames.push(serde_json::from_slice::<Value>(&rest[4..4 + len]).unwrap());
                    rest = &rest[4 + len..];
                }
                if frames.len() >= expected {
                    break frames;
                }
                assert!(std::time::Instant::now() < deadline, "{case}: no answer");
                std::thread::sleep(std::time::Duration::from_millis(20));
            };
            assert_eq!(answers.len(), expected, "{case}");
            assert_eq!(answers[0]["id"], "m");
            assert_eq!(answers[0]["result"]["withinLimit"], false, "{case}: the request's own trim must be cut short");
            if then_unrelated {
                assert_eq!(answers[1]["id"], "u");
                assert_eq!(answers[1]["result"]["count"], 0, "{case}: the unrelated write removes nothing");
            }
            let reader = memory_db::open_read_only_memory_connection(&memory_db).unwrap();
            while memory_db::memory_used_bytes(&reader).unwrap() > limit {
                assert!(std::time::Instant::now() < deadline, "{case}: memory must settle with no further request");
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            drop(reader);
            drop(tx);
            writer.join().unwrap();

            // Durable: the file, opened again, is within the limit, the oldest exchanges went and
            // every newer one stayed.
            let (_path, memory) = memory_db::open_or_create_memory_db(&dir).unwrap();
            assert!(memory_db::memory_used_bytes(&memory).unwrap() <= limit, "{case}");
            let kept = memory_db::memory_db_count(&memory).unwrap();
            assert!(kept > 0, "{case}");
            assert_eq!(oldest_and_newest(&memory), (3000 - kept, 2999), "{case}");
            drop(memory);
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }

    #[test]
    fn test_only_the_latest_memory_trim_decides_what_is_left_to_trim_while_idle() {
        let (dir, db, mut memory) = memory_file_with_exchanges("latest", 3000);
        let used = memory_db::memory_used_bytes(&memory).unwrap();
        let (low, lower) = (used / 2, used / 4);
        let mut trim = MemoryTrimWork { budget: trim_budget(), pending: None };

        cut_short(&mut memory, &db, &mut trim, "memoryTrim", serde_json::json!({ "maxBytes": low }));
        assert_eq!(trim.pending, Some(low));
        // A refused or unrelated request changes nothing.
        assert!(memory_write(&mut memory, &db, &mut trim, "memoryTrim", serde_json::json!({ "maxBytes": 0 })).is_err());
        assert!(memory_write(&mut memory, &db, &mut trim, "memoryIndexBatch", serde_json::json!({ "rows": [], "maxBytes": "many" })).is_err());
        memory_write(&mut memory, &db, &mut trim, "memoryRemoveBatch", serde_json::json!({ "ids": [] })).unwrap();
        assert_eq!(trim.pending, Some(low));
        // A batch, with a limit cut short or with none, changes nothing either.
        cut_short(&mut memory, &db, &mut trim, "memoryIndexBatch", serde_json::json!({ "rows": [], "maxBytes": lower }));
        assert_eq!(trim.pending, Some(low));
        memory_write(&mut memory, &db, &mut trim, "memoryIndexBatch", serde_json::json!({ "rows": [] })).unwrap();
        assert_eq!(trim.pending, Some(low));
        // The latest `memoryTrim` wins.
        cut_short(&mut memory, &db, &mut trim, "memoryTrim", serde_json::json!({ "maxBytes": lower }));
        assert_eq!(trim.pending, Some(lower));
        // A trim that ends within its limit: nothing left.
        let answer = memory_write(&mut memory, &db, &mut trim, "memoryTrim", serde_json::json!({ "maxBytes": used * 2 })).unwrap();
        assert_eq!(answer["result"]["withinLimit"], true);
        assert_eq!(trim.pending, None);
        // A clear: nothing left.
        cut_short(&mut memory, &db, &mut trim, "memoryTrim", serde_json::json!({ "maxBytes": lower / 2 }));
        assert_eq!(trim.pending, Some(lower / 2));
        memory_write(&mut memory, &db, &mut trim, "memoryClear", serde_json::json!({})).unwrap();
        assert_eq!(trim.pending, None);
        drop(memory);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_a_batch_carrying_an_older_limit_never_resumes_a_trim_a_newer_limit_ended() {
        // The client lowers its limit, then raises it; a batch built before the raise still carries
        // the low limit. Once that batch's own trim ends, nothing more of the memory may go.
        let (dir, db, mut memory) = memory_file_with_exchanges("older-limit", 3000);
        let used = memory_db::memory_used_bytes(&memory).unwrap();
        let low = used / 4;
        let mut idle = IdleWork::new();

        cut_short(&mut memory, &db, &mut idle.memory_trim, "memoryTrim", serde_json::json!({ "maxBytes": low }));
        let answer = memory_write(&mut memory, &db, &mut idle.memory_trim, "memoryTrim", serde_json::json!({ "maxBytes": used * 2 })).unwrap();
        assert_eq!(answer["result"]["withinLimit"], true);
        cut_short(&mut memory, &db, &mut idle.memory_trim, "memoryIndexBatch", serde_json::json!({ "rows": [], "maxBytes": low }));
        assert_eq!(idle.memory_trim.pending, None);
        let count = memory_db::memory_db_count(&memory).unwrap();
        let mut email = Connection::open_in_memory().unwrap();
        let mut steps = 0;
        while idle.step(&mut email, Path::new(NO_EMAIL_FILE), &mut memory) {
            steps += 1;
            assert!(steps < 100_000, "the idle writer must stop");
        }
        assert_eq!(memory_db::memory_db_count(&memory).unwrap(), count, "the idle writer removes nothing");
        drop(memory);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_an_idle_trim_that_meets_a_storage_error_stops_and_the_next_limited_write_retries() {
        let (dir, db, mut memory) = memory_file_with_exchanges("fault", 20);
        let rowids = |memory: &Connection, table: &str| -> Vec<i64> {
            memory.prepare(&format!("SELECT rowid FROM {table} ORDER BY rowid")).unwrap()
                .query_map([], |r| r.get(0)).unwrap().collect::<Result<_, _>>().unwrap()
        };
        let before = rowids(&memory, "memory_ids");
        let limit = memory_db::memory_used_bytes(&memory).unwrap() * 9 / 10;
        memory.execute_batch("CREATE TRIGGER fail_delete BEFORE DELETE ON memory_ids BEGIN SELECT RAISE(ABORT, 'injected storage failure'); END;").unwrap();

        let mut pending = Some(limit);
        assert!(!trim_memory_when_idle(&mut memory, &mut pending, trim_budget(), &AtomicBool::new(false)), "a storage error must end the idle trim");
        assert_eq!(pending, None, "and it is not tried again while idle");
        let changes = memory.total_changes();
        for _ in 0..3 {
            assert!(!trim_memory_when_idle(&mut memory, &mut pending, trim_budget(), &AtomicBool::new(false)));
        }
        assert_eq!(memory.total_changes(), changes, "no further attempt");
        for table in ["memory_ids", "memory_meta", "memory_fts"] {
            assert_eq!(rowids(&memory, table), before, "every exchange is whole in {table}");
        }

        memory.execute_batch("DROP TRIGGER fail_delete;").unwrap();
        let mut trim = MemoryTrimWork { budget: trim_budget(), pending: None };
        let answer = memory_write(&mut memory, &db, &mut trim, "memoryTrim", serde_json::json!({ "maxBytes": limit })).unwrap();
        assert_eq!(answer["result"]["withinLimit"], true, "the next limited write trims again");
        assert!(memory_db::memory_db_count(&memory).unwrap() < before.len() as i64);
        drop(memory);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_an_idle_trim_whose_row_count_fails_stops_and_the_next_limited_write_retries() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        // Test-only fault: an SQLite authorizer denies the whole-table read of `memory_fts` (the
        // row count after a trim step), counting each denial.
        unsafe extern "C" fn deny_fts_count(
            denied: *mut std::ffi::c_void, action: i32, table: *const std::ffi::c_char,
            column: *const std::ffi::c_char, _: *const std::ffi::c_char, _: *const std::ffi::c_char,
        ) -> i32 {
            let whole_table = column.is_null() || std::ffi::CStr::from_ptr(column).to_bytes().is_empty();
            if action == rusqlite::ffi::SQLITE_READ && !table.is_null()
                && std::ffi::CStr::from_ptr(table).to_bytes() == b"memory_fts" && whole_table
            {
                (*(denied as *const AtomicUsize)).fetch_add(1, Ordering::SeqCst);
                rusqlite::ffi::SQLITE_DENY
            } else {
                rusqlite::ffi::SQLITE_OK
            }
        }
        let (dir, db, mut memory) = memory_file_with_exchanges("count-fault", 20);
        // Within reach: an empty memory's own size is above half of this small one.
        let limit = memory_db::memory_used_bytes(&memory).unwrap() * 9 / 10;
        let denied = AtomicUsize::new(0);
        let status = unsafe {
            rusqlite::ffi::sqlite3_set_authorizer(memory.handle(), Some(deny_fts_count), &denied as *const AtomicUsize as *mut _)
        };
        assert_eq!(status, rusqlite::ffi::SQLITE_OK);

        // A step with no time left removes nothing, so the count decides whether more is left.
        let mut pending = Some(limit);
        let more = trim_memory_when_idle(&mut memory, &mut pending, std::time::Duration::ZERO, &AtomicBool::new(false));
        assert_eq!(denied.load(Ordering::SeqCst), 1, "the fault must hit the count after the step");
        assert!(!more, "a failed count must end the idle trim");
        assert_eq!(pending, None, "and it is not tried again while idle");
        let changes = memory.total_changes();
        for _ in 0..3 {
            assert!(!trim_memory_when_idle(&mut memory, &mut pending, trim_budget(), &AtomicBool::new(false)));
        }
        assert_eq!(memory.total_changes(), changes, "no further attempt");
        assert_eq!(denied.load(Ordering::SeqCst), 1);
        unsafe { rusqlite::ffi::sqlite3_set_authorizer(memory.handle(), None, std::ptr::null_mut()) };
        assert_eq!(memory_db::memory_db_count(&memory).unwrap(), 20, "every exchange stays");

        let mut trim = MemoryTrimWork { budget: trim_budget(), pending: None };
        let answer = memory_write(&mut memory, &db, &mut trim, "memoryTrim", serde_json::json!({ "maxBytes": limit })).unwrap();
        assert_eq!(answer["result"]["withinLimit"], true, "the next limited write trims again");
        assert!(memory_db::memory_db_count(&memory).unwrap() < 20);
        drop(memory);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_an_idle_trim_step_stops_at_once_once_the_client_has_gone() {
        // A step with all the time it could want, but the client closed stdin: it removes nothing
        // more and lets go of the memory, so a helper started in its place can write to it.
        let (dir, mut memory) = memory_with_exchanges("client-gone", 3000);
        let limit = memory_db::memory_used_bytes(&memory).unwrap() / 4;
        let mut idle = IdleWork::new();
        idle.memory_trim.budget = std::time::Duration::from_secs(600);
        idle.memory_trim.pending = Some(limit);
        idle.client_gone.store(true, Ordering::Relaxed);
        let mut email = Connection::open_in_memory().unwrap();

        idle.step(&mut email, Path::new(NO_EMAIL_FILE), &mut memory);
        assert_eq!(memory_db::memory_db_count(&memory).unwrap(), 3000, "no row removed once the client has gone");
        assert!(memory_db::memory_used_bytes(&memory).unwrap() > limit);
        assert!(memory.is_autocommit(), "no transaction left open");
        // Two-sided: with the client still there, the same step trims.
        idle.client_gone.store(false, Ordering::Relaxed);
        idle.step(&mut email, Path::new(NO_EMAIL_FILE), &mut memory);
        assert!(memory_db::memory_used_bytes(&memory).unwrap() <= limit);
        drop(memory);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_dropping_the_writer_sender_tells_the_idle_writer_the_client_has_gone() {
        let idle = IdleWork::new();
        let (tx, rx) = mpsc::channel::<ThreadMessage>();
        let sender = WriterSender { tx, client_gone: Arc::clone(&idle.client_gone) };
        sender.send(ThreadMessage { method: "memoryStats".to_string(), id: "q".to_string(), params: Value::Null }).unwrap();
        assert!(!idle.client_gone.load(Ordering::Relaxed), "not while the client is there");
        drop(sender);
        assert!(idle.client_gone.load(Ordering::Relaxed));
        // A request already sent is still answered; then the writer sees the disconnect.
        assert_eq!(rx.try_recv().unwrap().id, "q");
        assert!(matches!(rx.try_recv(), Err(mpsc::TryRecvError::Disconnected)));
    }

    #[test]
    fn test_an_idle_trim_step_stops_at_the_next_row_when_the_client_goes_during_it() {
        // The client goes while the step is deleting: an update hook sets the flag at the first
        // row the trim deletes, inside its open write transaction.
        unsafe extern "C" fn gone_at_first_delete(
            flag: *mut std::ffi::c_void, operation: i32, _: *const std::ffi::c_char,
            table: *const std::ffi::c_char, _: i64,
        ) {
            if operation == rusqlite::ffi::SQLITE_DELETE && !table.is_null()
                && std::ffi::CStr::from_ptr(table).to_bytes() == b"memory_meta"
            {
                (*(flag as *const AtomicBool)).store(true, Ordering::Relaxed);
            }
        }
        let (dir, db, mut memory) = memory_file_with_exchanges("gone-during", 3000);
        // No merge left from indexing, so the step reaches its deletions at once.
        memory.execute("INSERT INTO memory_fts(memory_fts) VALUES('optimize')", []).unwrap();
        let limit = memory_db::memory_used_bytes(&memory).unwrap() / 4;
        let mut idle = IdleWork::new();
        idle.memory_trim.budget = std::time::Duration::from_secs(600);
        idle.memory_trim.pending = Some(limit);
        unsafe {
            rusqlite::ffi::sqlite3_update_hook(memory.handle(), Some(gone_at_first_delete),
                Arc::as_ptr(&idle.client_gone) as *mut std::ffi::c_void);
        }
        let mut email = Connection::open_in_memory().unwrap();

        idle.step(&mut email, Path::new(NO_EMAIL_FILE), &mut memory);
        assert!(idle.client_gone.load(Ordering::Relaxed), "the fixture must mark the client gone during a delete");
        assert!(memory.is_autocommit(), "the stopped step commits and holds no write transaction");
        assert_eq!(memory_db::memory_db_count(&memory).unwrap(), 2999, "one whole exchange goes, then it stops");
        unsafe { rusqlite::ffi::sqlite3_update_hook(memory.handle(), None, std::ptr::null_mut()) };
        // A helper started in its place writes at once, and every other exchange is whole.
        let next = memory_db::open_memory_writer_connection(&db).unwrap();
        next.execute("INSERT INTO memory_ids(memId) VALUES('successor')", []).unwrap();
        for table in ["memory_fts", "memory_meta"] {
            let kept: Vec<i64> = next.prepare(&format!("SELECT rowid FROM {table} ORDER BY rowid")).unwrap()
                .query_map([], |r| r.get(0)).unwrap().collect::<Result<_, _>>().unwrap();
            assert_eq!((kept.len(), kept.first(), kept.last()), (2999, Some(&2), Some(&3000)), "{table}");
        }
        drop(next);
        drop(memory);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// An email database in a temporary folder with one shard in the schema from before the
    /// attachmentNames column, holding `n` messages, so the idle writer has a shard to convert.
    fn email_with_a_stale_shard(name: &str, n: usize) -> (PathBuf, PathBuf, Connection) {
        // The email database opens sqlite-vec tables, as main() registers it for.
        memory_db::tests::register_vec();
        let dir = std::env::temp_dir().join(format!("tabmail-idle-stop-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (path, conn, _years) = open_or_create_db(&dir).unwrap();
        conn.execute_batch(&format!(
            r#"CREATE VIRTUAL TABLE messages_fts_2005 USING fts5(
                msgId, subject, from_, to_, cc, bcc, body,
                tokenize = "{}", prefix = '{}');
            WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM i WHERE n < {n})
            INSERT INTO messages_fts_2005(rowid, msgId, subject, from_, to_, cc, bcc, body)
                SELECT n, 'acc:/:' || n, 'Budget review ' || n, 'sender@example.com', '', '', '',
                    'planning notes for the quarterly review meeting ' || n FROM i;"#,
            crate::config::sqlite::FTS_TOKENIZE,
            crate::config::sqlite::FTS_PREFIXES,
        )).unwrap();
        (dir, path, conn)
    }

    /// Whether the 2005 shard still has the old schema, and how many messages it holds.
    fn shard_2005(conn: &Connection) -> (bool, i64) {
        let sql: String = conn.query_row("SELECT sql FROM sqlite_master WHERE name = 'messages_fts_2005'", [], |r| r.get(0)).unwrap();
        let rows = conn.query_row("SELECT count(*) FROM messages_fts_2005", [], |r| r.get(0)).unwrap();
        (!sql.contains("attachmentNames"), rows)
    }

    /// A statement long enough to meet the stop check many times over, as a request's would be.
    fn long_statement(conn: &Connection) -> rusqlite::Result<i64> {
        conn.query_row("WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM i WHERE n < 100000) SELECT count(*) FROM i", [], |r| r.get(0))
    }

    #[test]
    fn test_an_idle_shard_conversion_stops_once_the_client_has_gone() {
        // #75: converting a shard is one transaction, so it can't stop at a row as the trim does.
        // Once the client has closed the helper, SQLite interrupts it: the shard stays as it was
        // for the next start, and the write lock is free for a helper started in its place.
        let (dir, path, mut email) = email_with_a_stale_shard("shard", 5000);
        let mut memory = Connection::open_in_memory().unwrap();
        let mut idle = IdleWork::new();
        idle.client_gone.store(true, Ordering::Relaxed);

        idle.step(&mut email, &path, &mut memory);
        assert_eq!(shard_2005(&email), (true, 5000), "the shard is left whole and unconverted");
        assert!(email.is_autocommit(), "no transaction left open");
        // The check is on only while the step runs: what the writer answers next is not cut short.
        assert_eq!(long_statement(&email).unwrap(), 100000);

        // Two-sided: with the client still there, the same step converts it.
        let mut idle = IdleWork::new();
        idle.step(&mut email, &path, &mut memory);
        assert_eq!(shard_2005(&email), (false, 5000));
        drop(email);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_an_idle_shard_conversion_stops_when_the_client_goes_during_it() {
        // The client goes while the shard is being copied: an update hook sets the flag at the
        // first message written to the new shard, inside the conversion's transaction.
        unsafe extern "C" fn gone_at_first_copy(
            flag: *mut std::ffi::c_void, operation: i32, _: *const std::ffi::c_char,
            table: *const std::ffi::c_char, _: i64,
        ) {
            if operation == rusqlite::ffi::SQLITE_INSERT && !table.is_null()
                && std::ffi::CStr::from_ptr(table).to_bytes() == b"messages_fts_2005_retok_content"
            {
                (*(flag as *const AtomicBool)).store(true, Ordering::Relaxed);
            }
        }
        let (dir, path, mut email) = email_with_a_stale_shard("shard-during", 5000);
        let mut memory = Connection::open_in_memory().unwrap();
        let mut idle = IdleWork::new();
        unsafe {
            rusqlite::ffi::sqlite3_update_hook(email.handle(), Some(gone_at_first_copy),
                Arc::as_ptr(&idle.client_gone) as *mut std::ffi::c_void);
        }

        idle.step(&mut email, &path, &mut memory);
        assert!(idle.client_gone.load(Ordering::Relaxed), "the fixture must mark the client gone during the copy");
        unsafe { rusqlite::ffi::sqlite3_update_hook(email.handle(), None, std::ptr::null_mut()) };
        assert!(email.is_autocommit(), "no transaction left open");
        assert_eq!(shard_2005(&email), (true, 5000), "the shard is left whole and unconverted");
        let copies: i64 = email.query_row("SELECT count(*) FROM sqlite_master WHERE name LIKE 'messages_fts_2005_retok%'", [], |r| r.get(0)).unwrap();
        assert_eq!(copies, 0, "the part-made copy rolled back with its transaction");
        drop(email);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Every ordinary table's rows with their rowids (the vector chunks too, which join the
    /// memory's tables by rowid): what an interrupted step must leave exactly as it was.
    type Rows = Vec<(String, Vec<String>)>;

    /// A memory in a temporary folder, from before #11 (auto_vacuum NONE) when `older`, holding
    /// exchanges with their own vectors and gaps in their rowids, trimmed to `share` of its size so
    /// it has space to give back: its folder, connection, every row and free pages.
    fn a_memory_with_space_to_give_back(name: &str, older: bool, exchanges: usize, share: i64) -> (PathBuf, Connection, Rows, i64) {
        let dir = std::env::temp_dir().join(format!("tabmail-idle-stop-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        memory_db::tests::register_vec();
        if older {
            // auto_vacuum NONE, fixed by the first table.
            let older = Connection::open(memory_db::memory_db_path(&dir)).unwrap();
            older.execute_batch("PRAGMA auto_vacuum = NONE; CREATE TABLE fixes_the_mode (a); DROP TABLE fixes_the_mode;").unwrap();
            drop(older);
        }
        let (_path, mut memory) = memory_db::open_or_create_memory_db(&dir).unwrap();
        memory_db::tests::fill_distinct_with_gaps(&mut memory, exchanges);
        let limit = memory_db::memory_used_bytes(&memory).unwrap() / share;
        assert!(memory_db::memory_trim_to_bytes(&mut memory, limit, std::time::Duration::from_secs(600)).unwrap().within_limit);
        assert_eq!(pragma(&memory, "auto_vacuum"), if older { 0 } else { 2 }, "the fixture's memory mode");
        let free = pragma(&memory, "freelist_count");
        assert!(free * 100 >= pragma(&memory, "page_count") * crate::config::memory::COMPACT_MIN_FREE_PERCENT, "the fixture has space to give back");
        let rows = memory_db::tests::every_row(&memory);
        (dir, memory, rows, free)
    }

    /// An older memory trimmed to half, so its conversion has space to give back.
    fn an_older_memory_with_space_to_give_back(name: &str) -> (PathBuf, Connection, Rows, i64) {
        a_memory_with_space_to_give_back(name, true, 3000, 2)
    }

    /// The memory reopened as the next start opens it.
    fn reopened(dir: &std::path::Path, memory: Connection) -> Connection {
        drop(memory);
        memory_db::open_or_create_memory_db(dir).unwrap().1
    }

    fn pragma(conn: &Connection, name: &str) -> i64 {
        conn.query_row(&format!("PRAGMA {name}"), [], |r| r.get(0)).unwrap()
    }

    #[test]
    fn test_an_idle_memory_conversion_stops_once_the_client_has_gone() {
        // #75: the one VACUUM that converts an older memory (#11) can't stop part way either.
        // Once the client has closed the helper, SQLite interrupts it: the memory stays as it was,
        // every row with it, and the next start converts it.
        let (dir, mut memory, rows, free) = an_older_memory_with_space_to_give_back("vacuum");
        let mut email = Connection::open_in_memory().unwrap();
        let mut idle = IdleWork::new();
        idle.client_gone.store(true, Ordering::Relaxed);

        assert!(!idle.step(&mut email, Path::new(NO_EMAIL_FILE), &mut memory), "a stopped conversion leaves nothing to do in this process");
        assert_eq!(pragma(&memory, "auto_vacuum"), 0, "the memory is left unconverted");
        assert_eq!(pragma(&memory, "freelist_count"), free);
        assert!(memory_db::tests::every_row(&memory) == rows, "a row or a rowid changed");
        assert_eq!(pragma(&memory, "temp_store"), 2, "MEMORY again after the stopped VACUUM");
        assert!(memory.is_autocommit(), "no transaction left open");
        assert_eq!(long_statement(&memory).unwrap(), 100000, "what the writer answers next is not cut short");
        let mut memory = reopened(&dir, memory);
        assert_eq!(pragma(&memory, "auto_vacuum"), 0);
        assert!(memory_db::tests::every_row(&memory) == rows, "a row or a rowid changed on disk");

        // Two-sided: with the client still there, the same step converts it.
        let mut idle = IdleWork::new();
        idle.step(&mut email, Path::new(NO_EMAIL_FILE), &mut memory);
        assert_eq!(pragma(&memory, "auto_vacuum"), 2);
        assert!(memory_db::tests::every_row(&memory) == rows);
        drop(memory);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_an_idle_memory_conversion_stops_when_the_client_goes_during_it() {
        // The client goes once the VACUUM has begun: an authorizer sets the flag when the VACUUM
        // prepares its first write to its copy, after the step started with the client there.
        // The VACUUM under way stops, not only one not yet begun. SQLite 3.46 attached the copy as
        // `vacuum_db`; 3.54 attaches it as `vacuum_` and a random suffix.
        let (dir, mut memory, rows, free) = an_older_memory_with_space_to_give_back("vacuum-during");
        let mut email = Connection::open_in_memory().unwrap();
        let mut idle = IdleWork::new();
        let flag = Arc::clone(&idle.client_gone);
        memory
            .authorizer(Some(move |ctx: rusqlite::hooks::AuthContext<'_>| {
                if ctx.database_name.is_some_and(|name| name.starts_with("vacuum_"))
                    && matches!(ctx.action, rusqlite::hooks::AuthAction::Insert { .. })
                {
                    flag.store(true, Ordering::Relaxed);
                }
                rusqlite::hooks::Authorization::Allow
            }))
            .unwrap();

        let more = idle.step(&mut email, Path::new(NO_EMAIL_FILE), &mut memory);
        memory.authorizer(None::<fn(rusqlite::hooks::AuthContext<'_>) -> rusqlite::hooks::Authorization>).unwrap();
        assert!(idle.client_gone.load(Ordering::Relaxed), "the fixture must mark the client gone during the VACUUM");
        assert!(!more, "a stopped conversion leaves nothing to do in this process");
        assert_eq!(pragma(&memory, "auto_vacuum"), 0, "the VACUUM begun with the client there stops once it goes");
        assert_eq!(pragma(&memory, "freelist_count"), free);
        assert!(memory_db::tests::every_row(&memory) == rows, "a row or a rowid changed");
        assert_eq!(pragma(&memory, "temp_store"), 2, "MEMORY again after the stopped VACUUM");
        assert!(memory.is_autocommit(), "no transaction left open");
        let memory = reopened(&dir, memory);
        assert_eq!(pragma(&memory, "auto_vacuum"), 0);
        assert!(memory_db::tests::every_row(&memory) == rows, "a row or a rowid changed on disk");
        drop(memory);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_an_idle_email_index_conversion_stops_once_the_client_has_gone_and_runs_with_it_there() {
        // #83: an older email index converts by one VACUUM while the writer is idle, whatever its
        // free share; like the memory's (#75), SQLite interrupts it once the client has closed the
        // helper, leaving the index as it was for the next start.
        let (profile, path, mut email, known_years) = crate::fts::db::tests::older_email_index("idle-convert", 300);
        let rows = memory_db::tests::every_row(&email);
        let results = crate::fts::db::tests::email_found(&email, &known_years);
        let free = pragma(&email, "freelist_count");
        let mut memory = Connection::open_in_memory().unwrap();
        let mut idle = IdleWork::new();
        idle.client_gone.store(true, Ordering::Relaxed);

        assert!(!idle.step(&mut email, &path, &mut memory), "a stopped conversion leaves nothing to do in this process");
        assert!(idle.email_compaction_stopped, "stopped until the next start");
        assert_eq!((pragma(&email, "auto_vacuum"), pragma(&email, "freelist_count")), (0, free), "the index is left unconverted");
        assert!(memory_db::tests::every_row(&email) == rows, "a row or a rowid changed");
        assert_eq!(pragma(&email, "temp_store"), 2, "MEMORY again after the stopped VACUUM");
        assert!(email.is_autocommit(), "no transaction left open");
        drop(email);
        let (_, mut email, known_years) = crate::fts::db::open_or_create_db(&profile).unwrap();
        assert_eq!(pragma(&email, "auto_vacuum"), 0);
        assert!(memory_db::tests::every_row(&email) == rows, "a row or a rowid changed on disk");

        // Two-sided: with the client still there, the idle writer converts it, then has nothing to do.
        let mut idle = IdleWork::new();
        let mut steps = 0;
        while idle.step(&mut email, &path, &mut memory) {
            steps += 1;
            assert!(steps < 100, "idle work must finish");
        }
        assert!(!idle.email_compaction_stopped);
        assert_eq!((pragma(&email, "auto_vacuum"), pragma(&email, "freelist_count")), (2, 0));
        assert!(memory_db::tests::every_row(&email) == rows);
        assert_eq!(crate::fts::db::tests::email_found(&email, &known_years), results);
        assert_eq!(std::fs::metadata(format!("{}-wal", path.display())).map(|m| m.len()).unwrap_or(0), 0, "the log is cut");
        drop(email);
        std::fs::remove_dir_all(&profile).unwrap();
    }

    #[test]
    fn test_email_index_compaction_stops_for_this_process_on_an_error() {
        let (profile, path, email, _) = crate::fts::db::tests::older_email_index("idle-error", 60);
        drop(email);
        // An older index on a connection that cannot write it (as on a failing disk).
        let mut email = Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let mut memory = Connection::open_in_memory().unwrap();
        let mut idle = IdleWork::new();
        for _ in 0..3 {
            assert!(!idle.step(&mut email, &path, &mut memory), "an error must not keep the writer busy");
        }
        assert!(idle.email_compaction_stopped);
        assert_eq!(pragma(&email, "auto_vacuum"), 0);
        drop(email);
        std::fs::remove_dir_all(&profile).unwrap();
    }

    #[test]
    fn test_no_idle_email_compaction_runs_in_a_stand_in() {
        // A failed clear leaves an in-memory stand-in until the next request reopens the index:
        // the idle writer leaves it alone, and the reopened index is still compacted.
        let mut stand_in = Connection::open_in_memory().unwrap();
        assert!(is_stand_in(&stand_in));
        let mut memory = Connection::open_in_memory().unwrap();
        let mut idle = IdleWork::new();

        assert!(!idle.step(&mut stand_in, Path::new(NO_EMAIL_FILE), &mut memory), "nothing to do in a stand-in");
        assert!(!idle.email_compacting && !idle.email_compaction_stopped, "the stand-in neither starts nor stops it");

        let (profile, path, mut email, _) = crate::fts::db::tests::older_email_index("idle-stand-in", 60);
        let mut steps = 0;
        while idle.step(&mut email, &path, &mut memory) {
            steps += 1;
            assert!(steps < 100, "idle work must finish");
        }
        assert_eq!(pragma(&email, "auto_vacuum"), 2, "the reopened index is converted");
        drop(email);
        std::fs::remove_dir_all(&profile).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_an_idle_email_index_in_a_folder_whose_name_is_not_utf8_still_converts() {
        // Linux folder names are bytes. A profile folder whose name is not UTF-8 (reached through a
        // symlink, for one) is still a valid profile, and its index converts like any other.
        use std::os::unix::ffi::OsStrExt;

        let (profile, _, email, _) = crate::fts::db::tests::older_email_index("not-utf8", 60);
        drop(email);
        let mut name = format!("tabmail-not-utf8-{}-", std::process::id()).into_bytes();
        name.push(0xff);
        let renamed = profile.with_file_name(std::ffi::OsStr::from_bytes(&name));
        let _ = std::fs::remove_dir_all(&renamed);
        std::fs::rename(&profile, &renamed).unwrap();
        let (path, mut email, _) = crate::fts::db::open_or_create_db(&renamed).unwrap();
        assert!(email.path().is_none(), "the connection cannot name a path that is not UTF-8");
        assert_eq!(pragma(&email, "auto_vacuum"), 0);
        let mut memory = Connection::open_in_memory().unwrap();
        let mut idle = IdleWork::new();

        let mut steps = 0;
        while idle.step(&mut email, &path, &mut memory) {
            steps += 1;
            assert!(steps < 100, "idle work must finish");
        }
        assert!(!idle.email_compaction_stopped, "the disk check reads the writer's own path");
        assert_eq!(pragma(&email, "auto_vacuum"), 2, "converted");
        drop(email);
        std::fs::remove_dir_all(&renamed).unwrap();
    }

    #[test]
    fn test_an_idle_incremental_compaction_step_stops_once_the_client_has_gone() {
        // A new or converted memory gives space back a step at a time (`incremental_vacuum`), one
        // statement per step: once the client has gone it is interrupted and rolls back too.
        let (dir, mut memory, rows, free) = a_memory_with_space_to_give_back("incremental", false, 6000, 10);
        let step = crate::config::memory::COMPACT_STEP_PAGES;
        assert!(free > step, "the fixture has more than one step to give back: {free} pages");
        let mut email = Connection::open_in_memory().unwrap();
        let mut idle = IdleWork::new();
        idle.client_gone.store(true, Ordering::Relaxed);

        assert!(!idle.step(&mut email, Path::new(NO_EMAIL_FILE), &mut memory), "a stopped compaction leaves nothing to do in this process");
        assert!(idle.memory_compaction_stopped, "stopped until the next start");
        assert_eq!(pragma(&memory, "freelist_count"), free, "the step under way rolled back");
        assert!(memory_db::tests::every_row(&memory) == rows, "a row or a rowid changed");
        assert!(memory.is_autocommit(), "no transaction left open");

        // Two-sided: with the client still there, the same step frees one step's pages.
        let mut idle = IdleWork::new();
        assert!(idle.step(&mut email, Path::new(NO_EMAIL_FILE), &mut memory));
        assert_eq!(pragma(&memory, "freelist_count"), free - step);
        assert!(memory_db::tests::every_row(&memory) == rows);
        drop(memory);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_a_batch_whose_trim_fails_keeps_its_row_and_the_pending_trim() {
        // A `memoryTrim` left work pending; a batch then commits a new exchange and its own trim meets
        // a transient storage failure. Once storage recovers, the pending trim still finishes with no
        // further request, and the new exchange stays.
        let (dir, db, mut memory) = memory_file_with_exchanges("batch-fails", 3000);
        let limit = memory_db::memory_used_bytes(&memory).unwrap() / 4;
        let mut idle = IdleWork::new();
        cut_short(&mut memory, &db, &mut idle.memory_trim, "memoryTrim", serde_json::json!({ "maxBytes": limit }));
        idle.memory_trim.budget = trim_budget();
        memory.execute_batch("CREATE TRIGGER fail_delete BEFORE DELETE ON memory_ids BEGIN SELECT RAISE(ABORT, 'injected storage failure'); END;").unwrap();
        let row = serde_json::json!({
            "memId": "turn:fresh", "role": "session", "content": "[USER]: fresh",
            "sessionId": "persistent_chat", "turnIndex": 0, "dateMs": 3000,
        });
        let failed = memory_write(&mut memory, &db, &mut idle.memory_trim, "memoryIndexBatch", serde_json::json!({ "rows": [row], "maxBytes": limit })).unwrap_err();
        assert!(failed.to_string().contains("injected storage failure"), "{failed}");
        assert_eq!(idle.memory_trim.pending, Some(limit));
        let fresh = |memory: &Connection| -> i64 {
            memory.query_row("SELECT COUNT(*) FROM memory_ids WHERE memId = 'turn:fresh'", [], |r| r.get(0)).unwrap()
        };
        assert_eq!(fresh(&memory), 1, "the batch's row was kept before its trim failed");
        memory.execute_batch("DROP TRIGGER fail_delete;").unwrap();
        let count = memory_db::memory_db_count(&memory).unwrap();
        let mut email = Connection::open_in_memory().unwrap();
        let mut steps = 0;
        while idle.step(&mut email, Path::new(NO_EMAIL_FILE), &mut memory) {
            steps += 1;
            assert!(steps < 100_000, "the idle writer must stop");
        }
        assert!(memory_db::memory_used_bytes(&memory).unwrap() <= limit);
        assert!(memory_db::memory_db_count(&memory).unwrap() < count, "the idle writer removed older rows");
        assert_eq!(fresh(&memory), 1, "the new exchange stays");
        drop(memory);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_a_memory_trim_that_fails_still_replaces_an_older_limit() {
        // The client lowers its limit (cut short, left pending), then sets another; that trim fails.
        // The older limit must not go on deleting while idle.
        let (dir, db, mut memory) = memory_file_with_exchanges("failed-newer", 3000);
        let used = memory_db::memory_used_bytes(&memory).unwrap();
        let mut idle = IdleWork::new();
        cut_short(&mut memory, &db, &mut idle.memory_trim, "memoryTrim", serde_json::json!({ "maxBytes": used / 4 }));
        assert_eq!(idle.memory_trim.pending, Some(used / 4));
        // Time enough for the newer trim to reach a deletion, where the fault is.
        idle.memory_trim.budget = trim_budget();
        memory.execute_batch("CREATE TRIGGER fail_delete BEFORE DELETE ON memory_ids BEGIN SELECT RAISE(ABORT, 'injected storage failure'); END;").unwrap();
        let failed = memory_write(&mut memory, &db, &mut idle.memory_trim, "memoryTrim", serde_json::json!({ "maxBytes": used / 2 })).unwrap_err();
        assert!(failed.to_string().contains("injected storage failure"), "{failed}");
        assert_eq!(idle.memory_trim.pending, None);
        memory.execute_batch("DROP TRIGGER fail_delete;").unwrap();
        let count = memory_db::memory_db_count(&memory).unwrap();
        let mut email = Connection::open_in_memory().unwrap();
        let mut steps = 0;
        while idle.step(&mut email, Path::new(NO_EMAIL_FILE), &mut memory) {
            steps += 1;
            assert!(steps < 100_000, "the idle writer must stop");
        }
        assert_eq!(memory_db::memory_db_count(&memory).unwrap(), count, "the idle writer removes nothing");
        drop(memory);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_an_idle_trim_ends_once_no_rows_are_left_to_remove() {
        // A limit below the empty memory's own size can never be reached.
        let (dir, mut memory) = memory_with_exchanges("empty", 20);
        let mut pending = Some(1);
        assert!(!trim_memory_when_idle(&mut memory, &mut pending, trim_budget(), &AtomicBool::new(false)), "nothing more can be done");
        assert_eq!(pending, None);
        assert_eq!(memory_db::memory_db_count(&memory).unwrap(), 0);
        assert!(!trim_memory_when_idle(&mut memory, &mut pending, trim_budget(), &AtomicBool::new(false)));
        drop(memory);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_no_idle_trim_runs_in_a_stand_in() {
        let (dir, mut memory) = memory_with_exchanges("stand-in", 20);
        let mut stand_in = Connection::open_in_memory().unwrap();
        assert!(is_stand_in(&stand_in));
        let mut idle = IdleWork::new();
        idle.memory_trim.pending = Some(1);
        let mut email = Connection::open_in_memory().unwrap();
        assert!(!idle.step(&mut email, Path::new(NO_EMAIL_FILE), &mut stand_in));
        assert_eq!(idle.memory_trim.pending, Some(1), "kept for the memory once it is open again");
        // Once the memory is open again, the idle writer trims it.
        let mut steps = 0;
        while idle.step(&mut email, Path::new(NO_EMAIL_FILE), &mut memory) {
            steps += 1;
            assert!(steps < 1000, "the idle writer must stop");
        }
        assert_eq!(idle.memory_trim.pending, None);
        assert_eq!(memory_db::memory_db_count(&memory).unwrap(), 0);
        drop(memory);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_writer_converts_every_shard_while_idle() {
        let (tx, rx) = mpsc::channel();
        // Answers a writer that wrongly waits with shards left, so the test fails instead of hanging.
        let late = tx.clone();
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_secs(5));
            let _ = late.send("gave up waiting");
        });
        let mut shards = 3;
        let mut conversions = 0;
        let next = next_write_request(&rx, || {
            if shards == 0 {
                // Only once nothing is left does the writer wait for a request.
                tx.send("request").unwrap();
                return false;
            }
            shards -= 1;
            conversions += 1;
            true
        });
        assert_eq!(next, Some("request"));
        assert_eq!(conversions, 3);
    }

    #[test]
    fn test_writer_answers_queued_requests_before_converting_and_stops_when_closed() {
        let (tx, rx) = mpsc::channel();
        tx.send("first").unwrap();
        let mut conversions = 0;
        assert_eq!(next_write_request(&rx, || { conversions += 1; true }), Some("first"));
        assert_eq!(conversions, 0);
        drop(tx);
        assert_eq!(next_write_request(&rx, || { conversions += 1; true }), None::<&str>);
        assert_eq!(conversions, 0, "no conversion starts once the channel is closed");
    }

    #[test]
    fn test_classify_method_routes_range_rpcs_to_reader() {
        assert!(matches!(classify_method("countMsgIdRange"), MethodTarget::Reader));
        assert!(matches!(classify_method("fingerprintMsgIdRange"), MethodTarget::Reader));
        assert!(matches!(classify_method("listMsgIdRange"), MethodTarget::Reader));
        assert!(matches!(classify_method("listFolderMembership"), MethodTarget::Reader));
        assert!(matches!(classify_method("listFolderMembershipState"), MethodTarget::Reader));
        assert!(matches!(classify_method("folderMembershipSummary"), MethodTarget::Reader));
        assert!(matches!(classify_method("assignFolderMembershipBatch"), MethodTarget::Writer));
        assert!(matches!(classify_method("fingerprintFolderMembership"), MethodTarget::Unknown));
        assert!(matches!(classify_method("listUnassignedFolderMembership"), MethodTarget::Unknown));
        assert!(matches!(classify_method("noSuchMethod"), MethodTarget::Unknown));
    }

    #[test]
    fn test_dispatch_folder_membership_summary_contract() {
        let (email, memory) = test_conns();
        insert_memberships(
            &email,
            &[("acct1:/A:a", Some("f-a")), ("acct1:/Gone:b", Some("f-gone")), ("acct2:/Gone:c", Some("f-gone")), ("acct1:/A:legacy", None)],
        );
        let res = dispatch_read(
            &email,
            &memory,
            "folderMembershipSummary",
            serde_json::json!({"folderIds": ["f-a"], "trustedAccountIds": ["acct1"]}),
        )
        .unwrap();
        assert_eq!(
            res,
            serde_json::json!({
                "id": "test-1",
                "result": {"ok": true, "ownerlessRows": 1, "strayTrustedRows": 1, "strayUntrustedRows": 1}
            })
        );
        for params in [
            serde_json::json!({"trustedAccountIds": []}),
            serde_json::json!({"folderIds": [], }),
            serde_json::json!({"folderIds": "f-a", "trustedAccountIds": []}),
            serde_json::json!({"folderIds": [1], "trustedAccountIds": []}),
            serde_json::json!({"folderIds": [], "trustedAccountIds": [null]}),
            serde_json::json!({"folderIds": [""], "trustedAccountIds": []}),
            serde_json::json!({"folderIds": [], "trustedAccountIds": [""]}),
        ] {
            assert!(
                dispatch_read(&email, &memory, "folderMembershipSummary", params.clone()).is_err(),
                "{params} must be refused"
            );
        }
    }

    #[test]
    fn test_dispatch_remove_batch_reports_removed_owners() {
        let (mut email, mut memory) = test_conns();
        email
            .execute_batch(
                "CREATE TABLE message_meta (rowid INTEGER PRIMARY KEY, shardYear INTEGER NOT NULL);\
                 CREATE TABLE messages_fts_2000 (rowid INTEGER PRIMARY KEY);\
                 CREATE TABLE messages_vec (rowid INTEGER PRIMARY KEY);",
            )
            .unwrap();
        insert_memberships(&email, &[("acct1:/A:a", Some("f-a")), ("acct1:/A:legacy", None)]);
        email
            .execute("INSERT INTO message_meta (rowid, shardYear) SELECT rowid, 2000 FROM message_ids", [])
            .unwrap();
        let res = dispatch_write(
            &mut email,
            &mut memory,
            "removeBatch",
            serde_json::json!({"ids": ["acct1:/A:a", "acct1:/A:legacy", "acct1:/A:absent"]}),
        )
        .unwrap();
        assert_eq!(
            res,
            serde_json::json!({
                "id": "test-write-1",
                "result": {"ok": true, "count": 2, "removedFolderIds": ["f-a"], "removedOwnerless": 1}
            })
        );
    }

    #[test]
    fn test_hello_response_advertises_capabilities() {
        // Read from the reply a caller receives, not the constructor: callers refuse
        // a request when a flag is missing there (ADR-NF-018). The test binary runs
        // outside any system install directory, so the hello migrates nothing.
        let hello = handle_hello("hello-1", &serde_json::json!({})).unwrap();
        let capabilities = &hello["result"]["capabilities"];
        for flag in [
            "folderMembershipV1",
            "folderMembershipSummaryV1",
            "memorySizeLimitV1",
            "memoryPreviewV1",
            "memoryFilterBeforeLimitV1",
            "searchSortV1",
            "excerptSourcesV1",
            "rebuildOnlyMissingV1",
        ] {
            assert_eq!(capabilities[flag], true, "{flag}");
        }
    }

    #[test]
    fn test_dispatch_exact_folder_membership_rpcs_and_validation() {
        let (email, memory) = test_conns();
        insert_memberships(
            &email,
            &[
                ("b", Some("folder:parent")),
                ("a", Some("folder:parent")),
                ("child", Some("folder:parent:child")),
                ("legacy", None),
            ],
        );

        let listed = dispatch_read(
            &email,
            &memory,
            "listFolderMembership",
            serde_json::json!({"folderId": "folder:parent", "limit": 10}),
        )
        .unwrap();
        assert_eq!(listed["result"]["msgIds"], serde_json::json!(["a", "b"]));

        let state = dispatch_read(
            &email,
            &memory,
            "listFolderMembershipState",
            serde_json::json!({}),
        )
        .unwrap();
        assert_eq!(
            state["result"]["entries"],
            serde_json::json!([
                {"msgId": "a", "folderId": "folder:parent"},
                {"msgId": "b", "folderId": "folder:parent"},
                {"msgId": "child", "folderId": "folder:parent:child"},
                {"msgId": "legacy", "folderId": null}
            ])
        );

        for invalid in [
            serde_json::json!({}),
            serde_json::json!({"folderId": ""}),
            serde_json::json!({"folderId": 42}),
        ] {
            let error = dispatch_read(
                &email,
                &memory,
                "listFolderMembership",
                invalid,
            )
            .unwrap_err();
            assert!(error.to_string().contains("folderId"), "got: {error}");
        }

        for invalid_limit in [
            serde_json::json!(0),
            serde_json::json!(config::sqlite::FOLDER_MEMBERSHIP_PAGE_MAX_LIMIT + 1),
            serde_json::json!("invalid"),
        ] {
            let error = dispatch_read(
                &email,
                &memory,
                "listFolderMembershipState",
                serde_json::json!({"limit": invalid_limit}),
            )
            .unwrap_err();
            assert!(error.to_string().contains("limit"), "got: {error}");
        }

        let error = dispatch_read(
            &email,
            &memory,
            "listFolderMembershipState",
            serde_json::json!({"afterMsgId": 42}),
        )
        .unwrap_err();
        assert!(error.to_string().contains("afterMsgId"), "got: {error}");
    }

    #[test]
    fn test_dispatch_assign_folder_membership_batch_contract() {
        let (mut email, mut memory) = test_conns();
        insert_keys(&email, &["legacy"]);

        let response = dispatch_write(
            &mut email,
            &mut memory,
            "assignFolderMembershipBatch",
            serde_json::json!({
                "assignments": [{"msgId": "legacy", "folderId": "folder:opaque"}]
            }),
        )
        .unwrap();
        assert_eq!(response["result"]["assigned"], 1);
        assert_eq!(response["result"]["alreadyAssigned"], 0);
        assert_eq!(response["result"]["missing"], 0);

        let response = dispatch_write(
            &mut email,
            &mut memory,
            "assignFolderMembershipBatch",
            serde_json::json!({
                "assignments": [{"msgId": "legacy", "folderId": "folder:opaque"}]
            }),
        )
        .unwrap();
        assert_eq!(response["result"]["assigned"], 0);
        assert_eq!(response["result"]["alreadyAssigned"], 1);
        assert_eq!(response["result"]["missing"], 0);

        let response = dispatch_write(
            &mut email,
            &mut memory,
            "assignFolderMembershipBatch",
            serde_json::json!({
                "assignments": [{"msgId": "outside-policy", "folderId": "folder:opaque"}]
            }),
        )
        .unwrap();
        assert_eq!(response["result"]["assigned"], 0);
        assert_eq!(response["result"]["alreadyAssigned"], 0);
        assert_eq!(response["result"]["missing"], 1);

        for invalid in [
            serde_json::json!({}),
            serde_json::json!({"assignments": "invalid"}),
            serde_json::json!({"assignments": [{"msgId": "legacy", "folderId": ""}]}),
        ] {
            let error = dispatch_write(
                &mut email,
                &mut memory,
                "assignFolderMembershipBatch",
                invalid,
            )
            .unwrap_err();
            assert!(
                error.to_string().contains("assignments") || error.to_string().contains("folderId"),
                "got: {error}"
            );
        }
    }

    #[test]
    fn test_dispatch_fingerprint_msg_id_range_happy_path_and_validation() {
        let (email, memory) = test_conns();
        insert_keys(&email, &[
            "account1:/INBOX:a@example.com",
            "account1:/INBOX:b@example.com",
            "account1:/Sent:c@example.com",
        ]);

        let resp = dispatch_read(&email, &memory, "fingerprintMsgIdRange", serde_json::json!({
            "startKey": "account1:/INBOX:",
            "endKey": "account1:/INBOX;",
        }))
        .unwrap();
        assert_eq!(resp["result"]["ok"], true);
        assert_eq!(resp["result"]["count"], 2);
        assert_eq!(resp["result"]["sha256"].as_str().unwrap().len(), 64);

        let err = dispatch_read(&email, &memory, "fingerprintMsgIdRange", serde_json::json!({
            "endKey": "account1:/INBOX;",
        }))
        .unwrap_err();
        assert!(err.to_string().contains("startKey"), "got: {err}");
    }

    #[test]
    fn test_dispatch_count_msg_id_range_happy_path() {
        let (email, memory) = test_conns();
        insert_keys(&email, &[
            "account1:/INBOX:a@example.com",
            "account1:/INBOX:b@example.com",
            "account1:/Sent:c@example.com",
        ]);

        let resp = dispatch_read(&email, &memory, "countMsgIdRange", serde_json::json!({
            "startKey": "account1:/INBOX:",
            "endKey": "account1:/INBOX;",
        }))
        .unwrap();

        assert_eq!(resp["id"], "test-1");
        assert_eq!(resp["result"]["ok"], true);
        assert_eq!(resp["result"]["count"], 2);
    }

    #[test]
    fn test_dispatch_count_msg_id_range_param_validation() {
        let (email, memory) = test_conns();

        // Missing startKey
        let err = dispatch_read(&email, &memory, "countMsgIdRange", serde_json::json!({
            "endKey": "account1:/INBOX;",
        }))
        .unwrap_err();
        assert!(err.to_string().contains("startKey"), "got: {err}");

        // Missing endKey
        let err = dispatch_read(&email, &memory, "countMsgIdRange", serde_json::json!({
            "startKey": "account1:/INBOX:",
        }))
        .unwrap_err();
        assert!(err.to_string().contains("endKey"), "got: {err}");

        // Non-string startKey (as_str fails → required-param error)
        let err = dispatch_read(&email, &memory, "countMsgIdRange", serde_json::json!({
            "startKey": 42,
            "endKey": "account1:/INBOX;",
        }))
        .unwrap_err();
        assert!(err.to_string().contains("startKey"), "got: {err}");
    }

    #[test]
    fn test_dispatch_get_attachment_flags() {
        let (email, memory) = test_conns();
        email
            .execute_batch(
                "CREATE TABLE message_meta (rowid INTEGER PRIMARY KEY, dateMs INTEGER NOT NULL, \
                 hasAttachments INTEGER NOT NULL, parsedIcsAttachments TEXT, shardYear INTEGER NOT NULL DEFAULT 0);",
            )
            .unwrap();
        insert_keys(&email, &["account1:/INBOX:a@example.com", "account1:/INBOX:b@example.com"]);
        email
            .execute_batch(
                "INSERT INTO message_meta (rowid, dateMs, hasAttachments) \
                 SELECT rowid, 0, msgId = 'account1:/INBOX:a@example.com' FROM message_ids;",
            )
            .unwrap();
        assert!(matches!(classify_method("getAttachmentFlags"), MethodTarget::Reader));

        let resp = dispatch_read(&email, &memory, "getAttachmentFlags", serde_json::json!({
            "msgIds": ["account1:/INBOX:b@example.com", "account1:/INBOX:c@example.com", "account1:/INBOX:a@example.com"],
        }))
        .unwrap();
        assert_eq!(resp["id"], "test-1");
        assert_eq!(resp["result"], serde_json::json!({ "ok": true, "flags": [false, null, true] }));

        let err = dispatch_read(&email, &memory, "getAttachmentFlags", serde_json::json!({})).unwrap_err();
        assert!(err.to_string().contains("msgIds"), "got: {err}");
        let err = dispatch_read(&email, &memory, "getAttachmentFlags", serde_json::json!({ "msgIds": ["a", 7] })).unwrap_err();
        assert!(err.to_string().contains("must be a string"), "got: {err}");

        let max = config::sqlite::GET_ATTACHMENT_FLAGS_MAX_IDS;
        let at_max: Vec<String> = (0..max).map(|i| format!("account1:/INBOX:{i}")).collect();
        let resp = dispatch_read(&email, &memory, "getAttachmentFlags", serde_json::json!({ "msgIds": at_max })).unwrap();
        assert_eq!(resp["result"]["flags"].as_array().unwrap().len(), max);
        let over: Vec<String> = (0..=max).map(|i| format!("account1:/INBOX:{i}")).collect();
        let err = dispatch_read(&email, &memory, "getAttachmentFlags", serde_json::json!({ "msgIds": over })).unwrap_err();
        assert!(err.to_string().contains("at most"), "got: {err}");
    }

    #[test]
    fn test_dispatch_read_sources_routes_and_validates() {
        let (email, memory) = test_conns();
        memory
            .execute_batch(
                "CREATE TABLE memory_ids (memId TEXT PRIMARY KEY); CREATE TABLE memory_fts (content TEXT);\
                 INSERT INTO memory_ids (memId) VALUES ('turn:a'); INSERT INTO memory_fts (rowid, content) VALUES (1, 'the turn');",
            )
            .unwrap();
        assert!(matches!(classify_method("readSources"), MethodTarget::Reader));
        let resp = dispatch_read(&email, &memory, "readSources", serde_json::json!({ "msgIds": ["acc:/:x"], "maxUnits": 10 })).unwrap();
        assert_eq!(resp["id"], "test-1");
        assert_eq!(resp["result"], serde_json::json!({ "ok": true, "next": null, "results": [{ "msgId": "acc:/:x", "missing": true }] }));
        let resp = dispatch_read(&email, &memory, "readSources", serde_json::json!({ "memIds": ["turn:a"], "maxUnits": 8 })).unwrap();
        assert_eq!(resp["result"]["results"], serde_json::json!([{ "memId": "turn:a", "content": "the turn" }]));
        let max = config::sqlite::READ_SOURCES_MAX_UNITS;
        let resp = dispatch_read(&email, &memory, "readSources", serde_json::json!({ "memIds": ["turn:a"], "maxUnits": max })).unwrap();
        assert_eq!(resp["result"]["results"][0]["content"], "the turn");
        for (params, said) in [
            (serde_json::json!({ "msgIds": [] }), "maxUnits"),
            (serde_json::json!({ "msgIds": [], "maxUnits": 0 }), "maxUnits"),
            (serde_json::json!({ "msgIds": [], "maxUnits": max + 1 }), "maxUnits"),
            (serde_json::json!({ "msgIds": [], "maxUnits": "10" }), "maxUnits"),
            (serde_json::json!({ "maxUnits": 10 }), "exactly one"),
            (serde_json::json!({ "msgIds": [], "memIds": [], "maxUnits": 10 }), "exactly one"),
            (serde_json::json!({ "msgIds": "acc:/:x", "maxUnits": 10 }), "must be an array"),
            (serde_json::json!({ "memIds": ["turn:a", 7], "maxUnits": 10 }), "must be a string"),
        ] {
            let err = dispatch_read(&email, &memory, "readSources", params.clone()).unwrap_err();
            assert!(err.to_string().contains(said), "{params}: {err}");
        }
        let ids_max = config::sqlite::READ_SOURCES_MAX_IDS;
        let at_max: Vec<String> = (0..ids_max).map(|i| format!("acc:/:{i}")).collect();
        let resp = dispatch_read(&email, &memory, "readSources", serde_json::json!({ "msgIds": at_max, "maxUnits": 10 })).unwrap();
        assert_eq!(resp["result"]["results"].as_array().unwrap().len(), ids_max);
        let over: Vec<String> = (0..=ids_max).map(|i| format!("acc:/:{i}")).collect();
        let err = dispatch_read(&email, &memory, "readSources", serde_json::json!({ "msgIds": over, "maxUnits": 10 })).unwrap_err();
        assert!(err.to_string().contains("at most"), "got: {err}");
    }

    #[test]
    fn test_dispatch_list_msg_id_range_pagination() {
        let (email, memory) = test_conns();
        insert_keys(&email, &[
            "account1:/INBOX:a@example.com",
            "account1:/INBOX:b@example.com",
            "account1:/INBOX:c@example.com",
        ]);

        // Page 1 (no afterKey)
        let resp = dispatch_read(&email, &memory, "listMsgIdRange", serde_json::json!({
            "startKey": "account1:/INBOX:",
            "endKey": "account1:/INBOX;",
            "limit": 2,
        }))
        .unwrap();
        assert_eq!(resp["result"]["ok"], true);
        assert_eq!(resp["result"]["done"], false);
        let ids: Vec<&str> = resp["result"]["msgIds"]
            .as_array().unwrap().iter().map(|v| v.as_str().unwrap()).collect();
        assert_eq!(ids, vec!["account1:/INBOX:a@example.com", "account1:/INBOX:b@example.com"]);

        // Page 2 (afterKey = last of page 1, exclusive)
        let resp = dispatch_read(&email, &memory, "listMsgIdRange", serde_json::json!({
            "startKey": "account1:/INBOX:",
            "endKey": "account1:/INBOX;",
            "afterKey": "account1:/INBOX:b@example.com",
            "limit": 2,
        }))
        .unwrap();
        assert_eq!(resp["result"]["done"], true);
        let ids: Vec<&str> = resp["result"]["msgIds"]
            .as_array().unwrap().iter().map(|v| v.as_str().unwrap()).collect();
        assert_eq!(ids, vec!["account1:/INBOX:c@example.com"]);
    }

    #[test]
    fn test_dispatch_list_msg_id_range_param_validation_and_default_limit() {
        let (email, memory) = test_conns();
        insert_keys(&email, &["account1:/INBOX:a@example.com"]);

        // Missing startKey
        let err = dispatch_read(&email, &memory, "listMsgIdRange", serde_json::json!({
            "endKey": "account1:/INBOX;",
        }))
        .unwrap_err();
        assert!(err.to_string().contains("startKey"), "got: {err}");

        // Missing endKey
        let err = dispatch_read(&email, &memory, "listMsgIdRange", serde_json::json!({
            "startKey": "account1:/INBOX:",
        }))
        .unwrap_err();
        assert!(err.to_string().contains("endKey"), "got: {err}");

        // Omitted limit → LIST_MSG_ID_RANGE_DEFAULT_LIMIT applies (returns rows)
        let resp = dispatch_read(&email, &memory, "listMsgIdRange", serde_json::json!({
            "startKey": "account1:/INBOX:",
            "endKey": "account1:/INBOX;",
        }))
        .unwrap();
        assert_eq!(resp["result"]["msgIds"].as_array().unwrap().len(), 1);
        assert_eq!(resp["result"]["done"], true);

        // Non-integer limit → default (as_i64 fails → unwrap_or default)
        let resp = dispatch_read(&email, &memory, "listMsgIdRange", serde_json::json!({
            "startKey": "account1:/INBOX:",
            "endKey": "account1:/INBOX;",
            "limit": "not-a-number",
        }))
        .unwrap();
        assert_eq!(resp["result"]["msgIds"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn test_dispatch_unknown_reader_method_error_envelope() {
        // The addon's feature-detection contract: an old helper answers an
        // unknown method with an Ok envelope carrying an `error` field (the
        // addon surfaces it as a rejected RPC and disables the folder
        // reconcile for the session). Pin the shape so it stays stable.
        let (email, memory) = test_conns();
        let resp = dispatch_read(&email, &memory, "someFutureMethod", serde_json::json!({})).unwrap();
        assert_eq!(resp["id"], "test-1");
        let err = resp["error"].as_str().unwrap();
        assert!(err.contains("Unknown reader method"), "got: {err}");
    }

    /// A failed clear's in-memory stand-in is opened again once the database can be, and a
    /// connection to the database is never replaced.
    #[test]
    fn a_stand_in_is_reopened_once_its_database_opens_again() {
        let dir = std::env::temp_dir().join(format!("tabmail-fts-stand-in-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("x.db");
        Connection::open(&db).unwrap().execute_batch("CREATE TABLE kept (v TEXT); INSERT INTO kept VALUES ('row');").unwrap();

        let mut conn = Connection::open_in_memory().unwrap();
        assert!(is_stand_in(&conn));
        reopen_stand_in(&mut conn, "test", || anyhow::bail!("the file cannot be opened yet"));
        assert!(is_stand_in(&conn), "a failed open left something other than the stand-in");

        reopen_stand_in(&mut conn, "test", || Ok(Connection::open(&db)?));
        assert!(!is_stand_in(&conn));
        let kept: String = conn.query_row("SELECT v FROM kept", [], |r| r.get(0)).unwrap();
        assert_eq!(kept, "row");

        let mut opened = false;
        reopen_stand_in(&mut conn, "test", || {
            opened = true;
            Ok(Connection::open_in_memory()?)
        });
        assert!(!opened, "a connection to the database was opened again");
        assert!(!is_stand_in(&conn));
        drop(conn);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A clear that deleted the files but could not create the database again (here its folder is
    /// gone) answers an error, and so does a write while it still can't be. Once the database can
    /// be created, that write stores its rows, dated in a year the cleared database had a shard for.
    #[test]
    fn writes_go_on_after_a_clear_that_deleted_the_files_but_could_not_create_them() {
        unsafe {
            rusqlite::ffi::sqlite3_auto_extension(Some(std::mem::transmute(
                sqlite_vec::sqlite3_vec_init as *const (),
            )));
        }
        let dir = std::env::temp_dir().join(format!("tabmail-fts-recreate-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (db, memory_db) = (dir.join("fts.db"), dir.join("memory.db"));
        // Any year works; the date is relative to now.
        let now_ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
        let date_ms = now_ms - 400 * 24 * 3600 * 1000;
        let row = |id: &str| serde_json::json!({"msgId": id, "subject": "s", "body": "b", "dateMs": date_ms, "hasAttachments": false});

        let mut email = Connection::open_in_memory().unwrap();
        crate::fts::db::init_database(&email).unwrap();
        let mut known_years = HashSet::new();
        crate::fts::db::index_batch(&mut email, &[row("old")], None, &mut known_years).unwrap();
        assert!(!known_years.is_empty());
        let mut memory = Connection::open_in_memory().unwrap();
        let reader_email = Mutex::new(Connection::open_in_memory().unwrap());
        let reader_memory = Mutex::new(Connection::open_in_memory().unwrap());

        let cleared = handle_write_request(&mut email, &mut memory, &mut known_years, &db, &memory_db, None,
            &reader_email, &reader_memory, "clear", "c", &serde_json::json!({}),
            &mut MemoryTrimWork { budget: trim_budget(), pending: None });
        assert!(cleared.is_err(), "a clear that could not create the database answered {cleared:?}");
        reopen_stand_in(&mut email, "test", || crate::fts::db::open_writer_connection(&db));
        let refused = handle_write_request(&mut email, &mut memory, &mut known_years, &db, &memory_db, None,
            &reader_email, &reader_memory, "indexBatch", "r", &serde_json::json!({"rows": [row("new")]}),
            &mut MemoryTrimWork { budget: trim_budget(), pending: None });
        assert!(refused.is_err(), "a write with no database to go to answered {refused:?}");

        std::fs::create_dir_all(&dir).unwrap();
        reopen_stand_in(&mut email, "test", || crate::fts::db::open_writer_connection(&db));
        let written = handle_write_request(&mut email, &mut memory, &mut known_years, &db, &memory_db, None,
            &reader_email, &reader_memory, "indexBatch", "w", &serde_json::json!({"rows": [row("new")]}),
            &mut MemoryTrimWork { budget: trim_budget(), pending: None });
        assert_eq!(written.expect("write after the fault ended")["result"]["count"], 1);
        drop(email);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A VFS for tests: the default one, except that the name SQLite reports for a file under a
    /// folder named with `MARK` has the byte 0xFF in place of the mark's last character, as
    /// SQLite reports a name under a folder whose name is not UTF-8 (on Linux; macOS refuses
    /// such names). Files are opened, found and deleted under their real names.
    mod non_utf8_name_vfs {
        use rusqlite::ffi;
        use std::ffi::{c_char, c_int, CStr};
        use std::sync::atomic::{AtomicPtr, Ordering};
        use std::sync::Once;

        pub const NAME: &str = "non-utf8-name";
        pub const MARK: &[u8] = b"non-utf8-name~";
        static DEFAULT: AtomicPtr<ffi::sqlite3_vfs> = AtomicPtr::new(std::ptr::null_mut());
        static REGISTER: Once = Once::new();

        fn default() -> *mut ffi::sqlite3_vfs {
            DEFAULT.load(Ordering::SeqCst)
        }

        /// `name` as it is on disk: 0xFF back to the mark's last character.
        unsafe fn real(name: *const c_char) -> *const c_char {
            if name.is_null() || !CStr::from_ptr(name).to_bytes().contains(&0xFF) {
                return name;
            }
            let mut bytes: Vec<u8> = CStr::from_ptr(name).to_bytes().iter().map(|&b| if b == 0xFF { MARK[MARK.len() - 1] } else { b }).collect();
            // SQLite reads parameters after a database name's terminator.
            bytes.extend_from_slice(&[0, 0, 0, 0]);
            Box::leak(bytes.into_boxed_slice()).as_ptr() as *const c_char
        }

        unsafe extern "C" fn open(_: *mut ffi::sqlite3_vfs, name: ffi::sqlite3_filename, file: *mut ffi::sqlite3_file, flags: c_int, out: *mut c_int) -> c_int {
            ((*default()).xOpen.unwrap())(default(), real(name), file, flags, out)
        }
        unsafe extern "C" fn delete(_: *mut ffi::sqlite3_vfs, name: *const c_char, sync: c_int) -> c_int {
            ((*default()).xDelete.unwrap())(default(), real(name), sync)
        }
        unsafe extern "C" fn access(_: *mut ffi::sqlite3_vfs, name: *const c_char, flags: c_int, out: *mut c_int) -> c_int {
            ((*default()).xAccess.unwrap())(default(), real(name), flags, out)
        }
        unsafe extern "C" fn full_pathname(_: *mut ffi::sqlite3_vfs, name: *const c_char, size: c_int, out: *mut c_char) -> c_int {
            let rc = ((*default()).xFullPathname.unwrap())(default(), real(name), size, out);
            let len = CStr::from_ptr(out).to_bytes().len();
            let full = std::slice::from_raw_parts_mut(out as *mut u8, len);
            if let Some(at) = full.windows(MARK.len()).position(|w| w == MARK) {
                full[at + MARK.len() - 1] = 0xFF;
            }
            rc
        }

        /// Registers it by `NAME`, not as the default: other tests' opens are untouched.
        pub fn register() {
            REGISTER.call_once(|| unsafe {
                let unix = ffi::sqlite3_vfs_find(std::ptr::null());
                assert!(!unix.is_null());
                DEFAULT.store(unix, Ordering::SeqCst);
                let mut vfs: ffi::sqlite3_vfs = *unix;
                vfs.zName = c"non-utf8-name".as_ptr();
                vfs.pNext = std::ptr::null_mut();
                vfs.xOpen = Some(open);
                vfs.xDelete = Some(delete);
                vfs.xAccess = Some(access);
                vfs.xFullPathname = Some(full_pathname);
                assert_eq!(ffi::sqlite3_vfs_register(Box::leak(Box::new(vfs)), 0), 0);
            });
        }
    }

    /// A database whose name SQLite reports in bytes that aren't UTF-8 is a database, not a failed
    /// clear's stand-in: a mail write goes in, and its connections are never opened again.
    #[test]
    fn a_database_whose_name_is_not_utf8_is_never_taken_for_a_stand_in() {
        unsafe {
            rusqlite::ffi::sqlite3_auto_extension(Some(std::mem::transmute(
                sqlite_vec::sqlite3_vec_init as *const (),
            )));
        }
        non_utf8_name_vfs::register();
        let dir = std::env::temp_dir().join(format!("{}{}", std::str::from_utf8(non_utf8_name_vfs::MARK).unwrap(), std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (db, memory_db) = (dir.join("fts.db"), dir.join("memory.db"));
        let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_CREATE;
        let mut email = Connection::open_with_flags_and_vfs(&db, flags, non_utf8_name_vfs::NAME).unwrap();
        crate::fts::db::init_database(&email).unwrap();
        // The fixture reaches the state: a database file on disk whose name rusqlite can't give.
        assert!(db.exists());
        assert_eq!(email.path(), None);
        assert!(!is_stand_in(&email));

        let mut memory = memory_db::open_memory_writer_connection(&memory_db).unwrap();
        let reader_email = Mutex::new(Connection::open_in_memory().unwrap());
        let reader_memory = Mutex::new(Connection::open_in_memory().unwrap());
        let mut known_years = HashSet::new();
        let now_ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
        let rows = serde_json::json!({"rows": [{"msgId": "a", "subject": "s", "body": "b", "dateMs": now_ms, "hasAttachments": false}]});
        let written = handle_write_request(&mut email, &mut memory, &mut known_years, &db, &memory_db, None,
            &reader_email, &reader_memory, "indexBatch", "w", &rows,
            &mut MemoryTrimWork { budget: trim_budget(), pending: None });
        assert_eq!(written.expect("a write to the database")["result"]["count"], 1);
        let mut opened = false;
        reopen_stand_in(&mut email, "test", || {
            opened = true;
            Ok(Connection::open_in_memory()?)
        });
        assert!(!opened, "the database's connection was opened again");
        assert_eq!(crate::fts::db::db_count(&email).unwrap(), 1);
        drop(email);
        drop(memory);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// While a clear runs, a read never finds the reader's connection closed: a reader taking its
    /// connections as `reader_thread_main` does (email, then memory), as often as it can, never
    /// meets a stand-in during a `clear` or a `memoryClear` that answers ok.
    #[test]
    fn no_read_finds_the_connection_closed_while_a_clear_runs() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        unsafe {
            rusqlite::ffi::sqlite3_auto_extension(Some(std::mem::transmute(
                sqlite_vec::sqlite3_vec_init as *const (),
            )));
        }
        let dir = std::env::temp_dir().join(format!("tabmail-fts-clear-hold-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (db, memory_db) = (dir.join("fts.db"), dir.join("memory.db"));
        let mut email = crate::fts::db::open_writer_connection(&db).unwrap();
        let mut memory = memory_db::open_memory_writer_connection(&memory_db).unwrap();
        let reader_email = Arc::new(Mutex::new(crate::fts::db::open_read_only_connection(&db).unwrap()));
        let reader_memory = Arc::new(Mutex::new(memory_db::open_read_only_memory_connection(&memory_db).unwrap()));
        let mut known_years = HashSet::new();
        let now_ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
        for method in ["memoryClear", "clear"] {
            for round in 0..10 {
                let rows: Vec<Value> = (0..50i64)
                    .map(|i| serde_json::json!({"msgId": format!("{method}-{round}-{i}"), "subject": "s", "body": "b",
                        "dateMs": now_ms - i * 86_400_000, "hasAttachments": false}))
                    .collect();
                crate::fts::db::index_batch(&mut email, &rows, None, &mut known_years).unwrap();
                let (stop, reads) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicU64::new(0)));
                let reader = {
                    let (reader_email, reader_memory, stop, reads) = (Arc::clone(&reader_email), Arc::clone(&reader_memory), Arc::clone(&stop), Arc::clone(&reads));
                    std::thread::spawn(move || {
                        let mut closed = 0u64;
                        while !stop.load(Ordering::SeqCst) {
                            {
                                let email = lock_conn(&reader_email);
                                let memory = lock_conn(&reader_memory);
                                reads.fetch_add(1, Ordering::SeqCst);
                                if is_stand_in(&email) || is_stand_in(&memory) {
                                    closed += 1;
                                }
                            }
                            std::thread::yield_now();
                        }
                        closed
                    })
                };
                // The reader is running before the clear starts.
                while reads.load(Ordering::SeqCst) == 0 {
                    std::thread::yield_now();
                }
                let answered = handle_write_request(&mut email, &mut memory, &mut known_years, &db, &memory_db, None,
                    &reader_email, &reader_memory, method, "c", &serde_json::json!({}),
            &mut MemoryTrimWork { budget: trim_budget(), pending: None });
                stop.store(true, Ordering::SeqCst);
                let closed = reader.join().unwrap();
                let reads = reads.load(Ordering::SeqCst);
                assert!(answered.is_ok(), "{method}: {answered:?}");
                assert_eq!(closed, 0, "{method}, round {round}: {closed} of {reads} reads found the connection closed");
            }
        }
        drop(email);
        drop(memory);
        // Windows deletes no file that is still open.
        drop((reader_email, reader_memory));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
