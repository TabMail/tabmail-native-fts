# TabMail Native FTS - Project Structure

> **Directory tree, entry points, and sub-component map.** Update when the structure changes.

**Last updated:** 2026-12-04

---

## Project Configuration

| Setting | Value |
|---------|-------|
| Language | Rust |
| Version | 0.11.x |
| DB | SQLite (WAL mode) |
| Embeddings | Candle (local inference) |
| Semantic search | sqlite-vec |
| Communication | Native messaging (stdin/stdout JSON) |

---

## Directory Tree

```
tabmail-native-fts/
├── Cargo.toml                   # Dependencies: ureq, rusqlite, candle, sqlite-vec
├── Cargo.lock
├── .gitattributes               # Compiled-in text files (the notices) stay LF on every checkout, Windows included
├── THIRD_PARTY_NOTICES.txt      # Generated notices + license texts; ships with every form (ADR-NF-024)
├── about.toml / about.hbs       # cargo-about config (targets, clarifications) and template for it
│
├── .github/workflows/
│   └── build-unsigned.yml       # Release tag -> unsigned, attested binaries on a pre-release (ADR-NF-027)
│
├── scripts/
│   ├── generate-third-party-notices.sh  # Regenerate THIRD_PARTY_NOTICES.txt (pinned cargo-about)
│   ├── check-third-party-notices.py     # Fails on a missing crate or a template license text
│   ├── check-release-tag.py             # Release build gate: vX.Y.Z on main, matching Cargo.toml and HOST_VERSION
│   └── check-release-artifacts.py       # Release build gate: exactly the built files, by each job's SHA-256
│
├── src/
│   ├── main.rs                  # Entry point: native messaging loop, thread dispatch
│   ├── config.rs                # SCHEMA_VERSION, version constants
│   ├── protocol.rs              # Message type definitions
│   ├── native_messaging.rs      # stdin/stdout JSON protocol handler
│   ├── logging.rs               # Logging with file rotation
│   ├── install_paths.rs         # Platform-specific file paths
│   ├── self_update.rs           # Auto-update download & verification
│   ├── update_signature.rs      # Ed25519 signature verification
│   │
│   ├── fts/                     # Full-text search
│   │   ├── mod.rs               # Module exports
│   │   ├── db.rs                # SQLite FTS5 + exact folder-membership operations
│   │   ├── disk_space.rs        # Free disk space (statvfs / GetDiskFreeSpaceExW) and SQLite's temp folder, for the email index's one-time conversion (ADR-NF-026)
│   │   ├── memory_db.rs         # In-memory index
│   │   ├── query.rs             # Query parsing & expansion
│   │   ├── hybrid.rs            # Hybrid search (lexical + semantic)
│   │   └── synonyms.rs          # Query synonym expansion
│   │
│   └── embeddings/              # Local ML inference
│       ├── mod.rs               # Module exports
│       ├── engine.rs            # Candle embedding engine (shared via Arc)
│       ├── text_prep.rs         # Tokenization, text preprocessing
│       └── download.rs          # Model downloading & caching
│
├── vendor/
│   └── candle-core/             # candle-core 0.8.4 moved to Zip 9 (ADR-NF-010; TABMAIL-PATCHES.md)
│
└── dist/                        # Build outputs for distribution
```

---

## Threading Model

```
main thread (stdin reader + dispatcher)
    ├── classify_method() → reader channel OR writer channel
    │
    ├── reader thread (read-only: search, stats, filter)
    │   └── reads through its read-only connections, kept in Arc<Mutex> so the writer can close them on a clear (ADR-NF-009)
    │
    └── writer thread (write: indexBatch, membership adoption, removeBatch, clear)
        └── owns its read-write connections
        └── on clear/memoryClear locks the reader's connection, closes it, deletes + recreates the files, reopens it (ADR-NF-009)
        └── while idle, converts stale year shards one at a time (ADR-NF-005)
    model-download thread, only while the model is missing: started by `init`, may outlive it (ADR-NF-032)

Shared: EmbeddingEngine (Arc), SynonymLookup (Arc), Stdout (Arc<Mutex>)
```

**Pre-init (single-threaded):** hello, init, updateCheck, updateRequest
**Post-init (multi-threaded):** all other methods dispatched by `classify_method()`

`message_ids` remains unchanged. The additive
`message_folder_membership(msgId, folderId)` table carries a covering
`(folderId, msgId)` index. Reader RPCs use exact folder equality; legacy rows
missing a relation are paged separately for bounded, resumable adoption. The
empty table/index are constant-size startup DDL, so existing archives are not
scanned or synchronously reindexed on init.
