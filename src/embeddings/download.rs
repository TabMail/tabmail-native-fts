/* This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

// download.rs — Model file download with SHA256 verification.
//
// Downloads model weights from CDN on first use, caches locally at ~/.tabmail/models/.
// Files are verified against known SHA256 hashes to ensure integrity.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context};
use sha2::{Digest, Sha256};

use crate::config;

/// Returns the model directory: the caller's `modelDir` when given, else
/// ~/.tabmail/models/all-MiniLM-L6-v2/.
pub fn model_dir(dir_override: Option<&Path>) -> anyhow::Result<PathBuf> {
    if let Some(dir) = dir_override {
        return Ok(dir.to_path_buf());
    }
    let home = dirs_home()?;
    Ok(home.join(config::embedding::MODEL_DIR_REL))
}

/// Check if all required model files exist in `dir`.
fn model_files_exist(dir: &Path) -> bool {
    dir.join("model.safetensors").exists()
        && dir.join("tokenizer.json").exists()
        && dir.join("config.json").exists()
}

/// Where the model comes from, and how long a download may stand still.
struct Source {
    base: String,
    files: Vec<(&'static str, String)>,
    stall: Duration,
}

impl Source {
    fn cdn() -> Self {
        use config::embedding::*;
        Self {
            base: MODEL_CDN_BASE.to_string(),
            files: vec![
                ("model.safetensors", MODEL_SAFETENSORS_SHA256.to_string()),
                ("tokenizer.json", TOKENIZER_JSON_SHA256.to_string()),
                ("config.json", CONFIG_JSON_SHA256.to_string()),
            ],
            stall: Duration::from_secs(DOWNLOAD_STALL_SECS),
        }
    }
}

/// The folder with the model files, downloading them first when they are not there (see `model_dir`).
/// `started` is when `init` began: a download that is not done in time goes on for as long as the helper
/// runs, and the model is used from the helper's next start (ADR-NF-032).
pub fn ensure_model_files(dir_override: Option<&Path>, started: Instant) -> anyhow::Result<PathBuf> {
    model_files_by(model_dir(dir_override)?, Source::cdn(), started + model_wait(dir_override))
}

fn model_wait(dir_override: Option<&Path>) -> Duration {
    Duration::from_secs(match dir_override {
        None => config::embedding::INIT_MODEL_WAIT_SECS,
        Some(_) => config::embedding::INIT_MODEL_WAIT_OWN_FOLDER_SECS,
    })
}

fn model_files_by(dir: PathBuf, source: Source, deadline: Instant) -> anyhow::Result<PathBuf> {
    if model_files_exist(&dir) {
        log::info!("Model files already cached at {}", dir.display());
        return Ok(dir);
    }

    let (done, answer) = mpsc::channel();
    std::thread::Builder::new().name("model-download".into()).spawn(move || {
        let result = download_model(&dir, &source);
        match &result {
            Ok(()) => log::info!("Model download complete"),
            Err(e) => log::warn!("Model download failed: {e:?}"),
        }
        // Nobody listens any more once `init` has answered.
        let _ = done.send(result.map(|()| dir));
    })?;
    match answer.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
        Ok(result) => result,
        Err(_) => bail!("the model is still being downloaded; it is used from the next start"),
    }
}

/// Download all model files into `dir`.
fn download_model(dir: &Path, source: &Source) -> anyhow::Result<()> {
    log::info!("Downloading embedding model to {}", dir.display());
    fs::create_dir_all(dir)
        .with_context(|| format!("failed to create model dir {}", dir.display()))?;
    for (name, sha256) in &source.files {
        download_and_verify(&format!("{}/{name}", source.base), &dir.join(name), sha256, source.stall)?;
    }
    Ok(())
}

/// Download a file from URL and verify its SHA256 hash.
fn download_and_verify(url: &str, dest: &Path, expected_sha256: &str, stall: Duration) -> anyhow::Result<()> {
    let filename = dest.file_name().unwrap_or_default().to_string_lossy();
    log::info!("Downloading {} from {}", filename, url);

    let resp = ureq::AgentBuilder::new()
        .timeout_connect(stall)
        .timeout_read(stall)
        .build()
        .get(url)
        .call()
        .with_context(|| format!("failed to download {url}"))?;

    let status = resp.status();
    if status != 200 {
        bail!("HTTP {status} downloading {url}");
    }

    // Read body into memory (model is ~87 MB, fits in RAM)
    let mut body = Vec::new();
    resp.into_reader()
        .read_to_end(&mut body)
        .with_context(|| format!("failed to read response body for {url}"))?;

    // Verify SHA256
    let mut hasher = Sha256::new();
    hasher.update(&body);
    let actual_hash = hex::encode(hasher.finalize());

    if actual_hash != expected_sha256 {
        bail!(
            "SHA256 mismatch for {}: expected {}, got {}",
            filename,
            expected_sha256,
            actual_hash
        );
    }

    log::info!("SHA256 verified for {} ({})", filename, &actual_hash[..12]);

    // Written beside it and renamed, so only a whole file is ever in place. The name is this process's own:
    // two helpers can download at once, and a shared one could be put in place while the other still writes it.
    let tmp_path = dest.with_extension(format!("{}.tmp", std::process::id()));
    let written = write_and_rename(&tmp_path, dest, &body);
    if written.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    written
}

fn write_and_rename(tmp_path: &Path, dest: &Path, body: &[u8]) -> anyhow::Result<()> {
    let mut file = fs::File::create(tmp_path)
        .with_context(|| format!("failed to create {}", tmp_path.display()))?;
    file.write_all(body)?;
    file.sync_all()?;
    drop(file);

    fs::rename(tmp_path, dest)
        .with_context(|| format!("failed to rename {} -> {}", tmp_path.display(), dest.display()))
}

/// Get the user's home directory.
fn dirs_home() -> anyhow::Result<PathBuf> {
    // Use $HOME on all platforms (macOS, Linux, Windows via MSYS/Git Bash)
    std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .map(PathBuf::from)
        .context("cannot determine home directory (neither HOME nor USERPROFILE is set)")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader};
    use std::net::TcpListener;

    const NAMES: [&str; 3] = ["model.safetensors", "tokenizer.json", "config.json"];
    const PIECE: usize = 1000;
    const TICK: Duration = Duration::from_millis(100);
    const STALL: Duration = Duration::from_secs(2);

    fn body(name: &str, pieces: usize) -> Vec<u8> {
        name.bytes().cycle().take(PIECE * pieces).collect()
    }

    /// A server that sends each file's pieces one per tick and stops sending after `sent` of the first file's.
    fn source(pieces: usize, sent: usize) -> Source {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                std::thread::spawn(move || {
                    let mut stream = stream.unwrap();
                    let mut request = BufReader::new(stream.try_clone().unwrap());
                    let mut first = String::new();
                    request.read_line(&mut first).unwrap();
                    let mut line = String::new();
                    while request.read_line(&mut line).unwrap() > 2 {
                        line.clear();
                    }
                    let name = first.split(['/', ' ']).nth(2).unwrap().to_string();
                    let body = body(&name, pieces);
                    write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len()).unwrap();
                    for (i, piece) in body.chunks(PIECE).enumerate() {
                        if name == NAMES[0] && i == sent {
                            std::thread::sleep(STALL * 10);
                        }
                        if stream.write_all(piece).is_err() {
                            return;
                        }
                        std::thread::sleep(TICK);
                    }
                });
            }
        });
        Source {
            base,
            files: NAMES.iter().map(|n| (*n, hex::encode(Sha256::digest(body(n, pieces))))).collect(),
            stall: STALL,
        }
    }

    fn folder(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("nfts-model-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut found: Vec<String> = fs::read_dir(dir)
            .map(|d| d.map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).collect())
            .unwrap_or_default();
        found.sort();
        found
    }

    fn within(limit: Duration, done: impl Fn() -> bool) -> bool {
        let end = Instant::now() + limit;
        while Instant::now() < end {
            if done() {
                return true;
            }
            std::thread::sleep(TICK);
        }
        done()
    }

    #[test]
    fn a_model_that_arrives_in_time_is_used_at_once() {
        let dir = folder("in-time");
        assert_eq!(model_files_by(dir.clone(), source(2, 9), Instant::now() + STALL * 10).unwrap(), dir);
        assert!(NAMES.iter().all(|n| fs::read(dir.join(n)).unwrap() == body(n, 2)));
        assert_eq!(names(&dir).len(), NAMES.len());
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_slow_download_does_not_hold_the_answer_and_goes_on_beside_it() {
        let dir = folder("slow");
        // 3 s for the first file: longer than the answer may wait, and than the download may stand still.
        let asked = Instant::now();
        assert!(model_files_by(dir.clone(), source(30, 99), asked + TICK * 5).is_err());
        assert!(asked.elapsed() < STALL, "answered after {:?}", asked.elapsed());
        assert!(names(&dir).is_empty(), "nothing is in place yet: {:?}", names(&dir));

        assert!(within(STALL * 15, || model_files_exist(&dir)), "the download ended: {:?}", names(&dir));
        assert!(NAMES.iter().all(|n| fs::read(dir.join(n)).unwrap() == body(n, 30)));
        // The next start needs no server.
        let nowhere = Source { base: "http://127.0.0.1:1".into(), files: vec![], stall: STALL };
        assert_eq!(model_files_by(dir.clone(), nowhere, Instant::now()).unwrap(), dir);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_folder_that_lacks_one_file_is_downloaded_again() {
        for missing in NAMES {
            let dir = folder(&format!("lacks-{missing}"));
            fs::create_dir_all(&dir).unwrap();
            for name in NAMES.iter().filter(|n| **n != missing) {
                fs::write(dir.join(name), body(name, 1)).unwrap();
            }
            model_files_by(dir.clone(), source(1, 1), Instant::now() + STALL).unwrap();
            assert_eq!(fs::read(dir.join(missing)).unwrap(), body(missing, 1));
            fs::remove_dir_all(&dir).unwrap();
        }
    }

    #[test]
    fn the_answer_keeps_within_what_each_client_waits() {
        // The add-on ends the helper after 60 s; Voice, which names its model folder, after 300 s, and
        // the model file had 90 s before.
        assert!(model_wait(None) <= Duration::from_secs(50));
        let own = model_wait(Some(Path::new("/models")));
        assert!(own >= Duration::from_secs(90) && own <= Duration::from_secs(200), "{own:?}");
    }

    #[test]
    fn a_deadline_already_over_starts_the_download_all_the_same() {
        let dir = folder("late");
        assert!(model_files_by(dir.clone(), source(1, 9), Instant::now()).is_err());
        assert!(within(STALL * 10, || model_files_exist(&dir)));
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_download_that_stands_still_ends_and_leaves_nothing() {
        let dir = folder("stalled");
        let asked = Instant::now();
        let error = model_files_by(dir.clone(), source(5, 2), asked + STALL * 5).unwrap_err();
        assert!(asked.elapsed() < STALL * 4, "gave up after {:?}", asked.elapsed());
        assert!(format!("{error:?}").contains("failed to read response body"), "{error:?}");
        assert!(names(&dir).is_empty(), "{:?}", names(&dir));
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_file_with_another_hash_is_never_put_in_place() {
        let dir = folder("hash");
        let mut source = source(1, 9);
        source.files[0].1 = hex::encode(Sha256::digest(b"something else"));
        let error = model_files_by(dir.clone(), source, Instant::now() + STALL * 5).unwrap_err();
        assert!(format!("{error:?}").contains("SHA256 mismatch"), "{error:?}");
        assert!(names(&dir).is_empty(), "{:?}", names(&dir));
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn what_another_helper_is_writing_is_left_alone() {
        let dir = folder("two");
        fs::create_dir_all(&dir).unwrap();
        // An older helper writes under this name.
        let theirs = dir.join("model.tmp");
        fs::write(&theirs, b"half of").unwrap();
        model_files_by(dir.clone(), source(1, 9), Instant::now() + STALL * 5).unwrap();
        assert_eq!(fs::read(&theirs).unwrap(), b"half of");
        assert_eq!(names(&dir).len(), NAMES.len() + 1);
        fs::remove_dir_all(&dir).unwrap();
    }
}
