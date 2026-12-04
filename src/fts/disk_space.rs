/* This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

//! Free disk space, read before the email index's one-time conversion (#83): its VACUUM writes a
//! copy of what is used to SQLite's temporary folder, then about as much to the log beside the
//! database, and a disk that fills part way fails it after minutes of work.

use anyhow::Context;
use std::path::{Path, PathBuf};

use crate::config;

/// Bytes free to this user on the volume that holds `path`.
#[cfg(unix)]
pub fn free_bytes(path: &Path) -> anyhow::Result<u64> {
    let stat = nix::sys::statvfs::statvfs(path).with_context(|| format!("statvfs {}", path.display()))?;
    Ok(stat.blocks_available() as u64 * stat.fragment_size() as u64)
}

/// Bytes free to this user on the volume that holds `path`.
#[cfg(windows)]
pub fn free_bytes(path: &Path) -> anyhow::Result<u64> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;

    let wide = folder_for_free_space_query(path.as_os_str().encode_wide());
    let mut available: u64 = 0;
    // SAFETY: `wide` is a NUL-terminated UTF-16 folder path that outlives the call, `available`
    // is a valid u64 to write, and the two totals it does not need are passed as null, which the
    // API allows.
    let ok = unsafe { GetDiskFreeSpaceExW(wide.as_ptr(), &mut available, std::ptr::null_mut(), std::ptr::null_mut()) };
    if ok == 0 {
        anyhow::bail!("GetDiskFreeSpaceExW {}: {}", path.display(), std::io::Error::last_os_error());
    }
    Ok(available)
}

/// A folder path, as UTF-16 units, made into what `GetDiskFreeSpaceExW` takes: ending in a
/// backslash, which it requires for a UNC folder such as `\\server\share\profile` (a redirected
/// AppData; without it the call fails on every start and the index never converts), then a NUL.
#[cfg(any(windows, test))]
fn folder_for_free_space_query(units: impl Iterator<Item = u16>) -> Vec<u16> {
    const BACKSLASH: u16 = b'\\' as u16;
    const SLASH: u16 = b'/' as u16;
    let mut wide: Vec<u16> = units.collect();
    if !matches!(wide.last(), Some(&BACKSLASH) | Some(&SLASH)) {
        wide.push(BACKSLASH);
    }
    wide.push(0);
    wide
}

/// The folder SQLite writes a VACUUM's temporary copy to (`temp_store = FILE`), found as the
/// bundled SQLite's `unixTempFileDir` finds it: `SQLITE_TMPDIR`, `TMPDIR`, `/var/tmp`, `/usr/tmp`,
/// `/tmp`, then the working folder, the first that is a folder this user can write and search.
#[cfg(unix)]
pub fn sqlite_temp_dir() -> Option<PathBuf> {
    sqlite_temp_dir_from([std::env::var_os("SQLITE_TMPDIR"), std::env::var_os("TMPDIR")])
}

/// `sqlite_temp_dir` with the two environment values given, `[SQLITE_TMPDIR, TMPDIR]`.
#[cfg(unix)]
fn sqlite_temp_dir_from(named: [Option<std::ffi::OsString>; 2]) -> Option<PathBuf> {
    use nix::unistd::{access, AccessFlags};

    let named = named.into_iter().flatten().map(PathBuf::from);
    let fixed = ["/var/tmp", "/usr/tmp", "/tmp", "."].into_iter().map(PathBuf::from);
    named.chain(fixed).find(|dir| dir.is_dir() && access(dir.as_path(), AccessFlags::W_OK | AccessFlags::X_OK).is_ok())
}

/// The folder SQLite writes a VACUUM's temporary copy to (`temp_store = FILE`): on Windows the
/// bundled SQLite asks `GetTempPathW`, as the standard library does.
#[cfg(windows)]
pub fn sqlite_temp_dir() -> Option<PathBuf> {
    Some(std::env::temp_dir())
}

/// Whether the email index at `db_path` can be converted now: the volume holding it and the
/// volume holding SQLite's temporary folder each have `CONVERT_FREE_SPACE_TENTHS` tenths of
/// `used_bytes` free. No room answers false (logged), and a later idle moment asks again.
pub fn room_to_convert(db_path: &Path, used_bytes: i64) -> anyhow::Result<bool> {
    room_on_volumes(db_path, used_bytes, sqlite_temp_dir(), free_bytes)
}

/// `room_to_convert` with SQLite's temporary folder and the free-space reading given.
fn room_on_volumes(db_path: &Path, used_bytes: i64, temp_dir: Option<PathBuf>, free_bytes: impl Fn(&Path) -> anyhow::Result<u64>) -> anyhow::Result<bool> {
    let needed = u64::try_from(used_bytes).context("used size below zero")? / 10 * config::sqlite::CONVERT_FREE_SPACE_TENTHS;
    let db_dir = db_path.parent().filter(|dir| !dir.as_os_str().is_empty()).with_context(|| format!("no folder holds {}", db_path.display()))?;
    let temp_dir = temp_dir.context("SQLite has no temporary folder it can write")?;
    for dir in [db_dir, temp_dir.as_path()] {
        let free = free_bytes(dir)?;
        if free < needed {
            log::info!("Email index conversion waits for disk space: {} bytes free on the volume of {}, {} needed", free, dir.display(), needed);
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_free_bytes_reads_the_volume_of_a_folder() {
        let free = free_bytes(&std::env::temp_dir()).unwrap();
        assert!(free > 0);
        assert!(free_bytes(Path::new("/no/such/folder/for/tabmail/fts")).is_err(), "a folder that is not there is an error, not 0 free");
    }

    #[test]
    fn test_room_to_convert_asks_for_the_configured_share_on_both_volumes() {
        let dir = std::env::temp_dir().join(format!("tabmail-room-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("fts.db");
        let free = free_bytes(&dir).unwrap().min(free_bytes(&sqlite_temp_dir().unwrap()).unwrap());
        // Used sizes whose share is just within, and just past, the smaller volume's free space
        // (other processes move it a little between the reads, so the margin is a hundredth).
        let within = (free / 100 * 99 / config::sqlite::CONVERT_FREE_SPACE_TENTHS * 10) as i64;
        let past = (free / 100 * 101 / config::sqlite::CONVERT_FREE_SPACE_TENTHS * 10) as i64;

        assert!(room_to_convert(&db_path, within).unwrap());
        assert!(!room_to_convert(&db_path, past).unwrap());
        assert!(room_to_convert(&db_path, 0).unwrap());
        assert!(room_to_convert(Path::new("fts.db"), 0).is_err(), "a path with no folder is an error");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_room_to_convert_needs_the_share_on_the_temporary_folder_s_volume_too() {
        let db_path = Path::new("/profile/tabmail_fts/fts.db");
        let temp_dir = PathBuf::from("/sqlite-temp");
        let used = 1_000_000;
        let needed = used as u64 / 10 * config::sqlite::CONVERT_FREE_SPACE_TENTHS;
        // Free space as each volume reports it: one with room, one just short.
        let room = |db_free: u64, temp_free: u64| {
            let asked = std::cell::RefCell::new(Vec::new());
            let answer = room_on_volumes(db_path, used, Some(temp_dir.clone()), |dir: &Path| {
                asked.borrow_mut().push(dir.to_path_buf());
                Ok(if dir == temp_dir { temp_free } else { db_free })
            })
            .unwrap();
            (answer, asked.into_inner())
        };

        let (answer, asked) = room(needed, needed);
        assert!(answer);
        assert_eq!(asked, vec![PathBuf::from("/profile/tabmail_fts"), temp_dir.clone()], "the database's folder, then SQLite's temporary folder");
        assert!(!room(needed, needed - 1).0, "the temporary copy's volume is short");
        assert!(!room(needed - 1, needed).0, "the database's volume is short");
        assert!(room_on_volumes(db_path, used, None, |_: &Path| Ok(u64::MAX)).is_err(), "no temporary folder SQLite can write is an error");
        assert!(room_on_volumes(db_path, used, Some(temp_dir.clone()), |_: &Path| anyhow::bail!("unreadable")).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn test_sqlite_s_temporary_folder_is_found_in_sqlite_s_order() {
        use std::os::unix::fs::PermissionsExt;

        use nix::unistd::{access, AccessFlags};

        let root = std::env::temp_dir().join(format!("tabmail-sqlite-temp-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let (first, second, read_only, unsearchable, file) =
            (root.join("first"), root.join("second"), root.join("read-only"), root.join("unsearchable"), root.join("file"));
        for dir in [&first, &second, &read_only, &unsearchable] {
            std::fs::create_dir_all(dir).unwrap();
        }
        // A file anyone may write and run: only its not being a folder passes it over.
        std::fs::write(&file, b"").unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o777)).unwrap();
        std::fs::set_permissions(&read_only, std::fs::Permissions::from_mode(0o555)).unwrap();
        std::fs::set_permissions(&unsearchable, std::fs::Permissions::from_mode(0o666)).unwrap();
        // A user the modes do not bind (root) may write and search both folders.
        let modes_bind = access(read_only.as_path(), AccessFlags::W_OK).is_err();
        let from = |sqlite_tmpdir: Option<&PathBuf>, tmpdir: Option<&PathBuf>| sqlite_temp_dir_from([sqlite_tmpdir.map(|d| d.into()), tmpdir.map(|d| d.into())]);

        assert_eq!(from(Some(&first), Some(&second)), Some(first.clone()), "SQLITE_TMPDIR before TMPDIR");
        assert_eq!(from(None, Some(&second)), Some(second.clone()));
        assert_eq!(from(Some(&root.join("missing")), Some(&second)), Some(second.clone()), "a folder that is not there is passed over");
        assert_eq!(from(Some(&file), Some(&second)), Some(second.clone()), "a file is passed over");
        if modes_bind {
            assert_eq!(from(Some(&read_only), Some(&second)), Some(second.clone()), "a folder this user cannot write is passed over");
            assert_eq!(from(Some(&unsearchable), Some(&second)), Some(second.clone()), "a folder this user cannot search is passed over");
        }
        // With neither set, /var/tmp, which macOS and Linux both have for every user.
        assert_eq!(from(None, None), Some(PathBuf::from("/var/tmp")));
        for dir in [&read_only, &unsearchable] {
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn test_free_bytes_matches_what_df_reports() {
        let dir = std::env::temp_dir();
        let df = std::process::Command::new("df").arg("-Pk").arg(&dir).output().unwrap();
        assert!(df.status.success());
        let out = String::from_utf8(df.stdout).unwrap();
        // POSIX output: a header, then "filesystem 1024-blocks used available capacity mounted-on".
        let available_kib: u64 = out.lines().nth(1).unwrap().split_whitespace().nth(3).unwrap().parse().unwrap();
        let (free, by_df) = (free_bytes(&dir).unwrap(), available_kib * 1024);
        // Other processes write meanwhile, so within a hundredth or 256 MiB.
        assert!(free.abs_diff(by_df) <= (by_df / 100).max(256 << 20), "statvfs {free}, df {by_df}");
    }

    #[test]
    fn test_the_windows_free_space_query_gets_a_folder_ending_in_a_backslash() {
        let query = |path: &str| String::from_utf16(&folder_for_free_space_query(path.encode_utf16())).unwrap();
        assert_eq!(query(r"\\server\share\profile"), "\\\\server\\share\\profile\\\0", "a UNC folder, which the call requires it for");
        assert_eq!(query(r"C:\Users\a\AppData"), "C:\\Users\\a\\AppData\\\0");
        assert_eq!(query(r"C:\Temp\"), "C:\\Temp\\\0", "GetTempPathW's folder already ends in one");
        assert_eq!(query("C:/Temp/"), "C:/Temp/\0");
    }
}
