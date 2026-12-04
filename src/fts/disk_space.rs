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

    let wide: Vec<u16> = path.as_os_str().encode_wide().chain(std::iter::once(0)).collect();
    let mut available: u64 = 0;
    // SAFETY: `wide` is a NUL-terminated UTF-16 path that outlives the call, `available` is a
    // valid u64 to write, and the two totals it does not need are passed as null, which the API
    // allows.
    let ok = unsafe { GetDiskFreeSpaceExW(wide.as_ptr(), &mut available, std::ptr::null_mut(), std::ptr::null_mut()) };
    if ok == 0 {
        anyhow::bail!("GetDiskFreeSpaceExW {}: {}", path.display(), std::io::Error::last_os_error());
    }
    Ok(available)
}

/// The folder SQLite writes a VACUUM's temporary copy to (`temp_store = FILE`), found as the
/// bundled SQLite's `unixTempFileDir` finds it: `SQLITE_TMPDIR`, `TMPDIR`, `/var/tmp`, `/usr/tmp`,
/// `/tmp`, then the working folder, the first that is a folder this user can write and search.
#[cfg(unix)]
pub fn sqlite_temp_dir() -> Option<PathBuf> {
    use nix::unistd::{access, AccessFlags};

    let named = [std::env::var_os("SQLITE_TMPDIR"), std::env::var_os("TMPDIR")].into_iter().flatten().map(PathBuf::from);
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
    let needed = u64::try_from(used_bytes).context("used size below zero")? / 10 * config::sqlite::CONVERT_FREE_SPACE_TENTHS;
    let db_dir = db_path.parent().filter(|dir| !dir.as_os_str().is_empty()).with_context(|| format!("no folder holds {}", db_path.display()))?;
    let temp_dir = sqlite_temp_dir().context("SQLite has no temporary folder it can write")?;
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
}
