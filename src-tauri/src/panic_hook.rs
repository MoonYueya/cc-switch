//! A panic hook fires before unwind, even when a caller catches the panic.
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::panic;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

const APP_VERSION: &str = env!("CARGO_PKG_VERSION");
static APP_CONFIG_DIR: OnceLock<PathBuf> = OnceLock::new();
static CRASH_LOG_LOCK: Mutex<()> = Mutex::new(());
static START_MS: OnceLock<i64> = OnceLock::new();

pub(super) fn start_ms() -> i64 {
    *START_MS.get_or_init(|| chrono::Utc::now().timestamp_millis())
}

pub fn init_app_config_dir(dir: PathBuf) {
    let _ = APP_CONFIG_DIR.set(dir);
}

fn get_app_config_dir() -> PathBuf {
    APP_CONFIG_DIR
        .get()
        .cloned()
        .unwrap_or_else(|| crate::config::get_home_dir().join(".cc-switch"))
}

fn get_crash_log_path() -> PathBuf {
    get_app_config_dir().join("crash.log")
}

fn rotated_crash_log_path(path: &Path, index: usize) -> PathBuf {
    let mut rotated = path.as_os_str().to_os_string();
    rotated.push(format!(".{index}"));
    PathBuf::from(rotated)
}

fn rotate_crash_log_if_needed_with_limit(
    path: &Path,
    max_size: u64,
    archives_to_keep: usize,
) -> std::io::Result<()> {
    let size = match fs::metadata(path) {
        Ok(metadata) => metadata.len(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    if size < max_size || archives_to_keep == 0 {
        return Ok(());
    }
    for index in (1..=archives_to_keep).rev() {
        let source = if index == 1 {
            path.to_path_buf()
        } else {
            rotated_crash_log_path(path, index - 1)
        };
        if !source.exists() {
            continue;
        }
        let destination = rotated_crash_log_path(path, index);
        if destination.exists() {
            fs::remove_file(&destination)?;
        }
        fs::rename(source, destination)?;
    }
    Ok(())
}

pub(super) fn open_rotating(path: &Path) -> std::io::Result<fs::File> {
    rotate_crash_log_if_needed_with_limit(path, 5 * 1024 * 1024, 2)?;
    OpenOptions::new().create(true).append(true).open(path)
}

pub fn get_log_dir() -> PathBuf {
    get_app_config_dir().join("logs")
}

fn source_location(path: &str, line: u32, column: u32) -> String {
    let name = path
        .rsplit(['/', '\\'])
        .next()
        .filter(|s| {
            s.ends_with(".rs")
                && s.len() <= 96
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        })
        .unwrap_or("unknown");
    format!("{name}:{line}:{column}")
}

pub fn setup_panic_hook() {
    // Neither write stderr nor invoke the default hook: a full pipe can block forever.
    let start = start_ms();
    panic::set_hook(Box::new(move |info| {
        let location = info
            .location()
            .map(|l| source_location(l.file(), l.line(), l.column()))
            .unwrap_or_default();
        let entry = format!("{} version={APP_VERSION} pid={} start_ms={start} os={} arch={} event=panic outcome=unknown source={location}\n",
            chrono::Utc::now().to_rfc3339(), std::process::id(), std::env::consts::OS, std::env::consts::ARCH);
        let Ok(_guard) = CRASH_LOG_LOCK.try_lock() else {
            return;
        };
        let path = get_crash_log_path();
        if let Some(parent) = path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        if let Ok(mut file) = open_rotating(&path) {
            let _ = file.write_all(entry.as_bytes());
        }
    }));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_crash_log_path() {
        let path = get_crash_log_path();
        assert!(path.ends_with("crash.log"));
        assert!(path.to_string_lossy().contains(".cc-switch"));
    }

    #[test]
    fn private_source_paths() {
        assert_eq!(
            source_location(r"C:\Users\secret\src\worker.rs", 1, 2),
            "worker.rs:1:2"
        );
        assert_eq!(
            source_location("/secret/foo.rs?key=secret", 1, 2),
            "unknown:1:2"
        );
    }

    #[test]
    fn crash_log_rotation_keeps_bounded_archives() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("crash.log");
        for text in ["first", "second", "third"] {
            fs::write(&path, text).unwrap();
            rotate_crash_log_if_needed_with_limit(&path, 4, 2).unwrap();
            assert!(!path.exists());
        }
        assert_eq!(
            fs::read(rotated_crash_log_path(&path, 1)).unwrap(),
            b"third"
        );
        assert_eq!(
            fs::read(rotated_crash_log_path(&path, 2)).unwrap(),
            b"second"
        );
        assert!(!rotated_crash_log_path(&path, 3).exists());
    }
}
