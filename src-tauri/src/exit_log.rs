//! Windows process-exit evidence, independent of unwind and the Tauri event loop.
//! Only the primary opens paths. The observer receives three capabilities via
//! stdio: an actual waitable process handle (not a PID), append log and marker.
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, Write},
    os::windows::{
        ffi::OsStrExt,
        fs::OpenOptionsExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    path::Path,
    sync::{mpsc, OnceLock},
    time::Duration,
};
use windows_sys::Win32::{
    Foundation::{DuplicateHandle, DUPLICATE_SAME_ACCESS, HANDLE, WAIT_OBJECT_0, WAIT_TIMEOUT},
    System::Threading::*,
};

const MODE: &str = "--cc-internal-exit-log";
static SESSION: OnceLock<Option<mpsc::SyncSender<Message>>> = OnceLock::new();
const INTENT_TIMEOUT: Duration = Duration::from_millis(150);

enum Message {
    Checkpoint(Option<usize>, bool),
    Intent(Intent, mpsc::Sender<bool>),
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(crate) enum Intent {
    None,
    Quit,
    Restart,
    Update,
    System,
}

#[derive(Serialize, Deserialize)]
struct Record {
    pid: u32,
    start_ms: i64,
    intent: Intent,
    active: Option<usize>,
    sync_busy: Option<bool>,
    checkpoint: Sample,
}

#[derive(Serialize, Deserialize)]
struct Sample {
    utc_ms: i64,
    private_bytes: Option<usize>,
    peak_pagefile_bytes: Option<usize>,
    handles: Option<u32>,
    commit_free_bytes: Option<usize>,
}

// psapi.h: PROCESS_MEMORY_COUNTERS_EX and PERFORMANCE_INFORMATION. The
// ProcessStatus feature isn't enabled in this crate's Windows bindings.
#[repr(C)]
#[derive(Default)]
struct Memory {
    size: u32,
    faults: u32,
    working_sets_and_quotas: [usize; 6],
    pagefile: usize,
    peak_pagefile: usize,
    private: usize,
}
#[repr(C)]
#[derive(Default)]
struct Performance {
    size: u32,
    committed: usize,
    limit: usize,
    peak: usize,
    physical_and_kernel: [usize; 6],
    page_size: usize,
    counts: [u32; 3],
}
#[link(name = "psapi")]
extern "system" {
    fn GetProcessMemoryInfo(process: HANDLE, counters: *mut Memory, size: u32) -> i32;
    fn GetPerformanceInfo(perf: *mut Performance, size: u32) -> i32;
}
fn sample(process: HANDLE) -> Sample {
    let mut memory = Memory::default();
    let mut perf = Performance::default();
    let mut handles = 0;
    unsafe {
        let mem = GetProcessMemoryInfo(process, &mut memory, size_of::<Memory>() as u32) != 0;
        let system = GetPerformanceInfo(&mut perf, size_of::<Performance>() as u32) != 0;
        Sample {
            utc_ms: chrono::Utc::now().timestamp_millis(),
            private_bytes: mem.then_some(memory.private),
            peak_pagefile_bytes: mem.then_some(memory.peak_pagefile),
            handles: (GetProcessHandleCount(process, &mut handles) != 0).then_some(handles),
            commit_free_bytes: system.then(|| {
                perf.limit
                    .saturating_sub(perf.committed)
                    .saturating_mul(perf.page_size)
            }),
        }
    }
}

fn emit(mut log: &File, event: &str, record: &Record, detail: &str) -> io::Result<()> {
    let line = format!(
        "{} reporter_version={} event={event} {} {detail}\n",
        chrono::Utc::now().to_rfc3339(),
        env!("CARGO_PKG_VERSION"),
        serde_json::to_string(record)?
    );
    log.write_all(line.as_bytes())
}

fn save(file: &mut File, record: &Record) -> io::Result<()> {
    let data = serde_json::to_vec(record)?;
    file.rewind()?;
    file.write_all(&data)?;
    file.set_len(data.len() as u64)
}
fn load(file: &mut File) -> io::Result<Record> {
    file.rewind()?;
    Ok(serde_json::from_reader(file.take(2048))?)
}

fn begin(dir: &Path) -> io::Result<(File, File, Record)> {
    fs::create_dir_all(dir)?;
    let log = super::panic_hook::open_rotating(&dir.join("process-exit.log"))?;
    // Exclusive handles survive in either participant. A fast relaunch must
    // neither overwrite a live session nor report its pending exit as stale.
    let mut free = None;
    for n in 0..3 {
        let path = dir.join(format!("process-exit.{n}.pending"));
        let Ok(mut slot) = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .share_mode(0)
            .open(path)
        else {
            continue;
        };
        if slot.metadata()?.len() != 0 {
            if let Ok(old) = load(&mut slot) {
                emit(&log, "unfinished", &old, "outcome=unknown")?;
            } else {
                writeln!(
                    &log,
                    "{} event=unfinished outcome=unknown marker=invalid",
                    chrono::Utc::now().to_rfc3339()
                )?;
            }
            slot.set_len(0)?;
        }
        if free.is_none() {
            free = Some(slot);
        }
    }
    let mut marker = free.ok_or_else(|| io::Error::other("no marker"))?;
    let checkpoint = sample(unsafe { GetCurrentProcess() });
    let record = Record {
        pid: std::process::id(),
        start_ms: super::panic_hook::start_ms(),
        intent: Intent::None,
        active: None,
        sync_busy: None,
        checkpoint,
    };
    save(&mut marker, &record)?;
    emit(&log, "start", &record, "")?;
    Ok((log, marker, record))
}

// Limit inheritance to the three capabilities. Command::spawn on Windows can
// otherwise pass unrelated inheritable handles into this long-lived observer.
fn spawn(log: &File, marker: &File) -> io::Result<()> {
    let exe = std::env::current_exe()?;
    let image: Vec<u16> = exe.as_os_str().encode_wide().chain([0]).collect();
    #[cfg(not(test))]
    let args = MODE;
    #[cfg(test)]
    let args = "--exact exit_log::tests::observer --ignored --quiet";
    let mut command: Vec<u16> = format!("\"{}\" {args}\u{0}", exe.display())
        .encode_utf16()
        .collect();
    let process = unsafe {
        let handle = OpenProcess(
            PROCESS_QUERY_INFORMATION | PROCESS_SYNCHRONIZE,
            0,
            std::process::id(),
        );
        if handle.is_null() {
            return Err(io::Error::last_os_error());
        }
        OwnedHandle::from_raw_handle(handle)
    };
    // SAFETY: aligned storage and all referenced handles outlive CreateProcessW.
    // Only temporary duplicates are inheritable; close them on every return path.
    unsafe {
        let mut bytes = 0;
        InitializeProcThreadAttributeList(std::ptr::null_mut(), 1, 0, &mut bytes);
        if bytes == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut storage = vec![0usize; bytes.div_ceil(size_of::<usize>())];
        let list = storage.as_mut_ptr().cast();
        let mut startup = STARTUPINFOEXW::default();
        startup.lpAttributeList = list;
        let si = &mut startup.StartupInfo;
        si.cb = size_of::<STARTUPINFOEXW>() as u32;
        si.dwFlags = STARTF_USESTDHANDLES;
        let this = GetCurrentProcess();
        let duplicate = |handle| -> io::Result<OwnedHandle> {
            let mut copy = std::ptr::null_mut();
            if DuplicateHandle(this, handle, this, &mut copy, 0, 1, DUPLICATE_SAME_ACCESS) == 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(OwnedHandle::from_raw_handle(copy))
        };
        let input = duplicate(process.as_raw_handle())?;
        let output = duplicate(log.as_raw_handle())?;
        let error = duplicate(marker.as_raw_handle())?;
        si.hStdInput = input.as_raw_handle();
        si.hStdOutput = output.as_raw_handle();
        si.hStdError = error.as_raw_handle();
        let handles = [si.hStdInput, si.hStdOutput, si.hStdError];
        let mut child = PROCESS_INFORMATION::default();
        if InitializeProcThreadAttributeList(list, 1, 0, &mut bytes) == 0 {
            return Err(io::Error::last_os_error());
        }
        let ok = UpdateProcThreadAttribute(
            list,
            0,
            PROC_THREAD_ATTRIBUTE_HANDLE_LIST as usize,
            handles.as_ptr().cast(),
            size_of_val(&handles),
            std::ptr::null_mut(),
            std::ptr::null(),
        ) != 0
            && CreateProcessW(
                image.as_ptr(),
                command.as_mut_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                1,
                CREATE_NO_WINDOW | EXTENDED_STARTUPINFO_PRESENT,
                std::ptr::null(),
                std::ptr::null(),
                &startup.StartupInfo,
                &mut child,
            ) != 0;
        let result = if ok {
            drop(OwnedHandle::from_raw_handle(child.hProcess));
            drop(OwnedHandle::from_raw_handle(child.hThread));
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        };
        DeleteProcThreadAttributeList(list);
        result
    }
}

fn worker(
    run: impl FnOnce(mpsc::Receiver<Message>) + Send + 'static,
) -> Option<mpsc::SyncSender<Message>> {
    let (tx, rx) = mpsc::sync_channel(16);
    std::thread::Builder::new()
        .name("exit-log".into())
        .spawn(move || run(rx))
        .ok()?;
    Some(tx)
}

fn write_loop(
    rx: mpsc::Receiver<Message>,
    mut record: Record,
    mut persist: impl FnMut(&Record) -> io::Result<()>,
) {
    for message in rx {
        match message {
            Message::Checkpoint(active, busy) => {
                // Never tear an acknowledged intent with a later checkpoint.
                if matches!(record.intent, Intent::None) {
                    record.checkpoint = sample(unsafe { GetCurrentProcess() });
                    record.active = active;
                    record.sync_busy = Some(busy);
                    let _ = persist(&record);
                }
            }
            Message::Intent(value, ack) => {
                // A failed installer may cancel its own update, not another exit.
                if !matches!(value, Intent::None) || matches!(record.intent, Intent::Update) {
                    record.intent = value;
                }
                let _ = ack.send(persist(&record).is_ok());
            }
        }
    }
}

pub(crate) fn start() {
    SESSION.get_or_init(|| {
        worker(|rx| {
            let Ok((log, mut marker, record)) = begin(&super::panic_hook::get_log_dir()) else {
                return;
            };
            if spawn(&log, &marker).is_err() {
                let _ = emit(&log, "observer_unavailable", &record, "");
            }
            drop(log);
            write_loop(rx, record, |r| save(&mut marker, r));
        })
    });
}

fn submit(tx: &mpsc::SyncSender<Message>, value: Intent) -> bool {
    let (ack, result) = mpsc::channel();
    tx.try_send(Message::Intent(value, ack)).is_ok()
        && result.recv_timeout(INTENT_TIMEOUT).unwrap_or(false)
}

pub(crate) fn intent(value: Intent) {
    if let Some(Some(tx)) = SESSION.get() {
        let _ = submit(tx, value);
    }
}

pub(crate) fn checkpoints(proxy: crate::services::proxy::ProxyService) {
    let Some(Some(tx)) = SESSION.get() else {
        return;
    };
    tauri::async_runtime::spawn(async move {
        loop {
            let active = proxy.get_status().await.ok().map(|s| s.active_connections);
            let busy = crate::services::session_usage::session_sync_mutex()
                .try_lock()
                .is_err();
            if let Err(mpsc::TrySendError::Disconnected(_)) =
                tx.try_send(Message::Checkpoint(active, busy))
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_secs(300)).await;
        }
    });
}

// PROCESS_BASIC_INFORMATION's final field is InheritedFromUniqueProcessId.
#[link(name = "ntdll")]
extern "system" {
    fn NtQueryInformationProcess(
        process: HANDLE,
        class: u32,
        data: *mut usize,
        len: u32,
        returned: *mut u32,
    ) -> i32;
}
fn parent_matches(parent: HANDLE) -> bool {
    let mut info = [0usize; 6];
    let mut image = [0u16; 32768];
    let mut len = image.len() as u32;
    unsafe {
        if NtQueryInformationProcess(
            GetCurrentProcess(),
            0,
            info.as_mut_ptr(),
            size_of_val(&info) as u32,
            std::ptr::null_mut(),
        ) != 0
            || info[5] == 0
            || GetProcessId(parent) as usize != info[5]
        {
            return false;
        }
        if QueryFullProcessImageNameW(parent, 0, image.as_mut_ptr(), &mut len) == 0 {
            // Windows can release the image before the observer starts. Only
            // accept the already-signalled creator handle in that case; it
            // pins the PID and cannot be used to monitor another process.
            return WaitForSingleObject(parent, 0) == WAIT_OBJECT_0;
        }
    }
    use std::os::windows::ffi::OsStrExt;
    std::env::current_exe().is_ok_and(|p| {
        p.as_os_str()
            .encode_wide()
            .eq(image[..len as usize].iter().copied())
    })
}

fn outcome(code: Option<u32>, intent: Intent) -> &'static str {
    match code {
        Some(0) if !matches!(intent, Intent::None) => "normal",
        Some(c) if matches!(intent, Intent::Restart) && c == tauri::RESTART_EXIT_CODE as u32 => {
            "normal"
        }
        Some(n) if n != 0 => "nonzero",
        _ => "unknown",
    }
}
fn observe() -> io::Result<()> {
    // GUI builds have no console. Use the explicit STARTF_USESTDHANDLES
    // startup values, not CRT streams or an assumed console attachment.
    let mut startup = STARTUPINFOW::default();
    unsafe { GetStartupInfoW(&mut startup) };
    let parent = startup.hStdInput;
    if startup.dwFlags & STARTF_USESTDHANDLES == 0 || !parent_matches(parent) {
        return Ok(());
    }
    let clone_file = |handle| -> io::Result<File> {
        let mut copy = std::ptr::null_mut();
        unsafe {
            let this = GetCurrentProcess();
            if DuplicateHandle(this, handle, this, &mut copy, 0, 0, DUPLICATE_SAME_ACCESS) == 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(File::from_raw_handle(copy))
        }
    };
    let log = clone_file(startup.hStdOutput)?;
    let mut marker = clone_file(startup.hStdError)?;
    let mut recent = VecDeque::with_capacity(6);
    loop {
        if recent.len() == 6 {
            recent.pop_front();
        }
        recent.push_back(sample(parent));
        match unsafe { WaitForSingleObject(parent, 30000) } {
            WAIT_OBJECT_0 => break,
            WAIT_TIMEOUT => continue,
            _ => return Ok(()),
        }
    }
    let mut raw = 0;
    let code = (unsafe { GetExitCodeProcess(parent, &mut raw) } != 0).then_some(raw);
    // Keep the OS exit code even if termination interrupted a checkpoint.
    let pid = unsafe { GetProcessId(parent) };
    let record = load(&mut marker).ok().filter(|r| r.pid == pid);
    let status = code
        .map(|c| format!("{c} hex=0x{c:08X}"))
        .unwrap_or_else(|| "unknown".into());
    let intent = record.as_ref().map_or(Intent::None, |r| r.intent);
    let detail = format!(
        "outcome={} code={status} recent={}",
        outcome(code, intent),
        serde_json::to_string(&recent)?
    );
    if let Some(record) = record {
        emit(&log, "exit", &record, &detail)?;
    } else {
        writeln!(
            &log,
            "{} version={} event=exit pid={pid} marker=invalid {detail}",
            chrono::Utc::now().to_rfc3339(),
            env!("CARGO_PKG_VERSION")
        )?;
    }
    marker.set_len(0)
}

pub(crate) fn dispatched() -> bool {
    dispatch(std::env::args_os().skip(1))
}

fn dispatch(mut args: impl Iterator<Item = std::ffi::OsString>) -> bool {
    if args.next().as_deref() != Some(std::ffi::OsStr::new(MODE)) {
        return false;
    }
    if args.next().is_none() {
        let _ = observe();
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    #[test]
    fn slow_checkpoint_bounds_wait_and_preserves_queued_intent() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, record) = begin(dir.path()).unwrap();
        let (entered, ready) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        let (written, events) = mpsc::channel();
        let tx = worker(move |rx| {
            write_loop(rx, record, |r| {
                if matches!(r.intent, Intent::None) {
                    entered.send(()).unwrap();
                    gate.recv_timeout(Duration::from_secs(5)).unwrap();
                }
                written.send(r.intent).unwrap();
                Ok(())
            });
        })
        .unwrap();
        tx.try_send(Message::Checkpoint(None, false)).unwrap();
        ready.recv_timeout(Duration::from_secs(2)).unwrap();
        let start = std::time::Instant::now();
        assert!(!submit(&tx, Intent::Quit));
        assert!(start.elapsed() < Duration::from_secs(1));
        tx.try_send(Message::Checkpoint(None, true)).unwrap();
        release.send(()).unwrap();
        assert!(submit(&tx, Intent::Restart));
        let writes = events.try_iter().collect::<Vec<_>>();
        assert!(matches!(
            writes.as_slice(),
            [Intent::None, Intent::Quit, Intent::Restart]
        ));
    }
    #[test]
    #[ignore]
    fn observer() {
        if std::env::var_os("SYNTHETIC_EXIT").is_some() {
            let handled = dispatch(std::iter::once(MODE.into()));
            std::process::exit(if handled { 0 } else { 1 });
        }
    }
    #[test]
    #[ignore]
    fn synthetic() {
        let dir = std::env::current_dir().unwrap();
        let Ok(code) = std::env::var("SYNTHETIC_EXIT") else {
            return;
        };
        let code = code.parse::<i32>().unwrap();
        let (log, mut marker, record) = begin(&dir).unwrap();
        spawn(&log, &marker).unwrap();
        if code == 0 {
            let tx = worker(move |rx| write_loop(rx, record, |r| save(&mut marker, r))).unwrap();
            assert!(submit(&tx, Intent::Quit));
            std::process::exit(0);
        }
        // Exit immediately for the high-bit case; the observer may not yet be running.
        if code >= 0 {
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
        std::process::exit(code);
    }
    #[test]
    fn observes_real_exit_and_finishes() {
        for (code, expected) in [
            (0, "outcome=normal code=0 hex=0x00000000"),
            (37, "outcome=nonzero code=37 hex=0x00000025"),
            (-2, "outcome=nonzero code=4294967294 hex=0xFFFFFFFE"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let status = Command::new(std::env::current_exe().unwrap())
                .current_dir(dir.path())
                .args(["--exact", "exit_log::tests::synthetic", "--ignored"])
                .env("SYNTHETIC_EXIT", code.to_string())
                .status()
                .unwrap();
            assert_eq!(status.code(), Some(code));
            let slot = dir.path().join("process-exit.0.pending");
            for _ in 0..100 {
                if fs::read(&slot).is_ok_and(|v| v.is_empty()) {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(30));
            }
            let log = fs::read_to_string(dir.path().join("process-exit.log")).unwrap();
            assert!(log.contains(expected), "{log}");
            assert!(fs::read(slot).unwrap().is_empty());
            assert_eq!(log.matches("event=start ").count(), 1);
            assert_eq!(log.matches("event=exit ").count(), 1);
            assert!(log.contains("recent=[{"));
            // A terminated process can no longer supply live memory statistics.
            if code < 0 {
                continue;
            }
            for field in [
                "private_bytes",
                "peak_pagefile_bytes",
                "handles",
                "commit_free_bytes",
            ] {
                assert!(log.contains(&format!("\"{field}\":")));
                assert!(!log.contains(&format!("\"{field}\":null")));
            }
        }
    }
    #[test]
    fn observer_rejects_wrong_identity_and_extra_arguments() {
        assert!(!parent_matches(unsafe { GetCurrentProcess() }));
        assert!(!dispatch(std::iter::empty()));
        assert!(!dispatch(std::iter::once("--silent".into())));
        assert!(dispatch([MODE.into(), "unexpected".into()].into_iter()));
    }

    #[test]
    fn exit_log_rotates_on_start() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("process-exit.log");
        File::create(&path)
            .unwrap()
            .set_len(5 * 1024 * 1024)
            .unwrap();
        let _session = begin(dir.path()).unwrap();
        assert!(fs::read_to_string(path).unwrap().contains("event=start "));
        assert_eq!(
            fs::metadata(dir.path().join("process-exit.log.1"))
                .unwrap()
                .len(),
            5 * 1024 * 1024
        );
    }

    #[test]
    fn intent_does_not_mask_faults() {
        assert_eq!(outcome(Some(0), Intent::Update), "normal");
        assert_eq!(
            outcome(Some(tauri::RESTART_EXIT_CODE as u32), Intent::Restart),
            "normal"
        );
        assert_eq!(outcome(Some(0xc0000005), Intent::Quit), "nonzero");
        assert_eq!(outcome(None, Intent::Quit), "unknown");
    }
    #[test]
    fn recovery_skips_live_and_never_replays_text() {
        let dir = tempfile::tempdir().unwrap();
        let first = begin(dir.path()).unwrap();
        let second = begin(dir.path()).unwrap();
        let path = dir.path().join("process-exit.log");
        assert!(!fs::read_to_string(&path).unwrap().contains("unfinished"));
        drop(first);
        fs::write(
            dir.path().join("process-exit.2.pending"),
            "secret https://private",
        )
        .unwrap();
        let _third = begin(dir.path()).unwrap();
        let log = fs::read_to_string(path).unwrap();
        assert_eq!(log.matches("unfinished").count(), 2);
        assert!(!log.contains("secret"));
        assert_eq!(outcome(Some(0), Intent::None), "unknown");
        drop(second);
    }
}
