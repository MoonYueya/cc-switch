// Prevents additional console window on Windows in release, DO NOT REMOVE!!
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

#[cfg(windows)]
fn prepare_stream_test() -> std::io::Result<()> {
    use std::{env, fs, io, os::windows::fs::MetadataExt};
    let home = env::current_exe()?.with_file_name("test-data");
    if home.to_str().is_none() { return Err(io::Error::other("invalid test path")); }
    for path in [&home, &home.join(".cc-switch"), &home.join("WebView2")] {
        fs::create_dir_all(path)?;
        if fs::symlink_metadata(path)?.file_attributes() & 0x400 != 0 {
            return Err(io::Error::other("test directory is a reparse point"));
        }
    }
    for name in ["CC_SWITCH_TEST_HOME", "HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA"] {
        env::set_var(name, &home);
    }
    env::set_var("WEBVIEW2_USER_DATA_FOLDER", home.join("WebView2"));
    for name in ["CODEX_HOME", "CLAUDE_CONFIG_DIR", "XDG_CONFIG_HOME", "XDG_DATA_HOME"] {
        env::remove_var(name);
    }
    env::set_current_dir(&home)?;
    Ok(())
}

fn main() {
    // Consume even invalid observer launches before any config or plugin setup.
    #[cfg(windows)]
    if cc_switch_lib::dispatch_exit_observer() {
        return;
    }
    #[cfg(windows)]
    if cc_switch_lib::STREAM_TEST && prepare_stream_test().is_err() {
        std::process::exit(1);
    }
    #[cfg(target_os = "linux")]
    {
        // AppImage 的 GTK 启动钩子 (linuxdeploy-plugin-gtk.sh) 会无条件
        // `export GDK_BACKEND=x11` 强制走 XWayland，以规避历史上的 Wayland 崩溃
        // (tauri-apps/tauri#8541)。但在较新的 Wayland + NVIDIA 环境下，强制 XWayland
        // 反而使 WebKitGTK 的 webview 收不到指针事件（标题栏可点、网页内容点不动），
        // resize 后黑屏；改回原生 Wayland 即可解决，且该崩溃在 WebKitGTK 2.52 上已不复现。
        // 由于该钩子会覆盖用户预设的 GDK_BACKEND，这里提供一个钩子不会触碰的逃生开关：
        // 设置 CC_SWITCH_GDK_BACKEND=wayland 即可强制覆盖，默认行为保持不变（零回归）。
        if let Ok(backend) = std::env::var("CC_SWITCH_GDK_BACKEND") {
            if !backend.is_empty() {
                std::env::set_var("GDK_BACKEND", backend);
            }
        }
    }

    cc_switch_lib::run();
}
