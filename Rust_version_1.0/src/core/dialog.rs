use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaveDialogSelection {
    pub path: PathBuf,
    pub filter_index: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SaveDialogOutcome {
    Selected(SaveDialogSelection),
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenFilesFilter {
    VideoMp4Mkv,
    AllFiles,
}

/// Parses Win32 `GetOpenFileNameW` (`OFN_ALLOWMULTISELECT | OFN_EXPLORER`) UTF-16 buffer:
/// - Single selection: `["C:\\dir\\file.mp4"]` -> `[PathBuf("C:\\dir\\file.mp4")]`
/// - Multi-selection:  `["C:\\dir", "a.mp4", "b.mkv"]` -> `["C:\\dir\\a.mp4", "C:\\dir\\b.mkv"]`
pub fn parse_win32_multi_select_buffer(buf: &[u16]) -> Vec<PathBuf> {
    let mut parts = Vec::new();
    let mut start = 0;

    while start < buf.len() {
        let len = buf[start..].iter().position(|&c| c == 0).unwrap_or(buf.len() - start);
        if len == 0 {
            break;
        }
        parts.push(String::from_utf16_lossy(&buf[start..start + len]));
        start += len + 1;
    }

    match parts.len() {
        0 => Vec::new(),
        1 => vec![PathBuf::from(&parts[0])],
        _ => {
            let dir = Path::new(&parts[0]);
            parts[1..].iter().map(|name| dir.join(name)).collect()
        }
    }
}

/// Parses newline-delimited paths emitted by Linux GUI dialogs (`zenity --separator=\n`,
/// `yad --separator=\n`, or `kdialog --separate-output`).
pub fn parse_linux_multiline_paths(raw: &str) -> Vec<PathBuf> {
    raw.lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .collect()
}

/// Opens the native OS "Open File" dialog (`GetOpenFileNameW` on Windows,
/// `zenity` / `kdialog` / `yad` on Linux desktops)
/// so the user can browse folders and select one or multiple `.mp4`/`.mkv` (or batch) files at once.
pub fn open_native_open_files_dialog(
    title: &str,
    filter: OpenFilesFilter,
    initial_dir: Option<&Path>,
) -> anyhow::Result<Option<Vec<PathBuf>>> {
    #[cfg(windows)]
    {
        let title = title.to_string();
        let init_dir = initial_dir.map(|p| p.to_path_buf());
        let handle = std::thread::spawn(move || {
            open_windows_open_files_dialog(&title, filter, init_dir.as_deref())
        });
        handle
            .join()
            .map_err(|_| anyhow::anyhow!("Thread dialog Open File Windows berhenti tak terduga"))?
    }

    #[cfg(all(unix, not(target_os = "macos")))]
    {
        open_linux_open_files_dialog(title, filter, initial_dir)
    }

    #[cfg(not(any(windows, all(unix, not(target_os = "macos")))))]
    {
        let _ = (title, filter, initial_dir);
        anyhow::bail!("Dialog Open File OS tidak tersedia di sistem ini; gunakan drag/path langsung.")
    }
}

/// Opens the native OS folder picker (`IFileOpenDialog` on Windows, `zenity` / `kdialog` / `yad` on Linux),
/// optionally allowing multi-select so users can select multiple folders
/// such as `..._Mp4` and `..._Mkv` in a single dialog.
pub fn open_native_folders_dialog(
    title: &str,
    multi_select: bool,
    initial_dir: Option<&Path>,
) -> anyhow::Result<Option<Vec<PathBuf>>> {
    #[cfg(windows)]
    {
        let title = title.to_string();
        let init_dir = initial_dir.map(|p| p.to_path_buf());
        let handle = std::thread::spawn(move || {
            open_windows_folders_dialog(&title, multi_select, init_dir.as_deref())
        });
        handle
            .join()
            .map_err(|_| anyhow::anyhow!("Thread dialog Folder Windows berhenti tak terduga"))?
    }

    #[cfg(all(unix, not(target_os = "macos")))]
    {
        open_linux_folders_dialog(title, multi_select, initial_dir)
    }

    #[cfg(not(any(windows, all(unix, not(target_os = "macos")))))]
    {
        let _ = (title, multi_select, initial_dir);
        anyhow::bail!("Dialog Browse Folder OS tidak tersedia di sistem ini; silakan drag/ketik path folder.")
    }
}

/// Opens the native OS "Save As" dialog (`GetSaveFileNameW` on Windows, `zenity`/`kdialog`/`yad` on Linux)
/// so the user can pick any folder and filename for `.json` output.
pub fn open_native_save_dialog(
    title: &str,
    default_file_stem: &str,
    initial_dir: Option<&Path>,
) -> anyhow::Result<SaveDialogOutcome> {
    #[cfg(windows)]
    {
        let title = title.to_string();
        let default_stem = default_file_stem.to_string();
        let init_dir = initial_dir.map(|p| p.to_path_buf());

        let handle = std::thread::spawn(move || open_windows_save_dialog(&title, &default_stem, init_dir.as_deref()));
        handle
            .join()
            .map_err(|_| anyhow::anyhow!("Thread dialog penyimpanan Windows berhenti tak terduga"))?
    }

    #[cfg(all(unix, not(target_os = "macos")))]
    {
        open_linux_save_dialog(title, default_file_stem, initial_dir)
    }

    #[cfg(not(any(windows, all(unix, not(target_os = "macos")))))]
    {
        let _ = (title, default_file_stem, initial_dir);
        anyhow::bail!("Dialog Save As OS tidak tersedia di sistem ini; silakan masukkan path manual.")
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LinuxDialogTool {
    Zenity,
    Kdialog,
    Yad,
}

#[cfg(all(unix, not(target_os = "macos")))]
fn binary_exists_in_path(name: &str) -> bool {
    let Some(paths) = std::env::var_os("PATH") else {
        return false;
    };
    std::env::split_paths(&paths).any(|dir| dir.join(name).is_file())
}

#[cfg(all(unix, not(target_os = "macos")))]
fn detect_linux_dialog_tool() -> anyhow::Result<LinuxDialogTool> {
    if std::env::var_os("DISPLAY").is_none() && std::env::var_os("WAYLAND_DISPLAY").is_none() {
        anyhow::bail!("Sesi desktop GUI Linux (X11/Wayland) tidak terdeteksi; gunakan drag/ketik path manual.");
    }
    let desktop = std::env::var("XDG_CURRENT_DESKTOP")
        .unwrap_or_default()
        .to_ascii_lowercase();
    let order = if desktop.contains("kde") || desktop.contains("plasma") {
        [LinuxDialogTool::Kdialog, LinuxDialogTool::Zenity, LinuxDialogTool::Yad]
    } else {
        [LinuxDialogTool::Zenity, LinuxDialogTool::Kdialog, LinuxDialogTool::Yad]
    };
    for tool in order {
        let bin = match tool {
            LinuxDialogTool::Zenity => "zenity",
            LinuxDialogTool::Kdialog => "kdialog",
            LinuxDialogTool::Yad => "yad",
        };
        if binary_exists_in_path(bin) {
            return Ok(tool);
        }
    }
    anyhow::bail!(
        "Tool dialog GUI (`zenity` / `kdialog` / `yad`) tidak terpasang; silakan install `zenity` atau ketik/drag path manual."
    )
}

#[cfg(all(unix, not(target_os = "macos")))]
fn run_linux_dialog_cmd(cmd: &mut std::process::Command) -> anyhow::Result<Option<String>> {
    use std::process::Stdio;
    let output = cmd.stderr(Stdio::null()).output()?;
    if output.status.success() {
        let stdout = String::from_utf8_lossy(&output.stdout).to_string();
        if stdout.trim().is_empty() {
            return Ok(None);
        }
        return Ok(Some(stdout));
    }
    // Exit status 1 / 5 from zenity/kdialog/yad represents Cancel/Esc/Close
    if matches!(output.status.code(), Some(1) | Some(5)) {
        return Ok(None);
    }
    anyhow::bail!("Dialog GUI Linux gagal (status {:?})", output.status.code())
}

#[cfg(all(unix, not(target_os = "macos")))]
fn linux_initial_dir_arg(dir: Option<&Path>, trailing_slash: bool) -> Option<String> {
    let d = dir.filter(|p| p.is_dir())?;
    let mut s = d.to_string_lossy().to_string();
    if trailing_slash && !s.ends_with('/') {
        s.push('/');
    }
    Some(s)
}

#[cfg(all(unix, not(target_os = "macos")))]
fn open_linux_open_files_dialog(
    title: &str,
    filter: OpenFilesFilter,
    initial_dir: Option<&Path>,
) -> anyhow::Result<Option<Vec<PathBuf>>> {
    let tool = detect_linux_dialog_tool()?;
    let mut cmd = match tool {
        LinuxDialogTool::Zenity => {
            let mut c = std::process::Command::new("zenity");
            c.args(["--file-selection", "--multiple", "--separator=\n", "--title", title]);
            if filter == OpenFilesFilter::VideoMp4Mkv {
                c.arg("--file-filter=Video Files (*.mp4 *.mkv) | *.mp4 *.mkv *.MP4 *.MKV");
                c.arg("--file-filter=Semua File | *");
            }
            if let Some(dir_arg) = linux_initial_dir_arg(initial_dir, true) {
                c.arg(format!("--filename={}", dir_arg));
            }
            c
        }
        LinuxDialogTool::Yad => {
            let mut c = std::process::Command::new("yad");
            c.args(["--file", "--multiple", "--separator=\n", "--title", title]);
            if filter == OpenFilesFilter::VideoMp4Mkv {
                c.arg("--file-filter=Video Files (*.mp4 *.mkv) | *.mp4 *.mkv *.MP4 *.MKV");
                c.arg("--file-filter=Semua File | *");
            }
            if let Some(dir_arg) = linux_initial_dir_arg(initial_dir, true) {
                c.arg(format!("--filename={}", dir_arg));
            }
            c
        }
        LinuxDialogTool::Kdialog => {
            let mut c = std::process::Command::new("kdialog");
            let start = linux_initial_dir_arg(initial_dir, false).unwrap_or_else(|| ".".to_string());
            let kfilter = match filter {
                OpenFilesFilter::VideoMp4Mkv => "*.mp4 *.mkv|Video Files (*.mp4, *.mkv)",
                OpenFilesFilter::AllFiles => "*|Semua File",
            };
            c.args([
                "--getopenfilename",
                &start,
                kfilter,
                "--multiple",
                "--separate-output",
                "--title",
                title,
            ]);
            c
        }
    };

    let Some(stdout) = run_linux_dialog_cmd(&mut cmd)? else {
        return Ok(None);
    };
    let paths = parse_linux_multiline_paths(&stdout);
    if paths.is_empty() {
        Ok(None)
    } else {
        Ok(Some(paths))
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
fn open_linux_folders_dialog(
    title: &str,
    multi_select: bool,
    initial_dir: Option<&Path>,
) -> anyhow::Result<Option<Vec<PathBuf>>> {
    let tool = detect_linux_dialog_tool()?;
    let mut cmd = match tool {
        LinuxDialogTool::Zenity => {
            let mut c = std::process::Command::new("zenity");
            c.args(["--file-selection", "--directory", "--separator=\n", "--title", title]);
            if multi_select {
                c.arg("--multiple");
            }
            if let Some(dir_arg) = linux_initial_dir_arg(initial_dir, true) {
                c.arg(format!("--filename={}", dir_arg));
            }
            c
        }
        LinuxDialogTool::Yad => {
            let mut c = std::process::Command::new("yad");
            c.args(["--file", "--directory", "--separator=\n", "--title", title]);
            if multi_select {
                c.arg("--multiple");
            }
            if let Some(dir_arg) = linux_initial_dir_arg(initial_dir, true) {
                c.arg(format!("--filename={}", dir_arg));
            }
            c
        }
        LinuxDialogTool::Kdialog => {
            let mut c = std::process::Command::new("kdialog");
            let start = linux_initial_dir_arg(initial_dir, false).unwrap_or_else(|| ".".to_string());
            c.args(["--getexistingdirectory", &start, "--title", title]);
            c
        }
    };

    let Some(stdout) = run_linux_dialog_cmd(&mut cmd)? else {
        return Ok(None);
    };
    let paths = parse_linux_multiline_paths(&stdout);
    if paths.is_empty() {
        Ok(None)
    } else {
        Ok(Some(paths))
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
fn open_linux_save_dialog(
    title: &str,
    default_file_stem: &str,
    initial_dir: Option<&Path>,
) -> anyhow::Result<SaveDialogOutcome> {
    let tool = detect_linux_dialog_tool()?;
    let default_name = format!("{}.json", default_file_stem);
    let suggested_path = match initial_dir.filter(|p| p.is_dir()) {
        Some(dir) => dir.join(&default_name),
        None => PathBuf::from(&default_name),
    };
    let suggested_str = suggested_path.to_string_lossy().to_string();

    let mut cmd = match tool {
        LinuxDialogTool::Zenity => {
            let mut c = std::process::Command::new("zenity");
            c.args([
                "--file-selection",
                "--save",
                "--confirm-overwrite",
                "--title",
                title,
                "--file-filter=JSON Manifest (*.json) | *.json",
            ]);
            c.arg(format!("--filename={}", suggested_str));
            c
        }
        LinuxDialogTool::Yad => {
            let mut c = std::process::Command::new("yad");
            c.args([
                "--file",
                "--save",
                "--confirm-overwrite",
                "--title",
                title,
                "--file-filter=JSON Manifest (*.json) | *.json",
            ]);
            c.arg(format!("--filename={}", suggested_str));
            c
        }
        LinuxDialogTool::Kdialog => {
            let mut c = std::process::Command::new("kdialog");
            c.args([
                "--getsavefilename",
                &suggested_str,
                "application/json|JSON Manifest (*.json)",
                "--title",
                title,
            ]);
            c
        }
    };

    let Some(stdout) = run_linux_dialog_cmd(&mut cmd)? else {
        return Ok(SaveDialogOutcome::Cancelled);
    };
    let chosen_raw = stdout.lines().next().map(str::trim).unwrap_or("");
    if chosen_raw.is_empty() {
        return Ok(SaveDialogOutcome::Cancelled);
    }
    let mut path = PathBuf::from(chosen_raw);
    if path.extension().is_none() {
        path.set_extension("json");
    }
    Ok(SaveDialogOutcome::Selected(SaveDialogSelection {
        path,
        filter_index: 1,
    }))
}

#[cfg(windows)]
struct StaComGuard(bool);

#[cfg(windows)]
impl Drop for StaComGuard {
    fn drop(&mut self) {
        if self.0 {
            unsafe { windows_sys::Win32::System::Com::CoUninitialize() };
        }
    }
}

#[cfg(windows)]
fn acquire_sta_com() -> StaComGuard {
    use windows_sys::Win32::Foundation::{S_FALSE, S_OK};
    use windows_sys::Win32::System::Com::{COINIT_APARTMENTTHREADED, CoInitializeEx};
    let hr = unsafe { CoInitializeEx(std::ptr::null(), COINIT_APARTMENTTHREADED as u32) };
    StaComGuard(hr == S_OK || hr == S_FALSE)
}

#[cfg(windows)]
fn open_windows_open_files_dialog(
    title: &str,
    filter: OpenFilesFilter,
    initial_dir: Option<&Path>,
) -> anyhow::Result<Option<Vec<PathBuf>>> {
    use windows_sys::Win32::System::Console::GetConsoleWindow;
    use windows_sys::Win32::UI::Controls::Dialogs::{
        CommDlgExtendedError, GetOpenFileNameW, OFN_ALLOWMULTISELECT, OFN_EXPLORER,
        OFN_FILEMUSTEXIST, OFN_NOCHANGEDIR, OFN_PATHMUSTEXIST, OPENFILENAMEW,
    };

    let _com_guard = acquire_sta_com();

    let filter_str = match filter {
        OpenFilesFilter::VideoMp4Mkv => {
            "Video Files (*.mp4;*.mkv)\0*.mp4;*.mkv\0MP4 Video (*.mp4)\0*.mp4\0MKV Video (*.mkv)\0*.mkv\0Semua File (*.*)\0*.*\0\0"
        }
        OpenFilesFilter::AllFiles => "Semua File (*.*)\0*.*\0\0",
    };
    let filter_w: Vec<u16> = filter_str.encode_utf16().collect();
    let mut file_buf = vec![0u16; 65536];
    let title_w: Vec<u16> = title.encode_utf16().chain(Some(0)).collect();
    let initial_dir_w: Option<Vec<u16>> = initial_dir
        .filter(|p| p.exists())
        .map(|p| p.to_string_lossy().encode_utf16().chain(Some(0)).collect());

    let mut ofn: OPENFILENAMEW = unsafe { std::mem::zeroed() };
    ofn.lStructSize = std::mem::size_of::<OPENFILENAMEW>() as u32;
    ofn.hwndOwner = unsafe { GetConsoleWindow() };
    ofn.lpstrFilter = filter_w.as_ptr();
    ofn.nFilterIndex = 1;
    ofn.lpstrFile = file_buf.as_mut_ptr();
    ofn.nMaxFile = file_buf.len() as u32;
    ofn.lpstrInitialDir = initial_dir_w
        .as_ref()
        .map(|v| v.as_ptr())
        .unwrap_or(std::ptr::null());
    ofn.lpstrTitle = title_w.as_ptr();
    ofn.Flags = OFN_EXPLORER
        | OFN_ALLOWMULTISELECT
        | OFN_FILEMUSTEXIST
        | OFN_PATHMUSTEXIST
        | OFN_NOCHANGEDIR;

    let ok = unsafe { GetOpenFileNameW(&mut ofn) };
    if ok != 0 {
        return Ok(Some(parse_win32_multi_select_buffer(&file_buf)));
    }

    let err_code = unsafe { CommDlgExtendedError() };
    if err_code == 0 {
        Ok(None)
    } else {
        anyhow::bail!("Dialog Open File Windows gagal (kode error: 0x{:X})", err_code)
    }
}

#[cfg(windows)]
fn open_windows_save_dialog(
    title: &str,
    default_file_stem: &str,
    initial_dir: Option<&Path>,
) -> anyhow::Result<SaveDialogOutcome> {
    use std::ffi::OsString;
    use std::os::windows::ffi::OsStringExt;
    use windows_sys::Win32::System::Console::GetConsoleWindow;
    use windows_sys::Win32::UI::Controls::Dialogs::{
        CommDlgExtendedError, GetSaveFileNameW, OFN_EXPLORER, OFN_NOCHANGEDIR,
        OFN_OVERWRITEPROMPT, OFN_PATHMUSTEXIST, OPENFILENAMEW,
    };

    let _com_guard = acquire_sta_com();

    let filter_w: Vec<u16> = "JSON Manifest (*.json)\0*.json\0\0"
        .encode_utf16()
        .collect();

    let mut file_buf = vec![0u16; 4096];
    let default_w: Vec<u16> = default_file_stem.encode_utf16().collect();
    let copy_len = default_w.len().min(file_buf.len() - 1);
    file_buf[..copy_len].copy_from_slice(&default_w[..copy_len]);

    let title_w: Vec<u16> = title.encode_utf16().chain(Some(0)).collect();
    let def_ext_w: Vec<u16> = "json".encode_utf16().chain(Some(0)).collect();
    let initial_dir_w: Option<Vec<u16>> = initial_dir
        .filter(|p| p.exists())
        .map(|p| p.to_string_lossy().encode_utf16().chain(Some(0)).collect());

    let mut ofn: OPENFILENAMEW = unsafe { std::mem::zeroed() };
    ofn.lStructSize = std::mem::size_of::<OPENFILENAMEW>() as u32;
    ofn.hwndOwner = unsafe { GetConsoleWindow() };
    ofn.lpstrFilter = filter_w.as_ptr();
    ofn.nFilterIndex = 1;
    ofn.lpstrFile = file_buf.as_mut_ptr();
    ofn.nMaxFile = file_buf.len() as u32;
    ofn.lpstrInitialDir = initial_dir_w
        .as_ref()
        .map(|v| v.as_ptr())
        .unwrap_or(std::ptr::null());
    ofn.lpstrTitle = title_w.as_ptr();
    ofn.Flags = OFN_EXPLORER | OFN_PATHMUSTEXIST | OFN_OVERWRITEPROMPT | OFN_NOCHANGEDIR;
    ofn.lpstrDefExt = def_ext_w.as_ptr();

    let ok = unsafe { GetSaveFileNameW(&mut ofn) };
    if ok != 0 {
        let nul_pos = file_buf.iter().position(|&c| c == 0).unwrap_or(file_buf.len());
        let selected = OsString::from_wide(&file_buf[..nul_pos]);
        return Ok(SaveDialogOutcome::Selected(SaveDialogSelection {
            path: PathBuf::from(selected),
            filter_index: ofn.nFilterIndex,
        }));
    }

    let err_code = unsafe { CommDlgExtendedError() };
    if err_code == 0 {
        Ok(SaveDialogOutcome::Cancelled)
    } else {
        anyhow::bail!("Dialog Save As Windows gagal (kode error: 0x{:X})", err_code)
    }
}

#[cfg(windows)]
fn open_windows_folders_dialog(
    title: &str,
    multi_select: bool,
    initial_dir: Option<&Path>,
) -> anyhow::Result<Option<Vec<PathBuf>>> {
    use core::ffi::c_void;
    use std::ffi::OsString;
    use std::os::windows::ffi::OsStringExt;
    use windows_sys::Win32::Foundation::HWND;
    use windows_sys::Win32::System::Com::{
        CLSCTX_INPROC_SERVER, CoCreateInstance, CoTaskMemFree,
    };
    use windows_sys::Win32::System::Console::GetConsoleWindow;
    use windows_sys::Win32::UI::Shell::{
        FOS_ALLOWMULTISELECT, FOS_FORCEFILESYSTEM, FOS_NOCHANGEDIR, FOS_PICKFOLDERS,
        FileOpenDialog, SIGDN_FILESYSPATH, SHCreateItemFromParsingName,
    };
    use windows_sys::core::{GUID, HRESULT, PCWSTR, PWSTR};

    #[repr(C)]
    struct ComObject {
        vtable: *const *const c_void,
    }
    struct ComPtr(*mut ComObject);
    impl Drop for ComPtr {
        fn drop(&mut self) {
            if !self.0.is_null() {
                unsafe {
                    let release: extern "system" fn(*mut ComObject) -> u32 =
                        std::mem::transmute(*(*self.0).vtable.add(2));
                    release(self.0);
                }
            }
        }
    }

    unsafe fn shell_item_path(item: *mut ComObject) -> anyhow::Result<PathBuf> {
        let mut psz: PWSTR = std::ptr::null_mut();
        let get_display_name: extern "system" fn(*mut ComObject, i32, *mut PWSTR) -> HRESULT =
            unsafe { std::mem::transmute(*(*item).vtable.add(5)) };
        let hr = get_display_name(item, SIGDN_FILESYSPATH, &mut psz);
        if hr < 0 || psz.is_null() {
            anyhow::bail!("Gagal membaca path folder terpilih (HRESULT 0x{:08X})", hr as u32);
        }
        let mut len = 0usize;
        unsafe {
            while *psz.add(len) != 0 {
                len += 1;
            }
        }
        let slice = unsafe { std::slice::from_raw_parts(psz, len) };
        let path = PathBuf::from(OsString::from_wide(slice));
        unsafe { CoTaskMemFree(psz as *const c_void) };
        Ok(path)
    }

    let _com_guard = acquire_sta_com();

    const IID_FILE_OPEN_DIALOG: GUID = GUID::from_u128(0xd57c7288_d4ad_4768_be02_9d969532d960);
    const IID_SHELL_ITEM: GUID = GUID::from_u128(0x43826d1e_e718_42ee_bc55_a1e261c37bfe);
    const HRESULT_ERROR_CANCELLED: i32 = -2147023673i32; // 0x800704C7

    let mut dlg_raw: *mut c_void = std::ptr::null_mut();
    let hr = unsafe {
        CoCreateInstance(
            &FileOpenDialog,
            std::ptr::null_mut(),
            CLSCTX_INPROC_SERVER,
            &IID_FILE_OPEN_DIALOG,
            &mut dlg_raw,
        )
    };
    if hr < 0 || dlg_raw.is_null() {
        anyhow::bail!("Gagal membuka FileOpenDialog Windows (HRESULT 0x{:08X})", hr as u32);
    }
    let dlg = ComPtr(dlg_raw as *mut ComObject);

    unsafe {
        let get_options: extern "system" fn(*mut ComObject, *mut u32) -> HRESULT =
            std::mem::transmute(*(*dlg.0).vtable.add(10));
        let set_options: extern "system" fn(*mut ComObject, u32) -> HRESULT =
            std::mem::transmute(*(*dlg.0).vtable.add(9));
        let mut opts: u32 = 0;
        let _ = get_options(dlg.0, &mut opts);
        let mut new_opts = opts | FOS_PICKFOLDERS | FOS_FORCEFILESYSTEM | FOS_NOCHANGEDIR;
        if multi_select {
            new_opts |= FOS_ALLOWMULTISELECT;
        }
        let hr_opt = set_options(dlg.0, new_opts);
        if hr_opt < 0 {
            anyhow::bail!("Gagal mengatur opsi dialog folder (0x{:08X})", hr_opt as u32);
        }

        let title_w: Vec<u16> = title.encode_utf16().chain(Some(0)).collect();
        let set_title: extern "system" fn(*mut ComObject, PCWSTR) -> HRESULT =
            std::mem::transmute(*(*dlg.0).vtable.add(17));
        let _ = set_title(dlg.0, title_w.as_ptr());

        if let Some(dir) = initial_dir.filter(|p| p.exists()) {
            let dir_w: Vec<u16> = dir.to_string_lossy().encode_utf16().chain(Some(0)).collect();
            let mut item_raw: *mut c_void = std::ptr::null_mut();
            let hr_item = SHCreateItemFromParsingName(
                dir_w.as_ptr(),
                std::ptr::null_mut(),
                &IID_SHELL_ITEM,
                &mut item_raw,
            );
            if hr_item >= 0 && !item_raw.is_null() {
                let folder_item = ComPtr(item_raw as *mut ComObject);
                let set_folder: extern "system" fn(*mut ComObject, *mut ComObject) -> HRESULT =
                    std::mem::transmute(*(*dlg.0).vtable.add(12));
                let _ = set_folder(dlg.0, folder_item.0);
            }
        }

        let show: extern "system" fn(*mut ComObject, HWND) -> HRESULT =
            std::mem::transmute(*(*dlg.0).vtable.add(3));
        let hr_show = show(dlg.0, GetConsoleWindow());
        if hr_show == HRESULT_ERROR_CANCELLED {
            return Ok(None);
        }
        if hr_show < 0 {
            anyhow::bail!("Dialog Browse Folder gagal (HRESULT 0x{:08X})", hr_show as u32);
        }

        if multi_select {
            let mut arr_raw: *mut ComObject = std::ptr::null_mut();
            let get_results: extern "system" fn(*mut ComObject, *mut *mut ComObject) -> HRESULT =
                std::mem::transmute(*(*dlg.0).vtable.add(27));
            let hr_res = get_results(dlg.0, &mut arr_raw);
            if hr_res < 0 || arr_raw.is_null() {
                anyhow::bail!("Gagal membaca hasil folder terpilih (0x{:08X})", hr_res as u32);
            }
            let arr = ComPtr(arr_raw);
            let get_count: extern "system" fn(*mut ComObject, *mut u32) -> HRESULT =
                std::mem::transmute(*(*arr.0).vtable.add(7));
            let get_item_at: extern "system" fn(*mut ComObject, u32, *mut *mut ComObject) -> HRESULT =
                std::mem::transmute(*(*arr.0).vtable.add(8));

            let mut count: u32 = 0;
            let _ = get_count(arr.0, &mut count);
            let mut out = Vec::with_capacity(count as usize);
            for i in 0..count {
                let mut item_raw: *mut ComObject = std::ptr::null_mut();
                if get_item_at(arr.0, i, &mut item_raw) >= 0 && !item_raw.is_null() {
                    let item = ComPtr(item_raw);
                    out.push(shell_item_path(item.0)?);
                }
            }
            Ok(Some(out))
        } else {
            let mut item_raw: *mut ComObject = std::ptr::null_mut();
            let get_result: extern "system" fn(*mut ComObject, *mut *mut ComObject) -> HRESULT =
                std::mem::transmute(*(*dlg.0).vtable.add(20));
            let hr_res = get_result(dlg.0, &mut item_raw);
            if hr_res < 0 || item_raw.is_null() {
                anyhow::bail!("Gagal membaca folder terpilih (0x{:08X})", hr_res as u32);
            }
            let item = ComPtr(item_raw);
            Ok(Some(vec![shell_item_path(item.0)?]))
        }
    }
}
