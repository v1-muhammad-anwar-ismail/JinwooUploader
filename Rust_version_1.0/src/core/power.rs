/// Prevents the OS (Windows / Linux systemd) from entering sleep / standby while long (multi-hour) uploads are active.
pub struct SleepGuard {
    #[cfg(target_os = "linux")]
    inhibit_child: Option<std::process::Child>,
    #[cfg(not(target_os = "linux"))]
    _private: (),
}

impl SleepGuard {
    pub fn acquire() -> Self {
        #[cfg(windows)]
        {
            use windows_sys::Win32::System::Power::{
                ES_CONTINUOUS, ES_SYSTEM_REQUIRED, SetThreadExecutionState,
            };
            unsafe {
                SetThreadExecutionState(ES_CONTINUOUS | ES_SYSTEM_REQUIRED);
            }
            Self { _private: () }
        }
        #[cfg(target_os = "linux")]
        {
            use std::process::{Command, Stdio};
            let child = Command::new("systemd-inhibit")
                .args([
                    "--what=idle:sleep",
                    "--who=JinwooUploader",
                    "--why=Mengunggah video ke cloud",
                    "--mode=block",
                    "cat",
                ])
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .ok();
            Self {
                inhibit_child: child,
            }
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        {
            Self { _private: () }
        }
    }

    pub fn clear_sleep_block() {
        #[cfg(windows)]
        {
            use windows_sys::Win32::System::Power::{ES_CONTINUOUS, SetThreadExecutionState};
            unsafe {
                SetThreadExecutionState(ES_CONTINUOUS);
            }
        }
    }
}

impl Drop for SleepGuard {
    fn drop(&mut self) {
        Self::clear_sleep_block();
        #[cfg(target_os = "linux")]
        if let Some(ref mut child) = self.inhibit_child {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Post-queue actions shown in the pre-upload "When Done" selector (modeled after HandBrake).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WhenDoneAction {
    #[default]
    DoNothing,
    Shutdown,
    Sleep,
    Hibernate,
    LockSystem,
    LogOff,
    QuitApp,
}

impl WhenDoneAction {
    pub const ALL: [WhenDoneAction; 7] = [
        Self::DoNothing,
        Self::Shutdown,
        Self::Sleep,
        Self::Hibernate,
        Self::LockSystem,
        Self::LogOff,
        Self::QuitApp,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Self::DoNothing => "Do nothing (Default)",
            Self::Shutdown => "Shutdown",
            Self::Sleep => "Sleep",
            Self::Hibernate => "Hibernate",
            Self::LockSystem => "Lock System",
            Self::LogOff => "Log off",
            Self::QuitApp => "Quit JinwooUploader",
        }
    }

    /// Returns true when the queue should avoid blocking on end-of-queue prompts
    /// so unattended power/session actions (e.g. Shutdown while asleep) execute reliably.
    pub fn skips_blocking_end_prompt(self) -> bool {
        !matches!(self, Self::DoNothing)
    }

    /// Maps shell-executed post-upload actions to their OS binary & arguments.
    /// On Windows, `Sleep` uses the direct Win32 `SetSuspendState(0, 0, 0)` API so Windows sleeps
    /// instead of hibernating when Fast Startup / `hiberfil.sys` is enabled.
    /// On Linux, all power/session actions map to standard `systemctl` / `loginctl` commands.
    pub fn command_spec(self) -> Option<(&'static str, &'static [&'static str])> {
        #[cfg(windows)]
        {
            match self {
                Self::Shutdown => Some(("shutdown", &["/s", "/t", "30"])),
                Self::Hibernate => Some(("shutdown", &["/h"])),
                Self::LockSystem => Some(("rundll32.exe", &["user32.dll,LockWorkStation"])),
                Self::LogOff => Some(("shutdown", &["/l"])),
                Self::DoNothing | Self::Sleep | Self::QuitApp => None,
            }
        }
        #[cfg(target_os = "linux")]
        {
            match self {
                Self::Shutdown => Some(("systemctl", &["poweroff"])),
                Self::Sleep => Some(("systemctl", &["suspend"])),
                Self::Hibernate => Some(("systemctl", &["hibernate"])),
                Self::LockSystem => Some(("loginctl", &["lock-session"])),
                Self::LogOff => Some(("loginctl", &["terminate-session", "self"])),
                Self::DoNothing | Self::QuitApp => None,
            }
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        {
            let _ = self;
            None
        }
    }
}

/// Executes the chosen post-upload action cleanly. Returns `Ok(true)` if the caller should quit the CLI.
pub fn execute_when_done(action: WhenDoneAction) -> anyhow::Result<bool> {
    use console::style;

    match action {
        WhenDoneAction::DoNothing => Ok(false),
        WhenDoneAction::QuitApp => {
            println!(
                "\n{}",
                style("=== WHEN DONE: Quit JinwooUploader ===").cyan().bold()
            );
            println!("  {} Menutup JinwooUploader sesuai pilihan When Done...", style("•").cyan());
            Ok(true)
        }
        WhenDoneAction::Sleep => {
            println!("\n{}", style("=== WHEN DONE: Sleep PC ===").cyan().bold());
            SleepGuard::clear_sleep_block();
            #[cfg(windows)]
            {
                use windows_sys::Win32::System::Power::SetSuspendState;
                println!("  {} Menjalankan Windows Sleep...", style("•").cyan());
                let ok = unsafe { SetSuspendState(0, 0, 0) };
                if ok == 0 {
                    anyhow::bail!("Gagal mengeksekusi Windows Sleep (SetSuspendState mengembalikan 0)");
                }
            }
            #[cfg(target_os = "linux")]
            {
                println!("  {} Menjalankan Linux Suspend (`systemctl suspend`)...", style("•").cyan());
                let status = std::process::Command::new("systemctl").arg("suspend").status()?;
                if !status.success() {
                    anyhow::bail!("Perintah `systemctl suspend` gagal dengan status {:?}", status.code());
                }
            }
            #[cfg(not(any(windows, target_os = "linux")))]
            {
                println!("  {} Sleep hanya didukung otomatis di Windows/Linux.", style("⚠").yellow());
            }
            Ok(false)
        }
        WhenDoneAction::Shutdown
        | WhenDoneAction::Hibernate
        | WhenDoneAction::LockSystem
        | WhenDoneAction::LogOff => {
            println!(
                "\n{}",
                style(format!("=== WHEN DONE: {} ===", action.label())).cyan().bold()
            );
            SleepGuard::clear_sleep_block();
            match action {
                WhenDoneAction::Shutdown => println!(
                    "  {} Mengeksekusi Shutdown {}...",
                    style("•").cyan(),
                    if cfg!(windows) {
                        "Windows dalam 30 detik (jalankan `shutdown /a` untuk membatalkan)"
                    } else {
                        "sistem Linux sekarang"
                    }
                ),
                WhenDoneAction::Hibernate => {
                    println!("  {} Mengeksekusi Hibernate...", style("•").cyan())
                }
                WhenDoneAction::LockSystem => {
                    println!("  {} Mengunci layar (Lock System)...", style("•").cyan())
                }
                WhenDoneAction::LogOff => {
                    println!("  {} Mengeksekusi Log off sesi...", style("•").cyan())
                }
                _ => {}
            }

            #[cfg(windows)]
            if let Some((prog, args)) = action.command_spec() {
                let status = std::process::Command::new(prog).args(args).status()?;
                if !status.success() {
                    anyhow::bail!(
                        "Perintah When Done (`{} {}`) gagal dengan status {:?}",
                        prog,
                        args.join(" "),
                        status.code()
                    );
                }
            }
            #[cfg(target_os = "linux")]
            {
                if matches!(action, WhenDoneAction::LogOff) {
                    let sid = std::env::var("XDG_SESSION_ID")
                        .ok()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| "self".to_string());
                    let status = std::process::Command::new("loginctl")
                        .args(["terminate-session", &sid])
                        .status()?;
                    if !status.success() {
                        anyhow::bail!(
                            "Perintah When Done (`loginctl terminate-session {}`) gagal dengan status {:?}",
                            sid,
                            status.code()
                        );
                    }
                } else if let Some((prog, args)) = action.command_spec() {
                    let status = std::process::Command::new(prog).args(args).status()?;
                    if !status.success() {
                        anyhow::bail!(
                            "Perintah When Done (`{} {}`) gagal dengan status {:?}",
                            prog,
                            args.join(" "),
                            status.code()
                        );
                    }
                }
            }
            #[cfg(not(any(windows, target_os = "linux")))]
            {
                println!(
                    "  {} Aksi '{}' hanya tersedia otomatis di Windows/Linux.",
                    style("⚠").yellow(),
                    action.label()
                );
            }
            Ok(false)
        }
    }
}
