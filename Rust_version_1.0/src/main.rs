use console::style;
use dialoguer::{Input, Select};
use jinwoo_uploader::config::{AppConfig, CONFIG_FILE, WebSessionField};
use jinwoo_uploader::core::dialog::{
    OpenFilesFilter, SaveDialogOutcome, open_native_folders_dialog, open_native_open_files_dialog,
    open_native_save_dialog,
};
use jinwoo_uploader::core::http::HttpClients;
use jinwoo_uploader::core::power::{WhenDoneAction, execute_when_done};
use jinwoo_uploader::history::{HISTORY_FILE, load_history};
use jinwoo_uploader::manifest::EpisodeManifest;
use jinwoo_uploader::orchestrator::{
    DriveCopyProvider, PendingDriveCopyItem, WorkflowExecutionResult, batch_job_label,
    convert_pending_drive_copies_for_manifest, episode_job_label, expand_dragged_any_files,
    expand_dragged_video_inputs, expand_folder_any_inputs, expand_folder_video_inputs,
    pair_batch_files, pair_episode_files, preflight_before_auto_queue, print_batch_banner,
    print_episode_banner, print_mux_quota_summary, prompt_and_save_web_session_cookie,
    resolve_mux_dashboard_reuse_plan_cli, run_batch_group_workflow_interactive_with_reuse,
    run_episode_workflow_interactive_with_reuse,
};
use jinwoo_uploader::parser::format_human_size;
use std::path::{Path, PathBuf};

enum ExecutionMode {
    AutoSaveDir(PathBuf),
    ManualDialog,
}

struct PendingSavedRecord {
    manifest: EpisodeManifest,
    pending: Vec<PendingDriveCopyItem>,
    saved_targets: Vec<(PathBuf, u32)>,
}

#[tokio::main]
async fn main() {
    if let Err(e) = run_cli().await {
        eprintln!("{} {}", style("❌ Error fatal:").red().bold(), e);
        std::process::exit(1);
    }
}

async fn run_cli() -> anyhow::Result<()> {
    if std::env::args().any(|a| a == "--verify-sessions") {
        let mut cfg = AppConfig::load_default()?;
        let clients = HttpClients::new(&cfg.upload_settings)?;
        for provider in DriveCopyProvider::ALL {
            let name = provider.display_name();
            if provider.session_field().get(&cfg.web_sessions).is_empty() {
                println!("{} {}: belum dikonfigurasi", style("•").dim(), name);
                continue;
            }
            match provider.verify_and_refresh(&clients, &mut cfg).await {
                Ok(refreshed) => println!(
                    "{} {}: AKTIF{}",
                    style("✓").green().bold(),
                    name,
                    if refreshed { " (token/cookie disegarkan)" } else { "" }
                ),
                Err(e) => println!("{} {}: {}", style("⚠").yellow().bold(), name, e),
            }
        }
        return Ok(());
    }
    if std::env::args().any(|a| a == "--verify-acefile") {
        let mut cfg = AppConfig::load_default()?;
        let clients = HttpClients::new(&cfg.upload_settings)?;
        match jinwoo_uploader::providers::acefile::verify_and_refresh_acefile_session(
            &clients, &mut cfg,
        )
        .await
        {
            Ok(refreshed) => {
                if refreshed {
                    println!(
                        "{}",
                        style(
                            "✓ Sesi Acefile aktif (`ace_csrf` disegarkan otomatis ke config.json)."
                        )
                        .green()
                        .bold()
                    );
                } else {
                    println!("{}", style("✓ Sesi Acefile aktif!").green().bold());
                }
                return Ok(());
            }
            Err(e) => {
                anyhow::bail!("Sesi Acefile tidak valid: {}", e);
            }
        }
    }

    loop {
        println!(
            "\n{}",
            style("==============================================").cyan()
        );
        println!(
            "{}",
            style("   JINWOO UPLOADER v2.0.8  •  RUST EDITION")
                .cyan()
                .bold()
        );
        println!(
            "{}\n",
            style("==============================================").cyan()
        );

        let options = [
            "Upload Episode (Unlimited MKV -> MP4 Otomatis)",
            "Upload Batch Ratusan GB (Google Drive Resumable + Acefile + Ouo.io)",
            "Lihat Histori Upload",
            "Kelola Konfigurasi & API Key",
            "Keluar",
        ];

        let choice = Select::new()
            .with_prompt("Silakan pilih operasi")
            .items(&options)
            .default(0)
            .interact()?;

        let mut cfg = AppConfig::load_default()?;

        let after_action = match choice {
            0 => handle_episode_menu(&mut cfg).await?,
            1 => handle_batch_menu(&mut cfg).await?,
            2 => {
                handle_history_menu().await?;
                WhenDoneAction::DoNothing
            }
            3 => {
                handle_config_menu(&mut cfg)?;
                WhenDoneAction::DoNothing
            }
            _ => {
                println!("{}", style("\nMenutup JINWOO UPLOADER... Goodbye!").cyan());
                break;
            }
        };

        match execute_when_done(after_action) {
            Ok(true) => break,
            Ok(false) => {}
            Err(e) => println!(
                "{} {}",
                style("⚠ Gagal mengeksekusi tindakan When Done:")
                    .yellow()
                    .bold(),
                e
            ),
        }
    }
    Ok(())
}

async fn choose_execution_mode(
    cfg: &mut AppConfig,
    check_gdrive_preflight: bool,
) -> anyhow::Result<ExecutionMode> {
    let modes = [
        "Mode Otomatis (Tinggal tidur - simpan .json otomatis ke folder, tanpa jeda Save As)",
        "Mode Manual (Save As OS (.json) & fallback interaktif per episode/paket)",
    ];
    let sel = Select::new()
        .with_prompt("Pilih mode eksekusi sebelum upload dimulai")
        .items(&modes)
        .default(0)
        .interact()?;

    if sel == 0 {
        let out_dir = prompt_auto_output_directory()?;
        preflight_before_auto_queue(cfg, check_gdrive_preflight).await?;
        Ok(ExecutionMode::AutoSaveDir(out_dir))
    } else {
        print_mux_quota_summary(cfg).await;
        Ok(ExecutionMode::ManualDialog)
    }
}

fn choose_when_done_action() -> anyhow::Result<WhenDoneAction> {
    let labels: Vec<&'static str> = WhenDoneAction::ALL.iter().map(|a| a.label()).collect();
    let sel = Select::new()
        .with_prompt("Tindakan setelah seluruh proses upload selesai (When Done)")
        .items(&labels)
        .default(0)
        .interact()?;
    let chosen = WhenDoneAction::ALL[sel];
    if matches!(chosen, WhenDoneAction::DoNothing) {
        println!(
            "  {} When Done: {}",
            style("✓").green().bold(),
            style(chosen.label()).cyan()
        );
    } else {
        println!(
            "  {} When Done: {} {}",
            style("✓").green().bold(),
            style(chosen.label()).cyan().bold(),
            style("(dieksekusi otomatis setelah seluruh antrean selesai)").dim()
        );
    }
    Ok(chosen)
}

fn prompt_auto_output_directory() -> anyhow::Result<PathBuf> {
    println!(
        "\n{}",
        style("Pilih folder penyimpanan output otomatis (.json):")
            .cyan()
            .bold()
    );
    println!(
        "  {} Ketik {} / {} + Enter  →  Pilih folder lewat File Manager OS",
        style("•").green(),
        style("b").cyan().bold(),
        style("browse").cyan().bold()
    );
    println!(
        "  {} Atau paste/drag path folder langsung (Enter kosong = folder '{}')",
        style("•").green(),
        style("output").cyan()
    );

    loop {
        let raw: String = Input::new()
            .with_prompt("Folder output ('b'=Browse folder OS, Enter='output')")
            .allow_empty(true)
            .interact_text()?;
        let t = raw.trim().trim_matches('"').trim_matches('\'').trim();

        let dir = if t.is_empty() {
            PathBuf::from("output")
        } else if t.eq_ignore_ascii_case("b")
            || t.eq_ignore_ascii_case("browse")
            || t.eq_ignore_ascii_case("f")
            || t.eq_ignore_ascii_case("folder")
        {
            match open_native_folders_dialog("Pilih Folder Output Otomatis (.json)", false, None) {
                Ok(Some(mut dirs)) if !dirs.is_empty() => dirs.remove(0),
                Ok(Some(_)) | Ok(None) => {
                    println!("{}", style("⚠ Pemilihan folder dibatalkan.").yellow());
                    continue;
                }
                Err(e) => {
                    println!("{} {}", style("⚠ Gagal membuka dialog folder:").yellow(), e);
                    continue;
                }
            }
        } else {
            PathBuf::from(t)
        };

        std::fs::create_dir_all(&dir)?;
        println!(
            "{} Output otomatis akan disimpan di: {}",
            style("✓").green().bold(),
            style(dir.display()).green()
        );
        return Ok(dir);
    }
}

async fn handle_episode_menu(cfg: &mut AppConfig) -> anyhow::Result<WhenDoneAction> {
    println!(
        "\n{}",
        style("Masukkan file/folder video (.mp4 / .mkv) tanpa batas:")
            .cyan()
            .bold()
    );
    println!(
        "  {} Drag & drop file, banyak file sekaligus, atau folder ({}, {}, atau folder induk)",
        style("•").green(),
        style("_Mp4").cyan(),
        style("_Mkv").cyan()
    );
    println!(
        "  {} Ketik {} / {} + Enter  →  Pilih banyak file video via File Manager OS",
        style("•").green(),
        style("b").cyan().bold(),
        style("browse").cyan().bold()
    );
    println!(
        "  {} Ketik {} / {} + Enter  →  Pilih 1 atau banyak folder ({} + {} / folder induk)",
        style("•").green(),
        style("f").cyan().bold(),
        style("folder").cyan().bold(),
        style("_Mp4").cyan(),
        style("_Mkv").cyan()
    );
    println!(
        "  {} Tekan Enter kosong / ketik {}  →  Lanjut pilih mode upload ({})",
        style("•").green(),
        style("selesai").cyan().bold(),
        style("MKV -> MP4 otomatis").dim()
    );

    let collected = collect_unlimited_files(
        "Drag/path, 'b'=File, 'f'=Folder",
        OpenFilesFilter::VideoMp4Mkv,
        true,
        expand_dragged_video_inputs,
    )?;
    let mut jobs = pair_episode_files(&collected, true);
    if jobs.is_empty() {
        println!(
            "{}",
            style("⚠ Minimal satu file .mp4 atau .mkv harus dipilih.").yellow()
        );
        return Ok(WhenDoneAction::DoNothing);
    }

    println!(
        "\n{}",
        style(format!(
            "=== ANTRIAN {} EPISODE SIAP DIUPLOAD (MKV -> MP4) ===",
            jobs.len()
        ))
        .cyan()
        .bold()
    );
    for (idx, job) in jobs.iter().enumerate() {
        let mkv_lbl = job
            .mkv_path
            .as_ref()
            .and_then(|p| p.file_name())
            .and_then(|s| s.to_str())
            .unwrap_or("-");
        let mp4_lbl = job
            .mp4_path
            .as_ref()
            .and_then(|p| p.file_name())
            .and_then(|s| s.to_str())
            .unwrap_or("-");
        println!(
            "  {} {} {}  →  {} {}",
            style(format!("[Ep {}]", idx + 1)).cyan().bold(),
            style("MKV:").cyan(),
            mkv_lbl,
            style("MP4:").cyan(),
            mp4_lbl
        );
    }

    let exec_mode = choose_execution_mode(cfg, false).await?;
    let when_done = choose_when_done_action()?;
    let allow_interactive = matches!(exec_mode, ExecutionMode::ManualDialog);
    for job in &mut jobs {
        job.allow_interactive_fallback = allow_interactive;
    }

    let total = jobs.len();
    let mut last_save_dir: Option<PathBuf> = None;
    let mut ok_count = 0usize;
    let mut pending_records: Vec<PendingSavedRecord> = Vec::new();
    let queue_clients = HttpClients::new(&cfg.upload_settings)?;

    for (idx, job) in jobs.into_iter().enumerate() {
        let ep_no = idx + 1;
        let label = episode_job_label(&job, ep_no);
        print_episode_banner(ep_no, total, &label);
        let reuse_plan = resolve_mux_dashboard_reuse_plan_cli(
            &queue_clients,
            cfg,
            job.mkv_path.as_deref(),
            job.mp4_path.as_deref(),
            job.title_override.as_deref(),
        )
        .await;
        if reuse_plan.skip_entire_episode {
            println!(
                "  {} Episode {}/{} ({}) dilewati — tidak ada upload dijalankan.",
                style("⏭").cyan().bold(),
                ep_no,
                total,
                style(&label).cyan()
            );
            continue;
        }
        let outcome = run_episode_workflow_interactive_with_reuse(
            &queue_clients,
            cfg,
            job,
            Path::new(HISTORY_FILE),
            reuse_plan,
        )
        .await;
        if finalize_and_save_item(
            cfg,
            "Episode",
            ep_no,
            total,
            &label,
            outcome,
            &exec_mode,
            &mut last_save_dir,
            &mut pending_records,
        )
        .await?
        {
            ok_count += 1;
        }
    }

    offer_end_of_queue_drive_backfill(cfg, &exec_mode, when_done, &mut pending_records).await?;

    println!(
        "\n{}",
        style(format!(
            "=== ANTRIAN EPISODE SELESAI ({}/{} berhasil) ===",
            ok_count, total
        ))
        .cyan()
        .bold()
    );
    Ok(when_done)
}

async fn handle_batch_menu(cfg: &mut AppConfig) -> anyhow::Result<WhenDoneAction> {
    println!(
        "\n{}",
        style("Masukkan file/folder batch tanpa batas:")
            .cyan()
            .bold()
    );
    println!(
        "  {} Pasangan {} & {} diproses berurutan per paket (MKV -> MP4).",
        style("•").green(),
        style("_Mkv.rar").cyan(),
        style("_Mp4.rar").cyan()
    );
    println!(
        "  {} Ketik {} / {} untuk pilih banyak file, atau {} / {} untuk scan folder OS.",
        style("•").green(),
        style("b").cyan().bold(),
        style("browse").cyan().bold(),
        style("f").cyan().bold(),
        style("folder").cyan().bold()
    );

    let files = collect_unlimited_files(
        "File batch, 'b'=File, 'f'=Folder",
        OpenFilesFilter::AllFiles,
        false,
        expand_dragged_any_files,
    )?;
    let mut jobs = pair_batch_files(&files, true);
    if jobs.is_empty() {
        println!("{}", style("⚠ Tidak ada file batch yang dipilih.").yellow());
        return Ok(WhenDoneAction::DoNothing);
    }

    println!(
        "\n{}",
        style(format!(
            "=== ANTRIAN {} PAKET BATCH SIAP DIUPLOAD (MKV -> MP4) ===",
            jobs.len()
        ))
        .cyan()
        .bold()
    );
    for (idx, job) in jobs.iter().enumerate() {
        let mkv_lbl = job
            .mkv_path
            .as_ref()
            .and_then(|p| p.file_name())
            .and_then(|s| s.to_str())
            .unwrap_or("-");
        let mp4_lbl = job
            .mp4_path
            .as_ref()
            .and_then(|p| p.file_name())
            .and_then(|s| s.to_str())
            .unwrap_or("-");
        if job.extra_files.is_empty() {
            println!(
                "  {} {} {}  →  {} {}",
                style(format!("[Batch {}]", idx + 1)).cyan().bold(),
                style("MKV:").cyan(),
                mkv_lbl,
                style("MP4:").cyan(),
                mp4_lbl
            );
        } else {
            let extra_names: Vec<&str> = job
                .extra_files
                .iter()
                .filter_map(|p| p.file_name().and_then(|s| s.to_str()))
                .collect();
            println!(
                "  {} {} {}  →  {} {}  |  {} {}",
                style(format!("[Batch {}]", idx + 1)).cyan().bold(),
                style("MKV:").cyan(),
                mkv_lbl,
                style("MP4:").cyan(),
                mp4_lbl,
                style("File:").cyan(),
                extra_names.join(", ")
            );
        }
    }

    let exec_mode = choose_execution_mode(cfg, true).await?;
    let when_done = choose_when_done_action()?;
    let allow_interactive = matches!(exec_mode, ExecutionMode::ManualDialog);
    for job in &mut jobs {
        job.allow_interactive_fallback = allow_interactive;
    }

    println!(
        "\n{}",
        style("=== MEMULAI BATCH RESUMABLE UPLOAD PER PAKET (ANTI-SLEEP AKTIF) ===")
            .cyan()
            .bold()
    );
    let total = jobs.len();
    let mut last_save_dir: Option<PathBuf> = None;
    let mut ok_count = 0usize;
    let mut pending_records: Vec<PendingSavedRecord> = Vec::new();
    let queue_clients = HttpClients::new(&cfg.upload_settings)?;

    for (idx, job) in jobs.into_iter().enumerate() {
        let batch_no = idx + 1;
        let label = batch_job_label(&job, batch_no);
        print_batch_banner(batch_no, total, &label);
        let reuse_plan = resolve_mux_dashboard_reuse_plan_cli(
            &queue_clients,
            cfg,
            job.mkv_path.as_deref(),
            job.mp4_path.as_deref(),
            job.title_override.as_deref(),
        )
        .await;
        if reuse_plan.skip_entire_episode {
            println!(
                "  {} Batch {}/{} ({}) dilewati — tidak ada upload dijalankan.",
                style("⏭").cyan().bold(),
                batch_no,
                total,
                style(&label).cyan()
            );
            continue;
        }
        let outcome = run_batch_group_workflow_interactive_with_reuse(cfg, job, reuse_plan).await;
        if finalize_and_save_item(
            cfg,
            "Batch",
            batch_no,
            total,
            &label,
            outcome,
            &exec_mode,
            &mut last_save_dir,
            &mut pending_records,
        )
        .await?
        {
            ok_count += 1;
        }
    }

    offer_end_of_queue_drive_backfill(cfg, &exec_mode, when_done, &mut pending_records).await?;

    println!(
        "\n{}",
        style(format!(
            "=== ANTRIAN BATCH SELESAI ({}/{} berhasil) ===",
            ok_count, total
        ))
        .cyan()
        .bold()
    );
    Ok(when_done)
}

#[allow(clippy::too_many_arguments)]
async fn finalize_and_save_item(
    cfg: &mut AppConfig,
    kind: &str,
    idx: usize,
    total: usize,
    label: &str,
    outcome: anyhow::Result<WorkflowExecutionResult>,
    exec_mode: &ExecutionMode,
    last_save_dir: &mut Option<PathBuf>,
    pending_records: &mut Vec<PendingSavedRecord>,
) -> anyhow::Result<bool> {
    match outcome {
        Ok(mut res) => {
            let synced_fields = cfg.sync_all_drive_copy_cookies_from_disk();
            let external_cookie_sync = !synced_fields.is_empty();
            if external_cookie_sync {
                println!(
                    "\n{}",
                    style("🔄 Terdeteksi session cookie baru di config.json! Mengonversi link pending...").cyan().bold()
                );
                if !res.pending_drive_copies.is_empty() {
                    let clients = HttpClients::new(&cfg.upload_settings)?;
                    let _ = convert_pending_drive_copies_for_manifest(
                        &clients,
                        cfg,
                        &mut res.manifest,
                        &mut res.pending_drive_copies,
                    )
                    .await;
                }
            }

            println!(
                "\n{} {} {}/{} selesai: {}",
                style("✅").green().bold(),
                kind,
                idx,
                total,
                style(label).cyan().bold()
            );
            res.manifest.print_styled_terminal();

            let saved_targets = match exec_mode {
                ExecutionMode::AutoSaveDir(dir) => {
                    let json_path = res.manifest.write_json_output(dir)?;
                    println!(
                        "{} Output JSON tersimpan otomatis: {}",
                        style("✅").green().bold(),
                        json_path.display()
                    );
                    vec![(json_path, 1)]
                }
                ExecutionMode::ManualDialog => {
                    let (used_dir, targets) =
                        save_one_manifest_via_dialog(&res.manifest, last_save_dir.as_deref())?;
                    if let Some(d) = used_dir {
                        *last_save_dir = Some(d);
                    }
                    targets
                }
            };

            if (res.cookie_updated || external_cookie_sync) && !pending_records.is_empty() {
                if !external_cookie_sync {
                    println!(
                        "\n{}",
                        style("🔄 Session cookie diperbarui! Mengonversi URL Google Drive sebelumnya yang belum terkonversi...").cyan().bold()
                    );
                }
                backfill_pending_saved_records(cfg, pending_records).await?;
            }

            if !res.pending_drive_copies.is_empty() {
                pending_records.push(PendingSavedRecord {
                    manifest: res.manifest,
                    pending: res.pending_drive_copies,
                    saved_targets,
                });
            }

            Ok(true)
        }
        Err(e) => {
            println!(
                "{} {} {}/{} ({}) gagal: {}",
                style("❌").red().bold(),
                kind,
                idx,
                total,
                style(label).cyan(),
                style(e).red()
            );
            Ok(false)
        }
    }
}

async fn backfill_pending_saved_records(
    cfg: &AppConfig,
    pending_records: &mut Vec<PendingSavedRecord>,
) -> anyhow::Result<()> {
    let clients = HttpClients::new(&cfg.upload_settings)?;
    let mut still_pending = Vec::new();

    for mut rec in pending_records.drain(..) {
        let converted = convert_pending_drive_copies_for_manifest(
            &clients,
            cfg,
            &mut rec.manifest,
            &mut rec.pending,
        )
        .await;

        if converted > 0 {
            for (path, _filter_idx) in &rec.saved_targets {
                match rec.manifest.save_json(path) {
                    Ok(saved_path) => {
                        println!(
                            "  {} File JSON diperbarui dengan link backfill: {}",
                            style("✅").green().bold(),
                            saved_path.display()
                        );
                    }
                    Err(e) => {
                        println!(
                            "  {} Gagal memperbarui {}: {}",
                            style("⚠").yellow(),
                            path.display(),
                            e
                        );
                    }
                }
            }
        }

        if !rec.pending.is_empty() {
            still_pending.push(rec);
        }
    }

    *pending_records = still_pending;
    Ok(())
}

async fn offer_end_of_queue_drive_backfill(
    cfg: &mut AppConfig,
    _exec_mode: &ExecutionMode,
    when_done: WhenDoneAction,
    pending_records: &mut Vec<PendingSavedRecord>,
) -> anyhow::Result<()> {
    if pending_records.is_empty() {
        return Ok(());
    }
    if !cfg.sync_all_drive_copy_cookies_from_disk().is_empty() {
        println!(
            "\n{}",
            style("🔄 Terdeteksi session cookie baru di config.json — mengonversi semua link Google Drive yang belum terkonversi...").cyan().bold()
        );
        backfill_pending_saved_records(cfg, pending_records).await?;
        if pending_records.is_empty() {
            return Ok(());
        }
    }

    let mut cookie_providers = Vec::new();
    let mut cookie_pending_count = 0usize;
    let mut outage_pending_count = 0usize;
    for rec in pending_records.iter() {
        for item in &rec.pending {
            if item.needs_cookie_update {
                cookie_pending_count += 1;
                if !cookie_providers.contains(&item.provider) {
                    cookie_providers.push(item.provider);
                }
            } else {
                outage_pending_count += 1;
            }
        }
    }

    if cookie_pending_count == 0 {
        if outage_pending_count > 0 {
            println!(
                "\n{} Terdapat {} konversi tertunda akibat gangguan server/jaringan (bukan cookie). Link lain tetap tersimpan.",
                style("ℹ").cyan(),
                outage_pending_count
            );
        }
        return Ok(());
    }
    if when_done.skips_blocking_end_prompt() {
        println!(
            "\n{} Terdapat {} konversi Google Drive perlu cookie — melewati prompt akhir agar When Done ({}) berjalan otomatis.",
            style("⚠").yellow().bold(),
            cookie_pending_count,
            when_done.label()
        );
        return Ok(());
    }

    let names: Vec<&str> = cookie_providers.iter().map(|p| p.display_name()).collect();
    println!(
        "\n{} Terdapat {} konversi Drive ({}) yang belum selesai karena cookie perlu diperbarui.",
        style("⚠").yellow().bold(),
        cookie_pending_count,
        names.join(", ")
    );
    let opts = [
        "Masukkan/update cookie & konversi semua link sekarang",
        "Lewati dan selesaikan antrian",
    ];
    let sel = Select::new()
        .with_prompt("Konversi sisa link Google Drive sekarang?")
        .items(&opts)
        .default(0)
        .interact()?;
    if sel != 0 {
        return Ok(());
    }

    let mut updated_any = false;
    for provider in cookie_providers {
        provider.print_cookie_guide();
        let prompt = format!(
            "Paste {} baru (atau Enter untuk lewati {})",
            provider.session_field().config_key(),
            provider.display_name()
        );
        if prompt_and_save_web_session_cookie(cfg, provider.session_field(), &prompt) {
            updated_any = true;
        }
    }
    if updated_any {
        backfill_pending_saved_records(cfg, pending_records).await?;
    }
    Ok(())
}

fn save_one_manifest_via_dialog(
    manifest: &EpisodeManifest,
    initial_dir: Option<&Path>,
) -> anyhow::Result<(Option<PathBuf>, Vec<(PathBuf, u32)>)> {
    println!(
        "\n{}",
        style(format!(
            "Membuka dialog Save As untuk '{}'...",
            manifest.title
        ))
        .cyan()
    );
    loop {
        match open_native_save_dialog(
            &format!("Simpan Output - {}", manifest.title),
            &manifest.suggested_file_stem(),
            initial_dir,
        ) {
            Ok(SaveDialogOutcome::Selected(sel)) => {
                let saved_path = manifest.save_json(&sel.path)?;
                println!(
                    "{} File JSON tersimpan: {}",
                    style("✅").green().bold(),
                    saved_path.display()
                );
                let dir = saved_path.parent().map(|p| p.to_path_buf());
                return Ok((dir, vec![(saved_path, 1)]));
            }
            Ok(SaveDialogOutcome::Cancelled) => {
                let fallback_opts = [
                    "Buka ulang dialog Save As",
                    "Ketik path lengkap file secara manual (.json)",
                    "Lewati penyimpanan file ini",
                ];
                let act = Select::new()
                    .with_prompt("Dialog Save As dibatalkan. Pilih tindakan")
                    .items(&fallback_opts)
                    .default(2)
                    .interact()?;
                match act {
                    0 => continue,
                    1 => {
                        let raw: String = Input::new()
                            .with_prompt("Path lengkap file (contoh: D:\\hasil\\ep08.json)")
                            .allow_empty(true)
                            .interact_text()?;
                        let t = raw.trim().trim_matches('"').trim_matches('\'').trim();
                        if t.is_empty() {
                            return Ok((None, Vec::new()));
                        }
                        let custom_path = PathBuf::from(t);
                        let saved_path = manifest.save_json(&custom_path)?;
                        println!(
                            "{} File JSON tersimpan: {}",
                            style("✅").green().bold(),
                            saved_path.display()
                        );
                        let dir = saved_path.parent().map(|p| p.to_path_buf());
                        return Ok((dir, vec![(saved_path, 1)]));
                    }
                    _ => return Ok((None, Vec::new())),
                }
            }
            Err(e) => {
                println!(
                    "{} Gagal membuka dialog Save As OS ({}). Gunakan input path manual.",
                    style("⚠").yellow(),
                    e
                );
                let raw: String = Input::new()
                    .with_prompt(format!(
                        "Path simpan manual (.json) [Enter untuk default '{}.json']",
                        manifest.suggested_file_stem()
                    ))
                    .allow_empty(true)
                    .interact_text()?;
                let t = raw.trim().trim_matches('"').trim_matches('\'').trim();
                let target = if t.is_empty() {
                    PathBuf::from(format!("{}.json", manifest.suggested_file_stem()))
                } else {
                    PathBuf::from(t)
                };
                let saved_path = manifest.save_json(&target)?;
                println!(
                    "{} File JSON tersimpan: {}",
                    style("✅").green().bold(),
                    saved_path.display()
                );
                let dir = saved_path.parent().map(|p| p.to_path_buf());
                return Ok((dir, vec![(saved_path, 1)]));
            }
        }
    }
}

async fn handle_history_menu() -> anyhow::Result<()> {
    let records = load_history(Path::new(HISTORY_FILE)).await?;
    if records.is_empty() {
        println!(
            "{}",
            style("\n⚠ Belum ada riwayat upload di folder Rust_version_1.0.").yellow()
        );
        return Ok(());
    }
    for (idx, r) in records.iter().rev().take(30).enumerate() {
        let target_styled = if r.status == "berhasil" {
            style(r.result_url.as_str()).green()
        } else {
            style(r.error.as_deref().unwrap_or("gagal")).red()
        };
        println!(
            "{} {} {} ({}) | {} → {}",
            style(format!("#{}", idx + 1)).dim(),
            style(format!("[{}]", r.timestamp)).dim(),
            r.file_name,
            format_human_size(r.file_size_bytes),
            style(&r.provider).cyan().bold(),
            target_styled
        );
    }
    Ok(())
}

fn handle_config_menu(cfg: &mut AppConfig) -> anyhow::Result<()> {
    let actions = [
        "Tambah / Update API Key (MirrorUploadX, Ouo.io, Byse, Vidara, Voe, FilePress, Hydrax, dll.)",
        "Set Session Cookie Acefile (ps_sess=...; ace_csrf=...; cf_clearance=...)",
        "Set Session Cookie Mirrored.to (opsional)",
        "Lihat Status Konfigurasi",
        "Hapus API Key",
        "Simpan & Kembali",
    ];
    loop {
        let sel = Select::new()
            .with_prompt("Manajemen Konfigurasi Provider")
            .items(&actions)
            .default(0)
            .interact()?;
        match sel {
            0 => {
                let name: String = Input::new()
                    .with_prompt("Nama Key (contoh: MirrorUploadX, MirrorUploadXBackup, MirrorUploaderXBackup_3, Ouo.io, Mirrored.to, Byse, Vidara, Voe, FilePress, GoogleDrive, Hydrax)")
                    .interact_text()?;
                let clean_name = name.trim();
                if AppConfig::is_mux_account_entry(clean_name, "mux_check") {
                    jinwoo_uploader::orchestrator::print_mux_account_setup_guide();
                    println!();
                }
                let val: String = Input::new()
                    .with_prompt("Nilai API Key / Path")
                    .interact_text()?;
                let save_path = cfg
                    .active_config_path()
                    .unwrap_or_else(|| Path::new(CONFIG_FILE).to_path_buf());
                cfg.save_api_key(&save_path, clean_name, val.trim())?;
                println!(
                    "{}",
                    style(format!("✓ Konfigurasi tersimpan ke {}", save_path.display())).green()
                );
            }
            1 => {
                let val: String = Input::new()
                    .with_prompt("Paste string Cookie Acefile (termasuk ace_csrf & ps_sess)")
                    .allow_empty(true)
                    .interact_text()?;
                let save_path = cfg
                    .active_config_path()
                    .unwrap_or_else(|| Path::new(CONFIG_FILE).to_path_buf());
                cfg.save_web_session_cookie(&save_path, WebSessionField::Acefile, val.trim())?;
                println!(
                    "{}",
                    style("✓ acefile_cookie tersimpan ke config.json").green()
                );
            }
            2 => {
                let val: String = Input::new()
                    .with_prompt("Paste string Cookie Mirrored.to")
                    .allow_empty(true)
                    .interact_text()?;
                cfg.web_sessions.mirrored_cookie = val.trim().to_string();
                cfg.save_to(Path::new(CONFIG_FILE))?;
                println!(
                    "{}",
                    style("✓ mirrored_cookie tersimpan ke config.json").green()
                );
            }
            3 => {
                println!(
                    "\nAPI Keys terpasang: {}",
                    if cfg.api_keys.is_empty() {
                        "(kosong)".to_string()
                    } else {
                        let mut names: Vec<&str> =
                            cfg.api_keys.keys().map(|s| s.as_str()).collect();
                        names.sort_unstable();
                        names.join(", ")
                    }
                );
                println!(
                    "acefile_cookie : {}",
                    if cfg.web_sessions.acefile_cookie.trim().is_empty() {
                        "belum diisi"
                    } else {
                        "terisi"
                    }
                );
                println!(
                    "mirrored_cookie: {}",
                    if cfg.web_sessions.mirrored_cookie.trim().is_empty() {
                        "belum diisi"
                    } else {
                        "terisi"
                    }
                );
            }
            4 => {
                if cfg.api_keys.is_empty() {
                    println!("Belum ada key tersimpan.");
                    continue;
                }
                let keys: Vec<String> = cfg.api_keys.keys().cloned().collect();
                let idx = Select::new()
                    .with_prompt("Pilih key yang ingin dihapus")
                    .items(&keys)
                    .interact()?;
                cfg.remove_key(&keys[idx]);
                let save_path = cfg
                    .active_config_path()
                    .unwrap_or_else(|| Path::new(CONFIG_FILE).to_path_buf());
                cfg.save_to(&save_path)?;
                println!("{}", style("✓ Key dihapus.").green());
            }
            _ => break,
        }
    }
    Ok(())
}

fn collect_unlimited_files<F>(
    prompt_label: &str,
    browse_filter: OpenFilesFilter,
    video_only_folders: bool,
    expander: F,
) -> anyhow::Result<Vec<PathBuf>>
where
    F: Fn(&str) -> Vec<PathBuf>,
{
    let mut collected: Vec<PathBuf> = Vec::new();
    let mut last_dir: Option<PathBuf> = None;

    loop {
        let raw: String = Input::new()
            .with_prompt(format!(
                "{} [masuk: {}, 'b'=File, 'f'=Folder, Enter/'selesai'=Lanjut]",
                prompt_label,
                collected.len()
            ))
            .allow_empty(true)
            .interact_text()?;
        let t = raw.trim();
        if t.is_empty()
            || t.eq_ignore_ascii_case("selesai")
            || t.eq_ignore_ascii_case("done")
            || t.eq_ignore_ascii_case("mulai")
        {
            break;
        }

        let candidates = if t.eq_ignore_ascii_case("b")
            || t.eq_ignore_ascii_case("browse")
            || t.eq_ignore_ascii_case("open")
            || t.eq_ignore_ascii_case("cari")
        {
            println!(
                "{}",
                style("Membuka dialog Open File OS (gunakan Ctrl/Shift untuk pilih banyak file)...").cyan()
            );
            match open_native_open_files_dialog(
                "Pilih Banyak File - Bisa Ctrl+Click",
                browse_filter,
                last_dir.as_deref(),
            ) {
                Ok(Some(mut picked)) => {
                    picked.sort();
                    if browse_filter == OpenFilesFilter::VideoMp4Mkv {
                        picked.retain(|p| {
                            p.extension()
                                .and_then(|e| e.to_str())
                                .map(|ext| {
                                    ext.eq_ignore_ascii_case("mp4")
                                        || ext.eq_ignore_ascii_case("mkv")
                                })
                                .unwrap_or(false)
                        });
                    }
                    picked
                }
                Ok(None) => {
                    println!(
                        "{}",
                        style("⚠ Pemilihan file via Browse dibatalkan.").yellow()
                    );
                    continue;
                }
                Err(e) => {
                    println!("{} {}", style("⚠ Gagal membuka dialog Browse:").yellow(), e);
                    continue;
                }
            }
        } else if t.eq_ignore_ascii_case("f")
            || t.eq_ignore_ascii_case("folder")
            || t.eq_ignore_ascii_case("dir")
        {
            println!(
                "{}",
                style("Membuka dialog Browse Folder OS (Ctrl+Click untuk pilih beberapa folder _Mp4 / _Mkv sekaligus)...").cyan()
            );
            match open_native_folders_dialog(
                "Pilih 1 atau Banyak Folder Anime (_Mp4 / _Mkv / Induk)",
                true,
                last_dir.as_deref(),
            ) {
                Ok(Some(dirs)) => {
                    if let Some(first_parent) = dirs.first().and_then(|d| d.parent())
                        && !first_parent.as_os_str().is_empty()
                    {
                        last_dir = Some(first_parent.to_path_buf());
                    }
                    let scanned = if video_only_folders {
                        expand_folder_video_inputs(&dirs)
                    } else {
                        expand_folder_any_inputs(&dirs)
                    };
                    println!(
                        "  {} Ditemukan {} file dari {} folder terpilih.",
                        style("✓").green().bold(),
                        scanned.len(),
                        dirs.len()
                    );
                    scanned
                }
                Ok(None) => {
                    println!("{}", style("⚠ Pemilihan folder dibatalkan.").yellow());
                    continue;
                }
                Err(e) => {
                    println!("{} {}", style("⚠ Gagal membuka dialog Folder:").yellow(), e);
                    continue;
                }
            }
        } else {
            expander(t)
        };

        if candidates.is_empty() {
            println!(
                "{}",
                style("❌ File/folder tidak ditemukan atau format tidak sesuai.").red()
            );
            continue;
        }

        for p in candidates {
            if let Some(parent) = p.parent()
                && !parent.as_os_str().is_empty()
            {
                last_dir = Some(parent.to_path_buf());
            }
            if !collected.contains(&p) {
                let ext = p
                    .extension()
                    .and_then(|e| e.to_str())
                    .unwrap_or("FILE")
                    .to_ascii_uppercase();
                let name = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
                println!(
                    "  {} {} {}",
                    style("+").green().bold(),
                    style(format!("[{}]", ext)).cyan().bold(),
                    name
                );
                collected.push(p);
            }
        }
    }
    Ok(collected)
}
