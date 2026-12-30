# JinwooUploader (Rust Edition v2.0.8)

CLI uploader lintas platform (**Windows & Linux**) untuk workflow **Episode (`.mkv` -> `.mp4`)** dan **Batch (`.rar`/`.zip`/arsip, `MKV` -> `MP4`)** secara otomatis dengan sistem failover multi-host dan output manifest `.json` siap pakai untuk **JinwooStream**.

## Fitur Utama

- **Integrasi `MirrorUploadX` + Resumable Chunked Upload (maks 5 GiB):**
  - Mendukung upload chunk paralel (`LANES = 3` mengikuti `maxChunksAhead`), retry otomatis gangguan `5xx`/`502`, serta resume otomatis jika koneksi putus.
  - Deteksi otomatis 2 file teratas di Dashboard `MirrorUploadX` sebelum upload dimulai untuk mencegah re-upload file yang sudah selesai (menghemat kuota upload & melanjutkan pasangan MKV/MP4 yang tersisa).
  - Pemeriksaan sesi (`Mode Otomatis` & `Mode Manual`) menampilkan **sisa kuota real-time tiap akun** (`GET /api/v1/upload-sessions/quota`) lengkap dengan estimasi **`nextFileSlotAt` dalam WIB** sebelum upload berjalan.
  - Menampilkan status distribusi tiap host secara *real-time* di CLI.
  - Otomatis menyertakan `mirroredto` (`Mirrored.to`) untuk file `<= 1 GiB` sebagai rescue `Vidara` bila `MirrorUploadX` gagal di host tersebut.
  - Rotasi key otomatis (`MirrorUploadX` -> `MirrorUploadXBackup` -> akun dinamis seperti `MirrorUploaderXBackup_3`), prompt tambah akun baru + checklist setup Koneksi/Ouo.io saat kuota habis (Mode Manual), serta **konfirmasi failover ke `Mirrored.to` (Mode 3 Server)**.
- **Routing Streaming 6 Server (Mode Normal `MirrorUploadX`):**
  - **MP4:** Server 1 (`byse -> vidara -> streamorigin -> earnvids -> voe -> gdplayer`), Server 2 (deduplikasi), Server 3 (`abyss` / Hydrax via Google Drive).
  - **MKV:** Server 4 (`byse -> vidara -> streamorigin -> earnvids -> voe -> gdplayer`), Server 5 (`streamorigin -> byse -> vidara -> earnvids -> voe -> gdplayer`), Server 6 (`vidara -> byse -> streamorigin -> earnvids -> voe -> gdplayer`).
  - **Rescue `Byse` 120s + `Mirrored.to`:** Server 1 & Server 4 menunggu `Byse` hingga **120 detik** di `MirrorUploadX`; bila gagal/timeout dan `Mirrored.to` tersedia, dicek ulang hingga **120 detik** (atau langsung skip pindah ke `Vidara` bila `Byse` absen/gagal untuk file `> 500 MB`).
- **Dukungan Penuh Byse API v2 (`https://api.byse.sx/v2`) & Auto-Sync Domain Embed:**
  - Direct upload Byse sudah memakai **Byse API v2** (`POST /v2/uploads`, kirim part paralel dengan retry per part & `GET state_url`) menggunakan header `Authorization: Bearer`.
  - Secara otomatis mengecek `GET /v2/account/domain` (cache harian 24 jam) untuk memperbarui domain embed aktif (`https://byselapuix.com/e/...` dan rotasi domain selanjutnya) ke `config.json`.
- **Preset Download Terurut:** `Mirror` (`MirrorUploadX` / `Mirrored.to`) -> `Pixeldrain` (dari hasil `MirrorUploadX`) -> `Acefile` -> `FilePress` -> `GDShare` (dengan opsi pemendek `Ouo.io`).
- **Dukungan Lintas Platform (Windows 10/11 & Linux Native):**
  - **Dialog File/Folder/Save As:** Win32 native di Windows; `zenity` / `kdialog` / `yad` di desktop Linux (X11 & Wayland) dengan fallback input manual / drag-and-drop (`"..."`, `'\''`, `\ `, URI `file://`).
  - **Anti-Sleep & Aksi `When Done`:** Win32 `SetThreadExecutionState` / `SetSuspendState` / `shutdown` di Windows; `systemd-inhibit` + `systemctl` (`poweroff`, `suspend`, `hibernate`) + `loginctl` (`lock-session`, `terminate-session`) di Linux.
  - **Login OAuth Google Drive:** Otomatis membuka browser via `rundll32` (Windows) atau `xdg-open` (Linux) dan mendukung normalisasi path kredensial `Key Drive API\client_secret.json` maupun `Key Drive API/client_secret.json`.

---

## Cara Menggunakan (Windows & Linux)

### 1. Download Binary Siap Pakai
Unduh binary sesuai sistem operasi dari halaman **[GitHub Releases](https://github.com/v1-muhammad-anwar-ismail/JinwooUploader/releases)**:
- **Windows:** `jinwoo-uploader-windows-x86_64.exe` (atau ekstrak `jinwoo-uploader-windows-x86_64.zip`)
- **Linux (Ubuntu/Fedora/Arch/CachyOS/EndeavourOS/Mint):** `jinwoo-uploader-linux-x86_64` (atau ekstrak `jinwoo-uploader-linux-x86_64.tar.gz`)

Pada **Linux**, beri izin eksekusi terlebih dahulu:
```bash
chmod +x jinwoo-uploader-linux-x86_64
./jinwoo-uploader-linux-x86_64
```
*(Opsional untuk dialog browse file GUI di Linux)*: pastikan `zenity` (GNOME/XFCE/Cinnamon) atau `kdialog` (KDE Plasma) terpasang, misalnya:
- **Ubuntu / Pop!_OS / Mint:** `sudo apt install zenity`
- **Fedora:** `sudo dnf install zenity`
- **Arch / CachyOS / EndeavourOS:** `sudo pacman -S zenity` (atau `kdialog` untuk KDE Plasma)

### 2. Konfigurasi `config.json`
Salin template [`Rust_version_1.0/config.example.json`](Rust_version_1.0/config.example.json) menjadi `config.json` di folder kerja yang sama dengan executable, lalu isi API Key & cookie Anda (file `config.json`, `gdrive_token.json`, `.env`, dan folder `Key Drive API/` sengaja di-ignore dari Git demi keamanan).

---

## Build dari Source

```bash
cd Rust_version_1.0
cargo test
cargo build --release
```
Hasil kompilasi:
- Windows: `Rust_version_1.0/target/release/jinwoo-uploader.exe`
- Linux: `Rust_version_1.0/target/release/jinwoo-uploader`

---
