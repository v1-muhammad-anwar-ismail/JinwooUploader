use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

pub const CONFIG_FILE: &str = "config.json";

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WebSessions {
    #[serde(default)]
    pub mirrored_cookie: String,
    #[serde(default)]
    pub abyss_cookie: String,
    #[serde(default)]
    pub acefile_cookie: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WebSessionField {
    Acefile,
}

impl WebSessionField {
    pub const ALL: [WebSessionField; 1] = [Self::Acefile];

    pub fn config_key(self) -> &'static str {
        match self {
            Self::Acefile => "acefile_cookie",
        }
    }

    pub fn get(self, ws: &WebSessions) -> &str {
        match self {
            Self::Acefile => ws.acefile_cookie.trim(),
        }
    }

    pub fn set(self, ws: &mut WebSessions, val: String) {
        match self {
            Self::Acefile => ws.acefile_cookie = val,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmbedDomains {
    #[serde(default = "default_byse_embed")]
    pub byse: String,
    #[serde(default = "default_vidara_embed")]
    pub vidara: String,
    #[serde(default = "default_streamorigin_embed")]
    pub streamorigin: String,
    #[serde(default = "default_uqload_embed")]
    pub uqload: String,
    #[serde(default = "default_earnvids_embed")]
    pub earnvids: String,
    #[serde(default = "default_voe_embed")]
    pub voe: String,
    #[serde(default = "default_abyss_embed")]
    pub abyss: String,
    #[serde(default = "default_gdplayer_embed")]
    pub gdplayer: String,
}

fn default_byse_embed() -> String {
    "https://byselapuix.com/e".to_string()
}
fn default_vidara_embed() -> String {
    "https://vidaraa.cc/e".to_string()
}
fn default_streamorigin_embed() -> String {
    "https://embedorigin.cc/e".to_string()
}
fn default_uqload_embed() -> String {
    "https://uqload.vc".to_string()
}
fn default_earnvids_embed() -> String {
    "https://morencius.com/embed".to_string()
}
fn default_voe_embed() -> String {
    "https://voe.sx/e".to_string()
}
fn default_abyss_embed() -> String {
    "https://player.abyssplayer.com".to_string()
}
fn default_gdplayer_embed() -> String {
    "https://gdplayer.vip".to_string()
}

impl Default for EmbedDomains {
    fn default() -> Self {
        Self {
            byse: default_byse_embed(),
            vidara: default_vidara_embed(),
            streamorigin: default_streamorigin_embed(),
            uqload: default_uqload_embed(),
            earnvids: default_earnvids_embed(),
            voe: default_voe_embed(),
            abyss: default_abyss_embed(),
            gdplayer: default_gdplayer_embed(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadSettings {
    #[serde(default = "default_chunk_size_mb")]
    pub chunk_size_mb: u64,
    #[serde(default = "default_max_retries")]
    pub max_retries_per_chunk: u32,
    #[serde(default = "default_stall_timeout")]
    pub stall_timeout_secs: u64,
    #[serde(default = "default_keepalive")]
    pub tcp_keepalive_secs: u64,
    #[serde(default = "default_force_ipv4")]
    pub force_ipv4: bool,
    #[serde(default = "default_gdrive_folder")]
    pub gdrive_folder_name: String,
    #[serde(default = "default_poll_timeout")]
    pub mirrored_poll_timeout_secs: u64,
    #[serde(default = "default_poll_interval")]
    pub mirrored_poll_interval_secs: u64,
    #[serde(default = "default_mux_poll_timeout")]
    pub mux_poll_timeout_secs: u64,
    #[serde(default = "default_mux_poll_interval")]
    pub mux_poll_interval_secs: u64,
    #[serde(default = "default_concurrency")]
    pub max_concurrent_uploads: usize,
    #[serde(default = "default_min_upload_speed_kbps")]
    pub min_upload_speed_kbps: u64,
    #[serde(default = "default_low_speed_window_secs")]
    pub low_speed_window_secs: u64,
}

fn default_chunk_size_mb() -> u64 {
    32
}
fn default_max_retries() -> u32 {
    8
}
fn default_stall_timeout() -> u64 {
    120
}
fn default_keepalive() -> u64 {
    30
}
fn default_force_ipv4() -> bool {
    true
}
fn default_gdrive_folder() -> String {
    "Anime".to_string()
}
fn default_poll_timeout() -> u64 {
    300
}
fn default_poll_interval() -> u64 {
    15
}
fn default_mux_poll_timeout() -> u64 {
    180
}
fn default_mux_poll_interval() -> u64 {
    4
}
fn default_concurrency() -> usize {
    1
}
fn default_min_upload_speed_kbps() -> u64 {
    150
}
fn default_low_speed_window_secs() -> u64 {
    60
}

impl Default for UploadSettings {
    fn default() -> Self {
        Self {
            chunk_size_mb: default_chunk_size_mb(),
            max_retries_per_chunk: default_max_retries(),
            stall_timeout_secs: default_stall_timeout(),
            tcp_keepalive_secs: default_keepalive(),
            force_ipv4: default_force_ipv4(),
            gdrive_folder_name: default_gdrive_folder(),
            mirrored_poll_timeout_secs: default_poll_timeout(),
            mirrored_poll_interval_secs: default_poll_interval(),
            mux_poll_timeout_secs: default_mux_poll_timeout(),
            mux_poll_interval_secs: default_mux_poll_interval(),
            max_concurrent_uploads: default_concurrency(),
            min_upload_speed_kbps: default_min_upload_speed_kbps(),
            low_speed_window_secs: default_low_speed_window_secs(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AppConfig {
    #[serde(default)]
    pub api_keys: HashMap<String, String>,
    #[serde(default)]
    pub web_sessions: WebSessions,
    #[serde(default)]
    pub embed_domains: EmbedDomains,
    #[serde(default)]
    pub upload_settings: UploadSettings,
    #[serde(skip)]
    pub loaded_config_path: Option<PathBuf>,
    #[serde(skip)]
    pub last_synced_web_sessions: WebSessions,
    #[serde(skip)]
    pub last_synced_mux_keys: HashMap<String, String>,
}

impl AppConfig {
    /// Returns `true` if `(key_name, value)` represents a MirrorUploadX API account entry
    /// (excluding URL/endpoint configuration keys like `MirrorUploadXApiBase`).
    pub fn is_mux_account_entry(name: &str, value: &str) -> bool {
        let low = name.trim().to_ascii_lowercase();
        let trimmed_val = value.trim();
        if low.is_empty()
            || trimmed_val.is_empty()
            || low.ends_with("apibase")
            || low.ends_with("baseurl")
            || low.ends_with("endpoint")
            || low.ends_with("url")
        {
            return false;
        }
        low == "mirroruploadx"
            || low.starts_with("mirroruploadx")
            || low.starts_with("mirroruploaderx")
            || low.starts_with("mux")
            || trimmed_val.starts_with("mux_")
    }

    pub fn collect_mux_api_keys_map(&self) -> HashMap<String, String> {
        self.api_keys
            .iter()
            .filter(|(k, v)| Self::is_mux_account_entry(k, v))
            .map(|(k, v)| (k.clone(), v.trim().to_string()))
            .collect()
    }

    /// Load `config.json`, seamlessly supporting both the new structured format
    /// and the legacy flat `{ "Provider": "Key" }` format from `Go_version_1.0`.
    pub fn load_from(path: &Path) -> anyhow::Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let raw = std::fs::read_to_string(path)?;
        if raw.trim().is_empty() {
            return Ok(Self::default());
        }

        let val: serde_json::Value = serde_json::from_str(&raw)?;
        if let Some(obj) = val.as_object() {
            if obj.contains_key("api_keys")
                || obj.contains_key("upload_settings")
                || obj.contains_key("web_sessions")
            {
                let mut cfg: AppConfig = serde_json::from_value(val)?;
                cfg.loaded_config_path = Some(path.to_path_buf());
                cfg.last_synced_web_sessions = cfg.web_sessions.clone();
                cfg.last_synced_mux_keys = cfg.collect_mux_api_keys_map();
                return Ok(cfg);
            }
            // Legacy flat Go_version_1.0 format
            let mut cfg = Self::default();
            cfg.loaded_config_path = Some(path.to_path_buf());
            for (k, v) in obj {
                if let Some(s) = v.as_str() {
                    cfg.api_keys.insert(k.clone(), s.to_string());
                }
            }
            cfg.last_synced_mux_keys = cfg.collect_mux_api_keys_map();
            return Ok(cfg);
        }

        Ok(Self::default())
    }

    pub fn load_default() -> anyhow::Result<Self> {
        let local = PathBuf::from(CONFIG_FILE);
        if local.exists() {
            return Self::load_from(&local);
        }
        let fallback = PathBuf::from("..").join("Go_version_1.0").join(CONFIG_FILE);
        if fallback.exists() {
            return Self::load_from(&fallback);
        }
        Ok(Self::default())
    }

    pub fn save_to(&self, path: &Path) -> anyhow::Result<()> {
        let json = serde_json::to_string_pretty(self)?;
        std::fs::write(path, json)?;
        Ok(())
    }

    pub fn active_config_path(&self) -> Option<PathBuf> {
        self.loaded_config_path.clone().or_else(|| {
            let local = PathBuf::from(CONFIG_FILE);
            if local.exists() {
                Some(local)
            } else {
                let fallback = PathBuf::from("..").join("Go_version_1.0").join(CONFIG_FILE);
                fallback.exists().then_some(fallback)
            }
        })
    }

    /// Saves an updated session cookie (`acefile_cookie`)
    /// to `path` and updates sync tracking so external manual edits remain detectable mid-queue.
    pub fn save_web_session_cookie(
        &mut self,
        path: &Path,
        field: WebSessionField,
        new_cookie: &str,
    ) -> anyhow::Result<()> {
        let trimmed = new_cookie.trim().to_string();
        field.set(&mut self.web_sessions, trimmed.clone());
        self.save_to(path)?;
        self.loaded_config_path = Some(path.to_path_buf());
        field.set(&mut self.last_synced_web_sessions, trimmed);
        Ok(())
    }

    /// Reloads a specific web session cookie from disk when edited externally while running.
    pub fn sync_web_session_from_disk(&mut self, field: WebSessionField) -> bool {
        match self.active_config_path() {
            Some(p) => self.sync_web_session_from_path(&p, field),
            None => false,
        }
    }

    pub fn sync_web_session_from_path(&mut self, path: &Path, field: WebSessionField) -> bool {
        let Ok(disk) = Self::load_from(path) else {
            return false;
        };
        let disk_cookie = field.get(&disk.web_sessions);
        let prev_synced = field.get(&self.last_synced_web_sessions);
        let mem_cookie = field.get(&self.web_sessions);
        if !disk_cookie.is_empty() && disk_cookie != prev_synced && disk_cookie != mem_cookie {
            field.set(&mut self.web_sessions, disk_cookie.to_string());
            field.set(&mut self.last_synced_web_sessions, disk_cookie.to_string());
            return true;
        }
        false
    }

    /// Reloads any updated Drive-copy web session cookies (`Acefile`) from disk.
    pub fn sync_all_drive_copy_cookies_from_disk(&mut self) -> Vec<WebSessionField> {
        let Some(path) = self.active_config_path() else {
            return Vec::new();
        };
        WebSessionField::ALL
            .into_iter()
            .filter(|f| self.sync_web_session_from_path(&path, *f))
            .collect()
    }

    /// Saves updated `acefile_cookie` to `path` and updates sync tracking so external
    /// manual edits can still be detected cleanly mid-queue.
    pub fn save_acefile_cookie(&mut self, path: &Path, new_cookie: &str) -> anyhow::Result<()> {
        self.save_web_session_cookie(path, WebSessionField::Acefile, new_cookie)
    }

    /// Reloads `web_sessions.acefile_cookie` from the active `config.json` path on disk
    /// when the user edits it while a multi-episode queue is already running.
    pub fn sync_acefile_cookie_from_disk(&mut self) -> bool {
        self.sync_web_session_from_disk(WebSessionField::Acefile)
    }

    pub fn sync_acefile_cookie_from_path(&mut self, path: &Path) -> bool {
        self.sync_web_session_from_path(path, WebSessionField::Acefile)
    }

    pub fn save_api_key(&mut self, path: &Path, name: &str, value: &str) -> anyhow::Result<()> {
        let clean_name = name.trim();
        let clean_val = value.trim();
        self.set_key(clean_name, clean_val);
        self.save_to(path)?;
        self.loaded_config_path = Some(path.to_path_buf());
        self.last_synced_mux_keys = self.collect_mux_api_keys_map();
        Ok(())
    }

    pub fn sync_mux_keys_from_disk(&mut self) -> Vec<String> {
        match self.active_config_path() {
            Some(p) => self.sync_mux_keys_from_path(&p),
            None => Vec::new(),
        }
    }

    /// Reloads any newly added or updated MirrorUploadX API keys from `path`
    /// when `config.json` is edited externally mid-queue.
    pub fn sync_mux_keys_from_path(&mut self, path: &Path) -> Vec<String> {
        let Ok(disk) = Self::load_from(path) else {
            return Vec::new();
        };
        let disk_mux = disk.collect_mux_api_keys_map();
        let mut updated_names = Vec::new();
        for (k, v) in &disk_mux {
            let prev = self.last_synced_mux_keys.get(k).map(String::as_str);
            let mem = self.get_key(k);
            if prev != Some(v.as_str()) && mem.as_deref() != Some(v.as_str()) {
                self.set_key(k, v);
                self.last_synced_mux_keys.insert(k.clone(), v.clone());
                updated_names.push(k.clone());
            }
        }
        updated_names
    }

    pub fn get_key(&self, name: &str) -> Option<String> {
        self.api_keys
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.trim().to_string())
            .filter(|v| !v.is_empty())
    }

    pub fn set_key(&mut self, name: &str, value: &str) {
        if let Some(existing_key) = self
            .api_keys
            .keys()
            .find(|k| k.eq_ignore_ascii_case(name))
            .cloned()
        {
            self.api_keys.insert(existing_key, value.to_string());
        } else {
            self.api_keys.insert(name.to_string(), value.to_string());
        }
    }

    pub fn remove_key(&mut self, name: &str) -> bool {
        if let Some(existing_key) = self
            .api_keys
            .keys()
            .find(|k| k.eq_ignore_ascii_case(name))
            .cloned()
        {
            self.api_keys.remove(&existing_key);
            true
        } else {
            false
        }
    }
}
