use chrono::Local;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamingServerEntry {
    pub server: String,   // "Server 1" .. "Server 6"
    pub dub: String,      // e.g. "Dub JP" | "Dub JP EN"
    pub sub: String,      // e.g. "Sub ID" | "Sub ID EN"
    pub provider: String, // "byse" | "vidara" | "streamorigin" | "uqload" | "earnvids" | "voe" | "abyss" | "gdplayer"
    pub url: String,      // embed URL
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownloadLinkItem {
    pub provider: String, // "Mirror" | "Acefile" | "FilePress" | "GDShare" | "GoogleDrive"
    pub url: String,      // Shortened https://ouo.io/... URL
    pub raw_url: String,  // Original destination URL before ouo.io
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownloadGroupEntry {
    pub resolution: String, // "1080p"
    pub format: String,     // "Mkv" | "Mp4"
    pub size: String,       // "264 MB" | "1.45 GB"
    pub size_bytes: u64,
    pub dub: String,
    pub sub: String,
    pub dub_sub_label: String, // e.g. "DubJP - SubID" or "Dub JP EN - Sub ID EN"
    pub links: Vec<DownloadLinkItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpisodeManifest {
    pub mode: String, // "episode" | "batch"
    pub generated_at: String,
    pub title: String,
    pub streaming_servers: Vec<StreamingServerEntry>,
    pub download_links: Vec<DownloadGroupEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

impl EpisodeManifest {
    pub fn suggested_file_stem(&self) -> String {
        let safe_title: String = self
            .title
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let stamp = Local::now().format("%Y%m%d_%H%M%S");
        format!("{}_{}", safe_title, stamp)
    }

    /// Saves the manifest strictly as pretty JSON (`{stem}.json`), normalizing any `.md`
    /// or extensionless path to `.json`.
    pub fn save_json(&self, chosen_path: &Path) -> anyhow::Result<PathBuf> {
        if let Some(parent) = chosen_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let ext = chosen_path
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        let final_path = if ext == "json" {
            chosen_path.to_path_buf()
        } else if ext == "md" {
            append_ext(&strip_known_output_ext(chosen_path), "json")
        } else {
            append_ext(chosen_path, "json")
        };
        std::fs::write(&final_path, serde_json::to_string_pretty(self)?)?;
        Ok(final_path)
    }

    /// Saves the manifest to a user-selected path (kept for filter compatibility).
    pub fn save_with_filter(
        &self,
        chosen_path: &Path,
        filter_index: u32,
    ) -> anyhow::Result<Vec<PathBuf>> {
        if let Some(parent) = chosen_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }

        if filter_index == 3 {
            let base = strip_known_output_ext(chosen_path);
            let json_path = append_ext(&base, "json");
            let md_path = append_ext(&base, "md");
            std::fs::write(&json_path, serde_json::to_string_pretty(self)?)?;
            std::fs::write(&md_path, self.to_markdown())?;
            return Ok(vec![json_path, md_path]);
        }

        let ext = chosen_path
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or("")
            .to_ascii_lowercase();

        let target_is_md = ext == "md" || (filter_index == 2 && ext != "json");
        let final_path = if target_is_md {
            if ext == "md" {
                chosen_path.to_path_buf()
            } else {
                append_ext(&strip_known_output_ext(chosen_path), "md")
            }
        } else if ext == "json" {
            chosen_path.to_path_buf()
        } else {
            append_ext(chosen_path, "json")
        };

        let content = if target_is_md {
            self.to_markdown()
        } else {
            serde_json::to_string_pretty(self)?
        };
        std::fs::write(&final_path, content)?;
        Ok(vec![final_path])
    }

    /// Automatically writes ONLY `{stem}.json` inside `output_dir`.
    pub fn write_json_output(&self, output_dir: &Path) -> anyhow::Result<PathBuf> {
        std::fs::create_dir_all(output_dir)?;
        let json_path = output_dir.join(format!("{}.json", self.suggested_file_stem()));
        let json_str = serde_json::to_string_pretty(self)?;
        std::fs::write(&json_path, json_str)?;
        Ok(json_path)
    }

    pub fn write_outputs(&self, output_dir: &Path) -> anyhow::Result<(PathBuf, PathBuf)> {
        std::fs::create_dir_all(output_dir)?;
        let base_name = self.suggested_file_stem();

        let json_path = output_dir.join(format!("{}.json", base_name));
        let md_path = output_dir.join(format!("{}.md", base_name));

        let json_str = serde_json::to_string_pretty(self)?;
        std::fs::write(&json_path, json_str)?;

        let md_str = self.to_markdown();
        std::fs::write(&md_path, md_str)?;

        Ok((json_path, md_path))
    }

    pub fn to_markdown(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!(
            "# {} ({})\n\n",
            self.title,
            self.mode.to_uppercase()
        ));
        out.push_str(&format!("Generated at: {}\n\n", self.generated_at));

        if !self.streaming_servers.is_empty() {
            out.push_str("## STREAMING SERVERS\n\n");
            for s in &self.streaming_servers {
                out.push_str(&format!(
                    "| {} | {} | {} | ({})\n{}\n\n",
                    s.server, s.dub, s.sub, s.provider, s.url
                ));
            }
        }

        if !self.download_links.is_empty() {
            out.push_str("## DOWNLOAD LINKS\n\n");
            for grp in &self.download_links {
                out.push_str(&format!(
                    "| {} | {} | {} | {} |\n",
                    grp.resolution, grp.format, grp.size, grp.dub_sub_label
                ));
                for link in &grp.links {
                    out.push_str(&format!(
                        "- {}: {} (raw: {})\n",
                        link.provider, link.url, link.raw_url
                    ));
                }
                out.push('\n');
            }
        }

        if !self.warnings.is_empty() {
            out.push_str("## WARNINGS\n\n");
            for w in &self.warnings {
                out.push_str(&format!("- {}\n", w));
            }
        }

        out
    }

    /// Prints a color-styled, readable summary directly to the terminal
    /// (providers in cyan, URLs in green) without changing plain `.md` output.
    pub fn print_styled_terminal(&self) {
        use console::style;

        println!(
            "\n{}",
            style("╔══════════════════════════════════════════════════════════════════════════════╗")
                .cyan()
        );
        println!(
            "  {} {}",
            style(&self.title).white().bold(),
            style(format!("[{}]", self.mode.to_uppercase())).cyan().bold()
        );
        println!("  {}", style(format!("Generated at: {}", self.generated_at)).dim());
        println!(
            "{}",
            style("╚══════════════════════════════════════════════════════════════════════════════╝")
                .cyan()
        );

        if !self.streaming_servers.is_empty() {
            println!("\n{}", style("● STREAMING SERVERS").green().bold());
            for s in &self.streaming_servers {
                println!(
                    "  {} | {} | {} | {}",
                    style(&s.server).white().bold(),
                    s.dub,
                    s.sub,
                    style(&s.provider).cyan().bold()
                );
                println!("    ↳ {}", style(&s.url).green());
            }
        }

        if !self.download_links.is_empty() {
            println!("\n{}", style("● DOWNLOAD LINKS").green().bold());
            for grp in &self.download_links {
                println!(
                    "  {}",
                    style(format!(
                        "[ {} | {} | {} | {} ]",
                        grp.resolution, grp.format, grp.size, grp.dub_sub_label
                    ))
                    .white()
                    .bold()
                );
                for link in &grp.links {
                    println!(
                        "    • {:<11} : {}",
                        style(&link.provider).cyan().bold(),
                        style(&link.url).green()
                    );
                    if link.raw_url != link.url {
                        println!("      {} {}", style("raw:").dim(), style(&link.raw_url).dim());
                    }
                }
            }
        }

        if !self.warnings.is_empty() {
            println!("\n{}", style("● WARNINGS").yellow().bold());
            for w in &self.warnings {
                println!("  {} {}", style("!").yellow().bold(), style(w).yellow());
            }
        }
    }
}

fn strip_known_output_ext(path: &Path) -> PathBuf {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    if ext == "json" || ext == "md" {
        path.with_extension("")
    } else {
        path.to_path_buf()
    }
}

fn append_ext(base: &Path, ext: &str) -> PathBuf {
    let mut os = base.as_os_str().to_os_string();
    os.push(".");
    os.push(ext);
    PathBuf::from(os)
}
