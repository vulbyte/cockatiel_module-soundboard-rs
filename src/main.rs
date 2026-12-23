//! Cockatiel soundboard module.
//!
//! Viewers spend points to play a whitelisted sound effect on the STREAMER'S
//! OWN machine — the audio twin of the fake-input module. Sounds live in
//! `sounds_dir`; root-level files belong to the `default` page, and each
//! subfolder is a page (e.g. `sounds/horror/airhorn.wav` -> page `horror`,
//! sound `airhorn`).
//!
//! Command: `!soundboard <name>` (bare when unique, or `page/name`). `!snd` is
//! kept as a backwards-compatible alias. `!soundboard list` shows pages and
//! sounds, and `!soundboard enable|disable <page>` toggles a page (mod+ by
//! default, configurable via `page_toggle_role`). Disabled pages reject their
//! sounds with a chat reply; enabled state persists in `<data_dir>/pages.json`.
//!
//! The engine gates the module (price / authority / min_rank) and charges the
//! viewer once for a sound trigger; this module must NOT deduct a second time
//! — it just plays the sound. Enable/disable are gated in-module by role.
//!
//! Playback rule: sounds play SERIALLY — only one at a time. Each viewer's
//! next sound waits until the current file has finished playing, then starts
//! immediately. An optional `cooldown_secs` in config adds a fixed pause
//! between plays on top of that (streamer-adjustable; default 0 = play the
//! moment the previous file ends).

use std::collections::BTreeMap;
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cockatiel_client::proto::container_for_engine::Payload as EnginePayload;
use cockatiel_client::proto::container_for_module::Payload as ModulePayload;
use cockatiel_client::proto::*;
use cockatiel_client::CockatielClient;
use futures_util::{SinkExt, StreamExt};
use prost::Message;
use rodio::{Decoder, OutputStream, OutputStreamHandle, Sink};
use serde::{Deserialize, Serialize};
use std::sync::mpsc;
use tokio::sync::Mutex as AsyncMutex;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tracing::{error, info, warn};
use tracing_subscriber::FmtSubscriber;

type WsWriteHalf = futures_util::stream::SplitSink<
    tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    WsMessage,
>;

const COMMAND_NAME: &str = "soundboard";
const DEFAULT_FLAG: &str = "!";
const LEGACY_COMMAND_NAME: &str = "snd";
const DEFAULT_PAGE: &str = "default";

// ── config ────────────────────────────────────────────────────────────────

/// The module's editable settings, persisted under config.json's flat
/// `module_specific` object (the convention every module uses).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
struct Config {
    /// How much score a viewer must spend to trigger a sound. Deducted from
    /// their CURRENT score by the engine's gate; the lifetime total is
    /// untouched.
    price: u32,
    /// The folder the streamer drops audio files into. Root-level files belong
    /// to the `default` page; subfolders are pages. Re-scanned every 5s, so a
    /// newly dropped file appears without a restart.
    #[serde(default = "default_sounds_dir")]
    sounds_dir: String,
    /// The single playback volume in [0, 1], applied AFTER normalisation, so
    /// every clip sounds the same loudness regardless of how the source file
    /// was recorded.
    #[serde(default = "default_volume")]
    volume: f32,
    /// Fixed pause (seconds) between plays. Default 0 = the next sound starts
    /// the moment the previous file finishes. Streamer-adjustable.
    #[serde(default)]
    cooldown_secs: u32,
    /// Minimum role allowed to run `!soundboard enable|disable <page>`.
    /// One of `mod`, `admin`, `owner`, `sponsor`, `user`; default `mod`.
    #[serde(default = "default_page_toggle_role")]
    page_toggle_role: String,
    /// Folder where persistent module state (`pages.json`) is stored.
    #[serde(default = "default_data_dir")]
    data_dir: String,
    /// Reconnect backoff bounds (seconds).
    reconnect_base_secs: u32,
    reconnect_max_secs: u32,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            price: 10_000,
            sounds_dir: default_sounds_dir(),
            volume: default_volume(),
            cooldown_secs: 0,
            page_toggle_role: default_page_toggle_role(),
            data_dir: default_data_dir(),
            reconnect_base_secs: 1,
            reconnect_max_secs: 30,
        }
    }
}

fn default_sounds_dir() -> String {
    "sounds".into()
}

/// Default volume: 30%. Better to start too quiet than too loud — the
/// streamer can raise it, but a blasting first sound is a bad first impression.
fn default_volume() -> f32 {
    0.3
}

fn default_page_toggle_role() -> String {
    "mod".into()
}

fn default_data_dir() -> String {
    "~/.cockatiel/soundboard".into()
}

/// The audio file extensions the soundboard accepts.
const SUPPORTED_EXTENSIONS: &[&str] = &["wav", "mp3", "flac", "ogg", "m4a", "aac"];

// ── pages / sound index ────────────────────────────────────────────────────

/// A resolved sound: its canonical page, display name and file path.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SoundEntry {
    page: String,
    name: String,
    path: PathBuf,
}

impl SoundEntry {
    /// `page/name`, except root/default-page sounds keep their bare name.
    fn display_name(&self) -> String {
        if self.page == DEFAULT_PAGE {
            self.name.clone()
        } else {
            format!("{}/{}", self.page, self.name)
        }
    }
}

/// Result of resolving a user-supplied sound query.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SoundLookup {
    Found(SoundEntry),
    Unknown,
    /// Bare name exists on more than one page; candidates are `page/name`.
    Ambiguous(Vec<String>),
}

/// All discovered sounds grouped by page (`page -> sound name -> path`).
#[derive(Debug, Clone, Default)]
struct SoundIndex {
    pages: BTreeMap<String, BTreeMap<String, PathBuf>>,
}

impl SoundIndex {
    fn insert(&mut self, page: String, name: String, path: PathBuf) {
        self.pages.entry(page).or_default().insert(name, path);
    }

    fn page_names(&self) -> Vec<String> {
        self.pages.keys().cloned().collect()
    }

    fn canonical_page(&self, page: &str) -> Option<String> {
        let page = page.trim();
        if page.is_empty() {
            return None;
        }
        if let Some(found) = self
            .pages
            .keys()
            .find(|key| key.eq_ignore_ascii_case(page))
        {
            return Some(found.clone());
        }
        // The default/root page is always addressable for toggling, even when
        // it currently has no files.
        if page.eq_ignore_ascii_case(DEFAULT_PAGE) {
            return Some(DEFAULT_PAGE.to_string());
        }
        None
    }

    fn lookup_page_sound(&self, page: &str, name: &str) -> Option<SoundEntry> {
        let canonical_page = self.canonical_page(page)?;
        let sounds = self.pages.get(&canonical_page)?;
        let found = sounds
            .keys()
            .find(|key| key.eq_ignore_ascii_case(name))?;
        Some(SoundEntry {
            page: canonical_page,
            name: found.clone(),
            path: sounds[found].clone(),
        })
    }

    fn resolve(&self, query: &str) -> SoundLookup {
        let query = query.trim();
        if query.is_empty() {
            return SoundLookup::Unknown;
        }
        if let Some((page, name)) = query.split_once('/') {
            return match self.lookup_page_sound(page, name) {
                Some(entry) => SoundLookup::Found(entry),
                None => SoundLookup::Unknown,
            };
        }

        let mut matches = Vec::new();
        for (page, sounds) in &self.pages {
            let Some((name, path)) = sounds
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(query))
            else {
                continue;
            };
            matches.push(SoundEntry {
                page: page.clone(),
                name: name.clone(),
                path: path.clone(),
            });
        }
        match matches.len() {
            0 => SoundLookup::Unknown,
            1 => SoundLookup::Found(matches.remove(0)),
            _ => SoundLookup::Ambiguous(
                matches.iter().map(SoundEntry::display_name).collect(),
            ),
        }
    }
}

/// Scan `sounds_dir`:
/// - root-level audio files -> `default` page
/// - direct subfolder audio files -> page named after the subfolder
///
/// Hidden files/folders (leading `.`) are skipped.
fn scan_sound_index(sounds_dir: &str) -> SoundIndex {
    let mut index = SoundIndex::default();
    let Ok(entries) = std::fs::read_dir(sounds_dir) else {
        return index;
    };
    let mut entries: Vec<_> = entries.flatten().collect();
    entries.sort_by_key(|e| e.file_name());

    for entry in entries {
        let path = entry.path();
        let Some(file_name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if file_name.starts_with('.') {
            continue;
        }
        if path.is_dir() {
            let page = file_name.to_string();
            for (stem, file_path) in scan_audio_files(&path) {
                index.insert(page.clone(), stem, file_path);
            }
        } else if path.is_file() {
            if let Some(stem) = audio_stem(&path) {
                index.insert(DEFAULT_PAGE.to_string(), stem, path);
            }
        }
    }
    index
}

/// Supported audio files directly inside `dir`, as `(stem, path)` sorted by
/// file name for deterministic collision handling.
fn scan_audio_files(dir: &Path) -> Vec<(String, PathBuf)> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut entries: Vec<_> = entries.flatten().collect();
    entries.sort_by_key(|e| e.file_name());
    let mut out = Vec::new();
    for entry in entries {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.starts_with('.') {
            continue;
        }
        if let Some(stem) = audio_stem(&path) {
            out.push((stem, path));
        }
    }
    out
}

fn audio_stem(path: &Path) -> Option<String> {
    let ext = path.extension().and_then(|e| e.to_str())?;
    if !SUPPORTED_EXTENSIONS.contains(&ext.to_ascii_lowercase().as_str()) {
        return None;
    }
    let name = path.file_name().and_then(|n| n.to_str())?;
    Some(
        path.file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or(name)
            .to_string(),
    )
}

/// Persistent enabled/disabled page state stored as `<data_dir>/pages.json`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
struct PagesState {
    #[serde(default)]
    disabled_pages: Vec<String>,
}

impl PagesState {
    fn is_disabled(&self, page: &str) -> bool {
        self.disabled_pages
            .iter()
            .any(|p| p.eq_ignore_ascii_case(page))
    }

    fn set_enabled(&mut self, page: &str, enabled: bool) {
        if enabled {
            self.disabled_pages
                .retain(|p| !p.eq_ignore_ascii_case(page));
        } else if !self.is_disabled(page) {
            self.disabled_pages.push(page.to_string());
        }
    }
}

fn expand_tilde(path: &str) -> String {
    if let Some(rest) = path.strip_prefix("~/") {
        if let Ok(home) = std::env::var("HOME") {
            return format!("{home}/{rest}");
        }
    } else if path == "~" {
        if let Ok(home) = std::env::var("HOME") {
            return home;
        }
    }
    path.to_string()
}

fn pages_path(config: &Config) -> PathBuf {
    let dir = config.data_dir.trim();
    let dir = if dir.is_empty() {
        default_data_dir()
    } else {
        expand_tilde(dir)
    };
    PathBuf::from(dir).join("pages.json")
}

fn load_pages_state(path: &Path) -> PagesState {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|data| serde_json::from_str(&data).ok())
        .unwrap_or_default()
}

fn save_pages_state(path: &Path, state: &PagesState) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
    }
    let json = serde_json::to_string_pretty(state).map_err(|e| e.to_string())?;
    let tmp = PathBuf::from(format!("{}.tmp", path.display()));
    std::fs::write(&tmp, json).map_err(|e| e.to_string())?;
    std::fs::rename(&tmp, path).map_err(|e| e.to_string())
}

// ── role gate ──────────────────────────────────────────────────────────────

/// User's platform role, from coarsest to most privileged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Role {
    User,
    Sponsor,
    Moderator,
    Admin,
    Owner,
}

/// Map a configured role name onto a level. Unknown values fail closed to
/// `Moderator` (same convention as the events module).
fn required_role_level(required: &str) -> Role {
    match required.trim().to_ascii_lowercase().as_str() {
        "owner" => Role::Owner,
        "admin" => Role::Admin,
        "mod" | "moderator" | "" => Role::Moderator,
        "sponsor" => Role::Sponsor,
        "user" | "viewer" | "everyone" => Role::User,
        _ => Role::Moderator,
    }
}

fn user_role(user_data: Option<&UserData>) -> Option<Role> {
    let u = user_data?;
    Some(if u.is_owner {
        Role::Owner
    } else if u.is_admin {
        Role::Admin
    } else if u.is_moderator {
        Role::Moderator
    } else if u.is_sponsor {
        Role::Sponsor
    } else {
        Role::User
    })
}

fn role_allows_toggle(user_data: Option<&UserData>, required: &str) -> bool {
    let Some(role) = user_role(user_data) else {
        return false;
    };
    role >= required_role_level(required)
}

fn role_requirement_description(required: &str) -> &'static str {
    match required_role_level(required) {
        Role::User => "any user",
        Role::Sponsor => "sponsors or higher",
        Role::Moderator => "moderators or higher",
        Role::Admin => "admins or higher",
        Role::Owner => "the owner",
    }
}

// ── command parsing ────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq)]
enum SbCommand {
    Trigger(String),
    Enable(String),
    Disable(String),
    List,
    Help,
}

fn parse_soundboard_command(args: &str) -> SbCommand {
    let trimmed = args.trim();
    if trimmed.is_empty() {
        return SbCommand::Help;
    }
    let mut parts = trimmed.splitn(2, char::is_whitespace);
    let first = parts.next().unwrap_or("");
    let rest = parts.next().unwrap_or("").trim();
    match first.to_ascii_lowercase().as_str() {
        "enable" => {
            if rest.is_empty() {
                SbCommand::Help
            } else {
                SbCommand::Enable(rest.to_string())
            }
        }
        "disable" => {
            if rest.is_empty() {
                SbCommand::Help
            } else {
                SbCommand::Disable(rest.to_string())
            }
        }
        "list" => SbCommand::List,
        "help" | "?" => SbCommand::Help,
        _ => SbCommand::Trigger(trimmed.to_string()),
    }
}

/// Legacy `!snd <name>` accepts the same trigger syntax plus `list`/`help`.
fn parse_legacy_command(args: &str) -> SbCommand {
    let trimmed = args.trim();
    if trimmed.is_empty() {
        return SbCommand::Help;
    }
    let first = trimmed.split_whitespace().next().unwrap_or("");
    match first.to_ascii_lowercase().as_str() {
        "list" => SbCommand::List,
        "help" | "?" => SbCommand::Help,
        _ => SbCommand::Trigger(trimmed.to_string()),
    }
}

fn soundboard_help(flag: &str) -> String {
    format!(
        "Soundboard: {flag}{cmd} <sound> (bare if unique, or page/sound) · \
{flag}{cmd} list · {flag}{cmd} enable <page> · {flag}{cmd} disable <page> · \
alias {flag}{legacy} <sound>",
        cmd = COMMAND_NAME,
        legacy = LEGACY_COMMAND_NAME,
    )
}

fn format_pages_list(index: &SoundIndex, state: &PagesState) -> String {
    if index.pages.is_empty() {
        return "soundboard has no sounds yet — add audio files (root or page subfolders) to the sounds folder"
            .into();
    }
    let mut parts = Vec::new();
    for (page, sounds) in &index.pages {
        let status = if state.is_disabled(page) {
            "disabled"
        } else {
            "enabled"
        };
        let names = sounds.keys().cloned().collect::<Vec<_>>().join(", ");
        parts.push(format!("{page} [{status}]: {names}"));
    }
    format!("Soundboard pages — {}", parts.join(" · "))
}

/// Gate + apply a page toggle, persisting on change. Returns the chat reply.
fn apply_page_toggle(
    user_data: Option<&UserData>,
    required_role: &str,
    page_input: &str,
    enable: bool,
    index: &SoundIndex,
    state: &mut PagesState,
    path: &Path,
) -> String {
    if !role_allows_toggle(user_data, required_role) {
        return format!(
            "you can't toggle soundboard pages — only {} can use enable/disable",
            role_requirement_description(required_role)
        );
    }
    let Some(page) = index.canonical_page(page_input) else {
        let pages = index.page_names();
        return if pages.is_empty() {
            format!("unknown soundboard page '{page_input}' — no pages found yet")
        } else {
            format!(
                "unknown soundboard page '{page_input}' — pages: {}",
                pages.join(", ")
            )
        };
    };
    let mut next = state.clone();
    next.set_enabled(&page, enable);
    if next == *state {
        return format!(
            "soundboard page '{page}' is already {}",
            if enable { "enabled" } else { "disabled" }
        );
    }
    match save_pages_state(path, &next) {
        Ok(()) => {
            *state = next;
            format!(
                "soundboard page '{page}' {}",
                if enable { "enabled" } else { "disabled" }
            )
        }
        Err(e) => format!("failed to save soundboard page state: {e}"),
    }
}

fn load_config(path: &Path) -> Config {
    let data = std::fs::read_to_string(path).unwrap_or_default();
    let existed = !data.trim().is_empty();
    let mut root: serde_json::Value =
        serde_json::from_str(&data).unwrap_or_else(|_| serde_json::json!({}));
    let specific = root
        .get("module_specific")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    let config: Config = serde_json::from_value(specific).unwrap_or_default();
    if existed && root.is_object() {
        backfill_config(path, &mut root, &config);
    }
    config
}

/// Add any missing `module_specific` keys without touching existing values or
/// unknown keys.
fn backfill_config(path: &Path, root: &mut serde_json::Value, config: &Config) {
    let Some(obj) = root.as_object_mut() else {
        return;
    };
    let Some(ms) = obj
        .entry("module_specific".to_string())
        .or_insert_with(|| serde_json::json!({}))
        .as_object_mut()
    else {
        return;
    };
    let defaults = [
        ("price", serde_json::json!(config.price)),
        ("sounds_dir", serde_json::json!(config.sounds_dir)),
        ("volume", serde_json::json!(config.volume)),
        ("cooldown_secs", serde_json::json!(config.cooldown_secs)),
        (
            "page_toggle_role",
            serde_json::json!(config.page_toggle_role),
        ),
        ("data_dir", serde_json::json!(config.data_dir)),
        (
            "reconnect_base_secs",
            serde_json::json!(config.reconnect_base_secs),
        ),
        (
            "reconnect_max_secs",
            serde_json::json!(config.reconnect_max_secs),
        ),
    ];
    let mut changed = false;
    for (key, value) in defaults {
        if !ms.contains_key(key) {
            ms.insert(key.to_string(), value);
            changed = true;
        }
    }
    if changed {
        if let Ok(body) = serde_json::to_string_pretty(root) {
            let _ = std::fs::write(path, body);
        }
    }
}

// ── the sound player (serial) ─────────────────────────────────────────────

/// A request to play a sound. `from` is the viewer's handle for chat
/// replies/logging.
struct PlayRequest {
    name: String,
    path: PathBuf,
    volume: f32,
    from: String,
}

/// Runs the serial playback loop: one sound at a time, next starts when the
/// current file has finished (plus an optional fixed cooldown).
fn spawn_player(rx: mpsc::Receiver<PlayRequest>, cooldown_secs: u32) {
    // rodio's OutputStream/Sink are not Send, so the player owns them on a
    // dedicated thread and blocks on the channel — serial by construction.
    std::thread::spawn(move || {
        let (_stream, handle) = match OutputStream::try_default() {
            Ok(pair) => pair,
            Err(e) => {
                error!("no audio output available: {e}");
                return;
            }
        };
        while let Ok(req) = rx.recv() {
            match play_one(&handle, &req.path, req.volume, &req.name, &req.from) {
                Ok(()) => info!("played '{}' for {}", req.name, req.from),
                Err(e) => error!("failed to play '{}': {e}", req.name),
            }
            if cooldown_secs > 0 {
                std::thread::sleep(Duration::from_secs(cooldown_secs as u64));
            }
        }
    });
}

/// The target integrated loudness (LUFS) every clip is normalised to before the
/// volume is applied. -14 LUFS is the common streaming/YouTube loudness target;
/// two files with wildly different recorded levels both end up here, so neither
/// blasts over the other.
const TARGET_LUFS: f32 = -14.0;

/// The max gain (dB) the normaliser may apply. A file measured far below the
/// target is brought up but clamped, so a near-silent clip can't be boosted
/// into distortion.
const MAX_GAIN_DB: f32 = 24.0;

/// Play one file at the given volume, NORMALISED to a target LUFS loudness.
/// The whole file is decoded, its integrated loudness measured with a
/// K-weighted ITU-R BS.1770 meter, and each sample scaled by
/// `10^((target - measured)/20) * volume`. A quiet recording and a loud one
/// both come out at the same loudness, then the volume is applied on top.
fn play_one(
    handle: &OutputStreamHandle,
    path: &Path,
    volume: f32,
    name: &str,
    from: &str,
) -> Result<(), String> {
    if !path.exists() {
        return Err(format!("file not found: {}", path.display()));
    }
    let file = std::fs::File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let source = Decoder::new(BufReader::new(file))
        .map_err(|e| format!("decode {}: {e}", path.display()))?;

    // Decode fully to interleaved f32, remembering the layout for both the
    // loudness measurement and the replay buffer.
    use rodio::source::Source;
    let channels = source.channels();
    let sample_rate = source.sample_rate();
    let samples: Vec<f32> = source.convert_samples().collect();
    if samples.is_empty() {
        return Err(format!("no audio samples in {}", path.display()));
    }

    // Measure integrated loudness (K-weighted, ITU-R BS.1770).
    let measured_lufs = measure_lufs(&samples, channels, sample_rate);
    let gain_db = (TARGET_LUFS - measured_lufs).clamp(-MAX_GAIN_DB, MAX_GAIN_DB);
    let gain = 10f32.powf(gain_db / 20.0);
    let volume = volume.clamp(0.0, 1.0);
    let scaled: Vec<f32> = samples.into_iter().map(|s| s * gain * volume).collect();
    info!(
        "normalising '{}': measured {measured_lufs:.1} LUFS -> {:.1} dB gain (volume {volume})",
        name,
        gain_db
    );
    let buf = rodio::buffer::SamplesBuffer::new(channels, sample_rate, scaled);

    let sink = Sink::try_new(handle).map_err(|e| format!("sink: {e}"))?;
    sink.set_volume(1.0); // gain + volume already baked into the samples
    sink.append(buf);
    // Block this task until the file has fully played.
    sink.sleep_until_end();
    let _ = from;
    Ok(())
}

/// Measure the integrated loudness (LUFS) of interleaved samples using a
/// K-weighted ITU-R BS.1770-4 meter.
fn measure_lufs(samples: &[f32], channels: u16, sample_rate: u32) -> f32 {
    use broadcast_loudness::{ChannelLayout, LoudnessMeter};
    let mut meter = match channels {
        1 => LoudnessMeter::new(sample_rate, ChannelLayout::Mono).ok(),
        _ => LoudnessMeter::new(sample_rate, ChannelLayout::Stereo).ok(),
    };
    let Some(meter) = meter.as_mut() else {
        return TARGET_LUFS; // meter unavailable -> assume on-target, no gain
    };
    let frames = samples.len() / channels.max(1) as usize;
    for f in 0..frames {
        let base = f * channels as usize;
        if channels == 1 {
            let _ = meter.push_f32(&[samples[base]]);
        } else {
            let l = samples[base];
            let r = samples[base + 1];
            let _ = meter.push_interleaved_f32(&[l], &[r]);
        }
    }
    meter.finish();
    let lufs = meter.integrated_lufs() as f32;
    // A very short / near-silent file has no gated loudness blocks and reports
    // -inf. Assume on-target (no gain) rather than boosting into distortion.
    if lufs.is_finite() {
        lufs
    } else {
        TARGET_LUFS
    }
}

// ── connection / message loop ─────────────────────────────────────────────

#[derive(Clone)]
struct Session {
    auth_token: String,
    module_name: String,
    instance_uuid7: String,
}

async fn send_container(write: &Arc<AsyncMutex<WsWriteHalf>>, container: ContainerForEngine) {
    let mut buf = Vec::new();
    if container.encode(&mut buf).is_ok() {
        let mut w = write.lock().await;
        let _ = w.send(WsMessage::Binary(buf)).await;
    }
}

/// Post a chat message to the platform the command came from.
async fn send_to_chat(
    write: &Arc<AsyncMutex<WsWriteHalf>>,
    s: &Session,
    msg: String,
    chat: &ChatMessage,
) {
    let Some(ud) = &chat.user_data else { return };
    let container = ContainerForEngine {
        version: 3,
        auth_token: s.auth_token.clone(),
        module_name: s.module_name.clone(),
        module_instance_uuid7: s.instance_uuid7.clone(),
        payload: Some(EnginePayload::SendToPlatforms(SendToPlatforms {
            msg,
            level: 0,
            module_uuid7: s.instance_uuid7.clone(),
            pid: String::new(),
            platform: chat.platform.clone(),
            actor_platform: chat.platform.clone(),
            actor_handle: ud.username.clone(),
            actor_uuid7: chat.user_uuid7.clone(),
            channel_id: chat.channel_id.clone(),
            ..Default::default()
        })),
    };
    send_container(write, container).await;
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let subscriber = FmtSubscriber::builder()
        .with_max_level(tracing::Level::INFO)
        .with_writer(std::io::stderr)
        .finish();
    tracing::subscriber::set_global_default(subscriber)
        .map_err(|e| format!("tracing init: {e}"))?;

    let config = load_config(Path::new("config.json"));

    let (play_tx, play_rx) = mpsc::channel::<PlayRequest>();
    spawn_player(play_rx, config.cooldown_secs);

    // Shared scan index: pages + sounds, refreshed periodically so a newly
    // dropped file (or page folder) appears without a restart.
    let sounds: Arc<Mutex<SoundIndex>> =
        Arc::new(Mutex::new(scan_sound_index(&config.sounds_dir)));
    {
        let sounds = Arc::clone(&sounds);
        let dir = config.sounds_dir.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                *sounds.lock().unwrap() = scan_sound_index(&dir);
            }
        });
    }

    let pages_file = pages_path(&config);
    let pages_state: Arc<Mutex<PagesState>> =
        Arc::new(Mutex::new(load_pages_state(&pages_file)));

    let cfg = config.clone();
    tokio::spawn(async move {
        session_loop(&cfg, play_tx, sounds, pages_state, pages_file).await;
    });

    loop {
        tokio::time::sleep(Duration::from_secs(3600)).await;
    }
}

async fn session_loop(
    config: &Config,
    play_tx: mpsc::Sender<PlayRequest>,
    sounds: Arc<Mutex<SoundIndex>>,
    pages_state: Arc<Mutex<PagesState>>,
    pages_file: PathBuf,
) {
    let mut backoff = config.reconnect_base_secs;
    loop {
        match run_session(
            config,
            play_tx.clone(),
            sounds.clone(),
            pages_state.clone(),
            pages_file.clone(),
        )
        .await
        {
            Ok(()) => {}
            Err(e) => error!("session error: {e}"),
        }
        warn!("engine disconnected — reconnecting in {backoff}s");
        tokio::time::sleep(Duration::from_secs(backoff as u64)).await;
        backoff = (backoff * 2).min(config.reconnect_max_secs.max(1));
    }
}

fn toggle_reply(
    user_data: Option<&UserData>,
    required_role: &str,
    page: &str,
    enable: bool,
    sounds: &Arc<Mutex<SoundIndex>>,
    pages_state: &Arc<Mutex<PagesState>>,
    pages_file: &Path,
) -> String {
    let index = sounds.lock().unwrap();
    let mut state = pages_state.lock().unwrap();
    apply_page_toggle(
        user_data,
        required_role,
        page,
        enable,
        &index,
        &mut state,
        pages_file,
    )
}

async fn run_session(
    config: &Config,
    play_tx: mpsc::Sender<PlayRequest>,
    sounds: Arc<Mutex<SoundIndex>>,
    pages_state: Arc<Mutex<PagesState>>,
    pages_file: PathBuf,
) -> Result<(), Box<dyn std::error::Error>> {
    let client = CockatielClient::connect("config.json").await?;
    let (write, read) = client.stream.split();
    let write_shared: Arc<AsyncMutex<WsWriteHalf>> = Arc::new(AsyncMutex::new(write));
    let session = Session {
        auth_token: client.auth_token.clone(),
        module_name: client.config.module_name.clone(),
        instance_uuid7: client.instance_uuid7.clone(),
    };

    // Register !soundboard and the legacy !snd alias so the engine routes both
    // commands to us.
    let commands = ContainerForEngine {
        version: 3,
        auth_token: session.auth_token.clone(),
        module_name: session.module_name.clone(),
        module_instance_uuid7: session.instance_uuid7.clone(),
        payload: Some(EnginePayload::Commands(Commands {
            commands: vec![
                Command {
                    command_name: COMMAND_NAME.to_string(),
                    command_flag: String::new(),
                    command_description: "play a sound by name (bare or page/name); !soundboard list | enable <page> | disable <page>".to_string(),
                    command_flags: vec![],
                    raw_args: String::new(),
                },
                Command {
                    command_name: LEGACY_COMMAND_NAME.to_string(),
                    command_flag: String::new(),
                    command_description: "backwards-compatible alias for !soundboard <sound> (also accepts list/help)".to_string(),
                    command_flags: vec![],
                    raw_args: String::new(),
                },
            ],
            alert_on_unknown_command: false,
        })),
    };
    send_container(&write_shared, commands).await;

    let required_role = config.page_toggle_role.clone();

    let s = session.clone();
    let mut read = read;
    loop {
        let Some(msg) = read.next().await else { break };
        let data = match msg {
            Ok(WsMessage::Binary(d)) => d,
            Ok(WsMessage::Close(_)) => break,
            Ok(_) => continue,
            Err(e) => {
                warn!("ws error: {e}");
                break;
            }
        };
        let Ok(container) = ContainerForModule::decode(data.as_ref()) else {
            continue;
        };

        match container.payload {
            Some(ModulePayload::AuthVerify(_)) => {
                let reply = ContainerForEngine {
                    version: 3,
                    auth_token: s.auth_token.clone(),
                    module_name: s.module_name.clone(),
                    module_instance_uuid7: s.instance_uuid7.clone(),
                    payload: Some(EnginePayload::AuthVerify(AuthVerify {
                        cur_auth: s.auth_token.clone(),
                    })),
                };
                send_container(&write_shared, reply).await;
            }
            Some(ModulePayload::MessagePreProcess(pre)) => {
                let MessagePreProcess { message_uuid7: uuid, raw_message, audio, audio_type } = pre;
                if !uuid.is_empty() {
                    let receipt = ContainerForEngine {
                        version: 3,
                        auth_token: s.auth_token.clone(),
                        module_name: s.module_name.clone(),
                        module_instance_uuid7: s.instance_uuid7.clone(),
                        payload: Some(EnginePayload::MessageAck(MessageAck {
                            message_uuid7: uuid.clone(),
                        })),
                    };
                    send_container(&write_shared, receipt).await;
                }
                // ACK the stage on EVERY path so the pipeline never stalls.
                let ack = ContainerForEngine {
                    version: 3,
                    auth_token: s.auth_token.clone(),
                    module_name: s.module_name.clone(),
                    module_instance_uuid7: s.instance_uuid7.clone(),
                    payload: Some(EnginePayload::MessagePreProcess(MessagePreProcess {
                        message_uuid7: uuid,
                        raw_message: raw_message.clone(),
                        audio,
                        audio_type,
                    })),
                };
                send_container(&write_shared, ack).await;

                let Some(chat) = &raw_message else { continue };
                let Some(cmd) = &chat.command else { continue };
                let is_new = cmd.command_name.eq_ignore_ascii_case(COMMAND_NAME);
                let is_legacy = cmd.command_name.eq_ignore_ascii_case(LEGACY_COMMAND_NAME);
                if !is_new && !is_legacy {
                    continue;
                }
                let flag = if cmd.command_flag.is_empty() {
                    DEFAULT_FLAG
                } else {
                    cmd.command_flag.as_str()
                };
                let args = cmd.raw_args.trim();
                let parsed = if is_new {
                    parse_soundboard_command(args)
                } else {
                    parse_legacy_command(args)
                };

                match parsed {
                    SbCommand::Help => {
                        send_to_chat(&write_shared, &s, soundboard_help(flag), chat).await;
                    }
                    SbCommand::List => {
                        let index = sounds.lock().unwrap().clone();
                        let state = pages_state.lock().unwrap().clone();
                        let reply = format_pages_list(&index, &state);
                        send_to_chat(&write_shared, &s, reply, chat).await;
                    }
                    SbCommand::Enable(page) => {
                        let reply = toggle_reply(
                            chat.user_data.as_ref(),
                            &required_role,
                            &page,
                            true,
                            &sounds,
                            &pages_state,
                            &pages_file,
                        );
                        send_to_chat(&write_shared, &s, reply, chat).await;
                    }
                    SbCommand::Disable(page) => {
                        let reply = toggle_reply(
                            chat.user_data.as_ref(),
                            &required_role,
                            &page,
                            false,
                            &sounds,
                            &pages_state,
                            &pages_file,
                        );
                        send_to_chat(&write_shared, &s, reply, chat).await;
                    }
                    SbCommand::Trigger(name) => {
                        // The ENGINE already gates this module: it skips the
                        // module entirely when the viewer can't afford the
                        // manifest `price` (and enforces `authority`/`min_rank`),
                        // so a message reaching us means the viewer was already
                        // charged. This module must not deduct a second time.
                        let lookup = sounds.lock().unwrap().resolve(&name);
                        match lookup {
                            SoundLookup::Unknown => {
                                send_to_chat(
                                    &write_shared,
                                    &s,
                                    format!("unknown sound '{name}' — the streamer hasn't put that in the sounds folder"),
                                    chat,
                                )
                                .await;
                            }
                            SoundLookup::Ambiguous(candidates) => {
                                send_to_chat(
                                    &write_shared,
                                    &s,
                                    format!(
                                        "ambiguous sound '{name}' — try: {}",
                                        candidates.join(", ")
                                    ),
                                    chat,
                                )
                                .await;
                            }
                            SoundLookup::Found(entry) => {
                                if pages_state.lock().unwrap().is_disabled(&entry.page) {
                                    send_to_chat(
                                        &write_shared,
                                        &s,
                                        format!(
                                            "the '{}' soundboard page is disabled — ask a mod to enable it with {flag}{COMMAND_NAME} enable {}",
                                            entry.page, entry.page
                                        ),
                                        chat,
                                    )
                                    .await;
                                    continue;
                                }
                                let sound_label = entry.display_name();
                                let handle = chat
                                    .user_data
                                    .as_ref()
                                    .map(|u| u.username.clone())
                                    .unwrap_or_default();
                                match play_tx.send(PlayRequest {
                                    name: sound_label.clone(),
                                    path: entry.path,
                                    volume: config.volume,
                                    from: handle.clone(),
                                }) {
                                    Ok(()) => {
                                        info!("queued sound '{}' for {}", sound_label, handle);
                                        send_to_chat(
                                            &write_shared,
                                            &s,
                                            format!("{handle} played {sound_label}!"),
                                            chat,
                                        )
                                        .await;
                                    }
                                    Err(_) => {
                                        error!("player queue closed — dropping sound '{}'", sound_label);
                                        send_to_chat(
                                            &write_shared,
                                            &s,
                                            format!("{handle}: the sound player isn't running"),
                                            chat,
                                        )
                                        .await;
                                    }
                                }
                            }
                        }
                    }
                }
            }
            Some(ModulePayload::MessageInProcess(process)) => {
                if !process.message_uuid7.is_empty() {
                    let receipt = ContainerForEngine {
                        version: 3,
                        auth_token: s.auth_token.clone(),
                        module_name: s.module_name.clone(),
                        module_instance_uuid7: s.instance_uuid7.clone(),
                        payload: Some(EnginePayload::MessageAck(MessageAck {
                            message_uuid7: process.message_uuid7.clone(),
                        })),
                    };
                    send_container(&write_shared, receipt).await;
                }
                let ack = ContainerForEngine {
                    version: 3,
                    auth_token: s.auth_token.clone(),
                    module_name: s.module_name.clone(),
                    module_instance_uuid7: s.instance_uuid7.clone(),
                    payload: Some(EnginePayload::MessageInProcess(MessageInProcess {
                        message_uuid7: process.message_uuid7,
                        raw_message: process.raw_message,
                        processed_message: process.processed_message,
                        abandon_message: process.abandon_message,
                        audio: process.audio,
                        audio_type: process.audio_type,
                    })),
                };
                send_container(&write_shared, ack).await;
            }
            Some(ModulePayload::Shutdown(_)) => {
                info!("Engine requested shutdown — exiting");
                std::process::exit(0);
            }
            _ => {}
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        let tmp = std::env::temp_dir().join(format!(
            "cockatiel-sb-{tag}-{}",
            uuid::Uuid::now_v7()
        ));
        std::fs::create_dir_all(&tmp).unwrap();
        tmp
    }

    fn mod_user() -> UserData {
        UserData { username: "mod".into(), is_moderator: true, ..Default::default() }
    }

    fn admin_user() -> UserData {
        UserData { username: "admin".into(), is_admin: true, ..Default::default() }
    }

    fn owner_user() -> UserData {
        UserData { username: "owner".into(), is_owner: true, ..Default::default() }
    }

    fn sponsor_user() -> UserData {
        UserData { username: "sponsor".into(), is_sponsor: true, ..Default::default() }
    }

    fn plain_user() -> UserData {
        UserData { username: "viewer".into(), ..Default::default() }
    }

    #[test]
    fn parse_soundboard_subcommands() {
        assert_eq!(
            parse_soundboard_command("airhorn"),
            SbCommand::Trigger("airhorn".into())
        );
        assert_eq!(
            parse_soundboard_command("horror/scream"),
            SbCommand::Trigger("horror/scream".into())
        );
        assert_eq!(
            parse_soundboard_command("enable horror"),
            SbCommand::Enable("horror".into())
        );
        assert_eq!(
            parse_soundboard_command("disable default"),
            SbCommand::Disable("default".into())
        );
        assert_eq!(parse_soundboard_command("list"), SbCommand::List);
        assert_eq!(parse_soundboard_command(""), SbCommand::Help);
        assert_eq!(parse_soundboard_command("help"), SbCommand::Help);
        assert_eq!(parse_soundboard_command("enable"), SbCommand::Help);
        assert_eq!(parse_soundboard_command("disable"), SbCommand::Help);
        // A sound literally named "enable" can still be addressed via a page.
        assert_eq!(
            parse_soundboard_command("default/enable"),
            SbCommand::Trigger("default/enable".into())
        );
        // Legacy alias parser.
        assert_eq!(
            parse_legacy_command("laugh"),
            SbCommand::Trigger("laugh".into())
        );
        assert_eq!(parse_legacy_command("list"), SbCommand::List);
        assert_eq!(parse_legacy_command(""), SbCommand::Help);
    }

    #[test]
    fn scan_groups_root_as_default_and_subfolders_as_pages() {
        let tmp = temp_dir("scan");
        std::fs::create_dir_all(tmp.join("horror")).unwrap();
        std::fs::create_dir_all(tmp.join("scifi")).unwrap();
        std::fs::create_dir_all(tmp.join(".hidden-page")).unwrap();
        for (rel, content) in [
            ("airhorn.wav", "x"),
            ("laugh.mp3", "x"),
            ("horror/scream.wav", "x"),
            ("horror/airhorn.flac", "x"),
            ("scifi/laser.ogg", "x"),
            ("scifi/note.txt", "x"),
            (".hidden.wav", "x"),
            (".hidden-page/secret.wav", "x"),
        ] {
            std::fs::write(tmp.join(rel), content).unwrap();
        }
        let index = scan_sound_index(tmp.to_str().unwrap());
        assert_eq!(index.page_names(), vec!["default", "horror", "scifi"]);
        assert_eq!(index.pages["default"].len(), 2);
        assert_eq!(index.pages["horror"].len(), 2);
        assert_eq!(index.pages["scifi"].len(), 1, "txt ignored");
        assert!(!index.pages.contains_key(".hidden-page"));
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn resolve_finds_bare_unique_and_page_qualified_and_reports_ambiguity() {
        let tmp = temp_dir("resolve");
        std::fs::create_dir_all(tmp.join("horror")).unwrap();
        std::fs::create_dir_all(tmp.join("scifi")).unwrap();
        for rel in [
            "airhorn.wav",
            "horror/scream.wav",
            "scifi/scream.wav",
            "horror/laugh.wav",
        ] {
            std::fs::write(tmp.join(rel), "x").unwrap();
        }
        let index = scan_sound_index(tmp.to_str().unwrap());

        // Bare, unique -> found on its page.
        let found = index.resolve("laugh");
        match found {
            SoundLookup::Found(entry) => {
                assert_eq!(entry.page, "horror");
                assert_eq!(entry.name, "laugh");
                assert_eq!(entry.display_name(), "horror/laugh");
            }
            other => panic!("expected found, got {other:?}"),
        }

        // Bare root sound -> default page and bare display name.
        match index.resolve("airhorn") {
            SoundLookup::Found(entry) => {
                assert_eq!(entry.page, DEFAULT_PAGE);
                assert_eq!(entry.display_name(), "airhorn");
            }
            other => panic!("expected found, got {other:?}"),
        }

        // Qualified lookup disambiguates.
        match index.resolve("scifi/scream") {
            SoundLookup::Found(entry) => {
                assert_eq!(entry.page, "scifi");
                assert_eq!(entry.name, "scream");
            }
            other => panic!("expected found, got {other:?}"),
        }

        // Bare duplicated name -> ambiguous with candidates.
        match index.resolve("scream") {
            SoundLookup::Ambiguous(candidates) => {
                assert_eq!(candidates, vec!["horror/scream", "scifi/scream"]);
            }
            other => panic!("expected ambiguous, got {other:?}"),
        }

        // Unknown and case-insensitive lookups.
        assert_eq!(index.resolve("nope"), SoundLookup::Unknown);
        assert!(matches!(
            index.resolve("HORROR/LAUGH"),
            SoundLookup::Found(entry) if entry.page == "horror" && entry.name == "laugh"
        ));
        assert_eq!(index.resolve("horror/nope"), SoundLookup::Unknown);
    }

    #[test]
    fn scan_returns_empty_for_a_missing_folder() {
        let index = scan_sound_index("/nonexistent/cockatiel/sounds");
        assert!(index.pages.is_empty());
    }

    #[test]
    fn role_gate_defaults_to_mod_and_is_configurable() {
        assert!(role_allows_toggle(Some(&mod_user()), "mod"));
        assert!(role_allows_toggle(Some(&admin_user()), "mod"));
        assert!(role_allows_toggle(Some(&owner_user()), "mod"));
        assert!(!role_allows_toggle(Some(&sponsor_user()), "mod"));
        assert!(!role_allows_toggle(Some(&plain_user()), "mod"));
        assert!(!role_allows_toggle(None, "user"), "missing user fails closed");

        assert!(role_allows_toggle(Some(&admin_user()), "admin"));
        assert!(!role_allows_toggle(Some(&mod_user()), "admin"));
        assert!(role_allows_toggle(Some(&owner_user()), "owner"));
        assert!(!role_allows_toggle(Some(&admin_user()), "owner"));
        assert!(role_allows_toggle(Some(&sponsor_user()), "sponsor"));
        assert!(!role_allows_toggle(Some(&plain_user()), "sponsor"));
        assert!(role_allows_toggle(Some(&plain_user()), "user"));

        // Typos fail closed to moderator.
        assert_eq!(required_role_level("typo"), Role::Moderator);
        assert!(!role_allows_toggle(Some(&plain_user()), "typo"));
        assert_eq!(
            role_requirement_description("mod"),
            "moderators or higher"
        );
        assert_eq!(role_requirement_description("owner"), "the owner");
    }

    #[test]
    fn toggle_rejects_non_mod_and_persists_enable_disable() {
        let tmp = temp_dir("toggle");
        let sounds_dir = tmp.join("sounds");
        std::fs::create_dir_all(sounds_dir.join("horror")).unwrap();
        std::fs::write(sounds_dir.join("horror").join("scream.wav"), "x").unwrap();
        std::fs::write(sounds_dir.join("airhorn.wav"), "x").unwrap();
        let index = scan_sound_index(sounds_dir.to_str().unwrap());
        let state_file = tmp.join("data").join("pages.json");
        let mut state = PagesState::default();

        // Non-mod denied with a reply saying who can toggle.
        let denied = apply_page_toggle(
            Some(&plain_user()),
            "mod",
            "horror",
            false,
            &index,
            &mut state,
            &state_file,
        );
        assert!(denied.contains("moderators or higher"), "reply: {denied}");
        assert!(!state.is_disabled("horror"));
        assert!(!state_file.exists(), "denied toggle must not write state");

        // Mod disables; state persists.
        let reply = apply_page_toggle(
            Some(&mod_user()),
            "mod",
            "horror",
            false,
            &index,
            &mut state,
            &state_file,
        );
        assert!(reply.contains("disabled"), "reply: {reply}");
        assert!(state.is_disabled("horror"));
        assert!(state_file.exists());
        let loaded = load_pages_state(&state_file);
        assert!(loaded.is_disabled("horror"));

        // Already disabled is idempotent.
        let again = apply_page_toggle(
            Some(&mod_user()),
            "mod",
            "horror",
            false,
            &index,
            &mut state,
            &state_file,
        );
        assert!(again.contains("already disabled"), "reply: {again}");

        // Root/default page can be toggled too.
        let reply = apply_page_toggle(
            Some(&admin_user()),
            "mod",
            "default",
            false,
            &index,
            &mut state,
            &state_file,
        );
        assert!(reply.contains("'default' disabled"), "reply: {reply}");
        assert!(state.is_disabled("default"));

        // Re-enable removes it from persisted disabled list.
        let reply = apply_page_toggle(
            Some(&owner_user()),
            "mod",
            "horror",
            true,
            &index,
            &mut state,
            &state_file,
        );
        assert!(reply.contains("enabled"), "reply: {reply}");
        assert!(!state.is_disabled("horror"));
        assert!(!load_pages_state(&state_file).is_disabled("horror"));

        // Unknown page rejected.
        let reply = apply_page_toggle(
            Some(&mod_user()),
            "mod",
            "nope",
            false,
            &index,
            &mut state,
            &state_file,
        );
        assert!(reply.contains("unknown soundboard page"), "reply: {reply}");

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn list_shows_pages_status_and_sounds() {
        let tmp = temp_dir("list");
        std::fs::create_dir_all(tmp.join("horror")).unwrap();
        std::fs::write(tmp.join("airhorn.wav"), "x").unwrap();
        std::fs::write(tmp.join("horror").join("scream.wav"), "x").unwrap();
        let index = scan_sound_index(tmp.to_str().unwrap());
        let mut state = PagesState::default();
        state.set_enabled("horror", false);

        let listing = format_pages_list(&index, &state);
        assert!(listing.contains("default [enabled]: airhorn"), "listing: {listing}");
        assert!(listing.contains("horror [disabled]: scream"), "listing: {listing}");

        let empty = format_pages_list(&SoundIndex::default(), &state);
        assert!(empty.contains("no sounds yet"));

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn sounds_parse_from_config() {
        let cfg: Config = serde_json::from_value(serde_json::json!({
            "sounds_dir": "my-sounds",
            "volume": 0.6,
            "cooldown_secs": 2,
            "page_toggle_role": "admin",
            "data_dir": "/tmp/sb"
        }))
        .unwrap_or_default();
        assert_eq!(cfg.sounds_dir, "my-sounds");
        assert_eq!(cfg.volume, 0.6);
        assert_eq!(cfg.cooldown_secs, 2);
        assert_eq!(cfg.page_toggle_role, "admin");
        assert_eq!(cfg.data_dir, "/tmp/sb");
        // Defaults when absent.
        let def = Config::default();
        assert_eq!(def.sounds_dir, "sounds");
        assert_eq!(def.volume, 0.3, "default volume is 30% — quiet-first");
        assert_eq!(def.page_toggle_role, "mod");
        assert_eq!(def.data_dir, "~/.cockatiel/soundboard");
    }

    #[test]
    fn config_backfills_missing_keys_without_clobbering() {
        let tmp = temp_dir("config");
        let path = tmp.join("config.json");
        std::fs::write(
            &path,
            serde_json::json!({
                "port": 9734,
                "module_specific": { "volume": 0.5 }
            })
            .to_string(),
        )
        .unwrap();
        let cfg = load_config(&path);
        assert_eq!(cfg.volume, 0.5);
        assert_eq!(cfg.page_toggle_role, "mod");
        let root: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(root["port"], 9734);
        assert_eq!(root["module_specific"]["volume"], 0.5);
        assert_eq!(root["module_specific"]["page_toggle_role"], "mod");
        assert_eq!(
            root["module_specific"]["data_dir"],
            "~/.cockatiel/soundboard"
        );
        assert!(
            root["module_specific"].get("command_flag").is_none(),
            "legacy command_flag must not be backfilled"
        );
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn volume_clamps_to_unit_range() {
        let cfg = Config { volume: 3.0, ..Config::default() };
        assert_eq!(cfg.volume.clamp(0.0, 1.0), 1.0);
        let cfg = Config { volume: -1.0, ..Config::default() };
        assert_eq!(cfg.volume.clamp(0.0, 1.0), 0.0);
    }

    #[test]
    fn loudness_meter_ranks_louder_files_higher() {
        // A full-scale sine measures louder than the same sine at 10% amplitude.
        let sr = 48_000u32;
        let n = 1_000_000; // ~21s, enough for gated blocks
        let loud: Vec<f32> = (0..n).map(|i| (i as f32 * 0.1).sin() * 0.9).collect();
        let quiet: Vec<f32> = (0..n).map(|i| (i as f32 * 0.1).sin() * 0.05).collect();
        let loud_lufs = measure_lufs(&loud, 1, sr);
        let quiet_lufs = measure_lufs(&quiet, 1, sr);
        assert!(
            loud_lufs > quiet_lufs,
            "louder file should measure higher: loud={loud_lufs:.1} quiet={quiet_lufs:.1}"
        );
        // Both finite and in a sane range (not -inf, not absurd).
        assert!(loud_lufs.is_finite() && quiet_lufs.is_finite());
        assert!(loud_lufs > -40.0 && loud_lufs < 0.0);
    }

    #[test]
    fn loudness_measurement_is_stable_for_silent_or_short_input() {
        // Empty / near-silent input must not panic or return -inf.
        assert!(measure_lufs(&[], 1, 44_100).is_finite());
        let silent = vec![0.0f32; 1000];
        assert!(measure_lufs(&silent, 1, 44_100).is_finite());
    }
}
