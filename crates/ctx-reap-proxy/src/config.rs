use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use ctx_reap_core::outline::OutlineLimits;
use ctx_reap_core::projection::AdvancePolicy;
use ctx_reap_core::recall::RecallLimits;

use serde::Deserialize;
use url::Url;

#[derive(Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    #[default]
    Off,
    ClosedExchanges,
    Epochs,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub listen: SocketAddr,
    pub upstream_base_url: Url,
    pub max_request_bytes: usize,
    pub collection: Collection,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Collection {
    pub mode: Mode,
    pub min_tool_output_bytes: usize,
    pub retain_recent_exchanges: usize,
    pub epochs: Epochs,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Epochs {
    pub owner_key_path: Option<PathBuf>,
    pub database_path: Option<PathBuf>,
    /// keeps each output a receipt replaces in the database
    pub archive_outputs: bool,
    /// sends Python, TypeScript and Rust source outputs as outlines; requires archive_outputs
    pub outline_sources: bool,
    pub outline_max_source_bytes: usize,
    pub outline_max_parse_ms: u64,
    /// sends other archived outputs as summaries of their exact first, last and
    /// failure lines; requires archive_outputs
    pub summarize_outputs: bool,
    /// offers the ctx_reap_recall tool; requires archive_outputs
    pub recall_tool: bool,
    pub recall_max_scan_bytes: usize,
    pub recall_max_lines: usize,
    pub recall_max_result_tokens: usize,
    pub recall_max_rounds: usize,
    /// zero keeps branches forever
    pub retain_branches_secs: u64,
    pub high_watermark_tokens: u64,
    pub low_watermark_tokens: u64,
    pub min_reduction_tokens: u64,
    pub cache_retention_secs: u64,
    pub cached_token_cost_percent: u64,
    pub payback_requests: u64,
    /// sends a pressure advance's request on the cached projection, then caches the
    /// new one with a one-token request after the response
    pub warm_advances: bool,
    /// appends archived source that a new user message names by path to that message;
    /// requires archive_outputs
    pub restore_named_sources: bool,
    pub restore_max_tokens: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([127, 0, 0, 1], 8080)),
            upstream_base_url: Url::parse("https://api.openai.com/v1").expect("valid default URL"),
            max_request_bytes: 16 * 1024 * 1024,
            collection: Collection::default(),
        }
    }
}

impl Default for Collection {
    fn default() -> Self {
        Self {
            mode: Mode::Off,
            min_tool_output_bytes: 1024,
            retain_recent_exchanges: 1,
            epochs: Epochs::default(),
        }
    }
}

impl Default for Epochs {
    fn default() -> Self {
        let limits = RecallLimits::default();
        let outline = OutlineLimits::default();
        Self {
            owner_key_path: None,
            database_path: None,
            archive_outputs: false,
            outline_sources: false,
            summarize_outputs: false,
            outline_max_source_bytes: outline.max_source_bytes,
            outline_max_parse_ms: outline.max_parse_time.as_millis() as u64,
            recall_tool: false,
            recall_max_scan_bytes: limits.max_scan_bytes,
            recall_max_lines: limits.max_lines,
            recall_max_result_tokens: limits.max_result_tokens,
            recall_max_rounds: limits.max_rounds,
            retain_branches_secs: 7 * 24 * 60 * 60,
            high_watermark_tokens: 100_000,
            low_watermark_tokens: 60_000,
            min_reduction_tokens: 2_000,
            cache_retention_secs: 300,
            cached_token_cost_percent: 10,
            payback_requests: 20,
            warm_advances: false,
            restore_named_sources: false,
            restore_max_tokens: 2_000,
        }
    }
}

impl Epochs {
    pub fn policy(&self) -> Result<AdvancePolicy, &'static str> {
        if self.recall_tool && !self.archive_outputs {
            return Err("recall_tool requires archive_outputs");
        }
        if self.outline_sources && !self.archive_outputs {
            return Err("outline_sources requires archive_outputs");
        }
        if self.summarize_outputs && !self.archive_outputs {
            return Err("summarize_outputs requires archive_outputs");
        }
        if self.restore_named_sources && !self.archive_outputs {
            return Err("restore_named_sources requires archive_outputs");
        }
        if self.low_watermark_tokens > self.high_watermark_tokens {
            return Err("low_watermark_tokens must not exceed high_watermark_tokens");
        }
        if self.cached_token_cost_percent > 100 {
            return Err("cached_token_cost_percent must be at most 100");
        }
        Ok(AdvancePolicy {
            high_watermark: self.high_watermark_tokens,
            low_watermark: self.low_watermark_tokens,
            min_reduction: self.min_reduction_tokens,
            cache_retention: Duration::from_secs(self.cache_retention_secs),
            cached_token_cost_percent: self.cached_token_cost_percent,
            payback_requests: self.payback_requests,
        })
    }

    /// defaults to `owner.key` beside the database
    pub fn owner_key_path(&self) -> Result<PathBuf, &'static str> {
        match &self.owner_key_path {
            Some(path) => Ok(path.clone()),
            None => Ok(self.database_path()?.with_file_name("owner.key")),
        }
    }

    pub fn database_path(&self) -> Result<PathBuf, &'static str> {
        state_path(self.database_path.as_ref(), "projections.sqlite3")
    }

    pub fn outline_limits(&self) -> Option<OutlineLimits> {
        self.outline_sources.then(|| OutlineLimits {
            max_source_bytes: self.outline_max_source_bytes,
            max_parse_time: Duration::from_millis(self.outline_max_parse_ms),
            ..OutlineLimits::default()
        })
    }

    pub fn recall_limits(&self) -> RecallLimits {
        RecallLimits {
            max_scan_bytes: self.recall_max_scan_bytes,
            max_lines: self.recall_max_lines,
            max_result_tokens: self.recall_max_result_tokens,
            max_rounds: self.recall_max_rounds,
        }
    }

    pub fn restore_tokens(&self) -> Option<usize> {
        self.restore_named_sources
            .then_some(self.restore_max_tokens)
    }

    pub fn branch_retention(&self) -> Option<Duration> {
        (self.retain_branches_secs > 0).then(|| Duration::from_secs(self.retain_branches_secs))
    }
}

/// defaults to `ctx-reap/<file>` under the XDG state directory
fn state_path(configured: Option<&PathBuf>, file: &str) -> Result<PathBuf, &'static str> {
    if let Some(path) = configured {
        return Ok(path.clone());
    }
    let state = std::env::var_os("XDG_STATE_HOME")
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".local/state")))
        .ok_or("set the collection.epochs paths, XDG_STATE_HOME, or HOME")?;
    Ok(state.join("ctx-reap").join(file))
}

impl Config {
    pub fn upstream_base(&self) -> Result<Url, &'static str> {
        let mut url = self.upstream_base_url.clone();
        if !matches!(url.scheme(), "http" | "https")
            || !url.has_host()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(
                "upstream_base_url must be an HTTP(S) base URL without credentials, query, or fragment",
            );
        }
        url.path_segments_mut()
            .map_err(|_| "upstream_base_url must support path segments")?
            .pop_if_empty();
        Ok(url)
    }
}
