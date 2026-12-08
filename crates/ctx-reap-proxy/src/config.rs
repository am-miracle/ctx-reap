use std::net::SocketAddr;

use serde::Deserialize;
use url::Url;

#[derive(Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    #[default]
    Off,
    ClosedExchanges,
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
        }
    }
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
