use napi::{Error, Result, Status};
use napi_derive::napi;

/// Compact a JSON request and return the result as JSON text.
#[napi]
pub fn compact(request_json: String) -> Result<String> {
    ctx_reap_core::compact_json(&request_json)
        .map_err(|error| Error::new(Status::InvalidArg, error.to_string()))
}
