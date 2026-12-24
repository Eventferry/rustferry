//! What the SQL stores share: identifier checks, status codes and row decoding.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::types::BoxError;

// Statuses a late acknowledgement may still change: pending and processing. A relay that
// stalled past the claim timeout must not resurrect a row another relay already finished.
pub(crate) const LIVE_STATUSES: &str = "0, 1";
pub(crate) const DONE: i16 = 2;
pub(crate) const FAILED: i16 = 3;
pub(crate) const DEAD: i16 = 4;

pub(crate) type TraceInjector = Arc<dyn Fn(&mut BTreeMap<String, String>) + Send + Sync>;

/// A table or channel name that is not a plain SQL identifier.
#[derive(Debug, Clone, thiserror::Error)]
#[error("invalid identifier {0:?}: must match ^[a-zA-Z_][a-zA-Z0-9_]*$")]
pub struct InvalidIdentifier(pub String);

/// Every name interpolated into SQL passes through here first.
pub(crate) fn check_identifier(name: &str) -> Result<&str, InvalidIdentifier> {
    let mut chars = name.chars();
    let valid = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if valid {
        Ok(name)
    } else {
        Err(InvalidIdentifier(name.to_owned()))
    }
}

pub(crate) fn decode_json(
    payload: &str,
    headers: Option<&str>,
) -> Result<(serde_json::Value, BTreeMap<String, String>), BoxError> {
    let headers = match headers {
        Some(text) => decode_headers(serde_json::from_str(text)?)?,
        None => BTreeMap::new(), // SQL NULL, as `headers ?? {}` in TypeScript
    };
    Ok((serde_json::from_str(payload)?, headers))
}

/// A header value that is not a string becomes its JSON text; JSON `null` means no headers.
fn decode_headers(value: serde_json::Value) -> Result<BTreeMap<String, String>, BoxError> {
    use serde_json::Value;
    match value {
        Value::Null => Ok(BTreeMap::new()),
        Value::Object(map) => Ok(map
            .into_iter()
            .map(|(k, v)| match v {
                Value::String(s) => (k, s),
                other => (k, text(crate::json::to_js_json(&other))),
            })
            .collect()),
        _ => Err("headers is not a JSON object".into()),
    }
}

pub(crate) fn text(bytes: Vec<u8>) -> String {
    // The writer emits valid UTF-8 only.
    String::from_utf8_lossy(&bytes).into_owned()
}
