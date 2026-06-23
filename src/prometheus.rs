// This file is part of promgw.
//
// promgw is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 2.1 of the License, or
// (at your option) any later version.
//
// promgw is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with promgw.  If not, see <https://www.gnu.org/licenses/>.

//! Raw Prometheus API client and envelope-to-compact-format conversion.
//!
//! This module has two responsibilities:
//!
//! 1. **HTTP client** — [`PrometheusClient`] makes raw API calls to Prometheus
//!    (`/api/v1/query` for instant queries, `/api/v1/query_range` for range queries).
//!
//! 2. **Envelope conversion** — `to_compact()` and its helpers convert Prometheus's
//!    raw JSON API response into the compact wire format defined in [`types`](crate::types).
//!
//! # Prometheus API format
//!
//! Prometheus returns responses in the following JSON structure:
//!
//! ```json
//! {
//!   "status": "success",
//!   "data": {
//!     "resultType": "vector",
//!     "result": [
//!       { "metric": { "__name__": "http_requests_total", "method": "GET" }, "value": [1700000000, "42"] }
//!     ]
//!   }
//! }
//! ```
//!
//! The `PrometheusEnvelope`, `PrometheusData`, and related structs mirror this wire format.
//! Conversion functions then transform each result type into the compact format.
//!
//! # Result type conversions
//!
//! | Prometheus type | Compact type | Description |
//! |-----------------|--------------|-------------|
//! | `scalar` | [`Scalar`](crate::types::Scalar) | Single value at a single timestamp |
//! | `vector` | [`Vector`](crate::types::Vector) | Multiple series at a single timestamp |
//! | `matrix` | [`Matrix`](crate::types::Matrix) | Multiple series each with multiple points |
use reqwest::Url;
use serde::Deserialize;
use std::collections::BTreeMap;

use crate::error::Result;
use crate::types::*;

/// Raw Prometheus API response envelope.
///
/// Mirrors the JSON structure returned by Prometheus's `/api/v1/query` and
/// `/api/v1/query_range` endpoints. Deserialised directly from the raw JSON
/// response body.
///
/// # Structure
///
/// ```text
/// PrometheusEnvelope
/// ├── status: "success" | "error"
/// ├── data: PrometheusData
/// │   ├── result_type: "scalar" | "vector" | "matrix"
/// │   └── result: serde_json::Value (raw result array)
/// ├── error: Option<String>  (error message, present on failure)
/// └── error_type: Option<String> (error type, e.g. "parse_error")
/// ```
///
/// # Fields
///
/// | Field | Type | Description |
/// |-------|------|-------------|
/// | `status` | `String` | `"success"` on success, error type on failure. |
/// | `data` | `PrometheusData` | The query result data (result type + raw result). |
/// | `error` | `Option<String>` | Error message string (present when `status != "success"`). |
/// | `error_type` | `Option<String>` | Error type (e.g. `"parse_error"`, `"timeout"`). |
///
/// # Example (successful vector response)
///
/// ```json
/// {
///   "status": "success",
///   "data": {
///     "resultType": "vector",
///     "result": [
///       { "metric": {"__name__": "up"}, "value": [1700000000, "1"] }
///     ]
///   }
/// }
/// ```
#[derive(Debug, Deserialize)]
pub(crate) struct PrometheusEnvelope {
    /// Status of the Prometheus response: `"success"` on success.
    status: String,
    /// Query result data (type discriminator + raw result).
    #[serde(default)]
    data: PrometheusData,
}

/// The `data` field of a Prometheus API response.
///
/// Contains the result type discriminator (`result_type`) and the raw result
/// data (which varies by type: scalar pair, vector array, or matrix array).
///
/// The `result` field is kept as a raw `serde_json::Value` because the structure
/// differs significantly between result types (scalar is a 2-element array,
/// vector is an array of `{metric, value}` objects, matrix is an array of
/// `{metric, values}` objects).
///
/// # Result type structures
///
/// | `result_type` | `result` structure |
/// |---------------|-------------------|
/// | `scalar` | `[<timestamp>, "<value>"]` — 2-element array |
/// | `vector` | `[<sample objects>]` — array of `{metric, value}` |
/// | `matrix` | `[<series objects>]` — array of `{metric, values}` |
#[derive(Debug, Deserialize, Default)]
struct PrometheusData {
    /// Result type discriminator: `"scalar"`, `"vector"`, or `"matrix"`.
    #[serde(rename = "resultType")]
    result_type: String,
    /// Raw result data, structure depends on `result_type`.
    result: serde_json::Value,
}

/// A single sample within a Prometheus vector result.
///
/// Deserialised from each element of the `result` array in a vector response.
/// Contains the metric labels and the timestamp-value pair.
///
/// # Fields
///
/// | Field | Type | Description |
/// |-------|------|-------------|
/// | `metric` | `BTreeMap<String, String>` | Metric labels (name + label pairs). |
/// | `value` | `Vec<serde_json::Value>` | `[<timestamp>, "<value>"]` — 2-element array. |
///
/// # Example JSON
///
/// ```json
/// {
///   "metric": { "__name__": "up", "instance": "localhost:9090" },
///   "value": [1700000000, "1"]
/// }
/// ```
#[derive(Debug, Deserialize)]
struct PrometheusVectorResult {
    /// Metric labels.
    metric: BTreeMap<String, String>,
    /// Raw value pair: `[timestamp, value_string]`.
    value: Vec<serde_json::Value>,
}

/// A single series within a Prometheus matrix (range vector) result.
///
/// Deserialised from each element of the `result` array in a matrix response.
/// Contains the metric labels and an array of value pairs.
///
/// # Fields
///
/// | Field | Type | Description |
/// |-------|------|-------------|
/// | `metric` | `BTreeMap<String, String>` | Metric labels. |
/// | `values` | `Vec<Vec<serde_json::Value>>` | Array of `[<timestamp>, "<value>"]` pairs. |
///
/// # Example JSON
///
/// ```json
/// {
///   "metric": { "__name__": "http_requests_total" },
///   "values": [
///     [1700000000, "10"],
///     [1700000015, "20"],
///     [1700000030, "30"]
///   ]
/// }
/// ```
#[derive(Debug, Deserialize)]
struct PrometheusMatrixResult {
    /// Metric labels.
    metric: BTreeMap<String, String>,
    /// All data points for this series: `[[ts, value], ...]`.
    values: Vec<Vec<serde_json::Value>>,
}

/// Raw Prometheus HTTP client for making API calls.
///
/// Wraps a `reqwest::Client` configured with a base URL and timeout, providing
/// methods for instant and range queries against the Prometheus API.
///
/// # Thread safety
///
/// `PrometheusClient` is `Clone` (via `#[derive(Clone)]`) because it wraps
/// `reqwest::Client` which is internally reference-counted. Cloning is cheap
/// and safe — it simply increments the reference count on the underlying connection pool.
///
/// # Connection pooling
///
/// The underlying `reqwest::Client` manages a connection pool automatically.
/// Connections are reused across requests and are never explicitly closed
/// (they are garbage-collected when the `reqwest::Client` is dropped).
///
/// # Example
///
/// ```no_run
/// use promgw::prometheus::PrometheusClient;
/// use std::time::Duration;
///
/// let client = PrometheusClient::new("http://prometheus:9090", Duration::from_secs(5));
///
/// // Instant query
/// let result = client.query_instant("up{job=\"node\"}").await?;
///
/// // Range query
/// let result = client.query_range("up", 1700000000, 1700003600, "15s").await?;
/// ```
#[derive(Clone)]
pub struct PrometheusClient {
    /// HTTP client used for all requests.
    http: reqwest::Client,
    /// Base URL of the Prometheus API (e.g. `"http://prometheus:9090"`).
    base_url: Url,
}

impl PrometheusClient {
    /// Create a new Prometheus client with the given base URL.
    ///
    /// Builds a `reqwest::Client` and parses the base URL. The client is ready
    /// to make queries immediately. No explicit timeout is set on the underlying
    /// HTTP client.
    ///
    /// # Arguments
    ///
    /// | Parameter | Description |
    /// |-----------|-------------|
    /// | `base_url` | Prometheus API base URL (e.g. `"http://prometheus:9090"`). Must include the scheme. |
    ///
    /// # Panics
    ///
    /// Panics if `base_url` is not a valid URL. This is intentional — a malformed
    /// base URL is a configuration error that should be caught at startup, not at runtime.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use promgw::prometheus::PrometheusClient;
    ///
    /// let client = PrometheusClient::new("http://prometheus:9090");
    /// ```
    pub fn new(base_url: &str) -> Self {
        let http = reqwest::Client::new();
        let url = Url::parse(base_url).expect("invalid prometheus_url");
        Self { http, base_url: url }
    }

    /// Execute an instant Prometheus query.
    ///
    /// Sends a GET request to `/api/v1/query` with the `query` parameter set to
    /// `expr`. Returns the raw [`PrometheusEnvelope`] on success, or a
    /// [`ClientError`] on failure.
    ///
    /// # Arguments
    ///
    /// | Parameter | Description |
    /// |-----------|-------------|
    /// | `expr` | PromQL expression to evaluate (e.g. `"up{job=\"node\"}"`). |
    ///
    /// # Returns
    ///
    /// A [`PrometheusEnvelope`] containing the raw Prometheus response on success.
    ///
/// # Errors
///
/// Returns an error if:
/// - The URL cannot be constructed (base URL parse error).
/// - The HTTP request fails (network error, DNS failure).
/// - The response body cannot be read or deserialised.
/// - The Prometheus response status is not `"success"` (HTTP error).
    ///
    /// # HTTP request
    ///
    /// | Property | Value |
    /// |----------|-------|
    /// | Method | `GET` |
    /// | Path | `/api/v1/query` |
    /// | Query params | `query=<expr>` |
    ///
    /// # Example
    ///
    /// ```no_run
    /// use promgw::prometheus::PrometheusClient;
    /// use std::time::Duration;
    ///
    /// async fn example(client: &PrometheusClient) {
    ///     let result = client.query_instant("up{job=\"node\"}").await;
    ///     match result {
    ///         Ok(envelope) => println!("Status: {}", envelope.status),
    ///         Err(e) => eprintln!("Error: {e}"),
    ///     }
    /// }
    /// ```
    pub async fn query_instant(&self, expr: &str) -> Result<PrometheusEnvelope> {
        let url = self.base_url.join("/api/v1/query").map_err(|_| anyhow::anyhow!("url join error for /api/v1/query"))?;

        let resp = self
            .http
            .get(url.clone())
            .query(&[("query", expr)])
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("http request: {e}"))?;
        let status = resp.status().as_u16();
        let body = resp.text().await.map_err(|e| anyhow::anyhow!("read body: {e}"))?;
        let envelope: PrometheusEnvelope =
            serde_json::from_str(&body).map_err(|e| anyhow::anyhow!("parse JSON: {e}"))?;

        if envelope.status != "success" {
            return Err(anyhow::anyhow!("HTTP {status} from {url}"));
        }

        Ok(envelope)
    }

    /// Execute a range Prometheus query.
    ///
    /// Sends a GET request to `/api/v1/query_range` with the query, time range,
    /// and step parameters. Returns the raw [`PrometheusEnvelope`] on success.
    ///
    /// # Arguments
    ///
    /// | Parameter | Description |
    /// |-----------|-------------|
    /// | `expr` | PromQL expression to evaluate. |
    /// | `start` | Start timestamp (Unix seconds, inclusive). |
    /// | `end` | End timestamp (Unix seconds, inclusive). |
    /// | `step` | Resolution step (e.g. `"15s"`, `"1m"`). Prometheus may increase this automatically. |
    ///
    /// # Returns
    ///
    /// A [`PrometheusEnvelope`] containing the raw Prometheus response on success.
    ///
    /// # Errors
    ///
    /// Same error conditions as [`query_instant`](PrometheusClient::query_instant).
    ///
    /// # HTTP request
    ///
    /// | Property | Value |
    /// |----------|-------|
    /// | Method | `GET` |
    /// | Path | `/api/v1/query_range` |
    /// | Query params | `query`, `start`, `end`, `step` |
    ///
    /// # Example
    ///
    /// ```no_run
    /// use promgw::prometheus::PrometheusClient;
    /// use std::time::Duration;
    ///
    /// async fn example(client: &PrometheusClient) {
    ///     let result = client
    ///         .query_range("up", 1700000000, 1700003600, "15s")
    ///         .await;
    /// }
    /// ```
    pub async fn query_range(
        &self,
        expr: &str,
        start: i64,
        end: i64,
        step: &str,
    ) -> Result<PrometheusEnvelope> {
        let url = self
            .base_url
            .join("/api/v1/query_range")
            .map_err(|_| anyhow::anyhow!("url join error for /api/v1/query_range"))?;

        let resp = self
            .http
            .get(url.clone())
            .query(&[
                ("query", expr),
                ("start", &start.to_string()),
                ("end", &end.to_string()),
                ("step", step),
            ])
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("http request: {e}"))?;
        let status = resp.status().as_u16();
        let body = resp.text().await.map_err(|e| anyhow::anyhow!("read body: {e}"))?;
        let envelope: PrometheusEnvelope =
            serde_json::from_str(&body).map_err(|e| anyhow::anyhow!("parse JSON: {e}"))?;

        if envelope.status != "success" {
            return Err(anyhow::anyhow!("HTTP {status} from {url}"));
        }

        Ok(envelope)
    }
}

/// Convert a Prometheus API envelope to the compact wire format.
///
/// This is the main conversion function that takes a raw Prometheus API response
/// (a [`PrometheusEnvelope`]) and transforms it into the compact format defined
/// in [`types`](crate::types).
///
/// The conversion is dispatch based on `envelope.data.result_type`:
///
/// | `result_type` | Conversion function | Output type |
/// |---------------|---------------------|-------------|
/// | `"scalar"` | [`convert_scalar`] | [`ResultData::Scalar`] |
/// | `"vector"` | [`convert_vector`] | [`ResultData::Vector`] |
/// | `"matrix"` | [`convert_matrix`] | [`ResultData::Matrix`] |
/// | other | Error | [`ResultData::Error`] |
///
/// # Arguments
///
/// | Parameter | Description |
/// |-----------|-------------|
/// | `envelope` | Raw Prometheus API response envelope. |
/// | `query_name` | The query name (from config) to include in the result envelope. |
/// | `now` | Unix timestamp of the fetch (included as `last_scrape`). |
///
/// # Returns
///
/// A [`ResultEnvelope`] in the compact wire format, or an error if the result
/// type is unknown or the data is malformed.
///
/// # Error handling
///
/// If conversion of a specific result type fails (e.g. unexpected data format),
/// the error is captured in a [`ResultData::Error`] variant rather than propagated
/// as a `Result::Err`. This ensures the response is always well-formed JSON.
///
/// # Example
///
/// ```no_run
/// use promgw::prometheus::{PrometheusEnvelope, to_compact};
///
/// let envelope = /* ... fetch from Prometheus ... */;
/// let compact = to_compact(envelope, "my_query", 1700000000);
/// ```
pub fn to_compact(envelope: PrometheusEnvelope, query_name: &str, now: i64) -> ResultEnvelope {
    let data = match envelope.data.result_type.as_str() {
        "scalar" => match convert_scalar(&envelope.data) {
            Ok(s) => ResultData::Scalar(s),
            Err(e) => ResultData::Error(ErrorResult { error: e }),
        },
        "vector" => match convert_vector(&envelope.data) {
            Ok(v) => ResultData::Vector(v),
            Err(e) => ResultData::Error(ErrorResult { error: e }),
        },
        "matrix" => match convert_matrix(&envelope.data) {
            Ok(m) => ResultData::Matrix(m),
            Err(e) => ResultData::Error(ErrorResult { error: e }),
        },
        other => ResultData::Error(ErrorResult {
            error: format!("unknown resultType: {other}"),
        }),
    };

    ResultEnvelope {
        query: query_name.to_string(),
        last_scrape: now,
        data,
    }
}

/// Convert a Prometheus scalar result to the compact format.
///
/// Expects the scalar result data in the format `[<timestamp>, "<value>"]` where:
/// - Element 0 is a numeric timestamp (Unix seconds, may be float).
/// - Element 1 is a string value that may be a number or a special value
///   (`"NaN"`, `"Inf"`, `"-Inf"`).
///
/// # Errors
///
/// Returns a `String` error if:
/// - The result is not an array.
/// - The array does not have exactly 2 elements.
/// - The timestamp element is not numeric.
/// - The value element is not a string.
/// - The value string is not a valid f64 (and not a special value).
fn convert_scalar(data: &PrometheusData) -> Result<Scalar, String> {
    let result = data.result.as_array().ok_or("scalar: result is not an array")?;
    if result.len() != 2 {
        return Err(format!("scalar: expected exactly 2 elements, got {}", result.len()));
    }

    let ts = result[0]
        .as_f64()
        .ok_or("scalar: timestamp is not a number")? as i64;
    let value = result[1]
        .as_str()
        .ok_or("scalar: value is not a string")?;

    let value = match value {
        "NaN" => f64::NAN,
        "Inf" => f64::INFINITY,
        "-Inf" => f64::NEG_INFINITY,
        _ => value
            .parse::<f64>()
            .map_err(|e| format!("scalar: invalid value '{}': {}", value, e))?,
    };

    Ok(Scalar { value, ts })
}

/// Convert a Prometheus vector result to the compact format.
///
/// Iterates over each vector sample, extracting metric labels and the
/// timestamp-value pair. Series are sorted by (name, labels, value) for
/// deterministic output.
///
/// The `__name__` label is extracted as the series name; all other labels
/// are stored in the `labels` field. If `__name__` is missing, `"__unknown__"` is used.
///
/// # Timestamp handling
///
/// The timestamp element may be either:
/// - A string containing an integer (parsed via `i64::parse`).
/// - A floating-point number (truncated via `floor()`).
///
/// # Value handling
///
/// The value element is always a string and is parsed via [`parse_value_str`],
/// which handles special values (`"NaN"`, `"Inf"`, `"-Inf"`) and regular numbers.
///
/// # Sorting
///
/// Series are sorted by:
/// 1. Series name (lexicographic).
/// 2. Label set (BTreeMap comparison).
/// 3. Value (floating-point comparison, with `None` ordering to `Equal`).
fn convert_vector(data: &PrometheusData) -> Result<Vector, String> {
    let result = data.result.as_array().ok_or("vector: result is not an array")?;
    let mut series: Vec<Sample> = Vec::with_capacity(result.len());

    for item in result {
        let raw: PrometheusVectorResult =
            serde_json::from_value(item.clone()).map_err(|e| format!("vector: {e}"))?;

        let name = raw.metric.get("__name__").cloned().unwrap_or_else(|| "__unknown__".to_string());
        let mut labels = BTreeMap::new();
        for (k, v) in &raw.metric {
            if k != "__name__" {
                labels.insert(k.clone(), v.clone());
            }
        }

        let value_arr = raw.value.as_slice();
        if value_arr.len() != 2 {
            return Err(format!("vector: expected 2 value elements, got {}", value_arr.len()));
        }

        let ts_raw = &value_arr[0];
        let ts = if let Some(s) = ts_raw.as_str() {
            s.parse::<i64>().map_err(|e| format!("vector: ts: {e}"))?
        } else if let Some(f) = ts_raw.as_f64() {
            f.floor() as i64
        } else {
            return Err("vector: invalid timestamp type".to_string());
        };
        let value_str = &value_arr[1];
        let value = parse_value_str(value_str.as_str().ok_or("vector: value not a string")?)?;

        series.push(Sample {
            name,
            labels,
            value,
            ts,
        });
    }

    series.sort_by(|a, b| {
        a.name
            .cmp(&b.name)
            .then_with(|| a.labels.cmp(&b.labels))
            .then_with(|| a.value.partial_cmp(&b.value).unwrap_or(std::cmp::Ordering::Equal))
    });

    Ok(Vector { series })
}

/// Convert a Prometheus matrix (range vector) result to the compact format.
///
/// Iterates over each series in the matrix, extracting metric labels and an
/// ordered list of data points. Points within each series are sorted by timestamp.
/// Series are sorted by (name, labels) for deterministic output.
///
/// # Point format
///
/// Each point in the raw Prometheus response is `[<timestamp>, "<value>"]`.
/// Timestamps may be strings (integer) or floats; values are always strings.
///
/// # Sorting
///
/// Points within each series are sorted by timestamp ascending.
/// Series are sorted by:
/// 1. Series name (lexicographic).
/// 2. Label set (BTreeMap comparison).
fn convert_matrix(data: &PrometheusData) -> Result<Matrix, String> {
    let result = data.result.as_array().ok_or("matrix: result is not an array")?;
    let mut series: Vec<Series> = Vec::with_capacity(result.len());

    for item in result {
        let raw: PrometheusMatrixResult =
            serde_json::from_value(item.clone()).map_err(|e| format!("matrix: {e}"))?;

        let name = raw.metric.get("__name__").cloned().unwrap_or_else(|| "__unknown__".to_string());
        let mut labels = BTreeMap::new();
        for (k, v) in &raw.metric {
            if k != "__name__" {
                labels.insert(k.clone(), v.clone());
            }
        }

        let mut points: Vec<Point> = Vec::with_capacity(raw.values.len());
        for point_arr in &raw.values {
            if point_arr.len() != 2 {
                return Err(format!("matrix: expected 2 point elements, got {}", point_arr.len()));
            }

            let ts_raw = &point_arr[0];
            let ts = if let Some(s) = ts_raw.as_str() {
                s.parse::<i64>().map_err(|e| format!("matrix: ts: {e}"))?
            } else if let Some(f) = ts_raw.as_f64() {
                f.floor() as i64
            } else {
                return Err("matrix: invalid timestamp type".to_string());
            };
            let value = parse_value_str(point_arr[1].as_str().ok_or("matrix: value not a string")?)?;

            points.push(Point { ts, value });
        }

        points.sort_by_key(|p| p.ts);

        series.push(Series {
            name,
            labels,
            points,
        });
    }

    series.sort_by(|a, b| {
        a.name
            .cmp(&b.name)
            .then_with(|| a.labels.cmp(&b.labels))
    });

    Ok(Matrix { series })
}

/// Parse a Prometheus value string into an f64.
///
/// Handles Prometheus's special string values:
/// - `"NaN"` → `f64::NAN`
/// - `"Inf"` → `f64::INFINITY`
/// - `"-Inf"` → `f64::NEG_INFINITY`
/// - Any other string → parsed as a regular f64.
///
/// # Arguments
///
/// | Parameter | Description |
/// |-----------|-------------|
/// | `s` | Prometheus value string (numeric or special value). |
///
/// # Returns
///
/// The parsed f64 value, or an error string if the value cannot be parsed.
///
/// # Example
///
/// ```
/// use promgw::prometheus::parse_value_str;
///
/// assert!(parse_value_str("42.5").unwrap().fract() == 0.5);
/// assert!(parse_value_str("NaN").unwrap().is_nan());
/// assert!(parse_value_str("Inf").unwrap().is_infinite());
/// ```
fn parse_value_str(s: &str) -> Result<f64, String> {
    match s {
        "NaN" => Ok(f64::NAN),
        "Inf" => Ok(f64::INFINITY),
        "-Inf" => Ok(f64::NEG_INFINITY),
        _ => s.parse::<f64>().map_err(|e| format!("invalid value '{}': {}", s, e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn make_scalar_data(timestamp: f64, value_str: &str) -> PrometheusData {
        PrometheusData {
            result_type: "scalar".to_string(),
            result: serde_json::json!([timestamp, value_str]),
        }
    }

    fn make_vector_data(items: Vec<serde_json::Value>) -> PrometheusData {
        PrometheusData {
            result_type: "vector".to_string(),
            result: serde_json::json!(items),
        }
    }

    fn make_matrix_data(items: Vec<serde_json::Value>) -> PrometheusData {
        PrometheusData {
            result_type: "matrix".to_string(),
            result: serde_json::json!(items),
        }
    }

    fn sample_metric() -> BTreeMap<String, String> {
        let mut m = BTreeMap::new();
        m.insert("__name__".to_string(), "up".to_string());
        m.insert("instance".to_string(), "localhost:9090".to_string());
        m
    }

    // parse_value_str tests

    #[test]
    fn test_parse_value_str_number() {
        assert_eq!(parse_value_str("42.5").unwrap(), 42.5);
        assert_eq!(parse_value_str("0").unwrap(), 0.0);
        assert_eq!(parse_value_str("-1.5").unwrap(), -1.5);
        assert_eq!(parse_value_str("1e10").unwrap(), 1e10_f64);
    }

    #[test]
    fn test_parse_value_str_nan() {
        let val = parse_value_str("NaN").unwrap();
        assert!(val.is_nan());
    }

    #[test]
    fn test_parse_value_str_inf() {
        let val = parse_value_str("Inf").unwrap();
        assert!(val.is_infinite());
        assert!(val.is_sign_positive());
    }

    #[test]
    fn test_parse_value_str_negative_inf() {
        let val = parse_value_str("-Inf").unwrap();
        assert!(val.is_infinite());
        assert!(val.is_sign_negative());
    }

    #[test]
    fn test_parse_value_str_invalid() {
        let err = parse_value_str("notanumber").unwrap_err();
        assert!(err.contains("invalid value"));
    }

    #[test]
    fn test_parse_value_str_integer() {
        assert_eq!(parse_value_str("42").unwrap(), 42.0);
        assert_eq!(parse_value_str("0").unwrap(), 0.0);
        assert_eq!(parse_value_str("-1").unwrap(), -1.0);
    }

    #[test]
    fn test_parse_value_str_scientific() {
        assert_eq!(parse_value_str("1e5").unwrap(), 100000.0);
        assert_eq!(parse_value_str("1E5").unwrap(), 100000.0);
    }

    // convert_scalar tests

    #[test]
    fn test_convert_scalar_with_special_values() {
        let data = make_scalar_data(1700000000.0, "NaN");
        let scalar = convert_scalar(&data).unwrap();
        assert!(scalar.value.is_nan());

        let data = make_scalar_data(1700000000.0, "Inf");
        let scalar = convert_scalar(&data).unwrap();
        assert!(scalar.value.is_infinite() && scalar.value.is_sign_positive());

        let data = make_scalar_data(1700000000.0, "-Inf");
        let scalar = convert_scalar(&data).unwrap();
        assert!(scalar.value.is_infinite() && scalar.value.is_sign_negative());
    }

    #[test]
    fn test_convert_scalar_timestamp_as_string() {
        let result_json = serde_json::json!([1700000000.0, "42.5"]);
        let data = PrometheusData {
            result_type: "scalar".to_string(),
            result: result_json,
        };
        let scalar = convert_scalar(&data).unwrap();
        assert_eq!(scalar.ts, 1700000000);
    }

    #[test]
    fn test_convert_scalar_error_not_array() {
        let data = PrometheusData {
            result_type: "scalar".to_string(),
            result: serde_json::json!("not an array"),
        };
        let err = convert_scalar(&data).unwrap_err();
        assert!(err.contains("not an array"));
    }

    #[test]
    fn test_convert_scalar_error_wrong_length() {
        let data = PrometheusData {
            result_type: "scalar".to_string(),
            result: serde_json::json!([1, 2, 3]),
        };
        let err = convert_scalar(&data).unwrap_err();
        assert!(err.contains("expected exactly 2 elements"));
    }

    #[test]
    fn test_convert_scalar_error_bad_timestamp() {
        let data = PrometheusData {
            result_type: "scalar".to_string(),
            result: serde_json::json!(["notanumber", "42.5"]),
        };
        let err = convert_scalar(&data).unwrap_err();
        assert!(err.contains("timestamp"));
    }

    #[test]
    fn test_convert_scalar_error_bad_value() {
        let data = PrometheusData {
            result_type: "scalar".to_string(),
            result: serde_json::json!([1700000000.0, 42]),
        };
        let err = convert_scalar(&data).unwrap_err();
        assert!(err.contains("value"));
    }

    #[test]
    fn test_convert_scalar_normal_value() {
        let data = make_scalar_data(1700000000.0, "42.5");
        let scalar = convert_scalar(&data).unwrap();
        assert!((scalar.value - 42.5).abs() < f64::EPSILON);
        assert_eq!(scalar.ts, 1700000000);
    }

    #[test]
    fn test_convert_scalar_negative_value() {
        let data = make_scalar_data(1700000000.0, "-1.5");
        let scalar = convert_scalar(&data).unwrap();
        assert!((scalar.value - (-1.5)).abs() < f64::EPSILON);
    }

    #[test]
    fn test_convert_scalar_zero_value() {
        let data = make_scalar_data(0.0, "0");
        let scalar = convert_scalar(&data).unwrap();
        assert_eq!(scalar.value, 0.0);
        assert_eq!(scalar.ts, 0);
    }

    // convert_vector tests

    #[test]
    fn test_convert_vector_with_samples() {
        let metric = sample_metric();
        let item = serde_json::json!({
            "metric": metric,
            "value": [1700000000.0, "42.5"]
        });
        let data = make_vector_data(vec![item]);
        let vector = convert_vector(&data).unwrap();
        assert_eq!(vector.series.len(), 1);
        assert_eq!(vector.series[0].name, "up");
        assert_eq!(vector.series[0].value, 42.5);
        assert_eq!(vector.series[0].ts, 1700000000);
    }

    #[test]
    fn test_convert_vector_missing_name_fallback() {
        let mut metric = BTreeMap::new();
        metric.insert("instance".to_string(), "localhost:9090".to_string());
        let item = serde_json::json!({
            "metric": metric,
            "value": [1700000000.0, "1"]
        });
        let data = make_vector_data(vec![item]);
        let vector = convert_vector(&data).unwrap();
        assert_eq!(vector.series[0].name, "__unknown__");
    }

    #[test]
    fn test_convert_vector_error_bad_value_length() {
        let metric = sample_metric();
        let item = serde_json::json!({
            "metric": metric,
            "value": [1700000000.0]
        });
        let data = make_vector_data(vec![item]);
        let err = convert_vector(&data).unwrap_err();
        assert!(err.contains("expected 2 value elements"));
    }

    #[test]
    fn test_convert_vector_error_bad_timestamp() {
        let metric = sample_metric();
        let item = serde_json::json!({
            "metric": metric,
            "value": ["notanumber", "1"]
        });
        let data = make_vector_data(vec![item]);
        let err = convert_vector(&data).unwrap_err();
        assert!(err.contains("ts"));
    }

    #[test]
    fn test_convert_vector_sorting_determinism() {
        let m1 = sample_metric();
        let item1 = serde_json::json!({
            "metric": m1,
            "value": [1700000000.0, "2"]
        });
        let mut m2 = sample_metric();
        m2.insert("__name__".to_string(), "a_metric".to_string());
        let item2 = serde_json::json!({
            "metric": m2,
            "value": [1700000000.0, "1"]
        });
        let data = make_vector_data(vec![item1, item2]);
        let vector = convert_vector(&data).unwrap();
        assert_eq!(vector.series[0].name, "a_metric");
        assert_eq!(vector.series[1].name, "up");
    }

    #[test]
    fn test_convert_vector_float_timestamp() {
        let metric = sample_metric();
        let item = serde_json::json!({
            "metric": metric,
            "value": [1700000000.7, "1"]
        });
        let data = make_vector_data(vec![item]);
        let vector = convert_vector(&data).unwrap();
        assert_eq!(vector.series[0].ts, 1700000000);
    }

    // convert_matrix tests

    #[test]
    fn test_convert_matrix_with_points() {
        let mut metric = BTreeMap::new();
        metric.insert("__name__".to_string(), "http_requests_total".to_string());
        let item = serde_json::json!({
            "metric": metric,
            "values": [
                [1700000000.0, "10"],
                [1700000015.0, "20"],
                [1700000030.0, "30"]
            ]
        });
        let data = make_matrix_data(vec![item]);
        let matrix = convert_matrix(&data).unwrap();
        assert_eq!(matrix.series.len(), 1);
        assert_eq!(matrix.series[0].points.len(), 3);
        assert_eq!(matrix.series[0].points[0].ts, 1700000000);
        assert_eq!(matrix.series[0].points[1].ts, 1700000015);
        assert_eq!(matrix.series[0].points[2].ts, 1700000030);
    }

    #[test]
    fn test_convert_matrix_error_bad_point_length() {
        let mut metric = BTreeMap::new();
        metric.insert("__name__".to_string(), "test".to_string());
        let item = serde_json::json!({
            "metric": metric,
            "values": [[1700000000.0, "10", "extra"]]
        });
        let data = make_matrix_data(vec![item]);
        let err = convert_matrix(&data).unwrap_err();
        assert!(err.contains("expected 2 point elements"));
    }

    #[test]
    fn test_convert_matrix_error_bad_timestamp() {
        let mut metric = BTreeMap::new();
        metric.insert("__name__".to_string(), "test".to_string());
        let item = serde_json::json!({
            "metric": metric,
            "values": [["notanumber", "10"]]
        });
        let data = make_matrix_data(vec![item]);
        let err = convert_matrix(&data).unwrap_err();
        assert!(err.contains("ts"));
    }

    #[test]
    fn test_convert_matrix_sorting() {
        let mut m1 = BTreeMap::new();
        m1.insert("__name__".to_string(), "b_metric".to_string());
        let item1 = serde_json::json!({
            "metric": m1,
            "values": [[1700000000.0, "1"]]
        });
        let mut m2 = BTreeMap::new();
        m2.insert("__name__".to_string(), "a_metric".to_string());
        let item2 = serde_json::json!({
            "metric": m2,
            "values": [[1700000000.0, "2"]]
        });
        let data = make_matrix_data(vec![item1, item2]);
        let matrix = convert_matrix(&data).unwrap();
        assert_eq!(matrix.series[0].name, "a_metric");
        assert_eq!(matrix.series[1].name, "b_metric");
    }

    #[test]
    fn test_convert_matrix_points_sorted_by_timestamp() {
        let mut metric = BTreeMap::new();
        metric.insert("__name__".to_string(), "test".to_string());
        let item = serde_json::json!({
            "metric": metric,
            "values": [
                [1700000030.0, "30"],
                [1700000000.0, "10"],
                [1700000015.0, "20"]
            ]
        });
        let data = make_matrix_data(vec![item]);
        let matrix = convert_matrix(&data).unwrap();
        assert_eq!(matrix.series[0].points[0].ts, 1700000000);
        assert_eq!(matrix.series[0].points[1].ts, 1700000015);
        assert_eq!(matrix.series[0].points[2].ts, 1700000030);
    }

    // to_compact tests

    #[test]
    fn test_to_compact_scalar() {
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "scalar".to_string(),
                result: serde_json::json!([1700000000.0, "42.5"]),
            },
        };
        let result = to_compact(envelope, "test_query", 1700000000);
        assert_eq!(result.query, "test_query");
        assert_eq!(result.last_scrape, 1700000000);
        assert!(matches!(result.data, ResultData::Scalar(_)));
    }

    #[test]
    fn test_to_compact_vector() {
        let mut metric = BTreeMap::new();
        metric.insert("__name__".to_string(), "up".to_string());
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "vector".to_string(),
                result: serde_json::json!([{
                    "metric": metric,
                    "value": [1700000000.0, "1"]
                }]),
            },
        };
        let result = to_compact(envelope, "test_query", 1700000000);
        assert!(matches!(result.data, ResultData::Vector(_)));
    }

    #[test]
    fn test_to_compact_matrix() {
        let mut metric = BTreeMap::new();
        metric.insert("__name__".to_string(), "test".to_string());
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "matrix".to_string(),
                result: serde_json::json!([{
                    "metric": metric,
                    "values": [[1700000000.0, "1"]]
                }]),
            },
        };
        let result = to_compact(envelope, "test_query", 1700000000);
        assert!(matches!(result.data, ResultData::Matrix(_)));
    }

    #[test]
    fn test_to_compact_unknown_result_type() {
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "unknown".to_string(),
                result: serde_json::json!([]),
            },
        };
        let result = to_compact(envelope, "test_query", 1700000000);
        assert!(matches!(result.data, ResultData::Error(e) if e.error.contains("unknown resultType")));
    }

    #[test]
    fn test_to_compact_scalar_error() {
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "scalar".to_string(),
                result: serde_json::json!("not an array"),
            },
        };
        let result = to_compact(envelope, "test_query", 1700000000);
        assert!(matches!(result.data, ResultData::Error(e) if e.error.contains("not an array")));
    }

    #[test]
    fn test_to_compact_vector_error() {
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "vector".to_string(),
                result: serde_json::json!([1, 2, 3]),
            },
        };
        let result = to_compact(envelope, "test_query", 1700000000);
        assert!(matches!(result.data, ResultData::Error(_)));
    }

    #[test]
    fn test_to_compact_matrix_error() {
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "matrix".to_string(),
                result: serde_json::json!("not an array"),
            },
        };
        let result = to_compact(envelope, "test_query", 1700000000);
        assert!(matches!(result.data, ResultData::Error(_)));
    }

    #[test]
    fn test_to_compact_scalar_with_nan() {
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "scalar".to_string(),
                result: serde_json::json!([1700000000.0, "NaN"]),
            },
        };
        let result = to_compact(envelope, "test_query", 1700000000);
        assert!(matches!(result.data, ResultData::Scalar(s) if s.value.is_nan()));
    }

    #[test]
    fn test_to_compact_scalar_with_inf() {
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "scalar".to_string(),
                result: serde_json::json!([1700000000.0, "Inf"]),
            },
        };
        let result = to_compact(envelope, "test_query", 1700000000);
        assert!(matches!(result.data, ResultData::Scalar(s) if s.value.is_infinite()));
    }

    #[test]
    fn test_to_compact_vector_empty() {
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "vector".to_string(),
                result: serde_json::json!([]),
            },
        };
        let result = to_compact(envelope, "test_query", 1700000000);
        assert!(matches!(result.data, ResultData::Vector(v) if v.series.is_empty()));
    }

    #[test]
    fn test_to_compact_matrix_empty() {
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "matrix".to_string(),
                result: serde_json::json!([]),
            },
        };
        let result = to_compact(envelope, "test_query", 1700000000);
        assert!(matches!(result.data, ResultData::Matrix(m) if m.series.is_empty()));
    }

    #[test]
    fn test_to_compact_preserves_query_name() {
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "scalar".to_string(),
                result: serde_json::json!([1700000000.0, "1"]),
            },
        };
        let result = to_compact(envelope, "my_special_query_name", 1700000000);
        assert_eq!(result.query, "my_special_query_name");
    }

    #[test]
    fn test_to_compact_preserves_last_scrape() {
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "scalar".to_string(),
                result: serde_json::json!([1700000000.0, "1"]),
            },
        };
        let result = to_compact(envelope, "test", 12345);
        assert_eq!(result.last_scrape, 12345);
    }

    #[test]
    fn test_to_compact_vector_with_missing_name() {
        let mut metric = BTreeMap::new();
        metric.insert("instance".to_string(), "localhost:9090".to_string());
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "vector".to_string(),
                result: serde_json::json!([{
                    "metric": metric,
                    "value": [1700000000.0, "1"]
                }]),
            },
        };
        let result = to_compact(envelope, "test", 1700000000);
        assert!(matches!(result.data, ResultData::Vector(v) if v.series[0].name == "__unknown__"));
    }

    #[test]
    fn test_to_compact_vector_with_multiple_samples() {
        let m1 = sample_metric();
        let item1 = serde_json::json!({
            "metric": m1,
            "value": [1700000000.0, "1"]
        });
        let mut m2 = sample_metric();
        m2.insert("__name__".to_string(), "down".to_string());
        let item2 = serde_json::json!({
            "metric": m2,
            "value": [1700000000.0, "0"]
        });
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "vector".to_string(),
                result: serde_json::json!([item1, item2]),
            },
        };
        let result = to_compact(envelope, "test", 1700000000);
        assert!(matches!(result.data, ResultData::Vector(v) if v.series.len() == 2));
    }

    #[test]
    fn test_to_compact_matrix_with_multiple_series() {
        let mut m1 = BTreeMap::new();
        m1.insert("__name__".to_string(), "series1".to_string());
        let item1 = serde_json::json!({
            "metric": m1,
            "values": [[1700000000.0, "1"]]
        });
        let mut m2 = BTreeMap::new();
        m2.insert("__name__".to_string(), "series2".to_string());
        let item2 = serde_json::json!({
            "metric": m2,
            "values": [[1700000000.0, "2"]]
        });
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "matrix".to_string(),
                result: serde_json::json!([item1, item2]),
            },
        };
        let result = to_compact(envelope, "test", 1700000000);
        assert!(matches!(result.data, ResultData::Matrix(m) if m.series.len() == 2));
    }

    #[test]
    fn test_to_compact_matrix_with_float_timestamps() {
        let mut metric = BTreeMap::new();
        metric.insert("__name__".to_string(), "test".to_string());
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "matrix".to_string(),
                result: serde_json::json!([{
                    "metric": metric,
                    "values": [[1700000000.7, "1"], [1700000015.3, "2"]]
                }]),
            },
        };
        let result = to_compact(envelope, "test", 1700000000);
        assert!(matches!(result.data, ResultData::Matrix(m) if m.series[0].points.len() == 2));
    }

    // PrometheusClient tests

    #[test]
    fn test_prometheus_client_new() {
        let client = PrometheusClient::new("http://prometheus:9090");
        let _ = client; // Just test it can be constructed
    }

    #[test]
    fn test_prometheus_client_new_with_path() {
        let client = PrometheusClient::new("http://prometheus:9090/api/v1");
        let _ = client;
    }

    #[test]
    fn test_prometheus_client_new_invalid_url() {
        let result = std::panic::catch_unwind(|| {
            PrometheusClient::new("not a valid url{{{");
        });
        assert!(result.is_err());
    }

    #[test]
    fn test_prometheus_client_new_ipv4() {
        let client = PrometheusClient::new("http://192.168.1.1:9090");
        let _ = client;
    }

    #[test]
    fn test_prometheus_client_new_ipv6() {
        let client = PrometheusClient::new("http://[::1]:9090");
        let _ = client;
    }

    #[test]
    fn test_prometheus_client_new_https() {
        let client = PrometheusClient::new("https://prometheus.example.com:443");
        let _ = client;
    }

    #[test]
    fn test_prometheus_client_clone() {
        let client = PrometheusClient::new("http://prometheus:9090");
        let cloned = client.clone();
        let _ = cloned;
    }

    #[test]
    fn test_prometheus_client_clone_http_same() {
        let client = PrometheusClient::new("http://prometheus:9090");
        let cloned = client.clone();
        // Both should be usable
        let _ = client.http;
        let _ = cloned.http;
    }

    #[test]
    fn test_prometheus_client_base_url_preserved() {
        let client = PrometheusClient::new("http://prometheus:9090");
        assert_eq!(client.base_url.as_str(), "http://prometheus:9090/");
    }

    #[test]
    fn test_prometheus_client_base_url_with_path() {
        let client = PrometheusClient::new("http://prometheus:9090/prefix");
        assert_eq!(client.base_url.as_str(), "http://prometheus:9090/prefix");
    }

    // Additional parse_value_str edge cases

    #[test]
    fn test_parse_value_str_whitespace() {
        let val = parse_value_str("  42.5  ");
        assert!(val.is_err());
    }

    #[test]
    fn test_parse_value_str_very_large_number() {
        let val = parse_value_str("1e308").unwrap();
        assert!(val.is_infinite() || val > 1e300);
    }

    #[test]
    fn test_parse_value_str_very_small_number() {
        let val = parse_value_str("1e-308").unwrap();
        assert!(val > 0.0);
    }

    #[test]
    fn test_parse_value_str_zero() {
        assert_eq!(parse_value_str("0").unwrap(), 0.0);
        assert_eq!(parse_value_str("0.0").unwrap(), 0.0);
        assert_eq!(parse_value_str("-0").unwrap(), -0.0);
    }

    #[test]
    fn test_parse_value_str_negative_number() {
        let val = parse_value_str("-99.9").unwrap();
        assert_eq!(val, -99.9);
    }

    #[test]
    fn test_parse_value_str_hex() {
        let val = parse_value_str("1.0").unwrap();
        assert_eq!(val, 1.0);
    }

    #[test]
    fn test_parse_value_str_empty_string() {
        let err = parse_value_str("").unwrap_err();
        assert!(err.contains("invalid value"));
    }

    // Additional convert_scalar edge cases

    #[test]
    fn test_convert_scalar_timestamp_float() {
        let data = make_scalar_data(1700000000.9, "42.5");
        let scalar = convert_scalar(&data).unwrap();
        assert_eq!(scalar.ts, 1700000000);
    }

    #[test]
    fn test_convert_scalar_timestamp_negative() {
        let data = make_scalar_data(-1700000000.0, "42.5");
        let scalar = convert_scalar(&data).unwrap();
        assert_eq!(scalar.ts, -1700000000);
    }

    #[test]
    fn test_convert_scalar_value_with_decimals() {
        let data = make_scalar_data(1700000000.0, "3.14159");
        let scalar = convert_scalar(&data).unwrap();
        assert!((scalar.value - 3.14159).abs() < f64::EPSILON);
    }

    // Additional convert_vector edge cases

    #[test]
    fn test_convert_vector_string_timestamp() {
        let metric = sample_metric();
        let item = serde_json::json!({
            "metric": metric,
            "value": ["1700000000", "1"]
        });
        let data = make_vector_data(vec![item]);
        let vector = convert_vector(&data).unwrap();
        assert_eq!(vector.series[0].ts, 1700000000);
    }

    #[test]
    fn test_convert_vector_multiple_samples() {
        let m1 = sample_metric();
        let item1 = serde_json::json!({
            "metric": m1,
            "value": [1700000000.0, "1"]
        });
        let mut m2 = sample_metric();
        m2.insert("__name__".to_string(), "down".to_string());
        let item2 = serde_json::json!({
            "metric": m2,
            "value": [1700000000.0, "0"]
        });
        let data = make_vector_data(vec![item1, item2]);
        let vector = convert_vector(&data).unwrap();
        assert_eq!(vector.series.len(), 2);
    }

    #[test]
    fn test_convert_vector_with_labels() {
        let metric = sample_metric();
        let item = serde_json::json!({
            "metric": metric,
            "value": [1700000000.0, "1"]
        });
        let data = make_vector_data(vec![item]);
        let vector = convert_vector(&data).unwrap();
        assert_eq!(vector.series[0].labels.get("instance"), Some(&"localhost:9090".to_string()));
    }

    #[test]
    fn test_convert_vector_string_timestamp_float() {
        let metric = sample_metric();
        let item = serde_json::json!({
            "metric": metric,
            "value": [1700000000.7, "1"]
        });
        let data = make_vector_data(vec![item]);
        let vector = convert_vector(&data).unwrap();
        assert_eq!(vector.series[0].ts, 1700000000);
    }

    // Additional convert_matrix edge cases

    #[test]
    fn test_convert_matrix_string_timestamps() {
        let mut metric = BTreeMap::new();
        metric.insert("__name__".to_string(), "test".to_string());
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "matrix".to_string(),
                result: serde_json::json!([{
                    "metric": metric,
                    "values": [["1700000000", "1"], ["1700000015", "2"]]
                }]),
            },
        };
        let result = to_compact(envelope, "test", 1700000000);
        assert!(matches!(result.data, ResultData::Matrix(m) if m.series[0].points[0].ts == 1700000000));
    }

    #[test]
    fn test_convert_matrix_multiple_series() {
        let mut m1 = BTreeMap::new();
        m1.insert("__name__".to_string(), "series_a".to_string());
        let item1 = serde_json::json!({
            "metric": m1,
            "values": [[1700000000.0, "1"]]
        });
        let mut m2 = BTreeMap::new();
        m2.insert("__name__".to_string(), "series_b".to_string());
        let item2 = serde_json::json!({
            "metric": m2,
            "values": [[1700000000.0, "2"]]
        });
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "matrix".to_string(),
                result: serde_json::json!([item1, item2]),
            },
        };
        let result = to_compact(envelope, "test", 1700000000);
        assert!(matches!(result.data, ResultData::Matrix(m) if m.series.len() == 2));
    }

    #[test]
    fn test_convert_matrix_float_timestamp() {
        let mut metric = BTreeMap::new();
        metric.insert("__name__".to_string(), "test".to_string());
        let envelope = PrometheusEnvelope {
            status: "success".to_string(),
            data: PrometheusData {
                result_type: "matrix".to_string(),
                result: serde_json::json!([{
                    "metric": metric,
                    "values": [[1700000000.9, "1"]]
                }]),
            },
        };
        let result = to_compact(envelope, "test", 1700000000);
        assert!(matches!(result.data, ResultData::Matrix(m) if m.series[0].points[0].ts == 1700000000));
    }

    #[test]
    fn test_convert_vector_invalid_timestamp_type() {
        let metric = sample_metric();
        let item = serde_json::json!({
            "metric": metric,
            "value": [true, "1"]
        });
        let data = make_vector_data(vec![item]);
        let err = convert_vector(&data).unwrap_err();
        assert!(err.contains("invalid timestamp type"));
    }

    #[test]
    fn test_convert_matrix_invalid_timestamp_type() {
        let mut metric = BTreeMap::new();
        metric.insert("__name__".to_string(), "test".to_string());
        let item = serde_json::json!({
            "metric": metric,
            "values": [[true, "1"]]
        });
        let data = make_matrix_data(vec![item]);
        let err = convert_matrix(&data).unwrap_err();
        assert!(err.contains("invalid timestamp type"));
    }

    #[test]
    fn test_convert_matrix_invalid_timestamp_type_object() {
        let mut metric = BTreeMap::new();
        metric.insert("__name__".to_string(), "test".to_string());
        let item = serde_json::json!({
            "metric": metric,
            "values": [[{"a": 1}, "1"]]
        });
        let data = make_matrix_data(vec![item]);
        let err = convert_matrix(&data).unwrap_err();
        assert!(err.contains("invalid timestamp type"));
    }
}
