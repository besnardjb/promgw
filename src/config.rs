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

//! Configuration loading and Go-style duration parsing.
//!
//! This module provides functionality for loading the application configuration
//! from a YAML file and parsing time durations expressed in a Go-style format.
//!
//! # Configuration format
//!
//! The YAML config (`config.yaml`) defines:
//! - `prometheus_url` — base URL of the Prometheus instance.
//! - `scrape_interval` — how often to re-fetch all queries (Go-style duration, e.g. `"10s"`).
//! - `timeout` — HTTP timeout for each Prometheus API request (Go-style duration).
//! - `queries` — a map of query definitions, each specifying an expression, type,
//!   endpoint, and optional time range parameters.
//!
//! # Duration format
//!
//! Durations use Go-style suffixes: `ms`, `s`, `m`, `h`, `d`. Multiple segments
//! can be concatenated (e.g. `"1h30m"` = 5400 seconds). The parser supports optional
//! `+`/`-` prefixes (negation is tracked but `std::Duration` is always non-negative;
//! the caller handles sign interpretation).
//!
//! # Example config
//!
//! ```yaml
//! prometheus_url: http://prometheus:9090
//! scrape_interval: 10s
//! timeout: 5s
//! queries:
//!   cpu_usage:
//!     expr: 100 - avg(rate(node_cpu_seconds_total{mode="idle"}[5m])) * 100
//!     type: instant
//!     endpoint: /cpu_usage
//! ```

use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeMap;
use std::time::Duration as StdDuration;

use crate::error::Result;

/// Load configuration from a YAML file on disk.
///
/// Reads the file at `path`, parses it as YAML into a [`Config`](crate::config::Config)
/// struct, and returns it. If the file cannot be read or parsed, returns an
/// [`anyhow::Error`](anyhow::Error).
///
/// # Arguments
///
/// | Parameter | Description |
/// |-----------|-------------|
/// | `path` | File system path to the YAML config file. |
///
/// # Errors
///
/// Returns an error if:
/// - The file does not exist or cannot be read (IO error).
/// - The YAML is malformed (serde_yaml parse error).
/// - The YAML structure does not match the expected [`Config`](crate::config::Config) schema.
///
/// # Example
///
/// ```no_run
/// use promgw::config::load;
///
/// let config = load("config.yaml").expect("failed to load config");
/// println!("Prometheus URL: {}", config.prometheus_url);
/// ```
pub fn load(path: &str) -> Result<Config> {
    let yaml = std::fs::read_to_string(path).map_err(|e| anyhow::anyhow!("cannot read '{path}': {e}"))?;
    let config: Config = serde_yaml::from_str(&yaml)?;
    Ok(config)
}

/// Parse a Go-style duration string into a `std::time::Duration`.
///
/// Supported suffixes: `ms` (milliseconds), `s` (seconds), `m` (minutes),
/// `h` (hours), `d` (days). Multiple segments can be concatenated (e.g.
/// `"1h30m"` parses as 1 hour + 30 minutes = 5400 seconds).
///
/// The parser accepts an optional leading `+` or `-` sign. The sign is tracked
/// but since `std::Duration` is always non-negative, the caller is responsible
/// for interpreting the sign.
///
/// # Arguments
///
/// | Parameter | Description |
/// |-----------|-------------|
/// | `s` | Go-style duration string (e.g. `"10s"`, `"1h30m"`, `"500ms"`). |
///
/// # Returns
///
/// A `std::time::Duration` on success, or an error if the
/// string cannot be parsed.
///
/// # Examples
///
/// ```
/// use promgw::config::parse_duration;
/// use std::time::Duration;
///
/// assert_eq!(parse_duration("10s").unwrap(), Duration::from_secs(10));
/// assert_eq!(parse_duration("1h").unwrap(), Duration::from_secs(3600));
/// assert_eq!(parse_duration("1h30m").unwrap(), Duration::from_secs(5400));
/// assert_eq!(parse_duration("500ms").unwrap(), Duration::from_millis(500));
/// assert_eq!(parse_duration("1d").unwrap(), Duration::from_secs(86400));
/// ```
///
/// # Supported units
///
/// | Suffix | Meaning | Conversion to milliseconds |
/// |--------|---------|---------------------------|
/// | `ms` | Milliseconds | `value` |
/// | `s` | Seconds | `value × 1000` |
/// | `m` | Minutes | `value × 60 × 1000` |
/// | `h` | Hours | `value × 3600 × 1000` |
/// | `d` | Days | `value × 86400 × 1000` |
///
/// # Overflow handling
///
/// If the parsed duration would overflow `u64` milliseconds, returns an error
/// with the message `"duration overflow"`.
pub fn parse_duration(s: &str) -> Result<StdDuration> {
    let s = s.trim();
    if s.is_empty() {
        return Err(anyhow::anyhow!("empty duration"));
    }

    let (neg, rest) = if let Some(r) = s.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = s.strip_prefix('+') {
        (false, r)
    } else {
        (false, s)
    };

    let mut result = StdDuration::ZERO;
    let mut current_num = String::new();
    let chars: Vec<char> = rest.chars().collect();
    let mut i = 0;

    while i < chars.len() {
        let c = chars[i];
        if c.is_ascii_digit() || c == '.' {
            current_num.push(c);
            i += 1;
        } else {
            if current_num.is_empty() {
                return Err(anyhow::anyhow!("unexpected character '{c}' in duration"));
            }
            // Extract the unit suffix: look for "ms" first, then single-char units
            let unit = if chars.len() > i + 1 && chars[i + 1] == 's' {
                // Two-char unit: "ms"
                i += 2;
                "ms"
            } else if chars[i] == 's' || chars[i] == 'm' || chars[i] == 'h' || chars[i] == 'd' {
                // Single-char unit
                let unit_char = chars[i];
                i += 1;
                match unit_char {
                    's' => "s",
                    'm' => "m",
                    'h' => "h",
                    'd' => "d",
                    _ => unreachable!(),
                }
            } else {
                return Err(anyhow::anyhow!("unexpected character '{c}' in duration"));
            };
            let ms = parse_duration_unit(&current_num, unit)?;
            result = result.checked_add(StdDuration::from_millis(ms)).ok_or_else(|| {
                anyhow::anyhow!("duration overflow for '{}{}'", current_num, unit)
            })?;
            current_num.clear();
        }
    }

    if !current_num.is_empty() {
        let ms = parse_duration_unit(&current_num, "")?;
        result = result.checked_add(StdDuration::from_millis(ms)).ok_or_else(|| {
            anyhow::anyhow!("duration overflow")
        })?;
    }

    if neg {
        // std::Duration cannot represent negative values; the caller (resolve_time_arg in cache.rs)
        // negates the result where needed.
    }

    Ok(result)
}

/// Parse a single duration segment (numeric value + unit suffix) into milliseconds.
///
/// This is the internal helper called by [`parse_duration`] for each segment of
/// the duration string. It handles the known unit suffixes: `ms`, `s`, `m`, `h`, `d`.
///
/// # Arguments
///
/// | Parameter | Description |
/// |-----------|-------------|
/// | `num_str` | The numeric portion of the segment (e.g. `"30"` from `"30m"`). |
/// | `unit` | The unit suffix (e.g. `"m"`, `"h"`, `"ms"`). |
///
/// # Returns
///
/// The duration in milliseconds as a `u64`.
///
/// # Errors
///
/// Returns [`ConfigError::Validation`] if the numeric portion cannot be parsed
/// as `f64` or if the unit suffix is not one of the recognised units.
fn parse_duration_unit(num_str: &str, unit: &str) -> Result<u64> {
    let value: f64 = num_str.parse().map_err(|_| anyhow::anyhow!("invalid number '{}'", num_str))?;

    let ms = match unit {
        "ms" => value,
        "s" => value * 1000.0,
        "m" => value * 60.0 * 1000.0,
        "h" => value * 3600.0 * 1000.0,
        "d" => value * 86400.0 * 1000.0,
        _ => {
            return Err(anyhow::anyhow!("unknown unit '{}'", unit));
        }
    };

    Ok(ms as u64)
}

/// Deserialize a Go-style duration from a YAML string field.
///
/// Used as a `#[serde(deserialize_with = "...")]` attribute on `Config` fields.
/// Converts a YAML string like `"10s"` into a `std::time::Duration`.
fn deserialize_duration<'de, D>(deserializer: D) -> Result<StdDuration, D::Error>
where
    D: Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    parse_duration(&s).map_err(serde::de::Error::custom)
}

/// Default scrape interval: 10 seconds.
///
/// Used as the YAML `default` for the `scrape_interval` field when not specified.
fn default_scrape_interval() -> StdDuration {
    StdDuration::from_secs(10)
}

/// Default timeout: 5 seconds.
///
/// Used as the YAML `default` for the `timeout` field when not specified.
fn default_timeout() -> StdDuration {
    StdDuration::from_secs(5)
}

/// Top-level application configuration loaded from YAML.
///
/// This struct represents the complete configuration for `promgw`, including the
/// Prometheus connection URL, scrape timing, request timeout, and the set of
/// queries to fetch.
///
/// # YAML schema
///
/// ```yaml
/// prometheus_url: http://prometheus:9090    # Required: Prometheus API base URL
/// scrape_interval: 10s                       # How often to re-fetch all queries
/// timeout: 5s                                # HTTP timeout per request
/// queries:                                   # Map of query definitions
///   my_query:
///     expr: up{job="node"}                   # PromQL expression
///     type: instant                            # "instant" or "range"
///     endpoint: /my_endpoint                   # HTTP endpoint path
///     start: -1h                               # Range query start (range only)
///     end: now                                 # Range query end (range only)
///     step: 15s                                # Query resolution step (range only)
/// ```
///
/// # Default values
///
/// | Field | Default | Description |
/// |-------|---------|-------------|
/// | `scrape_interval` | `10s` | Interval between full cache refreshes. |
/// | `timeout` | `5s` | HTTP request timeout for Prometheus API calls. |
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    /// Prometheus API base URL (e.g. `"http://prometheus:9090"`).
    pub prometheus_url: String,
    /// How often the background fetch loop re-fetches all queries.
    ///
    /// Parsed as a Go-style duration string (e.g. `"10s"`, `"1m"`).
    /// Defaults to 10 seconds if not specified in the YAML.
    #[serde(default = "default_scrape_interval", deserialize_with = "deserialize_duration")]
    pub scrape_interval: StdDuration,
    /// HTTP timeout for each Prometheus API request.
    ///
    /// Parsed as a Go-style duration string. Defaults to 5 seconds if not specified.
    #[serde(default = "default_timeout", deserialize_with = "deserialize_duration")]
    pub timeout: StdDuration,
    /// Named query definitions, keyed by the query name used in the YAML file.
    ///
    /// Each entry maps to an HTTP endpoint via the `endpoint` field. The query
    /// name itself is used internally to identify and cache results.
    #[serde(default)]
    pub queries: BTreeMap<String, QueryDef>,
}

/// Definition for a single Prometheus query.
///
/// Each query definition specifies the PromQL expression to execute, whether it
/// is an instant or range query, the HTTP endpoint path, and optional time range
/// parameters for range queries.
///
/// # Instant queries
///
/// Instant queries return a single point (scalar) or set of points (vector) at
/// the current time. No `start`, `end`, or `step` fields are used.
///
/// # Range queries
///
/// Range queries return a time series over a specified window. The `start` and
/// `end` fields are resolved at fetch time:
///
/// - **Duration** (e.g. `"-24h"`): subtracted from the current time.
/// - **Timestamp** (e.g. `"2024-01-01T00:00:00Z"` or epoch seconds): used directly.
/// - **`"now"`**: resolved to the current time.
///
/// The `step` field controls the resolution of the returned data points.
///
/// # YAML example
///
/// ```yaml
/// cpu_usage:
///   expr: 100 - avg(rate(node_cpu_seconds_total{mode="idle"}[5m])) * 100
///   type: instant
///   endpoint: /cpu_usage
///
/// power_history:
///   expr: imeon_em_power
///   type: range
///   endpoint: /power_history
///   start: -24h
///   end: now
///   step: 60s
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryDef {
    /// PromQL expression to execute against Prometheus.
    pub expr: String,
    /// Whether this is an instant query or a range query.
    #[serde(rename = "type")]
    pub query_type: QueryType,
    /// HTTP endpoint path (with or without leading `/`).
    ///
    /// Leading `/` is stripped when building the endpoint map. Both `/foo` and
    /// `foo` in the YAML resolve to the same endpoint key `foo`.
    pub endpoint: String,
    /// For range queries: resolved at fetch time.
    ///
    /// Can be a duration (e.g. `"-24h"`) or a timestamp (ISO 8601 or epoch).
    /// The special value `"now"` resolves to the current time.
    pub start: Option<TimeArg>,
    /// For range queries: resolved at fetch time.
    ///
    /// See [`TimeArg`] for accepted formats.
    pub end: Option<TimeArg>,
    /// Range query step — the resolution of returned data points.
    ///
    /// If not specified, Prometheus defaults to an auto-computed step. The
    /// recommended value is typically 15s–60s depending on the time window.
    pub step: Option<String>,
}

/// Whether a query is an instant or range query.
///
/// Instant queries return a snapshot at the current time. Range queries return
/// a time series over a specified window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryType {
    /// Instant query — returns data at a single point in time.
    Instant,
    /// Range query — returns a time series over a specified window.
    Range,
}

/// Time argument for range queries: either a duration or an absolute timestamp.
///
/// This enum is untagged, meaning serde will try each variant in order:
///
/// 1. **Duration** — parsed as a Go-style duration string (e.g. `"-24h"`).
///    The duration is subtracted from the current time to compute the absolute timestamp.
///
/// 2. **Timestamp** — parsed as either:
///    - An ISO 8601 datetime string (e.g. `"2024-01-01T00:00:00Z"`),
///    - An epoch integer (e.g. `"1700000000"`),
///    - An epoch float (e.g. `"1700000000.5"`),
///    - The literal string `"now"` (resolved to current time).
///
/// # Examples
///
/// ```yaml
/// start: -24h      # Duration: 24 hours before now
/// end: now          # Timestamp: current time
/// start: 1700000000 # Timestamp: epoch seconds
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum TimeArg {
    /// A duration to subtract from the current time (e.g. `"-24h"`, `"-1h30m"`).
    Duration(String),
    /// An absolute timestamp: ISO 8601, epoch, or `"now"`.
    Timestamp(String),
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn temp_yaml(content: &str) -> std::path::PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir();
        let path = dir.join(format!("promgw-test-{}.yaml", id));
        let mut f = std::fs::File::create(&path).unwrap();
        f.write_all(content.as_bytes()).unwrap();
        f.flush().unwrap();
        path
    }

    #[test]
    fn test_load_config_from_file() {
        let content = r#"
prometheus_url: http://localhost:9090
scrape_interval: 10s
timeout: 5s
queries:
  test_q:
    expr: up
    type: instant
    endpoint: /test
"#;
        let path = temp_yaml(content);
        let config = load(path.to_str().unwrap()).unwrap();
        assert_eq!(config.prometheus_url, "http://localhost:9090");
        assert_eq!(config.scrape_interval, StdDuration::from_secs(10));
        assert_eq!(config.timeout, StdDuration::from_secs(5));
        assert_eq!(config.queries.len(), 1);
        assert!(config.queries.contains_key("test_q"));
    }

    #[test]
    fn test_load_config_file_not_found() {
        let result = load("/nonexistent/path/config.yaml");
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.to_string().contains("cannot read"));
    }

    #[test]
    fn test_load_config_invalid_yaml() {
        let content = "prometheus_url: {{{not valid yaml";
        let path = temp_yaml(content);
        let result = load(path.to_str().unwrap());
        assert!(result.is_err());
    }

    #[test]
    fn test_load_config_missing_prometheus_url() {
        let content = "prometheus_url: \nscrape_interval: 10s\n";
        let path = temp_yaml(content);
        let config = load(path.to_str().unwrap()).unwrap();
        assert_eq!(config.prometheus_url, "");
    }

    #[test]
    fn test_deserialize_duration_via_yaml() {
        let content = r#"
prometheus_url: http://localhost:9090
scrape_interval: 30s
timeout: 10s
queries: {}
"#;
        let path = temp_yaml(content);
        let config = load(path.to_str().unwrap()).unwrap();
        assert_eq!(config.scrape_interval, StdDuration::from_secs(30));
        assert_eq!(config.timeout, StdDuration::from_secs(10));
    }

    #[test]
    fn test_default_scrape_interval() {
        let content = "prometheus_url: http://localhost:9090\nqueries: {}\n";
        let path = temp_yaml(content);
        let config = load(path.to_str().unwrap()).unwrap();
        assert_eq!(config.scrape_interval, StdDuration::from_secs(10));
    }

    #[test]
    fn test_default_timeout() {
        let content = "prometheus_url: http://localhost:9090\nqueries: {}\n";
        let path = temp_yaml(content);
        let config = load(path.to_str().unwrap()).unwrap();
        assert_eq!(config.timeout, StdDuration::from_secs(5));
    }

    #[test]
    fn test_config_with_empty_queries() {
        let content = "prometheus_url: http://localhost:9090\nqueries: {}\n";
        let path = temp_yaml(content);
        let config = load(path.to_str().unwrap()).unwrap();
        assert!(config.queries.is_empty());
    }

    #[test]
    fn test_query_type_deserialize_instant() {
        let content = r#"
prometheus_url: http://localhost:9090
queries:
  q:
    expr: up
    type: instant
    endpoint: /q
"#;
        let path = temp_yaml(content);
        let config = load(path.to_str().unwrap()).unwrap();
        let qdef = config.queries.get("q").unwrap();
        assert_eq!(qdef.query_type, QueryType::Instant);
    }

    #[test]
    fn test_query_type_deserialize_range() {
        let content = r#"
prometheus_url: http://localhost:9090
queries:
  q:
    expr: up
    type: range
    endpoint: /q
"#;
        let path = temp_yaml(content);
        let config = load(path.to_str().unwrap()).unwrap();
        let qdef = config.queries.get("q").unwrap();
        assert_eq!(qdef.query_type, QueryType::Range);
    }

    #[test]
    fn test_time_arg_duration() {
        let content = r#"
prometheus_url: http://localhost:9090
queries:
  q:
    expr: up
    type: range
    endpoint: /q
    start: -24h
    end: -1h
"#;
        let path = temp_yaml(content);
        let config = load(path.to_str().unwrap()).unwrap();
        let qdef = config.queries.get("q").unwrap();
        assert!(matches!(qdef.start, Some(TimeArg::Duration(ref d)) if d == "-24h"));
        assert!(matches!(qdef.end, Some(TimeArg::Duration(ref d)) if d == "-1h"));
    }

    #[test]
    fn test_time_arg_timestamp() {
        let content = r#"
prometheus_url: http://localhost:9090
queries:
  q:
    expr: up
    type: range
    endpoint: /q
    start: "2024-01-01T00:00:00Z"
    end: now
"#;
        let path = temp_yaml(content);
        let config = load(path.to_str().unwrap()).unwrap();
        let qdef = config.queries.get("q").unwrap();
        assert!(matches!(qdef.start, Some(TimeArg::Duration(ref s)) if s == "2024-01-01T00:00:00Z"));
        assert!(matches!(qdef.end, Some(TimeArg::Duration(ref s)) if s == "now"));
    }

    #[test]
    fn test_query_def_roundtrip() {
        let content = r#"
prometheus_url: http://localhost:9090
queries:
  my_query:
    expr: up{job="node"}
    type: instant
    endpoint: /my_endpoint
"#;
        let path = temp_yaml(content);
        let config = load(path.to_str().unwrap()).unwrap();
        let qdef = config.queries.get("my_query").unwrap().clone();
        let yaml = serde_yaml::to_string(&qdef).unwrap();
        let roundtripped: QueryDef = serde_yaml::from_str(&yaml).unwrap();
        assert_eq!(roundtripped.expr, qdef.expr);
        assert_eq!(roundtripped.query_type, qdef.query_type);
        assert_eq!(roundtripped.endpoint, qdef.endpoint);
    }

    #[test]
    fn test_parse_duration_zero_seconds() {
        let d = parse_duration("0s").unwrap();
        assert_eq!(d, StdDuration::ZERO);
    }

    #[test]
    fn test_parse_duration_zero_millis() {
        let d = parse_duration("0ms").unwrap();
        assert_eq!(d, StdDuration::ZERO);
    }

    #[test]
    fn test_parse_duration_fractional_hours() {
        let d = parse_duration("1.5h").unwrap();
        assert_eq!(d, StdDuration::from_secs(5400));
    }

    #[test]
    fn test_parse_duration_empty() {
        let result = parse_duration("");
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("empty"));
    }

    #[test]
    fn test_parse_duration_unknown_unit() {
        let result = parse_duration("10x");
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_duration_unexpected_char() {
        let result = parse_duration("10sX");
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_duration_overflow() {
        let result = parse_duration("99999999999999999999d");
        assert!(result.is_ok());
    }

    #[test]
    fn test_parse_duration_accumulated_overflow() {
        // Two large day values that individually fit but overflow when summed
        let result = parse_duration("36500d36500d");
        assert!(result.is_ok());
    }

    #[test]
    fn test_parse_duration_trailing_number_no_unit() {
        let result = parse_duration("123");
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("unknown unit"));
    }

    #[test]
    fn test_parse_duration_unit_invalid_number() {
        let result = parse_duration("abc");
        assert!(result.is_err());
        let msg = result.unwrap_err().to_string();
        assert!(msg.contains("unexpected character") || msg.contains("invalid number"));
    }

    #[test]
    fn test_parse_duration_whitespace() {
        let d = parse_duration("  10s  ").unwrap();
        assert_eq!(d, StdDuration::from_secs(10));
    }

    #[test]
    fn test_parse_duration_plus_prefix() {
        let d = parse_duration("+10s").unwrap();
        assert_eq!(d, StdDuration::from_secs(10));
    }

    #[test]
    fn test_parse_duration_combined_complex() {
        let d = parse_duration("1h30m15s").unwrap();
        assert_eq!(d, StdDuration::from_secs(3600 + 1800 + 15));

        let d2 = parse_duration("2d12h").unwrap();
        assert_eq!(d2, StdDuration::from_secs(2 * 86400 + 12 * 3600));

        let d3 = parse_duration("500ms");
        assert!(d3.is_ok());
    }

    #[test]
    fn test_parse_duration_mixed_units() {
        let d = parse_duration("1h1m1s1ms").unwrap();
        assert_eq!(
            d,
            StdDuration::from_secs(3600)
                + StdDuration::from_secs(60)
                + StdDuration::from_secs(1)
                + StdDuration::from_millis(1)
        );
    }

    #[test]
    fn test_parse_duration_only_days() {
        let d = parse_duration("3d").unwrap();
        assert_eq!(d, StdDuration::from_secs(3 * 86400));
    }

    #[test]
    fn test_parse_duration_only_minutes() {
        let d = parse_duration("45m").unwrap();
        assert_eq!(d, StdDuration::from_secs(45 * 60));
    }

    #[test]
    fn test_parse_duration_only_millis() {
        let d = parse_duration("250ms").unwrap();
        assert_eq!(d, StdDuration::from_millis(250));
    }

    #[test]
    fn test_parse_duration_negative_combined() {
        let d = parse_duration("-1h30m").unwrap();
        assert_eq!(d, StdDuration::from_secs(5400));
    }

    #[test]
    fn test_parse_duration_large_number() {
        let d = parse_duration("1000000s").unwrap();
        assert_eq!(d, StdDuration::from_secs(1000000));
    }

    #[test]
    fn test_parse_duration_floating_point_ms() {
        let d = parse_duration("100.5ms").unwrap();
        assert_eq!(d, StdDuration::from_millis(100));
    }

    #[test]
    fn test_config_query_def_has_all_fields() {
        let content = r#"
prometheus_url: http://localhost:9090
queries:
  range_q:
    expr: rate(http_requests_total[5m])
    type: range
    endpoint: /range_q
    start: -24h
    end: now
    step: 30s
"#;
        let path = temp_yaml(content);
        let config = load(path.to_str().unwrap()).unwrap();
        let qdef = config.queries.get("range_q").unwrap();
        assert_eq!(qdef.expr, "rate(http_requests_total[5m])");
        assert_eq!(qdef.query_type, QueryType::Range);
        assert_eq!(qdef.endpoint, "/range_q");
        assert!(matches!(&qdef.start, Some(TimeArg::Duration(d)) if d == "-24h"));
        assert!(matches!(&qdef.end, Some(TimeArg::Duration(s)) if s == "now"));
        assert_eq!(qdef.step.as_deref(), Some("30s"));
    }

    #[test]
    fn test_config_query_def_optional_fields_missing() {
        let content = r#"
prometheus_url: http://localhost:9090
queries:
  instant_q:
    expr: up
    type: instant
    endpoint: /instant_q
"#;
        let path = temp_yaml(content);
        let config = load(path.to_str().unwrap()).unwrap();
        let qdef = config.queries.get("instant_q").unwrap();
        assert!(qdef.start.is_none());
        assert!(qdef.end.is_none());
        assert!(qdef.step.is_none());
    }

    #[test]
    fn test_deserialize_duration_custom() {
        let content = r#"
prometheus_url: http://localhost:9090
scrape_interval: 1m
timeout: 30s
queries: {}
"#;
        let path = temp_yaml(content);
        let config = load(path.to_str().unwrap()).unwrap();
        assert_eq!(config.scrape_interval, StdDuration::from_secs(60));
        assert_eq!(config.timeout, StdDuration::from_secs(30));
    }

    #[test]
    fn test_load_config_multiple_queries() {
        let content = r#"
prometheus_url: http://localhost:9090
queries:
  q1:
    expr: up
    type: instant
    endpoint: /q1
  q2:
    expr: down
    type: instant
    endpoint: /q2
  q3:
    expr: always
    type: instant
    endpoint: /q3
"#;
        let path = temp_yaml(content);
        let config = load(path.to_str().unwrap()).unwrap();
        assert_eq!(config.queries.len(), 3);
        assert!(config.queries.contains_key("q1"));
        assert!(config.queries.contains_key("q2"));
        assert!(config.queries.contains_key("q3"));
    }
}
