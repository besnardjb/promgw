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

//! Public wire-format types for Prometheus query results.
//!
//! These types define the compact JSON envelope returned by the `promgw` HTTP API.
//! They are intentionally serialisable in both directions (`Serialize` + `Deserialize`)
//! so that clients can produce and consume responses without additional transformation.
//!
//! The envelope always contains one of:
//! - [`Scalar`] — a single value at a single timestamp,
//! - [`Vector`] — multiple series at a single timestamp (instant vector),
//! - [`Matrix`] — multiple series each with multiple points (range vector),
//! - [`ErrorResult`] — an error state returned when the Prometheus fetch fails.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

mod f64_special {
    use serde::{Serializer, Deserializer};

    pub fn serialize<S: Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
        if value.is_nan() {
            serializer.serialize_str("NaN")
        } else if value.is_infinite() {
            if value.is_sign_positive() {
                serializer.serialize_str("Inf")
            } else {
                serializer.serialize_str("-Inf")
            }
        } else {
            serializer.serialize_f64(*value)
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
        struct F64Visitor;

        impl<'de> serde::de::Visitor<'de> for F64Visitor {
            type Value = f64;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a number or special value (NaN, Inf, -Inf)")
            }

            fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<f64, E> {
                Ok(v)
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<f64, E> {
                match v {
                    "NaN" => Ok(f64::NAN),
                    "Inf" => Ok(f64::INFINITY),
                    "-Inf" => Ok(f64::NEG_INFINITY),
                    _ => Err(E::custom(format!("unknown special value: {v}"))),
                }
            }
        }

        deserializer.deserialize_any(F64Visitor)
    }
}

/// Top-level result envelope — always present, one of scalar/vector/matrix/error.
///
/// Every HTTP response from `promgw` is wrapped in this envelope. The `data` field
/// carries the actual result payload, discriminated by its variant.
///
/// # Fields
///
/// | Field | Description |
/// |-------|-------------|
/// | `query` | The query name as defined in `config.yaml` (the map key under `queries:`). |
/// | `last_scrape` | Unix timestamp (UTC seconds) of the cache fetch that produced this result. |
/// | `data` | The result payload — one of [`Scalar`], [`Vector`], [`Matrix`], or [`ErrorResult`]. |
///
/// # Serialization
///
/// The `data` field uses `#[serde(flatten)]` so that the variant's discriminant
/// (e.g. `"type": "scalar"`) is merged directly into the top-level JSON object
/// rather than nested under a `"data"` key. This keeps the wire format flat and
/// easy to consume.
///
/// # Example (scalar)
///
/// ```json
/// {
///   "query": "my_query",
///   "last_scrape": 1700000000,
///   "type": "scalar",
///   "v": 42.5,
///   "ts": 1700000000
/// }
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResultEnvelope {
    /// The query name as defined in `config.yaml` (the map key under `queries:`).
    pub query: String,
    /// Unix timestamp of the fetch that produced this result (UTC seconds).
    pub last_scrape: i64,
    /// The result payload, flattened into the top-level JSON object.
    #[serde(flatten)]
    pub data: ResultData,
}

/// Discriminated result payload — scalar, vector, matrix, or error.
///
/// The `type` field in the serialized JSON determines which variant is active.
/// Variant names are serialized in `snake_case` (e.g. `"scalar"`, `"vector"`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ResultData {
    /// Single scalar sample: one value at one timestamp.
    Scalar(Scalar),
    /// Instant vector: multiple series, all at the same timestamp.
    Vector(Vector),
    /// Range vector (matrix): multiple series, each with multiple samples.
    Matrix(Matrix),
    /// Error state returned when the Prometheus fetch fails.
    Error(ErrorResult),
}

/// Single scalar sample: one value at one timestamp.
///
/// Represents a Prometheus scalar result — a lone numeric value paired with its
/// timestamp. Common sources include aggregations like `count()`, `sum()`, or
/// constant expressions.
///
/// # Fields
///
/// | Field | Description |
/// |-------|-------------|
/// | `value` | The numeric value, encoded as a decimal f64. Supports `NaN`, `Inf`, and `-Inf`. |
/// | `ts` | Unix timestamp (UTC seconds) of the sample. |
///
/// # Example
///
/// ```json
/// { "type": "scalar", "v": 42.5, "ts": 1700000000 }
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Scalar {
    /// The numeric value, encoded as a decimal f64.
    /// Accepts special strings `"NaN"`, `"Inf"`, `"-Inf"` from Prometheus.
    #[serde(rename = "v", serialize_with = "f64_special::serialize", deserialize_with = "f64_special::deserialize")]
    pub value: f64,
    /// Unix timestamp (UTC seconds) of the sample.
    #[serde(rename = "ts")]
    pub ts: i64,
}

/// Instant vector: multiple series, all at the same timestamp.
///
/// Represents a Prometheus instant vector result — a set of series each sharing
/// a single timestamp but carrying different label sets. Used for queries that
/// return current state (e.g. `node_cpu_seconds_total`).
///
/// # Fields
///
/// | Field | Description |
/// |-------|-------------|
/// | `series` | Series are sorted by label-set for determinism. |
///
/// # Determinism guarantee
///
/// Series within a vector are always sorted by (name, labels, value) so that
/// repeated calls to the same query produce identical JSON output — useful for
/// caching and diffing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Vector {
    /// Series are sorted by label-set for determinism.
    #[serde(rename = "s")]
    pub series: Vec<Sample>,
}

/// Range vector (matrix): multiple series, each with multiple samples.
///
/// Represents a Prometheus range vector result — time series data where each
/// series carries a sequence of points ordered by timestamp. Used for range
/// queries (e.g. `rate(http_requests_total[1h])`).
///
/// # Fields
///
/// | Field | Description |
/// |-------|-------------|
/// | `series` | Each series contains a name, label set, and ordered point list. |
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Matrix {
    /// Series, each containing name, labels, and ordered points.
    #[serde(rename = "s")]
    pub series: Vec<Series>,
}

/// A single sample within a vector series.
///
/// Represents one data point from an instant vector query. Each sample carries
/// its own label set (which may differ from other samples in the same vector)
/// and a single (timestamp, value) pair.
///
/// # Fields
///
/// | Field | Description |
/// |-------|-------------|
/// | `name` | Series identifier: `name` + `labels`. Labels must include all label-pair keys from the Prometheus `__name__` label and any selector labels. |
/// | `labels` | Label set as key→value map. Keys are sorted lexicographically (BTreeMap). |
/// | `value` | Sample value. |
/// | `ts` | Sample timestamp (UTC seconds). |
///
/// # Label set
///
/// The `labels` field is a `BTreeMap` which guarantees lexicographic key ordering.
/// This ensures deterministic serialization regardless of the order labels were
/// received from Prometheus.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Sample {
    /// Series identifier: `name` + `labels` (labels must include all label-pair keys
    /// from the Prometheus `__name__` label and any selector labels).
    #[serde(rename = "n")]
    pub name: String,
    /// Label set as key→value map. Keys are sorted lexicographically.
    #[serde(rename = "l", default)]
    pub labels: BTreeMap<String, String>,
    /// Sample value.
    #[serde(rename = "v", serialize_with = "f64_special::serialize", deserialize_with = "f64_special::deserialize")]
    pub value: f64,
    /// Sample timestamp (UTC seconds).
    #[serde(rename = "ts")]
    pub ts: i64,
}

/// A time series within a matrix result.
///
/// Represents one named time series from a range query, containing an ordered
/// list of timestamp-value points.
///
/// # Fields
///
/// | Field | Description |
/// |-------|-------------|
/// | `name` | Series name (typically the Prometheus `__name__` label value). |
/// | `labels` | Label set as key→value map. |
/// | `points` | Ordered sample list, sorted by timestamp ascending. |
///
/// # Ordering guarantee
///
/// Points within a series are always sorted by timestamp ascending to ensure
/// deterministic output and correct time-series semantics.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Series {
    /// Series name (typically the Prometheus `__name__` label value).
    #[serde(rename = "n")]
    pub name: String,
    /// Label set as key→value map.
    #[serde(rename = "l", default)]
    pub labels: BTreeMap<String, String>,
    /// Ordered sample list, sorted by timestamp ascending.
    #[serde(rename = "p")]
    pub points: Vec<Point>,
}

/// A single point in a time series.
///
/// The fundamental time-series data unit: one timestamp paired with one numeric value.
///
/// # Fields
///
/// | Field | Description |
/// |-------|-------------|
/// | `ts` | Unix timestamp (UTC seconds). |
/// | `value` | Numeric value at the given timestamp. |
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Point {
    /// Unix timestamp (UTC seconds).
    #[serde(rename = "ts")]
    pub ts: i64,
    /// Numeric value at the given timestamp.
    #[serde(rename = "v", serialize_with = "f64_special::serialize", deserialize_with = "f64_special::deserialize")]
    pub value: f64,
}

/// Error state returned when the Prometheus fetch fails.
///
/// When a query cannot be successfully fetched from Prometheus (network error,
/// query syntax error, timeout, etc.), this variant is used to carry the
/// error message in the response envelope.
///
/// # Example
///
/// ```json
/// { "type": "error", "e": "parse error at :1:3: unknown label \"foo\"" }
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ErrorResult {
    /// Human-readable error message from Prometheus or the conversion layer.
    #[serde(rename = "e")]
    pub error: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn sample_with_labels() -> Sample {
        let mut labels = BTreeMap::new();
        labels.insert("instance".to_string(), "localhost:9090".to_string());
        Sample {
            name: "up".to_string(),
            labels,
            value: 1.0,
            ts: 1700000000,
        }
    }

    fn sample_no_labels() -> Sample {
        Sample {
            name: "count".to_string(),
            labels: BTreeMap::new(),
            value: 42.0,
            ts: 1700000000,
        }
    }

    fn series_with_points() -> Series {
        let mut labels = BTreeMap::new();
        labels.insert("job".to_string(), "node".to_string());
        Series {
            name: "http_requests_total".to_string(),
            labels,
            points: vec![
                Point { ts: 1700000000, value: 10.0 },
                Point { ts: 1700000015, value: 20.0 },
                Point { ts: 1700000030, value: 30.0 },
            ],
        }
    }

    // ResultEnvelope roundtrip tests

    #[test]
    fn test_result_envelope_scalar_serialization() {
        let envelope = ResultEnvelope {
            query: "test_query".to_string(),
            last_scrape: 1700000000,
            data: ResultData::Scalar(Scalar { value: 42.5, ts: 1700000000 }),
        };
        let json = serde_json::to_string(&envelope).unwrap();
        let deserialized: ResultEnvelope = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.query, "test_query");
        assert_eq!(deserialized.last_scrape, 1700000000);
        assert!(matches!(deserialized.data, ResultData::Scalar(s) if (s.value - 42.5).abs() < f64::EPSILON));
    }

    #[test]
    fn test_result_envelope_vector_serialization() {
        let envelope = ResultEnvelope {
            query: "vector_query".to_string(),
            last_scrape: 1700000000,
            data: ResultData::Vector(Vector { series: vec![sample_with_labels()] }),
        };
        let json = serde_json::to_string(&envelope).unwrap();
        let deserialized: ResultEnvelope = serde_json::from_str(&json).unwrap();
        assert!(matches!(deserialized.data, ResultData::Vector(v) if v.series.len() == 1));
    }

    #[test]
    fn test_result_envelope_matrix_serialization() {
        let envelope = ResultEnvelope {
            query: "matrix_query".to_string(),
            last_scrape: 1700000000,
            data: ResultData::Matrix(Matrix { series: vec![series_with_points()] }),
        };
        let json = serde_json::to_string(&envelope).unwrap();
        let deserialized: ResultEnvelope = serde_json::from_str(&json).unwrap();
        assert!(matches!(deserialized.data, ResultData::Matrix(m) if m.series.len() == 1));
    }

    #[test]
    fn test_result_envelope_error_serialization() {
        let envelope = ResultEnvelope {
            query: "error_query".to_string(),
            last_scrape: 1700000000,
            data: ResultData::Error(ErrorResult { error: "something went wrong".to_string() }),
        };
        let json = serde_json::to_string(&envelope).unwrap();
        let deserialized: ResultEnvelope = serde_json::from_str(&json).unwrap();
        assert!(matches!(deserialized.data, ResultData::Error(e) if e.error == "something went wrong"));
    }

    // Scalar roundtrip

    #[test]
    fn test_scalar_roundtrip() {
        let scalar = Scalar { value: 42.5, ts: 1700000000 };
        let json = serde_json::to_string(&scalar).unwrap();
        let deserialized: Scalar = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.value, 42.5);
        assert_eq!(deserialized.ts, 1700000000);
    }

    #[test]
    fn test_scalar_nan_serialization() {
        let scalar = Scalar { value: f64::NAN, ts: 1700000000 };
        let json = serde_json::to_string(&scalar).unwrap();
        let deserialized: Scalar = serde_json::from_str(&json).unwrap();
        assert!(deserialized.value.is_nan());
    }

    #[test]
    fn test_scalar_inf_serialization() {
        let scalar = Scalar { value: f64::INFINITY, ts: 1700000000 };
        let json = serde_json::to_string(&scalar).unwrap();
        let deserialized: Scalar = serde_json::from_str(&json).unwrap();
        assert!(deserialized.value.is_infinite());
        assert!(deserialized.value > 0.0);
    }

    #[test]
    fn test_scalar_neg_inf_serialization() {
        let scalar = Scalar { value: f64::NEG_INFINITY, ts: 1700000000 };
        let json = serde_json::to_string(&scalar).unwrap();
        let deserialized: Scalar = serde_json::from_str(&json).unwrap();
        assert!(deserialized.value.is_infinite());
        assert!(deserialized.value < 0.0);
    }

    #[test]
    fn test_scalar_zero_value() {
        let scalar = Scalar { value: 0.0, ts: 0 };
        let json = serde_json::to_string(&scalar).unwrap();
        let deserialized: Scalar = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.value, 0.0);
        assert_eq!(deserialized.ts, 0);
    }

    // Vector roundtrip

    #[test]
    fn test_vector_roundtrip() {
        let vector = Vector { series: vec![sample_with_labels(), sample_no_labels()] };
        let json = serde_json::to_string(&vector).unwrap();
        let deserialized: Vector = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.series.len(), 2);
    }

    #[test]
    fn test_vector_empty_roundtrip() {
        let vector = Vector { series: vec![] };
        let json = serde_json::to_string(&vector).unwrap();
        let deserialized: Vector = serde_json::from_str(&json).unwrap();
        assert!(deserialized.series.is_empty());
    }

    #[test]
    fn test_vector_series_sorted_by_name() {
        let mut series = vec![
            Sample { name: "b_metric".to_string(), labels: BTreeMap::new(), value: 1.0, ts: 100 },
            Sample { name: "a_metric".to_string(), labels: BTreeMap::new(), value: 2.0, ts: 100 },
        ];
        series.sort_by(|a, b| {
            a.name.cmp(&b.name)
                .then_with(|| a.labels.cmp(&b.labels))
                .then_with(|| a.value.partial_cmp(&b.value).unwrap_or(std::cmp::Ordering::Equal))
        });
        assert_eq!(series[0].name, "a_metric");
        assert_eq!(series[1].name, "b_metric");
    }

    // Matrix roundtrip

    #[test]
    fn test_matrix_roundtrip() {
        let matrix = Matrix { series: vec![series_with_points()] };
        let json = serde_json::to_string(&matrix).unwrap();
        let deserialized: Matrix = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.series.len(), 1);
        assert_eq!(deserialized.series[0].points.len(), 3);
    }

    #[test]
    fn test_matrix_empty_roundtrip() {
        let matrix = Matrix { series: vec![] };
        let json = serde_json::to_string(&matrix).unwrap();
        let deserialized: Matrix = serde_json::from_str(&json).unwrap();
        assert!(deserialized.series.is_empty());
    }

    #[test]
    fn test_matrix_series_sorted_by_name() {
        let mut series = vec![
            Series {
                name: "b_series".to_string(),
                labels: BTreeMap::new(),
                points: vec![Point { ts: 1, value: 1.0 }],
            },
            Series {
                name: "a_series".to_string(),
                labels: BTreeMap::new(),
                points: vec![Point { ts: 1, value: 2.0 }],
            },
        ];
        series.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.labels.cmp(&b.labels)));
        assert_eq!(series[0].name, "a_series");
        assert_eq!(series[1].name, "b_series");
    }

    #[test]
    fn test_matrix_points_sorted_by_timestamp() {
        let mut points = vec![
            Point { ts: 3, value: 30.0 },
            Point { ts: 1, value: 10.0 },
            Point { ts: 2, value: 20.0 },
        ];
        points.sort_by_key(|p| p.ts);
        assert_eq!(points[0].ts, 1);
        assert_eq!(points[1].ts, 2);
        assert_eq!(points[2].ts, 3);
    }

    // ErrorResult roundtrip

    #[test]
    fn test_error_result_roundtrip() {
        let error_result = ErrorResult { error: "connection refused".to_string() };
        let json = serde_json::to_string(&error_result).unwrap();
        let deserialized: ErrorResult = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.error, "connection refused");
    }

    #[test]
    fn test_error_result_empty_error() {
        let error_result = ErrorResult { error: "".to_string() };
        let json = serde_json::to_string(&error_result).unwrap();
        let deserialized: ErrorResult = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.error, "");
    }

    #[test]
    fn test_error_result_unicode_error() {
        let error_result = ErrorResult { error: "erreur: connexion refusée ñ".to_string() };
        let json = serde_json::to_string(&error_result).unwrap();
        let deserialized: ErrorResult = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.error, "erreur: connexion refusée ñ");
    }

    // Sample tests

    #[test]
    fn test_sample_with_labels() {
        let sample = sample_with_labels();
        let json = serde_json::to_string(&sample).unwrap();
        let deserialized: Sample = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.name, "up");
        assert_eq!(deserialized.value, 1.0);
        assert_eq!(deserialized.ts, 1700000000);
        assert_eq!(deserialized.labels.get("instance"), Some(&"localhost:9090".to_string()));
    }

    #[test]
    fn test_sample_with_empty_labels() {
        let sample = sample_no_labels();
        let json = serde_json::to_string(&sample).unwrap();
        let deserialized: Sample = serde_json::from_str(&json).unwrap();
        assert!(deserialized.labels.is_empty());
    }

    // Series tests

    #[test]
    fn test_series_with_points() {
        let series = series_with_points();
        let json = serde_json::to_string(&series).unwrap();
        let deserialized: Series = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.name, "http_requests_total");
        assert_eq!(deserialized.points.len(), 3);
        assert_eq!(deserialized.labels.get("job"), Some(&"node".to_string()));
    }

    // Point tests

    #[test]
    fn test_point_serialization() {
        let point = Point { ts: 1700000000, value: 42.0 };
        let json = serde_json::to_string(&point).unwrap();
        let deserialized: Point = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.ts, 1700000000);
        assert_eq!(deserialized.value, 42.0);
    }

    #[test]
    fn test_point_negative_timestamp() {
        let point = Point { ts: -100, value: 1.0 };
        let json = serde_json::to_string(&point).unwrap();
        let deserialized: Point = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.ts, -100);
    }

    #[test]
    fn test_point_zero_values() {
        let point = Point { ts: 0, value: 0.0 };
        let json = serde_json::to_string(&point).unwrap();
        let deserialized: Point = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.ts, 0);
        assert_eq!(deserialized.value, 0.0);
    }

    // ResultData enum tagged deserialization

    #[test]
    fn test_result_data_enum_tagged_deserialization() {
        let scalar_json = r#"{"type":"scalar","v":42.0,"ts":1700000000}"#;
        let data: ResultData = serde_json::from_str(scalar_json).unwrap();
        assert!(matches!(data, ResultData::Scalar(_)));

        let vector_json = r#"{"type":"vector","s":[]}"#;
        let data: ResultData = serde_json::from_str(vector_json).unwrap();
        assert!(matches!(data, ResultData::Vector(_)));

        let matrix_json = r#"{"type":"matrix","s":[]}"#;
        let data: ResultData = serde_json::from_str(matrix_json).unwrap();
        assert!(matches!(data, ResultData::Matrix(_)));

        let error_json = r#"{"type":"error","e":"error msg"}"#;
        let data: ResultData = serde_json::from_str(error_json).unwrap();
        assert!(matches!(data, ResultData::Error(_)));
    }

    // JSON field name tests

    #[test]
    fn test_json_field_names() {
        let scalar = Scalar { value: 42.0, ts: 1700000000 };
        let json = serde_json::to_string(&scalar).unwrap();
        assert!(json.contains(r#""v""#));
        assert!(json.contains(r#""ts""#));
        assert!(!json.contains(r#""value""#));

        let sample = Sample {
            name: "test".to_string(),
            labels: BTreeMap::new(),
            value: 1.0,
            ts: 100,
        };
        let json = serde_json::to_string(&sample).unwrap();
        assert!(json.contains(r#""n""#));
        assert!(json.contains(r#""l""#));
        assert!(json.contains(r#""v""#));
        assert!(json.contains(r#""ts""#));

        let series = Series {
            name: "test".to_string(),
            labels: BTreeMap::new(),
            points: vec![Point { ts: 1, value: 1.0 }],
        };
        let json = serde_json::to_string(&series).unwrap();
        assert!(json.contains(r#""n""#));
        assert!(json.contains(r#""l""#));
        assert!(json.contains(r#""p""#));

        let error = ErrorResult { error: "err".to_string() };
        let json = serde_json::to_string(&error).unwrap();
        assert!(json.contains(r#""e""#));
    }

    // Empty container tests

    #[test]
    fn test_empty_vector() {
        let vector = Vector { series: vec![] };
        assert!(vector.series.is_empty());
        let json = serde_json::to_string(&vector).unwrap();
        assert_eq!(json, "{\"s\":[]}");
    }

    #[test]
    fn test_empty_matrix() {
        let matrix = Matrix { series: vec![] };
        assert!(matrix.series.is_empty());
        let json = serde_json::to_string(&matrix).unwrap();
        assert_eq!(json, "{\"s\":[]}");
    }

    // ResultEnvelope specific tests

    #[test]
    fn test_result_envelope_query_name() {
        let envelope = ResultEnvelope {
            query: "my_query".to_string(),
            last_scrape: 12345,
            data: ResultData::Scalar(Scalar { value: 1.0, ts: 12345 }),
        };
        assert_eq!(envelope.query, "my_query");
        assert_eq!(envelope.last_scrape, 12345);
    }

    #[test]
    fn test_result_envelope_clone() {
        let envelope = ResultEnvelope {
            query: "q".to_string(),
            last_scrape: 0,
            data: ResultData::Scalar(Scalar { value: 1.0, ts: 0 }),
        };
        let cloned = envelope.clone();
        assert_eq!(cloned.query, envelope.query);
        assert_eq!(cloned.last_scrape, envelope.last_scrape);
    }

    #[test]
    fn test_result_data_clone() {
        let data = ResultData::Scalar(Scalar { value: 1.0, ts: 0 });
        let cloned = data.clone();
        assert!(matches!(cloned, ResultData::Scalar(s) if s.value == 1.0));
    }

    #[test]
    fn test_scalar_json_has_correct_fields() {
        let scalar = Scalar { value: 42.0, ts: 1700000000 };
        let json = serde_json::to_string(&scalar).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert!(parsed.get("v").is_some());
        assert!(parsed.get("ts").is_some());
    }

    #[test]
    fn test_sample_json_has_correct_fields() {
        let sample = Sample {
            name: "test".to_string(),
            labels: BTreeMap::new(),
            value: 1.0,
            ts: 100,
        };
        let json = serde_json::to_string(&sample).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert!(parsed.get("n").is_some());
        assert!(parsed.get("l").is_some());
        assert!(parsed.get("v").is_some());
        assert!(parsed.get("ts").is_some());
    }

    #[test]
    fn test_series_json_has_correct_fields() {
        let series = Series {
            name: "test".to_string(),
            labels: BTreeMap::new(),
            points: vec![Point { ts: 1, value: 1.0 }],
        };
        let json = serde_json::to_string(&series).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert!(parsed.get("n").is_some());
        assert!(parsed.get("l").is_some());
        assert!(parsed.get("p").is_some());
    }

    #[test]
    fn test_error_result_json_has_correct_fields() {
        let error = ErrorResult { error: "msg".to_string() };
        let json = serde_json::to_string(&error).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert!(parsed.get("e").is_some());
    }

    #[test]
    fn test_vector_json_format() {
        let vector = Vector { series: vec![sample_with_labels()] };
        let json = serde_json::to_string(&vector).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        let s_array = parsed.get("s").unwrap().as_array().unwrap();
        assert_eq!(s_array.len(), 1);
    }

    #[test]
    fn test_matrix_json_format() {
        let matrix = Matrix { series: vec![series_with_points()] };
        let json = serde_json::to_string(&matrix).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        let s_array = parsed.get("s").unwrap().as_array().unwrap();
        assert_eq!(s_array.len(), 1);
        let first_series = s_array[0].clone();
        let p_array = first_series.get("p").unwrap().as_array().unwrap();
        assert_eq!(p_array.len(), 3);
    }

    #[test]
    fn test_result_envelope_scalar_json_format() {
        let envelope = ResultEnvelope {
            query: "q".to_string(),
            last_scrape: 100,
            data: ResultData::Scalar(Scalar { value: 42.0, ts: 100 }),
        };
        let json = serde_json::to_string(&envelope).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed["query"], "q");
        assert_eq!(parsed["last_scrape"], 100);
        assert_eq!(parsed["type"], "scalar");
        assert_eq!(parsed["v"], 42.0);
        assert_eq!(parsed["ts"], 100);
    }

    #[test]
    fn test_result_envelope_vector_json_format() {
        let envelope = ResultEnvelope {
            query: "q".to_string(),
            last_scrape: 100,
            data: ResultData::Vector(Vector { series: vec![sample_with_labels()] }),
        };
        let json = serde_json::to_string(&envelope).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed["query"], "q");
        assert_eq!(parsed["type"], "vector");
    }

    #[test]
    fn test_result_envelope_matrix_json_format() {
        let envelope = ResultEnvelope {
            query: "q".to_string(),
            last_scrape: 100,
            data: ResultData::Matrix(Matrix { series: vec![series_with_points()] }),
        };
        let json = serde_json::to_string(&envelope).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed["query"], "q");
        assert_eq!(parsed["type"], "matrix");
    }

    #[test]
    fn test_result_envelope_error_json_format() {
        let envelope = ResultEnvelope {
            query: "q".to_string(),
            last_scrape: 100,
            data: ResultData::Error(ErrorResult { error: "fail".to_string() }),
        };
        let json = serde_json::to_string(&envelope).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed["query"], "q");
        assert_eq!(parsed["type"], "error");
        assert_eq!(parsed["e"], "fail");
    }

    #[test]
    fn test_point_negative_value() {
        let point = Point { ts: 100, value: -42.0 };
        let json = serde_json::to_string(&point).unwrap();
        let deserialized: Point = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.value, -42.0);
    }

    #[test]
    fn test_point_large_timestamp() {
        let point = Point { ts: i64::MAX, value: 1.0 };
        let json = serde_json::to_string(&point).unwrap();
        let deserialized: Point = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.ts, i64::MAX);
    }

    #[test]
    fn test_sample_unicode_name() {
        let sample = Sample {
            name: "日本語".to_string(),
            labels: BTreeMap::new(),
            value: 1.0,
            ts: 100,
        };
        let json = serde_json::to_string(&sample).unwrap();
        let deserialized: Sample = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.name, "日本語");
    }

    #[test]
    fn test_sample_unicode_label() {
        let mut labels = BTreeMap::new();
        labels.insert("key".to_string(), "日本語".to_string());
        let sample = Sample {
            name: "test".to_string(),
            labels,
            value: 1.0,
            ts: 100,
        };
        let json = serde_json::to_string(&sample).unwrap();
        let deserialized: Sample = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.labels.get("key"), Some(&"日本語".to_string()));
    }

    #[test]
    fn test_result_envelope_negative_last_scrape() {
        let envelope = ResultEnvelope {
            query: "q".to_string(),
            last_scrape: -100,
            data: ResultData::Scalar(Scalar { value: 1.0, ts: 0 }),
        };
        let json = serde_json::to_string(&envelope).unwrap();
        let deserialized: ResultEnvelope = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.last_scrape, -100);
    }

    #[test]
    fn test_scalar_special_values() {
        let nan = Scalar { value: f64::NAN, ts: 0 };
        let json = serde_json::to_string(&nan).unwrap();
        let deserialized: Scalar = serde_json::from_str(&json).unwrap();
        assert!(deserialized.value.is_nan());

        let inf = Scalar { value: f64::INFINITY, ts: 0 };
        let json = serde_json::to_string(&inf).unwrap();
        let deserialized: Scalar = serde_json::from_str(&json).unwrap();
        assert!(deserialized.value.is_infinite());

        let neg_inf = Scalar { value: f64::NEG_INFINITY, ts: 0 };
        let json = serde_json::to_string(&neg_inf).unwrap();
        let deserialized: Scalar = serde_json::from_str(&json).unwrap();
        assert!(deserialized.value.is_infinite());
    }

    #[test]
    fn test_vector_multiple_series_deterministic_sort() {
        let mut series = vec![
            Sample { name: "c".to_string(), labels: BTreeMap::new(), value: 3.0, ts: 100 },
            Sample { name: "a".to_string(), labels: BTreeMap::new(), value: 1.0, ts: 100 },
            Sample { name: "b".to_string(), labels: BTreeMap::new(), value: 2.0, ts: 100 },
        ];
        series.sort_by(|a, b| {
            a.name.cmp(&b.name)
                .then_with(|| a.labels.cmp(&b.labels))
                .then_with(|| a.value.partial_cmp(&b.value).unwrap_or(std::cmp::Ordering::Equal))
        });
        assert_eq!(series[0].name, "a");
        assert_eq!(series[1].name, "b");
        assert_eq!(series[2].name, "c");
    }

    #[test]
    fn test_matrix_multiple_series_deterministic_sort() {
        let mut series = vec![
            Series { name: "b".to_string(), labels: BTreeMap::new(), points: vec![] },
            Series { name: "a".to_string(), labels: BTreeMap::new(), points: vec![] },
        ];
        series.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.labels.cmp(&b.labels)));
        assert_eq!(series[0].name, "a");
        assert_eq!(series[1].name, "b");
    }

    #[test]
    fn test_result_envelope_deserialize_scalar() {
        let json = r#"{"query":"q","last_scrape":100,"type":"scalar","v":42.0,"ts":100}"#;
        let envelope: ResultEnvelope = serde_json::from_str(json).unwrap();
        assert_eq!(envelope.query, "q");
        assert_eq!(envelope.last_scrape, 100);
        assert!(matches!(envelope.data, ResultData::Scalar(_)));
    }

    #[test]
    fn test_result_envelope_deserialize_vector() {
        let json = r#"{"query":"q","last_scrape":100,"type":"vector","s":[]}"#;
        let envelope: ResultEnvelope = serde_json::from_str(json).unwrap();
        assert!(matches!(envelope.data, ResultData::Vector(_)));
    }

    #[test]
    fn test_result_envelope_deserialize_matrix() {
        let json = r#"{"query":"q","last_scrape":100,"type":"matrix","s":[]}"#;
        let envelope: ResultEnvelope = serde_json::from_str(json).unwrap();
        assert!(matches!(envelope.data, ResultData::Matrix(_)));
    }

    #[test]
    fn test_result_envelope_deserialize_error() {
        let json = r#"{"query":"q","last_scrape":100,"type":"error","e":"err"}"#;
        let envelope: ResultEnvelope = serde_json::from_str(json).unwrap();
        assert!(matches!(envelope.data, ResultData::Error(_)));
    }

    #[test]
    fn test_sample_labels_btreemap_sorted() {
        let mut labels = BTreeMap::new();
        labels.insert("z".to_string(), "1".to_string());
        labels.insert("a".to_string(), "2".to_string());
        let sample = Sample {
            name: "test".to_string(),
            labels,
            value: 1.0,
            ts: 100,
        };
        let json = serde_json::to_string(&sample).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        let l_obj = parsed.get("l").unwrap().as_object().unwrap();
        let keys: Vec<&String> = l_obj.keys().collect();
        assert_eq!(keys, vec![&"a".to_string(), &"z".to_string()]);
    }

    #[test]
    fn test_result_data_debug() {
        let data = ResultData::Scalar(Scalar { value: 1.0, ts: 0 });
        let debug = format!("{:?}", data);
        assert!(!debug.is_empty());
    }

    #[test]
    fn test_result_envelope_debug() {
        let envelope = ResultEnvelope {
            query: "q".to_string(),
            last_scrape: 0,
            data: ResultData::Scalar(Scalar { value: 1.0, ts: 0 }),
        };
        let debug = format!("{:?}", envelope);
        assert!(!debug.is_empty());
    }
}
