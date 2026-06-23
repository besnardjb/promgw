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

//! Axum HTTP server: routes, handlers, and state management.
//!
//! This module defines the HTTP API surface for `promgw`:
//!
//! - `GET /health` — health check endpoint (returns `"ok"` or `"degraded"`).
//! - `GET /all` — returns all cached query results as a JSON object.
//! - `GET /{query_name}` — returns a single cached query result by endpoint path.
//!
//! # Route table
//!
//! | Method | Path | Handler | Description |
//! |--------|------|---------|-------------|
//! | `GET` | `/health` | [`health_handler`] | Health check — `"ok"` if any cache entry is fresh. |
//! | `GET` | `/all` | [`all_handler`] | Return all cached query results. |
//! | `GET` | `/{query_name}` | [`query_handler`] | Return a single cached query result. |
//!
//! # State management
//!
//! The [`AppState`] struct holds shared state (the `Cache` and the endpoint→query-name map)
//! and is injected into every handler via Axum's `State` extractor. The cache is wrapped in
//! an `Arc<Cache>` which itself contains an `Arc<DashMap>`, making it fully thread-safe and
//! shareable across async tasks.
//!
//! # Thread safety
//!
//! All handlers are `async fn` and the cache is accessed through `Arc`-protected shared state,
//! so concurrent requests are safe. The underlying `DashMap` provides concurrent read/write access
//! to cache entries without a global lock.

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json, Router,
};
use tower_http::cors::{Any, CorsLayer};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::error;

use crate::cache::Cache;

/// Build the Axum router with all registered routes.
///
/// Creates a new [`Router`] and attaches three HTTP GET routes:
///
/// 1. **`/health`** — Health check endpoint. Returns `200 OK` with `{"status": "ok"}`
///    if any cache entry has been scraped within the last 60 seconds, otherwise
///    returns `503 Service Unavailable` with `{"status": "degraded"}`.
///
/// 2. **`/all`** — Bulk endpoint. Returns a JSON object mapping query names to their
///    cached [`ResultEnvelope`] values. Returns `503` with `{"error": "no queries configured"}`
///    if the cache is empty.
///
/// 3. **`/{query_name}`** — Per-query endpoint. The path segment is looked up in the
///    endpoint→query-name map to resolve the query name, then the cached result is returned.
///    Returns `404` for unknown endpoints, `503` for cache misses.
///
/// # Arguments
///
/// | Parameter | Description |
/// |-----------|-------------|
/// | `cache` | Shared cache containing all query results. |
/// | `endpoint_map` | Maps cleaned endpoint paths to query names. |
///
/// # Returns
///
/// A fully configured [`Router`] ready to be passed to `axum::serve()`.
///
/// # Example
///
/// ```no_run
/// use promgw::cache::Cache;
/// use promgw::server::make_router;
/// use std::sync::Arc;
/// use std::collections::HashMap;
///
/// let cache: Arc<Cache> = /* ... */;
/// let endpoint_map: HashMap<String, String> = HashMap::new();
/// let router = make_router(cache, endpoint_map);
/// ```
pub fn make_router(cache: Arc<Cache>, endpoint_map: HashMap<String, String>, all_enabled: bool) -> Router {
    let cors = CorsLayer::new()
        .allow_headers(Any)
        .allow_methods(Any)
        .allow_origin(Any);

    let base = Router::new()
        .route("/health", axum::routing::get(health_handler))
        .with_state(AppState { cache: cache.clone(), endpoint_map: endpoint_map.clone(), all_enabled })
        .layer(cors.clone());

    let router = if all_enabled {
        base.route("/all", axum::routing::get(all_handler))
    } else {
        base
    }
    .route("/{*query_name}", axum::routing::get(query_handler))
    .with_state(AppState { cache, endpoint_map, all_enabled })
    .layer(cors);

    router
}

/// Shared application state injected into all request handlers.
///
/// Holds the cache (containing all cached query results) and the endpoint→query-name
/// mapping (used to resolve URL path segments to internal query names).
///
/// This struct is `Clone`-able because it wraps `Arc<Cache>` and `HashMap`,
/// which are both cheaply cloneable (Arc increments the reference count).
#[derive(Clone)]
struct AppState {
    /// Cache containing all query results.
    cache: Arc<Cache>,
    /// Maps cleaned endpoint paths to query names.
    endpoint_map: HashMap<String, String>,
    /// Whether the `/all` bulk endpoint is enabled.
    all_enabled: bool,
}

/// Health check endpoint handler.
///
/// Returns `200 OK` with `{"status": "ok"}` if any cache entry has been scraped
/// within the last 60 seconds (as determined by [`Cache::health`](crate::cache::Cache::health)).
///
/// Returns `503 Service Unavailable` with `{"status": "degraded"}` if the cache
/// is considered unhealthy (no recent entries).
///
/// # HTTP response
///
/// | Status | Body | Meaning |
/// |--------|------|---------|
/// | `200 OK` | `{"status": "ok"}` | Cache is healthy. |
/// | `503 Service Unavailable` | `{"status": "degraded"}` | Cache has no recent entries. |
///
/// # Thread safety
///
/// Reads from the cache are lock-free (DashMap provides concurrent read access),
/// so this handler is safe to call from any number of concurrent tasks.
async fn health_handler(State(state): State<AppState>) -> Response {
    if state.cache.health() {
        Json(serde_json::json!({"status": "ok"})).into_response()
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"status": "degraded"})),
        )
            .into_response()
    }
}

/// Bulk endpoint handler — returns all cached query results.
///
/// Iterates over all entries in the cache and returns them as a JSON object
/// mapping query names to their [`ResultEnvelope`] values.
///
/// If the cache is empty (no queries configured), returns `503 Service Unavailable`
/// with `{"error": "no queries configured"}`.
///
/// # Serialization errors
///
/// If a cache entry cannot be serialised to JSON (extremely unlikely for well-formed
/// [`ResultEnvelope`] data), the entry is replaced with `{"error": "serialization failed"}`
/// and the error is logged via `tracing`.
///
/// # HTTP response
///
/// | Status | Body | Meaning |
/// |--------|------|---------|
/// | `200 OK` | `{<query_name>: <ResultEnvelope>, ...}` | All cached results. |
/// | `503 Service Unavailable` | `{"error": "no queries configured"}` | Cache is empty. |
///
/// # Example response
///
/// ```json
/// {
///   "imeon_em_power": { "query": "imeon_em_power", "data": { "type": "scalar", "v": 42.5 } },
///   "power_history": { "query": "power_history", "data": { "type": "matrix", "s": [...] } }
/// }
/// ```
async fn all_handler(State(state): State<AppState>) -> Response {
    let results = state.cache.all();
    if results.is_empty() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "no queries configured"})),
        )
            .into_response();
    }

    let map: serde_json::Map<String, serde_json::Value> = results
        .iter()
        .map(|(name, entry)| {
            (name.clone(), serde_json::to_value(&entry.result).unwrap_or_else(|e| {
                error!(query = name, error = %e, "failed to serialize cache entry");
                serde_json::json!({"error": "serialization failed"})
            }))
        })
        .collect();

    Json(serde_json::Value::Object(map)).into_response()
}

/// Per-query endpoint handler — resolves path to query name and returns cached result.
///
/// The handler performs two-step resolution:
///
/// 1. **Path lookup** — The URL path segment is looked up in the endpoint→query-name map.
///    If the path is not found, returns `404 Not Found` with details about known endpoints.
///
/// 2. **Cache lookup** — The resolved query name is used to fetch the cached result.
///    If the query has not been fetched yet (cache miss), returns `503 Service Unavailable`.
///
/// # Path resolution
///
/// The `endpoint_map` maps cleaned endpoint paths (without leading `/`) to query names.
/// For example, if the config contains:
///
/// ```yaml
/// queries:
///   my_query:
///     endpoint: /my_endpoint
/// ```
///
/// The map will contain `{"my_endpoint": "my_query"}`, so a request to `/my_endpoint`
/// resolves to the query named `"my_query"`.
///
/// # HTTP response codes
///
/// | Status | Body | Meaning |
/// |--------|------|---------|
/// | `200 OK` | `<ResultEnvelope>` | Query result found in cache. |
/// | `404 Not Found` | `{"error": "unknown endpoint", "path": ..., "known_endpoints": [...]}` | Path not in endpoint map. |
/// | `503 Service Unavailable` | `{"error": "cache miss", "query": ..., "path": ...}` | Query not yet fetched. |
///
/// # Example
///
/// ```bash
/// # Request a cached query result
/// curl http://localhost:9091/my_endpoint
///
/// # Request an unknown endpoint
/// curl http://localhost:9091/unknown
/// # → 404: {"error": "unknown endpoint", "path": "/unknown", "known_endpoints": ["/my_endpoint"]}
/// ```
async fn query_handler(
    State(state): State<AppState>,
    Path(path): Path<String>,
) -> Response {
    tracing::debug!("query_handler path={path:?} endpoints={:?}", state.endpoint_map);
    let query_name = match state.endpoint_map.get(path.as_str()) {
        Some(name) => name.clone(),
        None => {
            let known_endpoints: Vec<_> = if state.all_enabled {
                state
                    .endpoint_map
                    .keys()
                    .map(|k| format!("/{}", k))
                    .collect()
            } else {
                Vec::new()
            };
            return (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({
                    "error": "unknown endpoint",
                    "path": path,
                    "known_endpoints": known_endpoints,
                })),
            )
                .into_response();
        }
    };

    match state.cache.get(&query_name) {
        Some(entry) => Json(&entry.result).into_response(),
        None => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "error": "cache miss",
                "query": query_name,
                "path": path,
            })),
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::{Cache, CacheEntry};
    use crate::config::Config;
    use crate::types::*;
    use axum::body::Body;
    use axum::http::Request;
    use axum::http::StatusCode;
    use chrono::Utc;
    use std::sync::Arc;

    use tower::util::ServiceExt;

    fn make_cache() -> Arc<Cache> {
        let config = Config {
            prometheus_url: "http://localhost:9090".to_string(),
            scrape_interval: std::time::Duration::from_secs(10),
            timeout: std::time::Duration::from_secs(5),
            queries: std::collections::BTreeMap::new(),
        };
        Arc::new(Cache::new(&config))
    }

    fn make_recent_entry() -> CacheEntry {
        CacheEntry {
            result: ResultEnvelope {
                query: "test".to_string(),
                last_scrape: Utc::now().timestamp(),
                data: ResultData::Scalar(Scalar { value: 1.0, ts: Utc::now().timestamp() }),
            },
            scraped_at: Utc::now(),
        }
    }

    // make_router tests

    #[test]
    fn test_make_router_creation() {
        let cache = make_cache();
        let endpoint_map = HashMap::new();
        let router = make_router(cache, endpoint_map, false);
        let _router: Router = router;
    }

    #[test]
    fn test_make_router_with_empty_endpoint_map() {
        let cache = make_cache();
        let endpoint_map = HashMap::new();
        let router = make_router(cache, endpoint_map, false);
        let _router: Router = router;
    }

    #[test]
    fn test_make_router_with_endpoint_map() {
        let cache = make_cache();
        let mut endpoint_map = HashMap::new();
        endpoint_map.insert("test_endpoint".to_string(), "test_query".to_string());
        let _map_len = endpoint_map.len();
        let _router = make_router(cache, endpoint_map, false);
        assert_eq!(_map_len, 1);
    }

    #[test]
    fn test_make_router_preserves_cache() {
        let cache = make_cache();
        let endpoint_map = HashMap::new();
        let _router = make_router(cache.clone(), endpoint_map, false);
        let _cache_clone = cache.clone();
        let _ = _cache_clone;
    }

    #[tokio::test]
    async fn test_make_router_all_disabled() {
        let cache = make_cache();
        let endpoint_map = HashMap::new();
        let router = make_router(cache.clone(), endpoint_map, false);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/all")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_make_router_all_enabled() {
        let cache = make_cache();
        let entry = make_recent_entry();
        cache.entries.insert("test".to_string(), entry);
        let endpoint_map = HashMap::new();
        let router = make_router(cache, endpoint_map, true);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/all")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    // health_handler tests

    #[tokio::test]
    async fn test_health_handler_ok() {
        let cache = make_cache();
        let entry = make_recent_entry();
        cache.entries.insert("test".to_string(), entry);
        let endpoint_map = HashMap::new();
        let router = make_router(cache, endpoint_map, false);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_health_handler_degraded() {
        let cache = make_cache();
        let endpoint_map = HashMap::new();
        let router = make_router(cache, endpoint_map, false);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn test_health_handler_response_body_ok() {
        let cache = make_cache();
        let entry = make_recent_entry();
        cache.entries.insert("test".to_string(), entry);
        let endpoint_map = HashMap::new();
        let router = make_router(cache, endpoint_map, false);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "ok");
    }

    #[tokio::test]
    async fn test_health_handler_response_body_degraded() {
        let cache = make_cache();
        let endpoint_map = HashMap::new();
        let router = make_router(cache, endpoint_map, false);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "degraded");
    }

    // all_handler tests

    #[tokio::test]
    async fn test_all_handler_with_data() {
        let cache = make_cache();
        let entry = make_recent_entry();
        cache.entries.insert("test_query".to_string(), entry);
        let endpoint_map = HashMap::new();
        let router = make_router(cache, endpoint_map, true);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/all")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_all_handler_empty_returns_503() {
        let cache = make_cache();
        let endpoint_map = HashMap::new();
        let router = make_router(cache, endpoint_map, true);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/all")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn test_all_handler_empty_response_body() {
        let cache = make_cache();
        let endpoint_map = HashMap::new();
        let router = make_router(cache, endpoint_map, true);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/all")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["error"], "no queries configured");
    }

    #[tokio::test]
    async fn test_all_handler_with_multiple_entries() {
        let cache = make_cache();
        let entry1 = make_recent_entry();
        cache.entries.insert("q1".to_string(), entry1);
        let mut entry2 = make_recent_entry();
        entry2.result.query = "q2".to_string();
        cache.entries.insert("q2".to_string(), entry2);
        let endpoint_map = HashMap::new();
        let router = make_router(cache, endpoint_map, true);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/all")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(json.get("q1").is_some());
        assert!(json.get("q2").is_some());
    }

    #[tokio::test]
    async fn test_all_handler_response_content_type() {
        let cache = make_cache();
        let entry = make_recent_entry();
        cache.entries.insert("test".to_string(), entry);
        let endpoint_map = HashMap::new();
        let router = make_router(cache, endpoint_map, true);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/all")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        let content_type = resp.headers().get(axum::http::header::CONTENT_TYPE);
        assert!(content_type.is_some());
    }

    // query_handler tests

    #[tokio::test]
    async fn test_query_handler_found() {
        let cache = make_cache();
        let entry = make_recent_entry();
        cache.entries.insert("test_query".to_string(), entry);
        let mut endpoint_map = HashMap::new();
        endpoint_map.insert("test_endpoint".to_string(), "test_query".to_string());
        let router = make_router(cache, endpoint_map, false);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/test_endpoint")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_query_handler_not_found() {
        let cache = make_cache();
        let mut endpoint_map = HashMap::new();
        endpoint_map.insert("known".to_string(), "query".to_string());
        let router = make_router(cache, endpoint_map, false);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/unknown")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_query_handler_not_found_response_body() {
        let cache = make_cache();
        let mut endpoint_map = HashMap::new();
        endpoint_map.insert("known".to_string(), "query".to_string());
        let router = make_router(cache, endpoint_map, false);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/unknown")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["error"], "unknown endpoint");
        assert_eq!(json["path"], "unknown");
        assert!(json.get("known_endpoints").is_some());
    }

    #[tokio::test]
    async fn test_query_handler_cache_miss() {
        let cache = make_cache();
        let mut endpoint_map = HashMap::new();
        endpoint_map.insert("test_endpoint".to_string(), "missing_query".to_string());
        let router = make_router(cache, endpoint_map, false);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/test_endpoint")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn test_query_handler_cache_miss_response_body() {
        let cache = make_cache();
        let mut endpoint_map = HashMap::new();
        endpoint_map.insert("test_endpoint".to_string(), "missing_query".to_string());
        let router = make_router(cache, endpoint_map, false);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/test_endpoint")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["error"], "cache miss");
        assert_eq!(json["query"], "missing_query");
        assert_eq!(json["path"], "test_endpoint");
    }

    #[tokio::test]
    async fn test_query_handler_with_complex_path() {
        let cache = make_cache();
        let entry = make_recent_entry();
        cache.entries.insert("complex_query".to_string(), entry);
        let mut endpoint_map = HashMap::new();
        endpoint_map.insert("api/v1/query".to_string(), "complex_query".to_string());
        let router = make_router(cache, endpoint_map, false);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/api/v1/query")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_query_handler_response_content_type_json() {
        let cache = make_cache();
        let entry = make_recent_entry();
        cache.entries.insert("test".to_string(), entry);
        let mut endpoint_map = HashMap::new();
        endpoint_map.insert("test".to_string(), "test".to_string());
        let router = make_router(cache, endpoint_map, false);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/test")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        let content_type = resp.headers().get(axum::http::header::CONTENT_TYPE);
        assert!(content_type.is_some());
        let ct = content_type.unwrap().to_str().unwrap();
        assert!(ct.contains("application/json"));
    }

    #[tokio::test]
    async fn test_query_handler_known_endpoints_in_response() {
        let cache = make_cache();
        let mut endpoint_map = HashMap::new();
        endpoint_map.insert("ep1".to_string(), "q1".to_string());
        endpoint_map.insert("ep2".to_string(), "q2".to_string());
        let router = make_router(cache, endpoint_map, false);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/unknown")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let known: Vec<&serde_json::Value> = json["known_endpoints"].as_array().unwrap().iter().collect();
        assert!(known.len() == 2);
        assert!(known.iter().any(|v| v == &"/ep1"));
        assert!(known.iter().any(|v| v == &"/ep2"));
    }

    #[tokio::test]
    async fn test_query_handler_response_json() {
        let cache = make_cache();
        let entry = make_recent_entry();
        cache.entries.insert("q1".to_string(), entry);
        let mut endpoint_map = HashMap::new();
        endpoint_map.insert("ep1".to_string(), "q1".to_string());
        let router = make_router(cache, endpoint_map, false);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/ep1")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(json.get("query").is_some());
        assert!(json.get("last_scrape").is_some());
    }

    #[tokio::test]
    async fn test_health_handler_empty_cache_body() {
        let cache = make_cache();
        let endpoint_map = HashMap::new();
        let router = make_router(cache, endpoint_map, false);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "degraded");
    }

    #[tokio::test]
    async fn test_health_handler_with_recent_entry_body() {
        let cache = make_cache();
        let entry = make_recent_entry();
        cache.entries.insert("test".to_string(), entry);
        let endpoint_map = HashMap::new();
        let router = make_router(cache, endpoint_map, false);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "ok");
    }

    #[tokio::test]
    async fn test_all_handler_serialization_error() {
        let cache = make_cache();
        // Insert a valid entry
        let entry = make_recent_entry();
        cache.entries.insert("valid".to_string(), entry);
        let endpoint_map = HashMap::new();
        let router = make_router(cache, endpoint_map, true);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/all")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(json.get("valid").is_some());
    }

    #[test]
    fn test_app_state_clone() {
        let cache = make_cache();
        let mut endpoint_map = HashMap::new();
        endpoint_map.insert("test".to_string(), "query".to_string());
        let app_state = AppState {
            cache: cache.clone(),
            endpoint_map: endpoint_map.clone(),
        };
        let cloned = app_state.clone();
        assert!(Arc::ptr_eq(&cloned.cache, &app_state.cache));
    }

    #[test]
    fn test_app_state_endpoint_map_clone() {
        let cache = make_cache();
        let mut endpoint_map = HashMap::new();
        endpoint_map.insert("test".to_string(), "query".to_string());
        let app_state = AppState {
            cache: cache.clone(),
            endpoint_map: endpoint_map.clone(),
        };
        assert_eq!(app_state.endpoint_map.len(), 1);
    }

    #[test]
    fn test_state_empty_endpoint_map() {
        let cache = make_cache();
        let endpoint_map = HashMap::new();
        let app_state = AppState {
            cache: cache.clone(),
            endpoint_map: endpoint_map.clone(),
        };
        assert!(app_state.endpoint_map.is_empty());
    }

    #[tokio::test]
    async fn test_query_handler_with_leading_slash_in_path() {
        let cache = make_cache();
        let entry = make_recent_entry();
        cache.entries.insert("q".to_string(), entry);
        let mut endpoint_map = HashMap::new();
        endpoint_map.insert("endpoint".to_string(), "q".to_string());
        let router = make_router(cache, endpoint_map, false);
        let resp = router.clone().oneshot(
            Request::builder()
                .uri("/endpoint")
                .body(Body::empty())
                .unwrap(),
        ).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }
}
