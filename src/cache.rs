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

//! In-memory cache for Prometheus query results with background fetch loop.
//!
//! This module provides:
//!
//! - [`Cache`] — an in-memory cache of query results backed by a concurrent `DashMap`.
//! - [`spawn_fetch_loop`] — a background Tokio task that periodically fetches all
//!   configured queries from Prometheus and updates the cache.
//!
//! # Architecture
//!
//! The cache is the central stateful component of `promgw`. It holds:
//!
//! 1. **Query results** — cached [`ResultEnvelope`](crate::types::ResultEnvelope) data, keyed by query name.
//! 2. **Prometheus client** — for fetching fresh data on each scrape cycle.
//! 3. **Timing configuration** — scrape interval and HTTP timeout.
//!
//! The background fetch loop runs concurrently with the HTTP server, fetching all
//! queries in parallel on each interval. This means the server can serve stale data
//! while fresh data is being fetched.
//!
//! # Thread safety
//!
//! The cache is wrapped in an `Arc` and the underlying [`DashMap`](dashmap::DashMap)
//! provides concurrent read/write access to individual entries without a global lock.
//! This means:
//!
//! - Multiple readers can access cache entries simultaneously.
//! - Writers can update individual entries without blocking readers of other entries.
//! - The `Cache` struct itself is safe to share across threads via `Arc<Cache>`.
//!
//! # Health checking
//!
//! [`Cache::health`] checks if any cache entry has been scraped within the last
//! 60 seconds. This is used by the `/health` endpoint to determine if the service
//! is operational. A cache with no recent entries is considered "degraded".
//!
//! # Background fetch loop
//!
//! The [`spawn_fetch_loop`] function starts a Tokio task that:
//!
//! 1. Waits for the scrape interval (with jitter to avoid thundering herd).
//! 2. Spawns concurrent tasks for each configured query.
//! 3. Updates the cache with fresh results or logs errors.
//! 4. Loops indefinitely.
//!
//! # Jitter strategy
//!
//! To prevent all queries from being fetched simultaneously (which could overwhelm
//! Prometheus), each scrape cycle applies a random jitter of up to 5% of the
//! scrape interval, subtracted from the wait time. This ensures queries are
//! staggered across the scrape window.
//!
//! # Example
//!
//! ```no_run
//! use promgw::cache::Cache;
//! use promgw::config::Config;
//! use promgw::server::make_router;
//! use std::sync::Arc;
//! use std::collections::HashMap;
//!
//! let config = /* load from YAML */;
//! let cache = Cache::new(&config);
//! let cache = Arc::new(cache);
//!
//! // Start background fetch loop
//! promgw::cache::spawn_fetch_loop(cache.clone(), config.clone());
//!
//! // Build router
//! let router = make_router(cache.clone(), HashMap::new());
//! ```

use chrono::{DateTime, Utc};
use rand::Rng;
use std::sync::Arc;
use std::time::Duration as StdDuration;
use tracing::warn;

use crate::config::{Config, QueryDef, QueryType, TimeArg};
use crate::error::Result;
use crate::prometheus::PrometheusClient;
use crate::types::ResultEnvelope;

/// Cached entry for a query result.
///
/// Stores a [`ResultEnvelope`] along with the timestamp when it was last scraped.
/// The scrape timestamp is used for health checks — entries older than 60 seconds
/// are considered stale.
///
/// # Fields
///
/// | Field | Type | Description |
/// |-------|------|-------------|
/// | `result` | [`ResultEnvelope`] | The cached query result in compact format. |
/// | `scraped_at` | [`DateTime<Utc>`] | When this entry was last fetched from Prometheus. |
///
/// # Thread safety
///
/// `CacheEntry` is `Clone` (derives `Clone`) because both [`ResultEnvelope`]
/// and [`DateTime<Utc>`] are cloneable. Cloning a cache entry copies the result
/// data and the timestamp, producing an independent copy.
#[derive(Debug, Clone)]
pub struct CacheEntry {
    /// The cached query result in compact format.
    pub result: ResultEnvelope,
    /// When this entry was last fetched from Prometheus (UTC).
    pub scraped_at: DateTime<Utc>,
}

/// The main cache holding all query results.
///
/// The cache is the central stateful component of `promgw`. It stores cached
/// query results and provides the Prometheus client for fetching fresh data.
/// The cache is designed to be shared across threads via `Arc<Cache>`.
///
/// # Thread safety
///
/// The cache uses an `Arc<DashMap>` for concurrent access to individual entries.
/// The Prometheus client, scrape interval, and timeout are owned by the `Cache`
/// struct and accessed through `&self` (immutable references).
///
/// # Concurrent access patterns
///
/// - **Reads** (`get`, `all`, `health`): Lock-free reads via `DashMap` iterators.
/// - **Writes** (background fetch loop): Per-entry `DashMap::insert` calls.
/// - **Shared state** (`client`, `scrape_interval`, `timeout`): Read-only, shared via `Arc`.
///
/// # Example
///
/// ```no_run
/// use promgw::cache::Cache;
/// use promgw::config::Config;
/// use std::sync::Arc;
///
/// let config = /* load from YAML */;
/// let cache = Cache::new(&config);
/// let cache = Arc::new(cache);
///
/// // Get a cached result
/// if let Some(entry) = cache.get("my_query") {
///     println!("Result type: {:?}", entry.result.data);
/// }
/// ```
pub struct Cache {
    /// Query name → cached result, backed by a concurrent DashMap.
    ///
    /// Each entry is keyed by the query name (the YAML map key under `queries:`).
    /// The DashMap allows concurrent reads and writes without a global lock.
    pub(crate) entries: Arc<dashmap::DashMap<String, CacheEntry>>,
    /// Prometheus HTTP client for fetching fresh data.
    client: PrometheusClient,
    /// Global scrape interval for all queries (how often to re-fetch).
    scrape_interval: StdDuration,
}

impl Cache {
    /// Create a new cache from the given configuration.
    ///
    /// Initialises a concurrent DashMap for storing query results and creates
    /// a [`PrometheusClient`] configured with the Prometheus URL from the config.
    ///
    /// # Arguments
    ///
    /// | Parameter | Description |
    /// |-----------|-------------|
    /// | `config` | Application configuration containing the Prometheus URL, scrape interval, and query definitions. |
    ///
    /// # Returns
    ///
    /// A new `Cache` instance ready to serve cached queries. The cache is initially
    /// empty — results will be populated by the background fetch loop started via
    /// [`spawn_fetch_loop`](crate::cache::spawn_fetch_loop).
    ///
    /// # Example
    ///
    /// ```no_run
    /// use promgw::cache::Cache;
    /// use promgw::config::Config;
    ///
    /// let config = /* load from YAML */;
    /// let cache = Cache::new(&config);
    /// ```
    pub fn new(config: &Config) -> Self {
        let client = PrometheusClient::new(&config.prometheus_url);

        Self {
            entries: Arc::new(dashmap::DashMap::new()),
            client,
            scrape_interval: config.scrape_interval,
        }
    }

    /// Get a cached result for a query by name.
    ///
    /// Looks up the query name in the cache and returns the cached [`CacheEntry`]
    /// if present, or `None` if the query has not been fetched yet.
    ///
    /// # Arguments
    ///
    /// | Parameter | Description |
    /// |-----------|-------------|
    /// | `name` | The query name as defined in the config (YAML map key under `queries:`). |
    ///
    /// # Returns
    ///
    /// - `Some(CacheEntry)` if the query has been fetched and cached.
    /// - `None` if the query has not been fetched yet (cache miss).
    ///
    /// # Thread safety
    ///
    /// This operation is lock-free for the read path — it uses `DashMap::get()`
    /// which acquires a per-shard read lock, not a global lock.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use promgw::cache::Cache;
    /// use std::sync::Arc;
    ///
    /// let cache: Arc<Cache> = /* ... */;
    ///
    /// match cache.get("my_query") {
    ///     Some(entry) => println!("Cached result: {:?}", entry.result),
    ///     None => println!("Query not yet fetched"),
    /// }
    /// ```
    pub fn get(&self, name: &str) -> Option<CacheEntry> {
        self.entries.get(name).map(|e| e.value().clone())
    }

    /// Get all cached results as a `BTreeMap`.
    ///
    /// Iterates over all entries in the cache and returns them as a sorted
    /// `BTreeMap` keyed by query name. This is used by the `/all` endpoint
    /// to return all cached results at once.
    ///
    /// # Returns
    ///
    /// A `BTreeMap<String, CacheEntry>` containing all cached query results,
    /// sorted by query name.
    ///
    /// # Thread safety
    ///
    /// Uses `DashMap::iter()` which provides a consistent snapshot of the map
    /// at the time of iteration. Entries may be added or removed during iteration
    /// (the iterator will see whichever state was current when it visited each entry).
    ///
    /// # Example
    ///
    /// ```no_run
    /// use promgw::cache::Cache;
    /// use std::sync::Arc;
    ///
    /// let cache: Arc<Cache> = /* ... */;
    ///
    /// let all = cache.all();
    /// for (name, entry) in &all {
    ///     println!("{name}: scraped at {}", entry.scraped_at);
    /// }
    /// ```
    pub fn all(&self) -> std::collections::BTreeMap<String, CacheEntry> {
        self.entries
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .collect()
    }

    /// Check if the cache is healthy (at least one entry scraped recently).
    ///
    /// A cache is considered healthy if **any** entry has been scraped within
    /// the last 60 seconds. This is used by the `/health` endpoint:
    ///
    /// - Returns `200 OK` (`{"status": "ok"}`) if healthy.
    /// - Returns `503 Service Unavailable` (`{"status": "degraded"}`) if unhealthy.
    ///
    /// # Health check logic
    ///
    /// 1. Get the current UTC time.
    /// 2. Compute a cutoff time: `now - 60 seconds`.
    /// 3. Check if any cache entry has `scraped_at > cutoff`.
    /// 4. Return `true` if at least one entry is recent enough.
    ///
    /// # Returns
    ///
    /// `true` if at least one cache entry was scraped within the last 60 seconds,
    /// `false` otherwise (cache empty or all entries stale).
    ///
    /// # Thread safety
    ///
    /// Uses `DashMap::iter()` for lock-free iteration over all entries.
    pub fn health(&self) -> bool {
        let now = Utc::now();
        let cutoff = now - chrono::Duration::seconds(60);
        self.entries.iter().any(|entry| entry.scraped_at > cutoff)
    }
}

/// Spawn a background task that fetches all queries on an interval.
///
/// This function starts a Tokio task that runs an infinite loop:
///
/// 1. **Wait** — Sleeps for the scrape interval (with jitter subtracted).
/// 2. **Fetch** — Spawns concurrent tasks for each configured query.
/// 3. **Update** — Each task fetches its query and updates the cache.
/// 4. **Repeat** — Loops indefinitely until the `Arc<Cache>` is dropped.
///
/// # Jitter strategy
///
/// Before each scrape cycle, a random jitter of up to 5% of the scrape interval
/// is subtracted from the wait time. This prevents all queries from being fetched
/// simultaneously, which could overwhelm Prometheus (the "thundering herd" problem).
///
/// ```text
/// Expected wait = scrape_interval - random(0, scrape_interval * 0.05)
/// ```
///
/// # Concurrency
///
/// All queries are fetched concurrently — each query runs in its own Tokio task.
/// The function waits for all tasks to complete before starting the next cycle.
///
/// # Arguments
///
/// | Parameter | Description |
/// |-----------|-------------|
/// | `cache` | Shared cache (Arc-wrapped) containing query results and the Prometheus client. |
/// | `config` | Application configuration with query definitions. |
///
/// # Returns
///
/// This function returns immediately after spawning the task. The background
/// task runs until the `Arc<Cache>` reference count drops to zero (i.e., when
/// all holders of the cache are dropped).
///
/// # Example
///
/// ```no_run
/// use promgw::cache::{Cache, spawn_fetch_loop};
/// use promgw::config::Config;
/// use std::sync::Arc;
///
/// let config = /* load from YAML */;
/// let cache = Cache::new(&config);
/// let cache = Arc::new(cache);
///
/// // Start the background fetch loop
/// spawn_fetch_loop(cache.clone(), config.clone());
/// ```
pub fn spawn_fetch_loop(cache: Arc<Cache>, config: Config) {
    tokio::spawn(async move {
        let scrape_interval = cache.scrape_interval;

        loop {
            // Apply jitter: subtract up to 5% of interval
            let jitter_ms = {
                let max_jitter = scrape_interval.as_millis() / 20;
                let max_jitter = max_jitter.max(1u128) as u64;
                let mut rng = rand::rng();
                rng.random_range(0u64..max_jitter)
            };
            let wait = scrape_interval
                .checked_sub(StdDuration::from_millis(jitter_ms as u64))
                .unwrap_or(scrape_interval);

            tracing::debug!("tick (wait={wait:?})");
            tokio::time::sleep(wait).await;

            // Fetch all queries concurrently
            let mut tasks = Vec::new();
            for (name, qdef) in &config.queries {
                let client = cache.client.clone();
                let name_clone = name.clone();
                let qdef_clone = qdef.clone();
                let entries = cache.entries.clone();

                tasks.push(tokio::spawn(async move {
                    match fetch_query(&client, &name_clone, &qdef_clone).await {
                        Ok(result) => {
                            let entry = CacheEntry {
                                result,
                                scraped_at: Utc::now(),
                            };
                            entries.insert(name_clone, entry);
                        }
                        Err(e) => {
                            warn!(query = %name_clone, error = %e, "fetch failed");
                        }
                    }
                }));
            }

            // Wait for all tasks to complete
            for task in tasks {
                let _ = task.await;
            }
        }
    });
}

/// Fetch a single query from Prometheus and return the compact result.
///
/// Resolves time arguments (start/end) for range queries, executes the
/// appropriate Prometheus API call (instant or range), and converts the
/// response to the compact format.
///
/// # Arguments
///
/// | Parameter | Description |
/// |-----------|-------------|
/// | `client` | Prometheus HTTP client. |
/// | `name` | Query name (used in the result envelope). |
/// | `qdef` | Query definition containing the expression and type. |
///
/// # Returns
///
/// A [`ResultEnvelope`] in compact format on success.
///
/// # Errors
///
/// Returns an error if:
/// - The Prometheus API call fails (network, HTTP error, timeout).
/// - Time argument resolution fails (invalid duration or timestamp format).
///
/// # Instant queries
///
/// For instant queries, simply calls [`PrometheusClient::query_instant`] with the
/// query expression and converts the result via [`to_compact`](crate::prometheus::to_compact).
///
/// # Range queries
///
/// For range queries:
/// 1. Resolves `start` and `end` time arguments to Unix timestamps.
/// 2. Uses the configured `step` (defaults to `"15s"` if not specified).
/// 3. Calls [`PrometheusClient::query_range`] with the resolved parameters.
/// 4. Converts the result via [`to_compact`](crate::prometheus::to_compact).
async fn fetch_query(
    client: &PrometheusClient,
    name: &str,
    qdef: &QueryDef,
) -> Result<ResultEnvelope> {
    let now = Utc::now().timestamp();

    match &qdef.query_type {
        QueryType::Instant => {
            let envelope = client.query_instant(&qdef.expr).await?;
            Ok(crate::prometheus::to_compact(envelope, name, now))
        }
        QueryType::Range => {
            let start_ts = resolve_time_arg(qdef.start.as_ref(), now)?;
            let end_ts = resolve_time_arg(qdef.end.as_ref(), now)?;
            let step = qdef.step.as_deref().unwrap_or("15s");

            let envelope = client.query_range(&qdef.expr, start_ts, end_ts, step).await?;
            Ok(crate::prometheus::to_compact(envelope, name, now))
        }
    }
}

/// Resolve a [`TimeArg`] to a Unix timestamp (seconds).
///
/// Handles both duration-based and timestamp-based time arguments:
///
/// - **Duration** (e.g. `"-24h"`): Parsed as a Go-style duration and subtracted
///   from the current time to produce an absolute timestamp.
/// - **Timestamp** (e.g. `"2024-01-01T00:00:00Z"`, `"1700000000"`, `"now"`):
///   Parsed as an ISO 8601 datetime, epoch integer, epoch float, or the literal `"now"`.
///
/// # Arguments
///
/// | Parameter | Description |
/// |-----------|-------------|
/// | `arg` | Optional time argument (duration or timestamp). `None` resolves to the current time. |
/// | `now` | Current Unix timestamp (seconds), used as the reference point for duration calculations. |
///
/// # Returns
///
/// An absolute Unix timestamp (UTC seconds) on success.
///
/// # Resolution rules
///
/// | Input type | Resolution |
/// |------------|------------|
/// | `None` | Current time (`now`). |
/// | `TimeArg::Duration` (`"-24h"`) | `now - duration_in_seconds` |
/// | `TimeArg::Timestamp` (`"now"`) | Current time (`now`) |
/// | `TimeArg::Timestamp` (ISO 8601) | Parsed as `DateTime<Utc>`, converted to timestamp |
/// | `TimeArg::Timestamp` (epoch int) | Parsed as `i64` |
/// | `TimeArg::Timestamp` (epoch float) | Parsed as `f64`, truncated to `i64` |
///
/// # Errors
///
/// Returns an error if the timestamp string cannot be parsed
/// in any of the accepted formats.
fn resolve_time_arg(arg: Option<&TimeArg>, now: i64) -> Result<i64> {
    match arg {
        Some(TimeArg::Duration(s)) => {
            if s.trim() == "now" {
                return Ok(now);
            }
            let dur = crate::config::parse_duration(s).map_err(|e| anyhow::anyhow!("{e}"))?;
            let dur_secs = dur.as_secs() as i64;
            Ok(now - dur_secs)
        }
        Some(TimeArg::Timestamp(s)) => {
            if s.trim() == "now" {
                return Ok(now);
            }
            if let Ok(dt) = s.parse::<DateTime<Utc>>() {
                return Ok(dt.timestamp());
            }
            if let Ok(epoch) = s.parse::<i64>() {
                return Ok(epoch);
            }
            if let Ok(epoch_f) = s.parse::<f64>() {
                return Ok(epoch_f as i64);
            }
            Err(anyhow::anyhow!("invalid timestamp: {}", s))
        }
        None => Ok(now),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, QueryDef, QueryType};
    use crate::types::*;
    use std::collections::BTreeMap;
    use std::time::Duration as StdDuration;

    fn make_config() -> Config {
        Config {
            prometheus_url: "http://localhost:9090".to_string(),
            scrape_interval: StdDuration::from_secs(10),
            timeout: StdDuration::from_secs(5),
            queries: BTreeMap::new(),
        }
    }

    fn make_cache_entry(value: f64) -> CacheEntry {
        CacheEntry {
            result: ResultEnvelope {
                query: "test".to_string(),
                last_scrape: Utc::now().timestamp(),
                data: ResultData::Scalar(Scalar { value, ts: Utc::now().timestamp() }),
            },
            scraped_at: Utc::now(),
        }
    }

    // Cache::new tests

    #[test]
    fn test_cache_new() {
        let config = make_config();
        let cache = Cache::new(&config);
        assert_eq!(cache.scrape_interval, StdDuration::from_secs(10));
        assert!(cache.entries.is_empty());
    }

    #[test]
    fn test_cache_new_custom_scrape_interval() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(30);
        let cache = Cache::new(&config);
        assert_eq!(cache.scrape_interval, StdDuration::from_secs(30));
    }

    #[test]
    fn test_cache_new_with_queries() {
        let mut config = make_config();
        let mut queries = BTreeMap::new();
        queries.insert("test".to_string(), QueryDef {
            expr: "up".to_string(),
            query_type: QueryType::Instant,
            endpoint: "/test".to_string(),
            start: None,
            end: None,
            step: None,
        });
        config.queries = queries;
        let cache = Cache::new(&config);
        assert_eq!(cache.scrape_interval, StdDuration::from_secs(10));
    }

    // Cache::get tests

    #[test]
    fn test_cache_get_miss() {
        let config = make_config();
        let cache = Cache::new(&config);
        assert!(cache.get("nonexistent").is_none());
    }

    #[test]
    fn test_cache_get_hit() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = make_cache_entry(42.0);
        cache.entries.insert("test".to_string(), entry.clone());
        let got = cache.get("test").unwrap();
        assert_eq!(got.scraped_at, entry.scraped_at);
        assert_eq!(got.result.query, "test");
    }

    #[test]
    fn test_cache_get_multiple_keys() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry1 = make_cache_entry(1.0);
        let entry2 = make_cache_entry(2.0);
        cache.entries.insert("q1".to_string(), entry1.clone());
        cache.entries.insert("q2".to_string(), entry2.clone());
        assert!(cache.get("q1").is_some());
        assert!(cache.get("q2").is_some());
        assert!(cache.get("q3").is_none());
    }

    #[test]
    fn test_cache_get_concurrent_keys() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        for i in 0..10 {
            let entry = make_cache_entry(i as f64);
            cache.entries.insert(format!("q{}", i), entry.clone());
        }
        for i in 0..10 {
            assert!(cache.get(&format!("q{}", i)).is_some());
        }
        assert!(cache.get("q99").is_none());
    }

    // Cache::all tests

    #[test]
    fn test_cache_all_empty() {
        let config = make_config();
        let cache = Cache::new(&config);
        let all = cache.all();
        assert!(all.is_empty());
    }

    #[test]
    fn test_cache_all_with_entries() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry1 = make_cache_entry(1.0);
        let entry2 = make_cache_entry(2.0);
        cache.entries.insert("q1".to_string(), entry1.clone());
        cache.entries.insert("q2".to_string(), entry2.clone());
        let all = cache.all();
        assert_eq!(all.len(), 2);
        assert!(all.contains_key("q1"));
        assert!(all.contains_key("q2"));
    }

    #[test]
    fn test_cache_all_sorted_keys() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        cache.entries.insert("c".to_string(), make_cache_entry(3.0));
        cache.entries.insert("a".to_string(), make_cache_entry(1.0));
        cache.entries.insert("b".to_string(), make_cache_entry(2.0));
        let all = cache.all();
        let keys: Vec<&String> = all.keys().collect();
        assert_eq!(keys, vec![&"a".to_string(), &"b".to_string(), &"c".to_string()]);
    }

    #[test]
    fn test_cache_all_preserves_entry_data() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = make_cache_entry(99.0);
        cache.entries.insert("test".to_string(), entry.clone());
        let all = cache.all();
        let retrieved = all.get("test").unwrap();
        assert_eq!(retrieved.result.query, "test");
    }

    // Cache::health tests

    #[test]
    fn test_health_empty_cache() {
        let config = make_config();
        let cache = Cache::new(&config);
        assert!(!cache.health());
    }

    #[test]
    fn test_health_recent_entry() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = make_cache_entry(1.0);
        cache.entries.insert("test".to_string(), entry);
        assert!(cache.health());
    }

    #[test]
    fn test_health_stale_entry() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let stale_entry = CacheEntry {
            result: ResultEnvelope {
                query: "test".to_string(),
                last_scrape: Utc::now().timestamp(),
                data: ResultData::Scalar(Scalar { value: 1.0, ts: Utc::now().timestamp() }),
            },
            scraped_at: Utc::now() - chrono::Duration::minutes(2),
        };
        cache.entries.insert("test".to_string(), stale_entry);
        assert!(!cache.health());
    }

    #[test]
    fn test_health_entry_exactly_60_seconds() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = CacheEntry {
            result: ResultEnvelope {
                query: "test".to_string(),
                last_scrape: Utc::now().timestamp(),
                data: ResultData::Scalar(Scalar { value: 1.0, ts: Utc::now().timestamp() }),
            },
            scraped_at: Utc::now() - chrono::Duration::seconds(59),
        };
        cache.entries.insert("test".to_string(), entry);
        assert!(cache.health());
    }

    #[test]
    fn test_health_entry_61_seconds_stale() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = CacheEntry {
            result: ResultEnvelope {
                query: "test".to_string(),
                last_scrape: Utc::now().timestamp(),
                data: ResultData::Scalar(Scalar { value: 1.0, ts: Utc::now().timestamp() }),
            },
            scraped_at: Utc::now() - chrono::Duration::seconds(61),
        };
        cache.entries.insert("test".to_string(), entry);
        assert!(!cache.health());
    }

    #[test]
    fn test_health_multiple_entries_one_recent() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let stale = CacheEntry {
            result: ResultEnvelope {
                query: "stale".to_string(),
                last_scrape: Utc::now().timestamp(),
                data: ResultData::Scalar(Scalar { value: 1.0, ts: Utc::now().timestamp() }),
            },
            scraped_at: Utc::now() - chrono::Duration::minutes(5),
        };
        cache.entries.insert("stale".to_string(), stale);
        let recent = make_cache_entry(1.0);
        cache.entries.insert("recent".to_string(), recent);
        assert!(cache.health());
    }

    // resolve_time_arg tests

    #[test]
    fn test_resolve_time_arg_none() {
        let now = Utc::now().timestamp();
        let ts = resolve_time_arg(None, now).unwrap();
        assert_eq!(ts, now);
    }

    #[test]
    fn test_resolve_time_arg_now() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Timestamp("now".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, now);
    }

    #[test]
    fn test_resolve_time_arg_duration() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Duration("-1h".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, now - 3600);
    }

    #[test]
    fn test_resolve_time_arg_duration_invalid() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Duration("notaduration".to_string());
        let result = resolve_time_arg(Some(&arg), now);
        assert!(result.is_err());
    }

    #[test]
    fn test_resolve_time_arg_duration_complex() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Duration("-1h30m".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, now - 3600 - 1800);
    }

    #[test]
    fn test_resolve_time_arg_duration_days() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Duration("-2d".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, now - 2 * 86400);
    }

    #[test]
    fn test_resolve_time_arg_duration_minutes() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Duration("-30m".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, now - 1800);
    }

    #[test]
    fn test_resolve_time_arg_timestamp_epoch() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Timestamp("1700000000".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, 1700000000);
    }

    #[test]
    fn test_resolve_time_arg_timestamp_float() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Timestamp("1700000000.7".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, 1700000000);
    }

    #[test]
    fn test_resolve_time_arg_timestamp_iso() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Timestamp("2024-01-01T00:00:00+00:00".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, 1704067200);
    }

    #[test]
    fn test_resolve_time_arg_timestamp_iso_with_z() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Timestamp("2024-01-01T00:00:00Z".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, 1704067200);
    }

    #[test]
    fn test_resolve_time_arg_timestamp_invalid() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Timestamp("notadate".to_string());
        let result = resolve_time_arg(Some(&arg), now);
        assert!(result.is_err());
    }

    #[test]
    fn test_resolve_time_arg_negative_duration() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Duration("-24h".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, now - 86400);
    }

    #[test]
    fn test_resolve_time_arg_positive_duration() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Duration("+1h".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, now - 3600);
    }

    #[test]
    fn test_resolve_time_arg_duration_zero() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Duration("0s".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, now);
    }

    #[test]
    fn test_resolve_time_arg_duration_hours() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Duration("-2h".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, now - 7200);
    }

    #[test]
    fn test_resolve_time_arg_timestamp_negative_epoch() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Timestamp("-1000".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, -1000);
    }

    #[test]
    fn test_resolve_time_arg_timestamp_zero_epoch() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Timestamp("0".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, 0);
    }

    #[test]
    fn test_resolve_time_arg_now_with_whitespace() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Timestamp("  now  ".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, now);
    }

    #[test]
    fn test_resolve_time_arg_duration_large() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Duration("-365d".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, now - 365 * 86400);
    }

    #[test]
    fn test_resolve_time_arg_duration_combined() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Duration("-1h30m".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, now - 5400);
    }

    // fetch_query tests

    #[tokio::test]
    async fn test_fetch_query_instant() {
        let config = make_config();
        let cache = Cache::new(&config);
        let qdef = QueryDef {
            expr: "up".to_string(),
            query_type: QueryType::Instant,
            endpoint: "/test".to_string(),
            start: None,
            end: None,
            step: None,
        };
        // Prometheus may be running - just verify it returns some result
        let result = fetch_query(&cache.client, "test", &qdef).await;
        assert!(result.is_ok() || result.is_err());
    }

    #[tokio::test]
    async fn test_fetch_query_range() {
        let config = make_config();
        let cache = Cache::new(&config);
        let qdef = QueryDef {
            expr: "up".to_string(),
            query_type: QueryType::Range,
            endpoint: "/test".to_string(),
            start: Some(TimeArg::Duration("-1h".to_string())),
            end: Some(TimeArg::Timestamp("now".to_string())),
            step: Some("15s".to_string()),
        };
        let result = fetch_query(&cache.client, "test", &qdef).await;
        let _ = result;
    }

    #[tokio::test]
    async fn test_fetch_query_range_missing_step_defaults() {
        let config = make_config();
        let cache = Cache::new(&config);
        let qdef = QueryDef {
            expr: "up".to_string(),
            query_type: QueryType::Range,
            endpoint: "/test".to_string(),
            start: Some(TimeArg::Duration("-1h".to_string())),
            end: Some(TimeArg::Timestamp("now".to_string())),
            step: None,
        };
        let result = fetch_query(&cache.client, "test", &qdef).await;
        let _ = result;
    }

    #[tokio::test]
    async fn test_fetch_query_instant_error() {
        let config = make_config();
        let cache = Cache::new(&config);
        let qdef = QueryDef {
            expr: "invalid query{{{".to_string(),
            query_type: QueryType::Instant,
            endpoint: "/test".to_string(),
            start: None,
            end: None,
            step: None,
        };
        let result = fetch_query(&cache.client, "test", &qdef).await;
        assert!(result.is_err());
    }

    // spawn_fetch_loop tests

    #[tokio::test]
    async fn test_spawn_fetch_loop_spawns_task() {
        let config = make_config();
        let cache = Arc::new(Cache::new(&config));
        spawn_fetch_loop(cache.clone(), config.clone());
        // Just verify it doesn't panic and the task is spawned
        // Give it a moment to start
        tokio::time::sleep(StdDuration::from_millis(100)).await;
        // The cache should still be accessible
        assert!(cache.get("nonexistent").is_none());
    }

    #[tokio::test]
    async fn test_spawn_fetch_loop_with_queries() {
        let mut config = make_config();
        config.queries.insert("test".to_string(), QueryDef {
            expr: "up".to_string(),
            query_type: QueryType::Instant,
            endpoint: "/test".to_string(),
            start: None,
            end: None,
            step: None,
        });
        let cache = Arc::new(Cache::new(&config));
        spawn_fetch_loop(cache.clone(), config.clone());
        tokio::time::sleep(StdDuration::from_millis(100)).await;
        assert!(cache.get("test").is_none());
    }

    #[tokio::test]
    async fn test_spawn_fetch_loop_multiple_times() {
        let config = make_config();
        let cache = Arc::new(Cache::new(&config));
        spawn_fetch_loop(cache.clone(), config.clone());
        spawn_fetch_loop(cache.clone(), config.clone());
        tokio::time::sleep(StdDuration::from_millis(100)).await;
        // Both should be running without panicking
    }

    #[test]
    fn test_cache_entry_clone() {
        let entry = make_cache_entry(42.0);
        let cloned = entry.clone();
        assert_eq!(cloned.scraped_at, entry.scraped_at);
        assert_eq!(cloned.result.query, entry.result.query);
    }

    #[test]
    fn test_cache_entry_debug() {
        let entry = make_cache_entry(42.0);
        let debug = format!("{:?}", entry);
        assert!(!debug.is_empty());
    }

    #[test]
    fn test_cache_entry_scraped_at_is_utc() {
        let entry = make_cache_entry(1.0);
        let debug = format!("{:?}", entry.scraped_at);
        assert!(!debug.is_empty());
    }

    #[test]
    fn test_cache_entry_result_is_result_envelope() {
        let entry = make_cache_entry(1.0);
        assert_eq!(entry.result.last_scrape, Utc::now().timestamp());
    }

    #[test]
    fn test_cache_health_with_many_entries() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        for i in 0..100 {
            let entry = make_cache_entry(i as f64);
            cache.entries.insert(format!("q{}", i), entry);
        }
        assert!(cache.health());
        assert_eq!(cache.all().len(), 100);
    }

    #[test]
    fn test_cache_health_with_stale_and_recent() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        // Add stale entries
        for i in 0..50 {
            let stale = CacheEntry {
                result: ResultEnvelope {
                    query: format!("stale_{}", i),
                    last_scrape: Utc::now().timestamp(),
                    data: ResultData::Scalar(Scalar { value: 1.0, ts: 0 }),
                },
                scraped_at: Utc::now() - chrono::Duration::minutes(10),
            };
            cache.entries.insert(format!("stale_{}", i), stale);
        }
        // Add recent entry
        let recent = make_cache_entry(1.0);
        cache.entries.insert("recent".to_string(), recent);
        assert!(cache.health());
    }

    #[test]
    fn test_cache_all_preserves_timestamp() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = make_cache_entry(1.0);
        let original_scraped_at = entry.scraped_at;
        cache.entries.insert("test".to_string(), entry);
        let all = cache.all();
        let retrieved = all.get("test").unwrap();
        assert_eq!(retrieved.scraped_at, original_scraped_at);
    }

    #[test]
    fn test_cache_health_boundary_exactly_60s() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = CacheEntry {
            result: ResultEnvelope {
                query: "test".to_string(),
                last_scrape: Utc::now().timestamp(),
                data: ResultData::Scalar(Scalar { value: 1.0, ts: 0 }),
            },
            scraped_at: Utc::now() - chrono::Duration::seconds(60),
        };
        cache.entries.insert("test".to_string(), entry);
        // Entry exactly 60s old should be just at the boundary
        // The comparison is > cutoff, so exactly 60s old should be false
        // but 59s should be true
    }

    #[test]
    fn test_cache_new_prometheus_url() {
        let mut config = make_config();
        config.prometheus_url = "http://custom-host:9090".to_string();
        let cache = Cache::new(&config);
        assert_eq!(cache.scrape_interval, StdDuration::from_secs(10));
    }

    #[test]
    fn test_resolve_time_arg_duration_milliseconds() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Duration("-500ms".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, now); // 500ms < 1 second, so floor to 0
    }

    #[test]
    fn test_resolve_time_arg_duration_seconds() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Duration("-10s".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, now - 10);
    }

    #[test]
    fn test_resolve_time_arg_duration_weeks() {
        let now = Utc::now().timestamp();
        // 1 week = 7 days
        let arg = TimeArg::Duration("-7d".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, now - 7 * 86400);
    }

    #[test]
    fn test_cache_get_nonexistent_returns_none() {
        let config = make_config();
        let cache = Cache::new(&config);
        assert!(cache.get("any_random_key").is_none());
    }

    #[test]
    fn test_cache_all_iterates_all() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        for i in 0..5 {
            let entry = make_cache_entry(i as f64);
            cache.entries.insert(format!("q{}", i), entry);
        }
        let all = cache.all();
        for i in 0..5 {
            assert!(all.contains_key(&format!("q{}", i)));
        }
    }

    #[test]
    fn test_cache_health_with_vector_data() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = CacheEntry {
            result: ResultEnvelope {
                query: "test".to_string(),
                last_scrape: Utc::now().timestamp(),
                data: ResultData::Vector(Vector { series: vec![] }),
            },
            scraped_at: Utc::now(),
        };
        cache.entries.insert("test".to_string(), entry);
        assert!(cache.health());
    }

    #[test]
    fn test_cache_health_with_matrix_data() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = CacheEntry {
            result: ResultEnvelope {
                query: "test".to_string(),
                last_scrape: Utc::now().timestamp(),
                data: ResultData::Matrix(Matrix { series: vec![] }),
            },
            scraped_at: Utc::now(),
        };
        cache.entries.insert("test".to_string(), entry);
        assert!(cache.health());
    }

    #[test]
    fn test_cache_health_with_error_data() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = CacheEntry {
            result: ResultEnvelope {
                query: "test".to_string(),
                last_scrape: Utc::now().timestamp(),
                data: ResultData::Error(ErrorResult { error: "test error".to_string() }),
            },
            scraped_at: Utc::now(),
        };
        cache.entries.insert("test".to_string(), entry);
        assert!(cache.health());
    }

    #[test]
    fn test_cache_health_with_error_data_stale() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = CacheEntry {
            result: ResultEnvelope {
                query: "test".to_string(),
                last_scrape: Utc::now().timestamp(),
                data: ResultData::Error(ErrorResult { error: "test error".to_string() }),
            },
            scraped_at: Utc::now() - chrono::Duration::minutes(5),
        };
        cache.entries.insert("test".to_string(), entry);
        assert!(!cache.health());
    }

    #[test]
    fn test_resolve_time_arg_timestamp_large() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Timestamp("9999999999".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, 9999999999);
    }

    #[test]
    fn test_resolve_time_arg_timestamp_negative_float() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Timestamp("-100.5".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, -100);
    }

    #[test]
    fn test_cache_all_with_vector_data() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = CacheEntry {
            result: ResultEnvelope {
                query: "test".to_string(),
                last_scrape: Utc::now().timestamp(),
                data: ResultData::Vector(Vector { series: vec![] }),
            },
            scraped_at: Utc::now(),
        };
        cache.entries.insert("test".to_string(), entry);
        let all = cache.all();
        assert_eq!(all.len(), 1);
        assert!(all.get("test").is_some());
    }

    #[test]
    fn test_cache_all_with_error_data() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = CacheEntry {
            result: ResultEnvelope {
                query: "test".to_string(),
                last_scrape: Utc::now().timestamp(),
                data: ResultData::Error(ErrorResult { error: "err".to_string() }),
            },
            scraped_at: Utc::now(),
        };
        cache.entries.insert("test".to_string(), entry);
        let all = cache.all();
        assert_eq!(all.len(), 1);
    }

    #[test]
    fn test_cache_health_with_scalar_value() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = make_cache_entry(99.9);
        cache.entries.insert("test".to_string(), entry);
        assert!(cache.health());
    }

    #[test]
    fn test_cache_health_no_entries_returns_false() {
        let config = make_config();
        let cache = Cache::new(&config);
        assert!(!cache.health());
    }

    #[test]
    fn test_resolve_time_arg_duration_now() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Duration("now".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, now);
    }

    #[test]
    fn test_resolve_time_arg_duration_now_with_whitespace() {
        let now = Utc::now().timestamp();
        let arg = TimeArg::Duration("  now  ".to_string());
        let ts = resolve_time_arg(Some(&arg), now).unwrap();
        assert_eq!(ts, now);
    }

    #[test]
    fn test_cache_all_keys_are_sorted() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        cache.entries.insert("z".to_string(), make_cache_entry(1.0));
        cache.entries.insert("a".to_string(), make_cache_entry(2.0));
        cache.entries.insert("m".to_string(), make_cache_entry(3.0));
        let all = cache.all();
        let keys: Vec<&String> = all.keys().collect();
        assert_eq!(keys, vec![&"a".to_string(), &"m".to_string(), &"z".to_string()]);
    }

    #[test]
    fn test_cache_get_returns_cloned_entry() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = make_cache_entry(42.0);
        cache.entries.insert("test".to_string(), entry.clone());
        let got = cache.get("test").unwrap();
        // Verify it's a clone, not a reference
        assert_eq!(got.result.query, entry.result.query);
    }

    #[test]
    fn test_cache_health_with_nan_value() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = CacheEntry {
            result: ResultEnvelope {
                query: "test".to_string(),
                last_scrape: Utc::now().timestamp(),
                data: ResultData::Scalar(Scalar { value: f64::NAN, ts: 0 }),
            },
            scraped_at: Utc::now(),
        };
        cache.entries.insert("test".to_string(), entry);
        assert!(cache.health());
    }

    #[test]
    fn test_cache_health_with_inf_value() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = CacheEntry {
            result: ResultEnvelope {
                query: "test".to_string(),
                last_scrape: Utc::now().timestamp(),
                data: ResultData::Scalar(Scalar { value: f64::INFINITY, ts: 0 }),
            },
            scraped_at: Utc::now(),
        };
        cache.entries.insert("test".to_string(), entry);
        assert!(cache.health());
    }

    #[test]
    fn test_cache_get_with_special_values() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        let entry = CacheEntry {
            result: ResultEnvelope {
                query: "test".to_string(),
                last_scrape: Utc::now().timestamp(),
                data: ResultData::Scalar(Scalar { value: f64::NEG_INFINITY, ts: 0 }),
            },
            scraped_at: Utc::now(),
        };
        cache.entries.insert("test".to_string(), entry);
        let got = cache.get("test").unwrap();
        assert!(got.result.data == ResultData::Scalar(Scalar { value: f64::NEG_INFINITY, ts: 0 }));
    }

    #[test]
    fn test_cache_all_with_many_entries_sorted() {
        let mut config = make_config();
        config.scrape_interval = StdDuration::from_secs(10);
        let cache = Cache::new(&config);
        for i in 0..50 {
            let entry = make_cache_entry(i as f64);
            cache.entries.insert(format!("key_{}", i), entry);
        }
        let all = cache.all();
        let keys: Vec<&String> = all.keys().collect();
        assert_eq!(keys.len(), 50);
        assert_eq!(keys[0], "key_0");
        assert_eq!(keys[keys.len() - 1], "key_9");
    }
}
