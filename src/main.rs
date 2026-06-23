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

//! `promgw` — a lightweight Prometheus query gateway.
//!
//! `promgw` periodically fetches Prometheus queries, caches the results in memory,
//! and exposes them via HTTP endpoints. It is designed for scenarios where a
//! Prometheus instance is behind a firewall or NAT and needs to be proxied behind
//! a simple, static HTTP API.
//!
//! # Architecture
//!
//! ```text
//! ┌──────────┐     ┌──────────────┐     ┌──────────┐
//! │  config. │────▶│ Cache::new() │────▶│  Cache   │
//! │  yaml    │     │              │     │  (DashMap)│
//! └──────────┘     └──────────────┘     └──────────┘
//!                                              │
//!  ┌──────────────────────────────────────────┼──────────────────┐
//!  │                                          ▼                  │
//!  │  ┌──────────────┐    spawn_fetch_loop()  ┌──────────────┐   │
//!  │  │  axum Router │◀───────────────────────│  Cache Entry  │   │
//!  │  │              │   background task      │  (per query)  │   │
//!  │  └──────────────┘                        └──────────────┘   │
//!  │       ▲                                                         │
//!  │       └── HTTP GET /{query_name} ──────────────────────────────┘
//! ```
//!
//! # Key modules
//!
//! - [`config`] — YAML configuration loading and Go-style duration parsing.
//! - [`cache`] — In-memory cache backed by `DashMap` with a background fetch loop.
//! - [`server`] — Axum HTTP router exposing health, bulk, and per-query endpoints.
//! - [`prometheus`] — Raw Prometheus API client and envelope-to-compact-format conversion.
//! - [`types`] — Public wire-format types (scalar, vector, matrix, error).
//! - [`error`] — Application-wide error types with `From` conversions.

use std::path::PathBuf;
use std::sync::Arc;

use cache::Cache;
use clap::Parser;
use server::make_router;

mod cache;
mod config;
mod error;
mod prometheus;
mod server;
mod types;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, QueryDef, QueryType};
    use std::collections::BTreeMap;
    use std::time::Duration as StdDuration;

    fn make_config(prometheus_url: &str, queries: BTreeMap<String, QueryDef>) -> Config {
        Config {
            prometheus_url: prometheus_url.to_string(),
            scrape_interval: StdDuration::from_secs(10),
            timeout: StdDuration::from_secs(5),
            queries,
        }
    }

    fn make_query_def(expr: &str, endpoint: &str) -> QueryDef {
        QueryDef {
            expr: expr.to_string(),
            query_type: QueryType::Instant,
            endpoint: endpoint.to_string(),
            start: None,
            end: None,
            step: None,
        }
    }

    // build_endpoint_map tests

    #[test]
    fn test_build_endpoint_map_empty() {
        let config = make_config("http://localhost:9090", BTreeMap::new());
        let map = build_endpoint_map(&config);
        assert!(map.is_empty());
    }

    #[test]
    fn test_build_endpoint_map_with_leading_slash() {
        let mut queries = BTreeMap::new();
        queries.insert(
            "my_query".to_string(),
            make_query_def("up", "/my_endpoint"),
        );
        let config = make_config("http://localhost:9090", queries);
        let map = build_endpoint_map(&config);
        assert_eq!(map.len(), 1);
        assert_eq!(map.get("my_endpoint"), Some(&"my_query".to_string()));
    }

    #[test]
    fn test_build_endpoint_map_without_leading_slash() {
        let mut queries = BTreeMap::new();
        queries.insert(
            "my_query".to_string(),
            make_query_def("up", "my_endpoint"),
        );
        let config = make_config("http://localhost:9090", queries);
        let map = build_endpoint_map(&config);
        assert_eq!(map.len(), 0);
    }

    #[test]
    fn test_build_endpoint_map_multiple_queries() {
        let mut queries = BTreeMap::new();
        queries.insert(
            "q1".to_string(),
            make_query_def("up", "/q1"),
        );
        queries.insert(
            "q2".to_string(),
            make_query_def("down", "/q2"),
        );
        let config = make_config("http://localhost:9090", queries);
        let map = build_endpoint_map(&config);
        assert_eq!(map.len(), 2);
        assert_eq!(map.get("q1"), Some(&"q1".to_string()));
        assert_eq!(map.get("q2"), Some(&"q2".to_string()));
    }

    #[test]
    fn test_build_endpoint_map_mixed_slash_presence() {
        let mut queries = BTreeMap::new();
        queries.insert(
            "q1".to_string(),
            make_query_def("up", "/q1"),
        );
        queries.insert(
            "q2".to_string(),
            make_query_def("down", "/q2"),
        );
        let config = make_config("http://localhost:9090", queries);
        let map = build_endpoint_map(&config);
        assert_eq!(map.len(), 2);
        assert_eq!(map.get("q1"), Some(&"q1".to_string()));
        assert_eq!(map.get("q2"), Some(&"q2".to_string()));
    }

    #[test]
    fn test_build_endpoint_map_special_characters() {
        let mut queries = BTreeMap::new();
        queries.insert(
            "q1".to_string(),
            make_query_def("up", "/my-endpoint_v2"),
        );
        let config = make_config("http://localhost:9090", queries);
        let map = build_endpoint_map(&config);
        assert_eq!(map.len(), 1);
        assert_eq!(map.get("my-endpoint_v2"), Some(&"q1".to_string()));
    }

    #[test]
    fn test_build_endpoint_map_multiple_leading_slashes() {
        let mut queries = BTreeMap::new();
        queries.insert(
            "q1".to_string(),
            make_query_def("up", "//double_slash"),
        );
        let config = make_config("http://localhost:9090", queries);
        let map = build_endpoint_map(&config);
        assert_eq!(map.len(), 1);
        assert_eq!(map.get("/double_slash"), Some(&"q1".to_string()));
    }

    #[test]
    fn test_build_endpoint_map_query_name_preserved() {
        let mut queries = BTreeMap::new();
        queries.insert(
            "cpu_usage".to_string(),
            make_query_def("100 - avg(rate(node_cpu_seconds_total{mode=\"idle\"}[5m])) * 100", "/cpu_usage"),
        );
        let config = make_config("http://localhost:9090", queries);
        let map = build_endpoint_map(&config);
        assert_eq!(map.get("cpu_usage"), Some(&"cpu_usage".to_string()));
    }

    #[test]
    fn test_build_endpoint_map_many_queries() {
        let mut queries = BTreeMap::new();
        for i in 0..10 {
            queries.insert(
                format!("query_{}", i),
                make_query_def("up", &format!("/query_{}", i)),
            );
        }
        let config = make_config("http://localhost:9090", queries);
        let map = build_endpoint_map(&config);
        assert_eq!(map.len(), 10);
        for i in 0..10 {
            assert_eq!(map.get(&format!("query_{}", i)), Some(&format!("query_{}", i)));
        }
    }

    #[test]
    fn test_build_endpoint_map_endpoint_with_trailing_slash() {
        let mut queries = BTreeMap::new();
        queries.insert(
            "q1".to_string(),
            make_query_def("up", "/endpoint/"),
        );
        let config = make_config("http://localhost:9090", queries);
        let map = build_endpoint_map(&config);
        assert_eq!(map.len(), 1);
        assert_eq!(map.get("endpoint/"), Some(&"q1".to_string()));
    }

    #[test]
    fn test_build_endpoint_map_complex_endpoint() {
        let mut queries = BTreeMap::new();
        queries.insert(
            "complex_q".to_string(),
            make_query_def("up", "/api/v1/query"),
        );
        let config = make_config("http://localhost:9090", queries);
        let map = build_endpoint_map(&config);
        assert_eq!(map.len(), 1);
        assert_eq!(map.get("api/v1/query"), Some(&"complex_q".to_string()));
    }

    // CLI argument tests

    #[test]
    fn test_cli_default_config_path() {
        let cli = Cli::parse_from(&["promgw"]);
        assert_eq!(cli.config_path, std::path::PathBuf::from("config.yaml"));
        assert_eq!(cli.bind_host, "0.0.0.0");
        assert_eq!(cli.bind_port, 9091);
    }

    #[test]
    fn test_cli_custom_config_path() {
        let cli = Cli::parse_from(&["promgw", "/etc/promgw/config.yaml"]);
        assert_eq!(cli.config_path, std::path::PathBuf::from("/etc/promgw/config.yaml"));
        assert_eq!(cli.bind_host, "0.0.0.0");
        assert_eq!(cli.bind_port, 9091);
    }

    #[test]
    fn test_cli_custom_config_path_relative() {
        let cli = Cli::parse_from(&["promgw", "./config.yaml"]);
        assert_eq!(cli.config_path, std::path::PathBuf::from("./config.yaml"));
        assert_eq!(cli.bind_host, "0.0.0.0");
        assert_eq!(cli.bind_port, 9091);
    }

    #[test]
    fn test_cli_bind_host_default() {
        let cli = Cli::parse_from(&["promgw"]);
        assert_eq!(cli.bind_host, "0.0.0.0");
    }

    #[test]
    fn test_cli_bind_host_custom() {
        let cli = Cli::parse_from(&["promgw", "--bind-host", "127.0.0.1"]);
        assert_eq!(cli.bind_host, "127.0.0.1");
    }

    #[test]
    fn test_cli_bind_port_default() {
        let cli = Cli::parse_from(&["promgw"]);
        assert_eq!(cli.bind_port, 9091);
    }

    #[test]
    fn test_cli_bind_port_custom() {
        let cli = Cli::parse_from(&["promgw", "--bind-port", "8080"]);
        assert_eq!(cli.bind_port, 8080);
    }

    #[test]
    fn test_cli_bind_host_and_port_combined() {
        let cli = Cli::parse_from(&["promgw", "--bind-host", "0.0.0.0", "--bind-port", "443"]);
        assert_eq!(cli.bind_host, "0.0.0.0");
        assert_eq!(cli.bind_port, 443);
    }



    #[test]
    fn test_cli_config_path_with_spaces() {
        let cli = Cli::parse_from(&["promgw", "my config.yaml"]);
        assert_eq!(cli.config_path, std::path::PathBuf::from("my config.yaml"));
    }

    #[test]
    fn test_build_endpoint_map_empty_string_endpoint() {
        let mut queries = BTreeMap::new();
        queries.insert(
            "q1".to_string(),
            QueryDef {
                expr: "up".to_string(),
                query_type: QueryType::Instant,
                endpoint: "".to_string(),
                start: None,
                end: None,
                step: None,
            },
        );
        let config = make_config("http://localhost:9090", queries);
        let map = build_endpoint_map(&config);
        assert_eq!(map.len(), 0);
    }

    #[test]
    fn test_build_endpoint_map_only_leading_slash() {
        let mut queries = BTreeMap::new();
        queries.insert(
            "q1".to_string(),
            QueryDef {
                expr: "up".to_string(),
                query_type: QueryType::Instant,
                endpoint: "/".to_string(),
                start: None,
                end: None,
                step: None,
            },
        );
        let config = make_config("http://localhost:9090", queries);
        let map = build_endpoint_map(&config);
        // "/" strips to ""
        assert_eq!(map.len(), 1);
        assert_eq!(map.get(""), Some(&"q1".to_string()));
    }

    #[test]
    fn test_build_endpoint_map_dedup_same_endpoint() {
        let mut queries = BTreeMap::new();
        // Both have the same cleaned endpoint "shared"
        queries.insert(
            "q1".to_string(),
            make_query_def("up", "/shared"),
        );
        queries.insert(
            "q2".to_string(),
            make_query_def("down", "/shared"),
        );
        let config = make_config("http://localhost:9090", queries);
        let map = build_endpoint_map(&config);
        // Second one overwrites the first
        assert_eq!(map.len(), 1);
        assert_eq!(map.get("shared"), Some(&"q2".to_string()));
    }
}

/// Application CLI arguments parsed by Clap.
#[derive(clap::Parser, Debug)]
#[command(name = "promgw", about, version, author)]
struct Cli {
    /// Path to the YAML configuration file.
    ///
    /// The file must contain valid YAML with a structure matching the
    /// [`Config`](crate::config::Config) schema. If omitted, defaults to
    /// `"config.yaml"` in the current working directory.
    #[arg(default_value = "config.yaml")]
    config_path: PathBuf,

    /// TCP host to bind the HTTP server to.
    #[arg(long, default_value = "0.0.0.0")]
    bind_host: String,

    /// TCP port to bind the HTTP server to.
    #[arg(long, default_value = "9091")]
    bind_port: u16,

    /// Enable the `/all` bulk endpoint.
    ///
    /// When disabled (default), the `/all` endpoint returns `404 Not Found`.
    /// When enabled, the `/all` endpoint returns all cached query results as a JSON object.
    #[arg(long)]
    all: bool,
}

/// Build an endpoint → query_name mapping from the loaded config.
///
/// Iterates over every query definition in `config.queries` and extracts the
/// cleaned endpoint path (leading `/` stripped) as the key. The map value is
/// the query's name as defined in the YAML file.
///
/// # Endpoint path cleaning
///
/// Leading slashes are stripped from `endpoint` values before insertion. This
/// normalises paths so that `/foo` and `foo` in the YAML both resolve to the
/// same endpoint key `foo`, which is then matched against the URL path segment.
///
/// # Examples
///
/// ```
/// // Given a config with:
/// //   queries:
/// //     my_query:
/// //       endpoint: /my_endpoint
/// //
/// // The resulting map contains:
/// //   "my_endpoint" → "my_query"
/// ```
fn build_endpoint_map(config: &config::Config) -> std::collections::HashMap<String, String> {
    let mut map = std::collections::HashMap::new();
    for (name, qdef) in &config.queries {
        if let Some(ep) = qdef.endpoint.strip_prefix('/') {
            map.insert(ep.to_string(), name.clone());
        }
    }
    map
}

/// Entry point for the `promgw` application.
///
/// Performs the following startup sequence:
///
/// 1. **Initialise logging** — Configures `tracing-subscriber` with an env-filter.
///    The log level is controlled by the `RUST_LOG` environment variable (via
///    `tracing_subscriber::EnvFilter::try_from_default_env()`), falling back to
///    `"info"` if unset.
///
/// 2. **Load configuration** — Reads the YAML config file from the path provided
///    as the first CLI argument (defaults to `"config.yaml"`). Exits with code 1
///    on failure.
///
/// 3. **Initialise cache** — Creates a `Cache` instance backed by a `DashMap` and
///    the Prometheus client derived from the config.
///
/// 4. **Start background fetch loop** — Spawns a Tokio task that periodically
///    fetches all configured queries from Prometheus and stores results in the cache.
///
/// 5. **Build HTTP router** — Constructs the Axum router with routes and the
///    endpoint→query-name mapping.
///
/// 6. **Bind and serve** — Listens on `0.0.0.0:9091` and serves HTTP until a
///    graceful shutdown signal (SIGINT or SIGTERM) is received.
///
/// # CLI arguments
///
/// | Argument | Description                        | Default         |
/// |----------|------------------------------------|-----------------|
/// | `config_path` | Path to YAML config file    | `config.yaml`   |
///
/// # Flags
///
/// | Flag | Description |
/// |------|-------------|
/// | `--help` | Print help information |
/// | `--version` | Print version information |
///
/// # Example
///
/// ```bash
/// promgw /etc/promgw/config.yaml
/// promgw --help
/// ```
#[tokio::main]
async fn main() {
    let cli = Cli::parse();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let config = match config::load(cli.config_path.to_str().expect("invalid path")) {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("Failed to load config: {e}");
            std::process::exit(1);
        }
    };

    tracing::info!("loaded config: {} queries", config.queries.len());

    let cache = Cache::new(&config);
    let cache = Arc::new(cache);

    cache::spawn_fetch_loop(cache.clone(), config.clone());

    let endpoint_map = build_endpoint_map(&config);
    let router = make_router(cache.clone(), endpoint_map, cli.all);

    let addr = format!("{}:{}", cli.bind_host, cli.bind_port);
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .expect("failed to bind to port");
    tracing::info!("listening on {}", addr);

    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .expect("server error");

    tracing::info!("server shut down");
}

/// Graceful shutdown signal handler.
///
/// Waits for either SIGINT (Ctrl+C) or SIGTERM and then returns, allowing
/// the Axum server to drain existing connections and shut down cleanly.
///
/// # Signal handling
///
/// - **SIGINT** (signal 2): Generated by Ctrl+C in terminals.
/// - **SIGTERM** (signal 15): The default termination signal sent by `kill`.
///
/// Whichever signal arrives first triggers the shutdown. Both are polled
/// concurrently via `tokio::select!`.
async fn shutdown_signal() {
    let mut ctrl_c = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .expect("failed to install SIGINT handler");

    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("failed to install SIGTERM handler");

    tokio::select! {
        _ = ctrl_c.recv() => {},
        _ = terminate.recv() => {},
    }
}
