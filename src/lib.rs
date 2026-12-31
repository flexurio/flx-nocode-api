//! Flexurio no-code API engine as a library.
//!
//! The binary (`src/main.rs`) only wires the process together; everything else
//! lives here so benchmarks (`benches/`) and integration tests (`tests/`) can
//! exercise the query compiler, planner and services directly.

pub mod api_keys;
pub mod audit;
pub mod auth;
pub mod cli;
pub mod clock;
pub mod config;
pub mod core;
pub mod crypt;
pub mod database;
pub mod embedded;
pub mod error;
pub mod files;
pub mod helpers;
pub mod log;
#[cfg(feature = "mcp")]
pub mod mcp;
pub mod metrics;
pub mod middleware;
pub mod model;
pub mod nocode;
pub mod oidc;
pub mod rate_limit;
pub mod registry;
pub mod routes;
pub mod shutdown;
pub mod startup;
pub mod storage;
pub mod workers;

// Crate-root re-exports used throughout the modules as `crate::AppState` etc.
pub use config::ISDEBUG;
pub use database::state::{AppState, QueryConverter};
