//! Independent Rust implementation of the Python futures collector protocol.
//! Until live acceptance, writes are restricted to explicitly initialized
//! replay roots; production Python archives may only be inspected/read.
pub mod api_probe;
pub mod archive;
pub mod audit;
pub mod backup;
pub mod clock;
pub mod config;
pub mod exchanges;
pub mod health;
pub mod http;
pub mod maintenance;
pub mod models;
pub mod parity;
pub mod rate_limit;
pub mod retirement;
pub mod scheduler;
pub mod service;
pub mod storage;
pub mod validation;
