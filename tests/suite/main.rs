//! Integration tests, in one binary so the crate links once and shared
//! helpers are written once.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::as_conversions,
    reason = "tests report failure by panicking"
)]

mod common;
mod faulty;

mod allocations;
mod api;
#[cfg(feature = "tokio")]
mod async_db;
mod backup;
mod blob;
#[cfg(feature = "cluster")]
mod cluster;
mod crash;
mod damage;
mod encryption;
mod index;
#[cfg(unix)]
mod kill;
mod migrate;
mod model;
#[cfg(target_os = "linux")]
mod real_disk;
mod record;
mod shared_sync;
mod staging;
mod storage;
