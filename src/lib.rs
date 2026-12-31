//! Memory limits for Tokio tasks and async Rust.
//!
// The examples in the README are shortened, so they would fail as doctests.
#![cfg_attr(not(doctest), doc = include_str!("../README.md"))]

mod alloc;
mod budget;
mod child;
mod eviction;
mod future;
mod memory;
mod ready;
mod release;
mod slot;
mod tenant;

pub use alloc::TenantAlloc;
#[cfg(feature = "tokio")]
pub use child::spawn;
pub use child::{bind_to_task, in_current_task};
pub use eviction::{EvictionPolicy, check_evicted};
pub use future::LimitExceeded;
pub use slot::Slot;
pub use tenant::Tenant;
