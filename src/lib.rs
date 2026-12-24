//! Per-tenant memory limits for async Rust, on Tokio or any other runtime.
//!
//! Limits are soft: a task can only be stopped between polls.

mod alloc;
mod budget;
mod child;
mod eviction;
mod future;
mod memory;
mod tenant;

pub use alloc::TenantAlloc;
#[cfg(feature = "tokio")]
pub use child::spawn;
pub use child::{InCurrentTask, in_current_task, wrap};
pub use eviction::EvictionPolicy;
pub use future::{LimitExceeded, TenantFuture};
pub use tenant::Tenant;
