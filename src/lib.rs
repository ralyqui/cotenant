//! Memory limits for groups of async tasks.
//!
//! Limits are soft: a task can only be stopped between polls.

mod alloc;
mod future;
mod memory;
mod tenant;

pub use alloc::TenantAlloc;
pub use future::{LimitExceeded, TenantFuture};
pub use tenant::{EvictionPolicy, Tenant};
