//! Memory limits for groups of async tasks.
//!
//! Limits are soft: a task can only be stopped between polls.

mod alloc;
mod future;
mod tenant;

pub use alloc::TenantAlloc;
pub use future::{Evicted, TenantFuture};
pub use tenant::Tenant;
