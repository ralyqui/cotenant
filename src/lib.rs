//! Memory limits for groups of async tasks.
//!
//! Limits are soft: a task can only be stopped between polls.

mod alloc;
mod tenant;
mod wrap;

pub use alloc::TenantAlloc;
pub use tenant::Tenant;
pub use wrap::{Evicted, Wrapped};
