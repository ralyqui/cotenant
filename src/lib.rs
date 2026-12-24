// The examples in the README are shortened, so they would fail as doctests.
#![cfg_attr(not(doctest), doc = include_str!("../README.md"))]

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
pub use child::{InCurrentTask, bind_to_task, in_current_task};
pub use eviction::{EvictionPolicy, check_evicted};
pub use future::{LimitExceeded, TenantFuture};
pub use tenant::Tenant;
