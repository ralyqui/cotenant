//! Memory limits and CPU shares for groups of async tasks.
//!
//! A tenant is a group of tasks that share one budget, so a tenant cannot get
//! more resources just by spawning more tasks.
//!
//! Limits are soft: a task can only be stopped between polls.
