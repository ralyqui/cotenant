use std::alloc::System;

use axum::{
    Router,
    extract::Request,
    http::StatusCode,
    middleware::{Next, from_fn},
};
use cotenant::{Tenant, TenantAlloc};

#[global_allocator]
static ALLOC: TenantAlloc<System> = TenantAlloc::new(System);

const MEMORY_LIMIT: usize = 100 * 1024 * 1024;

pub fn memory(routes: Router) -> Router {
    let tenant = Tenant::with_memory_limit(MEMORY_LIMIT);
    routes.layer(from_fn(move |request: Request, next: Next| {
        let response = tenant.run(next.run(request));
        async { response.await.map_err(|_| StatusCode::SERVICE_UNAVAILABLE) }
    }))
}
