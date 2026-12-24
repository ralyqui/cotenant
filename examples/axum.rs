use std::{alloc::System, collections::HashMap, sync::Arc};

use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    routing::get,
};
use cotenant::{Tenant, TenantAlloc};
use tokio::net::TcpListener;

#[global_allocator]
static ALLOC: TenantAlloc<System> = TenantAlloc::new(System);

const MB: usize = 1024 * 1024;

type Tenants = Arc<HashMap<&'static str, Tenant>>;

#[tokio::main]
async fn main() {
    let tenants: Tenants = Arc::new(HashMap::from([
        ("alice", Tenant::with_memory_limit(50 * MB)),
        ("bob", Tenant::with_memory_limit(50 * MB)),
    ]));
    let app = Router::new()
        .route("/{customer}/export/{megabytes}", get(export))
        .with_state(tenants);

    let listener = TcpListener::bind("127.0.0.1:3000").await.unwrap();
    println!("fits:     curl http://127.0.0.1:3000/alice/export/10");
    println!("too much: curl http://127.0.0.1:3000/alice/export/100");
    axum::serve(listener, app).await.unwrap();
}

async fn export(
    State(tenants): State<Tenants>,
    Path((customer, megabytes)): Path<(String, usize)>,
) -> Result<String, (StatusCode, String)> {
    let Some(tenant) = tenants.get(customer.as_str()) else {
        return Err((StatusCode::NOT_FOUND, "unknown customer\n".into()));
    };

    tenant
        .run(build_export(megabytes))
        .await
        .map_err(|error| (StatusCode::SERVICE_UNAVAILABLE, format!("{error}\n")))
}

async fn build_export(megabytes: usize) -> String {
    let mut rows = Vec::new();
    for _ in 0..megabytes {
        rows.push(vec![0u8; MB]);
        tokio::task::yield_now().await;
    }
    format!("exported {} MB\n", rows.len())
}
