use std::{hint::black_box, time::Duration};

use axum::{
    Json, Router,
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use tokio::{net::TcpListener, time::sleep};

#[cfg(feature = "cotenant")]
mod limit;

const PAGE_SIZE: usize = 1024 * 1024;
const EXPORT_PAGES: usize = 1024;

#[derive(Deserialize, Serialize)]
struct Item {
    name: String,
    price: u64,
    quantity: u64,
}

#[derive(Serialize)]
struct Receipt {
    items: Vec<Item>,
    total: u64,
}

#[tokio::main]
async fn main() {
    let app = Router::new()
        .nest("/quiet", tenant())
        .nest("/noisy", tenant());
    let listener = TcpListener::bind("0.0.0.0:3000").await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

fn tenant() -> Router {
    let routes = Router::new()
        .route("/order", post(order))
        .route("/export", get(export));
    #[cfg(feature = "cotenant")]
    let routes = limit::memory(routes);
    routes
}

async fn order(Json(items): Json<Vec<Item>>) -> Json<Receipt> {
    let total = items.iter().map(|item| item.price * item.quantity).sum();
    Json(Receipt { items, total })
}

async fn export() {
    let mut pages = Vec::new();
    for _ in 0..EXPORT_PAGES {
        sleep(Duration::from_millis(1)).await;
        pages.push(vec![1u8; PAGE_SIZE]);
    }
    black_box(pages);
}
