use std::sync::Arc;

use axum::{routing::get, Router};
use messages::{controller, AppState};
use shuttle_service::SecretStore;
use sqlx::PgPool;

async fn hello_world() -> &'static str {
    "Hello, world!"
}

#[shuttle_runtime::main]
async fn main(
    #[shuttle_shared_db::Postgres] db: PgPool,
    #[shuttle_runtime::Secrets] secrets: SecretStore,
) -> shuttle_axum::ShuttleAxum {
    sqlx::migrate!()
        .run(&db)
        .await
        .expect("Failed to migrate Database");

    tracing::info!("Migration run successfully");

    let state = Arc::new(AppState::new(&secrets));

    secrets
        .into_iter()
        .for_each(|(key, value)| std::env::set_var(key, value));

    let router = Router::new()
        .route("/", get(hello_world))
        .merge(controller::router(&state));

    Ok(router.into())
}
