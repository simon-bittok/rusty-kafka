use std::sync::Arc;

use axum::{extract::State, routing::post, Json, Router};
use rdkafka::producer::FutureRecord;

use crate::{message::KafkaMessage, ApiError, AppState};

async fn send_message(
    State(state): State<Arc<AppState>>,
    Json(message): Json<KafkaMessage>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let msg = serde_json::to_vec(&message)?;
    let record: FutureRecord<str, Vec<u8>> = FutureRecord::to("messages").payload(&msg).key("1");

    state.producer().send_result(record)?.await??;

    tracing::info!("message with data: {message:?}");

    Ok(Json(serde_json::json!({"message": "Message sent"})))
}

pub fn router(state: &Arc<AppState>) -> Router {
    Router::new()
        .route("/send", post(send_message))
        .with_state(state.clone())
}
