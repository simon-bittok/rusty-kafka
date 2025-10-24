use crate::message::KafkaMessage;

#[tracing::instrument]
pub async fn create_message(message: KafkaMessage, db: &sqlx::PgPool) {
    let result = sqlx::query!(
        "
    INSERT INTO messages (
        id,
        name,
        message
    ) VALUES ( $1, $2, $3 )
    ON CONFLICT (id) DO NOTHING
    ",
        message.id(),
        message.data().map(|data| data.name()),
        message.data().map(|data| data.message())
    )
    .execute(db)
    .await
    .inspect_err(|e| tracing::error!("Error while inserting message {e:?}"));

    tracing::info!("Query finished {result:?}");
}

#[tracing::instrument]
pub async fn update_message(message: KafkaMessage, db: &sqlx::PgPool) {
    let result = sqlx::query!(
        "
        UPDATE messages
        SET
            name = $1,
            message = $2
        WHERE
            id = $3
        ",
        message.data().map(|data| data.name()),
        message.data().map(|data| data.message()),
        message.id(),
    )
    .execute(db)
    .await
    .inspect_err(|e| tracing::error!("Error while updating message {e:?}"));

    tracing::info!("Query finished {result:?}");
}

#[tracing::instrument]
pub async fn delete_message(message: KafkaMessage, db: &sqlx::PgPool) {
    let _ = sqlx::query!("DELETE from messages where id = $1", message.id())
        .execute(db)
        .await
        .inspect_err(|e| tracing::error!("Error while deleting message: {e}"));
}
