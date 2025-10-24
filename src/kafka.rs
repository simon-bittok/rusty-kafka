use rdkafka::{
    config::RDKafkaLogLevel,
    consumer::{Consumer, StreamConsumer},
    producer::FutureProducer,
    ClientConfig, Message,
};
use shuttle_service::SecretStore;

use crate::{
    message::{Action, KafkaMessage},
    queries,
};

pub fn create_kafka_producer(secrets: &SecretStore) -> FutureProducer {
    let url = secrets.get("KAFKA_URL").expect("KAFKA_URL not found");

    ClientConfig::new()
        .set("bootstrap.servers", url)
        .set("message.timeout.ms", "5000")
        .set("allow.auto.create.topics", "true")
        .create()
        .expect("Failed to create Future Producer")
}

pub fn create_kafka_consumer(secrets: &SecretStore) -> StreamConsumer {
    let url = secrets.get("KAFKA_URL").expect("KAFKA_URL not found");

    ClientConfig::new()
        .set("group.id", "messages-kafka")
        .set("bootstrap.servers", url)
        .set("enable.partition.eof", "false")
        .set("session.timeout.ms", "6000")
        .set("enable.auto.commit", "true")
        // only store offset from the consumer
        .set("enable.auto.offset.store", "false")
        .set_log_level(RDKafkaLogLevel::Debug)
        .create()
        .expect("Failed to create Stream Consumer")
}

#[tracing::instrument(skip_all)]
pub async fn kafka_consumer_task(con: StreamConsumer, db: sqlx::PgPool) {
    con.subscribe(&["messages"])
        .expect("Failed to subscribe to topics");

    tracing::info!("Starting the consumer loop...");

    loop {
        match con.recv().await {
            Err(e) => tracing::warn!("Kafka error: {e}"),
            Ok(m) => {
                let Some(payload) = m.payload() else {
                    tracing::error!("Could not find a payload :(");
                    continue;
                };

                let message: KafkaMessage = match serde_json::from_slice(payload) {
                    Ok(res) => res,
                    Err(e) => {
                        // if there is a deserialization error, print an error
                        // and go to the next loop iteration
                        tracing::error!("Deserialization error: {e}");
                        continue;
                    }
                };

                // print out our payload
                tracing::info!("Got payload: {message:?}");
                match message.action() {
                    Action::Create => {
                        tracing::info!("Creating message");
                        queries::create_message(message, &db).await
                    }
                    Action::Update => queries::create_message(message, &db).await,
                    Action::Delete => queries::delete_message(message, &db).await,
                }

                let _ = con
                    .store_offset_from_message(&m)
                    .inspect_err(|e| tracing::warn!("Error while storing offset: {}", e));
            }
        }
    }
}
