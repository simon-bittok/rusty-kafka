use rdkafka::producer::FutureProducer;
use shuttle_service::SecretStore;

use crate::kafka;

#[derive(Clone)]
pub struct AppState {
    producer: FutureProducer,
}

impl AppState {
    pub fn new(secrets: &SecretStore) -> Self {
        Self {
            producer: kafka::create_kafka_producer(secrets),
        }
    }
}

impl<'a> AppState {
    pub fn producer(&'a self) -> &'a FutureProducer {
        &self.producer
    }
}
