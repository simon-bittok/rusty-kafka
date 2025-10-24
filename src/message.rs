use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize)]
pub struct CustomMessage {
    name: String,
    message: String,
}

impl CustomMessage {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct KafkaMessage {
    action: Action,
    id: i32,
    data: Option<CustomMessage>,
}

impl KafkaMessage {
    pub fn action(&self) -> &Action {
        &self.action
    }

    pub fn id(&self) -> i32 {
        self.id
    }

    pub fn data(&self) -> Option<&CustomMessage> {
        self.data.as_ref()
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Action {
    Create,
    Update,
    Delete,
}
