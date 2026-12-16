//! Topic creation.

use moleculer_rs_core::{Result, Subscription};
use rskafka::client::{
    Client,
    error::{Error as KafkaError, ProtocolError},
};

use super::kafka_error;

const CREATE_TOPIC_TIMEOUT_MS: i32 = 5_000;

/// Creates missing topics; another node may create the same ones at the same time.
pub(crate) async fn create_topics(
    client: &Client,
    subs: &[Subscription],
    factor: i16,
) -> Result<()> {
    let existing = client.list_topics().await.map_err(kafka_error)?;
    let controller = client.controller_client().map_err(kafka_error)?;
    for Subscription { topic, .. } in subs {
        if existing.iter().any(|t| &t.name == topic) {
            continue;
        }
        match controller
            .create_topic(topic, 1, factor, CREATE_TOPIC_TIMEOUT_MS)
            .await
        {
            Ok(()) => {}
            Err(KafkaError::ServerError {
                protocol_error: ProtocolError::TopicAlreadyExists,
                ..
            }) => {}
            Err(err) => return Err(kafka_error(err)),
        }
    }
    Ok(())
}
