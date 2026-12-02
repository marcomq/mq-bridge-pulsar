use std::{any::Any, future::Future};

use anyhow::Context;
use async_trait::async_trait;
use futures::future::join_all;
use mq_bridge::{
    canonical_message::is_source_metadata_key,
    errors::{InvalidConfig, PublisherError},
    traits::MessagePublisher,
    CanonicalMessage, SentBatch,
};
use pulsar::{
    compression::{
        Compression as PulsarCompression, CompressionLz4, CompressionSnappy, CompressionZlib,
        CompressionZstd,
    },
    error::{Error as PulsarError, ProducerError},
    producer::{Message as PulsarMessage, Producer, ProducerOptions, SendFuture},
    routing_policy::RoutingPolicy,
    CommandSendReceipt, TokioExecutor,
};
use tokio::sync::Mutex;

use crate::{
    config::{self, Compression, PulsarConfig},
    with_client, Client, MESSAGE_ID_PROPERTY,
};

const DEFAULT_BATCH_SIZE: u32 = 1_000;

struct PulsarPublisher {
    inner: Mutex<Producer<TokioExecutor>>,
    /// Pulsar refuses to flush a producer that does not batch.
    batching: bool,
    partition_key: Option<String>,
}

/// Source metadata describes the hop it was read on and is not forwarded; see
/// [`mq_bridge::canonical_message::SOURCE_METADATA_PREFIX`].
fn to_pulsar_message(message: &CanonicalMessage, partition_key: Option<&str>) -> PulsarMessage {
    PulsarMessage {
        payload: message.payload.to_vec(),
        properties: message
            .metadata_iter()
            .filter(|(key, _)| !is_source_metadata_key(key))
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
            .chain([(
                MESSAGE_ID_PROPERTY.to_owned(),
                format!("{:032x}", message.message_id),
            )])
            .collect(),
        partition_key: partition_key
            .and_then(|field| message.get_metadata(field))
            .map(str::to_owned),
        ..Default::default()
    }
}

fn compression(codec: Compression) -> PulsarCompression {
    match codec {
        Compression::Lz4 => PulsarCompression::Lz4(CompressionLz4::default()),
        Compression::Zlib => PulsarCompression::Zlib(CompressionZlib::default()),
        Compression::Zstd => PulsarCompression::Zstd(CompressionZstd::default()),
        Compression::Snappy => PulsarCompression::Snappy(CompressionSnappy::default()),
    }
}

pub(crate) async fn create(
    route_name: &str,
    value: &serde_json::Value,
) -> anyhow::Result<Box<dyn MessagePublisher>> {
    let (config, topic, _) = config::resolve(route_name, value).map_err(InvalidConfig)?;
    let batch_size = config.batch_size.unwrap_or(DEFAULT_BATCH_SIZE);
    let producer = with_client(&config, |client| {
        produce(client, &config, &topic, batch_size)
    })
    .await?;
    Ok(Box::new(PulsarPublisher {
        inner: Mutex::new(producer),
        batching: batch_size > 1,
        partition_key: config.partition_key,
    }))
}

async fn produce(
    client: Client,
    config: &PulsarConfig,
    topic: &str,
    batch_size: u32,
) -> anyhow::Result<Producer<TokioExecutor>> {
    client
        .producer()
        .with_topic(topic)
        .with_options(ProducerOptions {
            batch_size: Some(batch_size),
            batch_byte_size: config.batch_byte_size,
            compression: config.compression.map(compression),
            // Pulsar's default ignores the message key and only round-robins.
            routing_policy: Some(RoutingPolicy::RoundRobin),
            ..Default::default()
        })
        .build()
        .await
        .context("failed to create Pulsar producer")
}

#[async_trait]
impl MessagePublisher for PulsarPublisher {
    async fn send_batch(
        &self,
        messages: Vec<CanonicalMessage>,
    ) -> Result<SentBatch, PublisherError> {
        if messages.is_empty() {
            return Ok(SentBatch::Ack);
        }

        let partition_key = self.partition_key.as_deref();
        let payloads: Vec<PulsarMessage> = messages
            .iter()
            .map(|message| to_pulsar_message(message, partition_key))
            .collect();
        let sends = {
            let mut producer = self.inner.lock().await;
            let sends = into_sends(producer.send_all(payloads).await)?;
            if self.batching {
                producer.send_batch().await.map_err(publisher_error)?;
            }
            sends
        };
        Ok(settle(sends, messages).await)
    }

    async fn flush(&self) -> anyhow::Result<()> {
        if !self.batching {
            return Ok(());
        }
        self.inner
            .lock()
            .await
            .send_batch()
            .await
            .context("failed to flush Pulsar producer")
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// A partial send already handed some messages to Pulsar, so it is split per
/// message instead of failing, and later retrying, the whole batch.
fn into_sends(
    result: Result<Vec<SendFuture>, PulsarError>,
) -> Result<Vec<Result<SendFuture, PulsarError>>, PublisherError> {
    match result {
        Ok(receipts) => Ok(receipts.into_iter().map(Ok).collect()),
        Err(PulsarError::Producer(ProducerError::PartialSend(sends))) => Ok(sends),
        Err(error) => Err(publisher_error(error)),
    }
}

/// Every receipt is awaited: a broker rejecting one message must not hide the
/// fate of the rest. Sends are in message order, so the failures zip straight
/// back onto the messages the route has to retry.
async fn settle<F>(sends: Vec<Result<F, PulsarError>>, messages: Vec<CanonicalMessage>) -> SentBatch
where
    F: Future<Output = Result<CommandSendReceipt, PulsarError>>,
{
    let outcomes = join_all(sends.into_iter().map(|send| async move {
        match send {
            Ok(receipt) => receipt.await.map(drop),
            Err(error) => Err(error),
        }
    }))
    .await;
    let failed = outcomes
        .into_iter()
        .zip(messages)
        .filter_map(|(outcome, message)| {
            outcome.err().map(|error| (message, publisher_error(error)))
        })
        .collect();
    SentBatch::from_failures(failed)
}

fn publisher_error(error: PulsarError) -> PublisherError {
    match error {
        PulsarError::Authentication(_) => PublisherError::NonRetryable(anyhow::Error::new(error)),
        PulsarError::Custom(_) => PublisherError::NonRetryable(anyhow::Error::new(error)),
        _ => PublisherError::Retryable(anyhow::Error::new(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publisher_errors_are_classified_for_retry() {
        assert!(matches!(
            publisher_error(PulsarError::Executor),
            PublisherError::Retryable(_)
        ));
        assert!(matches!(
            publisher_error(PulsarError::Custom("invalid message".into())),
            PublisherError::NonRetryable(_)
        ));
    }

    #[test]
    fn a_partial_send_is_split_per_message_instead_of_failing_the_batch() {
        let partial =
            PulsarError::Producer(ProducerError::PartialSend(vec![Err(PulsarError::Executor)]));
        let sends = into_sends(Err(partial)).expect("a partial send is not a batch failure");
        assert!(matches!(sends.as_slice(), [Err(PulsarError::Executor)]));

        assert!(into_sends(Err(PulsarError::Executor)).is_err());
    }

    #[tokio::test]
    async fn only_messages_whose_send_failed_are_retried() {
        let messages = vec![
            CanonicalMessage::from("sent"),
            CanonicalMessage::from("rejected"),
            CanonicalMessage::from("lost"),
        ];
        let sends = vec![
            Ok(std::future::ready(Ok(CommandSendReceipt::default()))),
            Err(PulsarError::Custom("rejected".into())),
            Ok(std::future::ready(Err(PulsarError::Executor))),
        ];

        let SentBatch::Partial { failed, .. } = settle(sends, messages).await else {
            panic!("two of three sends failed");
        };

        let failed: Vec<_> = failed
            .iter()
            .map(|(message, error)| {
                (
                    message.get_payload_str(),
                    matches!(error, PublisherError::Retryable(_)),
                )
            })
            .collect();
        assert_eq!(failed, [("rejected".into(), false), ("lost".into(), true)]);
    }

    #[test]
    fn canonical_metadata_becomes_pulsar_properties() {
        let mut message = CanonicalMessage::from("payload");
        message.set_metadata("source", "test");

        let pulsar = to_pulsar_message(&message, None);

        assert_eq!(pulsar.payload, b"payload");
        assert_eq!(
            pulsar.properties.get("source").map(String::as_str),
            Some("test")
        );
        assert_eq!(pulsar.partition_key, None);
    }

    #[test]
    fn source_metadata_of_the_previous_hop_is_not_forwarded() {
        let mut message = CanonicalMessage::from("payload");
        message.set_metadata("mqb.src.kafka_offset", "42");
        message.set_metadata("tenant", "acme");

        let pulsar = to_pulsar_message(&message, None);

        assert_eq!(pulsar.properties.len(), 2);
        assert_eq!(pulsar.properties["tenant"], "acme");
    }

    #[test]
    fn the_named_metadata_field_becomes_the_message_key() {
        let mut message = CanonicalMessage::from("payload");
        message.set_metadata("order_id", "42");

        assert_eq!(
            to_pulsar_message(&message, Some("order_id"))
                .partition_key
                .as_deref(),
            Some("42")
        );
        assert_eq!(
            to_pulsar_message(&message, Some("missing")).partition_key,
            None
        );
    }

    #[test]
    fn a_pulsar_key_read_by_this_endpoint_can_be_republished() {
        let mut message = CanonicalMessage::from("payload");
        message.set_metadata("mqb.src.pulsar_key", "order-42");

        let pulsar = to_pulsar_message(&message, Some("mqb.src.pulsar_key"));

        assert_eq!(pulsar.partition_key.as_deref(), Some("order-42"));
        assert!(!pulsar.properties.contains_key("mqb.src.pulsar_key"));
    }

    #[test]
    fn the_message_id_travels_as_a_property() {
        let message = CanonicalMessage::new(b"payload".to_vec(), Some(0xabc));

        let pulsar = to_pulsar_message(&message, None);

        assert_eq!(
            pulsar.properties[MESSAGE_ID_PROPERTY],
            "00000000000000000000000000000abc"
        );
    }
}
