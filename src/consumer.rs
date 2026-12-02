use std::{any::Any, collections::HashMap};

use anyhow::{anyhow, Context};
use async_trait::async_trait;
use futures::StreamExt;
use mq_bridge::{
    errors::{ConsumerError as BridgeConsumerError, InvalidConfig},
    support::stream_batch,
    traits::{BatchCommitFunc, BoxFuture, MessageConsumer, MessageDisposition},
    CanonicalMessage, ReceivedBatch,
};
use pulsar::{
    consumer::{
        Consumer, ConsumerOptions, DeadLetterPolicy, InitialPosition as PulsarInitialPosition,
        Message,
    },
    error::Error as PulsarError,
    proto::MessageIdData,
    Payload, SubType, TokioExecutor,
};
use tokio::sync::{mpsc, oneshot};

use crate::{
    config::{self, InitialPosition, PulsarConfig, SubscriptionType},
    with_client, Client, MESSAGE_ID_PROPERTY,
};

type Delivery = Result<Message<Vec<u8>>, PulsarError>;

/// A message's disposition, with what Pulsar needs to apply it.
struct Settlement {
    topic: String,
    id: MessageIdData,
    batch_size: Option<i32>,
    nack: bool,
}

/// A batched entry: topic, ledger, entry and partition.
type EntryKey = (String, u64, u64, i32);

/// Which of a batched entry's messages are settled, and whether any was nacked.
struct PendingEntry {
    settled: Vec<bool>,
    nack: bool,
}

/// Messages taken off the Pulsar consumer ahead of `receive_batch`.
const DELIVERY_BUFFER: usize = 256;

/// Facts about the read itself. Every mq-bridge publisher strips the `mqb.src.`
/// prefix, so these describe one hop and are not forwarded as properties.
const TOPIC_KEY: &str = "mqb.src.pulsar_topic";
const MESSAGE_ID_KEY: &str = "mqb.src.pulsar_message_id";
const PUBLISH_TIME_KEY: &str = "mqb.src.pulsar_publish_time";
const EVENT_TIME_KEY: &str = "mqb.src.pulsar_event_time";
const KEY_KEY: &str = "mqb.src.pulsar_key";

enum Command {
    Commit(Vec<Settlement>, oneshot::Sender<Result<(), PulsarError>>),
    Close(oneshot::Sender<Result<(), PulsarError>>),
}

/// Pulsar needs `&mut Consumer` both to receive and to acknowledge, so one task
/// owns it ([`drive`]): a commit never waits behind a receive that is waiting
/// for the next message.
struct PulsarConsumer {
    deliveries: mpsc::Receiver<Delivery>,
    commands: mpsc::UnboundedSender<Command>,
    exit_on_empty: bool,
    /// A stream error that ended the last batch early, reported on the next receive.
    pending_error: Option<PulsarError>,
}

/// Splits a Pulsar message into what the route sees and what its commit needs.
fn into_canonical(message: Message<Vec<u8>>) -> (CanonicalMessage, String, MessageIdData) {
    let Message {
        topic,
        payload: Payload { metadata, data },
        message_id,
        ..
    } = message;
    let id = message_id.id;
    let mut properties = metadata.properties;
    let published_id = properties
        .iter()
        .position(|property| property.key == MESSAGE_ID_PROPERTY)
        .map(|index| properties.swap_remove(index))
        .and_then(|property| u128::from_str_radix(&property.value, 16).ok());
    let mut canonical =
        CanonicalMessage::new(data, Some(published_id.unwrap_or_else(|| stable_id(&id))));
    canonical.extend_metadata(
        properties
            .into_iter()
            .map(|property| (property.key, property.value)),
    );
    canonical.set_metadata(TOPIC_KEY, topic.as_str());
    canonical.set_metadata(
        MESSAGE_ID_KEY,
        format!(
            "{}:{}:{}:{}",
            id.ledger_id,
            id.entry_id,
            id.partition.unwrap_or(-1),
            id.batch_index.unwrap_or(-1)
        ),
    );
    canonical.set_metadata(PUBLISH_TIME_KEY, metadata.publish_time.to_string());
    if let Some(event_time) = metadata.event_time {
        canonical.set_metadata(EVENT_TIME_KEY, event_time.to_string());
    }
    if let Some(key) = metadata.partition_key {
        canonical.set_metadata(KEY_KEY, key);
    }
    (canonical, topic, id)
}

/// For a message no mq-bridge publisher wrote: unique within a cluster, as
/// ledger ids are, and the same when the message is delivered again.
fn stable_id(id: &MessageIdData) -> u128 {
    let entry = u128::from(id.entry_id & 0xFFFF_FFFF_FFFF);
    let batch = id
        .batch_index
        .map_or(0, |index| u128::from((index + 1) as u16));
    (u128::from(id.ledger_id) << 64) | (entry << 16) | batch
}

pub(crate) async fn create(
    route_name: &str,
    value: &serde_json::Value,
) -> anyhow::Result<Box<dyn MessageConsumer>> {
    let (config, topic, subscription) =
        config::resolve(route_name, value).map_err(InvalidConfig)?;
    let consumer = with_client(&config, |client| {
        subscribe(client, route_name, &config, &topic, &subscription)
    })
    .await?;
    let (delivery_sender, deliveries) = mpsc::channel(DELIVERY_BUFFER);
    let (commands, command_receiver) = mpsc::unbounded_channel();
    tokio::spawn(drive(consumer, delivery_sender, command_receiver));
    Ok(Box::new(PulsarConsumer {
        deliveries,
        commands,
        exit_on_empty: false,
        pending_error: None,
    }))
}

async fn subscribe(
    client: Client,
    route_name: &str,
    config: &PulsarConfig,
    topic: &str,
    subscription: &str,
) -> anyhow::Result<Consumer<Vec<u8>, TokioExecutor>> {
    let mut options =
        ConsumerOptions::default().with_initial_position(initial_position(config.initial_position));
    if let Some(size) = config.receiver_queue_size {
        options = options.with_receiver_queue_size(size);
    }
    let mut builder = client
        .consumer()
        .with_topic(topic)
        .with_consumer_name(format!("mq-bridge-{route_name}"))
        .with_subscription_type(subscription_type(config.subscription_type))
        .with_subscription(subscription)
        .with_options(options);
    if let Some(dead_letter) = &config.dead_letter {
        builder = builder.with_dead_letter_policy(DeadLetterPolicy {
            max_redeliver_count: dead_letter.max_redeliver_count,
            dead_letter_topic: dead_letter.topic.clone(),
        });
    }
    builder
        .build::<Vec<u8>>()
        .await
        .context("failed to create Pulsar consumer")
}

/// Serves commands first, then forwards messages while `deliveries` has room.
/// Runs until the consumer is closed or every command sender is gone, so a
/// commit still outstanding after the endpoint is dropped is applied.
async fn drive(
    mut consumer: Consumer<Vec<u8>, TokioExecutor>,
    deliveries: mpsc::Sender<Delivery>,
    mut commands: mpsc::UnboundedReceiver<Command>,
) {
    let mut deliveries = Some(deliveries);
    let mut permit = None;
    let mut entries = HashMap::new();
    loop {
        tokio::select! {
            biased;
            command = commands.recv() => match command {
                Some(Command::Commit(settlements, reply)) => {
                    let _ = reply.send(settle(&mut consumer, &mut entries, settlements).await);
                }
                Some(Command::Close(reply)) => {
                    let _ = reply.send(consumer.close().await);
                    return;
                }
                None => return,
            },
            reserved = reserve(deliveries.clone()), if permit.is_none() && deliveries.is_some() => {
                match reserved {
                    Some(reserved) => permit = Some(reserved),
                    None => deliveries = None,
                }
            }
            next = consumer.next(), if permit.is_some() => {
                let permit = permit.take().expect("the branch requires a permit");
                match next {
                    Some(delivery) => {
                        permit.send(delivery);
                    }
                    None => deliveries = None,
                }
            }
        }
    }
}

async fn reserve(
    deliveries: Option<mpsc::Sender<Delivery>>,
) -> Option<mpsc::OwnedPermit<Delivery>> {
    deliveries?.reserve_owned().await.ok()
}

/// Applies every settlement, even after one fails, and reports the first error.
async fn settle(
    consumer: &mut Consumer<Vec<u8>, TokioExecutor>,
    entries: &mut HashMap<EntryKey, PendingEntry>,
    settlements: Vec<Settlement>,
) -> Result<(), PulsarError> {
    let mut result: Result<(), PulsarError> = Ok(());
    for settlement in settlements {
        let Some((topic, id, nack)) = resolve(entries, settlement) else {
            continue;
        };
        let outcome = if nack {
            consumer.nack_with_id(&topic, id).await
        } else {
            consumer.ack_with_id(&topic, id).await
        };
        if let (Err(error), Ok(())) = (outcome, &result) {
            result = Err(error.into());
        }
    }
    result
}

/// Pulsar acknowledges a batched entry as a whole, so its messages are held
/// until all are settled, possibly across commits; a single nack among them
/// redelivers the entire entry instead of acknowledging it.
fn resolve(
    entries: &mut HashMap<EntryKey, PendingEntry>,
    Settlement {
        topic,
        id,
        batch_size,
        nack,
    }: Settlement,
) -> Option<(String, MessageIdData, bool)> {
    let batched = id
        .batch_index
        .and_then(|index| usize::try_from(index).ok())
        .zip(batch_size.and_then(|size| usize::try_from(size).ok()))
        .filter(|&(index, size)| size > 1 && index < size);
    let Some((index, size)) = batched else {
        return Some((topic, id, nack));
    };
    let key = (topic, id.ledger_id, id.entry_id, id.partition.unwrap_or(-1));
    let entry = entries.entry(key.clone()).or_insert_with(|| PendingEntry {
        settled: vec![false; size],
        nack: false,
    });
    entry.settled[index] = true;
    entry.nack |= nack;
    if !entry.settled.iter().all(|&settled| settled) {
        return None;
    }
    let entry = entries.remove(&key)?;
    Some((key.0, id, entry.nack))
}

#[async_trait]
impl MessageConsumer for PulsarConsumer {
    fn commit_requires_order(&self) -> bool {
        false
    }

    fn set_exit_on_empty(&mut self, exit_on_empty: bool) {
        self.exit_on_empty = exit_on_empty;
    }

    /// Closes the broker-side consumer. The trait's `close()` awaits this hook,
    /// so both route shutdown and an explicit `close()` release the subscription.
    fn on_disconnect_hook(&self) -> Option<BoxFuture<'_, anyhow::Result<()>>> {
        Some(Box::pin(async move {
            let (reply, closed) = oneshot::channel();
            if self.commands.send(Command::Close(reply)).is_err() {
                return Ok(());
            }
            match closed.await {
                Ok(result) => result.context("failed to close Pulsar consumer"),
                Err(_) => Ok(()),
            }
        }))
    }

    async fn receive_batch(
        &mut self,
        max_messages: usize,
    ) -> Result<ReceivedBatch, BridgeConsumerError> {
        if max_messages == 0 {
            return Ok(ReceivedBatch::empty());
        }
        if let Some(error) = self.pending_error.take() {
            return Err(consumer_error(error));
        }

        let mut deliveries = futures::stream::poll_fn(|cx| self.deliveries.poll_recv(cx));
        let received =
            match stream_batch::next_batch(&mut deliveries, max_messages, self.exit_on_empty).await
            {
                Ok(Some(received)) => received,
                Ok(None) => return Err(BridgeConsumerError::EndOfStream),
                Err(partial) if partial.items.is_empty() => {
                    return Err(consumer_error(partial.error))
                }
                Err(partial) => {
                    self.pending_error = Some(partial.error);
                    partial.items
                }
            };
        if received.is_empty() {
            return Ok(ReceivedBatch::empty());
        }

        let mut messages = Vec::with_capacity(received.len());
        let mut acknowledgements = Vec::with_capacity(received.len());
        for message in received {
            let batch_size = message.message_id.batch_size;
            let (canonical, topic, id) = into_canonical(message);
            messages.push(canonical);
            acknowledgements.push((topic, id, batch_size));
        }

        let commands = self.commands.clone();
        let commit: BatchCommitFunc = Box::new(move |dispositions| {
            Box::pin(async move {
                let settlements = acknowledgements
                    .into_iter()
                    .zip(dispositions)
                    .map(|((topic, id, batch_size), disposition)| Settlement {
                        topic,
                        id,
                        batch_size,
                        nack: matches!(disposition, MessageDisposition::Nack),
                    })
                    .collect();
                let (reply, committed) = oneshot::channel();
                commands
                    .send(Command::Commit(settlements, reply))
                    .map_err(|_| anyhow!("Pulsar consumer is closed"))?;
                committed
                    .await
                    .context("Pulsar consumer stopped before committing")?
                    .context("failed to commit Pulsar message disposition")
            })
        });
        Ok(ReceivedBatch { messages, commit })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Only honoured when Pulsar creates the subscription. An existing
/// subscription resumes from its own cursor whatever this says.
fn initial_position(position: InitialPosition) -> PulsarInitialPosition {
    match position {
        InitialPosition::Latest => PulsarInitialPosition::Latest,
        InitialPosition::Earliest => PulsarInitialPosition::Earliest,
    }
}

fn subscription_type(kind: SubscriptionType) -> SubType {
    match kind {
        SubscriptionType::Exclusive => SubType::Exclusive,
        SubscriptionType::Shared => SubType::Shared,
        SubscriptionType::Failover => SubType::Failover,
        SubscriptionType::KeyShared => SubType::KeyShared,
    }
}

fn consumer_error(error: PulsarError) -> BridgeConsumerError {
    BridgeConsumerError::Connection(anyhow::Error::new(error))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn earliest_maps_to_pulsars_backlog_reading_position() {
        assert_eq!(
            initial_position(InitialPosition::Earliest),
            PulsarInitialPosition::Earliest
        );
        assert_eq!(
            initial_position(InitialPosition::Latest),
            PulsarInitialPosition::Latest
        );
    }

    #[test]
    fn pulsar_properties_and_read_facts_become_canonical_metadata() {
        let id = MessageIdData {
            ledger_id: 7,
            entry_id: 3,
            batch_index: Some(1),
            ..Default::default()
        };
        let metadata = pulsar::message::Metadata {
            properties: vec![pulsar::proto::KeyValue {
                key: "source".into(),
                value: "test".into(),
            }],
            publish_time: 1_700_000_000_000,
            event_time: Some(1_600_000_000_000),
            partition_key: Some("order-42".into()),
            ..Default::default()
        };
        let message = Message::new(
            "persistent://public/default/orders",
            pulsar::consumer::data::MessageData {
                id: id.clone(),
                batch_size: None,
            },
            Payload {
                metadata,
                data: b"payload".to_vec(),
            },
        );

        let (canonical, topic, acknowledged) = into_canonical(message);

        assert_eq!(canonical.get_payload_str(), "payload");
        assert_eq!(canonical.get_metadata("source"), Some("test"));
        assert_eq!(
            canonical.get_metadata(TOPIC_KEY),
            Some("persistent://public/default/orders")
        );
        assert_eq!(canonical.get_metadata(MESSAGE_ID_KEY), Some("7:3:-1:1"));
        assert_eq!(
            canonical.get_metadata(PUBLISH_TIME_KEY),
            Some("1700000000000")
        );
        assert_eq!(
            canonical.get_metadata(EVENT_TIME_KEY),
            Some("1600000000000")
        );
        assert_eq!(canonical.get_metadata(KEY_KEY), Some("order-42"));
        assert_eq!(topic, "persistent://public/default/orders");
        assert_eq!(acknowledged, id);
    }

    fn message_with(
        id: MessageIdData,
        properties: Vec<pulsar::proto::KeyValue>,
    ) -> Message<Vec<u8>> {
        Message::new(
            "topic",
            pulsar::consumer::data::MessageData {
                id,
                batch_size: None,
            },
            Payload {
                metadata: pulsar::message::Metadata {
                    properties,
                    ..Default::default()
                },
                data: b"payload".to_vec(),
            },
        )
    }

    #[test]
    fn the_message_id_a_publisher_carried_is_restored() {
        let message = message_with(
            MessageIdData::default(),
            vec![pulsar::proto::KeyValue {
                key: MESSAGE_ID_PROPERTY.into(),
                value: format!("{:032x}", 0xabc_u128),
            }],
        );

        let (canonical, _, _) = into_canonical(message);

        assert_eq!(canonical.message_id, 0xabc);
        assert_eq!(canonical.get_metadata(MESSAGE_ID_PROPERTY), None);
    }

    #[test]
    fn a_foreign_message_gets_an_id_that_survives_redelivery() {
        let id = |batch_index| MessageIdData {
            ledger_id: 7,
            entry_id: 3,
            batch_index,
            ..Default::default()
        };
        let first = into_canonical(message_with(id(Some(0)), vec![]))
            .0
            .message_id;

        assert_eq!(
            first,
            into_canonical(message_with(id(Some(0)), vec![]))
                .0
                .message_id
        );
        assert_ne!(
            first,
            into_canonical(message_with(id(Some(1)), vec![]))
                .0
                .message_id
        );
        assert_ne!(
            first,
            into_canonical(message_with(id(None), vec![])).0.message_id
        );
    }

    fn settlement(batch_index: i32, nack: bool) -> Settlement {
        Settlement {
            topic: "topic".into(),
            id: MessageIdData {
                ledger_id: 7,
                entry_id: 3,
                batch_index: Some(batch_index),
                ..Default::default()
            },
            batch_size: Some(3),
            nack,
        }
    }

    #[test]
    fn a_batched_entry_with_a_nack_is_redelivered_not_acknowledged() {
        let mut entries = HashMap::new();

        assert!(resolve(&mut entries, settlement(0, false)).is_none());
        assert!(resolve(&mut entries, settlement(2, true)).is_none());
        let (_, _, nack) = resolve(&mut entries, settlement(1, false)).expect("entry complete");

        assert!(nack);
        assert!(entries.is_empty());
    }

    #[test]
    fn a_fully_acknowledged_entry_and_an_unbatched_message_are_acknowledged() {
        let mut entries = HashMap::new();
        for index in 0..2 {
            assert!(resolve(&mut entries, settlement(index, false)).is_none());
        }
        assert!(matches!(
            resolve(&mut entries, settlement(2, false)),
            Some((_, _, false))
        ));

        let single = Settlement {
            batch_size: None,
            ..settlement(0, true)
        };
        assert!(matches!(resolve(&mut entries, single), Some((_, _, true))));
    }

    #[test]
    fn every_subscription_type_maps_to_pulsar() {
        assert_eq!(
            subscription_type(SubscriptionType::Exclusive),
            SubType::Exclusive
        );
        assert_eq!(subscription_type(SubscriptionType::Shared), SubType::Shared);
        assert_eq!(
            subscription_type(SubscriptionType::Failover),
            SubType::Failover
        );
        assert_eq!(
            subscription_type(SubscriptionType::KeyShared),
            SubType::KeyShared
        );
    }
}
