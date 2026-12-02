use std::time::Duration;

use mq_bridge::{
    test_utils::run_test_with_docker,
    traits::{MessageConsumer, MessageDisposition, MessagePublisher},
    CanonicalMessage, ReceivedBatch,
};

/// Both tests share one process, and a second `register()` is an error.
fn register_once() {
    static REGISTERED: std::sync::Once = std::sync::Once::new();
    REGISTERED.call_once(|| mq_bridge_pulsar::register().expect("register Pulsar endpoint"));
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn pulsar_publisher_consumer_round_trip_commits_after_receipt() {
    run_test_with_docker("tests/docker-compose.yml", || async {
        register_once();
        let factory = mq_bridge::extensions::get_endpoint_factory("pulsar")
            .expect("pulsar endpoint factory should be registered");
        let route_name = format!("round-trip-{}", uuid::Uuid::new_v4());
        let config = serde_json::json!({
            "url": "pulsar://localhost:6650",
            "subscription": format!("mq-bridge-test-{route_name}")
        });

        let mut consumer = factory
            .create_consumer(&route_name, &config)
            .await
            .expect("create Pulsar consumer");
        let publisher = factory
            .create_publisher(&route_name, &config)
            .await
            .expect("create Pulsar publisher");
        let expected = vec![
            CanonicalMessage::from(b"one".to_vec()),
            CanonicalMessage::from(b"two".to_vec()),
            CanonicalMessage::from(b"three".to_vec()),
        ];

        publisher
            .send_batch(expected.clone())
            .await
            .expect("publish Pulsar batch");

        let received_payloads = tokio::time::timeout(Duration::from_secs(20), async {
            let mut payloads = Vec::with_capacity(expected.len());
            while payloads.len() < expected.len() {
                let batch = consumer
                    .receive_batch(expected.len() - payloads.len())
                    .await
                    .expect("receive Pulsar batch");
                if batch.messages.is_empty() {
                    continue;
                }

                let count = batch.messages.len();
                payloads.extend(
                    batch
                        .messages
                        .iter()
                        .map(|message| message.payload.to_vec()),
                );
                (batch.commit)(vec![MessageDisposition::Ack; count])
                    .await
                    .expect("acknowledge Pulsar batch after receipt");
            }
            payloads
        })
        .await
        .expect("timed out waiting for Pulsar messages");

        assert_eq!(
            received_payloads,
            expected
                .iter()
                .map(|message| message.payload.to_vec())
                .collect::<Vec<_>>()
        );

        consumer.close().await.expect("close Pulsar consumer");
    })
    .await;
}

async fn receive_non_empty(consumer: &mut Box<dyn MessageConsumer>) -> ReceivedBatch {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let batch = consumer
                .receive_batch(10)
                .await
                .expect("receive Pulsar batch");
            if !batch.messages.is_empty() {
                return batch;
            }
        }
    })
    .await
    .expect("timed out waiting for a Pulsar message")
}

/// The route commits concurrently with its next receive, which on a quiet
/// topic waits indefinitely: the commit must not wait for that receive.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_commit_completes_while_the_next_receive_waits_on_a_quiet_topic() {
    run_test_with_docker("tests/docker-compose.yml", || async {
        register_once();
        let factory = mq_bridge::extensions::get_endpoint_factory("pulsar")
            .expect("pulsar endpoint factory should be registered");
        let route_name = format!("quiet-{}", uuid::Uuid::new_v4());
        let config = serde_json::json!({
            "url": "pulsar://localhost:6650",
            "subscription": format!("mq-bridge-test-{route_name}"),
            "initial_position": "earliest"
        });
        factory
            .create_publisher(&route_name, &config)
            .await
            .expect("create Pulsar publisher")
            .send_batch(vec![CanonicalMessage::from(b"only".to_vec())])
            .await
            .expect("publish Pulsar message");

        let mut consumer = factory
            .create_consumer(&route_name, &config)
            .await
            .expect("create Pulsar consumer");
        let batch = receive_non_empty(&mut consumer).await;
        let count = batch.messages.len();

        let waiting = tokio::spawn(async move {
            let _ = consumer.receive_batch(1).await;
        });
        tokio::time::sleep(Duration::from_millis(200)).await;

        tokio::time::timeout(
            Duration::from_secs(5),
            (batch.commit)(vec![MessageDisposition::Ack; count]),
        )
        .await
        .expect("commit waited for the next message")
        .expect("acknowledge Pulsar batch");
        waiting.abort();
    })
    .await;
}

/// Java producers commonly compress; such messages must not stop the route.
#[tokio::test]
#[ignore = "requires Docker"]
async fn compressed_messages_from_other_producers_are_readable() {
    run_test_with_docker("tests/docker-compose.yml", || async {
        register_once();
        let factory = mq_bridge::extensions::get_endpoint_factory("pulsar")
            .expect("pulsar endpoint factory should be registered");
        let route_name = format!("compressed-{}", uuid::Uuid::new_v4());
        let client = pulsar::Pulsar::builder("pulsar://localhost:6650", pulsar::TokioExecutor)
            .build()
            .await
            .expect("connect to Pulsar");
        let mut producer = client
            .producer()
            .with_topic(&route_name)
            .with_options(pulsar::ProducerOptions {
                compression: Some(pulsar::compression::Compression::Lz4(Default::default())),
                ..Default::default()
            })
            .build()
            .await
            .expect("create LZ4 producer");
        producer
            .send_non_blocking(b"compressed".to_vec())
            .await
            .expect("send LZ4 message")
            .await
            .expect("LZ4 message receipt");

        let mut consumer = factory
            .create_consumer(
                &route_name,
                &serde_json::json!({
                    "url": "pulsar://localhost:6650",
                    "initial_position": "earliest"
                }),
            )
            .await
            .expect("create Pulsar consumer");
        let batch = receive_non_empty(&mut consumer).await;

        assert_eq!(batch.messages[0].payload.to_vec(), b"compressed");
        consumer.close().await.expect("close Pulsar consumer");
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn publisher_and_consumer_settings_reach_the_broker() {
    run_test_with_docker("tests/docker-compose.yml", || async {
        register_once();
        let factory = mq_bridge::extensions::get_endpoint_factory("pulsar")
            .expect("pulsar endpoint factory should be registered");
        let route_name = format!("settings-{}", uuid::Uuid::new_v4());
        let mut message = CanonicalMessage::from(b"keyed".to_vec());
        message.set_metadata("order_id", "order-42");
        message.set_metadata("mqb.src.kafka_offset", "7");
        factory
            .create_publisher(
                &route_name,
                &serde_json::json!({
                    "url": "pulsar://localhost:6650",
                    "compression": "zstd",
                    "batch_size": 1,
                    "partition_key": "order_id"
                }),
            )
            .await
            .expect("create Pulsar publisher")
            .send_batch(vec![message])
            .await
            .expect("publish keyed Pulsar message");

        let consumer_config = serde_json::json!({
            "url": "pulsar://localhost:6650",
            "subscription": format!("mq-bridge-test-{route_name}"),
            "subscription_type": "exclusive",
            "initial_position": "earliest",
            "receiver_queue_size": 10
        });
        let mut consumer = factory
            .create_consumer(&route_name, &consumer_config)
            .await
            .expect("create exclusive Pulsar consumer");
        assert!(
            factory
                .create_consumer(&route_name, &consumer_config)
                .await
                .is_err(),
            "an exclusive subscription admits one consumer"
        );

        let batch = receive_non_empty(&mut consumer).await;
        let received = &batch.messages[0];
        assert_eq!(received.payload.to_vec(), b"keyed");
        assert_eq!(received.get_metadata("order_id"), Some("order-42"));
        assert_eq!(
            received.get_metadata("mqb.src.pulsar_key"),
            Some("order-42")
        );
        assert_eq!(received.get_metadata("mqb.src.kafka_offset"), None);
        assert_eq!(
            received.get_metadata("mqb.src.pulsar_topic"),
            Some(route_name.as_str())
        );
        (batch.commit)(vec![MessageDisposition::Ack])
            .await
            .expect("acknowledge keyed Pulsar message");
        consumer.close().await.expect("close Pulsar consumer");
    })
    .await;
}

/// A subscription created at `Latest` cannot see what a topic already
/// holds, so the publish deliberately happens before any consumer exists.
#[tokio::test]
#[ignore = "requires Docker"]
async fn earliest_reads_a_backlog_published_before_the_subscription_existed() {
    run_test_with_docker("tests/docker-compose.yml", || async {
        register_once();
        let factory = mq_bridge::extensions::get_endpoint_factory("pulsar")
            .expect("pulsar endpoint factory should be registered");
        let route_name = format!("backlog-{}", uuid::Uuid::new_v4());
        let publisher_config = serde_json::json!({"url": "pulsar://localhost:6650"});
        let expected = vec![
            CanonicalMessage::from(b"backlog-one".to_vec()),
            CanonicalMessage::from(b"backlog-two".to_vec()),
        ];

        factory
            .create_publisher(&route_name, &publisher_config)
            .await
            .expect("create Pulsar publisher")
            .send_batch(expected.clone())
            .await
            .expect("publish Pulsar backlog");

        let mut consumer = factory
            .create_consumer(
                &route_name,
                &serde_json::json!({
                    "url": "pulsar://localhost:6650",
                    "subscription": format!("mq-bridge-test-{route_name}"),
                    "initial_position": "earliest"
                }),
            )
            .await
            .expect("create Pulsar consumer at earliest");

        let received_payloads = tokio::time::timeout(Duration::from_secs(20), async {
            let mut payloads = Vec::with_capacity(expected.len());
            while payloads.len() < expected.len() {
                let batch = consumer
                    .receive_batch(expected.len() - payloads.len())
                    .await
                    .expect("receive Pulsar backlog batch");
                if batch.messages.is_empty() {
                    continue;
                }

                let count = batch.messages.len();
                payloads.extend(
                    batch
                        .messages
                        .iter()
                        .map(|message| message.payload.to_vec()),
                );
                (batch.commit)(vec![MessageDisposition::Ack; count])
                    .await
                    .expect("acknowledge Pulsar backlog batch");
            }
            payloads
        })
        .await
        .expect("timed out waiting for the Pulsar backlog");

        assert_eq!(
            received_payloads,
            expected
                .iter()
                .map(|message| message.payload.to_vec())
                .collect::<Vec<_>>()
        );

        consumer.close().await.expect("close Pulsar consumer");
    })
    .await;
}

/// Endpoints share one client per broker, so that client has to survive the
/// broker going away and coming back within the same runtime.
#[tokio::test]
#[ignore = "requires Docker"]
async fn a_shared_client_serves_new_endpoints_after_a_broker_restart() {
    mq_bridge::test_utils::run_test_with_docker_controller(
        "tests/docker-compose.yml",
        |docker| async move {
            register_once();
            let factory = mq_bridge::extensions::get_endpoint_factory("pulsar")
                .expect("pulsar endpoint factory should be registered");
            let route_name = format!("restart-{}", uuid::Uuid::new_v4());
            let config = serde_json::json!({
                "url": "pulsar://localhost:6650",
                "subscription": format!("mq-bridge-test-{route_name}"),
                "initial_position": "earliest"
            });
            factory
                .create_publisher(&route_name, &config)
                .await
                .expect("create Pulsar publisher before the restart");

            docker.stop_service("pulsar");
            docker.start_service("pulsar");

            let publisher = tokio::time::timeout(Duration::from_secs(120), async {
                loop {
                    match factory.create_publisher(&route_name, &config).await {
                        Ok(publisher) => return publisher,
                        Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
                    }
                }
            })
            .await
            .expect("no publisher after the broker restarted");
            publisher
                .send_batch(vec![CanonicalMessage::from(b"after-restart".to_vec())])
                .await
                .expect("publish after the broker restarted");

            let mut consumer = factory
                .create_consumer(&route_name, &config)
                .await
                .expect("create Pulsar consumer after the restart");
            let batch = receive_non_empty(&mut consumer).await;
            assert_eq!(batch.messages[0].payload.to_vec(), b"after-restart");
            consumer.close().await.expect("close Pulsar consumer");
        },
    )
    .await;
}
