use std::fmt;

use anyhow::{anyhow, Context};
use serde::Deserialize;

/// Where a newly created subscription starts reading. Pulsar applies this only
/// when it creates the subscription; one that already exists keeps its own
/// cursor, so switching an existing route to `earliest` does not replay it.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum InitialPosition {
    /// Pulsar's own default: only messages published after the subscription
    /// exists are delivered.
    #[default]
    Latest,
    /// Start at the oldest retained message, so an existing backlog is readable.
    Earliest,
}

/// How the consumers of one subscription share its messages.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionType {
    /// One consumer only; a second one is rejected.
    Exclusive,
    /// Messages are spread over all consumers, without ordering.
    #[default]
    Shared,
    /// One active consumer, the others take over if it goes away; keeps order.
    Failover,
    /// Messages with the same key go to the same consumer, in order.
    KeyShared,
}

/// Compression a publisher applies to its batches. Consumers decompress every
/// codec regardless of this setting.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Compression {
    Lz4,
    Zlib,
    Zstd,
    Snappy,
}

/// A credential that `Debug` never prints.
#[derive(Clone, Deserialize, PartialEq, Eq, Hash)]
#[serde(transparent)]
pub struct Secret(pub String);

impl fmt::Debug for Secret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("<redacted>")
    }
}

/// How the client authenticates, e.g. `auth: { token: "<jwt>" }`.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Auth {
    /// A JWT, as issued by `pulsar tokens create`.
    Token(Secret),
}

/// TLS settings for a `pulsar+ssl://` URL. Without them the system's
/// certificate authorities are trusted.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Hash)]
#[serde(deny_unknown_fields)]
pub struct Tls {
    /// PEM file with the certificate chain that signs the broker's certificate.
    #[serde(default)]
    pub certificate_chain_file: Option<String>,
    #[serde(default)]
    pub allow_insecure_connection: bool,
    /// Defaults to `true`.
    #[serde(default)]
    pub hostname_verification: Option<bool>,
}

/// Where Pulsar moves a message that was negatively acknowledged too often.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DeadLetter {
    pub topic: String,
    pub max_redeliver_count: usize,
}

/// Configuration accepted by an endpoint named `pulsar`.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PulsarConfig {
    pub url: String,
    #[serde(default)]
    pub topic: Option<String>,
    #[serde(default)]
    pub subscription: Option<String>,
    #[serde(default)]
    pub auth: Option<Auth>,
    #[serde(default)]
    pub tls: Option<Tls>,
    /// Input only; ignored by a publisher.
    #[serde(default)]
    pub initial_position: InitialPosition,
    /// Input only.
    #[serde(default)]
    pub subscription_type: SubscriptionType,
    /// Input only: messages Pulsar delivers ahead of acknowledgement.
    #[serde(default)]
    pub receiver_queue_size: Option<u32>,
    /// Input only.
    #[serde(default)]
    pub dead_letter: Option<DeadLetter>,
    /// Output only.
    #[serde(default)]
    pub compression: Option<Compression>,
    /// Output only: messages per batch, 1000 by default; `1` disables batching.
    #[serde(default)]
    pub batch_size: Option<u32>,
    /// Output only: a batch is sent once it reaches this many bytes.
    #[serde(default)]
    pub batch_byte_size: Option<usize>,
    /// Output only: name of the metadata field whose value becomes the Pulsar
    /// message key, which picks the partition and the `key_shared` consumer.
    #[serde(default)]
    pub partition_key: Option<String>,
}

/// What a client connection depends on; endpoints that agree on it share one.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct ConnectionKey {
    pub url: String,
    pub auth: Option<Auth>,
    pub tls: Option<Tls>,
}

impl PulsarConfig {
    pub(crate) fn connection_key(&self) -> ConnectionKey {
        ConnectionKey {
            url: self.url.clone(),
            auth: self.auth.clone(),
            tls: self.tls.clone(),
        }
    }
}

/// Only the settings Pulsar can be asked for; a rejected one is returned as
/// [`mq_bridge::errors::InvalidConfig`] by the constructors, so the route stops.
pub(crate) fn resolve(
    route_name: &str,
    value: &serde_json::Value,
) -> anyhow::Result<(PulsarConfig, String, String)> {
    let config: PulsarConfig =
        serde_json::from_value(value.clone()).context("invalid Pulsar endpoint configuration")?;
    if config.url.trim().is_empty() {
        return Err(anyhow!("Pulsar `url` must not be empty"));
    }
    let topic = config
        .topic
        .clone()
        .unwrap_or_else(|| route_name.to_owned());
    if topic.trim().is_empty() {
        return Err(anyhow!("Pulsar `topic` must not be empty"));
    }
    let subscription = config
        .subscription
        .clone()
        .unwrap_or_else(|| format!("mq-bridge-{route_name}"));
    if subscription.trim().is_empty() {
        return Err(anyhow!("Pulsar `subscription` must not be empty"));
    }
    if matches!(&config.auth, Some(Auth::Token(Secret(token))) if token.trim().is_empty()) {
        return Err(anyhow!("Pulsar `auth.token` must not be empty"));
    }
    if config.batch_size == Some(0) {
        return Err(anyhow!("Pulsar `batch_size` must be at least 1"));
    }
    if let Some(dead_letter) = &config.dead_letter {
        if dead_letter.topic.trim().is_empty() || dead_letter.max_redeliver_count == 0 {
            return Err(anyhow!(
                "Pulsar `dead_letter` needs a `topic` and a `max_redeliver_count` of at least 1"
            ));
        }
    }
    if config
        .partition_key
        .as_deref()
        .is_some_and(|field| field.trim().is_empty())
    {
        return Err(anyhow!("Pulsar `partition_key` must name a metadata field"));
    }
    Ok((config, topic, subscription))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_topic_and_subscription_from_route_name() {
        let value = serde_json::json!({"url": "pulsar://localhost:6650"});
        let (config, topic, subscription) = resolve("orders", &value).unwrap();
        assert_eq!(topic, "orders");
        assert_eq!(subscription, "mq-bridge-orders");
        assert_eq!(config.initial_position, InitialPosition::Latest);
        assert_eq!(config.subscription_type, SubscriptionType::Shared);
    }

    #[test]
    fn explicit_topic_and_subscription_win() {
        let value = serde_json::json!({
            "url": "pulsar://localhost:6650",
            "topic": "persistent://public/default/input",
            "subscription": "workers"
        });
        let (_, topic, subscription) = resolve("route", &value).unwrap();
        assert_eq!(topic, "persistent://public/default/input");
        assert_eq!(subscription, "workers");
    }

    #[test]
    fn initial_position_selects_where_a_new_subscription_starts() {
        let earliest = serde_json::json!({
            "url": "pulsar://localhost:6650",
            "initial_position": "earliest"
        });
        let (config, _, _) = resolve("route", &earliest).unwrap();
        assert_eq!(config.initial_position, InitialPosition::Earliest);

        let latest = serde_json::json!({
            "url": "pulsar://localhost:6650",
            "initial_position": "latest"
        });
        let (config, _, _) = resolve("route", &latest).unwrap();
        assert_eq!(config.initial_position, InitialPosition::Latest);

        let unknown = serde_json::json!({
            "url": "pulsar://localhost:6650",
            "initial_position": "beginning"
        });
        assert!(resolve("route", &unknown).is_err());
    }

    #[test]
    fn invalid_configuration_is_rejected_before_connecting() {
        assert!(resolve("route", &serde_json::json!({})).is_err());
        assert!(resolve("route", &serde_json::json!({"url": ""})).is_err());
        assert!(resolve(
            "route",
            &serde_json::json!({"url": "pulsar://localhost:6650", "extra": true})
        )
        .is_err());
    }

    #[test]
    fn production_settings_are_read() {
        let value = serde_json::json!({
            "url": "pulsar+ssl://broker:6651",
            "auth": {"token": "jwt"},
            "tls": {"certificate_chain_file": "/etc/pulsar/ca.pem", "hostname_verification": false},
            "subscription_type": "key_shared",
            "receiver_queue_size": 500,
            "dead_letter": {"topic": "orders-dlq", "max_redeliver_count": 3},
            "compression": "zstd",
            "batch_size": 1,
            "batch_byte_size": 131072,
            "partition_key": "order_id"
        });
        let (config, _, _) = resolve("route", &value).unwrap();
        assert_eq!(config.auth, Some(Auth::Token(Secret("jwt".into()))));
        assert_eq!(
            config
                .tls
                .as_ref()
                .unwrap()
                .certificate_chain_file
                .as_deref(),
            Some("/etc/pulsar/ca.pem")
        );
        assert_eq!(config.subscription_type, SubscriptionType::KeyShared);
        assert_eq!(config.receiver_queue_size, Some(500));
        assert_eq!(config.dead_letter.unwrap().max_redeliver_count, 3);
        assert_eq!(config.compression, Some(Compression::Zstd));
        assert_eq!(config.batch_size, Some(1));
        assert_eq!(config.partition_key.as_deref(), Some("order_id"));
    }

    #[test]
    fn settings_pulsar_cannot_honour_are_rejected() {
        for invalid in [
            serde_json::json!({"auth": {"token": " "}}),
            serde_json::json!({"auth": {"basic": "user"}}),
            serde_json::json!({"batch_size": 0}),
            serde_json::json!({"dead_letter": {"topic": "", "max_redeliver_count": 3}}),
            serde_json::json!({"dead_letter": {"topic": "dlq", "max_redeliver_count": 0}}),
            serde_json::json!({"partition_key": ""}),
            serde_json::json!({"compression": "brotli"}),
            serde_json::json!({"subscription_type": "round_robin"}),
        ] {
            let mut value = invalid.clone();
            value["url"] = "pulsar://localhost:6650".into();
            assert!(resolve("route", &value).is_err(), "accepted {invalid}");
        }
    }

    #[test]
    fn endpoints_share_a_client_only_with_the_same_broker_and_credentials() {
        let config = |extra: serde_json::Value| {
            let mut value = serde_json::json!({"url": "pulsar://localhost:6650"});
            value
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            resolve("route", &value).unwrap().0.connection_key()
        };
        let plain = config(serde_json::json!({}));
        assert_eq!(
            plain,
            config(serde_json::json!({"topic": "other", "batch_size": 1}))
        );
        assert_ne!(plain, config(serde_json::json!({"auth": {"token": "jwt"}})));
        assert_ne!(
            plain,
            config(serde_json::json!({"tls": {"allow_insecure_connection": true}}))
        );
    }

    #[test]
    fn the_token_is_never_printed() {
        let config = resolve(
            "route",
            &serde_json::json!({"url": "pulsar://localhost:6650", "auth": {"token": "s3cret"}}),
        )
        .unwrap()
        .0;
        assert!(!format!("{config:?}").contains("s3cret"));
    }
}
