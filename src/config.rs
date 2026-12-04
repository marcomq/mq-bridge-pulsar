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

/// The JSON Schema of [`PulsarConfig`], so a host can render a form for it and read it from
/// a `pulsar://host:6650/topic` URI with the right types.
pub(crate) fn schema() -> serde_json::Value {
    let string =
        |description: &str| serde_json::json!({"type": "string", "description": description});
    let integer = |description: &str| serde_json::json!({"type": "integer", "minimum": 1, "description": description});
    let one_of = |values: &[&str], description: &str| serde_json::json!({"type": "string", "enum": values, "description": description});
    serde_json::json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["url"],
        "properties": {
            "url": {"type": "string", "x-mqb-uri": "origin",
                "description": "Broker URL, `pulsar://` or `pulsar+ssl://`."},
            "topic": {"type": "string", "x-mqb-uri": "path",
                "description": "Defaults to the route name."},
            "subscription": string("Input only. Defaults to `mq-bridge-<route>`."),
            "auth": {
                "type": "object", "additionalProperties": false, "required": ["token"],
                "properties": {"token": {"type": "string", "writeOnly": true,
                    "description": "A JWT, as issued by `pulsar tokens create`."}}
            },
            "tls": {
                "type": "object", "additionalProperties": false,
                "properties": {
                    "certificate_chain_file": string("PEM file with the chain that signs the broker's certificate."),
                    "allow_insecure_connection": {"type": "boolean", "default": false},
                    "hostname_verification": {"type": "boolean", "default": true}
                }
            },
            "initial_position": one_of(&["latest", "earliest"], "Input only. `earliest` reads an existing backlog."),
            "subscription_type": one_of(&["exclusive", "shared", "failover", "key_shared"], "Input only. Defaults to `shared`."),
            "receiver_queue_size": integer("Input only: messages Pulsar delivers ahead of acknowledgement."),
            "dead_letter": {
                "type": "object", "additionalProperties": false,
                "required": ["topic", "max_redeliver_count"],
                "properties": {
                    "topic": {"type": "string"},
                    "max_redeliver_count": {"type": "integer", "minimum": 1}
                }
            },
            "compression": one_of(&["lz4", "zlib", "zstd", "snappy"], "Output only."),
            "batch_size": integer("Output only: messages per batch, 1000 by default; `1` disables batching."),
            "batch_byte_size": integer("Output only: a batch is sent once it reaches this many bytes."),
            "partition_key": string("Output only: metadata field whose value becomes the message key.")
        }
    })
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
    fn the_schema_names_every_field_the_config_accepts() {
        let schema = schema();
        let full = serde_json::json!({
            "url": "pulsar://localhost:6650", "topic": "t", "subscription": "s",
            "auth": {"token": "jwt"},
            "tls": {"certificate_chain_file": "ca.pem", "allow_insecure_connection": false,
                "hostname_verification": true},
            "initial_position": "earliest", "subscription_type": "key_shared",
            "receiver_queue_size": 10,
            "dead_letter": {"topic": "dlq", "max_redeliver_count": 3},
            "compression": "zstd", "batch_size": 10, "batch_byte_size": 1024,
            "partition_key": "k"
        });
        let names = |value: &serde_json::Value| {
            let mut keys: Vec<_> = value.as_object().unwrap().keys().cloned().collect();
            keys.sort();
            keys
        };
        assert_eq!(names(&schema["properties"]), names(&full));
        assert!(serde_json::from_value::<PulsarConfig>(full).is_ok());
        for (field, values) in [
            (
                "initial_position",
                &schema["properties"]["initial_position"]["enum"],
            ),
            (
                "subscription_type",
                &schema["properties"]["subscription_type"]["enum"],
            ),
            ("compression", &schema["properties"]["compression"]["enum"]),
        ] {
            for value in values.as_array().unwrap() {
                let config = serde_json::json!({"url": "pulsar://h", field: value});
                assert!(
                    serde_json::from_value::<PulsarConfig>(config).is_ok(),
                    "{field}: {value}"
                );
            }
        }
    }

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
