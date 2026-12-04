//! Apache Pulsar input/output endpoint extension for `mq-bridge`.
//!
//! The same implementation is used three ways:
//!
//! * linked directly by a Rust program, which calls [`register`];
//! * loaded from the compiled `cdylib` by any mq-bridge host through
//!   `mq_bridge::plugin::load_endpoint_plugin`;
//! * from Python or Node.js, whose `mq-bridge-pulsar` packages ship that same
//!   library and call the host's generic loader.

mod config;
mod consumer;
mod publisher;

use std::{
    collections::HashMap,
    future::Future,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, LazyLock, Mutex, PoisonError,
    },
};

use anyhow::Context;
use async_trait::async_trait;
use mq_bridge::traits::{CustomEndpointFactory, MessageConsumer, MessagePublisher};
use pulsar::{Authentication, OperationRetryOptions, Pulsar, TokioExecutor};
use tokio::{runtime, sync::OnceCell};

use config::ConnectionKey;
pub use config::{
    Auth, Compression, DeadLetter, InitialPosition, PulsarConfig, Secret, SubscriptionType, Tls,
};

#[derive(Debug, Default)]
pub struct PulsarFactory;

// Exports the same factory as a loadable plugin. `register()` below covers the
// directly linked case; this covers every host that loads the compiled library,
// including the Python and Node.js packages.
#[cfg(feature = "plugin")]
mq_bridge::export_endpoint_plugin! {
    name: "pulsar",
    factory: PulsarFactory,
}

/// Registers this crate's factory under `pulsar`. Call once, before starting
/// routes that use it. Only needed when linking this crate directly; a host that
/// loads the compiled plugin registers the endpoint as part of loading it.
pub fn register() -> anyhow::Result<()> {
    mq_bridge::extensions::register_endpoint_factory("pulsar", Arc::new(PulsarFactory))
}

/// Carries a message's `message_id` across the hop, in the form the Kafka
/// endpoint uses, so a route through Pulsar keeps it.
const MESSAGE_ID_PROPERTY: &str = "mq_bridge.message_id";

/// Pulsar retries a busy subscription or an unready broker forever by default,
/// so a second consumer on an exclusive subscription would hang instead of
/// failing. Bounded, the route reports the error and reconnects with backoff.
const OPERATION_RETRIES: u32 = 6;

pub(crate) type Client = Pulsar<TokioExecutor>;
type ClientCell = Arc<OnceCell<Shared>>;
/// A client's connection tasks run on the runtime that built it, so a client
/// is only shared with endpoints on that same runtime.
type CacheKey = (ConnectionKey, runtime::Id);

/// A client is only usable while the runtime running its connection tasks is.
struct Shared {
    client: Client,
    runtime_alive: Arc<AtomicBool>,
}

/// Held by a task that never ends, so it drops when its runtime shuts down.
struct RuntimeGuard(Arc<AtomicBool>);

impl Drop for RuntimeGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

fn watch_runtime() -> Arc<AtomicBool> {
    let alive = Arc::new(AtomicBool::new(true));
    let guard = RuntimeGuard(Arc::clone(&alive));
    tokio::spawn(async move {
        let _guard = guard;
        std::future::pending::<()>().await
    });
    alive
}

/// One client per broker and credentials, so the endpoints of every route share
/// its connections. A failed connect leaves the cell empty for the next attempt.
static CLIENTS: LazyLock<Mutex<HashMap<CacheKey, ClientCell>>> = LazyLock::new(Default::default);

/// Runs `setup` on the shared client. A cached client can be dead, e.g. after
/// a broker outage, so one whose setup fails is dropped: the route's next
/// reconnect gets a fresh one.
pub(crate) async fn with_client<T, Fut>(
    config: &PulsarConfig,
    setup: impl FnOnce(Client) -> Fut,
) -> anyhow::Result<T>
where
    Fut: Future<Output = anyhow::Result<T>>,
{
    let key = (config.connection_key(), runtime::Handle::current().id());
    let cell = shared_cell(&key);
    let result = setup(connect(&key.0, &cell).await?).await;
    if result.is_err() {
        evict(&key, &cell);
    }
    result
}

/// Also drops the clients of runtimes that have shut down, whose ids never recur.
fn shared_cell(key: &CacheKey) -> ClientCell {
    let mut clients = CLIENTS.lock().unwrap_or_else(PoisonError::into_inner);
    clients.retain(|_, cell| {
        cell.get()
            .is_none_or(|shared| shared.runtime_alive.load(Ordering::Acquire))
    });
    Arc::clone(clients.entry(key.clone()).or_default())
}

/// Leaves a client another endpoint has already replaced in place.
fn evict(key: &CacheKey, cell: &ClientCell) {
    let mut clients = CLIENTS.lock().unwrap_or_else(PoisonError::into_inner);
    if clients
        .get(key)
        .is_some_and(|cached| Arc::ptr_eq(cached, cell))
    {
        clients.remove(key);
    }
}

async fn connect(key: &ConnectionKey, cell: &ClientCell) -> anyhow::Result<Client> {
    let shared = cell
        .get_or_try_init(|| async {
            anyhow::Ok(Shared {
                client: build_client(key).await?,
                runtime_alive: watch_runtime(),
            })
        })
        .await?;
    Ok(shared.client.clone())
}

async fn build_client(key: &ConnectionKey) -> anyhow::Result<Client> {
    let mut builder = Pulsar::builder(&key.url, TokioExecutor).with_operation_retry_options(
        OperationRetryOptions {
            max_retries: Some(OPERATION_RETRIES),
            ..Default::default()
        },
    );
    if let Some(Auth::Token(Secret(token))) = &key.auth {
        builder = builder.with_auth(Authentication {
            name: "token".into(),
            data: token.clone().into_bytes(),
        });
    }
    if let Some(tls) = &key.tls {
        if let Some(file) = &tls.certificate_chain_file {
            let chain = tokio::fs::read(file)
                .await
                .with_context(|| format!("failed to read Pulsar certificate chain {file}"))?;
            builder = builder.with_certificate_chain(chain);
        }
        builder = builder
            .with_allow_insecure_connection(tls.allow_insecure_connection)
            .with_tls_hostname_verification_enabled(tls.hostname_verification.unwrap_or(true));
    }
    builder
        .build()
        .await
        .with_context(|| format!("failed to connect to Pulsar at {}", key.url))
}

#[async_trait]
impl CustomEndpointFactory for PulsarFactory {
    async fn create_consumer(
        &self,
        route_name: &str,
        value: &serde_json::Value,
    ) -> anyhow::Result<Box<dyn MessageConsumer>> {
        consumer::create(route_name, value).await
    }

    async fn create_publisher(
        &self,
        route_name: &str,
        value: &serde_json::Value,
    ) -> anyhow::Result<Box<dyn MessagePublisher>> {
        publisher::create(route_name, value).await
    }

    fn config_schema(&self) -> Option<serde_json::Value> {
        Some(config::schema())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mq_bridge::errors::InvalidConfig;

    #[tokio::test]
    async fn a_rejected_configuration_stops_the_route_instead_of_reconnecting() {
        let value = serde_json::json!({"url": "pulsar://localhost:6650", "extra": true});
        let consumer = PulsarFactory.create_consumer("route", &value).await;
        let publisher = PulsarFactory.create_publisher("route", &value).await;
        assert!(consumer
            .err()
            .is_some_and(|error| error.is::<InvalidConfig>()));
        assert!(publisher
            .err()
            .is_some_and(|error| error.is::<InvalidConfig>()));
    }
}
