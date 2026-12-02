# mq-bridge-pulsar

An external [mq-bridge](https://github.com/marcomq/mq-bridge) endpoint for
Apache Pulsar, implemented with the pure-Rust `pulsar` client. It supports both
Pulsar inputs and outputs without adding Pulsar dependencies to mq-bridge.

Building `pulsar-rs` requires the Protocol Buffers compiler (`protoc`) to be on
`PATH` (for example, `brew install protobuf` on macOS).

## Configuration

Register the endpoint before any route starts:

```rust
mq_bridge_pulsar::register()?;
```

Then use the explicit custom endpoint form:

```yaml
input:
  custom:
    name: pulsar
    config:
      url: "pulsar://localhost:6650"
      topic: "persistent://public/default/orders" # optional; route name by default
      subscription: "order-workers"              # optional; mq-bridge-<route> by default
      initial_position: earliest                 # optional; latest by default, input only
```

`initial_position` decides where Pulsar starts a subscription it has to create:
`latest` (Pulsar's own default) delivers only what is published after the
subscription exists, so a topic's existing backlog stays unreachable; `earliest`
starts at the oldest retained message and is what copying a topic that already
has data needs. It applies **only when the subscription is created** — an
existing subscription resumes from its own committed cursor, so pointing a route
at one that has already read to the end will not replay it. Use a fresh
`subscription` name to re-read from the beginning.

### Connection

These apply to inputs and outputs. Endpoints with the same `url`, `auth` and
`tls` share one client and its connections. Pulsar's retries of a busy
subscription or an unready broker are bounded (about 30 s), so such a route
reports the error and reconnects instead of hanging.

```yaml
      url: "pulsar+ssl://broker:6651"
      auth:
        token: "<jwt>"                    # as issued by `pulsar tokens create`
      tls:                                # optional; system CAs are trusted without it
        certificate_chain_file: /etc/pulsar/ca.pem
        allow_insecure_connection: false
        hostname_verification: true
```

### Input

| Setting | Default | Meaning |
|---|---|---|
| `initial_position` | `latest` | See above. |
| `subscription_type` | `shared` | `exclusive`, `shared`, `failover` or `key_shared`. Use `failover` or `exclusive` to keep order. |
| `receiver_queue_size` | Pulsar's (1000) | Messages Pulsar delivers ahead of acknowledgement. |
| `dead_letter` | none | `{ topic, max_redeliver_count }`: Pulsar moves a message there after that many negative acknowledgements. |

Messages are acknowledged or negatively acknowledged only from mq-bridge's
batch commit callback, after downstream processing supplies its dispositions.
Compressed messages (LZ4, Zlib, Zstd, Snappy) are read whatever the producer.
A message's `message_id` is the one its mq-bridge publisher sent (property
`mq_bridge.message_id`, as the Kafka endpoint writes it). For messages from
other producers it is derived from the Pulsar message id, so it stays the same
when the message is delivered again.

Each message carries its Pulsar properties as metadata, plus these facts about
the read. Like every `mqb.src.` key they describe one hop and are not
forwarded by any mq-bridge publisher:

| Metadata | Value |
|---|---|
| `mqb.src.pulsar_topic` | Topic the message was read from, as configured. |
| `mqb.src.pulsar_message_id` | `ledger:entry:partition:batch_index`, `-1` where absent. |
| `mqb.src.pulsar_publish_time` | Broker publish time, ms since the epoch. |
| `mqb.src.pulsar_event_time` | Producer event time, when set. |
| `mqb.src.pulsar_key` | Message key, when set. |

### Output

| Setting | Default | Meaning |
|---|---|---|
| `compression` | none | `lz4`, `zlib`, `zstd` or `snappy`. |
| `batch_size` | `1000` | Messages per Pulsar batch; `1` disables batching. |
| `batch_byte_size` | none | A batch is sent once it reaches this many bytes. |
| `partition_key` | none | Name of a metadata field whose value becomes the message key, which picks the partition and the `key_shared` consumer. `mqb.src.pulsar_key` keeps the key of a Pulsar input. |

Publishers enqueue the complete batch, flush Pulsar's producer batch once, and
then await all receipts concurrently. When individual sends or their receipts
fail, only those messages are returned for retry. If the flush itself fails,
the whole batch is reported as failed before any receipt is examined, so
messages Pulsar already accepted in an earlier automatic flush (on reaching
`batch_size` or `batch_byte_size`) are retried too and may be published twice.
A batch can hold several keys, so a `key_shared` consumer
downstream needs `batch_size: 1` on the producer to keep per-key order.

## Example

With a Pulsar broker listening on localhost:

```console
cargo run --features example-app --example pulsar_to_file
```

The runnable route is in `examples/pulsar_to_file.yaml`. The example's topic is
omitted intentionally, so it resolves to the route name `pulsar_to_file`.

## Use it from any mq-bridge process

The crate also builds a `cdylib` — the same endpoint as a native plugin — so a
host that never compiled against it can load it at runtime:

```rust
mq_bridge::plugin::load_endpoint_plugin("./libmq_bridge_pulsar.so")?;
```

A package manager puts the same library where mq-bridge already looks, so
nothing has to name a path:

```console
brew install marcomq/tap/mq-bridge-pulsar
conda install -c marcomq mq-bridge-pulsar
```

Python and Node.js users install two independent packages; neither reimplements
Pulsar, both ship this library and hand its path to mq-bridge's generic loader.

```console
pip install mq-bridge mq-bridge-pulsar
```

```python
import mq_bridge_pulsar

mq_bridge_pulsar.register()   # once, before starting routes
```

```console
npm install mq-bridge mq-bridge-pulsar
```

```javascript
import { register } from "mq-bridge-pulsar";

register(); // once, before starting routes
```

The configuration is the same in every language (`name: pulsar`). See
[PLUGINS.md](https://github.com/marcomq/mq-bridge/blob/main/docs/PLUGINS.md) for
how loading, versioning and the ABI work.

### Packaging

Python publishes one platform wheel per target under the same distribution
name. The npm release is a single package containing all staged binaries under
`node/prebuilds/`. Build on each target, merge those directories, then pack once:

```console
pip install "mq-bridge-py[plugin-packaging]"
python -m mq_bridge.plugin_packaging --package python/mq_bridge_pulsar --out dist
mq-bridge-package-plugin
mq-bridge-package-plugin --pack --out npm
```

Both need `protoc` on `PATH`, like any build of this crate.

`Cargo.toml` is the source of truth for the package version. Update every
ecosystem manifest together before tagging a release:

```console
python3 scripts/set_version.py 0.1.3
```

CI checks that the Cargo, npm and Python versions remain synchronized.

## Integration tests

Both Docker-backed tests are ignored by default:

```console
cargo test --test integration -- --ignored --nocapture
cargo test --test plugin -- --ignored --nocapture
```

The first starts a Pulsar standalone broker, publishes a batch through the
registered factory, consumes it through the same extension, verifies payload
order, and only then invokes the batch commit callback; a second case publishes
*before* any consumer exists and checks that `initial_position: earliest` still
reads the backlog. The second file runs
mq-bridge's endpoint conformance suite twice against the same broker — once
against the directly linked factory, once against the factory loaded from the
compiled plugin — and requires the results to match.
