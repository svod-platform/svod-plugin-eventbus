# SVOD Event Bus

Durable event routing and real-time update signals for applications built on [SVOD](https://github.com/svod-platform). Static product modules and installed dynamic plugins can publish versioned events; subscribers receive the private publication through a PostgreSQL-backed delivery queue.

The same plugin also transports lightweight live updates between components. Live updates are not a durable event log.

## What it provides

| Interface | Purpose |
| --- | --- |
| `EventBus::router()` | Register event schemas and subscriber modules, publish validated events and schedule durable deliveries. |
| `EventBus::publish` / `subscribe` | Best-effort signals through an in-process broadcast channel, optionally bridged through Redis. |
| `EventBus::notify` | Invoke the notification materializer, when a notifications plugin has installed one. |

The plugin ID is `eventbus`; it provides the kernel's `EventBus` port (kernel 0.4) and owns the outbox migrations. It has no HTTP routes. Use [svod-plugin-sse](https://github.com/svod-platform/svod-plugin-sse) for authenticated streaming to clients and [svod-plugin-event-notifications](https://github.com/svod-platform/svod-plugin-event-notifications) for personal event subscriptions.

## Getting started

This is a Rust library (edition 2024), not a daemon. The repositories are developed as sibling checkouts, with a single shared kernel. Use a compatible source revision for every checkout; a published crates.io package is not required.

On Debian/Ubuntu, install the PostgreSQL development library (`libpq-dev`) before building. With a current Rust stable toolchain:

```sh
mkdir svod && cd svod
for repo in svod-kernel svod-tracing svod-plugin-cache-redis svod-plugin-jobs-pg svod-plugin-eventbus; do
  git clone "https://github.com/svod-platform/${repo}.git"
done
cd svod-plugin-eventbus
cargo test --all
```

Add the event bus and [Jobs PG](https://github.com/svod-platform/svod-plugin-jobs-pg) crates to your product's Cargo dependencies. Include the following in the host product's plugin set:

```rust
use svod_kernel::plugin::PluginRegistry;
use svod_plugin_eventbus::EventBusPlugin;
use svod_plugin_jobs_pg::JobsPgPlugin;

fn register_events(registry: &mut PluginRegistry) {
    registry.register(Box::new(JobsPgPlugin));
    registry.register(Box::new(EventBusPlugin::with_channel("example:events")));
}
```

Provide PostgreSQL-backed host storage and an active Jobs PG worker. Redis is optional at runtime. Use the same channel for replicas of the same application, and a distinct channel for other applications and environments.

## Documentation

- [Publishing, subscribing and operating the bus](docs/guide.md): schema contracts, idempotency, retries, deployment configuration and development tests.
- [Kernel event interfaces](https://github.com/svod-platform/svod-kernel/blob/main/src/events.rs): `SystemTopic`, `EventRouter`, `EventModule` and `Event`.

See the [SVOD workspace setup and dependency map](https://github.com/svod-platform/.github/blob/main/docs/workspace.md) for the full source checkout.

## License

Licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

Applications built on SVOD may optionally include the attribution **Powered by SVOD**.
