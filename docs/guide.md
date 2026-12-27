# Event bus integration guide

[Back to README](../README.md)

## Two delivery paths

```mermaid
flowchart LR
    P[Product module] -->|SystemTopic.emit| R[Validate contract and resolve targets]
    R -->|One transaction| DB[(PostgreSQL publications, routes and jobs)]
    DB --> W[Jobs PG worker]
    W --> M[EventModule.deliver]
    R -->|New publication metadata| B[Live broadcast]
    S[Product state-change hint] -->|EventBus.publish| B
    B <--> Redis[Redis Pub/Sub, optional]
    B --> SSE[Authenticated SSE plugin]
```

Use the durable router for integration data that needs identified recipients and retries. Use the live channel to tell clients to refresh authoritative data. Only a separate signal with source, instance, topic and version is produced for new durable publications; the private publication payload and idempotency key do not enter the signal. Live events supplied directly by a product should contain only appropriately scoped information.

The notification materializer (`EventBus::notify`) is an additional optional hook, not a replacement for durable delivery.

## Publish from a static plugin

Declare a topic during `Plugin::wire`, after the host has provided ports. Choose a stable source beginning with `svod.`, topic and positive version. Declare exactly one definition per identity.

```rust
use serde_json::json;
use svod_kernel::{AppState, error::ApiResult, events::SystemTopic};
use uuid::Uuid;

const ITEM_CREATED: SystemTopic = SystemTopic {
    source: "svod.example",
    topic: "item.created",
    version: 1,
};

// Call from Plugin::wire.
fn declare_topics(state: &AppState) {
    ITEM_CREATED.declare(state, || json!({
        "type": "object",
        "properties": {
            "id": { "type": "string", "format": "uuid" }
        },
        "required": ["id"],
        "additionalProperties": false
    }));
}

async fn item_created(state: &AppState, item_id: Uuid) -> ApiResult<Option<Uuid>> {
    ITEM_CREATED.emit(
        state,
        Some(format!("item-created:{item_id}")),
        json!({ "id": item_id }),
    ).await
}
```

If no EventBus is registered, `SystemTopic::emit` returns `Ok(None)`; a product that requires delivery should require the port in its manifest rather than relying on optional behavior. When the bus is present, `emit` returns the stable publication ID. The lower-level router returns `(id, fresh)`; `fresh` is false for a previously accepted key/payload pair.

Validation includes the registered JSON Schema (including format checks). The source and topic must be nonempty and no longer than 128 bytes, the version positive, and the optional key non-blank, at most 256 bytes with no control characters. Depth is limited to 8. Dynamic origins use an installation UUID and a source not prefixed with `svod.`; static origins have no instance. Multiple applicable definitions are rejected as ambiguous.

Schema or identity changes are contract changes: publish a new topic version instead of silently reinterpreting a payload that consumers already depend on.

## Register a subscriber

Implement the [`EventModule` trait](https://github.com/svod-platform/svod-kernel/blob/main/src/events.rs). In the subscriber plugin's `wire` method:

```rust
use std::sync::Arc;
use svod_kernel::{AppState, events::{EventBus, EventModule}};

fn register_subscriber(state: &AppState, subscriber: Arc<dyn EventModule>) {
    state.require::<dyn EventBus>().router().register(subscriber);
}
```

The subscriber supplies:

- `name()`: a stable, unique module identifier used by persisted routes. Changing or duplicating it can leave pending work undeliverable.
- `targets(state, event)`: return the destination identities (`EventTarget { id, instance, handler }`). Keep this step side-effect-free and cheap; it runs on the publisher's request path, even when a key turns out to be a duplicate.
- `deliver(state, publication_id, event, target)`: re-resolve the target and recheck authorization before materializing any side effect. Return success for a permanently inapplicable destination; return an error for a retryable failure.
- `definitions()` / `definition()`: optionally expose contracts from a module that owns dynamically installed publisher instances.

The bus declares `events.publish` and `events.subscribe` permissions. The static Rust publishing API is a trusted internal API; the product or dynamic publisher entry point must enforce caller permissions. Subscribe permissions and current target ownership also must be checked by the module doing delivery.

## Durability and retry semantics

The outbox stores the publication, deduplicated route identities and associated `eventbus.deliver` jobs atomically. The deduplication scope is (instance, source, topic, version, key). Reusing a key with the same JSON payload returns the original UUID and retains the original routes, even if the subscriber set has changed; a different payload yields a conflict. An unkeyed publication always gets a new UUID. A keyed publication with zero destinations is still remembered.

Each route is claimed under a two-minute lease, renewed every 15 seconds while the handler runs. A successful return acknowledges only that route; failures leave it eligible for queue retry. Acknowledged targets are not repeated when a different target fails. If a side effect succeeds but acknowledgment fails, the same publication UUID can be delivered again. **This is not exactly-once delivery**: use that UUID plus the destination identity as the consumer's idempotency key. Do not rely on delivery order.

The transaction covers the bus tables plus its queue tasks, not arbitrary business changes made before the call. If your application needs atomicity with business state, design an explicit transactional strategy rather than assuming this API wraps the preceding database write.

## Deployment and configuration

| Setting | Meaning |
| --- | --- |
| Host `DATABASE_URL` | PostgreSQL connection for host storage. The outbox requires a real PostgreSQL pool, including when Redis is disabled. |
| `EventBusPlugin::with_channel("example:events")` | Application-specific live channel, the same for all replicas. No default channel is inferred. |
| `REDIS_URL` or `REDIS_URL_FILE` | Enables the cross-process Redis bridge; otherwise live events remain in the process. |
| `REDIS_SENTINEL_URLS` or `REDIS_SENTINEL_URLS_FILE` | Optional comma-separated Sentinel endpoints. |
| `REDIS_SENTINEL_MASTER` | Required with Sentinel configuration. |

The bridge uses the [Redis plugin's configuration and primary resolver](https://github.com/svod-platform/svod-plugin-cache-redis). Its connection and publishing timeouts are three seconds, reconnect delay two seconds; Sentinel primary changes are checked every five seconds. The local broadcast channel and bridge queue have capacity 256. When delivery over Redis fails, local subscribers continue to receive live events where possible; gap signals indicate that clients may need to reload state. Neither Redis Pub/Sub nor this local channel offers durable replay across a process restart.

Use isolated application channels and restricted Redis access. The outbox is trusted application data: apply the same database privileges, retention and backup policies as for other private product records. Observe the queue alongside the event bus; repeated failures or an absent consumer do not indicate successful delivery.

The migrations are owned by this crate:

- `2026-12-14-000000_event_outbox` creates `event_outbox_publications` and `event_outbox_routes`.
- `2026-12-26-000000_event_route_inbox` adds delivery leases to existing routes.

Apply these through the host's migration lifecycle. For troubleshooting, use the queue's operational tooling and inspect acknowledgment times rather than manually deleting jobs or outbox rows.

## Development

From this crate with the sibling repositories in place:

```sh
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all
# Optional: use a dedicated test database, not production
export SVOD_TEST_DATABASE_URL='postgresql://localhost/svod_test'
cargo test --all -- --include-ignored
```

The normal tests cover local broadcast, optional notification handling and validation. The ignored PostgreSQL tests exercise deduplication, per-route acknowledgments and retries, lease ownership, and transactional rollback on enqueue failure.

## Further reading

- [Router implementation](../src/router.rs)
- [Outbox and tests](../src/outbox.rs)
- [Redis bridge](../src/bus.rs)
- [CI configuration](../.github/workflows/ci.yml)
