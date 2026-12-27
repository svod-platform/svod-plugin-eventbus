//! “Event bus” plugin: in-process broadcast + Redis between pods.
//!
//! Single-pod deployments do not start Redis, so the Redis client is not included in the build.
//! Previously, this was part of the core and compiled for everyone.
mod bus;
mod outbox;
mod router;

use router::route;
use std::sync::Arc;
use svod_kernel::{
    events::EventRouter, jobs::JobQueue, migrations::Migration, platform::Port, storage::Storage,
};

use svod_kernel::AppState;
use svod_kernel::events::{Event, EventBus, Notifier, NotifyFuture};
use svod_kernel::plugin::{Plugin, PluginManifest};
use tokio::sync::broadcast;

impl EventBus for bus::RedisEventBus {
    fn router(&self) -> &dyn EventRouter {
        self.router.as_ref()
    }

    fn publish(&self, e: Event) {
        bus::RedisEventBus::publish(self, e);
    }

    fn subscribe(&self) -> broadcast::Receiver<Event> {
        bus::RedisEventBus::subscribe(self)
    }

    fn set_notifier(&self, f: Notifier) {
        bus::RedisEventBus::set_notifier(self, f);
    }

    fn notify<'a>(&'a self, ev: &'a Event, actor_sub: &'a str) -> NotifyFuture<'a> {
        Box::pin(bus::RedisEventBus::notify(self, ev, actor_sub))
    }
}

/// HTTP streaming is handled by svod-plugin-sse. The bus does not register routes.
pub struct EventBusPlugin {
    channel: &'static str,
}

impl EventBusPlugin {
    pub const fn with_channel(channel: &'static str) -> Self {
        Self { channel }
    }
}

#[async_trait::async_trait]
impl Plugin for EventBusPlugin {
    fn permissions(&self) -> &'static [svod_kernel::plugin::Permission] {
        use svod_kernel::plugin::Permission;
        const ACTIONS: &[Permission] = &[
            Permission::new("events.subscribe", "Receive source events"),
            Permission::new("events.publish", "Publish source events"),
        ];
        ACTIONS
    }

    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: "eventbus",
            name: "Event bus",
            version: env!("CARGO_PKG_VERSION"),
            kernel: "0.4",
            deps: &[],
            default_enabled: true,
            requires: &[Storage::NAME, <dyn JobQueue as Port>::NAME],
            provides: &[<dyn EventBus as svod_kernel::platform::Port>::NAME],
            features: &[],
        }
    }

    fn migrations(&self) -> &'static [Migration] {
        outbox::MIGRATIONS
    }

    fn wire(&self, state: &AppState) {
        let queue = state.require::<dyn JobQueue>();
        let state = Arc::downgrade(state);
        queue.register(
            outbox::JOB,
            Arc::new(move |bytes| {
                let state = state.clone();
                Box::pin(async move {
                    let state = state
                        .upgrade()
                        .ok_or_else(|| anyhow::anyhow!("event bus stopped"))?;
                    outbox::run(&state, bytes).await
                })
            }),
        );
    }

    fn routes(&self) -> axum::Router<AppState> {
        axum::Router::new()
    }

    async fn provide_ports(
        &self,
        platform: &mut svod_kernel::platform::Platform,
    ) -> anyhow::Result<()> {
        let distributed = svod_plugin_cache_redis::redis_configured();
        anyhow::ensure!(
            platform.require::<Storage>().pool().is_some(),
            "EventBus outbox requires PostgreSQL"
        );
        let bus = bus::RedisEventBus::with_channel(distributed, self.channel).await;
        platform.provide(bus.router.clone());
        platform.provide::<dyn EventBus>(Arc::new(bus));
        Ok(())
    }
}
