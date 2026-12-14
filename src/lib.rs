//! Плагин «Шина событий»: broadcast в процессе + Redis между подами.
//!
//! Проект в один под Redis не поднимает — и тогда redis-клиент не попадает в
//! сборку. Раньше это была часть ядра, то есть компилировалось у всех.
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

/// Плагин шины событий. Своих маршрутов нет: предоставляет порт (поток SSE
/// отдаёт платформенный API, материализацию уведомлений — их плагин).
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
            Permission::new("events.subscribe", "Получать события источника"),
            Permission::new("events.publish", "Публиковать события источника"),
        ];
        ACTIONS
    }

    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: "eventbus",
            name: "Шина событий",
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
        // Адрес Redis читает сам плагин: при нескольких подах события ходят
        // через него, иначе — только внутри процесса.
        let url = svod_kernel::config::str_var("REDIS_URL");
        anyhow::ensure!(
            platform.require::<Storage>().pool().is_some(),
            "EventBus outbox requires PostgreSQL"
        );
        let bus = bus::RedisEventBus::with_channel(url.as_deref(), self.channel).await;
        platform.provide(bus.router.clone());
        platform.provide::<dyn EventBus>(Arc::new(bus));
        Ok(())
    }
}
