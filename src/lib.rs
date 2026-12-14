//! Плагин «Шина событий»: broadcast в процессе + Redis между подами.
//!
//! Проект в один под Redis не поднимает — и тогда redis-клиент не попадает в
//! сборку. Раньше это была часть ядра, то есть компилировалось у всех.
mod bus;

use svod_kernel::AppState;
use svod_kernel::events::{Event, EventBus, Notifier, NotifyFuture};
use svod_kernel::plugin::{Plugin, PluginManifest};
use tokio::sync::broadcast;

impl EventBus for bus::RedisEventBus {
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

#[allow(non_upper_case_globals)]
pub const EventBusPlugin: EventBusPlugin = EventBusPlugin::with_channel(bus::DEFAULT_CHANNEL);

impl EventBusPlugin {
    pub const fn with_channel(channel: &'static str) -> Self {
        Self { channel }
    }
}

#[async_trait::async_trait]
impl Plugin for EventBusPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: "eventbus",
            name: "Шина событий",
            version: env!("CARGO_PKG_VERSION"),
            kernel: "0.4",
            deps: &[],
            default_enabled: true,
            requires: &[],
            provides: &[<dyn EventBus as svod_kernel::platform::Port>::NAME],
            features: &[],
        }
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
        let bus = bus::RedisEventBus::with_channel(url.as_deref(), self.channel).await;
        platform.provide::<dyn EventBus>(std::sync::Arc::new(bus));
        Ok(())
    }
}
