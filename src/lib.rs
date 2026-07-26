//! Плагин «Шина событий»: broadcast в процессе + Redis между подами.
//!
//! Проект в один под Redis не поднимает — и тогда redis-клиент не попадает в
//! сборку. Раньше это была часть ядра, то есть компилировалось у всех.
mod bus;

use airegistry_kernel::AppState;
use airegistry_kernel::events::{Event, EventBus, Notifier, NotifyFuture};
use airegistry_kernel::plugin::{Plugin, PluginManifest};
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
pub struct EventBusPlugin;

#[async_trait::async_trait]
impl Plugin for EventBusPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: "eventbus",
            name: "Шина событий",
            version: env!("CARGO_PKG_VERSION"),
            kernel: ">=0.1, <0.2",
            deps: &[],
            default_enabled: true,
            requires: &[],
            provides: &[<dyn EventBus as airegistry_kernel::platform::Port>::NAME],
            features: &[],
        }
    }

    fn routes(&self) -> axum::Router<AppState> {
        axum::Router::new()
    }

    async fn provide_ports(
        &self,
        _storage: &airegistry_kernel::storage::Storage,
        platform: &mut airegistry_kernel::platform::Platform,
    ) -> anyhow::Result<()> {
        // Адрес Redis читает сам плагин: при нескольких подах события ходят
        // через него, иначе — только внутри процесса.
        let url = airegistry_kernel::config::str_var("REDIS_URL");
        platform.provide::<dyn EventBus>(std::sync::Arc::new(
            bus::RedisEventBus::new(url.as_deref()).await,
        ));
        Ok(())
    }
}
