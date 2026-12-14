//! Шина событий: локальный broadcast + опциональный Redis pub/sub.
//!
//! Реализация порта ядра. Redis нужен только при нескольких подах: события
//! ходят через него, чтобы SSE-подписчик любого пода увидел изменение.
use futures_util::StreamExt;
use tokio::sync::broadcast;

use svod_kernel::events::{Event, Notifier};

/// Канал Redis, через который поды обмениваются событиями.
pub(crate) const DEFAULT_CHANNEL: &str = "airegistry:events";

pub struct RedisEventBus {
    channel: &'static str,
    local: broadcast::Sender<Event>,
    /// Публикующее соединение Redis (multi-instance режим).
    redis: Option<redis::aio::MultiplexedConnection>,
    /// Материализация события в персональные уведомления. `publish` — это
    /// live-updates; уведомления адресуются отдельно, и знает про них плагин.
    notifier: std::sync::OnceLock<Notifier>,
}

impl RedisEventBus {
    /// Поднять шину. При `redis_url` — подключает Redis pub/sub и запускает
    /// фоновый перенос Redis → локальный broadcast.
    #[cfg(test)]
    pub async fn new(redis_url: Option<&str>) -> Self {
        Self::with_channel(redis_url, DEFAULT_CHANNEL).await
    }

    pub async fn with_channel(redis_url: Option<&str>, channel: &'static str) -> Self {
        let (tx, _rx) = broadcast::channel(256);
        let redis = match redis_url {
            Some(url) => match connect_redis(url, tx.clone(), channel).await {
                Ok(c) => {
                    tracing::info!("event bus: Redis pub/sub (multi-instance)");
                    Some(c)
                }
                Err(e) => {
                    tracing::error!("Redis unavailable ({e}); event bus in single-instance mode");
                    None
                }
            },
            None => {
                tracing::info!("event bus: in-process (single-instance)");
                None
            }
        };
        RedisEventBus {
            local: tx,
            channel,
            redis,
            notifier: std::sync::OnceLock::new(),
        }
    }

    /// Публикация события. Вызывается из синхронного контекста обработчиков.
    pub fn publish(&self, e: Event) {
        match &self.redis {
            Some(conn) => {
                // multi-instance: в Redis (фоновая задача), оттуда вернётся в каждый под
                let mut c = conn.clone();
                let channel = self.channel;
                tokio::spawn(async move {
                    if let Ok(payload) = serde_json::to_string(&e) {
                        let _: redis::RedisResult<()> = redis::cmd("PUBLISH")
                            .arg(channel)
                            .arg(payload)
                            .query_async(&mut c)
                            .await;
                    }
                });
            }
            None => {
                let _ = self.local.send(e);
            }
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.local.subscribe()
    }

    /// Зарегистрировать материализацию уведомлений (один раз при старте).
    pub fn set_notifier(&self, f: Notifier) {
        let _ = self.notifier.set(f);
    }

    /// Материализовать событие в уведомления адресатам (no-op без регистрации).
    pub async fn notify(&self, ev: &Event, actor_sub: &str) {
        if let Some(f) = self.notifier.get() {
            f(ev, actor_sub).await;
        }
    }
}

async fn connect_redis(
    url: &str,
    local: broadcast::Sender<Event>,
    channel: &'static str,
) -> redis::RedisResult<redis::aio::MultiplexedConnection> {
    let client = redis::Client::open(url)?;
    let pub_conn = client.get_multiplexed_async_connection().await?;
    // Фоновый подписчик: Redis → локальный broadcast ЭТОГО приложения.
    let sub_client = client.clone();
    tokio::spawn(async move {
        loop {
            match bridge(&sub_client, &local, channel).await {
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!("Redis subscriber dropped ({e}), reconnecting in 2s");
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                }
            }
        }
    });
    Ok(pub_conn)
}

async fn bridge(
    client: &redis::Client,
    local: &broadcast::Sender<Event>,
    channel: &'static str,
) -> redis::RedisResult<()> {
    let mut pubsub = client.get_async_pubsub().await?;
    pubsub.subscribe(channel).await?;
    let mut stream = pubsub.on_message();
    while let Some(msg) = stream.next().await {
        if let Ok(payload) = msg.get_payload::<String>()
            && let Ok(ev) = serde_json::from_str::<Event>(&payload)
        {
            let _ = local.send(ev);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(code: &str) -> Event {
        Event::admin("test", code.into(), "actor".into(), "2026-07-26".into())
    }

    /// Без Redis шина работает в процессе: это режим одного пода, и он основной
    /// для установок вроде Репозитория (Docker Compose на одной машине).
    #[tokio::test]
    async fn published_event_reaches_subscriber_in_process() -> anyhow::Result<()> {
        let bus = RedisEventBus::new(None).await;
        let mut rx = bus.subscribe();
        bus.publish(event("object.changed"));
        assert_eq!(rx.recv().await?.code, "object.changed");
        Ok(())
    }

    /// Подписчик, пришедший ПОСЛЕ публикации, прошлых событий не видит: шина —
    /// это живые обновления, а не журнал. Историю держат уведомления и аудит.
    #[tokio::test]
    async fn subscriber_does_not_receive_events_published_before() -> anyhow::Result<()> {
        let bus = RedisEventBus::new(None).await;
        bus.publish(event("рано"));
        let mut rx = bus.subscribe();
        bus.publish(event("вовремя"));
        assert_eq!(rx.recv().await?.code, "вовремя");
        Ok(())
    }

    /// Материализация уведомлений — отдельный от подписки путь: его регистрирует
    /// плагин уведомлений, и без регистрации вызов безвреден.
    #[tokio::test]
    async fn notifier_is_called_and_optional() {
        let bus = RedisEventBus::new(None).await;
        // Без регистрации — тихо, а не паника.
        bus.notify(&event("никому"), "actor").await;

        let seen = std::sync::Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
        let sink = seen.clone();
        bus.set_notifier(Box::new(move |ev, actor| {
            let sink = sink.clone();
            let line = format!("{}:{actor}", ev.code);
            Box::pin(async move {
                sink.lock().await.push(line);
            })
        }));
        bus.notify(&event("кому-то"), "i.ivanov").await;
        assert_eq!(*seen.lock().await, ["кому-то:i.ivanov".to_string()]);
    }
}
