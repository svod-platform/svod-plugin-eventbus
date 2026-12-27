//! Event bus: local broadcast plus optional Redis pub/sub.
//!
//! Core port implementation. Redis is needed only with multiple pods: events pass through it so an
//! SSE subscriber on any pod can see changes.
use futures_util::StreamExt;
use tokio::sync::{broadcast, mpsc};

use svod_kernel::events::{Event, Notifier};

pub struct RedisEventBus {
    pub(crate) router: std::sync::Arc<crate::router::Router>,
    local: broadcast::Sender<Event>,
    redis: Option<mpsc::Sender<Event>>,
    /// Materialize events as personal notifications. `publish` handles live updates; notifications
    /// are addressed separately, and the plugin handles them.
    notifier: std::sync::OnceLock<Notifier>,
}

impl RedisEventBus {
    pub async fn with_channel(distributed: bool, channel: &'static str) -> Self {
        let (tx, _rx) = broadcast::channel(256);
        let redis = if distributed {
            Some(bridge(tx.clone(), channel).await)
        } else {
            None
        };
        RedisEventBus {
            router: Default::default(),
            local: tx,
            redis,
            notifier: std::sync::OnceLock::new(),
        }
    }

    /// Publish an event. Called from synchronous handler code.
    pub fn publish(&self, e: Event) {
        if let Some(tx) = &self.redis {
            if let Err(error) = tx.try_send(e) {
                signal_gap(&self.local);
                let _ = self.local.send(error.into_inner());
            }
        } else {
            let _ = self.local.send(e);
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.local.subscribe()
    }

    /// Register notification materialization (once at startup).
    pub fn set_notifier(&self, f: Notifier) {
        let _ = self.notifier.set(f);
    }

    /// Materialize an event as notifications for recipients (no-op if not registered).
    pub async fn notify(&self, ev: &Event, actor_sub: &str) {
        if let Some(f) = self.notifier.get() {
            f(ev, actor_sub).await;
        }
    }
}

fn signal_gap(local: &broadcast::Sender<Event>) {
    let _ = local.send(Event::admin(
        svod_kernel::events::LIVE_GAP,
        String::new(),
        String::new(),
        String::new(),
    ));
}

const DEADLINE: std::time::Duration = std::time::Duration::from_secs(3);

async fn connect(
    channel: &str,
) -> anyhow::Result<(
    redis::aio::MultiplexedConnection,
    redis::aio::PubSub,
    redis::ConnectionAddr,
)> {
    tokio::time::timeout(DEADLINE, async {
        let info = svod_plugin_cache_redis::resolve_primary().await?;
        let addr = info.addr().clone();
        let client = redis::Client::open(info)?;
        let mut subscriber = client.get_async_pubsub().await?;
        subscriber.subscribe(channel).await?;
        Ok((
            client.get_multiplexed_async_connection().await?,
            subscriber,
            addr,
        ))
    })
    .await?
}

async fn primary_changed(addr: &redis::ConnectionAddr) -> bool {
    if svod_kernel::config::str_var("REDIS_SENTINEL_URLS").is_none()
        && svod_kernel::config::str_var("REDIS_SENTINEL_URLS_FILE").is_none()
    {
        return std::future::pending().await;
    }
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        if svod_plugin_cache_redis::resolve_primary()
            .await
            .is_ok_and(|info| info.addr() != addr)
        {
            return true;
        }
    }
}

async fn bridge(local: broadcast::Sender<Event>, channel: &'static str) -> mpsc::Sender<Event> {
    let (tx, mut rx) = mpsc::channel::<Event>(256);
    // Finish SUBSCRIBE before accepting the first HTTP request.
    let mut connections = connect(channel).await;
    tokio::spawn(async move {
        loop {
            match connections {
                Ok((mut publisher, mut subscriber, addr)) => {
                    let mut messages = subscriber.on_message();
                    let changed = primary_changed(&addr);
                    tokio::pin!(changed);
                    loop {
                        tokio::select! {
                            _ = &mut changed => break,
                            message = messages.next() => {
                                let Some(message) = message else { break; };
                                if let Ok(event) = serde_json::from_slice::<Event>(message.get_payload_bytes()) {
                                    let _ = local.send(event);
                                } else {
                                    signal_gap(&local);
                                }
                            }
                            pending = rx.recv() => {
                                let Some(event) = pending else { return; };
                                let Ok(bytes) = serde_json::to_vec(&event) else {
                                    signal_gap(&local);
                                    continue;
                                };
                                let published = tokio::time::timeout(DEADLINE, redis::cmd("PUBLISH").arg(channel).arg(bytes)
                                    .query_async::<usize>(&mut publisher)).await;
                                if !matches!(published, Ok(Ok(1..))) {
                                    let _ = local.send(event);
                                    break;
                                }
                            }
                        }
                    }
                    signal_gap(&local);
                    tracing::warn!("Redis event bridge disconnected");
                }
                Err(_) => tracing::warn!("Redis event bridge unavailable"),
            }
            // Keep local subscribers alive during the outage. Reconnect both halves together.
            let reconnect = async {
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                connect(channel).await
            };
            tokio::pin!(reconnect);
            connections = loop {
                tokio::select! {
                    result = &mut reconnect => break result,
                    event = rx.recv() => match event {
                        Some(event) => { let _ = local.send(event); }
                        None => return,
                    }
                }
            };
            if connections.is_ok() {
                signal_gap(&local);
            }
        }
    });
    tx
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(code: &str) -> Event {
        Event::admin("test", code.into(), "actor".into(), "2026-07-26".into())
    }

    /// Without Redis, events are available only within the process.
    #[tokio::test]
    async fn published_event_reaches_subscriber_in_process() -> anyhow::Result<()> {
        let bus = RedisEventBus::with_channel(false, "test:events").await;
        let mut rx = bus.subscribe();
        bus.publish(event("object.changed"));
        assert_eq!(rx.recv().await?.code, "object.changed");
        Ok(())
    }

    /// Subscribers that connect AFTER publication do not receive past events: the bus provides live
    /// updates, not a log. Notifications and audit records hold the history.
    #[tokio::test]
    async fn subscriber_does_not_receive_events_published_before() -> anyhow::Result<()> {
        let bus = RedisEventBus::with_channel(false, "test:events").await;
        bus.publish(event("early"));
        let mut rx = bus.subscribe();
        bus.publish(event("on time"));
        assert_eq!(rx.recv().await?.code, "on time");
        Ok(())
    }

    /// Notification materialization is separate from subscription: the notifications plugin
    /// registers it, and calling it without registration is harmless.
    #[tokio::test]
    async fn notifier_is_called_and_optional() {
        let bus = RedisEventBus::with_channel(false, "test:events").await;
        // No registration means no-op, not panic.
        bus.notify(&event("no one"), "actor").await;

        let seen = std::sync::Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
        let sink = seen.clone();
        bus.set_notifier(Box::new(move |ev, actor| {
            let sink = sink.clone();
            let line = format!("{}:{actor}", ev.code);
            Box::pin(async move {
                sink.lock().await.push(line);
            })
        }));
        bus.notify(&event("someone"), "i.ivanov").await;
        assert_eq!(*seen.lock().await, ["someone:i.ivanov".to_string()]);
    }
}
