use anyhow::{Result, anyhow};
use diesel::prelude::*;
use diesel::sql_types::{BigInt, Binary, Bool, Nullable, Text, Uuid as SqlUuid};
use diesel_async::RunQueryDsl;
use svod_kernel::AppState;
use svod_kernel::error::{ApiResult, AppError};
use svod_kernel::events::{EventTarget, Publication};
use svod_kernel::jobs::JobQueue;
use svod_kernel::migrations::Migration;
use svod_kernel::storage::{PgPool, Storage};
use uuid::Uuid;

pub(crate) const JOB: &str = "eventbus.deliver";

pub(crate) const MIGRATIONS: &[Migration] = &[
    Migration::new(
        "2026-12-14-000000_event_outbox",
        "CREATE TABLE event_outbox_publications (
        id uuid PRIMARY KEY,
        source text NOT NULL,
        publisher_instance uuid,
        topic text NOT NULL,
        version bigint NOT NULL,
        dedup_key text,
        publication bytea NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE UNIQUE INDEX event_outbox_dedup ON event_outbox_publications
        ((COALESCE(publisher_instance::text, '')), source, topic, version, dedup_key)
        WHERE dedup_key IS NOT NULL;
    CREATE TABLE event_outbox_routes (
        id uuid PRIMARY KEY,
        publication_id uuid NOT NULL REFERENCES event_outbox_publications (id),
        module text NOT NULL,
        target bytea NOT NULL,
        acknowledged_at timestamptz
    );
    CREATE INDEX event_outbox_routes_publication ON event_outbox_routes (publication_id);",
    ),
    Migration::new(
        "2026-12-26-000000_event_route_inbox",
        "ALTER TABLE event_outbox_routes ADD COLUMN lease_token uuid, ADD COLUMN lease_until timestamptz;",
    ),
];

#[derive(QueryableByName)]
struct StoredPublication {
    #[diesel(sql_type = SqlUuid)]
    id: Uuid,
    #[diesel(sql_type = Binary)]
    publication: Vec<u8>,
}

#[derive(QueryableByName)]
struct StoredRoute {
    #[diesel(sql_type = SqlUuid)]
    id: Uuid,
    #[diesel(sql_type = Binary)]
    publication: Vec<u8>,
    #[diesel(sql_type = Text)]
    module: String,
    #[diesel(sql_type = Binary)]
    target: Vec<u8>,
}

fn pool(state: &AppState) -> ApiResult<PgPool> {
    state
        .get::<Storage>()
        .and_then(|storage| storage.pool().cloned())
        .ok_or_else(|| AppError::NotConfigured("The event outbox requires PostgreSQL".into()))
}

pub(crate) async fn persist(
    state: &AppState,
    event: &Publication,
    mut targets: Vec<(&'static str, EventTarget)>,
) -> ApiResult<(Uuid, bool)> {
    let (pool, queue) = (pool(state)?, state.get::<dyn JobQueue>());
    targets.sort_unstable();
    targets.dedup();
    let has_targets = !targets.is_empty();
    let id = Uuid::new_v4();
    // Preserve the serialized publication without PostgreSQL JSON normalization.
    let publication = serde_json::to_vec(event)
        .map_err(|_| AppError::Internal("Failed to encode the event publication".into()))?;
    let mut conn = pool
        .get()
        .await
        .map_err(|_| AppError::Internal("Failed to connect to the event outbox".into()))?;
    let result = conn
        .build_transaction()
        .read_committed()
        .run::<_, anyhow::Error, _>(async |conn| {
            let inserted = diesel::sql_query(
                "INSERT INTO event_outbox_publications
                    (id, source, publisher_instance, topic, version, dedup_key, publication)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)
                 ON CONFLICT ((COALESCE(publisher_instance::text, '')), source, topic, version, dedup_key)
                 WHERE dedup_key IS NOT NULL DO NOTHING",
            )
            .bind::<SqlUuid, _>(id)
            .bind::<Text, _>(&event.source)
            .bind::<Nullable<SqlUuid>, _>(event.instance)
            .bind::<Text, _>(&event.topic)
            .bind::<BigInt, _>(i64::from(event.version))
            .bind::<Nullable<Text>, _>(event.key.as_deref())
            .bind::<Binary, _>(publication)
            .execute(conn)
            .await?;
            if inserted == 0 {
                // A separate READ COMMITTED statement sees the concurrent winner.
                let existing: StoredPublication = diesel::sql_query(
                    "SELECT id, publication FROM event_outbox_publications
                     WHERE COALESCE(publisher_instance::text, '') = COALESCE($1::uuid::text, '')
                       AND source = $2 AND topic = $3 AND version = $4 AND dedup_key = $5",
                )
                .bind::<Nullable<SqlUuid>, _>(event.instance)
                .bind::<Text, _>(&event.source)
                .bind::<Text, _>(&event.topic)
                .bind::<BigInt, _>(i64::from(event.version))
                .bind::<Nullable<Text>, _>(event.key.as_deref())
                .get_result(conn)
                .await?;
                let original: Publication = serde_json::from_slice(&existing.publication)?;
                if original.payload != event.payload {
                    return Err(AppError::Conflict(
                        "The event key is already associated with a different payload".into(),
                    )
                    .into());
                }
                return Ok((existing.id, false));
            }
            for (module, target) in targets {
                let queue = queue.as_ref().ok_or_else(|| {
                    AppError::NotConfigured("Event delivery requires a PostgreSQL job queue".into())
                })?;
                let route = Uuid::new_v4();
                diesel::sql_query(
                    "INSERT INTO event_outbox_routes (id, publication_id, module, target)
                     VALUES ($1, $2, $3, $4)",
                )
                .bind::<SqlUuid, _>(route)
                .bind::<SqlUuid, _>(id)
                .bind::<Text, _>(module)
                .bind::<Binary, _>(serde_json::to_vec(&target)?)
                .execute(conn)
                .await?;
                queue
                    .enqueue_in_transaction(conn, JOB, route.as_bytes().to_vec())
                    .await?;
            }
            Ok((id, true))
        })
        .await
        .map_err(|error| {
            error.downcast().unwrap_or_else(|_| {
                AppError::Internal("Failed to persist the event publication".into())
            })
        })?;
    drop(conn);
    if result.1
        && has_targets
        && let Some(queue) = queue
    {
        queue.wake_after_commit();
    }
    Ok(result)
}

pub(crate) async fn run(state: &AppState, bytes: Vec<u8>) -> Result<()> {
    let route = Uuid::from_slice(&bytes).map_err(|_| anyhow!("Invalid event delivery job"))?;
    let pool = pool(state)?;
    let token = Uuid::new_v4();
    let stored = {
        #[derive(QueryableByName)]
        struct Pending {
            #[diesel(sql_type = Bool)]
            pending: bool,
        }

        let mut conn = pool
            .get()
            .await
            .map_err(|_| anyhow!("Failed to connect to the event outbox"))?;
        let stored = diesel::sql_query(
            "UPDATE event_outbox_routes r
             SET lease_token = $2, lease_until = now() + interval '2 minutes'
             FROM event_outbox_publications p
             WHERE r.id = $1 AND p.id = r.publication_id AND r.acknowledged_at IS NULL
               AND (r.lease_until IS NULL OR r.lease_until <= now())
             RETURNING p.id, p.publication, r.module, r.target",
        )
        .bind::<SqlUuid, _>(route)
        .bind::<SqlUuid, _>(token)
        .get_result::<StoredRoute>(&mut *conn)
        .await
        .optional()
        .map_err(|_| anyhow!("Failed to claim event route {route}"))?;
        let Some(stored) = stored else {
            let row = diesel::sql_query(
                "SELECT EXISTS(SELECT 1 FROM event_outbox_routes
                 WHERE id = $1 AND acknowledged_at IS NULL) AS pending",
            )
            .bind::<SqlUuid, _>(route)
            .get_result::<Pending>(&mut *conn)
            .await
            .map_err(|_| anyhow!("Failed to check event route {route}"))?;
            anyhow::ensure!(!row.pending, "Event route {route} is leased");
            return Ok(());
        };
        stored
    };
    let event = serde_json::from_slice(&stored.publication)
        .map_err(|_| anyhow!("Invalid publication for event route {route}"))?;
    let target = serde_json::from_slice(&stored.target)
        .map_err(|_| anyhow!("Invalid destination for event route {route}"))?;
    // Keep the publication ID stable across attempts; recipients use it to deduplicate side effects.
    let delivery = crate::route(state, &stored.module, stored.id, &event, &target);
    tokio::pin!(delivery);
    let result = loop {
        tokio::select! {
            result = &mut delivery => break result,
            _ = tokio::time::sleep(std::time::Duration::from_secs(15)) => {
                let mut conn = pool.get().await
                    .map_err(|_| anyhow!("Failed to connect to the event outbox"))?;
                let renewed = diesel::sql_query(
                    "UPDATE event_outbox_routes SET lease_until = now() + interval '2 minutes'
                     WHERE id = $1 AND lease_token = $2 AND lease_until > now()",
                )
                .bind::<SqlUuid, _>(route)
                .bind::<SqlUuid, _>(token)
                .execute(&mut *conn)
                .await
                .map_err(|_| anyhow!("Failed to renew event route {route}"))?;
                anyhow::ensure!(renewed == 1, "Event route {route} lease was lost");
            }
        }
    };
    let mut conn = pool
        .get()
        .await
        .map_err(|_| anyhow!("Failed to connect to the event outbox"))?;
    let updated = diesel::sql_query(
        "UPDATE event_outbox_routes
         SET acknowledged_at = CASE WHEN $3 THEN now() END, lease_token = NULL, lease_until = NULL
         WHERE id = $1 AND lease_token = $2 AND lease_until > now()",
    )
    .bind::<SqlUuid, _>(route)
    .bind::<SqlUuid, _>(token)
    .bind::<Bool, _>(result.is_ok())
    .execute(&mut *conn)
    .await
    .map_err(|_| anyhow!("Failed to update event route {route}"))?;
    anyhow::ensure!(updated == 1, "Event route {route} lease was lost");
    result.map_err(|_| anyhow!("Delivery failed for event route {route}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::{Context, ensure};
    use diesel_async::{SimpleAsyncConnection, pooled_connection::AsyncDieselConnectionManager};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use svod_kernel::events::{EventModule, EventRouter};
    use svod_kernel::platform::Platform;
    use svod_kernel::plugin::Plugin;
    use svod_plugin_jobs_pg::JobsPgPlugin;

    #[derive(Default)]
    struct RecordingModule(Mutex<Vec<(String, Uuid, u8)>>);

    #[async_trait::async_trait]
    impl EventModule for RecordingModule {
        fn name(&self) -> &'static str {
            "test"
        }

        async fn targets(&self, _: &AppState, _: &Publication) -> ApiResult<Vec<EventTarget>> {
            Ok(Vec::new())
        }

        async fn deliver(
            &self,
            state: &AppState,
            id: Uuid,
            event: &Publication,
            target: &EventTarget,
        ) -> Result<()> {
            let pool = pool(state)?;
            let _conn = tokio::time::timeout(Duration::from_secs(2), pool.get()).await??;
            let mut attempts = self.0.lock().map_err(|_| anyhow!("poisoned attempts"))?;
            let first = !attempts
                .iter()
                .any(|(handler, _, _)| handler == &target.handler);
            attempts.push((target.handler.clone(), id, event.depth));
            if target.handler == "b" && first {
                anyhow::bail!("delivery failed with payload {}", event.payload);
            }
            Ok(())
        }
    }

    async fn database() -> Result<(AppState, PgPool, Arc<RecordingModule>)> {
        let url = std::env::var("SVOD_TEST_DATABASE_URL")?;
        let pool = PgPool::builder(AsyncDieselConnectionManager::new(url))
            .max_size(1)
            .build()?;
        {
            let mut conn = pool.get().await?;
            conn.batch_execute("SET search_path TO pg_temp").await?;
            for migration in JobsPgPlugin.migrations().iter().chain(MIGRATIONS) {
                conn.batch_execute(&migration.sql.replace("CREATE TABLE ", "CREATE TEMP TABLE "))
                    .await?;
            }
        }
        let mut platform = Platform::new();
        platform.provide(Arc::new(Storage::Postgres(pool.clone())));
        JobsPgPlugin.provide_ports(&mut platform).await?;
        let module = Arc::new(RecordingModule::default());
        let router = Arc::new(crate::router::Router::default());
        router.register(module.clone());
        platform.provide(router);
        Ok((Arc::new(platform), pool, module))
    }

    fn publication() -> Publication {
        Publication {
            source: "auth".into(),
            instance: None,
            topic: "login".into(),
            version: 1,
            payload: serde_json::json!({"subject": "private-test-value"}),
            key: Some("example".into()),
            depth: 0,
        }
    }

    fn target(handler: &str) -> (&'static str, EventTarget) {
        (
            "test",
            EventTarget {
                id: "same-destination".into(),
                instance: None,
                handler: handler.into(),
            },
        )
    }

    #[derive(QueryableByName)]
    struct PendingJob {
        #[diesel(sql_type = Binary)]
        target: Vec<u8>,
        #[diesel(sql_type = Binary)]
        payload: Vec<u8>,
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL (SVOD_TEST_DATABASE_URL)"]
    async fn dedup_reuses_publication_without_replacing_routes() -> Result<()> {
        let (state, pool, module) = database().await?;
        let mut event = publication();
        let (id, new) =
            persist(&state, &event, vec![target("a"), target("b"), target("a")]).await?;
        assert!(new);
        event.depth = 1;
        assert_eq!(
            persist(&state, &event, vec![target("c")]).await?,
            (id, false)
        );

        let jobs: Vec<PendingJob> = diesel::sql_query(
            "SELECT r.target, j.payload FROM event_outbox_routes r
             JOIN jobs j ON j.payload = uuid_send(r.id)
             WHERE r.publication_id = $1 AND j.kind = $2",
        )
        .bind::<SqlUuid, _>(id)
        .bind::<Text, _>(JOB)
        .load(&mut *pool.get().await?)
        .await?;
        assert_eq!(jobs.len(), 2);
        let mut by_handler = std::collections::BTreeMap::new();
        for job in jobs {
            let target: EventTarget = serde_json::from_slice(&job.target)?;
            by_handler.insert(target.handler, job.payload);
        }
        let a = by_handler.remove("a").context("missing route a")?;
        let b = by_handler.remove("b").context("missing route b")?;
        let route_a = Uuid::from_slice(&a)?;
        diesel::sql_query(
            "UPDATE event_outbox_routes SET lease_token = $2, lease_until = now() + interval '1 minute'
             WHERE id = $1",
        )
        .bind::<SqlUuid, _>(route_a)
        .bind::<SqlUuid, _>(Uuid::new_v4())
        .execute(&mut *pool.get().await?)
        .await?;
        ensure!(
            run(&state, a.clone()).await.is_err(),
            "a live lease cannot be stolen"
        );
        diesel::sql_query("UPDATE event_outbox_routes SET lease_until = now() WHERE id = $1")
            .bind::<SqlUuid, _>(route_a)
            .execute(&mut *pool.get().await?)
            .await?;

        run(&state, a.clone()).await?;
        let error = run(&state, b.clone())
            .await
            .err()
            .context("missing failure")?;
        ensure!(!error.to_string().contains("private-test-value"));
        run(&state, a).await?;
        run(&state, b.clone()).await?;
        run(&state, b).await?;
        let attempts = module.0.lock().map_err(|_| anyhow!("poisoned attempts"))?;
        assert_eq!(
            *attempts,
            [
                (String::from("a"), id, 0),
                (String::from("b"), id, 0),
                (String::from("b"), id, 0),
            ]
        );
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL (SVOD_TEST_DATABASE_URL)"]
    async fn enqueue_failure_rolls_back_and_zero_target_keys_are_durable() -> Result<()> {
        let (state, pool, _) = database().await?;
        let mut event = publication();
        pool.get()
            .await?
            .batch_execute("ALTER TABLE jobs ADD CONSTRAINT reject_job CHECK (false)")
            .await?;
        assert!(persist(&state, &event, vec![target("a")]).await.is_err());
        let (id, new) = persist(&state, &event, vec![]).await?;
        assert!(new, "failed enqueue must not commit the publication");
        assert_eq!(persist(&state, &event, vec![]).await?, (id, false));

        event.payload = serde_json::json!({"subject": "different-private-value"});
        let result = persist(&state, &event, vec![]).await;
        assert!(matches!(result, Err(AppError::Conflict(_))));
        event.instance = Some(Uuid::nil());
        let (dynamic, new) = persist(&state, &event, vec![]).await?;
        assert!(new);
        assert_ne!(id, dynamic);
        event.key = None;
        let (unkeyed, _) = persist(&state, &event, vec![]).await?;
        let (another, new) = persist(&state, &event, vec![]).await?;
        assert!(new);
        assert_ne!(unkeyed, another);
        Ok(())
    }
}
