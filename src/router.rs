use std::{
    collections::HashMap,
    sync::{Arc, PoisonError, RwLock},
};

use jsonschema::Validator;
use serde_json::Value;
use svod_kernel::{
    AppState,
    error::{ApiResult, AppError},
    events::{
        Event, EventDefinition, EventModule, EventOrigin, EventRouter, EventTarget, Publication,
    },
};
use uuid::Uuid;

use crate::outbox;

#[derive(Default)]
pub(crate) struct Router {
    sources: RwLock<Vec<EventDefinition>>,
    modules: RwLock<Vec<Arc<dyn EventModule>>>,
    validators: RwLock<HashMap<Value, Arc<Validator>>>,
}

svod_kernel::port!(Router, "EventRoutes");

impl Router {
    fn modules(&self) -> Vec<Arc<dyn EventModule>> {
        self.modules
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn validator(&self, schema: Value) -> ApiResult<Arc<Validator>> {
        if let Some(v) = self
            .validators
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&schema)
        {
            return Ok(v.clone());
        }
        let validator = Arc::new(
            jsonschema::options()
                .should_validate_formats(true)
                .build(&schema)
                .map_err(|_| AppError::Internal("Invalid event schema".into()))?,
        );
        let mut cache = self
            .validators
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        // Installations can be replaced without restarting the server.
        if cache.len() >= 128 {
            cache.clear();
        }
        cache.insert(schema, validator.clone());
        Ok(validator)
    }

    fn validate(
        &self,
        state: &AppState,
        modules: &[Arc<dyn EventModule>],
        event: &Publication,
    ) -> ApiResult<()> {
        if event.source.is_empty()
            || event.source.len() > 128
            || event.topic.is_empty()
            || event.topic.len() > 128
            || event.version == 0
            || event.depth > 8
            || event.key.as_ref().is_some_and(|k| {
                k.trim().is_empty() || k.len() > 256 || k.chars().any(char::is_control)
            })
        {
            return Err(AppError::BadRequest(
                "Invalid event contract, key, or depth".into(),
            ));
        }
        if event.instance.is_none() != event.source.starts_with("svod.") {
            return Err(AppError::Forbidden);
        }
        let sources = self.sources.read().unwrap_or_else(PoisonError::into_inner);
        let mut matches = sources.iter().filter(|d| d.matches(event)).cloned().chain(
            modules
                .iter()
                .filter_map(|m| m.definition(state, event))
                .filter(|d| d.matches(event)),
        );
        let definition = matches.next().ok_or(AppError::Forbidden)?;
        if matches.next().is_some() {
            return Err(AppError::Conflict("Ambiguous event source".into()));
        }
        drop(sources);
        if !self.validator(definition.schema)?.is_valid(&event.payload) {
            return Err(AppError::BadRequest(
                "Data does not match the event schema".into(),
            ));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl EventRouter for Router {
    fn declare(&self, definition: EventDefinition) {
        self.sources
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .push(definition);
    }

    fn register(&self, module: Arc<dyn EventModule>) {
        self.modules
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .push(module);
    }

    fn has_origin(&self, state: &AppState, origin: &EventOrigin) -> bool {
        if origin.instance.is_none() {
            return self
                .sources
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .any(|d| d.matches_origin(origin));
        }
        self.modules
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .any(|module| module.has_origin(state, origin))
    }

    fn definitions(&self, state: &AppState) -> Vec<EventDefinition> {
        let mut all = self
            .sources
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        for module in self.modules() {
            all.extend(module.definitions(state));
        }
        all
    }

    async fn publish(&self, state: &AppState, event: Publication) -> ApiResult<(Uuid, bool)> {
        let modules = self.modules();
        self.validate(state, &modules, &event)?;
        let mut routes = Vec::new();
        for module in modules {
            for target in module.targets(state, &event).await? {
                routes.push((module.name(), target));
            }
        }
        let (id, fresh) = outbox::persist(state, &event, routes).await?;
        if fresh {
            let kind = if event.instance.is_some() {
                "plugin-host.published"
            } else {
                "svod.published"
            };
            let mut signal = Event::broadcast(
                kind,
                Uuid::nil(),
                String::new(),
                String::new(),
                String::new(),
                svod_kernel::datetime::now_str(),
            );
            signal.origin = Some(EventOrigin {
                source: event.source,
                instance: event.instance,
                topic: event.topic,
                version: event.version,
                recipient_uid: None,
                recipient_group: None,
            });
            svod_kernel::events::publish(state, signal);
        }
        Ok((id, fresh))
    }
}

pub(crate) async fn route(
    state: &AppState,
    module: &str,
    id: Uuid,
    event: &Publication,
    target: &EventTarget,
) -> anyhow::Result<()> {
    let router = state.require::<Router>();
    let modules = router.modules();
    let mut matching = modules.iter().filter(|m| m.name() == module);
    let recipient = matching
        .next()
        .ok_or_else(|| anyhow::anyhow!("event subscriber unavailable"))?;
    anyhow::ensure!(matching.next().is_none(), "ambiguous event subscriber");
    recipient.deliver(state, id, event, target).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use svod_kernel::platform::Platform;

    #[test]
    fn validates_contract_identity_key_payload_and_chain_depth() -> anyhow::Result<()> {
        let state = Arc::new(Platform::new());
        let router = Router::default();
        let event = Publication {
            source: "svod.test".into(),
            instance: None,
            topic: "test.created".into(),
            version: 1,
            key: Some("first".into()),
            depth: 8,
            payload: json!({"value":5}),
        };
        let definition = EventDefinition {
            source: event.source.clone(),
            instance: None,
            topic: event.topic.clone(),
            version: 1,
            schema: json!({"type":"object","properties":{"value":{"type":"integer"}},"required":["value"]}),
        };
        router.declare(definition.clone());
        router.validate(&state, &[], &event)?;
        for invalid in [
            Publication {
                depth: 9,
                ..event.clone()
            },
            Publication {
                version: 2,
                ..event.clone()
            },
            Publication {
                key: Some("a".repeat(257)),
                ..event.clone()
            },
            Publication {
                payload: json!({"value":false}),
                ..event.clone()
            },
            Publication {
                instance: Some(Uuid::new_v4()),
                ..event.clone()
            },
        ] {
            assert!(router.validate(&state, &[], &invalid).is_err());
        }
        router.declare(definition);
        assert!(matches!(
            router.validate(&state, &[], &event),
            Err(AppError::Conflict(_))
        ));
        Ok(())
    }
}
