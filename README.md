# svod-plugin-eventbus

Register `JobsPgPlugin`, then `EventBusPlugin::with_channel("product:events")`. Choose a separate channel for each application. The bus requires PostgreSQL and always creates an Outbox. To publish from a static module, declare a `SystemTopic` with a source name of `svod.*`, call `declare` with a JSON Schema in `Plugin::wire`, then call `emit` with an idempotency key and data. To subscribe, register an `EventModule` via `bus.router().register(...)`.

`EventModule::targets` determines recipients when an event is received. Recheck access in `deliver`. A successful return acknowledges only the current recipient. In one transaction, the bus records the publication, its recipients, and Jobs PG tasks. If processing succeeds but acknowledgment fails, redelivery with the same UUID is possible. Delivery is unordered. A failure for one subscriber does not repeat calls already acknowledged for others. Repeated requests with the same key and data do not recalculate recipients.

Event bodies and routes remain in PostgreSQL. Only separate public signals go to Redis and SSE via `publish` and `subscribe`.

Implementation behind the platform port. Kernel compatibility is declared in the manifest
(`PluginManifest`) and checked at startup, not in production.

Place this crate next to `svod-kernel` in `svod/`. All modules must use the same copy of the kernel.

## License

Licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

Applications built on SVOD may optionally include the attribution **Powered by SVOD**.
