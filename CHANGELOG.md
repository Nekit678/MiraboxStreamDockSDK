# Changelog

All notable changes to this project are documented in this file. The project
uses [Semantic Versioning](https://semver.org/); releases before `1.0.0` may
change public APIs between minor versions.

## [Unreleased]

## [0.5.0] - 2026-12-26

### Added

- Build an application with `create_stream_dock_application()` and the stable
  `mirabox_sdk.runtime` API. Share the sender, global settings, session readiness
  and cooperative stop signal through `ApplicationContext`.
- Register plugin-wide callbacks with `Plugin`, including `on_ready()`,
  `on_stop()`, broadcast handlers and `on_unhandled_event()`. Manage synchronous
  services in startup order with reverse cleanup.
- Bind a typed settings codec per action registration. Persist settings with
  `set_settings_async()` or the global `update_async()`, `set_async()` and
  `set_typed_async()` methods. Futures complete after local commit or rollback.
- Set absolute monotonic deadlines on action helpers and sender methods.
  `CommandFuture` adds completion callbacks and pre-send cancellation.
  All action command helpers now have async variants.
- Inspect immutable queue and handler metrics, active callbacks, slow handler
  logs, barrier waits, structured `SdkDiagnostic` errors and `ShutdownOutcome`.
- Generate a plugin with `mirabox-sdk init-plugin`. Check a bundle and its
  registry offline with `mirabox-sdk validate-plugin` or `validate_plugin()`.
  Generated projects include managed logs, observers, replay tests and a
  Windows build specification.
- Test plugins with `mirabox_sdk.testing.StreamDockHarness` and
  `FakeStreamDockSender`. Explore the Heartbeat service and Batched Settings
  examples alongside Counter.
- Check installed-wheel typing, Windows bundles, scheduler performance and
  mixed load in CI. Record command latency, settings copies and memory use.

### Changed

- The typed runtime uses a bounded keyed-serial scheduler with four workers
  and 64 pending items by default. Per-context ordering and exclusive barriers
  remain in effect. Sequential scheduling is available explicitly.
- Incoming and outgoing frames default to 8 MiB. Raw and typed queues and the
  scheduler's pending work have separate byte budgets, normally 16 MiB.
  JSON validation accepts at most 64 nested containers.
- Public JSON snapshots own their nested containers. Mutations can defer
  validation until the next validated copy or encoding. Global settings
  readers can access the last committed snapshot during a write.
- The Property Inspector snapshots accepted messages and tracks queue and
  socket buffer usage. Deferred failures emit `sendError`. Accepted settings
  remain optimistic until refreshed by the host.
- The English and Russian quick starts link to separate API references and
  migration guides. Tutorials use finite deadlines and observe async failures.

### Fixed

- Isolate codecs across UUIDs and registries. Check settings and dependency
  compatibility in typed consumers and resolve recursive JSON annotations.
- Allow explicit `FunctionalJsonCodec[T](...)` construction on Python 3.12.2.
- Preserve command failures and timeout causes. Release queue capacity on
  cancellation or expiry and interrupt expired socket writes without retry.
  Close the socket handle to release blocked Windows senders.
- Preserve the peer's close code and reason when websocket-client delivers
  a WebSocket close frame through its error callback. Avoid reporting a
  duplicate transport error for that frame.
- Write logs from packaged examples and generated executables to a file
  even when the host redirects stderr and closes its pipe during shutdown.
- Prevent a failing completion observer on a worker from stranding later
  commands. Release the writer lock before invoking shutdown observers.
- Supervise worker failures, retain primary and cleanup errors, and share
  the shutdown budget across the runtime, transport and services. Defer
  resource release while callbacks remain active.
- Keep independent contexts moving during a hot-context burst and account
  for retained bytes during scheduler admission.
- Restore protocol traces with payloads hidden by default. Omit exception
  text from lifecycle and completion logs. Report excessive JSON depth and
  out-of-range registration numbers through the launch error contract.
- Ignore stale Property Inspector socket events after reconnect. Reject invalid
  settings updates without losing the previous snapshot.
- Check directory symlinks during bundle validation. Refuse to copy the
  browser client through a file symlink, including with `--force`.
- Include the workflow fixtures required by the source tests and exclude
  internal audit documents. Run Heartbeat tests during release verification
  and build Counter in Windows CI.

### Removed

- Remove `StreamDockPlugin`, `WebSocketStreamDockConnection`, `StreamDockConnection`,
  `StreamDockListener`, `LifecycleService`, `ActionStore`, `GlobalSettingsStore`,
  `EVENT_REGISTRY`, `EventDescriptor`, `EventScope`, `InboundQueueMetrics` and
  `OutboundQueueMetrics` from the package exports.
- Remove the `connection`, `inbound`, `outbound`, `plugin`, `stores` and
  `experimental` modules, the Counter experimental switch and the private
  `_next` namespace.

### Deprecated

- Use `action_dependencies_factory=lambda ctx: factory(ctx.stream_dock)`
  instead of `legacy_action_dependencies_factory` for sender-only factories.
- Replace `RuntimeDispatcherConfig.callback_timeout` with
  `callback_drain_timeout`. This timeout bounds shutdown drain only.

### Breaking Changes

- Replace the old connection and plugin composition with the application
  factory. The registry needs a dependency factory accepting the context.
  Custom senders must accept the keyword-only `deadline` argument.
- Read global settings through `snapshot()` and persist through the shared
  facade. Concurrent async writes can raise a settings busy error.
- Pre-start sends and blocking operations inside completion callbacks now
  fail immediately. A deadline expiring during a socket write can terminate
  the session. A successful send does not confirm host persistence.
- The Property Inspector throws before initialization and after close.
  A return value of `false` means the connecting queue accepted the message.
  Refresh the JavaScript client and check buffer limits before deploying.

### Migration Notes

Follow the [English migration guide](docs/MIGRATION_0.5.0.md) or
[руководство на русском](docs/MIGRATION_0.5.0.ru.md) for before/after code,
API replacements, typed registration, services and harness replay.

## [0.4.0] - 2026-07-28

### Added

- Add a private experimental Stream Dock boundary with API-independent
  WebSocket transport, strict protocol codecs, bounded raw and typed queues,
  per-command completion, session events, graceful shutdown, and aggregate
  metrics.
- Add the opt-in `mirabox_sdk.experimental` runtime adapter and Counter example
  switch while retaining `WebSocketStreamDockConnection` as the default.
- Add `StreamDockPlugin.update_global_settings()` for atomic, rollback-safe
  updates and persistence of global settings.
- Add reusable `ValidatedJsonObject`, `OwnedJsonPayload`, and
  `ValidatedWireMessage` ownership and command-boundary types.
- Add `StreamDockPlugin.on_unhandled_event()` so forward-compatible
  `UnknownStreamDockEvent` envelopes reach application code.
- Add a bounded asynchronous inbound event queue with configurable overflow,
  metrics, graceful draining, per-context ordering, and optional dial-rotation
  coalescing.
- Add a bounded outbound command bus with one serialization and WebSocket
  writer thread, FIFO ordering, explicit overflow and shutdown errors, metrics,
  graceful draining, and optional state-command coalescing.
- Add a bounded managed logging queue with configurable overflow, a process-wide
  dropped-record counter, and priority admission and delivery for ERROR records.
- Add `send_async()`, `CommandFuture`, and non-blocking action helpers for
  image, title, and state display updates.
- Add `ActionStore` and `GlobalSettingsStore` as the dedicated owners of
  runtime action routing and global-settings state.

### Changed

- Emit per-message protocol metadata only at DEBUG while retaining connection
  lifecycle and operational records at INFO.
- Move outbound validation behind `StreamDockCommand.to_validated_wire()`, so
  the WebSocket transport no longer depends on a private command marker.
- Drive known-event parsing, routing scope, callbacks, and special runtime
  handling from one validated, read-only `EVENT_REGISTRY`.
- Move plugin callbacks out of the `websocket-client` reader thread.
- Replace the single inbound callback worker with a configurable keyed-serial
  pool: action contexts can progress concurrently, while lifecycle, broadcast,
  and unknown events retain global ordering through exclusive barriers.
- Route every outbound command through the connection-owned writer while
  preserving synchronous serialization and transport error reporting.
- Route SDK records through one managed logging queue so destination stream and
  rotating-file I/O does not run on protocol or application worker threads.
- Formalize the supported lifecycle, callback, command, COW-view, concurrent
  send, and shutdown thread contract.
- Bound inbound shutdown to five seconds by default while retaining `None` as
  an explicit opt-in to an unbounded callback drain.

### Fixed

- Fail fast with `OutboundCommandBusNotReadyError` when commands or synchronous
  global-settings setters are called before the outbound writer starts.
- Prevent inbound overflow from discarding lifecycle, settings, broadcast,
  unknown, and other stateful events; only explicitly coalescable rotations are
  eligible for dropping, while a full lossless queue applies bounded
  backpressure.
- Isolate action settings from both caller-owned values and outbound command
  payloads after a successful settings update.
- Validate and isolate mutations of runtime global settings before committing
  them, so failed updates leave the public view and replay state unchanged.
- Record callback shutdown timeouts separately and log the active event name
  and context when a callback prevents the inbound dispatcher from draining.

### Performance

- Validate and clone retained event and codec JSON in one traversal, avoid
  copying unused fields from known event envelopes, and serialize owned action,
  global-settings, and Property Inspector payloads without a separate recursive
  pre-validation pass.
- Reuse the owned action-settings snapshot for isolated local state after
  `Action.set_settings()` instead of decoding from another deep copy.
- Share one prepared global-settings snapshot across action broadcasts, keep
  dictionary changes in sparse overlays, and materialize lists only for
  structural mutations, avoiding per-action copies of wide roots.
- Batch consecutive runtime global-settings mutations and rebuild their replay
  snapshot only once when it is next needed.
- Reuse serialized WebSocket frames for outbound DEBUG payload logging instead
  of encoding the same command twice.

## [0.3.1] - 2026-07-19

### Documentation

- Add comprehensive IDE docstrings for the public Python API, covering
  parameters, return values, exceptions, lifecycle behavior, and side effects.
- Add JSDoc for the Property Inspector browser client and keep the bundled
  example copy synchronized.

## [0.3.0] - 2026-07-19

### Added

- Add an explicit `include_payload=True` logging option for temporary full
  protocol diagnostics while keeping payloads redacted by default.

## [0.2.0] - 2026-07-19

### Added

- Keep SDK logging disabled by default and add `configure_logging()` for
  isolated console or rotating UTF-8 file diagnostics, repeatable level
  changes, and explicit suppression.

### Documentation

- Distinguish the declared minimum Stream Dock version `2.10.179.426` from the
  manually verified runtime version `3.10.203.0701`.

## [0.1.2] - 2026-07-19

### Fixed

- Reject non-finite numbers and other non-JSON values at the WebSocket boundary.
- Preserve action and global settings state when encoding or sending an update
  fails.
- Replay the latest global settings to actions created later, including settings
  set before the first response, and isolate action callbacks with defensive
  copies.

### Security

- Redact all protocol payloads from INFO and DEBUG logs while retaining routing
  metadata useful for diagnostics.

## [0.1.1] - 2026-07-19

### Added

- Added comprehensive English and Russian guides, project artwork, and the
  project's extraction history and development status.
- Added a protocol map linking the SDK surface to the official MiraBox Stream
  Dock documentation, templates, events, commands, manifest, and Property
  Inspector API.
- Added contributor and release guides, issue forms, and a pull request
  checklist.

### Changed

- Added Python 3.14 to package metadata and the Linux/Windows CI matrix.
- Updated GitHub Actions to their current major releases and added package
  metadata and README rendering validation with Twine.

## [0.1.0] - 2026-07-19

- Added typed models for Stream Dock registration, events, and commands.
- Added strict JSON parsing with diagnostic field paths.
- Added typed codecs for settings and Property Inspector messages.
- Added the reusable action registry and plugin runtime.
- Added the WebSocket transport and common CLI lifecycle runner.
- Added the shared Property Inspector JavaScript client.

[Unreleased]: https://github.com/Nekit678/MiraboxStreamDockSDK/compare/v0.5.0...HEAD
[0.5.0]: https://github.com/Nekit678/MiraboxStreamDockSDK/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/Nekit678/MiraboxStreamDockSDK/compare/v0.3.1...v0.4.0
[0.3.1]: https://github.com/Nekit678/MiraboxStreamDockSDK/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/Nekit678/MiraboxStreamDockSDK/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/Nekit678/MiraboxStreamDockSDK/compare/v0.1.2...v0.2.0
[0.1.2]: https://github.com/Nekit678/MiraboxStreamDockSDK/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/Nekit678/MiraboxStreamDockSDK/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/Nekit678/MiraboxStreamDockSDK/releases/tag/v0.1.0
