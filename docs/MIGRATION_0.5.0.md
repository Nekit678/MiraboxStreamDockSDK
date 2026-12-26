# Migrating a plugin from 0.4.0 to 0.5.0

[Русский](MIGRATION_0.5.0.ru.md) · [Quick start](../README.md#quick-start) · [Reference](REFERENCE.md)

Keep the manifest UUIDs, wire event names and saved JSON schema. Back up
settings before testing, especially if you change your own codec. Python 3.11+
and `websocket-client>=1.8,<2` remain supported. In a new environment, run
`python -m pip install mirabox-stream-dock-sdk==0.5.0`. Pin the same version
in your plugin's dependencies.

## Replace the composition root

Both examples expose the same key. Run each with the matching SDK. Stream Dock
supplies the arguments. Imports and factory construction do not start a session.

### Before · 0.4.0

```python
from dataclasses import dataclass

from mirabox_sdk import (
    Action, ActionRegistry, JsonObject, KeyDownEvent, PluginLaunchArguments,
    StreamDockPlugin, StreamDockSender, WebSocketStreamDockConnection, run_plugin_cli,
)


@dataclass(frozen=True)
class Dependencies:
    stream_dock: StreamDockSender


registry = ActionRegistry[Dependencies]()


@registry.register("com.example.counter.increment")
class Counter(Action[JsonObject, Dependencies]):
    def on_key_down(self, event: KeyDownEvent) -> None:
        self.set_settings({**self.settings, "pressed": True})


def build(args: PluginLaunchArguments) -> StreamDockPlugin[Dependencies]:
    connection = WebSocketStreamDockConnection(args.port)
    return StreamDockPlugin(
        args, stream_dock=connection, action_registry=registry,
        action_dependencies=Dependencies(connection),
    )


if __name__ == "__main__":
    raise SystemExit(run_plugin_cli(build))
```

### After · 0.5.0

```python
from time import monotonic

from mirabox_sdk import (
    Action, ActionRegistry, ApplicationContext, JsonObject, KeyDownEvent,
    PluginLaunchArguments, StreamDockApplication, create_stream_dock_application,
    run_plugin_cli,
)

registry = ActionRegistry[ApplicationContext]()


@registry.register("com.example.counter.increment")
class Counter(Action[JsonObject, ApplicationContext]):
    def on_key_down(self, event: KeyDownEvent) -> None:
        self.set_settings(
            {**self.settings, "pressed": True}, deadline=monotonic() + 1.0
        )


def build(args: PluginLaunchArguments) -> StreamDockApplication:
    return create_stream_dock_application(
        args, action_factory=registry, action_dependencies_factory=lambda ctx: ctx,
    )


if __name__ == "__main__":
    raise SystemExit(run_plugin_cli(build))
```

The registry still returns the decorated class. Keep registration imports in
the bootstrap so the validator sees every UUID. Use `ApplicationContext` directly
or retain your dataclass and pass
`action_dependencies_factory=lambda ctx: Dependencies(ctx.stream_dock)`.
The factory receives the same context as other factories. Omitting it with
an ordinary registry raises `TypeError`. A sender-only factory passed under
`legacy_action_dependencies_factory` is deprecated.

## API replacements

| Old API | New API | Effect | Migration |
|---|---|---|---|
| `StreamDockPlugin`, `WebSocketStreamDockConnection` | `create_stream_dock_application`, `StreamDockApplication` | The runtime owns the connection | Pass launch arguments, registry and dependency factory |
| `StreamDockConnection`, `StreamDockListener` | `ctx.stream_dock`, `Plugin`, `Action` | No public listener injection | Send through the context and override callbacks |
| `ActionStore`, `plugin.actions` | Runtime-owned actions | No mutable action index | Store per-key state on the action and use the harness for tests |
| `GlobalSettingsStore`, `plugin.global_settings` dictionary | `GlobalSettings` | A snapshot is independent | Use `snapshot()`, `update()`, `set()` or `set_typed()` |
| `LifecycleService` | `ApplicationService` | Same synchronous `start/stop` shape | Use `services=` or `service_factories=` |
| `EVENT_REGISTRY`, `EventDescriptor`, `EventScope` | `parse_stream_dock_event`, callbacks | Routing metadata is private | Override `Plugin.on_unhandled_event` for unknown events |
| `InboundQueueMetrics`, `OutboundQueueMetrics` | `InboundEventQueueMetrics`, `OutboundCommandQueueMetrics` | Metrics are split by stage | Inspect `app.metrics().boundary.inbound_events` and `.outbound_commands` |
| `connection`, `inbound`, `outbound`, `plugin`, `stores`, `experimental`, `_next` modules | `mirabox_sdk`, `mirabox_sdk.runtime`, `mirabox_sdk.testing` | Old direct imports fail | Import `CommandFuture`, errors and `InboundOverflowPolicy` from the package. Remove the Counter experimental switch |

## Preserve settings and command ordering

- For `Action[JsonObject, ...]`, `set_settings` still replaces the whole object.
  Copy modified nested fields explicitly. `get_settings()` returns `None` and
  requests a later `on_did_receive_settings`. For typed actions, move
  `settings_codec = codec` from the class to
  `@registry.register(uuid, settings_codec=codec)`. Use `registry.create`
  to exercise that binding. Direct construction retains the original codec.
  Check `isinstance` instead of exact class identity. See the
  [typed test](REFERENCE.md#testing-typed-actions).
- Replace `plugin.update_global_settings(edit)` with
  `app.global_settings.update(edit, deadline=monotonic() + 1)`.
  Change the isolated draft in `edit`. Replace reads of
  `plugin.global_settings` with `app.global_settings.snapshot()`.
  The initial request is automatic. To refresh explicitly, send
  `GetGlobalSettingsCommand(args.plugin_uuid)` via the context sender with a
  deadline. Wait for the event before using host values. Session readiness
  means the registration and request were sent.
- Sync helpers return after transport send. Host persistence remains unconfirmed.
  Pass absolute monotonic deadlines, including to custom senders whose
  `send` and `send_async` must accept keyword-only `deadline=None`.
  A rejected submission raises immediately. An accepted async operation
  returns a `CommandFuture`. Inspect `exception(timeout=0)` in a short
  completion callback. Blocking there raises `OutboundCommandReentrancyError`.
  Use `cancel()` before transmission. A wait timeout leaves the operation
  pending. An in-flight deadline can terminate the session.
- A settings write commits after a successful send. Failure leaves the previous
  snapshot intact. Overlapping async writes can raise `ActionSettingsBusyError`
  or `GlobalSettingsBusyError`. Keep pending changes in your own queue or
  [batch them](../examples/batched_settings/README.md). Validate JSON before
  submission. Public container mutations can defer validation until copying.
  The maximum depth is 64 containers.

## Events, services and shutdown

Callbacks remain serial per context. Different keys can overlap on four
workers. Lifecycle, broadcast and unknown events are exclusive barriers.
Protect shared state. For sequential dispatch set `runtime_config` to
`RuntimeDispatcherConfig(scheduler_kind=RuntimeSchedulerKind.SEQUENTIAL, worker_count=1)`.
Use `plugin_factory=` for a `Plugin` subclass. It sees broadcasts before
actions. Start session work in `on_ready()` and release it in `on_stop()`.

Pass an existing service via `services=(service,)` or use
`service_factories=(HeartbeatService,)` for a constructor accepting the context.
Start a worker and return promptly from `start()`. Sending there raises
`OutboundCommandBusNotReadyError`. In the worker check
`ctx.session_readiness.wait(timeout=...)` and `ctx.stop_signal.requested`.
Roll back partial startup locally. Stop and join workers in `stop()`.
See [Heartbeat](../examples/background_service/README.md).

Run the app once. Use `app.stop()` instead of closing a socket. The CLI
requests cleanup even after errors. Services stop in reverse start order after
callbacks and plugin cleanup. A shared shutdown deadline can defer cleanup.
Inspect `app.shutdown_outcome` and the CLI exit code. Construct a fresh app
for another session.

## Replay before packaging

Append this function to the new module. Call it with validated launch arguments.
It exercises registration, dispatch, preservation of a second setting and
shutdown. Replace connection mocks with `FakeStreamDockSender` for isolated
action tests and use the harness for application tests.

```python
from mirabox_sdk.testing import StreamDockHarness


def check_plugin(args: PluginLaunchArguments) -> None:
    with StreamDockHarness(
        args, action_factory=registry, action_dependencies_factory=lambda ctx: ctx,
    ) as host:
        host.assert_registration()
        key: JsonObject = {
            "action": "com.example.counter.increment", "context": "b", "device": "d"
        }
        data: JsonObject = {
            "coordinates": {"column": 0, "row": 0},
            "isInMultiAction": False, "settings": {"step": 2},
        }
        host.send_event("willAppear", **key, payload={**data, "controller": "Keypad"})
        host.send_event("keyDown", **key, payload=data)
        host.wait_for_events(2)
        host.assert_command("setSettings", context="b", payload={"step": 2, "pressed": True})
```

Refresh the bundled JavaScript with `mirabox-sdk copy-property-inspector PATH --force`
after saving any local edits. Send after `connected`. A return of `false` means
queued. Calls before initialization or after close throw. Handle `sendError`
and refresh optimistic settings with `getSettings()`. Rebuild on Windows and
[validate the assembled bundle](../examples/counter_plugin/README.md#validate-before-installing)
with its trusted bootstrap registry before installing it.
