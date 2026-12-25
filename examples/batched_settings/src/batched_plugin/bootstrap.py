"""Two independent actions share the same batching policy."""

from __future__ import annotations

from dataclasses import dataclass

from mirabox_sdk import (
    Action,
    ActionRegistry,
    ApplicationContext,
    CommandFuture,
    DialDownEvent,
    DialRotateEvent,
    DidReceiveGlobalSettingsEvent,
    DidReceiveSettingsEvent,
    JsonObject,
    KeyDownEvent,
    Plugin,
    PluginLaunchArguments,
    StreamDockApplication,
    StreamDockSender,
    WillAppearEvent,
    WillDisappearEvent,
    create_stream_dock_application,
)

from .counter import BatchedCounter, count

PLUGIN_UUID = "com.example.batched"
LOCAL_UUID = f"{PLUGIN_UUID}.local"
SHARED_UUID = f"{PLUGIN_UUID}.shared"


@dataclass(frozen=True, slots=True)
class Dependencies:
    app: ApplicationContext
    shared: BatchedCounter

    @property
    def stream_dock(self) -> StreamDockSender:
        return self.app.stream_dock


class CounterPlugin(Plugin):
    def build_dependencies(self, app: ApplicationContext) -> Dependencies:
        settings = app.global_settings

        def read() -> int | None:
            return count(settings.snapshot()) if settings.loaded else None

        def submit(delta: int, deadline: float) -> CommandFuture | None:
            if not settings.loaded:
                return None

            def increment(draft: JsonObject) -> None:
                draft["count"] = count(draft) + delta

            return settings.update_async(increment, deadline=deadline)

        self.shared = BatchedCounter(app, read, submit)
        return Dependencies(app, self.shared)

    def on_did_receive_global_settings(self, event: DidReceiveGlobalSettingsEvent) -> None:
        self.shared.refresh()

    def on_stop(self) -> None:
        self.shared.close()


ACTION_REGISTRY = ActionRegistry[Dependencies]()


class CounterAction(Action[JsonObject, Dependencies]):
    def on_will_appear(self, event: WillAppearEvent) -> None:
        if self.action == SHARED_UUID:
            self.counter = self.dependencies.shared
        else:
            self.counter = BatchedCounter(
                self.dependencies.app, lambda: count(self.settings), self._submit_local
            )
        self.counter.attach(self.context)

    def _submit_local(self, delta: int, deadline: float) -> CommandFuture:
        # Only the counter reads this snapshot. Never edit Action.settings in place.
        settings = self.settings
        return self.set_settings_async(
            {**settings, "count": count(settings) + delta}, deadline=deadline
        )

    def update_settings_from_wire(self, settings: JsonObject) -> None:
        if self.action == LOCAL_UUID:
            # The SDK serializes accepted writes. Also protect the gap between
            # reading the previous settings and submitting the next batch.
            with self.counter.lock:
                super().update_settings_from_wire(settings)
        else:
            super().update_settings_from_wire(settings)

    def on_did_receive_settings(self, event: DidReceiveSettingsEvent) -> None:
        if self.action == LOCAL_UUID:
            self.counter.refresh()

    def on_key_down(self, event: KeyDownEvent) -> None:
        self.counter.add(1)

    def on_dial_down(self, event: DialDownEvent) -> None:
        self.counter.add(1)

    def on_dial_rotate(self, event: DialRotateEvent) -> None:
        self.counter.add(event.ticks)

    def on_will_disappear(self, event: WillDisappearEvent | None = None) -> None:
        if self.action == LOCAL_UUID:
            self.counter.close()
        else:
            self.counter.detach(self.context)


ACTION_REGISTRY.register(LOCAL_UUID)(CounterAction)
ACTION_REGISTRY.register(SHARED_UUID)(CounterAction)


def build_application(arguments: PluginLaunchArguments) -> StreamDockApplication:
    plugin = CounterPlugin()
    return create_stream_dock_application(
        arguments,
        action_factory=ACTION_REGISTRY,
        action_dependencies_factory=plugin.build_dependencies,
        plugin=plugin,
    )
