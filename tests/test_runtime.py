"""Tests for the reusable action and plugin runtime in the MiraBox SDK."""

from __future__ import annotations

import json
import unittest
from dataclasses import dataclass, replace
from threading import Event, Thread
from time import monotonic
from unittest.mock import Mock, call, patch

from mirabox_sdk import (
    JSON_OBJECT_CODEC,
    Action,
    ActionRegistry,
    ActionSettingsBusyError,
    CommandFuture,
    Controller,
    Coordinates,
    DidReceiveGlobalSettingsEvent,
    FunctionalJsonCodec,
    InvalidPluginLaunchArgumentsError,
    JsonCodecDecodeError,
    JsonCodecEncodeError,
    JsonObject,
    KeyDownEvent,
    OutboundCommandCancelledError,
    OutboundCommandDeadlineExceededError,
    OutboundCommandReentrancyError,
    OutboundQueueFullError,
    PluginLaunchArguments,
    RegistrationApplicationInfo,
    RegistrationColors,
    RegistrationInfo,
    RegistrationPluginInfo,
    SetImageCommand,
    SetStateCommand,
    SetTitleCommand,
    ShutdownFailure,
    ShutdownOutcome,
    StreamDockSender,
    SystemDidWakeUpEvent,
    WillAppearEvent,
    parse_plugin_cli_arguments,
    run_plugin_cli,
)
from mirabox_sdk._internal.messaging.outbound import OutboundCommandQueue
from mirabox_sdk.json_types import (
    _clone_json_object_source,
    _copy_on_write_json_object,
    _prepare_copy_on_write_json_object,
    clone_json_object,
)
from mirabox_sdk.testing import FakeStreamDockSender

ACTION_UUID = "com.example.counter"
REGISTRATION_INFO_JSON = (
    '{"application":{"language":"en","platform":"windows",'
    '"platformVersion":"11","version":"2.10"},"colors":{},'
    '"devicePixelRatio":1,"devices":[],"plugin":'
    '{"uuid":"plugin-uuid","version":"0.1.0"}}'
)


@dataclass(frozen=True, slots=True)
class ExampleDependencies:
    stream_dock: StreamDockSender


class RecordingAction(Action[JsonObject, ExampleDependencies]):
    def __init__(
        self,
        action: str,
        context: str,
        settings: JsonObject,
        dependencies: ExampleDependencies,
    ) -> None:
        super().__init__(action, context, settings, dependencies)
        self.received_events: list[object | None] = []

    def on_will_appear(self, event: WillAppearEvent) -> None:
        self.received_events.append(event)

    def on_key_down(self, event: KeyDownEvent) -> None:
        self.received_events.append(event)

    def on_did_receive_global_settings(self, event: DidReceiveGlobalSettingsEvent) -> None:
        self.received_events.append(event)

    def on_system_did_wake_up(self, event: SystemDidWakeUpEvent) -> None:
        self.received_events.append(event)

    def on_will_disappear(self, event=None) -> None:
        self.received_events.append(event)


def launch_arguments() -> PluginLaunchArguments:
    return PluginLaunchArguments(
        port=12345,
        plugin_uuid="plugin-uuid",
        register_event="registerPlugin",
        info=RegistrationInfo(
            application=RegistrationApplicationInfo(
                language="en",
                platform="windows",
                platform_version="11",
                version="2.10",
            ),
            colors=RegistrationColors(),
            device_pixel_ratio=1.0,
            devices=(),
            plugin=RegistrationPluginInfo(uuid="plugin-uuid", version="0.1.0"),
        ),
    )


def will_appear_event(*, context: str = "button") -> WillAppearEvent:
    return WillAppearEvent(
        action=ACTION_UUID,
        context=context,
        device="device-uuid",
        settings={"count": 1},
        coordinates=Coordinates(0, 0),
        controller=Controller.KEYPAD,
        is_in_multi_action=False,
    )


class CopyOnWriteJsonTests(unittest.TestCase):
    def test_keeps_wide_containers_lazy_during_selective_access(self) -> None:
        settings: JsonObject = {
            **{f"key-{index}": index for index in range(10_000)},
            "items": list(range(10_000)),
        }
        source = _prepare_copy_on_write_json_object(settings)
        view = _copy_on_write_json_object(source)
        root_storage_size = dict.__sizeof__(view)

        self.assertEqual(view["key-5000"], 5000)
        items = view["items"]
        assert isinstance(items, list)
        source_items = settings["items"]
        assert isinstance(source_items, list)
        list_storage_size = list.__sizeof__(items)
        self.assertEqual(items[5000], 5000)
        items[5000] = -1

        self.assertEqual(dict.__sizeof__(view), root_storage_size)
        self.assertLess(root_storage_size, dict.__sizeof__(settings))
        self.assertEqual(list.__sizeof__(items), list_storage_size)
        self.assertLess(list_storage_size, list.__sizeof__(source_items))
        self.assertEqual(items[5000], -1)
        self.assertEqual(source_items[5000], 5000)

    def test_serializes_lazy_empty_and_mutated_containers(self) -> None:
        settings: JsonObject = {
            "empty_object": {},
            "empty_list": [],
            "profile": {"levels": [1, 2]},
        }
        view = _copy_on_write_json_object(_prepare_copy_on_write_json_object(settings))
        profile = view["profile"]
        assert isinstance(profile, dict)
        levels = profile["levels"]
        assert isinstance(levels, list)
        levels.append(3)
        del view["empty_object"]
        view["empty_object"] = {"enabled": True}

        expected: JsonObject = {
            "empty_list": [],
            "profile": {"levels": [1, 2, 3]},
            "empty_object": {"enabled": True},
        }
        self.assertEqual(json.loads(json.dumps(view)), expected)
        self.assertEqual(view, expected)
        self.assertEqual(
            settings,
            {
                "empty_object": {},
                "empty_list": [],
                "profile": {"levels": [1, 2]},
            },
        )

    def test_keeps_scalar_mapping_views_dynamic_after_mutation(self) -> None:
        view = _copy_on_write_json_object(_prepare_copy_on_write_json_object({"enabled": True}))
        items = view.items()
        values = view.values()

        view["enabled"] = False
        view["count"] = 1

        self.assertEqual(list(items), [("enabled", False), ("count", 1)])
        self.assertEqual(list(values), [False, 1])


class ActionTests(unittest.TestCase):
    def test_command_helpers_expire_without_retaining_queued_work(self) -> None:
        queue = OutboundCommandQueue(16)
        self.addCleanup(lambda: queue.shutdown(timeout=0))
        action = RecordingAction(ACTION_UUID, "button", {}, ExampleDependencies(queue))
        helpers = (
            (action.set_state, (1,)),
            (action.set_title, ("Title",)),
            (action.set_image, ("image",)),
            (action.show_ok, ()),
            (action.show_alert, ()),
            (action.get_settings, ()),
            (action.open_url, ("https://example.com",)),
            (action.log_message, ("message",)),
            (action.send_to_property_inspector, ({"event": "reset"},)),
            (action.send_typed_to_property_inspector, ({"event": "reset"}, JSON_OBJECT_CODEC)),
        )
        for helper, args in helpers:
            with self.subTest(helper=helper.__name__):
                with self.assertRaises(OutboundCommandDeadlineExceededError):
                    helper(*args, deadline=monotonic() - 1)
        self.assertEqual(queue.metrics().current_depth, 0)

    def test_async_helpers_preserve_fifo_and_report_eventual_failures(self) -> None:
        queue = OutboundCommandQueue(16)
        self.addCleanup(lambda: queue.shutdown(timeout=0))
        action = RecordingAction(ACTION_UUID, "button", {}, ExampleDependencies(queue))
        futures = (
            action.set_title_async("Title"),
            action.show_ok_async(),
            action.show_alert_async(),
            action.get_settings_async(),
            action.open_url_async("https://example.com"),
            action.log_message_async("message"),
            action.send_to_property_inspector_async({"event": "reset"}),
            action.send_typed_to_property_inspector_async({"event": "reset"}, JSON_OBJECT_CODEC),
        )
        observed = []
        for future in futures:
            self.assertFalse(future.done())
            future.add_done_callback(lambda result: observed.append(result.exception(timeout=0)))
        expected = (
            "setTitle",
            "showOk",
            "showAlert",
            "getSettings",
            "openUrl",
            "logMessage",
            "sendToPropertyInspector",
            "sendToPropertyInspector",
        )
        error = RuntimeError("transport failed")
        for index, event_name in enumerate(expected):
            envelope = queue.receive(timeout=0)
            self.assertEqual(envelope.command.to_wire()["event"], event_name)
            envelope.completion._finish(error=error if index == 1 else None)
        self.assertEqual(observed, [None, error, None, None, None, None, None, None])
        with self.assertRaisesRegex(RuntimeError, "transport failed"):
            futures[1].result(timeout=0)
        with self.assertRaises(OutboundCommandDeadlineExceededError):
            action.show_ok_async(deadline=monotonic() - 1).result(timeout=1)

    def test_completion_callback_rejects_sync_settings_before_pending_wait(self) -> None:
        queue = OutboundCommandQueue(1)
        action = RecordingAction(ACTION_UUID, "button", {"count": 1}, ExampleDependencies(queue))
        pending = action.set_settings_async({"count": 2})
        completion = CommandFuture()
        errors = []

        def observe(_completion):
            try:
                action.set_settings({"count": 3}, deadline=monotonic() + 0.02)
            except Exception as exc:
                errors.append(exc)

        try:
            completion.add_done_callback(observe)
            completion._finish()
            self.assertEqual(len(errors), 1)
            self.assertIsInstance(errors[0], OutboundCommandReentrancyError)
            self.assertEqual(action.settings, {"count": 1})
            self.assertEqual(queue.metrics().enqueued, 1)
            queue.receive().completion._finish()
            pending.result(timeout=0)
            self.assertEqual(action.settings, {"count": 2})
        finally:
            queue.shutdown(timeout=0)

    def test_async_settings_reentrant_encoding_is_busy_and_releases_slot(self) -> None:
        queue = OutboundCommandQueue(1)
        action = RecordingAction(ACTION_UUID, "button", {"count": 1}, ExampleDependencies(queue))
        codec = FunctionalJsonCodec(
            decoder=lambda raw: raw,
            encoder=lambda raw: action.set_settings_async(raw),
        )
        with patch.object(RecordingAction, "settings_codec", codec):
            with self.assertRaises(ActionSettingsBusyError):
                action.set_settings_async({"count": 2})
        completion = action.set_settings_async({"count": 3})
        queue.receive().completion._finish()
        completion.result(timeout=0)
        self.assertEqual(action.settings, {"count": 3})

    def test_async_settings_commit_before_observers_and_isolate_input(self) -> None:
        queue = OutboundCommandQueue(1)
        action = RecordingAction(ACTION_UUID, "button", {"count": 1}, ExampleDependencies(queue))
        settings: JsonObject = {"nested": {"items": [2]}}
        completion = action.set_settings_async(settings)
        settings["nested"] = {"items": [3]}
        self.assertEqual(action.settings, {"count": 1})
        self.assertFalse(completion.done())
        observations = []
        completion.add_done_callback(lambda result: observations.append((result, action.settings)))
        queue.receive().completion._finish()
        completion.result(timeout=0)
        self.assertEqual(action.settings, {"nested": {"items": [2]}})
        self.assertEqual(observations, [(completion, action.settings)])

    def test_async_settings_rollback_and_next_write_after_cancel_or_deadline(self) -> None:
        for cancel in (False, True):
            with self.subTest(cancel=cancel):
                queue = OutboundCommandQueue(1)
                action = RecordingAction(
                    ACTION_UUID, "button", {"count": 1}, ExampleDependencies(queue)
                )
                completion = action.set_settings_async(
                    {"count": 2}, deadline=monotonic() + (10 if cancel else 0.03)
                )
                observed = []
                observer_finished = Event()

                def observe(result, observed=observed, action=action, done=observer_finished):
                    observed.append(action.settings)
                    done.set()

                completion.add_done_callback(observe)
                if cancel:
                    self.assertTrue(completion.cancel())
                    self.assertTrue(completion.cancelled())
                with self.assertRaises(
                    OutboundCommandCancelledError
                    if cancel
                    else OutboundCommandDeadlineExceededError
                ):
                    completion.result(timeout=1)
                self.assertTrue(observer_finished.wait(1))
                self.assertEqual(observed, [{"count": 1}])
                self.assertEqual(action.settings, {"count": 1})
                next_write = action.set_settings_async({"count": 3})
                queue.receive().completion._finish()
                next_write.result(timeout=0)
                self.assertEqual(action.settings, {"count": 3})
                queue.shutdown(timeout=0)

    def test_async_settings_reject_overlap_and_recover_from_acceptance_errors(self) -> None:
        queue = OutboundCommandQueue(1)
        action = RecordingAction(ACTION_UUID, "button", {"count": 1}, ExampleDependencies(queue))
        first = action.set_settings_async({"count": 2})
        with self.assertRaises(ActionSettingsBusyError):
            action.set_settings_async({"invalid": object()})  # type: ignore[dict-item]
        self.assertTrue(first.cancel())
        blocker = queue.send_async(SetStateCommand("button", 1))
        with self.assertRaises(OutboundQueueFullError):
            action.set_settings_async({"count": 3})
        blocker.cancel()
        completion = action.set_settings_async({"count": 4})
        failure = OSError("send failed")
        queue.receive().completion._finish(error=failure)
        self.assertIs(completion.exception(timeout=0), failure)
        self.assertEqual(action.settings, {"count": 1})

    def test_sync_settings_deadline_covers_wait_for_pending_async_write(self) -> None:
        queue = OutboundCommandQueue(1)
        action = RecordingAction(ACTION_UUID, "button", {"count": 1}, ExampleDependencies(queue))
        pending = action.set_settings_async({"count": 2})
        with self.assertRaises(OutboundCommandDeadlineExceededError):
            action.set_settings({"count": 3}, deadline=monotonic() + 0.02)
        self.assertFalse(pending.done())
        self.assertEqual(action.settings, {"count": 1})
        pending.cancel()
        with self.assertRaises(OutboundCommandDeadlineExceededError):
            action.set_settings({"count": 3}, deadline=monotonic() + 0.02)
        self.assertEqual(action.settings, {"count": 1})
        queue.shutdown(timeout=0)

    def test_incoming_settings_replace_after_pending_async_commit(self) -> None:
        queue = OutboundCommandQueue(1)
        action = RecordingAction(ACTION_UUID, "button", {"count": 1}, ExampleDependencies(queue))
        completion = action.set_settings_async({"count": 2})
        entered = Event()
        received = Event()

        def receive() -> None:
            entered.set()
            action.update_settings_from_wire({"count": 3})
            received.set()

        thread = Thread(target=receive)
        thread.start()
        try:
            self.assertTrue(entered.wait(1))
            self.assertFalse(received.wait(0.02))
            queue.receive().completion._finish()
            completion.result(timeout=0)
            self.assertTrue(received.wait(1))
            self.assertEqual(action.settings, {"count": 3})
        finally:
            queue.shutdown(timeout=0)
            thread.join(1)

    def test_async_settings_immediate_completion_allows_observer_to_write(self) -> None:
        action = RecordingAction(
            ACTION_UUID, "button", {"count": 1}, ExampleDependencies(FakeStreamDockSender())
        )
        completion = action.set_settings_async({"count": 2})
        completion.add_done_callback(lambda result: action.set_settings_async({"count": 3}))
        self.assertTrue(completion.done())
        self.assertEqual(action.settings, {"count": 3})

    def test_async_display_helpers_return_command_futures(self) -> None:
        stream_dock = Mock()
        futures = (CommandFuture(), CommandFuture(), CommandFuture())
        stream_dock.send_async.side_effect = futures
        action = RecordingAction(
            ACTION_UUID,
            "button",
            {"count": 1},
            ExampleDependencies(stream_dock),
        )

        returned = (
            action.set_state_async(2),
            action.set_title_async("Count", target=1, state=2),
            action.set_image_async("data:image/png;base64,abc", target=1, state=2),
        )

        self.assertEqual(returned, futures)
        self.assertEqual(
            stream_dock.send_async.call_args_list,
            [
                call(SetStateCommand("button", 2)),
                call(SetTitleCommand("button", "Count", target=1, state=2)),
                call(
                    SetImageCommand(
                        "button",
                        "data:image/png;base64,abc",
                        target=1,
                        state=2,
                    )
                ),
            ],
        )
        stream_dock.send.assert_not_called()

    def test_set_settings_preserves_state_when_encoding_fails(self) -> None:
        stream_dock = Mock()
        action = RecordingAction(
            ACTION_UUID,
            "button",
            {"count": 1},
            ExampleDependencies(stream_dock),
        )
        invalid_settings = {"count": object()}

        with self.assertRaises(JsonCodecEncodeError):
            action.set_settings(invalid_settings)  # type: ignore[arg-type]

        self.assertEqual(action.settings, {"count": 1})
        stream_dock.send.assert_not_called()

    def test_set_settings_preserves_state_when_send_fails(self) -> None:
        stream_dock = Mock()
        stream_dock.send.side_effect = RuntimeError("send failed")
        action = RecordingAction(
            ACTION_UUID,
            "button",
            {"count": 1},
            ExampleDependencies(stream_dock),
        )

        with self.assertRaisesRegex(RuntimeError, "send failed"):
            action.set_settings({"count": 2})

        self.assertEqual(action.settings, {"count": 1})

    def test_set_settings_isolates_local_state_from_input_and_command(self) -> None:
        stream_dock = Mock()
        action = RecordingAction(
            ACTION_UUID,
            "button",
            {"nested": {"value": 0}},
            ExampleDependencies(stream_dock),
        )
        settings: JsonObject = {"nested": {"value": 1}}

        action.set_settings(settings)

        command = stream_dock.send.call_args.args[0]
        command_settings = command.settings
        input_nested = settings["nested"]
        command_nested = command_settings["nested"]
        local_nested = action.settings["nested"]
        assert isinstance(input_nested, dict)
        assert isinstance(command_nested, dict)
        assert isinstance(local_nested, dict)

        input_nested["value"] = 2
        command_nested["value"] = 3

        self.assertEqual(local_nested["value"], 1)
        self.assertEqual(input_nested["value"], 2)
        self.assertEqual(command_nested["value"], 3)

    def test_set_settings_reuses_one_owned_snapshot_for_local_state(self) -> None:
        stream_dock = Mock()
        action = RecordingAction(
            ACTION_UUID,
            "button",
            {"items": []},
            ExampleDependencies(stream_dock),
        )
        settings: JsonObject = {"items": list(range(100))}

        with (
            patch(
                "mirabox_sdk.codecs._clone_json_object_source",
                wraps=_clone_json_object_source,
            ) as own_payload,
            patch(
                "mirabox_sdk.codecs.clone_json_object",
                wraps=clone_json_object,
            ) as clone,
        ):
            action.set_settings(settings)

        own_payload.assert_called_once()
        clone.assert_not_called()
        self.assertEqual(action.settings, settings)


class ActionRegistryTests(unittest.TestCase):
    def test_codecs_are_isolated_for_shared_action_classes_and_existing_instances(self) -> None:
        def make_codec(label: str) -> FunctionalJsonCodec[JsonObject]:
            return FunctionalJsonCodec(
                lambda value: {**value, "codec": label},
                lambda value: {**value, "codec": label},
            )

        class SharedAction(RecordingAction):
            def __init__(
                self,
                action: str,
                context: str,
                settings: JsonObject,
                dependencies: ExampleDependencies,
            ) -> None:
                super().__init__(action, context, settings, dependencies)
                self.constructor_codec = self.settings_codec

            @classmethod
            def decode_settings(cls, settings: JsonObject) -> JsonObject:
                decoded = super().decode_settings(settings)
                decoded["custom"] = True
                return decoded

        first = ActionRegistry[ExampleDependencies]()
        second = ActionRegistry[ExampleDependencies]()
        codec_a = make_codec("A")
        codec_b = make_codec("B")
        sender = FakeStreamDockSender()
        dependencies = ExampleDependencies(sender)
        direct = SharedAction(ACTION_UUID, "direct", {}, dependencies)
        self.assertIs(
            first.register(ACTION_UUID, settings_codec=codec_a)(SharedAction), SharedAction
        )
        existing = first.create(ACTION_UUID, "existing", {}, dependencies)
        assert isinstance(existing, SharedAction)
        self.assertEqual(existing.settings, {"codec": "A", "custom": True})

        self.assertIs(
            second.register(ACTION_UUID, settings_codec=codec_b)(SharedAction), SharedAction
        )

        for registry, label, codec in ((first, "A", codec_a), (second, "B", codec_b)):
            with self.subTest(codec=label):
                action = registry.create(ACTION_UUID, label, {}, dependencies)
                assert isinstance(action, SharedAction)
                self.assertEqual(action.settings, {"codec": label, "custom": True})
                self.assertIs(action.constructor_codec, codec)
                self.assertIs(action.get_settings_codec(), codec)
                action.update_settings_from_wire({"count": 1})
                self.assertEqual(action.settings, {"count": 1, "codec": label, "custom": True})
                action.set_settings({"count": 2})
                self.assertEqual(sender.messages[-1]["payload"], {"count": 2, "codec": label})

        existing.update_settings_from_wire({"count": 3})
        self.assertEqual(existing.settings, {"count": 3, "codec": "A", "custom": True})
        existing.set_settings({"count": 4})
        self.assertEqual(sender.messages[-1]["payload"], {"count": 4, "codec": "A"})
        existing.set_settings_async({"count": 5}).result(timeout=0)
        self.assertEqual(sender.messages[-1]["payload"], {"count": 5, "codec": "A"})
        self.assertEqual(existing.settings, {"count": 5, "codec": "A"})
        direct.update_settings_from_wire({"count": 6})
        self.assertEqual(direct.settings, {"count": 6, "custom": True})
        self.assertIs(SharedAction.settings_codec, JSON_OBJECT_CODEC)

    def test_codecs_are_isolated_per_uuid_and_preserve_inherited_class_defaults(self) -> None:
        class_codec = FunctionalJsonCodec[JsonObject](
            lambda value: {**value, "codec": "class"}, lambda value: value
        )

        class BaseAction(RecordingAction):
            settings_codec = class_codec

        class SharedAction(BaseAction):
            pass

        registry = ActionRegistry[ExampleDependencies]()
        for label in ("A", "B"):
            codec = FunctionalJsonCodec[JsonObject](
                lambda value, label=label: {**value, "codec": label},
                lambda value, label=label: {**value, "codec": label},
            )
            registry.register(f"{ACTION_UUID}.{label}", settings_codec=codec)(SharedAction)
        registry.register(f"{ACTION_UUID}.class")(SharedAction)

        for label in ("A", "B", "class"):
            with self.subTest(codec=label):
                action = registry.create(
                    f"{ACTION_UUID}.{label}", label, {}, ExampleDependencies(Mock())
                )
                assert isinstance(action, SharedAction)
                self.assertEqual(action.settings, {"codec": label})
                action.update_settings_from_wire({"count": 1})
                self.assertEqual(action.settings, {"count": 1, "codec": label})

        self.assertIs(BaseAction.settings_codec, class_codec)
        self.assertIs(SharedAction.settings_codec, class_codec)

    def test_typed_registration_binds_codec_and_preserves_constructor_and_methods(self) -> None:
        @dataclass(frozen=True)
        class Settings:
            count: int

        def decode(value: JsonObject) -> Settings:
            count = value.get("count", 0)
            if type(count) is not int:
                raise ValueError("count must be an integer")
            return Settings(count)

        codec = FunctionalJsonCodec[Settings](decode, lambda value: {"count": value.count})

        class TypedAction(Action[Settings, ExampleDependencies]):
            def __init__(
                self,
                action: str,
                context: str,
                settings: Settings,
                dependencies: ExampleDependencies,
            ) -> None:
                super().__init__(action, context, settings, dependencies)
                self.initial_count = settings.count

            def read_count(self) -> int:
                return self.settings.count

        registry = ActionRegistry[ExampleDependencies]()
        registered = registry.register(ACTION_UUID, settings_codec=codec)(TypedAction)
        stream_dock = Mock()
        dependencies = ExampleDependencies(stream_dock)

        self.assertIs(registered, TypedAction)
        self.assertIs(registered.settings_codec, JSON_OBJECT_CODEC)
        self.assertIs(RecordingAction.settings_codec, JSON_OBJECT_CODEC)
        action = registry.create(ACTION_UUID, "button", {"count": 1}, dependencies)
        assert isinstance(action, TypedAction)
        self.assertIs(action.settings_codec, codec)
        self.assertIs(action.get_settings_codec(), codec)
        self.assertEqual(action.initial_count, 1)
        self.assertIs(action.dependencies, dependencies)

        action.update_settings_from_wire({"count": 2})
        self.assertEqual(action.read_count(), 2)
        action.set_settings(Settings(3))
        self.assertEqual(action.read_count(), 3)
        self.assertEqual(
            stream_dock.send.call_args.args[0].to_wire(),
            {"event": "setSettings", "context": "button", "payload": {"count": 3}},
        )

        with self.assertRaises(JsonCodecDecodeError):
            registry.create(ACTION_UUID, "other", {"count": "invalid"}, dependencies)
        with self.assertRaises(JsonCodecDecodeError):
            action.update_settings_from_wire({"count": "invalid"})
        self.assertEqual(action.read_count(), 3)

        replacement = FunctionalJsonCodec[Settings](decode, lambda value: {"count": 0})
        with self.assertRaisesRegex(ValueError, "already registered"):
            registry.register(ACTION_UUID, settings_codec=replacement)(TypedAction)
        self.assertIs(TypedAction.settings_codec, JSON_OBJECT_CODEC)
        self.assertIs(action.settings_codec, codec)

    def test_registration_preserves_the_original_action_class(self) -> None:
        registry = ActionRegistry[ExampleDependencies]()

        registered = registry.register(ACTION_UUID)(RecordingAction)

        self.assertIs(registered, RecordingAction)
        dependencies = ExampleDependencies(Mock())
        action = registered(ACTION_UUID, "button", {}, dependencies)
        self.assertIs(action.dependencies, dependencies)
        self.assertEqual(action.received_events, [])

    def test_rejects_non_action_classes_and_factory_functions(self) -> None:
        registry = ActionRegistry[ExampleDependencies]()

        def factory(
            action: str,
            context: str,
            settings: JsonObject,
            dependencies: ExampleDependencies,
        ) -> RecordingAction:
            return RecordingAction(action, context, settings, dependencies)

        for candidate in (object, factory):
            with self.subTest(candidate=candidate):
                with self.assertRaisesRegex(TypeError, "must inherit from Action"):
                    registry.register(ACTION_UUID)(candidate)
                self.assertEqual(registry.action_uuids, frozenset())

    def test_registrations_are_isolated_per_plugin(self) -> None:
        first: ActionRegistry[ExampleDependencies] = ActionRegistry()
        second: ActionRegistry[ExampleDependencies] = ActionRegistry()
        first.register(ACTION_UUID)(RecordingAction)
        dependencies = ExampleDependencies(Mock())

        action = first.create(ACTION_UUID, "button", {"count": 1}, dependencies)

        self.assertIsInstance(action, RecordingAction)
        self.assertEqual(action.settings, {"count": 1})
        self.assertIsNone(second.create(ACTION_UUID, "button", {}, dependencies))
        self.assertEqual(first.action_uuids, frozenset({ACTION_UUID}))
        self.assertEqual(second.action_uuids, frozenset())

    def test_rejects_empty_and_duplicate_action_uuids(self) -> None:
        registry: ActionRegistry[ExampleDependencies] = ActionRegistry()

        with self.assertRaisesRegex(ValueError, "must not be empty"):
            registry.register(" ")

        registry.register(ACTION_UUID)(RecordingAction)
        with self.assertRaisesRegex(ValueError, "already registered"):
            registry.register(ACTION_UUID)(RecordingAction)


class PluginCliTests(unittest.TestCase):
    def test_incomplete_shutdown_and_cleanup_failure_return_nonzero(self) -> None:
        clean = ShutdownOutcome(
            complete=True,
            workers_stopped=True,
            unfinished_callbacks=0,
            pending_cleanup=(),
            cleanup_failures=(),
            timed_out_stages=(),
            callback_timeouts=0,
            discarded_events=0,
            discarded_commands=0,
            primary_failure=None,
        )
        outcomes = (
            replace(clean, complete=False, workers_stopped=False),
            replace(clean, cleanup_failures=(ShutdownFailure("cleanup", ValueError()),)),
            replace(clean, timed_out_stages=("scheduler stop",)),
        )
        for outcome in outcomes:
            with self.subTest(outcome=outcome):
                application = Mock(shutdown_outcome=outcome)
                with self.assertLogs("mirabox_sdk.cli", level="ERROR"):
                    result = run_plugin_cli(
                        Mock(return_value=application),
                        [
                            "-port",
                            "12345",
                            "-pluginUUID",
                            "plugin-uuid",
                            "-registerEvent",
                            "registerPlugin",
                            "-info",
                            REGISTRATION_INFO_JSON,
                        ],
                    )
                self.assertEqual(result, 1)
                application.stop.assert_called_once_with()

    def test_parses_standard_plugin_launch_arguments(self) -> None:
        arguments = parse_plugin_cli_arguments(
            [
                "-port",
                "12345",
                "-pluginUUID",
                "plugin-uuid",
                "-registerEvent",
                "registerPlugin",
                "-info",
                REGISTRATION_INFO_JSON,
            ]
        )

        self.assertEqual(arguments, launch_arguments())

    def test_reports_invalid_info_json_as_a_typed_launch_error(self) -> None:
        with self.assertRaises(InvalidPluginLaunchArgumentsError) as caught:
            parse_plugin_cli_arguments(
                [
                    "-port",
                    "12345",
                    "-pluginUUID",
                    "plugin-uuid",
                    "-registerEvent",
                    "registerPlugin",
                    "-info",
                    "not-json",
                ]
            )

        self.assertEqual(caught.exception.path, ("info",))
        self.assertIn("invalid JSON", caught.exception.reason)

    def test_invalid_info_limits_return_launch_error_without_starting(self) -> None:
        args = ["-port", "12345", "-pluginUUID", "plugin", "-registerEvent", "registerPlugin"]
        for info in (
            "[" * 20000 + "]" * 20000,
            "9" * 5000,
            REGISTRATION_INFO_JSON.replace(
                '"devicePixelRatio":1', '"devicePixelRatio":' + "9" * 400
            ),
        ):
            with self.subTest(length=len(info)), self.assertLogs("mirabox_sdk.cli", level="ERROR"):
                factory = Mock()
                self.assertEqual(run_plugin_cli(factory, [*args, "-info", info]), 2)
                factory.assert_not_called()

    def test_default_lifecycle_logs_omit_exception_text(self) -> None:
        args = ["-port", "12345", "-pluginUUID", "plugin", "-registerEvent", "registerPlugin"]
        for stage in ("build", "run", "stop"):
            factory = Mock()
            failing = factory if stage == "build" else getattr(factory.return_value, stage)
            failing.side_effect = RuntimeError("private lifecycle data")
            with self.subTest(stage=stage):
                with self.assertLogs("mirabox_sdk.cli", level="ERROR") as records:
                    self.assertEqual(
                        run_plugin_cli(factory, [*args, "-info", REGISTRATION_INFO_JSON]), 1
                    )
                self.assertNotIn("private lifecycle data", str(records.output))
                self.assertIn("RuntimeError", str(records.output))

    def test_runs_and_stops_built_application(self) -> None:
        application = Mock()
        factory = Mock(return_value=application)

        result = run_plugin_cli(
            factory,
            [
                "-port",
                "12345",
                "-pluginUUID",
                "plugin-uuid",
                "-registerEvent",
                "registerPlugin",
                "-info",
                REGISTRATION_INFO_JSON,
            ],
        )

        self.assertEqual(result, 0)
        factory.assert_called_once_with(launch_arguments())
        application.run.assert_called_once_with()
        application.stop.assert_called_once_with()

    def test_returns_failure_and_still_stops_after_runtime_error(self) -> None:
        application = Mock()
        application.run.side_effect = RuntimeError("runtime failed")

        with self.assertLogs("mirabox_sdk.cli", level="ERROR"):
            result = run_plugin_cli(
                Mock(return_value=application),
                [
                    "-port",
                    "12345",
                    "-pluginUUID",
                    "plugin-uuid",
                    "-registerEvent",
                    "registerPlugin",
                    "-info",
                    REGISTRATION_INFO_JSON,
                ],
            )

        self.assertEqual(result, 1)
        application.stop.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
