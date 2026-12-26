"""Regression checks for the supported API shown in user documentation."""

from __future__ import annotations

import ast
import base64
import importlib
import re
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]
READMES = (ROOT / "README.md", ROOT / "README.ru.md")
REFERENCES = (ROOT / "docs" / "REFERENCE.md", ROOT / "docs" / "REFERENCE.ru.md")
DOCUMENTS = (*READMES, *REFERENCES, ROOT / "docs" / "PROTOCOL.md")
_PYTHON_BLOCK = re.compile(r"^```python\n(.*?)^```$", re.MULTILINE | re.DOTALL)
_REMOVED_PUBLIC_NAMES = (
    "StreamDockPlugin",
    "EVENT_REGISTRY",
    "ActionStore",
    "GlobalSettingsStore",
)


def _python_blocks(document: Path) -> tuple[str, ...]:
    return tuple(_PYTHON_BLOCK.findall(document.read_text(encoding="utf-8")))


def _run_example(
    document: Path, marker: str, namespace: dict[str, object] | None = None
) -> dict[str, object]:
    example = next(block for block in _python_blocks(document) if marker in block)
    if namespace is None:
        namespace = {"__name__": __name__}
    exec(compile(example, str(document), "exec"), namespace)
    return namespace


class DocumentationTests(unittest.TestCase):
    def test_migration_examples_match_and_replay_the_new_application(self) -> None:
        from tests.test_testing import _launch_arguments

        blocks = _python_blocks(ROOT / "docs" / "MIGRATION_0.5.0.md")
        before, after, replay = blocks
        self.assertEqual(blocks, _python_blocks(ROOT / "docs" / "MIGRATION_0.5.0.ru.md"))
        compile(before, "migration-0.4.0", "exec")
        namespace = {"__name__": __name__}
        exec(after, namespace)
        exec(replay, namespace)
        application = namespace["build"](_launch_arguments())
        application.stop()
        namespace["check_plugin"](_launch_arguments())

    def test_reference_global_updates_and_wake_callback(self) -> None:
        from mirabox_sdk import ActionRegistry, ApplicationContext
        from mirabox_sdk.testing import StreamDockHarness
        from tests.test_testing import _launch_arguments

        namespace = _run_example(REFERENCES[0], "class MyPlugin")
        with StreamDockHarness(
            _launch_arguments(),
            action_factory=ActionRegistry[ApplicationContext](),
            action_dependencies_factory=lambda ctx: ctx,
            plugin_factory=namespace["MyPlugin"],
        ) as host:
            host.send_event("didReceiveGlobalSettings", payload={"settings": {"items": []}})
            host.send_event("systemDidWakeUp")
            host.wait_for_events(2)
            host.assert_command("logMessage", payload={"message": "system resumed"})
            namespace["application"] = host.application
            _run_example(REFERENCES[0], "def append_items", namespace)
            _run_example(REFERENCES[0], "global_settings.update_async", namespace)
            namespace["completion"].result(timeout=1)
            self.assertEqual(
                host.application.global_settings.snapshot()["items"],
                ["first", "second", "first", "second"],
            )

    def test_pypi_readme_links_have_absolute_urls_or_local_anchors(self) -> None:
        contents = READMES[0].read_text(encoding="utf-8")
        for url in re.findall(r'(?:\]\(|(?:href|src)=")([^")]+)', contents):
            with self.subTest(url=url):
                self.assertTrue(url.startswith(("https://", "#")))

    def test_protocol_application_example_runs_without_connecting(self) -> None:
        protocol_map = ROOT / "docs" / "PROTOCOL.md"
        application_example = _python_blocks(protocol_map)[0]
        namespace: dict[str, object] = {"__name__": __name__}

        exec(compile(application_example, str(protocol_map), "exec"), namespace)

        self.assertIn("build_application", namespace)
        self.assertTrue(callable(namespace["build_application"]))

    def test_python_snippets_compile_and_import_supported_names(self) -> None:
        for document in DOCUMENTS:
            with self.subTest(document=document.name):
                blocks = _python_blocks(document)
                self.assertTrue(blocks, f"{document} has no Python snippets")
            for index, block in enumerate(blocks, start=1):
                with self.subTest(document=document.name, block=index):
                    tree = ast.parse(block, filename=str(document))
                    compile(tree, str(document), "exec")
                    for node in ast.walk(tree):
                        if not isinstance(node, ast.ImportFrom) or node.module not in (
                            "mirabox_sdk",
                            "mirabox_sdk.runtime",
                            "mirabox_sdk.testing",
                        ):
                            continue
                        module = importlib.import_module(node.module)
                        for imported_name in node.names:
                            self.assertIn(imported_name.name, module.__all__)
                            self.assertIsNotNone(getattr(module, imported_name.name))

    def test_quick_start_persists_each_press_before_rendering(self) -> None:
        from mirabox_sdk.testing import FakeStreamDockSender

        namespace = _run_example(READMES[0], "run_plugin_cli")
        transport = FakeStreamDockSender()
        sender = Mock(wraps=transport)
        action = namespace["CounterAction"](
            namespace["ACTION_UUID"], "button", {}, namespace["Dependencies"](sender)
        )
        action.on_will_appear(Mock())
        action.on_key_down(Mock())
        action.on_key_down(Mock())

        self.assertEqual(sender.send.call_count, 2)
        self.assertEqual(sender.send_async.call_count, 3)
        for call in sender.method_calls:
            self.assertIsNotNone(call.kwargs.get("deadline"))
        self.assertEqual(
            [message["payload"] for message in transport.messages],
            [
                {"title": "0", "target": 0},
                {"count": 1},
                {"title": "1", "target": 0},
                {"count": 2},
                {"title": "2", "target": 0},
            ],
        )

    def test_typed_action_example_runs_both_codec_cases(self) -> None:
        namespace = _run_example(REFERENCES[0], "class CounterTests")
        for method in ("test_increment", "test_invalid_count"):
            with self.subTest(method=method):
                namespace["CounterTests"](method).debug()

    def test_image_recipe_sends_png_and_restores_manifest_image(self) -> None:
        from mirabox_sdk.testing import FakeStreamDockSender

        encoded = (
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk"
            "+A8AAQUBAScY42YAAAAASUVORK5CYII="
        )
        with TemporaryDirectory() as directory:
            module = Path(directory) / "plugin.py"
            module.with_name("ready.png").write_bytes(base64.b64decode(encoded))
            quick_start = _run_example(READMES[0], "run_plugin_cli")
            quick_start["__file__"] = str(module)
            _run_example(REFERENCES[0], "class IconAction", quick_start)

        sender = FakeStreamDockSender()
        action = quick_start["registry"].create(
            "com.example.counter.icon", "button", {}, quick_start["Dependencies"](sender)
        )
        action.on_will_appear(Mock())
        action.on_key_down(Mock())
        self.assertEqual([message["event"] for message in sender.messages], ["setImage"] * 2)
        self.assertEqual(
            [message["payload"] for message in sender.messages],
            [
                {"image": "data:image/png;base64," + encoded, "target": 0, "state": 0},
                {"image": "", "target": 0, "state": 0},
            ],
        )

    def test_queue_recipe_configures_the_quick_start_application(self) -> None:
        from tests.test_testing import _launch_arguments

        namespace = _run_example(READMES[0], "run_plugin_cli")
        _run_example(REFERENCES[0], "limits = StreamDockQueueConfig", namespace)
        application = namespace["build_application"](_launch_arguments())
        self.addCleanup(application.stop)
        boundary = application.metrics().boundary
        self.assertEqual(boundary.inbound_events.queue_limit, 512)
        self.assertEqual(boundary.outbound_commands.queue_limit, 64)
        self.assertEqual(boundary.raw_outbound.byte_limit, 8 * 1024 * 1024)

    def test_reference_example_runs_with_the_public_harness(self) -> None:
        from tests.test_testing import _launch_arguments

        namespace = _run_example(REFERENCES[0], "StreamDockHarness")
        namespace["test_application"](_launch_arguments())

    def test_translations_share_the_same_python_api_examples(self) -> None:
        for english, russian in (READMES, REFERENCES):
            with self.subTest(document=english.name):
                self.assertEqual(
                    [ast.dump(ast.parse(block)) for block in _python_blocks(english)],
                    [ast.dump(ast.parse(block)) for block in _python_blocks(russian)],
                )

    def test_references_use_the_canonical_global_settings_facade(self) -> None:
        for document in REFERENCES:
            with self.subTest(document=document.name):
                contents = document.read_text(encoding="utf-8")
                self.assertIn(
                    "application.global_settings.update(append_items, deadline=monotonic() + 1.0)",
                    contents,
                )
                self.assertIn("application.global_settings.snapshot()", contents)
                self.assertNotIn("runtime.update_global_settings", contents)
                self.assertNotIn("runtime.global_settings", contents)

    def test_protocol_map_does_not_advertise_removed_public_architecture(self) -> None:
        protocol_map = (ROOT / "docs" / "PROTOCOL.md").read_text(encoding="utf-8")
        for name in _REMOVED_PUBLIC_NAMES:
            with self.subTest(name=name):
                self.assertNotIn(name, protocol_map)


if __name__ == "__main__":
    unittest.main()
