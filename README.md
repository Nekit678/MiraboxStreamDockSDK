<div align="center">
  <p><strong>English</strong> · <a href="https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/README.ru.md">Русский</a></p>
  <img src="https://raw.githubusercontent.com/Nekit678/MiraboxStreamDockSDK/main/docs/assets/logo.svg" width="104" height="104" alt="MiraBox Stream Dock SDK logo">
  <h1>MiraBox Stream Dock SDK</h1>
  <p><strong>A typed Python SDK for building MiraBox Stream Dock plugins</strong></p>
  <p>
    <a href="https://pypi.org/project/mirabox-stream-dock-sdk/"><img src="https://img.shields.io/pypi/v/mirabox-stream-dock-sdk?style=flat-square&amp;logo=pypi&amp;logoColor=white" alt="PyPI version"></a>
    <a href="https://www.python.org/downloads/"><img src="https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&amp;logo=python&amp;logoColor=white" alt="Python 3.11+"></a>
    <img src="https://img.shields.io/badge/Stream%20Dock-2.10%2B-087DEA?style=flat-square" alt="MiraBox Stream Dock 2.10+">
    <a href="https://github.com/Nekit678/MiraboxStreamDockSDK/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/Nekit678/MiraboxStreamDockSDK/ci.yml?branch=main&amp;style=flat-square&amp;label=CI&amp;logo=githubactions&amp;logoColor=white" alt="CI status"></a>
    <a href="https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/LICENSE"><img src="https://img.shields.io/pypi/l/mirabox-stream-dock-sdk?style=flat-square" alt="MIT license"></a>
  </p>
  <p>
    Build reusable actions for keys, touch panels, and dials<br>
    without hand-writing the Stream Dock WebSocket protocol.
  </p>
  <p>
    <a href="#quick-start">Quick start</a> ·
    <a href="https://pypi.org/project/mirabox-stream-dock-sdk/">PyPI</a> ·
    <a href="#counter-example-plugin">Example plugin</a> ·
    <a href="#protocol-basis">Protocol</a> ·
    <a href="https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/REFERENCE.md">SDK reference</a> ·
    <a href="#development">Development</a>
  </p>
</div>

---

## About

`mirabox-stream-dock-sdk` provides the protocol, runtime, and browser-side tools
needed to build Python plugins for MiraBox Stream Dock. It validates launch
arguments and incoming messages, creates one typed action instance per visible
control, dispatches lifecycle events, and serializes commands back to the
Stream Dock application.

The SDK was originally developed as part of a Stream Dock plugin. It was later
extracted into a standalone project so the protocol and runtime could be reused
across plugins, tested independently, and evolved as a public package. The SDK
will continue to be improved as it is used in real plugins and more Stream Dock
behavior is verified.

> [!IMPORTANT]
> The project is currently in the `0.x` series. It is ready for experimentation
> and real plugin development, but public APIs may evolve between minor releases
> before `1.0`.

> [!NOTE]
> This is an unofficial community project and is not affiliated with or endorsed
> by MiraBox, HotSpot, or Elgato. The callback name
> `connectElgatoStreamDeckSocket` is retained because Stream Dock uses it for
> Property Inspector compatibility.

## Documentation

- [Migrate from 0.4.0 to 0.5.0](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/MIGRATION_0.5.0.md)
- [Install the SDK](#installation) and [build your first plugin](#new-plugin-to-a-validated-bundle).
- [Quick start](#quick-start) · [Counter action](#a-counter-action) · [Sync and async methods](#sync-and-async-methods)
- [SDK reference](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/REFERENCE.md) · [Protocol map](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/PROTOCOL.md)
- [Test a typed action](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/REFERENCE.md#testing-typed-actions) · [Set a button image](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/REFERENCE.md#button-images) · [Configure queues](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/REFERENCE.md#queue-configuration)

## Requirements

- Python `3.11+`;
- MiraBox Stream Dock `2.10.179.426` or newer (declared minimum);
- `websocket-client>=1.8,<2` (installed automatically);
- Windows to run Stream Dock and package a standalone plugin with PyInstaller.

The SDK's Stream Dock integration has been manually verified with Stream Dock
`3.10.203.0701`.

The SDK itself and its test suite can be developed on Windows, Linux, or WSL.
The final `.exe` must be built on Windows because PyInstaller is not a
cross-compiler.

## Installation

For the examples on this branch, activate a Python 3.11+ environment and
install the SDK from the repository root. The generated project pins the
SDK version used to create it. Keep the same environment active for the
quick start.

```bash
python -m pip install -e .
```

For the latest published release, use PyPI.

```bash
python -m pip install mirabox-stream-dock-sdk
```

## Quick start

### New plugin to a validated bundle

Choose a parent directory where `hello-plugin` does not yet exist.
Create the project and simulate a key press and reset without Stream Dock
or a device.

```bash
mirabox-sdk init-plugin hello-plugin --uuid com.example.hello --name "Hello"
cd hello-plugin
python -m pip install -e .
python -m unittest discover -s tests -v
```

The generator creates a new directory with matching UUIDs, a manifest, a
Property Inspector, assets and build files. Edit `src/dock_plugin/bootstrap.py`
and rerun the tests. The generated action uses `ApplicationContext` directly.

To package the plugin, continue in Windows PowerShell.

```powershell
python -m pip install -e ".[build]"
python -m PyInstaller --clean --noconfirm build.spec
Copy-Item dist\Plugin.exe com.example.hello.sdPlugin\
mirabox-sdk validate-plugin com.example.hello.sdPlugin --registry dock_plugin.bootstrap:ACTION_REGISTRY
```

Copy the validated `com.example.hello.sdPlugin` directory into
`%APPDATA%\HotSpot\StreamDock\plugins\`, restart Stream Dock and add
**Examples → Hello**. The validator checks files and registry UUIDs.
It requires the executable in the bundle and does not run it.

When run from source, the generated plugin logs at `INFO` to stderr if available.
The packaged `Plugin.exe` always writes to the rotating log at
`%USERPROFILE%\.mirabox\com.example.hello\plugin.log`, even when the host redirects
stderr. The plugin logger shares the SDK queue under `mirabox_sdk.plugins`.
In `bootstrap.py`, `error_observer=observe_error` reports protocol and callback
errors, while `observe_command` reports asynchronous display failures.

### A counter action

This separate example shows the Python entry point for a counter. Each key
press saves the new count and updates the title. Stream Dock supplies the
launch arguments. For a buildable project, see the [Counter plugin](#counter-example-plugin).

```python
from __future__ import annotations

import logging
from dataclasses import dataclass
from time import monotonic

from mirabox_sdk import (
    Action,
    ActionRegistry,
    CommandFuture,
    JsonObject,
    KeyDownEvent,
    PluginLaunchArguments,
    StreamDockApplication,
    StreamDockSender,
    WillAppearEvent,
    configure_logging,
    create_stream_dock_application,
    run_plugin_cli,
)

ACTION_UUID = "com.example.counter.increment"
logger = logging.getLogger("mirabox_sdk.examples.counter")


def observe_display(completion: CommandFuture) -> None:
    error = completion.exception(timeout=0)
    if error is not None:
        logger.error("Display command failed; exception_type=%s", type(error).__name__)


@dataclass(frozen=True, slots=True)
class Dependencies:
    stream_dock: StreamDockSender


registry: ActionRegistry[Dependencies] = ActionRegistry()


@registry.register(ACTION_UUID)
class CounterAction(Action[JsonObject, Dependencies]):
    def _count(self) -> int:
        value = self.settings.get("count", 0)
        return value if type(value) is int and value >= 0 else 0

    def _render(self) -> None:
        completion = self.set_title_async(str(self._count()), deadline=monotonic() + 1.0)
        completion.add_done_callback(observe_display)

    def on_will_appear(self, _event: WillAppearEvent) -> None:
        self._render()

    def on_key_down(self, _event: KeyDownEvent) -> None:
        self.set_settings({"count": self._count() + 1}, deadline=monotonic() + 1.0)
        self._render()


def build_application(arguments: PluginLaunchArguments) -> StreamDockApplication:
    return create_stream_dock_application(
        arguments,
        action_factory=registry,
        action_dependencies_factory=lambda ctx: Dependencies(ctx.stream_dock),
    )


if __name__ == "__main__":
    configure_logging()
    try:
        raise SystemExit(run_plugin_cli(build_application))
    finally:
        configure_logging(enabled=False)
```

Each command gets its own absolute deadline, one second from the current
`monotonic()` reading. The key handler waits for `set_settings()` so the next
press sees the committed count. If the write fails, the count stays unchanged
and the handler skips the title update.

The exact same action UUID must appear in the plugin's `manifest.json`. Stream
Dock creates and removes action contexts through `willAppear` and
`willDisappear`; the runtime manages the corresponding Python instances.

### Sync and async methods

Action callbacks run synchronously. An `_async` command returns a `CommandFuture`
that you observe with `add_done_callback()`. It cannot be used with `await`.

| Call | Returns | What has finished when it returns? |
|---|---|---|
| `send()`, `set_title()`, `set_image()` | `None` | The transport sent the command. |
| `send_async()`, `set_title_async()`, `set_image_async()` | `CommandFuture` | The queue accepted the command. Check the future for send errors. |
| `get_settings()` / `get_settings_async()` | `None` / `CommandFuture` | Request sent / queued. The settings arrive separately in `on_did_receive_settings()`. |
| `set_settings()`, `global_settings.update()` | `None` | The send succeeded and local settings were updated. |
| `set_settings_async()`, `global_settings.update_async()` | `CommandFuture` | Preparation and submission finished. The future completes after local commit or rollback. |
| `session_readiness.wait(timeout)` | `bool` | `True` means registration and the initial global settings request were sent. Check `global_settings.loaded` for available data. |

Queue rejection raises immediately in both modes. A successful send gives no
host acknowledgement. `deadline=monotonic() + 1.0` limits the command, while
`future.result(timeout=1.0)` only limits your wait. The example checks the
completed future in `observe_display`. Keep this callback short and avoid
synchronous sends or waits for unfinished commands.

Only one write per action or global settings store can be in progress.
Overlapping async writes raise `ActionSettingsBusyError` or `GlobalSettingsBusyError`.
For rapid input see the [batched settings example](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/examples/batched_settings/README.md).

## API overview

See the [SDK reference](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/REFERENCE.md) for the full API and examples.

- [Action callbacks](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/REFERENCE.md#action-callbacks) · [Typed settings](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/REFERENCE.md#typed-settings) · [Property Inspector client](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/REFERENCE.md#property-inspector-client)
- [Testing plugins](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/REFERENCE.md#testing-plugins) · [Application services](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/REFERENCE.md#application-services) · [Plugin callbacks](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/REFERENCE.md#plugin-callbacks)

### Concurrency contract

Events for one button run in order. Callbacks for different buttons can
run concurrently, so protect shared state against simultaneous writes.
See the reference for queue and threading details.

- [Inbound event queue](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/REFERENCE.md#inbound-event-queue) · [Outbound command bus](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/REFERENCE.md#outbound-command-bus) · [Concurrency contract](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/REFERENCE.md#concurrency-contract) · [Logging](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/REFERENCE.md#logging)

## Counter example plugin

[`examples/counter_plugin`](https://github.com/Nekit678/MiraboxStreamDockSDK/tree/main/examples/counter_plugin)
is a complete plugin rather
than an isolated code fragment. It includes:

- a package with a registered counter action;
- a Property Inspector that can reset the counter;
- a valid `.sdPlugin` bundle and manifest;
- SVG assets and a PyInstaller specification;
- tests for the plugin behavior.

Build its executable on Windows:

```powershell
python -m pip install "pyinstaller>=6,<7"
python -m PyInstaller --clean --noconfirm examples/counter_plugin/build.spec
Copy-Item dist\CounterPlugin.exe `
  examples\counter_plugin\com.example.counter.sdPlugin\
```

Copy the resulting `com.example.counter.sdPlugin` directory to
`%APPDATA%\HotSpot\StreamDock\plugins\` and restart Stream Dock. See the
[example guide](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/examples/counter_plugin/README.md)
for a source-run command and
the complete packaging flow.

## Features

| | Feature | What it provides |
|:--:|---|---|
| 🧩 | Typed protocol | Dataclass models for registration, commands, and key, touch, dial, device, application, and settings events. |
| 🧭 | Precise validation | Malformed payloads report the event name and exact JSON field path that failed validation. |
| 🎛️ | Action runtime | One action instance per Stream Dock context, declarative UUID registration, and automatic lifecycle dispatch. |
| 🔌 | WebSocket transport | Registration, message parsing, command serialization, logging, and graceful shutdown. |
| 🗃️ | Typed settings | Pluggable codecs for action settings, global settings, and Property Inspector messages. |
| 🖥️ | Property Inspector | A versioned, dependency-free JavaScript client with connection state, events, settings helpers, and queued startup messages. |
| 🧰 | Plugin services | Start and stop plugin-owned background services in a predictable order. |
| 📦 | Distribution tooling | A CLI resource copier, PyInstaller example, package verification, CI, and Trusted Publishing workflow. |
| 🛡️ | Forward compatibility | Unknown but valid events can be preserved as `UnknownStreamDockEvent` instead of breaking the plugin. |

## How it works

```mermaid
flowchart LR
    App["MiraBox Stream Dock<br>Windows"] <-->|"WebSocket · JSON"| Boundary["Typed Stream Dock boundary"]
    Boundary --> Runtime["StreamDockRuntime<br>keyed-serial dispatcher"]
    Registry["ActionRegistry<br>UUID → Action class"] --> Runtime
    Runtime --> Actions["Action instances<br>one per context"]
    PI["Property Inspector<br>HTML / JavaScript"] <-->|"settings and messages"| App
    Client["MiraBoxPropertyInspector<br>browser client"] --> PI
```

Stream Dock starts the packaged plugin executable with the WebSocket port,
plugin UUID, registration event, and application metadata. `run_plugin_cli()`
parses those arguments, while `create_stream_dock_application()` composes the
typed boundary and runtime that register the plugin and route incoming events.

## Protocol basis

This package is an independent, typed Python implementation of the WebSocket /
JSON plugin API published by MiraBox. The primary upstream sources are:

- the [official StreamDock Plugin SDK repository](https://github.com/MiraboxSpace/StreamDock-Plugin-SDK),
  including its [Python template](https://github.com/MiraboxSpace/StreamDock-Plugin-SDK/tree/main/SDPythonSDK);
- the official [registration procedure](https://sdk.key123.vip/en/guide/registration.html),
  [received events](https://sdk.key123.vip/en/guide/events-received.html), and
  [events sent](https://sdk.key123.vip/en/guide/events-sent.html) reference;
- the official [`manifest.json` reference](https://sdk.key123.vip/en/guide/manifest.html)
  and [Property Inspector guide](https://sdk.key123.vip/en/guide/property-inspector.html);
- the [upstream template overview on DeepWiki](https://deepwiki.com/MiraboxSpace/StreamDock-Plugin-SDK)
  for secondary, generated explanations of the repository;
- the [Space Platform](https://space.key123.vip/) for publishing completed
  Stream Dock plugins.

The local [protocol map](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/PROTOCOL.md)
connects each supported wire event
and command to its Python model or helper and calls out behavior verified in
Stream Dock but not currently listed in the upstream event reference. When the
published documentation and observed runtime behavior differ, tests record the
behavior implemented by this SDK.

## Development

<details>
<summary>Source installation, CI checks and benchmarks</summary>

To work on the SDK from source:

```bash
git clone https://github.com/Nekit678/MiraboxStreamDockSDK.git
cd MiraboxStreamDockSDK
python -m venv .venv
```

<details>
<summary><strong>Windows PowerShell</strong></summary>

```powershell
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

</details>

<details>
<summary><strong>Linux / WSL</strong></summary>

```bash
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

</details>

Install the development dependencies and Node.js 22, then run the same checks as CI:

```bash
node --test tests/property_inspector.test.js
python -m unittest discover -s tests -v
PYTHONPATH=examples/counter_plugin/src \
  python -m unittest discover -s examples/counter_plugin/tests -v
PYTHONPATH=examples/background_service/src \
  python -m unittest discover -s examples/background_service/tests -v
PYTHONPATH=examples/batched_settings/src \
  python -m unittest discover -s examples/batched_settings/tests -v
python -m compileall -q src tests scripts examples
ruff check src tests scripts examples
ruff format --check src tests scripts examples
PYTHONPATH=src python scripts/benchmark_runtime_scheduler.py --check
PYTHONPATH=src python scripts/benchmark_runtime_scheduler.py --callback-delay 0 --check --json
PYTHONPATH=src python -m scripts.benchmark_command_latency --include-async-settings
PYTHONPATH=src python -m scripts.benchmark_settings_copies
PYTHONPATH=src python -m scripts.benchmark_runtime_workload --mode mixed --repeats 3 --check
PYTHONPATH=src python -m scripts.benchmark_runtime_workload --mode soak --soak-seconds 120
python -m mypy
python -m build
python scripts/verify_distribution.py dist
python scripts/verify_wheel_typing.py dist
python -m twine check dist/*
```

The dedicated performance job runs this full matrix on Ubuntu 24.04 with
CPython 3.13.11. The `runtime-scheduler-benchmark` artifact retains every JSON
result, stderr log and shared revision/runner/dependency metadata for 90 days.
Later measurements still run after a failed benchmark, and artifacts upload
even when the job fails.

| Measurement | Scenarios | Result file |
| --- | --- | --- |
| Scheduler gate | Sequential/keyed, 1/4/16/64 contexts, delayed callbacks; coalescing and blocked hot context at pending limits 1/4/16/64 | `results.json` |
| Zero-delay scheduler | The same context matrix with separate short-callback budgets | `scheduler-zero-delay.json` |
| Command latency | Sync/async commands and sync/async settings, eight batches each | `command-latency.json` |
| Settings copies | Small/wide/nested settings, four operations, 31 timing samples each | `settings-copies.json` |
| Mixed load | Both schedulers with zero/delayed callbacks, 80% hot context, key/settings events and lifecycle/global/unknown barriers; throughput/p95/p99 gates | `mixed-load.json` |
| Memory soak | Both schedulers, 120 seconds each after warmup, 64 B/4 KiB/64 KiB payload strings | `memory-soak.json` |

Mixed load checks context FIFO, exclusive barriers, complete acknowledgement and
queue count/byte bounds. It measures the typed queue/pump/scheduler path with
synthetic callbacks, excluding parsing, action management, commands and device
I/O. Mixed timing uses the sample at the median duration of three runs per scenario;
ordering and bounds must pass in every run. Short callbacks and an 80% hot context
can make worker handoff more expensive than the available parallelism, so these
budgets cap regression without requiring a speedup:

| Workload | Minimum keyed/sequential throughput | Maximum keyed callback-start p95 / p99 |
| --- | --- | --- |
| Zero delay, 1/4/16/64 contexts | 0.15 | 15 ms / not gated |
| Mixed 80% hot, zero delay | 0.40 | 75 ms / 100 ms |
| Mixed 80% hot, 0.1 ms delay | 0.55 | 150 ms / 175 ms |

Both scripts report comparisons in JSON and return a failure with `--check`
when a budget is exceeded. Delayed independent-context budgets remain unchanged.
The [accounting comparison](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/benchmarks/runtime_scheduler_accounting.json)
records local before/after measurements used to set these bounds with runner headroom.

Memory runs keep the runtime alive between batches without retaining
callback latency history. Every five seconds, after drain and garbage collection,
they sample Linux RSS, tracemalloc retained/peak bytes and released queue bytes;
initial/final samples and retained-memory growth are included. Workload totals
include the reported warmup events; sample elapsed times start after warmup.
RSS is `null` outside Linux. Memory growth has no CI threshold; scheduler timing
budgets and workload invariants are enforced.
These synthetic measurements do not establish device throughput or rule out
longer-term memory leaks. Increase `--soak-seconds` for longer local runs.

The [PERF-04 baseline](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/benchmarks/command_latency_baseline.json) records
slow-sender command p95/p99, occupied workers, input latency and settings snapshot
latency before and after async persistence. These are small synthetic samples
through real queues, the event pump, scheduler and writer, with a controlled
sender; they exclude device I/O and incoming JSON decoding. The benchmark
measures blocking without imposing a machine-dependent timing gate.

The [PERF-05 baseline](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/docs/benchmarks/settings_copies_baseline.json) records
settings latency, per-call retained/peak memory and profiled clone counts for
small, wide and nested objects. Global snapshots and replay make one deep copy;
the default runtime registry reuses the context manager's isolated settings,
so parsing through action creation makes two copies. Custom registry and action
decoder overrides retain their existing path. Timing, memory and profiling run
separately; JSON text decoding, device I/O and callbacks are excluded, and no
timing gate applies.

The test suite uses fake connections and protocol messages; it does not require
a running Stream Dock instance. CI runs the SDK on Linux and Windows across all
supported Python versions.

Mypy follows imports across the SDK and all three examples. CI also checks the
generated project and builds and validates all four bundles on Windows. The wheel
typing check installs the built package and pinned mypy in a temporary virtual
environment outside the checkout. It checks consumer fixtures, rejects invalid
calls, guards against `Any`, and verifies JSON stubs and public runtime type
hints. Private JSON container implementation typing is deferred behind the
checked `json_types.pyi` boundary. This check needs package-index access to
install mypy and the wheel's dependencies.

Contributions are welcome. Please read
[CONTRIBUTING.md](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/CONTRIBUTING.md)
before
submitting a change, and include the Stream Dock version and a regression test
when changing observed protocol behavior.

</details>

## Releasing

Releases are built from version tags, published to PyPI through Trusted
Publishing, and attached to a generated GitHub Release. The required one-time
configuration and release checklist are documented in
[RELEASING.md](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/RELEASING.md).

## License

Distributed under the
[MIT License](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/main/LICENSE).

---

<div align="center">
  Built for reusable Python plugins on MiraBox Stream Dock.
</div>
