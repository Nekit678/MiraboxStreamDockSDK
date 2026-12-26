# Counter example plugin

This directory contains a complete binary Stream Dock plugin built with
`mirabox-stream-dock-sdk`. Each key press increments a persisted counter, and
its Property Inspector can reset the value.

The example demonstrates:

- an `ActionRegistry` and one action instance per Stream Dock context;
- persistent action settings;
- asynchronous key title updates with a completion callback;
- Property Inspector messages in both directions;
- a `.sdPlugin` manifest and assets;
- PyInstaller packaging and isolated behavior tests.

## Saving and displaying the count

Each press or reset calls `set_settings()` with a one-second monotonic deadline.
The handler waits for the send so the next press sees the committed count.
If the write fails, the previous count stays in place and the handler skips
the title update.

`set_title_async()` has its own one-second deadline. Queue rejection raises
immediately. Once accepted, the command can finish after the handler returns.
`observe_display` checks `exception(timeout=0)` and logs only the error type.
It never waits or accesses action state. A failed title update leaves the
saved count intact. The CLI logs to stderr or, for the windowed executable,
to `~/.mirabox/com.example.counter/plugin.log`.

## Layout

```text
counter_plugin/
├── build.spec                         # PyInstaller configuration
├── src/counter_plugin/                # Python plugin package
├── tests/test_counter_plugin.py       # Tests with public SDK testing helpers
└── com.example.counter.sdPlugin/
    ├── manifest.json                  # Plugin and action metadata
    ├── assets/icon.svg
    └── property-inspector/            # Browser configuration UI
```

## Run from source

From the SDK repository root, install the development environment and refresh
the browser client included in the example:

```bash
python -m pip install -e ".[dev]"
mirabox-sdk copy-property-inspector \
  examples/counter_plugin/com.example.counter.sdPlugin/property-inspector
```

Stream Dock normally supplies the launch arguments. For a protocol-level source
run against a WebSocket server on port `12345`, use:

```bash
PYTHONPATH=examples/counter_plugin/src python -m counter_plugin \
  -port 12345 \
  -pluginUUID com.example.counter \
  -registerEvent registerPlugin \
  -info '{"application":{"language":"en","platform":"windows","platformVersion":"11","version":"2.10"},"colors":{},"devicePixelRatio":1,"devices":[],"plugin":{"uuid":"com.example.counter","version":"0.1.0"}}'
```

The command waits for Stream Dock protocol messages; it is not a standalone UI.

## Production runtime

The example uses `create_stream_dock_application()` directly. The typed
boundary, runtime dispatcher, keyed-serial scheduler, and bounded queues are the
default and require no environment switch. The former experimental runtime and
boundary variables are no longer read.

The runtime-dispatcher path was manually verified on 2026-08-03 with installed
Stream Dock `3.10.203.0701`. Registration, `willAppear`, physical `keyDown`,
`sendToPlugin`, settings/title commands, the `0 → 2 → 0` Counter sequence, and
bounded process/WebSocket shutdown were confirmed.

The public `mirabox_sdk.testing.StreamDockHarness` integration test additionally covers registration,
global-settings, action, outbound-command, acknowledgement, and shutdown flows
deterministically.

## Test

The example tests use `FakeStreamDockSender` for actions and `StreamDockHarness`
for the full application. They require neither Stream Dock nor private SDK
imports:

```bash
PYTHONPATH=examples/counter_plugin/src \
  python -m unittest discover -s examples/counter_plugin/tests -v
```

## Build on Windows

PyInstaller must run on Windows to produce the `.exe` expected by the manifest:

```powershell
python -m pip install "pyinstaller>=6,<7"
python -m PyInstaller --clean --noconfirm examples/counter_plugin/build.spec
Copy-Item dist\CounterPlugin.exe `
  examples\counter_plugin\com.example.counter.sdPlugin\
```

The final bundle must contain `CounterPlugin.exe` at its root because
`manifest.json` declares `"CodePath": "CounterPlugin.exe"`.

## Validate before installing

After copying the executable, validate the complete bundle and compare the
manifest's action UUIDs with the registry loaded by the real bootstrap:

```powershell
$env:PYTHONPATH = "examples/counter_plugin/src"
mirabox-sdk validate-plugin examples/counter_plugin/com.example.counter.sdPlugin `
  --registry counter_plugin.bootstrap:ACTION_REGISTRY
```

From a POSIX shell with an already assembled bundle:

```bash
PYTHONPATH=examples/counter_plugin/src mirabox-sdk validate-plugin \
  examples/counter_plugin/com.example.counter.sdPlugin \
  --registry counter_plugin.bootstrap:ACTION_REGISTRY
```

The command checks manifest fields, declared files, local HTML resources and
the bundled Property Inspector client against the installed SDK, and returns
`1` with diagnostics on errors. The source bundle fails on missing
`CounterPlugin.exe` until built. The validator does not execute or inspect the
binary. Without `--registry`, the UUID comparison with Python is skipped.

## Install locally

Copy the complete `com.example.counter.sdPlugin` directory to:

```text
%APPDATA%\HotSpot\StreamDock\plugins\
```

Restart Stream Dock, then add **Examples → Counter** to a compatible key. Open
the Property Inspector to reset the persisted count.

## Use as a starting point

For a minimal new project with automatically matched UUIDs and resources, use
`mirabox-sdk init-plugin PATH --uuid com.example.plugin --name "My plugin"` and
follow its generated README. See the SDK README's short bundle guide and the
[background service example](../background_service/README.md) for readiness,
cancellation and shutdown handling.

Before turning the example into a new plugin:

1. replace `com.example.counter` and the action UUID everywhere in the Python
   package, manifest, and Property Inspector;
2. update the manifest name, author, description, URL, versions, icons, and
   supported controllers;
3. rename the executable and keep `CodePath` consistent with the PyInstaller
   output;
4. add tests for each new action and any observed protocol behavior.

See the [official manifest reference](https://sdk.key123.vip/en/guide/manifest.html)
and this repository's [protocol map](../../docs/PROTOCOL.md) for the relevant
wire contract.
