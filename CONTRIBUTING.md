# Contributing to MiraBox Stream Dock SDK

Thanks for helping improve the SDK. Changes are most useful when they stay
focused, describe the Stream Dock behavior they address, and include a test at
the wire-message or public-API boundary.

## Before opening an issue

- Check the existing issues for the same problem or proposal.
- Confirm whether the behavior belongs to this Python SDK, the Stream Dock
  application, or a plugin's own code.
- Remove credentials, private URLs, personal data, and unrelated log output from
  reproductions.

For protocol bugs, include the `mirabox-stream-dock-sdk`, Python, operating
system, and Stream Dock versions. A minimal incoming JSON message or expected
outgoing command is especially helpful.

## Development setup

```bash
git clone https://github.com/Nekit678/MiraboxStreamDockSDK.git
cd MiraboxStreamDockSDK
python -m venv .venv
```

Activate the environment and install the editable package:

```bash
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

Use `.venv\Scripts\Activate.ps1` on Windows or `source .venv/bin/activate` on
Linux and WSL.

## Making changes

- Keep public behavior compatible unless the change is intentional and
  documented.
- Export supported public objects from `mirabox_sdk` and add type annotations.
- Preserve unknown protocol events and fields where that improves forward
  compatibility without weakening validation for known messages.
- Add a regression test for bug fixes and observable behavior changes.
- Keep the quick starts in `README.md` and `README.ru.md` and the SDK references
  in `docs/REFERENCE.md` and `docs/REFERENCE.ru.md` in sync. Update
  `docs/PROTOCOL.md` and `CHANGELOG.md` when their documented behavior changes.
- Do not commit build output, virtual environments, debug logs, or a copied
  plugin executable.

### Protocol changes

Use the [protocol map and current implementation links](docs/PROTOCOL.md) to
locate the production boundary and runtime. The former migration and parity
documents described removed implementations; current internal tests live under
`tests/internal` and `tests/internal/runtime`.

Compare proposed protocol changes with the
[official documentation](https://sdk.key123.vip/en/) and the
[official templates](https://github.com/MiraboxSpace/StreamDock-Plugin-SDK).
If runtime behavior differs from the published reference, state the exact
Stream Dock version used for verification and capture the observed wire shape
in a test.

## Checks

Run the narrowest relevant tests while developing. Before opening a pull
request, install Node.js 22 and run the complete local suite:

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
python -m mypy
python -m build
python scripts/verify_distribution.py dist
python scripts/verify_wheel_typing.py dist
python -m twine check dist/*
```

Windows CI builds and validates Counter, Heartbeat, Batched Settings and a
generated plugin. The tests run without Stream Dock. The full
[performance matrix](README.md#development) includes both scheduler delays,
mixed load, command latency, settings copies and a two-minute soak per scheduler.

`verify_wheel_typing.py` installs the wheel and pinned mypy in a temporary
environment outside the checkout, so it needs package-index access. Its
consumer fixtures include invalid calls guarded by `warn_unused_ignores` and
expressions guarded by `disallow_any_expr`. Keep `json_types.pyi` consistent
with its runtime module; the same check runs `mypy.stubtest` and resolves public
annotations with `get_type_hints()`.

Keep the development checklists in `README.md` and `README.ru.md` and the
release checklist in `RELEASING.md` aligned with `.github/workflows/ci.yml` and
`.github/workflows/release.yml`, including both source and wheel typing checks.

For scheduler or queue-prefetch changes, also run the current performance gate:

```bash
PYTHONPATH=src python scripts/benchmark_runtime_scheduler.py \
  --events 10000 --repeats 3 --callback-delay 0.0001 \
  --workers 4 --pending-limit 64 --coalescing-events 512 \
  --coalescing-pending-limits 1,4,16,64 --check --json
```

CI runs this command in a separate `performance` job on Ubuntu 24.04 with
CPython 3.13.11 for pull requests, pushes to `main` and manual runs. The
`runtime-scheduler-benchmark` artifact is retained for 90 days and uploaded even
when the gate fails. It contains `results.json`, `diagnostics.log`,
`environment.json` (source revision, SDK/Python/platform, GIL and runner image),
`dependencies.json` and `cpu.txt`. Diagnostics also appear in the step log.
A budget violation fails the job; use the artifact to inspect the measurements
and runner rather than ignoring failures.

The command keeps the benchmark's existing budgets and takes the median of
three scheduler runs. Throughput budgets compare keyed scheduling with the
sequential reference measured in the same run; latency limits remain absolute.
The OS label and Python patch version are fixed, while hosted runner hardware
and image updates are recorded for interpreting timing variation.

The [QA-01 local baseline](docs/benchmarks/runtime_scheduler_baseline.json)
records the full report, command and environment from source revision
`73209b8fbca2a0747ecfff5c629eb5e7bcf6ee17`, before this CI change. It was measured
on WSL2 with CPython 3.13.11 and is a reference for subsequent runtime changes.
Compare results from matching environments; the first GitHub Actions artifact
establishes the hosted runner baseline. This job uses the existing scenarios;
add further coverage with the tasks that change the corresponding behavior.

The benchmark compares sequential and keyed scheduling in the current runtime
and measures dial-rotation coalescing at different pending limits. Its skewed-load scenario
holds one hot context blocked behind a burst and requires another context to
start within 100 ms, reporting source and scheduler occupancy and checking
their configured bounds. All scenarios use typed
events and in-process fakes; they do not require Stream Dock or a device.

## Pull requests

Describe the user-visible outcome, the reason for the change, and the checks
you ran. Keep unrelated refactors out of the same pull request. If a change is
not covered by automated tests, explain the manual verification and remaining
risk.
