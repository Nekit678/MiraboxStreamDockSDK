# Releasing MiraBox Stream Dock SDK

Releases are built and published by `.github/workflows/release.yml` when a tag
matching `v*.*.*` is pushed. The workflow verifies the version, runs the release checks on Linux with Python 3.11,
builds the wheel and source archive, publishes them to PyPI with Trusted
Publishing, and creates a GitHub Release with the distributions attached.

## One-time PyPI setup

Create the `mirabox-stream-dock-sdk` project, or a pending Trusted Publisher, on
PyPI with these values:

- PyPI project name: `mirabox-stream-dock-sdk`
- GitHub owner: `Nekit678`
- GitHub repository: `MiraboxStreamDockSDK`
- Workflow filename: `release.yml`
- Environment name: `pypi`

Create a GitHub environment named `pypi` as well. Requiring approval for that
environment is recommended so a pushed tag cannot publish without review. No
long-lived PyPI token is required.

## Preparing a release

1. Choose a [PEP 440](https://packaging.python.org/en/latest/specifications/version-specifiers/)
   version compatible with a `vMAJOR.MINOR.PATCH` Git tag.
2. Update `project.version` in `pyproject.toml` and `__version__` in
   `src/mirabox_sdk/__init__.py`.
3. Move the relevant entries from `[Unreleased]` into a dated version section
   in `CHANGELOG.md` when the release date is known. Add comparison links.
4. Install Node.js 22 and run the complete verification suite:

   ```bash
   python -m pip install -e ".[dev]"
   python scripts/verify_version.py --tag v0.5.0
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

5. Commit and merge the release changes into `main`. Wait for CI on the exact
   commit you intend to tag. Check the Python 3.11–3.14 matrix, performance
   budgets, installed wheel and all four Windows bundles. The tag workflow
   does not repeat those matrix, benchmark or Windows jobs.
6. Confirm the PyPI publisher and environment approval rules. The two publish
   jobs consume the same verified artifact independently. Approval for PyPI
   does not gate creation of the GitHub Release.

## Publishing

Create the tag from the verified `main` commit and push it:

```bash
git tag -a v0.5.0 -m "Release v0.5.0"
git push origin v0.5.0
```

`scripts/verify_version.py` rejects a tag that does not exactly match both
version declarations. Do not move or reuse a tag after publishing; prepare a
new patch release instead.

## Verification after publishing

1. Confirm that every job in the Release workflow completed successfully.
2. Confirm that the GitHub Release contains one wheel and one source archive.
3. Confirm that PyPI shows the expected version and renders the README without
   errors.
4. Test installation in a clean environment:

   ```bash
   python -m venv release-check
   release-check/bin/python -m pip install mirabox-stream-dock-sdk==0.5.0
   release-check/bin/mirabox-sdk copy-property-inspector release-check/pi
   ```

   On Windows, use `release-check\Scripts\python.exe` and
   `release-check\Scripts\mirabox-sdk.exe`.
