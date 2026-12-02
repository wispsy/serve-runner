# Development and releases

Use CPython 3.14+ and uv. Runtime dependencies are empty; the existing uv_build backend builds the package. Tests use standard-library unittest.

```sh
uv sync --locked
uv run --locked python -W error -m compileall -q src tests scripts
uv run --locked python -W error -m unittest discover -s tests -v
uv build
uv run --locked python scripts/check_distributions.py
```

Run affected tests after behavior changes. Linux/macOS CI runs the relevant suite and both installed artifact smokes. Distribution checks verify name/version/Python/license/dependency metadata, source contents, console entry points and isolated API execution. Installed verification runs outside the checkout with isolated import paths. Resource/crash and application topology workflows retain their own evidence; the optional [workflow qualification](jobs.md) uses a separate development group and retains its receipt in CI.

Manual CI accepts `macos_runner=macos-26-intel` (or `macos-15-intel`) when the standard Arm macOS pool cannot acquire a runner. For example: `gh workflow run ci.yaml --ref main -f macos_runner=macos-26-intel`. This selects a standard hosted runner and runs the same complete checks; ordinary PR/main defaults remain Linux plus `macos-latest`. Record the actual runner/architecture with the receipt. See the [available standard images](https://github.com/actions/runner-images#available-images).

The [optional connectivity profile](connectivity.md) selects its own development group and real Chromium/Firefox engines. Its workflow retains a sanitized scaling/recovery/browser receipt. Manual CI can also run it with `gh workflow run ci.yaml --ref BRANCH -f connectivity_qualification=true`; ordinary source and installed-artifact tests do not require browser tools.

## Release procedure

1. Complete the owning milestone and record tests, source revision and operational limits in its issues/PRs.
2. Obtain explicit release authorization, set the intended package version and update uv.lock/release notes through a reviewed PR. The initial scaffold version does not indicate publication.
3. Verify the existing PyPI publisher matches owner `wispsy`, repository `serve-runner`, workflow `release.yaml` and environment `pypi`.
4. Publish a GitHub release whose tag is exactly `v<package-version>` on a commit belonging to main. This is the publication trigger, not an ordinary merge or tag push.
5. release.yaml checks source/tag identity, tests, builds and independently installs the wheel and source distribution, then publishes those exact artifacts from the pypi job with OIDC. No PyPI API token is used.
6. Verify the registry files, hashes, metadata and installed example; link receipts in the release issue and update the Project. Rehearse rollback before application deployment.

The GitHub pypi environment permits `v*` tags. Publishing and production deployment are separate operations; neither is performed by routine CI. A failed upload requires investigating registry state before retrying. Never silently skip an existing artifact or overwrite a published version.
