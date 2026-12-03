# v0.1 developer qualification

This is the initial foundation qualification baseline, not a production or publication claim. Subsequent feature changes have their own tests and milestones. The first stable package release is 1.0.0; this guide preserves the earlier foundation review.

## Reproduce

```sh
uv sync --locked
uv run --locked python -W error -m unittest discover -s tests -v
uv build
uv run --locked python scripts/check_distributions.py
```

The distribution check builds isolated installations of both the wheel and source archive outside the checkout. It verifies name/version/Python/license/dependency metadata, the documented API example and console entry point, then runs `test_supervisor.py` from the installed package with isolated import paths. The suite exercises literal subprocess execution, finite restarts, signals, reaping, partial startup and process-group cleanup. Linux/macOS CI runs these same commands. Source and CI receipts belong to the linked qualification issue/PR; a passing earlier source does not qualify a later artifact automatically.

## Release review checklist

- [x] Public exports and documented examples match the foundation API.
- [x] Runtime dependencies remain empty; build tools and reference implementations are development-only.
- [x] Finite capacities, failure behavior and platform limitations are documented.
- [x] Wheel and source installations exercise real runtime behavior and CLI status codes.
- [x] Linux/macOS verification is encoded in CI.
- [x] Installation/rollback uses explicit artifact versions in a fresh environment; retain the existing application stack until deployment qualification.

The [1.0.0 release task](https://github.com/wispsy/serve-runner/issues/34) records the selected source, publication and registry verification separately from this foundation checklist.

A rollback uses the previously verified wheel in a new environment, reruns its smoke, then replaces the service only after success. These ephemeral foundation runtimes provide no durable-state schema migration. Never overwrite a published version.

See [release notes](../CHANGELOG.md), [public behavior](README.md), and [release procedure](development.md).
