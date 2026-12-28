# Repository development contract

- Read `README.md`, the storage implementation, and the directly affected tests before changing behavior.
- Depend only on the public Blind Fate Runtime/Store APIs and psycopg 3. Do not import the kernel's private modules or the compat, bridge, or hooks packages.
- Preserve deterministic replay, canonical record bytes, monotonically increasing offsets, atomic result/checkpoint commits, request idempotency, and format 6 database layout.
- A public signature, error code, SQL schema, audit encoding, or retry behavior change requires compatibility tests and a documented version decision.
- Run the tests against a disposable PostgreSQL 17 database. Each test must use its own random schema. Never point fault tests at production data.
- Run `pytest -q tests -rs`, Ruff check/format, and strict mypy before merging.
- Report changed files, checks, and unverified behavior. Do not claim perfection.
