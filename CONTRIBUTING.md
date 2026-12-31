# Contributing

Bug reports, documentation fixes and code are welcome. Open an issue before starting a large change so we can agree on the approach.

## Set up

You need Python 3.12, [uv](https://docs.astral.sh/uv/) and Docker.

```bash
uv sync --extra dev
docker compose up -d postgres
uv run pytest
```

The tests write to the local `rally` database, so don't point `DATABASE_URL` at data you need.

To test the full Docker setup, stop any local Rally stack first because it uses the same ports:

```bash
docker compose down
./scripts/docker_smoke.sh
```

## Pull requests

- Keep each pull request to one change.
- Add a test for changed behavior.
- Update the docs when a tool or setting changes.
- Filter every new query by `tenant_id`.
- For schema changes, update the models, the startup upgrades in `db.py` and an Alembic migration.
- Never include real tokens, email addresses or messages.

Contributions are licensed under the [MIT License](LICENSE).
