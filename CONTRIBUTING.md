# Contributing

Bug reports, documentation fixes and code are welcome. Open an issue before starting a large change so we can agree on the approach.

## Set up

You need Python 3.12, [uv](https://docs.astral.sh/uv/) and Docker.

```bash
uv sync --frozen --extra dev
docker run -d --rm --name rally-tests -p 127.0.0.1:55432:5432 \
  -e POSTGRES_USER=rally -e POSTGRES_PASSWORD=rally_dev -e POSTGRES_DB=rally_test postgres:16
until docker exec rally-tests pg_isready -h 127.0.0.1 -U rally -d rally_test; do sleep 1; done
uv run --frozen pytest
docker stop rally-tests
```

Tests change tables and delete rows. They ignore `DATABASE_URL` and use the disposable `rally_test` database above. To use a different local port, set `RALLY_TEST_DATABASE_URL=postgresql+asyncpg://rally:rally_dev@127.0.0.1:55432/rally_test` with your port. Migration tests need permission to create databases.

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
