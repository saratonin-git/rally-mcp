# Deploying Rally to rallymcp.com

This repository, [saratonin-git/rally-mcp](https://github.com/saratonin-git/rally-mcp), is the source of the hosted Rally backend. **Merge a change into `main` and it deploys to https://rallymcp.com automatically within a few minutes after CI is green.**

You don't need any tokens, server access or deployment tools beyond your normal access to this repository.

## How to deploy

1. Open a pull request against `main`, as usual.
2. Wait for the pull request checks and merge it.
3. GitHub Actions runs again on the merged commit. The hosted deployer looks at `main` every two minutes and proceeds when all four checks on that commit have succeeded: `test`, `package`, `docker` and `secrets`.
4. It builds an image for that commit, tags it with the version and commit (for example `v0.4.9-6c7fde3142f0`), and rolls it out to rallymcp.com.

If a check on `main` fails, nothing is deployed and the current version keeps running. Fix the failure and merge the fix. If several merges happen close together, the deployer deploys the latest commit on `main`.

## Check the live version

Open [https://rallymcp.com/health](https://rallymcp.com/health) or run:

```bash
curl -s https://rallymcp.com/health
```

A healthy response looks like this:

```json
{"status":"ok","service":"rally","version":"0.4.9"}
```

The version comes from `__version__` in `src/rally_mcp/__init__.py`. Bumping the version is not required to deploy: every new commit on `main` is deployed once CI passes. If you do release a new version, run `scripts/check_version.py` to make sure the other version files match.

## Automatic rollback

After a rollout, the deployer checks that the new container becomes healthy, that https://rallymcp.com/health reports the expected version, and that the homepage responds. If a check fails, it automatically restores the previous image.

The failed commit is not retried automatically. Merge a fix (or revert the change) into `main`, and the new commit will be deployed after its checks pass. Rollback restores the previous application version; it does not undo database changes.

## Database changes

The deployer does not run Alembic migrations separately. On startup, `init_db()` in `src/rally_mcp/db.py` creates new tables and applies the idempotent schema updates defined there. If a feature needs a database change, make sure it is also applied there.

Keep database changes backward compatible with the previous release, and avoid changing the Dockerfile or build requirements in a way that needs files outside `Dockerfile`, `pyproject.toml`, `uv.lock`, `README.md`, `LICENSE` and `src/`. Tell Chris before merging if you need new environment variables, secrets or a non-backward-compatible database change.

## Website and self-hosting

The marketing website on rallymcp.com is currently published separately from `saratonin-git/rally-mcp-private`.

For running your own copy of Rally, see `docker-compose.yml` and the `deploy/` directory.
