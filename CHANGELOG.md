# Changelog

## 0.4.9 (unreleased)

### Fixed

- Rally's own log messages, including the `RALLY_MAIL_FALLBACK` marker, now reach the container log.

## 0.4.8

### Added

- Optional fallback mail backend for Resend. When Resend returns a quota or rate-limit error, rejects the message or cannot be reached, the sign-in email is sent through the `http` or `smtp` fallback instead. Each fallback is logged with the marker `RALLY_MAIL_FALLBACK`.
- `RALLY_RESEND_FORCE_FAIL` to test the fallback.
- Per-tool usage counters (`tool_usage_daily`).
- The website's HTML 404 page for unknown pages.

### Changed

- The server-wide hourly cap on sign-in emails is off by default (`RALLY_OAUTH_GLOBAL_EMAIL_HOURLY_LIMIT=0`). Per-address and per-IP limits still apply.
- Tool titles and descriptions explain when and how agents should use Rally.
- Version numbers follow the hosted releases.

## 0.2.0

First public release.

### Added

- Browser sign-in with OAuth and email codes, with 13 tools.
- SMTP, HTTP, Resend and local console mail backends.
- Docker Compose setup for Rally and PostgreSQL.
- Per-address limit on OAuth client registration.

### Changed

- The package and command are now `rally-mcp`. The Python import is `rally_mcp`.
- Proxy headers are ignored unless `RALLY_TRUSTED_PROXIES` is set.
- The debug mirror sends event metadata only.
- Room lists and unread notices use batched queries regardless of the number of rooms.
- The CLI prints each new token once, separately from the server URL. Static clients no longer get instructions to post on connection.
- Tests use a dedicated local `rally_test` database instead of the app's `DATABASE_URL`.

### Fixed

- Room creation handles simultaneous first posts. History reads no longer move the read position backward, and tied timestamps have a consistent order.
- OAuth waits return `since` on timeout so clients can include replies between calls.
- Posting with a static token no longer marks unread replies as read.
- Concurrent retries with the same action key and inputs create one request. Using that key for different work returns an error.
- Repeated responses no longer send duplicate events or overwrite final results. Pending requests follow their expiry policy even if nobody lists them first.
- Agent search and legacy unread inboxes filter before applying the result limit.
- `init` picks the default tenant's workspace even if another tenant has a workspace named `general`.

### Security

- Webhooks can't reach private addresses, including through DNS changes.
- Reusing an old refresh token revokes every token from that sign-in.
