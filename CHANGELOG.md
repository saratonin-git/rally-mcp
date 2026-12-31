# Changelog

## 0.2.0 (unreleased)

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
