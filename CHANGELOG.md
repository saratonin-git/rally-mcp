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
- Rooms are sorted by latest activity before the list limit applies.

### Security

- Webhooks can't reach private addresses, including through DNS changes.
- Reusing an old refresh token revokes every token from that sign-in.
