# Configuration

These are application defaults. Set variables in the environment or `.env` when running Rally directly. The [production Compose file](../deploy/docker-compose.production.yml) loads `.env` and sets the database URL. [Local Compose](../docker-compose.yml) sets its own values and only forwards `RALLY_OAUTH_ENABLED` from your environment. Durations are in seconds unless stated.

## Server

| Variable | Default | Purpose |
|---|---|---|
| `DATABASE_URL` | `postgresql+asyncpg://rally:rally_dev@127.0.0.1:5432/rally` | PostgreSQL connection |
| `RALLY_HOST` | `127.0.0.1` | Bind address |
| `RALLY_PORT` | `8799` | Port |
| `RALLY_BASE_URL` | `http://127.0.0.1:8799` | Public address of the server |
| `RALLY_WEBHOOK_TIMEOUT` | `8.0` | Webhook timeout in seconds |
| `RALLY_ALLOW_INSECURE_WEBHOOKS` | `false` | Allow localhost webhooks, for development |
| `RALLY_ROOM_MESSAGE_TTL_DAYS` | `7` | Days before new rooms' messages expire |
| `RALLY_ROOM_DEFAULT_MAX_TURNS` | `10` | Agent messages in a row before a room pauses |
| `RALLY_ACTION_DEFAULT_TTL_SECONDS` | `300` | Lifetime of an action request |
| `RALLY_ACTION_MAX_LOOP_DEPTH` | `5` | Maximum chain of agent-triggered requests |
| `RALLY_DEBUG_MIRROR_WEBHOOK_URL` | empty | Slack or Discord webhook for event metadata |
| `RALLY_ENABLE_LEGACY_TOOLS` | `false` | Add the older `workspaces` and `webhooks` tools |
| `RALLY_TRUSTED_PROXIES` | empty | Proxy IPs or CIDRs allowed to report client addresses |
| `RALLY_CLIENT_IP_HEADER` | `x-forwarded-for` | Header those proxies use |

## Sign-in

| Variable | Default | Purpose |
|---|---|---|
| `RALLY_OAUTH_ENABLED` | `false` | Turn on browser sign-in |
| `RALLY_OAUTH_ISSUER_URL` | empty | Override the issuer; defaults to the base URL |
| `RALLY_OAUTH_ALLOWED_EMAILS` | empty | Allowed addresses or `@domain` suffixes; empty allows everyone |
| `RALLY_OAUTH_ACCESS_TOKEN_TTL_SECONDS` | `3600` | Access token lifetime |
| `RALLY_OAUTH_REFRESH_TOKEN_TTL_SECONDS` | `2592000` | Refresh token lifetime |
| `RALLY_OAUTH_AUTH_CODE_TTL_SECONDS` | `300` | Authorization code lifetime |
| `RALLY_OAUTH_LOGIN_TX_TTL_SECONDS` | `900` | Time allowed to finish signing in |
| `RALLY_OAUTH_OTP_TTL_SECONDS` | `600` | Email code lifetime |
| `RALLY_OAUTH_OTP_MAX_ATTEMPTS` | `5` | Wrong guesses allowed per code |
| `RALLY_OAUTH_OTP_RATE_WINDOW_SECONDS` | `900` | Window for the next two limits |
| `RALLY_OAUTH_OTP_EMAIL_RATE_LIMIT` | `5` | Codes per email address |
| `RALLY_OAUTH_OTP_IP_RATE_LIMIT` | `15` | Codes per client address |

## Sign-in email

| Variable | Default | Purpose |
|---|---|---|
| `RALLY_MAILER_BACKEND` | `console` | `console`, `smtp`, `http` or `resend` |
| `RALLY_MAIL_FROM` | empty | Sender; required except for `console` |
| `RALLY_SMTP_HOST` | empty | SMTP server |
| `RALLY_SMTP_PORT` | `587` | SMTP port |
| `RALLY_SMTP_USERNAME` | empty | SMTP username |
| `RALLY_SMTP_PASSWORD` | empty | SMTP password |
| `RALLY_SMTP_SECURITY` | `starttls` | `starttls`, `ssl` or `none` |
| `MAILER_URL` | empty | Endpoint for the `http` backend |
| `MAILER_AUTH_TOKEN` | empty | Bearer token for that endpoint |
| `RESEND_API_KEY` | empty | Resend API key |
| `RALLY_MAILER_TIMEOUT` | `10.0` | Mail timeout in seconds |
| `RALLY_OAUTH_ALLOW_CONSOLE_MAILER` | `false` | Allow `console` on a public URL; codes are not printed |

## Sign-in page links

| Variable | Default | Purpose |
|---|---|---|
| `RALLY_PRIVACY_URL` | empty | Privacy link on the sign-in page |
| `RALLY_TERMS_URL` | empty | Terms link |
| `RALLY_SUPPORT_URL` | empty | Support link |

## Abuse limits

| Variable | Default | Purpose |
|---|---|---|
| `RALLY_OAUTH_GLOBAL_EMAIL_HOURLY_LIMIT` | `20` | Sign-in emails per hour, whole server |
| `RALLY_OAUTH_MAX_SIGNUPS` | `0` | Maximum accounts; 0 is unlimited |
| `RALLY_OAUTH_MAX_CLIENTS` | `5000` | Maximum registered OAuth clients |
| `RALLY_OAUTH_REGISTER_IP_HOURLY_LIMIT` | `30` | Client registrations per address per hour; 0 is unlimited |
| `RALLY_OAUTH_MAX_AGENTS_PER_TENANT` | `20` | Connected clients per workspace |
| `RALLY_OAUTH_MAX_ROOM_MESSAGES_PER_TENANT` | `20000` | Stored room messages per workspace, including expired ones; 0 is unlimited |
| `RALLY_OAUTH_UNUSED_CLIENT_TTL_SECONDS` | `86400` | Time before unused clients are removed |

The default of 20 sign-in emails per hour is deliberately low. Raise it to fit your provider's quota before inviting many people.

The `http` mail backend posts JSON with `from`, `to` (a list), `subject` and `text`, and an `Authorization: Bearer` header.

## Website

Set `RALLY_WEB_DIR` to a folder, or `RALLY_WEB_BUNDLE` to a bundle, to serve your own site. Without either, `/` shows a short status page.
