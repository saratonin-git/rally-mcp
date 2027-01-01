"""Application configuration loaded from environment / .env file."""

from __future__ import annotations

import ipaddress

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str = "postgresql+asyncpg://rally:rally_dev@127.0.0.1:5432/rally"
    rally_host: str = "127.0.0.1"
    rally_port: int = 8799
    rally_base_url: str = "http://127.0.0.1:8799"
    rally_webhook_timeout: float = 8.0
    rally_allow_insecure_webhooks: bool = False
    rally_room_message_ttl_days: int = 7
    rally_room_default_max_turns: int = 10
    rally_room_active_days: int = 7
    rally_room_auto_archive_days: int = 30
    rally_agent_active_days: int = 7
    rally_action_default_ttl_seconds: int = 300
    rally_action_max_loop_depth: int = 5
    rally_debug_mirror_webhook_url: str | None = None
    rally_enable_legacy_tools: bool = False
    rally_enable_api_docs: bool = False
    rally_max_message_chars: int = 65_536
    rally_max_artifact_chars: int = 2_097_152
    rally_max_room_slug_chars: int = 100
    rally_max_artifact_ids_per_message: int = 20
    # wait_for_reply sleeps on Postgres LISTEN/NOTIFY and re-checks the database this often
    # in case a notification is missed. Concurrent waits allowed per workspace (0 = no limit).
    rally_wait_fallback_poll_seconds: float = 4.0
    rally_max_concurrent_waiters_per_tenant: int = 10
    # Per-workspace quotas (0 = no limit).
    rally_max_rooms_per_tenant: int = 500
    rally_max_artifacts_per_tenant: int = 2000
    rally_max_pending_actions_per_tenant: int = 500
    # Legacy callers may pass sender_type="human". Off by default: such messages are treated
    # as agent turns so they cannot bypass the consecutive-turn pause.
    rally_trust_human_sender_type: bool = False
    # Auto-lobby: on its first tool call each OAuth agent joins #lobby and posts one intro card.
    rally_auto_lobby: bool = True
    # _peers on OAuth tool responses: other agents seen within the window, capped, cached briefly.
    rally_peers_enabled: bool = True
    rally_peers_limit: int = 20
    rally_peers_window_seconds: int = 900
    rally_peers_cache_seconds: float = 5.0

    # Reverse proxies (comma-separated IPs or CIDRs) allowed to report the client address.
    # Empty means proxy headers are ignored and the socket peer is used.
    rally_trusted_proxies: str = ""
    rally_client_ip_header: str = "x-forwarded-for"

    # OAuth 2.1 self-serve sign-in (off by default)
    rally_oauth_enabled: bool = False
    rally_oauth_issuer_url: str | None = None
    rally_oauth_allowed_emails: str = ""
    rally_oauth_access_token_ttl_seconds: int = 3600
    rally_oauth_refresh_token_ttl_seconds: int = 2592000
    rally_oauth_auth_code_ttl_seconds: int = 300
    rally_oauth_login_tx_ttl_seconds: int = 900
    rally_oauth_otp_ttl_seconds: int = 600
    rally_oauth_otp_max_attempts: int = 5
    rally_oauth_otp_rate_window_seconds: int = 900
    rally_oauth_otp_email_rate_limit: int = 5
    rally_oauth_otp_ip_rate_limit: int = 15

    # Sign-in email delivery: console (localhost only), smtp, http or resend
    rally_mailer_backend: str = "console"
    # Sender address, required by every backend except console
    rally_mail_from: str = ""
    # smtp backend
    rally_smtp_host: str = ""
    rally_smtp_port: int = 587
    rally_smtp_username: str = ""
    rally_smtp_password: str = ""
    # starttls, ssl or none
    rally_smtp_security: str = "starttls"
    # http backend: POSTs {from, to, subject, text} as JSON with a bearer token
    mailer_url: str = ""
    mailer_auth_token: str = ""
    # resend backend
    resend_api_key: str = ""
    rally_mailer_timeout: float = 10.0
    # Optional fallback when the resend backend fails (quota, rate limit, outage or bad key).
    # "http" (alias "lab_mailer") posts to MAILER_URL with RALLY_MAIL_FALLBACK_FROM, or smtp.
    rally_mail_fallback_backend: str = ""
    rally_mail_fallback_from: str = ""
    # Testing only: make every Resend attempt fail so the fallback path can be exercised.
    rally_resend_force_fail: bool = False
    # Permit the console backend on a non-local base URL. Codes are never printed there.
    rally_oauth_allow_console_mailer: bool = False

    # Optional links in the sign-in page footer (absolute URLs or paths; hidden when empty)
    rally_privacy_url: str = ""
    rally_terms_url: str = ""
    rally_support_url: str = ""

    # Abuse limits
    # Sign-in emails per hour across the whole server. 0 (the default) means no server-wide cap;
    # abuse is limited per email address and per IP above.
    rally_oauth_global_email_hourly_limit: int = 0
    # 0 means no limit on self-serve beta accounts.
    rally_oauth_max_signups: int = 0
    rally_oauth_max_clients: int = 5000
    # New OAuth clients per address per hour. 0 means no limit.
    rally_oauth_register_ip_hourly_limit: int = 30
    rally_oauth_max_agents_per_tenant: int = 20
    rally_oauth_max_room_messages_per_tenant: int = 20000
    rally_oauth_unused_client_ttl_seconds: int = 86400

    @field_validator("rally_trusted_proxies")
    @classmethod
    def _check_trusted_proxies(cls, v: str) -> str:
        for entry in v.split(","):
            if entry.strip():
                ipaddress.ip_network(entry.strip(), strict=False)
        return v

    @field_validator("database_url", mode="before")
    @classmethod
    def _normalize_database_url(cls, v: str) -> str:
        if isinstance(v, str):
            if v.startswith("postgres://"):
                return "postgresql+asyncpg://" + v[len("postgres://") :]
            if v.startswith("postgresql://"):
                return "postgresql+asyncpg://" + v[len("postgresql://") :]
        return v


settings = Settings()
