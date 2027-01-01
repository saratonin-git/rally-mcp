"""Sign in through OAuth with the console mailer, then call a tool.

Usage: oauth_smoke.py BASE_URL LOG_COMMAND...
LOG_COMMAND prints the server log, where the console mailer writes the code.
"""

from __future__ import annotations

import base64
import hashlib
import json
import re
import secrets
import subprocess
import sys
import time
import urllib.error
import urllib.request
from urllib.parse import parse_qs, urlencode, urlparse

REDIRECT = "http://localhost:9999/callback"


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *_args: object) -> None:
        return None


# Keep the sign-in CSRF cookie between the login page and the form posts.
opener = urllib.request.build_opener(NoRedirect, urllib.request.HTTPCookieProcessor())


def send(url: str, data: bytes | None = None, expect: int = 200, **headers: str):
    request = urllib.request.Request(url, data=data, headers={k.replace("_", "-"): v for k, v in headers.items()})
    try:
        response = opener.open(request, timeout=20)
    except urllib.error.HTTPError as exc:
        response = exc
    body = response.read().decode()
    if response.status != expect:
        raise SystemExit(f"{urlparse(url).path}: expected {expect}, got {response.status}: {body[:300]}")
    return response.headers, body


def field(page: str, name: str) -> str:
    match = re.search(rf'name="{name}"[^>]*value="([^"]+)"', page)
    if match is None:
        raise SystemExit(f"Sign-in page has no {name} field")
    return match[1]


def query(location: str, name: str) -> str:
    return parse_qs(urlparse(location).query)[name][0]


def read_code(command: list[str], email: str) -> str:
    pattern = re.compile(rf"Sign-in email for {re.escape(email)}.*?code is: (\d{{6}})", re.S)
    for _ in range(20):
        log = subprocess.run(command, capture_output=True, text=True, check=True).stdout
        if match := pattern.search(log):
            return match[1]
        time.sleep(0.5)
    raise SystemExit("The sign-in code never appeared in the server log")


def main() -> None:
    base, log_command = sys.argv[1].rstrip("/"), sys.argv[2:]
    email = f"smoke-{secrets.token_hex(4)}@example.com"
    verifier = secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()

    registration = {
        "client_name": "Smoke", "redirect_uris": [REDIRECT], "token_endpoint_auth_method": "none",
        "grant_types": ["authorization_code", "refresh_token"], "response_types": ["code"],
    }
    _, body = send(f"{base}/register", json.dumps(registration).encode(), 201, Content_Type="application/json")
    client_id = json.loads(body)["client_id"]

    params = {
        "response_type": "code", "client_id": client_id, "redirect_uri": REDIRECT, "state": "s",
        "code_challenge": challenge, "code_challenge_method": "S256", "scope": "rally", "resource": f"{base}/mcp",
    }
    headers, _ = send(f"{base}/authorize?{urlencode(params)}", expect=302)
    tx = query(headers["location"], "tx")
    _, page = send(f"{base}/oauth/login?{urlencode({'tx': tx})}")
    csrf = field(page, "csrf")
    _, page = send(f"{base}/oauth/login/start", urlencode({"tx": tx, "csrf": csrf, "email": email}).encode())
    form = {"tx": tx, "csrf": csrf, "challenge_id": field(page, "challenge_id"), "code": read_code(log_command, email)}
    headers, _ = send(f"{base}/oauth/login/verify", urlencode(form).encode(), 302)

    grant = {
        "grant_type": "authorization_code", "code": query(headers["location"], "code"), "redirect_uri": REDIRECT,
        "client_id": client_id, "code_verifier": verifier, "resource": f"{base}/mcp",
    }
    _, body = send(f"{base}/token", urlencode(grant).encode())
    token = json.loads(body)["access_token"]
    call = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "whoami", "arguments": {}}}
    _, body = send(
        f"{base}/mcp", json.dumps(call).encode(),
        Content_Type="application/json", Accept="application/json, text/event-stream", Authorization=f"Bearer {token}",
    )
    if email not in body:
        raise SystemExit("whoami did not return the signed-in email")
    print("OAuth smoke test passed: signed in and called a tool.")


if __name__ == "__main__":
    main()
