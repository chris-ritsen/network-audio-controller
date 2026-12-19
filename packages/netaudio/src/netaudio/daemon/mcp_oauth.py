from __future__ import annotations

import hashlib
import re
import secrets
import time
from urllib.parse import urlsplit

from netaudio.common.preferences import read_preferences, save_preference, update_preferences

CLIENTS_PREFERENCE = "mcp_oauth_clients"
LOGIN_SECRET_PREFERENCE = "mcp_login_secret"
PAIRINGS_PREFERENCE = "mcp_oauth_pairings"
PUBLIC_URL_PREFERENCE = "mcp_public_url"
TOKENS_PREFERENCE = "mcp_oauth_tokens"


def read_public_url() -> str | None:
    value = read_preferences().get(PUBLIC_URL_PREFERENCE)
    return value.rstrip("/") if isinstance(value, str) and value else None


def revoke_all() -> int:
    def revoke(preferences: dict) -> int:
        tokens = preferences.get(TOKENS_PREFERENCE)
        count = len(tokens) if isinstance(tokens, dict) else 0
        preferences[TOKENS_PREFERENCE] = {}
        preferences[CLIENTS_PREFERENCE] = {}
        preferences[PAIRINGS_PREFERENCE] = {}
        return count

    return update_preferences(revoke)


def pair(name: str) -> str:
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,47}", name):
        raise ValueError("Use a short lowercase name like laptop or work-chat.")
    code = f"na.{name}.{secrets.token_urlsafe(32)}"

    def create(preferences: dict) -> None:
        now = time.time()
        pairings = preferences.setdefault(PAIRINGS_PREFERENCE, {})
        for expired in [key for key, item in pairings.items() if item["expires_at"] <= now]:
            del pairings[expired]
        if name in pairings:
            raise ValueError(f"{name} already exists. Choose another name or unpair it first.")
        pairings[name] = {"hash": hashlib.sha256(code.encode()).hexdigest(), "expires_at": now + 600}

    update_preferences(create)
    return code


def pairings() -> list[tuple[str, str]]:
    now = time.time()
    return [
        (name, "pending" if "hash" in entry else "connected" if entry.get("connected") else "approved")
        for name, entry in sorted(read_preferences().get(PAIRINGS_PREFERENCE, {}).items())
        if entry["expires_at"] > now
    ]


def unpair(name: str) -> None:
    def remove(preferences: dict) -> None:
        entry = preferences.get(PAIRINGS_PREFERENCE, {}).pop(name, None)
        if entry is None:
            raise ValueError(f"No pairing named {name}.")
        if "id" in entry:
            tokens = preferences.get(TOKENS_PREFERENCE, {})
            for key in [key for key, record in tokens.items() if record.get("pairing") == entry["id"]]:
                del tokens[key]

    update_preferences(remove)


def save_public_url(url: str) -> str:
    parts = urlsplit(url)
    if parts.scheme not in {"http", "https"} or not parts.netloc or parts.query or parts.fragment:
        raise ValueError("The public URL must look like https://example.com")
    normalized = f"{parts.scheme}://{parts.netloc}{parts.path.rstrip('/')}"
    save_preference(PUBLIC_URL_PREFERENCE, normalized)
    return normalized


def set_login_secret(secret: str) -> None:
    if len(secret) < 12:
        raise ValueError("The login secret must be at least 12 characters")
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", secret.encode(), salt, 600_000)
    save_preference(LOGIN_SECRET_PREFERENCE, {"salt": salt.hex(), "hash": digest.hex()})
