"""Bearer-token authentication for agent HTTP APIs."""

from __future__ import annotations

import hmac
from typing import Optional, Tuple


def extract_bearer_token(authorization_header: Optional[str]) -> Optional[str]:
    if not authorization_header:
        return None
    parts = authorization_header.strip().split(None, 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return None
    token = parts[1].strip()
    return token or None


def check_auth(
    authorization_header: Optional[str],
    expected_token: str,
    require_auth: bool,
) -> Tuple[bool, str]:
    """
    Return (ok, error_message).
    When require_auth is False, always ok (lab mode).
    """
    if not require_auth:
        return True, ""
    if not expected_token:
        return False, "server auth_token is not configured"
    provided = extract_bearer_token(authorization_header)
    if not provided:
        return False, "missing or invalid Authorization Bearer token"
    if not hmac.compare_digest(provided, expected_token):
        return False, "invalid token"
    return True, ""
