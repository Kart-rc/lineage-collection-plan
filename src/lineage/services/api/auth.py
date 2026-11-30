"""Bearer JWT / role authentication and XC-5 / XC-1 response redaction (WP-51)."""
from __future__ import annotations

import base64
from copy import deepcopy
from dataclasses import dataclass
import hashlib
import hmac
import json
import math
import re
import time
from typing import Any, Mapping

from .errors import UnauthorizedProblem

PERSONAL_ALLOWED_ROLES: frozenset[str] = frozenset(
    {
        "personal-data",
        "personal_data",
        "pii-reader",
        "data-steward",
        "admin",
    }
)

_FORBIDDEN_SAMPLE_KEYS: frozenset[str] = frozenset(
    {
        "sampleValue",
        "sample_value",
        "samples",
        "sample_values",
    }
)

_ROLE_SPLIT_RE = re.compile(r"[\s,]+")


@dataclass(frozen=True)
class AuthContext:
    """Authenticated principal and role claims extracted from a Bearer credential."""

    subject: str
    roles: frozenset[str]
    authenticated: bool = False

    @property
    def can_view_personal(self) -> bool:
        return bool(self.roles & PERSONAL_ALLOWED_ROLES)


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(segment: str) -> bytes:
    if not isinstance(segment, str) or not segment:
        raise ValueError("Empty base64url segment")
    padded = segment + ("=" * (-len(segment) % 4))
    return base64.urlsafe_b64decode(padded.encode("ascii"))


def encode_hs256_jwt(payload: Mapping[str, Any], secret: str | bytes) -> str:
    """Encode an HS256 JWT using Python stdlib hmac/hashlib (offline-safe)."""
    key = secret.encode("utf-8") if isinstance(secret, str) else bytes(secret)
    header_b64 = _b64url_encode(
        json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":"), sort_keys=True).encode("utf-8")
    )
    payload_b64 = _b64url_encode(
        json.dumps(dict(payload), separators=(",", ":"), sort_keys=True).encode("utf-8")
    )
    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    sig = hmac.new(key, signing_input, hashlib.sha256).digest()
    return f"{header_b64}.{payload_b64}.{_b64url_encode(sig)}"


def _extract_roles_from_claims(claims: Mapping[str, Any]) -> set[str]:
    roles: set[str] = set()
    for claim_key in ("roles", "role", "groups", "scope", "scp"):
        raw = claims.get(claim_key)
        if isinstance(raw, str):
            for token in _ROLE_SPLIT_RE.split(raw.strip()):
                if token:
                    roles.add(token.lower())
        elif isinstance(raw, (list, tuple, set, frozenset)):
            for item in raw:
                if isinstance(item, str) and item.strip():
                    roles.add(item.strip().lower())
    return roles


def _reject_json_constant(value: str) -> Any:
    raise ValueError(f"Non-standard JSON constant {value!r} is not permitted in JWT")


def _parse_jwt_token(
    token: str,
    *,
    jwt_secret: str | bytes | None = None,
    now: float | None = None,
) -> AuthContext:
    parts = token.split(".")
    if len(parts) != 3:
        raise UnauthorizedProblem("Unauthorized", "Malformed JWT bearer token")
    header_b64, payload_b64, sig_b64 = parts
    try:
        header = json.loads(
            _b64url_decode(header_b64).decode("utf-8"),
            parse_constant=_reject_json_constant,
        )
        claims = json.loads(
            _b64url_decode(payload_b64).decode("utf-8"),
            parse_constant=_reject_json_constant,
        )
        sig_bytes = _b64url_decode(sig_b64)
    except Exception as exc:
        raise UnauthorizedProblem("Unauthorized", "Invalid JWT encoding") from exc

    if not isinstance(header, dict) or not isinstance(claims, dict):
        raise UnauthorizedProblem("Unauthorized", "Invalid JWT header or payload")

    alg = str(header.get("alg") or "").strip()
    if not alg or alg.lower() == "none":
        raise UnauthorizedProblem("Unauthorized", "JWT algorithm 'none' is not permitted")
    if alg != "HS256":
        raise UnauthorizedProblem("Unauthorized", f"Unsupported JWT algorithm: {alg}")
    if not sig_bytes:
        raise UnauthorizedProblem("Unauthorized", "Missing JWT signature")

    if jwt_secret is None:
        raise UnauthorizedProblem("Unauthorized", "JWT verification secret is not configured")
    key = jwt_secret.encode("utf-8") if isinstance(jwt_secret, str) else bytes(jwt_secret)
    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    expected_sig = hmac.new(key, signing_input, hashlib.sha256).digest()
    if not hmac.compare_digest(expected_sig, sig_bytes):
        raise UnauthorizedProblem("Unauthorized", "Invalid JWT signature")

    current_ts = time.time() if now is None else float(now)
    if "exp" in claims and claims["exp"] is not None:
        exp = claims["exp"]
        if isinstance(exp, bool) or not isinstance(exp, (int, float)) or not math.isfinite(float(exp)):
            raise UnauthorizedProblem("Unauthorized", "Invalid JWT exp claim")
        if current_ts >= float(exp):
            raise UnauthorizedProblem("Unauthorized", "JWT token has expired")
    if "nbf" in claims and claims["nbf"] is not None:
        nbf = claims["nbf"]
        if isinstance(nbf, bool) or not isinstance(nbf, (int, float)) or not math.isfinite(float(nbf)):
            raise UnauthorizedProblem("Unauthorized", "Invalid JWT nbf claim")
        if current_ts < float(nbf):
            raise UnauthorizedProblem("Unauthorized", "JWT token is not yet valid")

    subject = str(claims.get("sub") or "jwt-principal")
    roles = _extract_roles_from_claims(claims)
    return AuthContext(subject=subject, roles=frozenset(roles), authenticated=True)


def parse_bearer_auth(
    headers: Mapping[str, str] | None = None,
    *,
    jwt_secret: str | bytes | None = None,
    require_auth: bool = False,
    allow_role_tokens: bool | None = None,
    now: float | None = None,
) -> AuthContext:
    """Parse Authorization header supporting dev `Bearer role:<r>` and HS256 JWT tokens."""
    auth_header: str | None = None
    if headers:
        auth_values: list[str] = []
        for k, v in headers.items():
            if str(k).lower() == "authorization" and v is not None:
                auth_values.append(str(v).strip())
        if len(set(auth_values)) > 1:
            raise UnauthorizedProblem("Unauthorized", "Conflicting Authorization headers")
        if auth_values and auth_values[0]:
            auth_header = auth_values[0]

    if not auth_header:
        if require_auth:
            raise UnauthorizedProblem("Unauthorized", "Missing Authorization bearer token")
        return AuthContext(subject="anonymous", roles=frozenset({"anonymous"}), authenticated=False)

    scheme, sep, token = auth_header.partition(" ")
    if not sep or scheme.lower() != "bearer" or not token.strip():
        raise UnauthorizedProblem("Unauthorized", "Authorization header must be 'Bearer <token>'")

    token = token.strip()
    effective_allow_role = (
        (jwt_secret is None and not require_auth)
        if allow_role_tokens is None
        else bool(allow_role_tokens)
    )
    if token.lower().startswith("role:"):
        if not effective_allow_role:
            raise UnauthorizedProblem(
                "Unauthorized",
                "Role impersonation tokens are disabled when authentication is enforced",
            )
        raw_roles = token[5:]
        roles = {r.strip().lower() for r in raw_roles.split(",") if r.strip()}
        if not roles:
            raise UnauthorizedProblem("Unauthorized", "Empty role token")
        return AuthContext(
            subject=f"role:{','.join(sorted(roles))}",
            roles=frozenset(roles),
            authenticated=True,
        )

    return _parse_jwt_token(token, jwt_secret=jwt_secret, now=now)


def _strip_sample_fields(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {
            k: _strip_sample_fields(v)
            for k, v in obj.items()
            if k not in _FORBIDDEN_SAMPLE_KEYS
        }
    if isinstance(obj, list):
        return [_strip_sample_fields(item) for item in obj]
    return obj


def _is_personal_urn(urn: str | None, catalog: Any) -> bool:
    if not urn or catalog is None:
        return False
    try:
        attrs = catalog.attributes(str(urn))
        return bool(attrs.get("personal", False))
    except Exception:
        return False


def redact_response(
    operation: str,
    payload: Mapping[str, Any],
    auth: AuthContext,
    catalog: Any = None,
) -> dict[str, Any]:
    """Enforce XC-1 (no sample values) and XC-5 (personal data RBAC visibility)."""
    cleaned: dict[str, Any] = _strip_sample_fields(deepcopy(dict(payload)))

    if auth.can_view_personal:
        return cleaned

    if operation == "explain":
        edge = cleaned.get("edge") or {}
        touches_personal = _is_personal_urn(edge.get("from"), catalog) or _is_personal_urn(
            edge.get("to"), catalog
        )
        if touches_personal:
            for rec in cleaned.get("evidence", []):
                loc = rec.get("location")
                if isinstance(loc, dict) and "text" in loc:
                    loc["text"] = "[REDACTED]"

    return cleaned


__all__ = [
    "AuthContext",
    "PERSONAL_ALLOWED_ROLES",
    "encode_hs256_jwt",
    "parse_bearer_auth",
    "redact_response",
]
