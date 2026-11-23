"""Tokens for the eval's throwaway persons, and the issuer an org trusts for them.

An org's `issuers` entry names an OIDC issuer; Daimyo fetches its discovery
document and JWKS and verifies ES256 tokens against them. The eval holds one
P-256 private key (a PEM file named by `MEMORY_EVAL_ISSUER_KEY`): `token`
signs a token for a person with it, and `serve` answers the discovery and
JWKS requests with its public half. Nothing mints tokens over the network.

The org entry maps `sub` with the prefix `user:` and requires `sub` to match
`eval-*`, so whatever this key signs, the principal it yields is the user
`eval-…` and nobody else. Only the exact prefix `user:` makes a user: any other
prefix, `user:eval-` included, yields a service, whose own memory namespace is
not the one `users/eval-…` names.

This module needs the `cryptography` package; the rest of the harness does not.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

AUDIENCE = "daimyo"
LIFETIME_S = 3600


def _b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


class Issuer:
    """An ES256 key with the issuer URL its tokens carry."""

    def __init__(self, pem: bytes, issuer: str) -> None:
        from cryptography.hazmat.primitives import serialization

        self.key = serialization.load_pem_private_key(pem, password=None)
        self.issuer = issuer.rstrip("/")
        numbers = self.key.public_key().public_numbers()
        self.x = _b64url(numbers.x.to_bytes(32, "big"))
        self.y = _b64url(numbers.y.to_bytes(32, "big"))
        # RFC 7638 thumbprint, so a changed key is a changed kid.
        canonical = json.dumps({"crv": "P-256", "kty": "EC", "x": self.x, "y": self.y}, separators=(",", ":"))
        self.kid = _b64url(hashlib.sha256(canonical.encode()).digest())

    @classmethod
    def from_env(cls) -> "Issuer":
        path = os.environ["MEMORY_EVAL_ISSUER_KEY"]
        with open(path, "rb") as handle:
            return cls(handle.read(), os.environ["MEMORY_EVAL_ISSUER_URL"])

    def jwks(self) -> dict:
        return {
            "keys": [
                {"kty": "EC", "crv": "P-256", "kid": self.kid, "use": "sig", "alg": "ES256", "x": self.x, "y": self.y}
            ]
        }

    def discovery(self) -> dict:
        return {"issuer": self.issuer, "jwks_uri": f"{self.issuer}/jwks.json"}

    def token(self, sub: str, now: float | None = None) -> str:
        """A token for `sub`, good for an hour."""
        from cryptography.hazmat.primitives import hashes
        from cryptography.hazmat.primitives.asymmetric import ec
        from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature

        issued = int(now if now is not None else time.time())
        header = _b64url(json.dumps({"alg": "ES256", "typ": "JWT", "kid": self.kid}).encode())
        claims = {"iss": self.issuer, "sub": sub, "aud": AUDIENCE, "iat": issued, "exp": issued + LIFETIME_S}
        body = _b64url(json.dumps(claims).encode())
        signing_input = f"{header}.{body}".encode()
        r, s = decode_dss_signature(self.key.sign(signing_input, ec.ECDSA(hashes.SHA256())))
        return f"{header}.{body}.{_b64url(r.to_bytes(32, 'big') + s.to_bytes(32, 'big'))}"


def serve(issuer: Issuer, port: int) -> None:
    """Answers discovery, JWKS and a health check until the process ends."""

    documents = {
        "/.well-known/openid-configuration": issuer.discovery(),
        "/jwks.json": issuer.jwks(),
        "/healthz": {"status": "ok"},
    }

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            document = documents.get(self.path.split("?")[0])
            payload = json.dumps(document if document is not None else {"error": "not found"}).encode()
            self.send_response(200 if document is not None else 404)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *args) -> None:
            return None

    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
