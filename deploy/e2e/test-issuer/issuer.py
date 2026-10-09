"""Minimal ES256 OIDC issuer: discovery, JWKS, and a token minter.

Packaged as a ConfigMap in `test-issuer.yaml`; the Deployment installs
`requirements.txt` at boot and runs this file.
"""

from __future__ import annotations

import base64
import json
import os
import time

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature
from flask import Flask, jsonify, request

app = Flask(__name__)

NS = os.environ.get("POD_NAMESPACE", "unknown")
# The public issuer URL is the cluster-DNS address of the Service; the Org CR
# points `spec.issuers[].issuer` at exactly this string.
ISSUER = "http://test-issuer.%s.svc:8080" % NS
KID = "e2e-test"

KEY = ec.generate_private_key(ec.SECP256R1())
PUB = KEY.private_numbers().public_numbers


def b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def jwk() -> dict:
    return {
        "kty": "EC",
        "crv": "P-256",
        "kid": KID,
        "use": "sig",
        "alg": "ES256",
        "x": b64url(PUB.x.to_bytes(32, "big")),
        "y": b64url(PUB.y.to_bytes(32, "big")),
    }


def sign(payload: dict) -> str:
    header = b64url(json.dumps({"alg": "ES256", "typ": "JWT", "kid": KID}).encode())
    body = b64url(json.dumps(payload).encode())
    signing_input = ("%s.%s" % (header, body)).encode()
    der = KEY.sign(signing_input, ec.ECDSA(hashes.SHA256()))
    r, s = decode_dss_signature(der)
    raw = r.to_bytes(32, "big") + s.to_bytes(32, "big")
    return "%s.%s.%s" % (header, body, b64url(raw))


@app.get("/healthz")
def healthz():  # noqa: D103
    return jsonify({"status": "ok"})


@app.get("/.well-known/openid-configuration")
def discovery():  # noqa: D103
    return jsonify({"issuer": ISSUER, "jwks_uri": ISSUER + "/jwks.json"})


@app.get("/jwks.json")
def jwks():  # noqa: D103
    return jsonify({"keys": [jwk()]})


@app.post("/token")
def token():  # noqa: D103
    body = request.get_json(force=True, silent=True) or {}
    now = int(time.time())
    return jsonify(
        {
            "token": sign(
                {
                    "iss": ISSUER,
                    "sub": body.get("sub", "e2e"),
                    "aud": body.get("aud", "daimyo"),
                    "iat": now,
                    "exp": now + 3600,
                }
            )
        }
    )


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080)
