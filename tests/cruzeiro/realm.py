"""Local signing realm shared by token and HTTP admission tests."""

import json
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

from ofl.cruzeiro.identity import IdentityVerifier


@pytest.fixture(scope="module")
def signing_key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture
def realm(signing_key):
    public = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(signing_key.public_key()))
    public.update(kid="current", use="sig", alg="RS256")
    state = {"keys": [public], "calls": 0, "status": 200, "body": None, "length": None}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            state["calls"] += 1
            body = (
                state["body"]
                if state["body"] is not None
                else json.dumps({"keys": state["keys"]}).encode()
            )
            self.send_response(state["status"])
            self.send_header(
                "Content-Length", str(state["length"] if state["length"] is not None else len(body))
            )
            self.send_header("Location", "/redirect-target")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    issuer = f"http://127.0.0.1:{server.server_port}/realms/cruzeiro"
    verifier = IdentityVerifier(issuer, issuer + "/protocol/openid-connect/certs")
    try:
        yield verifier, state
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def token(signing_key, verifier, **overrides):
    """Sign representative valid claims with explicit per-case replacements."""
    now = int(datetime.now(UTC).timestamp())
    claims = {
        "iss": verifier.issuer,
        "aud": "cruzeiro",
        "typ": "Bearer",
        "azp": "cruzeiro",
        "exp": now + 300,
        "iat": now,
        "sub": "person",
        "email": "person@example.test",
        "email_verified": True,
        "name": "Person",
        "private": "not returned",
    }
    claims.update(overrides)
    return jwt.encode(
        {key: value for key, value in claims.items() if value is not None},
        signing_key,
        algorithm="RS256",
        headers={"kid": "current"},
    )
