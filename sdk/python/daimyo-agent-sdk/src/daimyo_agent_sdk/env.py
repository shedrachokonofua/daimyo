"""Environment variables every agent container receives (spec §13.3).

No variable holds a secret. Accessors read the process environment at call
time so tests can set them per case.
"""

from __future__ import annotations

import os

#: The run ID.
RUN_ID = "DAIMYO_RUN_ID"
#: OpenAI-compatible model endpoint, ``http://127.0.0.1:15001/v1``.
MODEL_BASE_URL = "DAIMYO_MODEL_BASE_URL"
#: Git endpoint, ``http://127.0.0.1:15002``.
GIT_BASE_URL = "DAIMYO_GIT_BASE_URL"
#: Daimyo API endpoint, ``http://127.0.0.1:15003``.
API_URL = "DAIMYO_API_URL"
#: ``/workspace``.
WORKSPACE = "DAIMYO_WORKSPACE"
#: Path of the resolved config bundle, ``/run/config/bundle.json``.
CONFIG = "DAIMYO_CONFIG"
#: W3C trace context of the run's root span.
TRACEPARENT = "TRACEPARENT"


def run_id() -> str | None:
    """The current run's ID, or ``None`` outside a run."""
    return os.environ.get(RUN_ID)


def model_base_url() -> str | None:
    """The sidecar model endpoint (``DAIMYO_MODEL_BASE_URL``)."""
    return os.environ.get(MODEL_BASE_URL)


def git_base_url() -> str | None:
    """The sidecar git endpoint (``DAIMYO_GIT_BASE_URL``)."""
    return os.environ.get(GIT_BASE_URL)


def api_url() -> str | None:
    """The sidecar Daimyo API endpoint (``DAIMYO_API_URL``)."""
    return os.environ.get(API_URL)


def workspace() -> str | None:
    """The workspace directory (``DAIMYO_WORKSPACE``)."""
    return os.environ.get(WORKSPACE)


def config_path() -> str | None:
    """Path of the resolved config bundle (``DAIMYO_CONFIG``)."""
    return os.environ.get(CONFIG)


def traceparent() -> str | None:
    """W3C trace context of the run's root span."""
    return os.environ.get(TRACEPARENT)


def http_grant_url(name: str) -> str | None:
    """The sidecar URL of one ``http`` grant (``DAIMYO_HTTP_<GRANT>_URL``).

    ``name`` is the grant name; hyphens become underscores and the result is
    uppercased, matching ``daimyo_types::env::http_grant_url``.
    """
    key = f"DAIMYO_HTTP_{name.upper().replace('-', '_')}_URL"
    return os.environ.get(key)
