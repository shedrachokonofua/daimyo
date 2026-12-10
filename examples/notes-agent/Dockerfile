# Build from the repository root:
#   docker build -f examples/notes-agent/Dockerfile .
#
# Dependencies live in a root-owned venv at /opt/venv, readable by any uid:
# Daimyo runs agent containers as uid 65534 with a read-only root
# filesystem, so a per-user (`pip --user`) install would be invisible. The
# `verify` stage imports the agent module as uid 65534, so a dependency the
# runtime user cannot see fails the build instead of the task.
FROM docker.io/library/python:3.12-slim AS runtime

COPY sdk/python/daimyo-agent-sdk /sdk/python/daimyo-agent-sdk
COPY examples/notes-agent /app

WORKDIR /app

RUN --mount=type=cache,target=/root/.cache/pip \
    python -m venv /opt/venv \
    && /opt/venv/bin/pip install /sdk/python/daimyo-agent-sdk \
    && /opt/venv/bin/pip install --no-deps . \
    && chmod -R a+rX /opt/venv /app

ENV PATH="/opt/venv/bin:${PATH}" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

USER 65534:65534

EXPOSE 8080

CMD ["python", "agent.py"]

FROM runtime AS verify

RUN test "$(id -u)" = 65534 \
    && python -c "import daimyo_agent_sdk, agent" \
    && touch /tmp/verified

FROM runtime

COPY --from=verify /tmp/verified /opt/venv/verified
