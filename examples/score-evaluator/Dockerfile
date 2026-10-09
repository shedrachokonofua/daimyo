# Build from the repository root:
#   docker build -f examples/score-evaluator/Dockerfile .
FROM docker.io/library/python:3.12-slim

RUN useradd --create-home --uid 10001 daimyo \
    && mkdir -p /sdk/python /app \
    && chown -R daimyo:daimyo /sdk /app

USER daimyo
WORKDIR /app

COPY --chown=daimyo:daimyo sdk/python/daimyo-agent-sdk /sdk/python/daimyo-agent-sdk
COPY --chown=daimyo:daimyo examples/score-evaluator /app

RUN python -m pip install --no-cache-dir --user /sdk/python/daimyo-agent-sdk \
    && python -m pip install --no-cache-dir --user --no-deps .

ENV PATH="/home/daimyo/.local/bin:${PATH}" \
    PYTHONUNBUFFERED=1
EXPOSE 8080
CMD ["python", "agent.py"]
