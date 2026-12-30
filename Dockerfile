FROM python:3.15-slim

WORKDIR /app

COPY pyproject.toml uv.lock ./
COPY app/ app/

# the versions in uv.lock: the ones the tests ran
RUN pip install --no-cache-dir "uv==0.14.0"
RUN uv sync --locked --no-dev --no-cache --no-python-downloads
ENV PATH=/app/.venv/bin:$PATH

VOLUME /data/logs

ENV MCP_TRANSPORT=sse
EXPOSE 8000

CMD ["python", "-m", "app"]
