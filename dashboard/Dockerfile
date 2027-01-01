# One image per extract: code, pinned dependencies and data, immutable together.
# Build from the repository root: docker build -f dashboard/Dockerfile --build-arg EXTRACT=<id> .
FROM python:3.13-slim

# The Lambda Web Adapter turns Lambda invocations into HTTP requests to the app on port 8080.
COPY --from=public.ecr.aws/awsguru/aws-lambda-adapter:1.1.0 /lambda-adapter /opt/extensions/lambda-adapter
COPY --from=ghcr.io/astral-sh/uv:0.13.9 /uv /bin/uv

WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never

# Only the dashboard group from the lockfile: no Spark, no ML libraries.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --only-group dashboard --no-cache

COPY dashboard/ dashboard/
ARG EXTRACT
COPY data/dashboard/${EXTRACT}/ data/extract/

ENV PATH=/app/.venv/bin:$PATH DASHBOARD_DATA=/app/data/extract
RUN useradd --uid 1000 --no-create-home --shell /usr/sbin/nologin dash
USER 1000
EXPOSE 8080
# One worker: a Lambda instance serves one request at a time.
# No control socket: it would be written under $HOME, and the Lambda filesystem is read-only outside /tmp.
# Lambda freezes the process between requests; gunicorn would count that as a hung worker and restart it.
CMD ["gunicorn", "--bind", "0.0.0.0:8080", "--workers", "1", "--timeout", "0", "--no-control-socket", \
     "dashboard.wsgi:server"]
