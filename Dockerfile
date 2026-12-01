FROM python:3.12.16-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64 AS base
WORKDIR /app
ENV PYTHONPATH=/app/src PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1

FROM base AS crawler
COPY requirements-runtime.lock .
RUN pip install --no-cache-dir -r requirements-runtime.lock
COPY src/ src/
COPY configs/ configs/
USER 10001:10001
ENTRYPOINT ["python", "-m", "elasticcrawler.cli"]

FROM crawler AS integration
USER root
COPY requirements-dev.lock .
RUN pip install --no-cache-dir -r requirements-dev.lock
USER 10001:10001
ENTRYPOINT ["python"]

FROM base AS simweb
COPY src/ src/
COPY configs/ configs/
USER 10001:10001
EXPOSE 80
ENTRYPOINT ["python", "-m", "elasticcrawler.simweb"]
CMD ["serve", "--config", "configs/small.toml", "--bind", "0.0.0.0", "--port", "80"]
