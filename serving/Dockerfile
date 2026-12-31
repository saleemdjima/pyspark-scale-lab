# One image per model version: server, pinned dependencies and model, immutable together.
FROM python:3.12-slim

# LightGBM needs the OpenMP runtime.
RUN apt-get update \
    && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/mlserver

# Dependencies before the model, so the layer is reused while the pins do not change.
COPY requirements.txt server-requirements.txt
COPY model/requirements.txt model-requirements.txt
RUN pip install --no-cache-dir -r server-requirements.txt -r model-requirements.txt

COPY model-settings.json ./
COPY model/ ./model/

RUN useradd --uid 1000 --no-create-home --shell /usr/sbin/nologin mlserver
# The app folder stays read-only: MLServer's metrics and environments go to /tmp (an emptyDir on Kubernetes).
ENV MLSERVER_METRICS_DIR=/tmp/mlserver-metrics \
    MLSERVER_ENVIRONMENTS_DIR=/tmp/mlserver-envs \
    OMP_NUM_THREADS=1

USER 1000
EXPOSE 8080 8081 8082
CMD ["mlserver", "start", "/opt/mlserver"]
