FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    H2_SAMPLE_DIR=/data/samples \
    H2_DOWNLOAD_DIR=/data/downloads \
    H2_SERVER_HOST=127.0.0.1 \
    H2_SERVER_PORT=9000

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY scripts ./scripts
RUN chmod +x scripts/entrypoint.sh

# Samples and downloaded files live on a mounted volume.
RUN mkdir -p /data/samples /data/downloads
VOLUME ["/data"]

EXPOSE 8000
ENTRYPOINT ["scripts/entrypoint.sh"]
