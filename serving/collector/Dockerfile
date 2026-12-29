FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg \
    && rm -rf /var/lib/apt/lists/*
COPY serving/requirements.txt /tmp/requirements.txt
RUN sed '/^httpx==/d' /tmp/requirements.txt > /tmp/collector-requirements.txt \
    && pip install --no-cache-dir -r /tmp/collector-requirements.txt 'TikTokLive==7.0.0'

COPY serving/__init__.py serving/__init__.py
COPY serving/common/ serving/common/
COPY serving/collector/ serving/collector/

CMD ["python", "-m", "serving.collector.worker"]
