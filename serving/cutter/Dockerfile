FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg \
    && rm -rf /var/lib/apt/lists/*
COPY serving/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY serving/__init__.py serving/__init__.py
COPY serving/common/ serving/common/
COPY serving/cutter/ serving/cutter/

CMD ["python", "-m", "serving.cutter.worker"]
