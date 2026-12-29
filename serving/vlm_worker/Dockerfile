FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

COPY serving/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY serving/__init__.py serving/__init__.py
COPY serving/common/ serving/common/
COPY serving/stt/ serving/stt/
COPY serving/vlm_worker/ serving/vlm_worker/

CMD ["python", "-m", "serving.vlm_worker.worker"]
