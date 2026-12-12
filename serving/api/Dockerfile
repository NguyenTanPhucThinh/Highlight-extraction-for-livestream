FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

COPY serving/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY serving/__init__.py serving/__init__.py
COPY serving/common/ serving/common/
COPY serving/api/ serving/api/

CMD ["sh", "-c", "exec python -m uvicorn serving.api.main:app --host \"${API_HOST:-0.0.0.0}\" --port \"${API_PORT:-8000}\""]
