FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg && rm -rf /var/lib/apt/lists/*

COPY serving/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt 'pillow>=11.0.0'

ARG MODEL_RUNTIME=mock
RUN case "$MODEL_RUNTIME" in \
    mock) ;; \
    pytorch) pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu 'torch==2.10.0' && \
      pip install --no-cache-dir 'pyvi==0.1.1' 'transformers>=4.46.0,<6' 'sentencepiece>=0.2.0' ;; \
    onnx) pip install --no-cache-dir 'onnxruntime==1.32.0' 'onnxruntime-extensions==0.15.0' 'onnx==1.23.2' 'pyvi==0.1.1' 'transformers>=4.46.0,<6' 'sentencepiece>=0.2.0' ;; \
    *) echo 'MODEL_RUNTIME must be mock, pytorch, or onnx' >&2; exit 1 ;; \
    esac

COPY serving/__init__.py serving/__init__.py
COPY serving/common/ serving/common/
COPY serving/model_service/ serving/model_service/

EXPOSE 8001
CMD ["python", "-m", "uvicorn", "serving.model_service.app:app", "--host", "0.0.0.0", "--port", "8001"]
