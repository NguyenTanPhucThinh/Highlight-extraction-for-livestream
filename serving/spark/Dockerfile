FROM apache/spark:3.5.8

USER root
ARG TARGETARCH
RUN set -eux; \
    case "${TARGETARCH:-$(uname -m)}" in \
      amd64|x86_64) arch=x86_64; checksum=7396c0f05e98b444c05acc8cacfd36bddcd52d423a911e09890ef97bd0e05fe8 ;; \
      arm64|aarch64) arch=aarch64; checksum=5d05535d52cece6c99121fbac32667533bd373b80c59004f105e063cf6f4b8be ;; \
      *) exit 1 ;; \
    esac; \
    curl -fsSL --retry 3 -o /tmp/python.tar.gz \
      "https://github.com/astral-sh/python-build-standalone/releases/download/20260325/cpython-3.11.15%2B20260325-${arch}-unknown-linux-gnu-install_only.tar.gz"; \
    echo "$checksum  /tmp/python.tar.gz" | sha256sum -c -; \
    mkdir -p /opt/python311; \
    tar -xzf /tmp/python.tar.gz -C /opt/python311 --strip-components=1; \
    rm /tmp/python.tar.gz; \
    ln -s /opt/python311/bin/python3.11 /usr/local/bin/python3.11

RUN set -eux; \
    maven=https://repo.maven.apache.org/maven2; \
    for path in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.8/spark-sql-kafka-0-10_2.12-3.5.8.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.8/spark-token-provider-kafka-0-10_2.12-3.5.8.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar; \
    do curl -fsSL --retry 3 "$maven/$path" -o "/opt/spark/jars/${path##*/}"; done

ENV PYSPARK_PYTHON=/usr/local/bin/python3.11 \
    PYSPARK_DRIVER_PYTHON=/usr/local/bin/python3.11 \
    PYTHONPATH=/app \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
COPY serving/requirements.txt /tmp/serving-requirements.txt
COPY serving/spark/requirements.txt /tmp/spark-requirements.txt
RUN python3.11 -m pip install --no-cache-dir \
    -r /tmp/serving-requirements.txt -r /tmp/spark-requirements.txt 'pillow>=11.0.0'

RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg && rm -rf /var/lib/apt/lists/*

ARG MODEL_RUNTIME=mock
RUN case "$MODEL_RUNTIME" in \
    mock) ;; \
    pytorch) python3.11 -m pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu 'torch==2.10.0' && \
      python3.11 -m pip install --no-cache-dir 'pyvi==0.1.1' ;; \
    onnx) python3.11 -m pip install --no-cache-dir 'onnxruntime==1.24.2' 'pyvi==0.1.1' ;; \
    *) echo 'MODEL_RUNTIME must be mock, pytorch, or onnx' >&2; exit 1 ;; \
    esac

WORKDIR /app
COPY serving/__init__.py serving/__init__.py
COPY serving/common/ serving/common/
COPY serving/model_service/ serving/model_service/
COPY serving/spark/ serving/spark/
COPY serving/stt/ serving/stt/

RUN install -d -o 185 -g 185 /tmp/spark-checkpoints
USER 185
