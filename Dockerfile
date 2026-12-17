ARG BASE_IMAGE=python:3.11-slim
FROM ${BASE_IMAGE}

LABEL maintainer="Novel-Duplicate-Finder" \
      description="Lightweight NAS .txt novel deduplication and safe quarantine Web UI"

ENV APP_VERSION=1.5.0 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    MALLOC_ARENA_MAX=2 \
    MALLOC_TRIM_THRESHOLD_=65536 \
    TZ=Asia/Shanghai \
    HOST=0.0.0.0 \
    PORT=8080 \
    SCAN_DIR=/data/novels \
    QUARANTINE_DIR=/data/quarantine \
    DEFAULT_CONTAINMENT_THRESHOLD=0.80 \
    DEFAULT_SIMILARITY_THRESHOLD=0.75 \
    DEFAULT_MIN_CHARS=80 \
    ENABLE_TRAD_TO_SIMP=1 \
    MAX_FILE_SIZE_MB=50 \
    IDLE_CACHE_TTL_SEC=600

WORKDIR /app

# 仅复制本应用所需文件，确保不打入宿主机同目录下的其他无关脚本或 .tar 包
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt \
    && mkdir -p /data/novels /data/quarantine

COPY app.py /app/app.py

EXPOSE 8080

# 使用最轻量的 http.client（免加载 ssl/urllib 重型模块）并放宽超时与重试次数，
# 防止 NAS 机械盘唤醒或大批小说高负载扫描时误判容器为 unhealthy（极空间显示“非正常”）
HEALTHCHECK --interval=30s --timeout=15s --start-period=20s --retries=5 \
    CMD python -c "import os, http.client; c = http.client.HTTPConnection('127.0.0.1', int(os.environ.get('PORT', '8080')), timeout=10); c.request('GET', '/api/health'); r = c.getresponse(); raise SystemExit(0 if r.status == 200 else 1)"

CMD ["python", "/app/app.py"]
