FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /srv/app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py .
COPY templates ./templates

# 冷盘 / 热卷默认挂到 /data 下，可用环境变量覆盖
ENV COLD_DIR=/data/cold \
    HOT_DIR=/data/hot \
    HOT_QUOTA_BYTES=67108864 \
    RESTORE_CHUNK_BYTES=1048576 \
    RESTORE_CHUNK_DELAY=0.1 \
    URGENT_MAX_BLOCKS=4 \
    PORT=8000

EXPOSE 8000

# 单 worker 多线程：调阅单/热副本状态保存在进程内存中
CMD ["gunicorn", "--bind", "0.0.0.0:8000", "--workers", "1", "--threads", "16", "app:app"]
