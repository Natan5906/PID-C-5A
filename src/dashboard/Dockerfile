FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
ENV PYTHONPATH=/app
COPY dashboard/requirements.txt ./dashboard/requirements.txt
RUN pip install --no-cache-dir -r dashboard/requirements.txt \
    && useradd --create-home dashboard

COPY __init__.py ./src/__init__.py
COPY spark_rules.py warehouse.py ./src/
COPY --chown=dashboard:dashboard dashboard/ ./dashboard/
USER dashboard

EXPOSE 8501
HEALTHCHECK --interval=15s --timeout=5s --start-period=20s --retries=5 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8501/healthz', timeout=3).read()"

CMD ["gunicorn", "--bind=0.0.0.0:8501", "--workers=1", "--threads=2", "--timeout=30", "dashboard.web:create_app()"]
