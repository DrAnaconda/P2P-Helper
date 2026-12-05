FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 P2P_DATA=/data
WORKDIR /app
COPY requirements-service.txt .
RUN pip install --no-cache-dir -r requirements-service.txt
# p2p_filter.py is the single source of the prompt and the rules; the service imports it as is.
# integrations.seed.json is git-ignored (real target URL); the glob copies it when present, and the
# example always, so the build never fails on a fresh clone. Only integrations.seed.json is seeded.
COPY p2p_filter.py envfile.py integrations.seed*.json ./
COPY service ./service
RUN useradd -u 10001 -m p2p && mkdir -p /data && chown p2p /data
USER p2p
VOLUME /data
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=4)"
CMD ["uvicorn", "service.app:app", "--host", "0.0.0.0", "--port", "8000", "--log-level", "warning"]
