FROM python:3.11-slim-bookworm

# Service + built-in benchmark worker only need the Python stdlib at runtime;
# FastAPI/uvicorn/pydantic come from requirements.txt.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    TZ=UTC

WORKDIR /app

# Install dependencies first for better layer caching.
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Application code (the scheduler spawns `python -m app.bench_worker` with
# cwd=/app, so the package must live at /app/app).
COPY app /app/app

# The scheduler reads /sys/devices/system/cpu and /sys/devices/system/node
# (mounted read-only by Docker) and uses its own affinity mask, which by
# default is the host's allowed CPU set.
EXPOSE 8000

HEALTHCHECK --interval=5s --timeout=3s --start-period=8s --retries=12 \
    CMD python -c "import urllib.request,sys; r=urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2); sys.exit(0 if r.status==200 else 1)"

# Single worker: JobManager state (queues + core leases) is in process memory.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
