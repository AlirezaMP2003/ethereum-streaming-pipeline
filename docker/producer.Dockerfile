FROM python:3.14.8-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY requirements.txt .

RUN python -m pip install --no-cache-dir \
    --only-binary=:all: \
    -r requirements.txt

COPY producer/ ./producer/
COPY scripts/ ./scripts/
COPY tests/ ./tests/

RUN mkdir -p /app/data/processed /app/outputs

ENTRYPOINT ["python", "-m", "producer.replayer"]

CMD ["--help"]