FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    RAIL_INDEX_DB=/app/data/rail_index.db \
    RAIL_INDEX_SNAPSHOT_DIR=/app/data/snapshots \
    PORT=8000

WORKDIR /app

COPY pyproject.toml requirements.txt README.md ./
COPY configs ./configs
COPY sample_data ./sample_data
COPY src ./src
COPY docs ./docs
COPY tests ./tests

RUN mkdir -p /app/data/snapshots

EXPOSE 8000

CMD ["python3", "-m", "rail_parcel_index.server", "--host", "0.0.0.0", "--port", "8000"]
