FROM python:3.13-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt gunicorn==27.0.1

COPY pyproject.toml ./
COPY src/ ./src/
RUN pip install --no-cache-dir --no-deps --no-build-isolation -e . \
    && groupadd --gid 10001 tnr \
    && useradd --uid 10001 --gid tnr --no-create-home --home-dir /app tnr \
    && install -d -o tnr -g tnr /var/lib/tnr \
    && touch /var/lib/tnr/.volume

COPY sql/ ./sql/
COPY data/ ./data/
COPY deploy/*.py ./deploy/

USER tnr
