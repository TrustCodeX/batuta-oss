FROM python:3.12-slim
RUN pip install --no-cache-dir 'celery[sqlalchemy]==5.5.3' 'psycopg2-binary==2.9.11' 'aiohttp==3.13.2' 'nats-py==2.12.0'
WORKDIR /bench
RUN useradd --uid 1001 --create-home benchmark
USER 1001
