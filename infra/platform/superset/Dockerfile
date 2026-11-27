FROM apache/superset:5.0.0@sha256:09735adaae3945c5a8fabbeca31a7954c8c74de195702ba61622aee8604d5c55
USER root
RUN uv pip install --python /app/.venv/bin/python 'trino[sqlalchemy]==0.337.0'
USER superset
