# E4 - Apache Superset pour Spam Filtering
FROM apache/superset:6.0.0

USER root

# Installer le pilote PostgreSQL dans le Python de Superset
RUN uv pip install --python /app/.venv/bin/python \
    --no-cache psycopg2-binary==2.9.10

USER superset

ENV SUPERSET_HOME=/app/superset_home
ENV SUPERSET_CONFIG_PATH=/app/pythonpath/superset_config.py

EXPOSE 8088
