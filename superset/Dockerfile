FROM apache/superset:4.1.1

USER root

RUN if [ -x /app/.venv/bin/pip ]; then \
    /app/.venv/bin/pip install --no-cache-dir --default-timeout=120 --retries=5 psycopg2-binary==2.9.10; \
    else \
    pip install --no-cache-dir --default-timeout=120 --retries=5 psycopg2-binary==2.9.10; \
    fi

COPY superset_config.py /app/pythonpath/superset_config.py
COPY --chmod=755 superset_bootstrap.sh /app/superset_bootstrap.sh

USER superset