# Apache Superset 6.1.0 with DuckDB support.
#
# The 6.x release image ships the frontend + backend but no database drivers,
# so we add the PostgreSQL metadata driver and the DuckDB SQLAlchemy engine.
# duckdb 1.4.x / duckdb-engine 0.17.x is the pair Superset pins upstream;
# DuckDB 2.x files are not supported by Superset's engine spec yet.
#
# NOTE: the image runs Python from a uv-created virtualenv at /app/.venv that
# has no `pip` inside it, so installs must go into THAT venv (via venv pip if
# present, otherwise via `uv`), not into the system Python. The final line
# verifies the import from the runtime interpreter and fails the build loudly
# if the packages landed in the wrong environment.

FROM docker.io/apache/superset:6.1.0

USER root

RUN set -eux; \
    if [ -x /app/.venv/bin/pip ]; then \
        /app/.venv/bin/pip install --no-cache-dir \
            psycopg2-binary duckdb==1.4.2 duckdb-engine==0.17.0; \
    elif command -v uv >/dev/null 2>&1; then \
        . /app/.venv/bin/activate; \
        uv pip install --no-cache-dir \
            psycopg2-binary duckdb==1.4.2 duckdb-engine==0.17.0; \
    else \
        pip install --no-cache-dir \
            psycopg2-binary duckdb==1.4.2 duckdb-engine==0.17.0; \
    fi; \
    /app/.venv/bin/python -c "import psycopg2, duckdb, duckdb_engine; print('drivers OK in runtime venv')"

USER superset

# Loaded via SUPERSET_CONFIG_PATH=/app/superset_config.py
COPY --chown=superset superset_config.py /app/superset_config.py
