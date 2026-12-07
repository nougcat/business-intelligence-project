# Superset configuration, loaded via SUPERSET_CONFIG_PATH=/app/superset_config.py
# Reference: https://superset.apache.org/docs/configuration/configuration-values/
import os

from cachelib.redis import RedisCache

# Required: must be a long random string in any real deployment
SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

# Metadata database (PostgreSQL service in this stack)
SQLALCHEMY_DATABASE_URI = (
    "postgresql+psycopg2://"
    f"{os.environ.get('SUPERSET_DB_USER', 'superset')}:"
    f"{os.environ.get('SUPERSET_DB_PASSWORD', 'superset')}"
    f"@{os.environ.get('SUPERSET_DB_HOST', 'postgres')}:"
    f"{os.environ.get('SUPERSET_DB_PORT', '5432')}"
    f"/{os.environ.get('SUPERSET_DB', 'superset')}"
)

REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = os.environ.get("REDIS_PORT", "6379")


class CeleryConfig:
    broker_url = f"redis://{REDIS_HOST}:{REDIS_PORT}/1"
    result_backend = f"redis://{REDIS_HOST}:{REDIS_PORT}/2"
    worker_concurrency = 2


CELERY_CONFIG = CeleryConfig

# Async query results (SQL Lab "Run in background")
RESULTS_BACKEND = RedisCache(host=REDIS_HOST, port=REDIS_PORT, key_prefix="superset_results_")

# Query result cache
DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "RedisCache",
    "CACHE_DEFAULT_TIMEOUT": 86400,
    "CACHE_KEY_PREFIX": "superset_data_",
    "CACHE_REDIS_HOST": REDIS_HOST,
    "CACHE_REDIS_PORT": REDIS_PORT,
}

# Dashboard filter state (keeps shared URLs working across workers)
FILTER_STATE_CACHE_CONFIG = {
    "CACHE_TYPE": "RedisCache",
    "CACHE_DEFAULT_TIMEOUT": 86400,
    "CACHE_KEY_PREFIX": "superset_filter_",
    "CACHE_REDIS_HOST": REDIS_HOST,
    "CACHE_REDIS_PORT": REDIS_PORT,
}

EXPLORE_FORM_DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "RedisCache",
    "CACHE_DEFAULT_TIMEOUT": 86400,
    "CACHE_KEY_PREFIX": "superset_explore_",
    "CACHE_REDIS_HOST": REDIS_HOST,
    "CACHE_REDIS_PORT": REDIS_PORT,
}

# Plain HTTP behind a reverse proxy / on localhost
TALISMAN_ENABLED = False

SQL_MAX_ROW = 100000

# DuckDB files live on the shared /data volume (duckdb-data), which is also
# mounted in Airflow and the DuckDB CLI. In Superset, connect with:
#   duckdb:////data/warehouse.duckdb?access_mode=read_only
# (four slashes = absolute path; access_mode=read_only avoids clashing with the
# Airflow writer process - DuckDB allows a single writer per file. UWAGA: dla
# sterownika duckdb-engine parametrem jest access_mode=read_only, a NIE
# read_only=1 - ten drugi daje "unrecognized configuration parameter".)
