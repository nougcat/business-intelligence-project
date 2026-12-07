#!/bin/bash
# Runs once, on the first start of the postgres container:
# creates the databases and users for Superset, Airflow and the data pipeline.
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE ROLE superset WITH LOGIN PASSWORD '${SUPERSET_DB_PASSWORD}';
    CREATE DATABASE superset OWNER superset;

    CREATE ROLE airflow WITH LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
    CREATE DATABASE airflow OWNER airflow;

    -- staging DB: raw + staging/intermediate layers of the data pipeline
    -- (loaded by the src/*.py scripts, transformed by dbt, target "pg")
    CREATE DATABASE staging OWNER ${POSTGRES_USER};
EOSQL

echo "Superset, Airflow and staging databases created."

# If the postgres volume already existed BEFORE this script was added,
# create the staging DB manually once:
#   podman compose exec postgres createdb -U postgres staging
#   docker compose exec postgres createdb -U postgres staging
