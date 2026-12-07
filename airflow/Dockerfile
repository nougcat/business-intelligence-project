# Apache Airflow 3.4.0 with DuckDB and the FAB auth manager.
# DuckDB is pinned to 1.4.2 to match the version in the Superset image
# (Superset cannot read DuckDB 2.x files yet).
FROM docker.io/apache/airflow:3.4.0

COPY --chown=airflow:root requirements.txt /requirements.txt

# Per the docker-stack docs: pip must run as the image's default `airflow`
# user (root is refused by the image), without `--user` (the image Python
# is a virtualenv). Pinning apache-airflow to the image's own version
# prevents dependencies from silently upgrading/downgrading the base install.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt
