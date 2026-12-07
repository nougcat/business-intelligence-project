"""Wspólne ustawienia potoku: polityka retries + alertowanie o błędach.

on_failure_callback zapisuje błąd do meta.pipeline_alerts (widoczne w
Superset / SQL) i loguje go wyraźnie w logu Airflow. W produkcji w tym
miejscu wysyłalibyśmy e-mail / Slack / Teams.
"""

from __future__ import annotations

from datetime import timedelta


def alert_on_failure(context) -> None:
    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", None)
    task_id = getattr(ti, "task_id", None)
    run_id = context.get("run_id")
    err = str(context.get("exception"))[:1000]
    print(f"!!! ALERT: {dag_id}.{task_id} ({run_id}) nie powiódł się: {err}")
    try:
        from db import connect, ensure_raw_tables
        conn = connect()
        ensure_raw_tables(conn)
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO meta.pipeline_alerts "
                "(dag_id, task_id, run_id, try_number, error) "
                "VALUES (%s,%s,%s,%s,%s)",
                (dag_id, task_id, run_id, getattr(ti, "try_number", None), err))
        conn.commit()
        conn.close()
    except Exception as exc:  # alert nie może wywrócić callbacku
        print(f"[alert] nie udało się zapisać alertu: {exc}")


DEFAULT_ARGS = {
    "owner": "projbi",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "on_failure_callback": alert_on_failure,
}
