"""
UrbanCart daily sales pipeline (Week 3).

Every day at 06:00 Tashkent time, load yesterday's POS files into the warehouse, check the data
quality, publish the mart and write the daily report. Requirements: TASKS.md, T8-T10.

Tasks:   [wait_for_sales, create_tables] >> load_sales >> check_quality >> build_daily_summary >> write_report

Useful imports (Airflow 3):
    import pendulum
    from airflow.sdk import DAG, task, Variable
    from airflow.exceptions import AirflowFailException
    from airflow.providers.standard.sensors.python import PythonSensor
    from airflow.providers.postgres.hooks.postgres import PostgresHook

Your pipeline code is the `urbancart` package in include/ (it's on PYTHONPATH):
    from urbancart import files, transform, warehouse, report
"""
from __future__ import annotations

# TODO: T8-T10. Remember: no work at the top level of this file, only the DAG definition.

import datetime as dt

import pendulum
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, Variable, task

tashkent = "Asia/Tashkent"


def get_business_date(logical_date) -> dt.date:
    local = pendulum.instance(logical_date).in_timezone(tashkent)
    return dt.date(local.year, local.month, local.day) - dt.timedelta(days=1)


def get_landing_dir() -> str:
    return Variable.get("urbancart_landing_dir", default="/opt/airflow/data/landing")


def get_conn():
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    return PostgresHook(postgres_conn_id="urbancart_dw").get_conn()


def enough_files(logical_date) -> bool:
    from urbancart import files
    min_share = float(Variable.get("urbancart_min_store_share", default="0.8"))
    return files.sales_ready(get_landing_dir(), get_business_date(logical_date), min_share)


with DAG(
    dag_id="urbancart_daily",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 12, 2, tz=tashkent),
    end_date=pendulum.datetime(2026, 12, 15, 6, tz=tashkent),
    catchup=True,
    max_active_runs=1,
    default_args={
        "owner": "data-team",
        "retries": 2,
        "retry_delay": dt.timedelta(minutes=5),
    },
    tags=["urbancart"],
) as dag:

    wait_for_sales = PythonSensor(
        task_id="wait_for_sales",
        python_callable=enough_files,
        mode="reschedule",
        poke_interval=10 * 60,
        timeout=3 * 60 * 60,
    )

    @task(task_id="create_tables")
    def create_tables():
        from urbancart import warehouse

        conn = get_conn()
        try:
            warehouse.create_tables(conn)
        finally:
            conn.close()

    @task(task_id="load_sales")
    def load_sales(logical_date=None):
        from urbancart import files, transform, warehouse

        landing_dir = get_landing_dir()
        business_date = get_business_date(logical_date)
        expected = files.expected_stores(landing_dir, business_date)
        catalog = transform.load_catalog(landing_dir)

        batches = {}
        for store_id, path in files.list_sales_files(landing_dir, business_date).items():
            if store_id in expected:
                batches[store_id] = transform.read_sales_file(path, business_date, catalog)

        conn = get_conn()
        try:
            warehouse.load_sales(conn, business_date, batches)
        finally:
            conn.close()

        return {
            "business_date": business_date.isoformat(),
            "stores": len(batches),
            "rows_loaded": sum(len(batch.rows) for batch in batches.values()),
        }

    @task(task_id="check_quality")
    def check_quality(logical_date=None):
        from airflow.exceptions import AirflowFailException
        from urbancart import warehouse

        max_reject_rate = float(Variable.get("urbancart_max_reject_rate", default="0.05"))
        conn = get_conn()
        try:
            problems = warehouse.check_quality(conn, get_business_date(logical_date), max_reject_rate)
        finally:
            conn.close()

        if problems:
            raise AirflowFailException("Quality check failed: " + ", ".join(problems))

    @task(task_id="build_daily_summary")
    def build_daily_summary(logical_date=None):
        from urbancart import warehouse
        conn = get_conn()
        try:
            warehouse.build_daily_summary(conn, get_business_date(logical_date))
        finally:
            conn.close()

    @task(task_id="write_report")
    def write_report(logical_date=None):
        import json
        from pathlib import Path

        from urbancart import files, report

        landing_dir = get_landing_dir()
        business_date = get_business_date(logical_date)
        expected = files.expected_stores(landing_dir, business_date)
        found = files.list_sales_files(landing_dir, business_date)

        conn = get_conn()
        try:
            result = report.build_report(conn, business_date, expected, found)
        finally:
            conn.close()

        reports_dir = Path(Variable.get("urbancart_reports_dir", default="/opt/airflow/reports"))
        reports_dir.mkdir(parents=True, exist_ok=True)
        report_file = reports_dir / f"{business_date.isoformat()}.json"
        report_file.write_text(json.dumps(result, indent=2), encoding="utf-8")

    (
        [wait_for_sales, create_tables()]
        >> load_sales()
        >> check_quality()
        >> build_daily_summary()
        >> write_report()
    )