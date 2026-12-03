"""DAG Airflow: ETL batch data CNC. MongoDB -> data quality -> fitur, HI, RUL -> star schema PostgreSQL.

Berjalan tiap jam (jam penuh saja yang diproses; jam terakhir dihitung ulang untuk menyerap pesan terlambat).
Run pertama memproses seluruh riwayat (backfill 7 hari).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from etl import pipeline

with DAG(
    dag_id="cnc_pipeline",
    description="ETL data CNC: Mongo -> data quality -> HI/RUL -> star schema PostgreSQL",
    start_date=datetime(2026, 11, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["pid", "cnc"],
) as dag:
    load = PythonOperator(task_id="extract_clean_load", python_callable=pipeline.etl_load)
    gate = PythonOperator(task_id="dq_gate", python_callable=pipeline.dq_gate)
    rul = PythonOperator(task_id="predict_rul", python_callable=lambda ti: pipeline.predict_rul(ti.xcom_pull(task_ids="extract_clean_load")))
    alerts = PythonOperator(task_id="build_alerts", python_callable=pipeline.build_alerts)

    load >> gate >> rul >> alerts
