"""
example_data_job_dag.py

Amac: Data servisindeki bir job'u tetikleyip sonucu kontrol eden basit bir DAG.
Bu DAG, Airflow kurulumunun dogrulanmasi (en az 1 DAG'in basarili calismasi)
icin kullanilabilir.

Varsayimlar:
- data-service, "data-platform" namespace'inde ve 8080 portunda calisiyor.
- Servis /health (GET) ve /run-job (POST) endpoint'lerine sahip.
  Kendi data servisinin endpoint'lerine gore bu kisimlari guncelle.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.http.sensors.http import HttpSensor

DATA_SERVICE_CONN_ID = "data_service_default"

default_args = {
    "owner": "data-platform",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="example_data_job_dag",
    description="Data servisindeki bir job'u tetikler ve dogrular",
    default_args=default_args,
    schedule=None,  # manuel tetikleme icin; ihtiyaca gore cron ifadesi verilebilir
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["example", "data-service", "k8s"],
) as dag:

    check_service_health = HttpSensor(
        task_id="check_data_service_health",
        http_conn_id=DATA_SERVICE_CONN_ID,
        endpoint="health",
        timeout=30,
        poke_interval=5,
        mode="poke",
    )

    trigger_data_job = HttpOperator(
        task_id="trigger_data_job",
        http_conn_id=DATA_SERVICE_CONN_ID,
        endpoint="run-job",
        method="POST",
        data='{"job_name": "daily_ingestion"}',
        headers={"Content-Type": "application/json"},
        log_response=True,
    )

    def _verify_result(**context):
        response_text = context["ti"].xcom_pull(task_ids="trigger_data_job")
        print(f"Data servisinden donen sonuc: {response_text}")
        # Burada gercek is mantigina gore (ornegin donen JSON icindeki "status"
        # alanina bakarak) basari/basarisizlik kontrolu eklenebilir.

    verify_result = PythonOperator(
        task_id="verify_result",
        python_callable=_verify_result,
    )

    check_service_health >> trigger_data_job >> verify_result