from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from etl.pipeline import (
    QualityCheckError,
    load_raw,
    read_batch,
    run_quality_checks,
    transform_ods,
    update_scd2,
)


def _with_dwh(function, *args, **kwargs):
    connection = PostgresHook(postgres_conn_id="dwh_postgres").get_conn()
    try:
        with connection:
            return function(connection, *args, **kwargs)
    finally:
        connection.close()


with DAG(
    dag_id="gutendex_incremental",
    description="Инкрементальная загрузка Gutendex: raw -> ODS -> SCD2 + dbt",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["hw2", "gutendex"],
    params={"batch_id": Param(1, type="integer", minimum=1)},
) as dag:
    @task(retries=2, retry_delay=timedelta(seconds=20))
    def extract_batch(**context):
        batch_id = (context["dag_run"].conf or {}).get("batch_id")
        if batch_id is None:
            batch_id = context["params"].get("batch_id", 1)
        meta = read_batch(int(batch_id))
        context["ti"].log.info("Партия: %s", meta)
        return meta

    def _batch_meta(context):
        return context["ti"].xcom_pull(task_ids="extract_batch")

    @task(retries=2, retry_delay=timedelta(seconds=20))
    def load_raw_task(**context):
        return _with_dwh(load_raw, _batch_meta(context))

    @task(retries=2, retry_delay=timedelta(seconds=20))
    def transform_ods_task(**context):
        return _with_dwh(transform_ods, _batch_meta(context))

    @task(retries=1)
    def quality_checks_task(**context):
        meta = _batch_meta(context)
        try:
            return _with_dwh(
                run_quality_checks,
                batch_id=meta["batch_id"],
                run_id=context["run_id"],
            )
        except QualityCheckError as exc:
            raise AirflowException(str(exc)) from exc

    @task(retries=1)
    def scd2_task(**context):
        return _with_dwh(update_scd2, _batch_meta(context))

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "dbt build "
            "--project-dir /opt/airflow/dbt "
            "--profiles-dir /opt/airflow/dbt"
        ),
        append_env=True,
        retries=1,
    )

    meta = extract_batch()
    raw = load_raw_task()
    ods = transform_ods_task()
    checks = quality_checks_task()
    scd2 = scd2_task()

    meta >> raw >> ods >> checks
    checks >> scd2
    checks >> dbt_build
