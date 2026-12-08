from datetime import datetime, timezone

from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.providers.postgres.hooks.postgres import PostgresHook

from etl.pipeline import run_quality_checks


def _with_dwh(function, *args, **kwargs):
    connection = PostgresHook(postgres_conn_id="dwh_postgres").get_conn()
    try:
        with connection:
            return function(connection, *args, **kwargs)
    finally:
        connection.close()


with DAG(
    dag_id="quality_demo",
    description="Показывает, что проверки качества валят задачу на плохих данных",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    tags=["hw2", "quality"],
) as dag:
    @task
    def prepare_bad_copy():
        def _prepare(connection):
            with connection.cursor() as cursor:
                cursor.execute("DROP TABLE IF EXISTS dq.books_bad")
                cursor.execute("CREATE TABLE dq.books_bad AS SELECT * FROM ods.books")
                cursor.execute(
                    """
                    INSERT INTO dq.books_bad
                        (book_id, title, author_count, subject_count,
                         birth_year, death_year, language, download_count)
                    VALUES (999999, 'Bad row', 5, 5, -5000, -6000, 'xx1', 0)
                    """
                )
        _with_dwh(_prepare)

    @task
    def run_checks(**context):
        return _with_dwh(
            run_quality_checks,
            table="dq.books_bad",
            run_id=context["run_id"],
        )

    @task(trigger_rule="all_done")
    def cleanup():
        def _cleanup(connection):
            with connection.cursor() as cursor:
                cursor.execute("DROP TABLE IF EXISTS dq.books_bad")
        _with_dwh(_cleanup)

    @task(trigger_rule="all_done")
    def assert_failure(**context):
        task_state = context["dag_run"].get_task_instance("run_checks").state
        if task_state != "success":
            raise AirflowException("Проверки качества упали, как и ожидалось")

    prepare = prepare_bad_copy()
    run = run_checks()
    clean = cleanup()
    prepare >> run >> clean >> assert_failure()
