"""Shared spark-submit settings for the tripstream DAGs (not a DAG file)."""

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

JAR = "/jobs/spark-jobs-all.jar"
CATALOG = {
    "uri": "postgresql+psycopg2://tripstream:tripstream@postgres:5432/iceberg_catalog",
    "s3.endpoint": "http://minio:9000",
    "s3.access-key-id": "minioadmin",
    "s3.secret-access-key": "minioadmin",
    "s3.region": "us-east-1",
}

# Client mode (the spark_default connection): the driver runs inside the task on the
# scheduler container, and executors on spark-worker connect back to it by service name.
SUBMIT = {
    "application": JAR,
    "java_class": "tripstream.spark.Main",
    "conf": {
        "spark.driver.host": "airflow-scheduler",
        "spark.driver.bindAddress": "0.0.0.0",
        "spark.ui.enabled": "false",
    },
    "driver_memory": "1g",
    "executor_memory": "3g",
    "executor_cores": 4,
    "total_executor_cores": 4,
}


def spark_task(command: str, *args: str, **kwargs) -> SparkSubmitOperator:
    return SparkSubmitOperator(
        task_id=command.replace("-", "_"),
        name=f"tripstream-{command}",
        application_args=[command, *args],
        **SUBMIT,
        **kwargs,
    )


def catalog():
    from pyiceberg.catalog.sql import SqlCatalog

    return SqlCatalog("tripstream", **CATALOG)
