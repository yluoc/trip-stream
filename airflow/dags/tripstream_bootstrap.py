"""Loads TLC months from /data/tlc into events_raw, one Spark job per month.

Each month overwrites only its own file's rows (trip ids carry the file's hash),
so re-running a month or an overlapping range is safe.
"""

from pathlib import Path

import pendulum
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG, Param, task
from tripstream_spark import SUBMIT

MONTH = r"^\d{4}-(0[1-9]|1[0-2])$"


@task
def month_files(params) -> list[list[str]]:
    first = pendulum.from_format(params["first_month"], "YYYY-MM", tz="UTC")
    last = pendulum.from_format(params["last_month"], "YYYY-MM", tz="UTC")
    if last < first:
        raise ValueError(f"last_month {params['last_month']} is before first_month")
    args, m = [], first
    while m <= last:
        f = Path(f"/data/tlc/fhvhv_tripdata_{m.format('YYYY-MM')}.parquet")
        if not f.is_file():
            raise FileNotFoundError(
                f"{f} (run make tlc-data MONTHS={m.format('YYYY-MM')})"
            )
        args.append(["bootstrap", "--files", str(f)])
        m = m.add(months=1)
    return args


with DAG(
    dag_id="tripstream_bootstrap",
    schedule=None,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    params={
        "first_month": Param("2025-01", type="string", pattern=MONTH),
        "last_month": Param("2025-01", type="string", pattern=MONTH),
    },
    doc_md=__doc__,
) as dag:
    # One month at a time: the Spark cluster has a single worker.
    SparkSubmitOperator.partial(
        task_id="bootstrap",
        name="tripstream-bootstrap",
        max_active_tis_per_dagrun=1,
        **SUBMIT,
    ).expand(application_args=month_files())
