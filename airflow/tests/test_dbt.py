"""dbt build is safe to re-run for a date (make test-analytics).

Runs inside the scheduler against the compose stack, on a day the daily DAG has already
processed (ANALYTICS_DAY, default 2025-02-10): builds it twice and checks that the
incremental models hold the same rows for that day after each build, and that the other
days' rows were not touched.
"""

import os
import subprocess
from datetime import date

import pytest
from pyiceberg.expressions import EqualTo
from tripstream_spark import catalog

pytestmark = pytest.mark.skipif(
    not os.environ.get("TRIPSTREAM_STACK"), reason="needs the compose stack"
)

DAY = date.fromisoformat(os.environ.get("ANALYTICS_DAY", "2025-02-10"))
INCREMENTAL = ["fct_zone_hour", "wait_zone_hour", "airport_trips_hourly"]
DBT = "/opt/airflow/dbt-venv/bin/dbt"


def build():
    subprocess.run(
        [DBT, "build", "--vars", f'{{run_date: "{DAY.isoformat()}"}}'], check=True
    )


def rows(table):
    """The whole table, so a rebuild that touched another day fails too."""
    arrow = catalog().load_table(f"analytics.{table}").scan().to_arrow()
    return sorted((tuple(r.values()) for r in arrow.to_pylist()), key=repr)


def test_rebuilding_a_day_changes_nothing():
    build()
    first = {t: rows(t) for t in INCREMENTAL}
    for t in INCREMENTAL:
        table = catalog().load_table(f"analytics.{t}")
        assert table.scan(row_filter=EqualTo("day", DAY)).to_arrow().num_rows > 0, t
    build()
    assert {t: rows(t) for t in INCREMENTAL} == first
