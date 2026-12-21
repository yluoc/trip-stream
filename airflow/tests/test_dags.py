from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag
from airflow.serialization.decoders import decode_timetable
from airflow.serialization.encoders import encode_timetable
from airflow.timetables.base import TimeRestriction

DAGS = Path(__file__).parent.parent / "dags"


@pytest.fixture(scope="module")
def dagbag():
    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    return bag


def timetable(dag):
    """The timetable as the scheduler sees it, after serialization."""
    return decode_timetable(encode_timetable(dag.timetable))


def edges(dag):
    return {(t.task_id, d) for t in dag.tasks for d in t.downstream_task_ids}


def test_daily_tasks_over_the_utc_day(dagbag):
    dag = dagbag.dags["tripstream_daily"]
    chain = [
        "wait_closed",
        "dq_blocking",
        "rebuild_day",
        "parity_check",
        "rollups",
        "publish_cassandra",
        "maintenance",
    ]
    assert set(dag.task_ids) == set(chain) | {"dq_warnings", "dbt_build"}
    assert edges(dag) == set(zip(chain, chain[1:], strict=False)) | {
        ("parity_check", "dq_warnings"),
        ("rollups", "dbt_build"),
        ("dbt_build", "maintenance"),
    }
    assert 'run_date: "{{ data_interval_start | ds }}"' in (
        dag.task_dict["dbt_build"].bash_command
    )
    assert dag.catchup and dag.max_active_runs == 1
    assert timetable(dag).summary == "0 0 * * *"
    assert dag.task_dict["wait_closed"].mode == "reschedule"
    for task_id in [*chain[1:], "dq_warnings"]:
        args = dag.task_dict[task_id].application_args
        assert args[0] == task_id.replace("_", "-")
        assert args[1:] == ["--day", "{{ data_interval_start | ds }}"]


def test_daily_processes_the_interval_start_day(dagbag):
    import pendulum

    dag = dagbag.dags["tripstream_daily"]
    first = timetable(dag).next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(earliest=dag.start_date, latest=None, catchup=True),
    )
    assert first.data_interval.start == pendulum.datetime(2025, 1, 1, tz="UTC")
    assert first.data_interval.end == pendulum.datetime(2025, 1, 2, tz="UTC")
    assert first.run_after == first.data_interval.end


def test_bootstrap_is_manual_and_maps_one_job_per_month(dagbag):
    dag = dagbag.dags["tripstream_bootstrap"]
    assert timetable(dag).summary == "None"
    assert edges(dag) == {("month_files", "bootstrap")}
    assert dag.params["first_month"] == "2025-01"
