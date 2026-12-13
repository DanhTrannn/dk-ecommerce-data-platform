from contextlib import contextmanager
from fcntl import LOCK_EX, LOCK_NB, LOCK_SH, flock
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import Variable
from airflow.sdk.configuration import conf
from airflow.sdk.exceptions import AirflowFailException

INIT = "lakehouse_oltp_init"
FULL = "lakehouse_oltp_full_daily"
INCREMENTAL = "lakehouse_oltp_incremental_daily"
SYNC = "lakehouse_oltp_sync"
PURGE = "lakehouse_oltp_purge"
LOAD_DAGS = (INIT, FULL, INCREMENTAL, SYNC)
STATE = "lakehouse_oltp_run_lock"


@contextmanager
def worker_lock(mode):
    # LocalExecutor workers share the persistent airflow-logs volume.
    path = Path(conf.get("logging", "base_log_folder")) / "lakehouse-oltp.lock"
    with path.open("a") as handle:
        flock(handle, mode)
        yield


def reserve_run(ti):
    owner = [ti.dag_id, ti.run_id]
    purge = ti.dag_id == PURGE
    try:
        with worker_lock(LOCK_EX | LOCK_NB):
            state = Variable.get(STATE, default={}, deserialize_json=True)
            previous = state.get("owner")
            if previous and previous != owner and ti.get_dr_count(
                previous[0], run_ids=[previous[1]], states=["queued", "running"]
            ):
                if purge:
                    raise AirflowFailException(f"OLTP load is active: {' / '.join(previous)}")
                return False

            if purge:
                if any(ti.get_dr_count(dag_id, states=["running"]) for dag_id in LOAD_DAGS):
                    raise AirflowFailException("OLTP loads must be idle before purge")
                load = state.get("load")
                if load and not ti.get_dr_count(load[0], run_ids=[load[1]], states=["success"]):
                    raise AirflowFailException("Complete the latest OLTP load before purge")
                sync = state.get("sync")
                if not sync or not ti.get_dr_count(SYNC, run_ids=[sync], states=["success"]):
                    raise AirflowFailException("Complete lakehouse_oltp_sync after the latest load before purge")
            elif ti.dag_id == SYNC:
                state["sync"] = ti.run_id
            elif ti.dag_id in (INIT, INCREMENTAL):
                state["load"] = owner
                state.pop("sync", None)

            state["owner"] = owner
            Variable.set(STATE, state, serialize_json=True)
    except BlockingIOError:
        if purge:
            raise AirflowFailException("OLTP tasks are still executing") from None
        return False
    return True


def reserve_pipeline():
    return PythonSensor(task_id="reserve_pipeline", python_callable=reserve_run, mode="reschedule")


class PipelineTask:
    def execute(self, context):
        ti = context["ti"]
        with worker_lock(LOCK_SH):
            state = Variable.get(STATE, default={}, deserialize_json=True)
            if state.get("owner") != [ti.dag_id, ti.run_id]:
                raise AirflowFailException("This run no longer owns the OLTP pipeline; rerun from reserve_pipeline")
            return super().execute(context)


class PipelinePythonOperator(PipelineTask, PythonOperator):
    pass


class PipelineBashOperator(PipelineTask, BashOperator):
    pass
