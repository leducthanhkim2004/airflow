"""Offline contract between the MWAA DAG bundle, EMR and ../spark-app."""

import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pendulum
import pytest
from airflow.models import DagBag
from airflow.serialization.serialized_objects import SerializedDAG
from botocore.session import Session
from botocore.validate import validate_parameters

from cdp_airflow_optima_dm_utils.config import MWAA
from cdp_airflow_optima_dm_utils.historical_generator import execute_historical_steps

ROOT = Path(__file__).resolve().parents[1]
LOAN = "cdp_t_optima_automated_cic_loan"
MONTHLY = "cdp_t_optima_monthly_hist_load"
EMR = Session().get_service_model("emr")


@pytest.fixture(scope="module")
def dags():
    with patch.dict(MWAA, profile="spark-app", schedules={}):
        bag = DagBag(dag_folder=str(ROOT / "dags"), include_examples=False)
        assert not bag.import_errors
        assert set(bag.dags) == {LOAN, LOAN + "_manual", MONTHLY}
        yield bag.dags


def context():
    now = pendulum.datetime(2026, 8, 31, 18, tz="UTC")
    return {
        "dag_run": SimpleNamespace(conf={"emr_cluster_id": "j-unrelated"}),
        "task_instance": SimpleNamespace(xcom_pull=lambda **kwargs: "j-own"),
        "data_interval_end": now,
        "logical_date": now,
        "var": {
            "value": {
                "optima_runtime_sha256": "a" * 64,
                "optima_infra_bucket": "my-bucket",
                "optima_emr_subnet_id": "subnet-12345678",
            }
        },
    }


def test_dag_serialization_and_manifest(dags):
    for dag in dags.values():
        assert dag.schedule_interval is None
        assert "trigger_validation" not in dag.task_ids
        assert "business_date_check" not in dag.task_ids
        SerializedDAG.from_dict(SerializedDAG.to_dict(dag))
        create = next(t for t in dag.tasks if t.task_id.startswith("create_emr_"))
        params = create.render_template(create.job_flow_overrides, context())
        validate_parameters(params, EMR.operation_model("RunJobFlow").input_shape)
        assert "{{" not in json.dumps(params)
        assert "CustomAmiId" not in params
        bootstrap = params["BootstrapActions"][0]["ScriptBootstrapAction"]
        assert bootstrap["Path"] == "s3://my-bucket/dev/bootstrap.sh"
        assert bootstrap["Args"] == ["s3://my-bucket/dev/python38.tar.gz", "a" * 64]
        assert params["AutoTerminationPolicy"]["IdleTimeout"] == 3600
        assert create.aws_conn_id is None
        for task in dag.tasks:
            if hasattr(task, "job_flow_id"):
                assert task.render_template(task.job_flow_id, context()) == "j-own"


def assert_spark_step(step):
    validate_parameters(
        {"JobFlowId": "j-own", "Steps": [step]}, EMR.operation_model("AddJobFlowSteps").input_shape
    )
    args = step["HadoopJarStep"]["Args"]
    prefix = "s3://my-bucket/dev/"
    assert args[args.index("--py-files") + 1].split(",") == [
        prefix + name for name in ("spark_app.zip", "spark_env.zip", "deps.zip")
    ]
    argv = args[args.index(prefix + "main.py") + 1 :]
    assert argv == ["--env", "dev", "--actual-date", "2026-09-01", "--job-names", "automated_cic_loan"]
    entrypoint = ROOT.parent / "spark-app" / "main.py"
    if entrypoint.exists():
        spec = importlib.util.spec_from_file_location("optima_entrypoint", entrypoint)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        run = MagicMock()
        module.main(argv, load_env=MagicMock(), run=run)
        run.assert_called_once_with(
            {"env": "dev", "actual_date": "2026-09-01", "job_names": ["automated_cic_loan"]}
        )


@pytest.mark.parametrize("dag_id", [LOAN, LOAN + "_manual"])
def test_submission(dags, dag_id):
    task = dags[dag_id].get_task("run_automated_cic_loan")
    assert_spark_step(task.render_template(task.steps, context())[0])


@patch("cdp_airflow_optima_dm_utils.historical_generator.EmrHook")
def test_history(hook, dags):
    dag = dags[MONTHLY]
    task = dag.get_task("execute_historical_steps")
    kwargs = task.render_template(task.op_kwargs, context())
    ti = MagicMock()
    ti.xcom_pull.side_effect = ["j-own", {"tables": ["automated_cic_loan"], "execution_dates": ["2026-09-01"]}]
    client = hook.return_value.get_conn.return_value
    client.add_job_flow_steps.return_value = {"StepIds": ["s-test"]}
    client.describe_step.return_value = {"Step": {"Status": {"State": "COMPLETED"}}}
    execute_historical_steps(ti=ti, dag=dag, **kwargs)
    assert_spark_step(client.add_job_flow_steps.call_args.kwargs["Steps"][0])


@pytest.mark.parametrize(
    "dag_id,step_state",
    [
        (LOAN, "COMPLETED"),
        (LOAN + "_manual", "COMPLETED"),
        (MONTHLY, "COMPLETED"),
        (LOAN + "_manual", "FAILED"),
    ],
)
def test_airflow_run_with_emr_stub(dags, dag_id, step_state, monkeypatch):
    """Use real TaskInstances, including XCom, sensors and cleanup, with an offline EMR client."""
    from airflow.providers.amazon.aws.hooks.emr import EmrHook
    from unittest.mock import PropertyMock

    monkeypatch.setenv("AIRFLOW_VAR_OPTIMA_INFRA_BUCKET", "my-bucket")
    monkeypatch.setenv("AIRFLOW_VAR_OPTIMA_RUNTIME_SHA256", "a" * 64)
    monkeypatch.setenv("AIRFLOW_VAR_OPTIMA_EMR_SUBNET_ID", "subnet-12345678")
    client = MagicMock()
    client.meta.region_name = "ap-southeast-1"
    client.meta.partition = "aws"
    ok = {"ResponseMetadata": {"HTTPStatusCode": 200}}
    client.run_job_flow.return_value = {**ok, "JobFlowId": "j-own"}
    client.describe_cluster.return_value = {
        **ok,
        "Cluster": {"LogUri": "s3://my-bucket/emr-logs/", "Status": {"State": "TERMINATED"}},
    }
    client.add_job_flow_steps.return_value = {**ok, "StepIds": ["s-test"]}
    client.describe_step.return_value = {**ok, "Step": {"Status": {"State": step_state}}}
    client.terminate_job_flows.return_value = ok
    conf = {"business_date": "2026-09-01"}
    if dag_id == MONTHLY:
        conf = {"table": "automated_cic_loan", "dates_to_process": ["2026-09-01"]}
    dag = dags[dag_id]
    for task in dag.tasks:
        monkeypatch.setattr(task, "retries", 0)
    with patch.object(EmrHook, "conn", new_callable=PropertyMock, return_value=client), patch.object(
        EmrHook, "get_conn", return_value=client
    ):
        day = 1 if step_state == "COMPLETED" else 2
        run = dag.test(execution_date=pendulum.datetime(2026, 9, day, tz="UTC"), run_conf=conf)
    assert run.state == ("success" if step_state == "COMPLETED" else "failed")
    client.run_job_flow.assert_called_once()
    assert_spark_step(client.add_job_flow_steps.call_args.kwargs["Steps"][0])
    client.describe_step.assert_called_once_with(ClusterId="j-own", StepId="s-test")
    client.terminate_job_flows.assert_called_once_with(JobFlowIds=["j-own"])
