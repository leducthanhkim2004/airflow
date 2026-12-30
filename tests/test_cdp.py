"""Unit and contract tests for Project Optima datamart DAGs.

Tests scheduled DAGs, manual companions, validation DAGs, and the two unified
unscheduled historical backfill DAGs (cdp_t_optima_monthly_hist_load and
cdp_t_optima_daily_hist_load).
"""

from datetime import timedelta
import json
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pendulum
import pytest
from airflow import DAG, macros
from airflow.exceptions import AirflowException
from airflow.models import DagBag, DagRun, TaskInstance
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.trigger_rule import TriggerRule
from botocore.exceptions import ClientError
from cdp_airflow_holiday_check.holiday_check_operator import HolidayCheckOperator
from jinja2 import Template

from cdp_airflow_optima_dm_utils.business_date import (
    DAILY_BUSINESS_DATE,
    FIRST_AND_THIRD_BUSINESS_DAY_QUERY,
    FIRST_BUSINESS_DAY_QUERY,
    MANUAL_DAILY_BUSINESS_DATE,
    MANUAL_MONTHLY_BUSINESS_DATE,
    MONTHLY_BUSINESS_DATE,
)
from cdp_airflow_optima_dm_utils.config import MWAA, DEFAULT_SPARK_CONFIG, get_config
from cdp_airflow_optima_dm_utils.dag_generator import (
    DagGenerator,
    DspGapHolidayCheckOperator,
    ManualDagGenerator,
    calculate_spark_config,
    derive_pipeline_name,
)
from cdp_airflow_optima_dm_utils.historical_generator import (
    HistoricalEmrTerminateJobFlowOperator,
    _check_step_state,
    _latest_run_failed_cleanup,
    _poll_emr_step,
    _query_run_task_instances,
    _resolve_poll_interval,
    _sort_jobs_topologically,
    _tis_cleaned_up_successfully,
    build_emr_step,
    check_other_historical_dag_idle,
    execute_historical_steps,
    get_catalog_tables,
    resolve_daily_conf,
    resolve_monthly_conf,
)

CIC_CUSTOMER_DAG_ID = "cdp_t_optima_automated_cic_customer"
CIC_LOAN_DAG_ID = "cdp_t_optima_automated_cic_loan"
DAILY_APP_REASSIGNMENT_DAG_ID = "cdp_t_optima_daily_app_reassignment"
DAILY_BOOKING_VOLUME_DAG_ID = "cdp_t_optima_booking_volume"
CIC_CUSTOMER_VAL_DAG_ID = "cdp_optima_automated_cic_customer_validation"
CIC_LOAN_VAL_DAG_ID = "cdp_optima_automated_cic_loan_validation"
DAILY_APP_REASSIGNMENT_VAL_DAG_ID = "cdp_optima_daily_app_reassignment_validation"
DAILY_BOOKING_VOLUME_VAL_DAG_ID = "cdp_optima_booking_volume_validation"
VALIDATION_DAG_IDS = {
    CIC_CUSTOMER_VAL_DAG_ID,
    CIC_LOAN_VAL_DAG_ID,
    DAILY_APP_REASSIGNMENT_VAL_DAG_ID,
    DAILY_BOOKING_VOLUME_VAL_DAG_ID,
}

MONTHLY_HIST_DAG_ID = "cdp_t_optima_monthly_hist_load"
DAILY_HIST_DAG_ID = "cdp_t_optima_daily_hist_load"
EXPECTED_HIST_DAG_IDS = {MONTHLY_HIST_DAG_ID, DAILY_HIST_DAG_ID}
MIGRATION_DAG_ID = "cdp_t_optima_dm_migration"
ROLLBACK_MIGRATION_DAG_ID = "cdp_t_optima_dm_rollback_migration"
MIGRATION_DAG_IDS = {MIGRATION_DAG_ID, ROLLBACK_MIGRATION_DAG_ID}

EXPECTED_SCHEDULES = {
    DAILY_APP_REASSIGNMENT_DAG_ID: "0 14 * * *",
    DAILY_BOOKING_VOLUME_DAG_ID: "0 14 * * *",
    CIC_CUSTOMER_DAG_ID: "0 13 1-10 * *",
    CIC_LOAN_DAG_ID: "0 14 1-10 * *",
}

EXPECTED_MANUAL_DAG_IDS = {f"{dag_id}_manual" for dag_id in EXPECTED_SCHEDULES}
EXPECTED_MAIN_DAG_IDS = set(EXPECTED_SCHEDULES).union(
    EXPECTED_MANUAL_DAG_IDS,
    VALIDATION_DAG_IDS,
    EXPECTED_HIST_DAG_IDS,
)
ALL_EXPECTED_DAG_IDS = EXPECTED_MAIN_DAG_IDS.union(
    MIGRATION_DAG_IDS,
)

EXPECTED_JOB_NAMES = {
    DAILY_APP_REASSIGNMENT_DAG_ID: ["daily_app_reassignment"],
    DAILY_BOOKING_VOLUME_DAG_ID: ["booking_volume"],
    CIC_CUSTOMER_DAG_ID: ["automated_cic_cust_info"],
    CIC_LOAN_DAG_ID: ["automated_cic_loan_info"],
}

EXPECTED_VALIDATION_DAG_IDS = {
    DAILY_APP_REASSIGNMENT_DAG_ID: DAILY_APP_REASSIGNMENT_VAL_DAG_ID,
    DAILY_BOOKING_VOLUME_DAG_ID: DAILY_BOOKING_VOLUME_VAL_DAG_ID,
    CIC_CUSTOMER_DAG_ID: CIC_CUSTOMER_VAL_DAG_ID,
    CIC_LOAN_DAG_ID: CIC_LOAN_VAL_DAG_ID,
}

EXPECTED_LEAF_CHECKS = {
    DAILY_APP_REASSIGNMENT_DAG_ID: {"check_daily_app_reassignment"},
    DAILY_BOOKING_VOLUME_DAG_ID: {"check_booking_volume"},
    CIC_CUSTOMER_DAG_ID: {"check_automated_cic_customer"},
    CIC_LOAN_DAG_ID: {"check_automated_cic_loan"},
}


@pytest.fixture(scope="module", autouse=True)
def cdp_profile():
    with patch.dict(MWAA, profile="cdp", schedules=EXPECTED_SCHEDULES):
        with patch.dict(os.environ, AIRFLOW_VAR_ENV="dev", AIRFLOW_VAR_CDP_ATHENA_WORKGROUP="primary"):
            yield


@pytest.fixture(scope="module")
def dags():
    dag_bag = DagBag(dag_folder=str(Path(__file__).parents[1] / "dags"), include_examples=False)
    assert dag_bag.import_errors == {}
    assert set(dag_bag.dags) == ALL_EXPECTED_DAG_IDS
    return dag_bag.dags


@pytest.mark.parametrize("dag_id", list(EXPECTED_SCHEDULES))
def test_dag_contract(dags, dag_id):
    dag = dags[dag_id]
    assert dag.schedule_interval == EXPECTED_SCHEDULES[dag_id]
    assert dag.timezone.name == "Asia/Manila"
    assert dag.catchup is False
    assert dag.get_task("end").sla == timedelta(hours=2)
    assert dag.default_args.get("retries") == 1
    assert dag.default_args.get("retry_delay") == timedelta(minutes=5)


def get_expected_cluster_name(dag_id: str) -> str:
    if "daily_app_reassignment" in dag_id:
        return "cdp_optima_daily_app_reassignment_dm"
    if "booking_volume" in dag_id:
        return "cdp_optima_booking_volume_dm"
    if "customer" in dag_id:
        return "cdp_optima_automated_cic_customer_dm"
    if "loan" in dag_id:
        return "cdp_optima_automated_cic_loan_dm"
    if "monthly_hist" in dag_id:
        return "cdp_optima_monthly_hist_load_dm"
    if "daily_hist" in dag_id:
        return "cdp_optima_daily_hist_load_dm"
    raise ValueError(f"Unknown pipeline for dag_id: {dag_id}")


@pytest.mark.parametrize("dag_id", list(EXPECTED_MANUAL_DAG_IDS))
def test_manual_dag_contract(dags, dag_id):
    dag = dags[dag_id]
    cluster_name = get_expected_cluster_name(dag_id)
    create_task = f"create_emr_{cluster_name}"
    term_task = f"terminate_emr_{cluster_name}"

    assert dag.schedule_interval is None
    assert dag.timezone.name == "Asia/Manila"
    assert dag.catchup is False
    assert not any(task.task_id.startswith("wait_for_") for task in dag.tasks)
    assert not any(isinstance(task, HolidayCheckOperator) for task in dag.tasks)
    assert dag.get_task("start").downstream_task_ids == {create_task}
    assert dag.get_task(term_task).trigger_rule == TriggerRule.ALL_DONE
    assert dag.get_task(term_task).downstream_task_ids == {"end"}


@pytest.mark.parametrize("val_dag_id", list(VALIDATION_DAG_IDS))
def test_validation_dag_contract(dags, val_dag_id):
    dag = dags[val_dag_id]
    cluster_name = get_expected_cluster_name(val_dag_id)
    create_task = f"create_emr_{cluster_name}"
    term_task = f"terminate_emr_{cluster_name}"

    assert dag.schedule_interval is None
    assert dag.timezone.name == "Asia/Manila"
    assert dag.catchup is False
    assert dag.get_task("start").downstream_task_ids == {create_task}
    assert create_task in dag.get_task("run_validation").upstream_task_ids
    assert "run_validation" in dag.get_task("check_validation").upstream_task_ids
    assert {term_task, "end"} == set(dag.get_task("check_validation").downstream_task_ids)
    assert dag.get_task(term_task).trigger_rule == TriggerRule.ALL_DONE


@pytest.mark.parametrize("dag_id", list(EXPECTED_HIST_DAG_IDS))
def test_historical_dag_contract(dags, dag_id):
    dag = dags[dag_id]
    cluster_name = get_expected_cluster_name(dag_id)
    create_task = f"create_emr_{cluster_name}"
    term_task = f"terminate_emr_{cluster_name}"

    other_dag_id = DAILY_HIST_DAG_ID if dag_id == MONTHLY_HIST_DAG_ID else MONTHLY_HIST_DAG_ID

    assert dag.schedule_interval is None
    assert dag.timezone.name == "Asia/Manila"
    assert dag.catchup is False
    assert dag.max_active_runs == 1

    expected_tasks = {
        "start",
        "validate_conf",
        f"wait_for_{other_dag_id}",
        create_task,
        "execute_historical_steps",
        term_task,
        "end",
    }
    assert set(dag.task_ids) == expected_tasks

    validate_conf = dag.get_task("validate_conf")
    wait_sensor = dag.get_task(f"wait_for_{other_dag_id}")
    create_emr = dag.get_task(create_task)
    execute_steps = dag.get_task("execute_historical_steps")
    terminate_emr = dag.get_task(term_task)
    end = dag.get_task("end")

    assert isinstance(validate_conf, PythonOperator)
    assert isinstance(wait_sensor, PythonSensor)
    assert wait_sensor.mode == "reschedule"
    assert isinstance(execute_steps, PythonOperator)

    assert dag.get_task("start").downstream_task_ids == {"validate_conf"}
    assert validate_conf.downstream_task_ids == {f"wait_for_{other_dag_id}"}
    assert wait_sensor.downstream_task_ids == {create_task}
    assert create_emr.downstream_task_ids == {"execute_historical_steps", term_task}
    assert execute_steps.downstream_task_ids == {term_task, "end"}
    assert terminate_emr.downstream_task_ids == {"end"}

    assert terminate_emr.trigger_rule == TriggerRule.ALL_DONE
    assert end.trigger_rule == TriggerRule.ALL_SUCCESS


@pytest.mark.parametrize("dag_id", sorted(MIGRATION_DAG_IDS))
def test_migration_dag_contract(dags, dag_id):
    dag = dags[dag_id]
    cluster_name = "cdp_optima_migration" if dag_id == MIGRATION_DAG_ID else "cdp_optima_rollback_migration"
    create_task = f"create_emr_{cluster_name}"
    term_task = f"terminate_emr_{cluster_name}"
    run_task = "run_migration" if dag_id == MIGRATION_DAG_ID else "run_rollback_migration"
    check_task = "check_migration" if dag_id == MIGRATION_DAG_ID else "check_rollback_migration"

    assert dag.schedule_interval is None
    assert dag.timezone.name == "Asia/Manila"
    assert dag.catchup is False
    assert dag.get_task("start").downstream_task_ids == {create_task}
    assert dag.get_task(run_task).upstream_task_ids == {create_task}
    assert dag.get_task(check_task).upstream_task_ids == {run_task}
    assert dag.get_task(term_task).upstream_task_ids == {check_task}
    assert dag.get_task(term_task).downstream_task_ids == {"end"}


@pytest.mark.parametrize(
    "dag_id,expected_query,expected_predicate",
    [
        (CIC_CUSTOMER_DAG_ID, FIRST_AND_THIRD_BUSINESS_DAY_QUERY, "business_day_number in (1, 3)"),
        (CIC_LOAN_DAG_ID, FIRST_BUSINESS_DAY_QUERY, "business_day_number = 1"),
    ],
)
def test_cic_business_day_gates(dags, dag_id, expected_query, expected_predicate):
    dag = dags[dag_id]
    gate = dag.get_task("business_date_check")

    assert isinstance(gate, DspGapHolidayCheckOperator)
    assert gate.skip_if_holiday is True
    assert gate.database is None
    assert gate.workgroup == "{{ var.value.cdp_athena_workgroup }}"
    normalized_query = " ".join(gate.query.split())
    assert gate.query == expected_query
    assert "row_number() over (order by full_date)" in normalized_query.lower()
    assert 'FROM "business_days"' in normalized_query
    assert "db_name_dsp_gap_files_prepared" not in normalized_query
    assert "business_day_tag = 1" in normalized_query
    assert expected_predicate in normalized_query.lower()
    assert "date_trunc('month', full_date) = date_trunc('month', date'" in normalized_query
    assert "AS is_holiday" in normalized_query
    assert "THEN 0 ELSE 1 END" in normalized_query

    assert gate.upstream_task_ids == set()
    assert gate.downstream_task_ids == {"start"}
    assert dag.get_task("start").upstream_task_ids == {"business_date_check"}


@pytest.mark.parametrize("check_enabled", [False, None])
def test_scheduled_dag_without_business_date_check_has_no_gate(check_enabled):
    config = get_config()["dags"][CIC_CUSTOMER_DAG_ID].copy()
    if check_enabled is None:
        config.pop("business_date_check")
    else:
        config["business_date_check"] = check_enabled
    dag = DagGenerator("cdp_t_optima_cic_customer_without_gate", config).run_scheduled()

    assert "business_date_check" not in dag.task_ids
    assert dag.get_task("start").upstream_task_ids == set()


TWO_COLUMN_RESULT = {
    "ResultSet": {
        "Rows": [
            {"Data": [{"VarCharValue": "business_date"}, {"VarCharValue": "is_holiday"}]},
            {"Data": [{"VarCharValue": "2026-09-01"}, {"VarCharValue": "0"}]},
        ]
    }
}


@pytest.mark.parametrize(
    "scheduled_date,row,expected_branch",
    [
        ("2026-09-01", ("2026-09-01", "0"), {"start"}),
        ("2026-09-02", ("2026-09-01", "1"), []),
        ("2026-09-03", ("2026-09-01", "1"), []),
    ],
    ids=["bd1-runs", "non-business-day-skips", "bd3-skips-for-loan"],
)
def test_business_date_check_skips_non_target_days(scheduled_date, row, expected_branch):
    import cdp_airflow_holiday_check.holiday_check_operator as holiday_operator_module

    dag = DAG("test_holiday_gate", schedule=None, start_date=pendulum.datetime(2026, 1, 1))
    EmptyOperator(task_id="start", dag=dag)
    gate = HolidayCheckOperator(
        dag=dag,
        task_id="business_date_check",
        scheduled_business_date=scheduled_date,
        database="dsp_gap_files_prepared",
        skip_if_holiday=True,
    )
    gate >> dag.get_task("start")
    gate.hook = MagicMock()
    gate.hook.get_query_results.return_value = {
        "ResultSet": {
            "Rows": [
                {"Data": [{"VarCharValue": "business_date"}, {"VarCharValue": "is_holiday"}]},
                {"Data": [{"VarCharValue": value} for value in row]},
            ]
        }
    }
    with patch.object(holiday_operator_module.AthenaOperator, "execute"):
        with patch.object(HolidayCheckOperator, "skip_tasks"):
            gate.execute({})

    assert gate.latest_business_date == "2026-09-01"
    assert gate.choose_branch() == expected_branch


@pytest.mark.parametrize("dag_id", [CIC_CUSTOMER_DAG_ID, CIC_LOAN_DAG_ID])
def test_scheduled_business_date_check_render_across_month_boundary(dags, dag_id):
    """Scheduled business-date check renders templates and execution date T across month boundary."""
    dag = dags[dag_id]
    gate = dag.get_task("business_date_check")

    sep1_utc = pendulum.datetime(2026, 9, 1, 5, 0, tz="UTC")
    dr_sep1 = DagRun(
        dag_id=dag.dag_id,
        run_id="scheduled__2026-09-01T05:00:00+00:00",
        execution_date=sep1_utc,
        data_interval=(sep1_utc, sep1_utc),
    )
    ti_sep1 = TaskInstance(task=gate, run_id=dr_sep1.run_id)
    ti_sep1.dag_run = dr_sep1
    ctx_sep1 = ti_sep1.get_template_context()

    rendered_date_sep1 = gate.render_template(gate.scheduled_business_date, ctx_sep1)
    rendered_env_sep1 = gate.render_template(gate.env, ctx_sep1)
    rendered_conn_sep1 = gate.render_template(gate.aws_conn_id, ctx_sep1)
    rendered_query_sep1 = " ".join(gate.render_template(gate.query, ctx_sep1).split())

    assert rendered_date_sep1 == "2026-09-01"
    assert rendered_env_sep1 == "dev"
    assert rendered_conn_sep1 is None
    assert 'FROM "business_days"' in rendered_query_sep1
    assert "date'2026-09-01'" in rendered_query_sep1
    assert "db_name_fbeq_prepared" not in rendered_query_sep1
    assert "db_name_dsp_gap_files_prepared" not in rendered_query_sep1

    sep2_utc = pendulum.datetime(2026, 9, 2, 5, 0, tz="UTC")
    dr_sep2 = DagRun(
        dag_id=dag.dag_id,
        run_id="scheduled__2026-09-02T05:00:00+00:00",
        execution_date=sep2_utc,
        data_interval=(sep2_utc, sep2_utc),
    )
    ti_sep2 = TaskInstance(task=gate, run_id=dr_sep2.run_id)
    ti_sep2.dag_run = dr_sep2
    ctx_sep2 = ti_sep2.get_template_context()

    rendered_date_sep2 = gate.render_template(gate.scheduled_business_date, ctx_sep2)
    rendered_query_sep2 = " ".join(gate.render_template(gate.query, ctx_sep2).split())

    assert rendered_date_sep2 == "2026-09-02"
    assert "date'2026-09-02'" in rendered_query_sep2


def _build_gate_context(gate, execution_date):
    dag_run = DagRun(
        dag_id=gate.dag.dag_id,
        run_id="scheduled__2026-09-01T05:00:00+00:00",
        execution_date=execution_date,
        data_interval=(execution_date, execution_date),
    )
    task_instance = TaskInstance(task=gate, run_id=dag_run.run_id)
    task_instance.dag_run = dag_run
    return task_instance.get_template_context()


def _new_dsp_gap_gate():
    dag = DAG("test_dsp_gap_database", schedule=None, start_date=pendulum.datetime(2026, 1, 1))
    return DspGapHolidayCheckOperator(
        dag=dag,
        task_id="business_date_check",
        scheduled_business_date=MONTHLY_BUSINESS_DATE,
        query=FIRST_AND_THIRD_BUSINESS_DAY_QUERY,
        skip_if_holiday=True,
        workgroup="{{ var.value.cdp_athena_workgroup }}",
    )


def _mock_ssm_hook(value=None, error=None):
    ssm_client = MagicMock()
    if error is not None:
        ssm_client.get_parameter.side_effect = error
    else:
        ssm_client.get_parameter.return_value = {"Parameter": {"Value": value}}
    session = MagicMock()
    session.client.return_value = ssm_client
    hook = MagicMock()
    hook.get_session.return_value = session
    return hook, ssm_client


def test_dsp_gap_database_is_resolved_at_execution_from_ssm():
    """Rendering leaves SSM untouched; execution resolves and uses the GAP database."""
    import cdp_airflow_holiday_check.holiday_check_operator as holiday_operator_module

    gate = _new_dsp_gap_gate()
    execution_date = pendulum.datetime(2026, 9, 1, 5, 0, tz="UTC")
    context = _build_gate_context(gate, execution_date)
    hook, ssm_client = _mock_ssm_hook("gap_files-cdp-s3-prepared")
    observed = {}

    def capture_athena_execute(operator, _context):
        observed["database"] = operator.database
        observed["query"] = operator.query

    with patch.object(holiday_operator_module, "AwsBaseHook", return_value=hook) as hook_class:
        gate.render_template_fields(context)
        hook_class.assert_not_called()
        assert gate.database is None

        with patch.object(
            holiday_operator_module.AthenaOperator,
            "execute",
            autospec=True,
            side_effect=capture_athena_execute,
        ) as athena_execute:
            gate.hook = MagicMock()
            gate.hook.get_query_results.return_value = TWO_COLUMN_RESULT
            with patch.object(HolidayCheckOperator, "skip_tasks"):
                gate.execute(context)

    hook_class.assert_called_once_with(aws_conn_id=None)
    hook.get_session.assert_called_once_with(region_name=None)
    session = hook.get_session.return_value
    session.client.assert_called_once_with("ssm")
    ssm_client.get_parameter.assert_called_once_with(
        Name="/dev/db_name_dsp_gap_files_prepared",
        WithDecryption=False,
    )
    athena_execute.assert_called_once()
    assert observed["database"] == "gap_files-cdp-s3-prepared"
    assert 'FROM "business_days"' in " ".join(observed["query"].split())
    assert gate.database == "gap_files-cdp-s3-prepared"
    assert gate.latest_business_date == "2026-09-01"


@pytest.mark.parametrize("error_code", ["ParameterNotFound", "AccessDeniedException"])
def test_dsp_gap_database_ssm_errors_stop_athena_execution(error_code):
    """SSM lookup failures propagate before the calendar query is submitted."""
    import cdp_airflow_holiday_check.holiday_check_operator as holiday_operator_module

    error = ClientError(
        {"Error": {"Code": error_code, "Message": "SSM lookup failed"}},
        "GetParameter",
    )
    gate = _new_dsp_gap_gate()
    execution_date = pendulum.datetime(2026, 9, 1, 5, 0, tz="UTC")
    context = _build_gate_context(gate, execution_date)
    gate.render_template_fields(context)
    assert gate.database is None
    hook, ssm_client = _mock_ssm_hook(error=error)

    with patch.object(holiday_operator_module, "AwsBaseHook", return_value=hook):
        with patch.object(holiday_operator_module.AthenaOperator, "execute", return_value=None) as athena_execute:
            with pytest.raises(ClientError) as exc_info:
                gate.execute(context)

    assert exc_info.value.response["Error"]["Code"] == error_code
    ssm_client.get_parameter.assert_called_once_with(
        Name="/dev/db_name_dsp_gap_files_prepared",
        WithDecryption=False,
    )
    athena_execute.assert_not_called()


@pytest.mark.parametrize(
    "result_data,error_match",
    [
        ({"Rows": []}, "Empty result"),
        ({"Rows": [{"Data": [{"VarCharValue": "_col0"}]}]}, "Empty result"),
        (
            {"Rows": [{"Data": [{"VarCharValue": "_col0"}]}, {"Data": [{}]}]},
            "Empty result",
        ),
    ],
    ids=["empty-rows", "header-only", "null-value-missing-varchar"],
)
def test_holiday_check_empty_or_null_calendar_results_fail(result_data, error_match):
    """Missing calendar rows or NULL min(full_date) raise Exception rather than silently passing/skipping."""
    dag = DAG("test_holiday_fail", schedule=None, start_date=pendulum.datetime(2026, 1, 1))
    gate = HolidayCheckOperator(
        dag=dag,
        task_id="business_date_check",
        scheduled_business_date="2026-09-01",
        database="dsp_gap_files_prepared",
        skip_if_holiday=True,
    )
    gate.hook = MagicMock()
    gate.hook.get_query_results.return_value = {"ResultSet": result_data}
    gate.query_execution_id = "query_12345"

    read_results = getattr(gate, "get_query_results", None) or gate.get_latest_business_date
    with pytest.raises(Exception) as exc_info:
        read_results()
    assert error_match in str(exc_info.value)


@pytest.mark.parametrize("dag_id", list(EXPECTED_SCHEDULES))
def test_emr_cleanup_runs_without_masking_job_failure(dags, dag_id):
    dag = dags[dag_id]
    cluster_name = get_expected_cluster_name(dag_id)
    term_task = f"terminate_emr_{cluster_name}"
    terminate_emr = dag.get_task(term_task)
    leaf_checks = [dag.get_task(task_id) for task_id in EXPECTED_LEAF_CHECKS[dag_id]]

    assert terminate_emr.trigger_rule == TriggerRule.NONE_SKIPPED
    for check in leaf_checks:
        assert set(check.downstream_task_ids) == {term_task, "end", "trigger_validation"}
    assert terminate_emr.downstream_task_ids == {"trigger_validation"}
    trigger_task = dag.get_task("trigger_validation")
    assert trigger_task.downstream_task_ids == {"end"}
    assert trigger_task.trigger_dag_id == EXPECTED_VALIDATION_DAG_IDS[dag_id]


@pytest.mark.parametrize("dag_id", list(EXPECTED_SCHEDULES))
def test_validation_gated_on_leaf_step_checks(dags, dag_id):
    """trigger_validation must require successful leaf checks, not just cleanup."""
    dag = dags[dag_id]
    trigger_task = dag.get_task("trigger_validation")
    leaf_checks = [dag.get_task(task_id) for task_id in EXPECTED_LEAF_CHECKS[dag_id]]

    assert trigger_task.trigger_rule == TriggerRule.ALL_SUCCESS
    for check in leaf_checks:
        assert check.task_id in trigger_task.upstream_task_ids
    assert f"terminate_emr_{get_expected_cluster_name(dag_id)}" in trigger_task.upstream_task_ids


def test_config_matches_spark_application_contract():
    config = get_config()
    assert set(config["dags"]) == set(EXPECTED_SCHEDULES)
    for dag_id, dag_config in config["dags"].items():
        assert "schedule_interval" not in dag_config
        assert "target_location" not in dag_config
        assert "sources" not in dag_config
        assert "external_dags" not in dag_config
        assert [step["job_name"] for step in dag_config["jobs"].values()] == EXPECTED_JOB_NAMES[dag_id]
    assert config["dags"][CIC_CUSTOMER_DAG_ID]["business_date_check"] is True
    assert config["dags"][CIC_LOAN_DAG_ID]["business_date_check"] is True
    assert "validation" not in config
    assert "hist_load" not in config["dags"][CIC_CUSTOMER_DAG_ID]
    assert "hist_load" not in config["dags"][CIC_LOAN_DAG_ID]

    assert config["dags"][CIC_CUSTOMER_DAG_ID].get("pipeline") == "automated_cic_customer"
    assert config["dags"][CIC_LOAN_DAG_ID].get("pipeline") == "automated_cic_loan"
    assert config["dags"][DAILY_APP_REASSIGNMENT_DAG_ID].get("pipeline") == "daily_app_reassignment"
    assert config["dags"][DAILY_BOOKING_VOLUME_DAG_ID].get("pipeline") == "booking_volume"
    assert config["dags"][DAILY_APP_REASSIGNMENT_DAG_ID]["business_date_cadence"] == "daily"
    assert config["dags"][DAILY_BOOKING_VOLUME_DAG_ID]["business_date_cadence"] == "daily"
    for dag_id, val_dag_id in EXPECTED_VALIDATION_DAG_IDS.items():
        assert config["dags"][dag_id].get("validation_dag_id") == val_dag_id
        assert config["dags"][dag_id].get("trigger_validation") is True

    validation_config = get_config("optima_dm_validation_config.yml")
    assert "validation_dags" in validation_config
    val_dags = validation_config["validation_dags"]
    assert set(val_dags) == VALIDATION_DAG_IDS
    assert val_dags[CIC_CUSTOMER_VAL_DAG_ID].get("pipeline") == "automated_cic_customer"
    assert val_dags[CIC_LOAN_VAL_DAG_ID].get("pipeline") == "automated_cic_loan"
    assert val_dags[DAILY_APP_REASSIGNMENT_VAL_DAG_ID].get("pipeline") == "daily_app_reassignment"
    assert val_dags[DAILY_BOOKING_VOLUME_VAL_DAG_ID].get("pipeline") == "booking_volume"
    assert val_dags[CIC_CUSTOMER_VAL_DAG_ID]["job_name"] == "validation_automated_cic_cust_info"
    assert val_dags[CIC_LOAN_VAL_DAG_ID]["job_name"] == "validation_automated_cic_loan_info"
    assert val_dags[DAILY_APP_REASSIGNMENT_VAL_DAG_ID]["job_name"] == (
        "validation_daily_app_reassignment"
    )
    assert val_dags[DAILY_BOOKING_VOLUME_VAL_DAG_ID]["job_name"] == "validation_booking_volume"
    assert val_dags[DAILY_APP_REASSIGNMENT_VAL_DAG_ID]["business_date_cadence"] == "daily"
    assert val_dags[DAILY_BOOKING_VOLUME_VAL_DAG_ID]["business_date_cadence"] == "daily"


def test_dag_generator_rejects_external_dags():
    """DagGenerator raises ValueError if external_dags is configured, preventing silent omission."""
    with pytest.raises(ValueError) as exc_info:
        DagGenerator(
            "cdp_t_optima_test_dag",
            dag_config={"external_dags": {"fbeq": {"external_dag_id": "upstream", "external_task_id": "end"}}},
        )
    assert "external_dags" in str(exc_info.value)


@pytest.mark.parametrize(
    "dag_id, config, expected",
    [
        ("cdp_t_optima_automated_cic_customer", {}, "automated_cic_customer"),
        ("cdp_optima_automated_cic_customer_manual", {}, "automated_cic_customer"),
        ("cdp_t_optima_monthly_hist_load", {}, "monthly"),
        ("cdp_optima_automated_cic_customer_validation", {}, "automated_cic_customer"),
        ("custom_dag", {}, "custom_dag"),
        ("cdp_t_optima_ignored", {"pipeline": "configured_pipeline"}, "configured_pipeline"),
    ],
)
def test_pipeline_name_derivation_is_shared(dag_id, config, expected):
    """Normal and historical catalog paths use the same pipeline derivation rules."""
    assert derive_pipeline_name(dag_id, config) == expected
    assert DagGenerator(dag_id, dag_config=config).get_pipeline_name() == expected
    assert get_catalog_tables({dag_id: config})[expected]["table_name"] == expected


def test_empty_dag_config_does_not_load_catalog():
    """An empty constructor config stays empty instead of reading the full catalog."""
    with patch("cdp_airflow_optima_dm_utils.dag_generator.get_config") as get_config_mock:
        generator = DagGenerator("cdp_t_optima_empty", dag_config={})

    assert generator.dag_config == {}
    get_config_mock.assert_not_called()


@pytest.mark.parametrize("dag_id", list(EXPECTED_JOB_NAMES))
def test_run_step_payload_uses_business_date(dags, dag_id):
    dag = dags[dag_id]
    for step_name in get_config()["dags"][dag_id]["jobs"]:
        run_task = dag.get_task(f"run_{step_name}")
        args = run_task.steps[0]["HadoopJarStep"]["Args"]
        payload = json.loads(args[-1])
        expected_business_date = (
            DAILY_BUSINESS_DATE
            if get_config()["dags"][dag_id]["business_date_cadence"] == "daily"
            else MONTHLY_BUSINESS_DATE
        )
        assert payload["business_date"] == expected_business_date
        assert "actual_date" not in payload
        assert "start_date" not in payload
        assert "end_date" not in payload


# data_interval_end is 2026-09-01 01:30 Manila; logical_date is 2026-03-01 00:30 Manila.
# Both sit just past midnight in Manila but before midnight in UTC, so a missing
# timezone conversion, a wrong T-1 offset, or a swapped context key renders a wrong date.
_RENDER_CONTEXT = {
    "data_interval_end": pendulum.datetime(2026, 8, 31, 17, 30, tz="UTC"),
    "logical_date": pendulum.datetime(2026, 2, 28, 16, 30, tz="UTC"),
    "macros": macros,
}


@pytest.mark.parametrize(
    "expression, expected",
    [
        (MONTHLY_BUSINESS_DATE, "2026-09-01"),
        (DAILY_BUSINESS_DATE, "2026-08-31"),
        (MANUAL_MONTHLY_BUSINESS_DATE, "2026-03-01"),
        (MANUAL_DAILY_BUSINESS_DATE, "2026-02-28"),
    ],
    ids=["scheduled-monthly-T", "scheduled-daily-T-1", "manual-monthly-T", "manual-daily-T-1"],
)
def test_business_date_expression_renders_default_date(expression, expected):
    for dag_run in (None, SimpleNamespace(conf={})):
        assert Template(expression).render(dag_run=dag_run, **_RENDER_CONTEXT) == expected


@pytest.mark.parametrize(
    "expression",
    [MONTHLY_BUSINESS_DATE, DAILY_BUSINESS_DATE, MANUAL_MONTHLY_BUSINESS_DATE, MANUAL_DAILY_BUSINESS_DATE],
)
def test_business_date_expression_honours_conf_override(expression):
    dag_run = SimpleNamespace(conf={"business_date": "2026-01-15"})
    assert Template(expression).render(dag_run=dag_run, **_RENDER_CONTEXT) == "2026-01-15"


def test_cadence_aware_business_date_expression_resolution():
    """Verify DagGenerator and ManualDagGenerator resolve cadence-specific expressions."""
    monthly_gen = DagGenerator("test_monthly", dag_config={"business_date_cadence": "monthly", "jobs": {}})
    assert monthly_gen.business_date_expr == MONTHLY_BUSINESS_DATE

    business_date_check_gen = DagGenerator(
        "test_business_date_check", dag_config={"business_date_check": True, "jobs": {}}
    )
    assert business_date_check_gen.business_date_expr == MONTHLY_BUSINESS_DATE

    daily_gen = DagGenerator("test_daily", dag_config={"business_date_cadence": "daily", "jobs": {}})
    assert daily_gen.business_date_expr == DAILY_BUSINESS_DATE

    default_gen = DagGenerator("test_default", dag_config={"jobs": {}})
    assert default_gen.business_date_expr == DAILY_BUSINESS_DATE

    manual_monthly = ManualDagGenerator("test_monthly", dag_config={"business_date_cadence": "monthly", "jobs": {}})
    assert manual_monthly.business_date_expr == MANUAL_MONTHLY_BUSINESS_DATE

    manual_daily = ManualDagGenerator("test_daily", dag_config={"business_date_cadence": "daily", "jobs": {}})
    assert manual_daily.business_date_expr == MANUAL_DAILY_BUSINESS_DATE


@pytest.mark.parametrize("dag_id", list(EXPECTED_MANUAL_DAG_IDS))
def test_manual_run_step_payload_uses_manual_business_date(dags, dag_id):
    dag = dags[dag_id]
    base_id = dag_id.replace("_manual", "")
    for step_name in get_config()["dags"][base_id]["jobs"]:
        run_task = dag.get_task(f"run_{step_name}")
        args = run_task.steps[0]["HadoopJarStep"]["Args"]
        payload = json.loads(args[-1])
        expected_business_date = (
            MANUAL_DAILY_BUSINESS_DATE
            if get_config()["dags"][base_id]["business_date_cadence"] == "daily"
            else MANUAL_MONTHLY_BUSINESS_DATE
        )
        assert payload["business_date"] == expected_business_date


@pytest.mark.parametrize(
    "dag_id,step_name,default_job",
    [
        (CIC_CUSTOMER_DAG_ID, "automated_cic_customer", "automated_cic_cust_info"),
        (CIC_LOAN_DAG_ID, "automated_cic_loan", "automated_cic_loan_info_adhoc"),
    ],
)
def test_manual_job_default_in_emr_payload(dags, dag_id, step_name, default_job):
    run_task = dags[f"{dag_id}_manual"].get_task(f"run_{step_name}")
    args = run_task.steps[0]["HadoopJarStep"]["Args"]
    payload = json.loads(args[-1])
    job_template = payload["job_names"][0]

    for conf in ({}, {"business_date": "2026-09-01"}):
        assert run_task.render_template(job_template, {"dag_run": SimpleNamespace(conf=conf)}) == default_job


@pytest.mark.parametrize(
    "step_config,expected_job",
    [
        ({"manual_job_name": "adhoc_only"}, "adhoc_only"),
        ({"job_name": "regular"}, "regular"),
        ({"job_name": "regular", "manual_job_name": "adhoc"}, "adhoc"),
        ({"job_name": "regular", "manual_job_name": None}, "regular"),
        ({"job_name": "regular", "manual_job_name": ""}, "regular"),
    ],
)
def test_manual_job_name_fallback(step_config, expected_job):
    generator = ManualDagGenerator("test_manual_job_fallback", dag_config={"jobs": {}})
    with patch.object(DagGenerator, "get_emr_task_pair") as create_step:
        generator.get_emr_task_pair("example", step_config, "create_emr")

    job_template = create_step.call_args.args[1]["job_name"]
    assert Template(job_template).render(dag_run=SimpleNamespace(conf={})) == expected_job


@pytest.mark.parametrize(
    "conf,expected_job",
    [
        ({"job_name": "general_override"}, "general_override"),
        ({"automated_cic_loan_job_name": "step_override"}, "step_override"),
        ({"job_name": "general_override", "automated_cic_loan_job_name": "step_override"}, "step_override"),
    ],
)
def test_cic_loan_manual_job_override_in_emr_payload(dags, conf, expected_job):
    run_task = dags[f"{CIC_LOAN_DAG_ID}_manual"].get_task("run_automated_cic_loan")
    args = run_task.steps[0]["HadoopJarStep"]["Args"]
    payload = json.loads(args[-1])

    assert run_task.render_template(payload["job_names"][0], {"dag_run": SimpleNamespace(conf=conf)}) == expected_job


def test_cic_loan_main_and_validation_jobs_unchanged(dags):
    main_step = dags[CIC_LOAN_DAG_ID].get_task("run_automated_cic_loan")
    validation_step = dags[CIC_LOAN_VAL_DAG_ID].get_task("run_validation")

    for task, expected_job in (
        (main_step, "automated_cic_loan_info"),
        (validation_step, "validation_automated_cic_loan_info"),
    ):
        args = task.steps[0]["HadoopJarStep"]["Args"]
        payload = json.loads(args[-1])
        assert payload["job_names"] == [expected_job]


@pytest.mark.parametrize("val_dag_id", list(VALIDATION_DAG_IDS))
def test_validation_run_step_payload_uses_manual_business_date(dags, val_dag_id):
    dag = dags[val_dag_id]
    run_task = dag.get_task("run_validation")
    args = run_task.steps[0]["HadoopJarStep"]["Args"]
    payload = json.loads(args[-1])
    val_dags = get_config("optima_dm_validation_config.yml")["validation_dags"]
    expected_business_date = (
        MANUAL_DAILY_BUSINESS_DATE
        if val_dags[val_dag_id]["business_date_cadence"] == "daily"
        else MANUAL_MONTHLY_BUSINESS_DATE
    )
    assert payload["business_date"] == expected_business_date


@pytest.mark.parametrize("dag_id", list(EXPECTED_JOB_NAMES))
def test_run_step_executables_use_correct_zip(dags, dag_id):
    dag = dags[dag_id]
    for step_name in get_config()["dags"][dag_id]["jobs"]:
        run_task = dag.get_task(f"run_{step_name}")
        args = run_task.steps[0]["HadoopJarStep"]["Args"]
        assert any("cdp_optima_dm.zip" in str(a) for a in args)
        assert not any("cdp_optima_dm_etl.zip" in str(a) for a in args)


@pytest.mark.parametrize(
    "config, expected",
    [
        (None, DEFAULT_SPARK_CONFIG),
        (
            {"spark.executor.memory": "8g"},
            {**DEFAULT_SPARK_CONFIG, "spark.executor.memory": "8g"},
        ),
        (
            {"spark.dynamicAllocation.maxExecutors": "50"},
            {**DEFAULT_SPARK_CONFIG, "spark.dynamicAllocation.maxExecutors": "50"},
        ),
    ],
    ids=["defaults", "adds-new-key", "override-wins-over-default"],
)
def test_calculate_spark_config(config, expected):
    assert calculate_spark_config(config) == expected


def test_dag_documentation_and_descriptions(dags):
    for dag_id in ALL_EXPECTED_DAG_IDS:
        dag = dags[dag_id]
        assert dag.doc_md is not None and len(dag.doc_md.strip()) > 0
        assert "ABT pattern" not in dag.doc_md
        assert dag.description is not None and len(dag.description.strip()) > 0


# =========================================================================
# Historical DAG conf validation: resolve_monthly_conf / resolve_daily_conf
# accept valid table/month/date-range plans and reject empty, conflicting,
# duplicate, unsorted, malformed or unknown-table input.
# =========================================================================


@pytest.fixture
def mock_catalog():
    """Sample catalog containing both monthly and daily datamarts."""
    return {
        "cdp_t_optima_automated_cic_customer": {
            "pipeline": "automated_cic_customer",
            "business_date_cadence": "monthly",
            "jobs": {
                "automated_cic_customer": {
                    "job_name": "automated_cic_cust_info",
                    "spark_config": {"spark.app.name": "spark_cic_cust"},
                }
            },
        },
        "cdp_t_optima_automated_cic_loan": {
            "pipeline": "automated_cic_loan",
            "business_date_cadence": "monthly",
            "jobs": {
                "automated_cic_loan": {
                    "job_name": "automated_cic_loan_info",
                    "spark_config": {"spark.app.name": "spark_cic_loan"},
                }
            },
        },
        "cdp_t_optima_booking_volume": {
            "pipeline": "booking_volume",
            "business_date_cadence": "daily",
            "jobs": {
                "booking_volume": {
                    "job_name": "booking_volume_job",
                }
            },
        },
        "cdp_t_optima_daily_app_reassignment": {
            "pipeline": "daily_app_reassignment",
            "business_date_cadence": "daily",
            "jobs": {
                "daily_app_reassignment": {
                    "job_name": "daily_app_reassign_job",
                }
            },
        },
    }


def test_resolve_monthly_conf_valid(mock_catalog):
    conf = {
        "table": "automated_cic_customer",
        "dates_to_process": ["2026-02-01", "2026-03-01", "2026-04-01"],
    }
    plan = resolve_monthly_conf(conf, mock_catalog)
    assert plan["cadence"] == "monthly"
    assert plan["table"] == "automated_cic_customer"
    assert plan["tables"] == ["automated_cic_customer"]
    assert plan["dates_to_process"] == ["2026-02-01", "2026-03-01", "2026-04-01"]
    assert plan["execution_dates"] == ["2026-02-01", "2026-03-01", "2026-04-01"]
    assert "resume_date" not in plan


def test_resolve_monthly_conf_rejects_business_date(mock_catalog):
    conf = {
        "table": "automated_cic_customer",
        "dates_to_process": ["2026-02-01", "2026-03-01", "2026-04-01"],
        "business_date": "2026-03-01",
    }
    with pytest.raises(AirflowException) as exc:
        resolve_monthly_conf(conf, mock_catalog)
    assert "conflicting field: 'business_date'" in str(exc.value)


def test_resolve_monthly_conf_rejects_empty_or_none(mock_catalog):
    for empty_val in ({}, None, ""):
        with pytest.raises(AirflowException) as exc_info:
            resolve_monthly_conf(empty_val, mock_catalog)
        assert "non-empty" in str(exc_info.value)


def test_resolve_monthly_conf_rejects_conflicting_fields(mock_catalog):
    conf_tables = {
        "tables": ["automated_cic_customer"],
        "dates_to_process": ["2026-02-01"],
    }
    with pytest.raises(AirflowException) as exc:
        resolve_monthly_conf(conf_tables, mock_catalog)
    assert "conflicting field" in str(exc.value)

    conf_range = {
        "table": "automated_cic_customer",
        "start_date": "2026-01-01",
        "end_date": "2026-01-31",
    }
    with pytest.raises(AirflowException) as exc:
        resolve_monthly_conf(conf_range, mock_catalog)
    assert "conflicting field" in str(exc.value)


def test_resolve_monthly_conf_rejects_unknown_table_or_wrong_cadence(mock_catalog):
    with pytest.raises(AirflowException) as exc:
        resolve_monthly_conf({"table": "unknown_table", "dates_to_process": ["2026-02-01"]}, mock_catalog)
    assert "Unknown table" in str(exc.value)

    with pytest.raises(AirflowException) as exc:
        resolve_monthly_conf({"table": "booking_volume", "dates_to_process": ["2026-02-01"]}, mock_catalog)
    assert "expected 'monthly'" in str(exc.value)


def test_resolve_monthly_conf_rejects_duplicate_months(mock_catalog):
    conf = {
        "table": "automated_cic_customer",
        "dates_to_process": ["2026-02-01", "2026-02-15"],
    }
    with pytest.raises(AirflowException) as exc:
        resolve_monthly_conf(conf, mock_catalog)
    assert "duplicate months" in str(exc.value)


def test_resolve_monthly_conf_rejects_duplicate_dates(mock_catalog):
    conf = {
        "table": "automated_cic_customer",
        "dates_to_process": ["2026-02-01", "2026-02-01"],
    }
    with pytest.raises(AirflowException) as exc:
        resolve_monthly_conf(conf, mock_catalog)
    assert "duplicate dates" in str(exc.value)


def test_resolve_monthly_conf_rejects_unsorted_dates(mock_catalog):
    conf = {
        "table": "automated_cic_customer",
        "dates_to_process": ["2026-04-01", "2026-02-01"],
    }
    with pytest.raises(AirflowException) as exc:
        resolve_monthly_conf(conf, mock_catalog)
    assert "ascending order" in str(exc.value)


def test_resolve_monthly_conf_rejects_malformed_dates(mock_catalog):
    malformed_inputs = [
        ["2026"],
        ["2026-02"],
        ["2026-02-31"],
        ["2026-02-01 12:00:00"],
        [12345],
        ["invalid-date"],
    ]
    for bad_dates in malformed_inputs:
        conf = {"table": "automated_cic_customer", "dates_to_process": bad_dates}
        with pytest.raises(AirflowException) as exc:
            resolve_monthly_conf(conf, mock_catalog)
        assert "Malformed date" in str(exc.value)


def test_resolve_daily_conf_valid(mock_catalog):
    conf = {
        "tables": ["booking_volume", "daily_app_reassignment"],
        "start_date": "2026-01-01",
        "end_date": "2026-01-03",
    }
    plan = resolve_daily_conf(conf, mock_catalog)
    assert plan["cadence"] == "daily"
    assert plan["tables"] == ["booking_volume", "daily_app_reassignment"]
    assert plan["dates_to_process"] == ["2026-01-01", "2026-01-02", "2026-01-03"]
    assert plan["execution_dates"] == ["2026-01-01", "2026-01-02", "2026-01-03"]
    assert "resume_date" not in plan


def test_resolve_daily_conf_rejects_business_date(mock_catalog):
    conf = {
        "tables": ["booking_volume"],
        "start_date": "2026-01-01",
        "end_date": "2026-01-05",
        "business_date": "2026-01-03",
    }
    with pytest.raises(AirflowException) as exc:
        resolve_daily_conf(conf, mock_catalog)
    assert "conflicting field: 'business_date'" in str(exc.value)


def test_resolve_daily_conf_rejects_empty_or_none(mock_catalog):
    for empty_val in ({}, None, ""):
        with pytest.raises(AirflowException) as exc:
            resolve_daily_conf(empty_val, mock_catalog)
        assert "non-empty" in str(exc.value)


def test_resolve_daily_conf_rejects_conflicting_fields(mock_catalog):
    conf_table = {
        "table": "booking_volume",
        "start_date": "2026-01-01",
        "end_date": "2026-01-05",
    }
    with pytest.raises(AirflowException) as exc:
        resolve_daily_conf(conf_table, mock_catalog)
    assert "conflicting field" in str(exc.value)

    conf_dates = {
        "tables": ["booking_volume"],
        "dates_to_process": ["2026-01-01"],
    }
    with pytest.raises(AirflowException) as exc:
        resolve_daily_conf(conf_dates, mock_catalog)
    assert "conflicting field" in str(exc.value)


def test_resolve_daily_conf_rejects_duplicate_tables(mock_catalog):
    conf = {
        "tables": ["booking_volume", "booking_volume"],
        "start_date": "2026-01-01",
        "end_date": "2026-01-05",
    }
    with pytest.raises(AirflowException) as exc:
        resolve_daily_conf(conf, mock_catalog)
    assert "duplicate tables" in str(exc.value)


def test_resolve_daily_conf_rejects_unknown_table_or_wrong_cadence(mock_catalog):
    with pytest.raises(AirflowException) as exc:
        resolve_daily_conf(
            {"tables": ["unknown_daily"], "start_date": "2026-01-01", "end_date": "2026-01-02"},
            mock_catalog,
        )
    assert "Unknown table" in str(exc.value)

    with pytest.raises(AirflowException) as exc:
        resolve_daily_conf(
            {"tables": ["automated_cic_customer"], "start_date": "2026-01-01", "end_date": "2026-01-02"},
            mock_catalog,
        )
    assert "expected 'daily'" in str(exc.value)


def test_resolve_daily_conf_rejects_reversed_date_range(mock_catalog):
    conf = {
        "tables": ["booking_volume"],
        "start_date": "2026-01-10",
        "end_date": "2026-01-01",
    }
    with pytest.raises(AirflowException) as exc:
        resolve_daily_conf(conf, mock_catalog)
    assert "cannot be after" in str(exc.value)


def test_resolve_daily_conf_single_day_range(mock_catalog):
    conf = {
        "tables": ["booking_volume"],
        "start_date": "2026-01-15",
        "end_date": "2026-01-15",
    }
    plan = resolve_daily_conf(conf, mock_catalog)
    assert plan["dates_to_process"] == ["2026-01-15"]
    assert plan["execution_dates"] == ["2026-01-15"]


def test_resolve_daily_conf_rejects_malformed_dates(mock_catalog):
    for bad_date in ("2026", "2026-02-31", "invalid", 12345, "2026-01-01 00:00:00"):
        conf_start = {
            "tables": ["booking_volume"],
            "start_date": bad_date,
            "end_date": "2026-01-31",
        }
        with pytest.raises(AirflowException) as exc:
            resolve_daily_conf(conf_start, mock_catalog)
        assert "Malformed date" in str(exc.value)

        conf_end = {
            "tables": ["booking_volume"],
            "start_date": "2026-01-01",
            "end_date": bad_date,
        }
        with pytest.raises(AirflowException) as exc:
            resolve_daily_conf(conf_end, mock_catalog)
        assert "Malformed date" in str(exc.value)


def test_catalog_resolution_includes_daily_tables():
    """Default production catalog resolves both configured daily pipelines."""
    prod_catalog = get_config()["dags"]
    prod_tables = get_catalog_tables(prod_catalog)
    assert "automated_cic_customer" in prod_tables
    assert "automated_cic_loan" in prod_tables
    assert "booking_volume" in prod_tables
    assert "daily_app_reassignment" in prod_tables

    plan = resolve_daily_conf(
        {
            "tables": ["booking_volume", "daily_app_reassignment"],
            "start_date": "2026-01-01",
            "end_date": "2026-01-02",
        },
        prod_catalog,
    )
    assert plan["tables"] == ["booking_volume", "daily_app_reassignment"]


# =========================================================================
# Historical step execution: EMR step payload format, chronological and
# dependency-ordered submission, stop-on-failure behaviour, topological sort
# errors, and the create -> execute -> terminate -> end task wiring.
# =========================================================================


def test_build_emr_step_format():
    step = build_emr_step(
        step_name="automated_cic_customer_2026-03-01",
        script_config={"business_date": "2026-03-01", "env": "dev"},
        executables=["s3://bucket/cdp_optima_dm.zip", "s3://bucket/main.py"],
    )
    assert step["Name"] == "automated_cic_customer_2026-03-01"
    assert step["ActionOnFailure"] == "CONTINUE"
    args = step["HadoopJarStep"]["Args"]
    assert args[0] == "/usr/bin/spark-submit"
    assert "--driver-memory" in args
    assert "8g" in args
    assert "s3://bucket/cdp_optima_dm.zip" in args
    assert json.loads(args[-1]) == {"business_date": "2026-03-01", "env": "dev"}


@patch("cdp_airflow_optima_dm_utils.historical_generator.EmrHook")
def test_execute_historical_steps_chronological_ordering(mock_hook_cls, mock_catalog):
    """Verifies chronological date execution and step name format exposing table and business_date."""
    mock_client = MagicMock()
    mock_hook_cls.return_value.get_conn.return_value = mock_client
    mock_client.add_job_flow_steps.side_effect = [
        {"StepIds": ["s-1"]},
        {"StepIds": ["s-2"]},
        {"StepIds": ["s-3"]},
        {"StepIds": ["s-4"]},
    ]
    mock_client.describe_step.return_value = {"Step": {"Status": {"State": "COMPLETED"}}}

    ti = MagicMock()
    ti.xcom_pull.side_effect = lambda task_ids, key=None: (
        "j-cluster-123"
        if task_ids == "create_emr"
        else {
            "tables": ["booking_volume", "daily_app_reassignment"],
            "execution_dates": ["2026-01-01", "2026-01-02"],
        }
    )
    context = {"ti": ti, "dag": MagicMock(dag_id="test_dag")}

    execute_historical_steps(
        emr_create_task_id="create_emr",
        resolve_conf_task_id="validate_conf",
        catalog=mock_catalog,
        executables=["s3://pkg.zip"],
        app_env=MagicMock(lineage_tracking_enabled="false", metrics_enabled="false"),
        aws_connection="aws_default",
        poll_interval=0,
        **context,
    )

    submitted_steps = [call.kwargs["Steps"][0]["Name"] for call in mock_client.add_job_flow_steps.call_args_list]
    expected_order = [
        "booking_volume_2026-01-01",
        "daily_app_reassignment_2026-01-01",
        "booking_volume_2026-01-02",
        "daily_app_reassignment_2026-01-02",
    ]
    assert submitted_steps == expected_order


@patch("cdp_airflow_optima_dm_utils.historical_generator.EmrHook")
def test_execute_historical_steps_preserves_job_dependencies(mock_hook_cls):
    """Verifies that multiple jobs within a table execute in declared topological order."""
    dependent_catalog = {
        "cdp_t_optima_multi_job": {
            "pipeline": "multi_job_table",
            "business_date_cadence": "daily",
            "jobs": {
                "second_job": {"job_name": "job_2", "dependencies": ["first_job"]},
                "first_job": {"job_name": "job_1", "dependencies": []},
            },
        }
    }
    mock_client = MagicMock()
    mock_hook_cls.return_value.get_conn.return_value = mock_client
    mock_client.add_job_flow_steps.side_effect = [{"StepIds": ["s-1"]}, {"StepIds": ["s-2"]}]
    mock_client.describe_step.return_value = {"Step": {"Status": {"State": "COMPLETED"}}}

    ti = MagicMock()
    ti.xcom_pull.side_effect = lambda task_ids, key=None: (
        "j-cluster-dep"
        if task_ids == "create_emr"
        else {
            "tables": ["multi_job_table"],
            "execution_dates": ["2026-01-01"],
        }
    )
    context = {"ti": ti, "dag": MagicMock(dag_id="test_dag")}

    execute_historical_steps(
        emr_create_task_id="create_emr",
        resolve_conf_task_id="validate_conf",
        catalog=dependent_catalog,
        executables=["s3://pkg.zip"],
        app_env=MagicMock(lineage_tracking_enabled="false", metrics_enabled="false"),
        aws_connection="aws_default",
        poll_interval=0,
        **context,
    )

    submitted_steps = [call.kwargs["Steps"][0]["Name"] for call in mock_client.add_job_flow_steps.call_args_list]
    assert submitted_steps == [
        "multi_job_table_first_job_2026-01-01",
        "multi_job_table_second_job_2026-01-01",
    ]


@patch("cdp_airflow_optima_dm_utils.historical_generator.EmrHook")
def test_execute_historical_steps_provisioning_failure_raises(mock_hook_cls, mock_catalog):
    """If cluster ID is missing (cluster creation failed or skipped), raises AirflowException."""
    ti = MagicMock()
    ti.xcom_pull.return_value = None
    context = {"ti": ti, "dag": MagicMock(dag_id="test_dag"), "dag_run": MagicMock(conf={})}

    with pytest.raises(AirflowException) as exc:
        execute_historical_steps(
            emr_create_task_id="create_emr",
            resolve_conf_task_id="validate_conf",
            catalog=mock_catalog,
            executables=["s3://pkg.zip"],
            app_env=MagicMock(),
            aws_connection="aws_default",
            **context,
        )
    assert "No EMR cluster ID found" in str(exc.value)


@patch("cdp_airflow_optima_dm_utils.historical_generator.EmrHook")
def test_execute_historical_steps_submission_failure_stops_further_work(mock_hook_cls, mock_catalog):
    """Submission failure on first step aborts immediately without submitting subsequent steps."""
    mock_client = MagicMock()
    mock_hook_cls.return_value.get_conn.return_value = mock_client
    mock_client.add_job_flow_steps.side_effect = RuntimeError("AWS API Error: Subnet throttling")

    ti = MagicMock()
    ti.xcom_pull.side_effect = lambda task_ids, key=None: (
        "j-cluster-fail"
        if task_ids == "create_emr"
        else {
            "tables": ["booking_volume", "daily_app_reassignment"],
            "execution_dates": ["2026-01-01", "2026-01-02"],
        }
    )
    context = {"ti": ti, "dag": MagicMock(dag_id="test_dag")}

    with pytest.raises(AirflowException) as exc:
        execute_historical_steps(
            emr_create_task_id="create_emr",
            resolve_conf_task_id="validate_conf",
            catalog=mock_catalog,
            executables=["s3://pkg.zip"],
            app_env=MagicMock(lineage_tracking_enabled="false", metrics_enabled="false"),
            aws_connection="aws_default",
            poll_interval=0,
            **context,
        )

    assert "Failed to submit EMR step" in str(exc.value)
    assert mock_client.add_job_flow_steps.call_count == 1


@patch("cdp_airflow_optima_dm_utils.historical_generator.EmrHook")
def test_execute_historical_steps_spark_failure_stops_further_work(mock_hook_cls, mock_catalog):
    """Spark failure on Date 1 Step 1 stops further execution immediately."""
    mock_client = MagicMock()
    mock_hook_cls.return_value.get_conn.return_value = mock_client
    mock_client.add_job_flow_steps.return_value = {"StepIds": ["s-failed-step"]}
    mock_client.describe_step.return_value = {
        "Step": {
            "Status": {
                "State": "FAILED",
                "FailureDetails": {"Reason": "Out of memory in executor", "LogFile": "s3://logs/stderr"},
            }
        }
    }

    ti = MagicMock()
    ti.xcom_pull.side_effect = lambda task_ids, key=None: (
        "j-cluster-spark-fail"
        if task_ids == "create_emr"
        else {
            "tables": ["booking_volume", "daily_app_reassignment"],
            "execution_dates": ["2026-01-01", "2026-01-02"],
        }
    )
    context = {"ti": ti, "dag": MagicMock(dag_id="test_dag")}

    with pytest.raises(AirflowException) as exc:
        execute_historical_steps(
            emr_create_task_id="create_emr",
            resolve_conf_task_id="validate_conf",
            catalog=mock_catalog,
            executables=["s3://pkg.zip"],
            app_env=MagicMock(lineage_tracking_enabled="false", metrics_enabled="false"),
            aws_connection="aws_default",
            poll_interval=0,
            **context,
        )

    assert "failed with state 'FAILED'" in str(exc.value)
    assert "Out of memory in executor" in str(exc.value)
    assert mock_client.add_job_flow_steps.call_count == 1


def test_sort_jobs_topologically_cyclic_dependency_raises():
    cyclic_jobs = {
        "job_a": {"job_name": "a", "dependencies": ["job_b"]},
        "job_b": {"job_name": "b", "dependencies": ["job_a"]},
    }
    with pytest.raises(AirflowException) as exc:
        _sort_jobs_topologically(cyclic_jobs)
    assert "Cyclic job dependency detected" in str(exc.value)


def test_sort_jobs_topologically_missing_dependency_raises():
    invalid_jobs = {
        "job_a": {"job_name": "a", "dependencies": ["non_existent_job"]},
    }
    with pytest.raises(AirflowException) as exc:
        _sort_jobs_topologically(invalid_jobs)
    assert "not configured in jobs" in str(exc.value)


def test_rendered_dag_termination_and_failure_path_contracts(dags):
    """Verifies that termination failure prevents end from succeeding,
    Spark failure terminates the cluster while retaining failed status,
    and create failure prevents any step execution."""
    for hist_dag_id in EXPECTED_HIST_DAG_IDS:
        dag = dags[hist_dag_id]
        cluster_name = get_expected_cluster_name(hist_dag_id)
        term_task = dag.get_task(f"terminate_emr_{cluster_name}")
        create_task = dag.get_task(f"create_emr_{cluster_name}")
        exec_task = dag.get_task("execute_historical_steps")
        end_task = dag.get_task("end")

        # Cluster termination must trigger regardless of step success/failure
        assert term_task.trigger_rule == TriggerRule.ALL_DONE
        assert exec_task.task_id in term_task.upstream_task_ids
        assert create_task.task_id in term_task.upstream_task_ids

        # End requires both execution and cluster termination success
        assert end_task.trigger_rule == TriggerRule.ALL_SUCCESS
        assert term_task.task_id in end_task.upstream_task_ids
        assert exec_task.task_id in end_task.upstream_task_ids

        # Step execution strictly depends on cluster creation success
        assert create_task.task_id in exec_task.upstream_task_ids
        assert exec_task.trigger_rule == TriggerRule.ALL_SUCCESS


# =========================================================================
# Cross-DAG serialization: the monthly and daily historical DAGs never run
# at the same time; start_date and DAG id decide who waits.
# =========================================================================


@patch("cdp_airflow_optima_dm_utils.historical_generator.DagRun")
def test_check_other_historical_dag_idle_when_partner_has_no_running_runs(mock_dagrun):
    mock_dagrun.find.return_value = []
    context = {
        "dag": MagicMock(dag_id=MONTHLY_HIST_DAG_ID),
        "dag_run": MagicMock(start_date=pendulum.datetime(2026, 1, 1, 10, 0)),
        "ti": MagicMock(),
    }
    assert check_other_historical_dag_idle(DAILY_HIST_DAG_ID, **context) is True


@patch("cdp_airflow_optima_dm_utils.historical_generator.DagRun")
def test_check_other_historical_dag_idle_waits_when_partner_is_running(mock_dagrun):
    other_run = MagicMock(
        run_id="running_daily",
        start_date=pendulum.datetime(2026, 1, 1, 9, 0),
    )
    mock_dagrun.find.return_value = [other_run]
    context = {
        "dag": MagicMock(dag_id=MONTHLY_HIST_DAG_ID),
        "dag_run": MagicMock(start_date=pendulum.datetime(2026, 1, 1, 10, 0)),
        "ti": MagicMock(),
    }
    assert check_other_historical_dag_idle(DAILY_HIST_DAG_ID, **context) is False


@patch("cdp_airflow_optima_dm_utils.historical_generator.DagRun")
def test_check_other_historical_dag_idle_earlier_run_proceeds(mock_dagrun):
    other_run = MagicMock(
        run_id="running_daily",
        start_date=pendulum.datetime(2026, 1, 1, 11, 0),
    )
    mock_dagrun.find.return_value = [other_run]
    context = {
        "dag": MagicMock(dag_id=MONTHLY_HIST_DAG_ID),
        "dag_run": MagicMock(start_date=pendulum.datetime(2026, 1, 1, 10, 0)),
        "ti": MagicMock(),
    }
    assert check_other_historical_dag_idle(DAILY_HIST_DAG_ID, **context) is True


@patch("cdp_airflow_optima_dm_utils.historical_generator.DagRun")
def test_check_other_historical_dag_idle_waits_when_partner_in_cluster_phase(mock_dagrun):
    """If partner DAG has already passed its sensor and entered cluster execution,
    the current DAG must wait even if its start_date is earlier."""
    other_sensor = MagicMock()
    other_sensor.state = TaskInstanceState.SUCCESS
    other_run = MagicMock(
        run_id="running_daily",
        start_date=pendulum.datetime(2026, 1, 1, 11, 0),
    )
    other_run.get_task_instance.return_value = other_sensor
    mock_dagrun.find.return_value = [other_run]

    # Current DAG has earlier start_date (10:00 vs 11:00)
    context = {
        "dag": MagicMock(dag_id=MONTHLY_HIST_DAG_ID),
        "dag_run": MagicMock(start_date=pendulum.datetime(2026, 1, 1, 10, 0)),
        "ti": MagicMock(),
    }
    assert check_other_historical_dag_idle(DAILY_HIST_DAG_ID, **context) is False


@patch("cdp_airflow_optima_dm_utils.historical_generator.DagRun")
def test_check_other_historical_dag_idle_tie_breaker_by_dag_id(mock_dagrun):
    """In an exact start_date tie, lexicographical DAG ID breaks the tie deterministically."""
    same_time = pendulum.datetime(2026, 1, 1, 10, 0)

    # Daily checking Monthly at same time -> Daily proceeds
    other_monthly_run = MagicMock(
        run_id="running_monthly",
        start_date=same_time,
    )
    other_monthly_run.get_task_instance.return_value = MagicMock(state=TaskInstanceState.RUNNING)
    mock_dagrun.find.return_value = [other_monthly_run]
    context_daily = {
        "dag": MagicMock(dag_id=DAILY_HIST_DAG_ID),
        "dag_run": MagicMock(start_date=same_time),
        "ti": MagicMock(),
    }
    assert check_other_historical_dag_idle(MONTHLY_HIST_DAG_ID, **context_daily) is True

    # Monthly checking Daily at same time -> Monthly waits
    other_daily_run = MagicMock(
        run_id="running_daily",
        start_date=same_time,
    )
    other_daily_run.get_task_instance.return_value = MagicMock(state=TaskInstanceState.RUNNING)
    mock_dagrun.find.return_value = [other_daily_run]
    context_monthly = {
        "dag": MagicMock(dag_id=MONTHLY_HIST_DAG_ID),
        "dag_run": MagicMock(start_date=same_time),
        "ti": MagicMock(),
    }
    assert check_other_historical_dag_idle(DAILY_HIST_DAG_ID, **context_monthly) is False


# =========================================================================
# Historical cluster safety: conf cannot target an existing EMR cluster,
# step execution has no retries and a timeout, termination waits for and
# verifies the created cluster, and the cleanup gate blocks a new run while
# an earlier run may have leaked a cluster (failing closed on metadata errors).
# =========================================================================


def test_resolve_monthly_conf_rejects_emr_cluster_id(mock_catalog):
    """Verifies that resolve_monthly_conf explicitly rejects emr_cluster_id."""
    conf = {
        "table": "automated_cic_customer",
        "dates_to_process": ["2026-02-01"],
        "emr_cluster_id": "j-unrelated",
    }
    with pytest.raises(AirflowException) as exc:
        resolve_monthly_conf(conf, mock_catalog)
    assert "conflicting field: 'emr_cluster_id'" in str(exc.value)


def test_resolve_daily_conf_rejects_emr_cluster_id(mock_catalog):
    """Verifies that resolve_daily_conf explicitly rejects emr_cluster_id."""
    conf = {
        "tables": ["daily_table_one"],
        "start_date": "2026-01-01",
        "end_date": "2026-01-05",
        "emr_cluster_id": "j-unrelated",
    }
    with pytest.raises(AirflowException) as exc:
        resolve_daily_conf(conf, mock_catalog)
    assert "conflicting field: 'emr_cluster_id'" in str(exc.value)


def test_historical_termination_bound_to_created_cluster_xcom(dags):
    """Verifies termination explicitly targets the created cluster XCom without dag_run.conf fallback."""
    for hist_dag_id in EXPECTED_HIST_DAG_IDS:
        dag = dags[hist_dag_id]
        cluster_name = get_expected_cluster_name(hist_dag_id)
        term_task = dag.get_task(f"terminate_emr_{cluster_name}")
        create_task = dag.get_task(f"create_emr_{cluster_name}")

        expected_xcom = f"{{{{ task_instance.xcom_pull(task_ids='{create_task.task_id}', " f"key='return_value') }}}}"
        assert term_task.job_flow_id == expected_xcom
        assert "dag_run.conf" not in term_task.job_flow_id
        assert "emr_cluster_id" not in term_task.job_flow_id
        assert isinstance(term_task, HistoricalEmrTerminateJobFlowOperator)


def test_historical_execution_steps_has_zero_retries(dags):
    """Verifies execute_historical_steps has retries=0 to prevent automatic re-submission of dates."""
    for hist_dag_id in EXPECTED_HIST_DAG_IDS:
        dag = dags[hist_dag_id]
        exec_task = dag.get_task("execute_historical_steps")
        assert exec_task.retries == 0


def test_historical_execution_steps_has_execution_timeout(dags):
    """Verifies execute_historical_steps defines bounded execution timeout allowing cleanup."""
    for hist_dag_id in EXPECTED_HIST_DAG_IDS:
        dag = dags[hist_dag_id]
        exec_task = dag.get_task("execute_historical_steps")
        assert exec_task.execution_timeout == timedelta(hours=24)


def test_poll_emr_step_times_out_when_step_stuck():
    """Verifies _poll_emr_step raises AirflowException on timeout."""
    mock_client = MagicMock()
    mock_client.describe_step.return_value = {"Step": {"Status": {"State": "RUNNING"}}}
    mock_ti = MagicMock()

    with pytest.raises(AirflowException) as exc:
        _poll_emr_step(
            client=mock_client,
            cluster_id="j-test",
            step_id="s-test",
            emr_step_name="test_step_2026-01-01",
            poll_interval=0,
            ti=mock_ti,
            step_timeout_seconds=0,
        )
    assert "timed out after 0 seconds" in str(exc.value)


@patch("cdp_airflow_optima_dm_utils.historical_generator.EmrHook")
def test_historical_termination_operator_waits_for_cluster_termination(mock_hook_cls):
    """Verifies HistoricalEmrTerminateJobFlowOperator requests termination and polls until TERMINATED."""
    mock_emr = MagicMock()
    mock_emr.terminate_job_flows.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}
    mock_emr.describe_cluster.side_effect = [
        {"Cluster": {"Status": {"State": "TERMINATING"}}},
        {"Cluster": {"Status": {"State": "TERMINATED"}}},
    ]
    mock_hook_cls.return_value.get_conn.return_value = mock_emr

    operator = HistoricalEmrTerminateJobFlowOperator(
        task_id="terminate_test",
        job_flow_id="j-created",
        aws_conn_id="aws_default",
        poll_interval=0,
    )
    operator.execute(context={})

    mock_emr.terminate_job_flows.assert_called_once_with(JobFlowIds=["j-created"])
    assert mock_emr.describe_cluster.call_count == 2


@patch("cdp_airflow_optima_dm_utils.historical_generator.EmrHook")
def test_historical_termination_operator_handles_terminated_with_errors(mock_hook_cls):
    """Verifies TERMINATED_WITH_ERRORS is recognized as released terminal state."""
    mock_emr = MagicMock()
    mock_emr.terminate_job_flows.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}
    mock_emr.describe_cluster.side_effect = [
        {"Cluster": {"Status": {"State": "TERMINATED_WITH_ERRORS"}}},
    ]
    mock_hook_cls.return_value.get_conn.return_value = mock_emr

    operator = HistoricalEmrTerminateJobFlowOperator(
        task_id="terminate_test",
        job_flow_id="j-created",
        aws_conn_id="aws_default",
        poll_interval=0,
    )
    operator.execute(context={})
    assert mock_emr.describe_cluster.call_count == 1


@patch("cdp_airflow_optima_dm_utils.historical_generator.EmrHook")
def test_historical_termination_operator_raises_on_timeout(mock_hook_cls):
    """Verifies termination timeout raises AirflowException."""
    mock_emr = MagicMock()
    mock_emr.terminate_job_flows.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}
    mock_emr.describe_cluster.return_value = {"Cluster": {"Status": {"State": "TERMINATING"}}}
    mock_hook_cls.return_value.get_conn.return_value = mock_emr

    operator = HistoricalEmrTerminateJobFlowOperator(
        task_id="terminate_test",
        job_flow_id="j-created",
        aws_conn_id="aws_default",
        poll_interval=0,
        termination_timeout=0,
    )
    with pytest.raises(AirflowException) as exc:
        operator.execute(context={})
    assert "did not reach terminal state within 0s" in str(exc.value)


@patch("cdp_airflow_optima_dm_utils.historical_generator.EmrHook")
def test_historical_termination_operator_handles_missing_cluster_id(mock_hook_cls):
    """Verifies operator safely skips if no cluster ID was provisioned."""
    mock_emr = MagicMock()
    mock_hook_cls.return_value.get_conn.return_value = mock_emr

    operator = HistoricalEmrTerminateJobFlowOperator(
        task_id="terminate_test",
        job_flow_id="",
        aws_conn_id="aws_default",
    )
    operator.execute(context={})
    mock_emr.terminate_job_flows.assert_not_called()


@patch("cdp_airflow_optima_dm_utils.historical_generator.DagRun")
def test_check_other_historical_dag_idle_blocks_when_prior_cleanup_failed(mock_dagrun):
    """Verifies the gate retains block when partner DAG's latest run failed during termination."""
    failed_run = MagicMock(
        run_id="failed_daily_1",
        state=DagRunState.FAILED,
        start_date=pendulum.datetime(2026, 1, 1, 9, 0),
    )
    term_ti = MagicMock(
        task_id="terminate_emr_cdp_optima_daily_hist_load_dm",
        state=TaskInstanceState.FAILED,
    )
    failed_run.get_task_instances.return_value = [term_ti]
    failed_run.get_task_instance.return_value = term_ti

    def mock_find(dag_id, state=None):
        if state == DagRunState.RUNNING:
            return []
        if state == DagRunState.FAILED and dag_id == DAILY_HIST_DAG_ID:
            return [failed_run]
        return []

    mock_dagrun.find.side_effect = mock_find

    context = {
        "dag": MagicMock(dag_id=MONTHLY_HIST_DAG_ID),
        "dag_run": MagicMock(run_id="curr_monthly", start_date=pendulum.datetime(2026, 1, 1, 10, 0)),
        "ti": MagicMock(),
    }
    assert check_other_historical_dag_idle(DAILY_HIST_DAG_ID, **context) is False


@patch("cdp_airflow_optima_dm_utils.historical_generator.DagRun")
def test_check_other_historical_dag_idle_blocks_when_cluster_created_but_termination_failed(mock_dagrun):
    """Verifies gate blocks when cluster creation succeeded but termination failed or was incomplete."""
    failed_run = MagicMock(
        run_id="failed_daily_2",
        state=DagRunState.FAILED,
        start_date=pendulum.datetime(2026, 1, 1, 9, 0),
    )
    create_ti = MagicMock(
        task_id="create_emr_cdp_optima_daily_hist_load_dm",
        state=TaskInstanceState.SUCCESS,
    )
    term_ti = MagicMock(
        task_id="terminate_emr_cdp_optima_daily_hist_load_dm",
        state=TaskInstanceState.UPSTREAM_FAILED,
    )
    failed_run.get_task_instances.return_value = [create_ti, term_ti]

    def mock_find(dag_id, state=None):
        if state == DagRunState.RUNNING:
            return []
        if state == DagRunState.FAILED and dag_id == DAILY_HIST_DAG_ID:
            return [failed_run]
        return []

    mock_dagrun.find.side_effect = mock_find

    context = {
        "dag": MagicMock(dag_id=MONTHLY_HIST_DAG_ID),
        "dag_run": MagicMock(run_id="curr_monthly", start_date=pendulum.datetime(2026, 1, 1, 10, 0)),
        "ti": MagicMock(),
    }
    assert check_other_historical_dag_idle(DAILY_HIST_DAG_ID, **context) is False


@patch("cdp_airflow_optima_dm_utils.historical_generator.DagRun")
def test_check_other_historical_dag_idle_allows_when_prior_run_cleaned_up_successfully(mock_dagrun):
    """Verifies gate proceeds when prior run failed at Spark step but cluster terminated cleanly."""
    failed_run = MagicMock(
        run_id="failed_daily_3",
        state=DagRunState.FAILED,
        start_date=pendulum.datetime(2026, 1, 1, 9, 0),
    )
    create_ti = MagicMock(
        task_id="create_emr_cdp_optima_daily_hist_load_dm",
        state=TaskInstanceState.SUCCESS,
    )
    term_ti = MagicMock(
        task_id="terminate_emr_cdp_optima_daily_hist_load_dm",
        state=TaskInstanceState.SUCCESS,
    )
    failed_run.get_task_instances.return_value = [create_ti, term_ti]
    failed_run.get_task_instance.return_value = term_ti

    def mock_find(dag_id, state=None):
        if state == DagRunState.RUNNING:
            return []
        if state == DagRunState.FAILED and dag_id == DAILY_HIST_DAG_ID:
            return [failed_run]
        return []

    mock_dagrun.find.side_effect = mock_find

    context = {
        "dag": MagicMock(dag_id=MONTHLY_HIST_DAG_ID),
        "dag_run": MagicMock(run_id="curr_monthly", start_date=pendulum.datetime(2026, 1, 1, 10, 0)),
        "ti": MagicMock(),
    }
    assert check_other_historical_dag_idle(DAILY_HIST_DAG_ID, **context) is True


@pytest.mark.parametrize("newer_state", [DagRunState.SUCCESS, DagRunState.FAILED])
@patch("cdp_airflow_optima_dm_utils.historical_generator.DagRun")
def test_check_other_historical_dag_idle_blocks_when_older_cleanup_failed(mock_dagrun, newer_state):
    """Verifies a newer clean run does not hide an older unresolved cleanup failure."""
    failed_run = MagicMock(
        run_id="failed_daily_1",
        state=DagRunState.FAILED,
        start_date=pendulum.datetime(2026, 1, 1, 9, 0),
    )
    term_ti_fail = MagicMock(
        task_id="terminate_emr_cdp_optima_daily_hist_load_dm",
        state=TaskInstanceState.FAILED,
    )
    failed_run.get_task_instances.return_value = [term_ti_fail]
    failed_run.get_task_instance.return_value = term_ti_fail

    success_run = MagicMock(
        run_id="success_daily_2",
        state=newer_state,
        start_date=pendulum.datetime(2026, 1, 2, 9, 0),
    )
    create_ti_ok = MagicMock(
        task_id="create_emr_cdp_optima_daily_hist_load_dm",
        state=TaskInstanceState.SUCCESS,
    )
    term_ti_ok = MagicMock(
        task_id="terminate_emr_cdp_optima_daily_hist_load_dm",
        state=TaskInstanceState.SUCCESS,
    )
    success_run.get_task_instances.return_value = [create_ti_ok, term_ti_ok]
    success_run.get_task_instance.return_value = term_ti_ok

    def mock_find(dag_id, state=None):
        if state == DagRunState.RUNNING:
            return []
        if state == DagRunState.FAILED:
            return [failed_run, success_run] if newer_state == DagRunState.FAILED else [failed_run]
        if state is None:
            return [failed_run, success_run]
        return []

    mock_dagrun.find.side_effect = mock_find

    context = {
        "dag": MagicMock(dag_id=MONTHLY_HIST_DAG_ID),
        "dag_run": MagicMock(run_id="curr_monthly", start_date=pendulum.datetime(2026, 1, 3, 10, 0)),
        "ti": MagicMock(),
    }
    assert _latest_run_failed_cleanup(DAILY_HIST_DAG_ID) is True
    assert check_other_historical_dag_idle(DAILY_HIST_DAG_ID, **context) is False


@patch("cdp_airflow_optima_dm_utils.historical_generator.DagRun")
def test_check_other_historical_dag_idle_retains_block_when_intervening_run_failed_validation(mock_dagrun):
    """Verifies gate retains block when prior run leaked cluster and intervening run failed validation."""
    leaked_run = MagicMock(
        run_id="failed_daily_leaked",
        state=DagRunState.FAILED,
        start_date=pendulum.datetime(2026, 1, 1, 9, 0),
    )
    create_ti_leaked = MagicMock(
        task_id="create_emr_cdp_optima_daily_hist_load_dm",
        state=TaskInstanceState.SUCCESS,
    )
    term_ti_leaked = MagicMock(
        task_id="terminate_emr_cdp_optima_daily_hist_load_dm",
        state=TaskInstanceState.FAILED,
    )
    leaked_run.get_task_instances.return_value = [create_ti_leaked, term_ti_leaked]
    leaked_run.get_task_instance.side_effect = lambda tid: (
        term_ti_leaked if "terminate_emr" in tid else create_ti_leaked
    )

    bad_conf_run = MagicMock(
        run_id="failed_daily_bad_conf",
        state=DagRunState.FAILED,
        start_date=pendulum.datetime(2026, 1, 2, 9, 0),
    )
    val_ti_bad = MagicMock(
        task_id="validate_conf",
        state=TaskInstanceState.FAILED,
    )
    create_ti_skipped = MagicMock(
        task_id="create_emr_cdp_optima_daily_hist_load_dm",
        state=TaskInstanceState.UPSTREAM_FAILED,
    )
    term_ti_success = MagicMock(
        task_id="terminate_emr_cdp_optima_daily_hist_load_dm",
        state=TaskInstanceState.SUCCESS,
    )
    bad_conf_run.get_task_instances.return_value = [val_ti_bad, create_ti_skipped, term_ti_success]
    bad_conf_run.get_task_instance.side_effect = lambda tid: (
        term_ti_success if "terminate_emr" in tid else create_ti_skipped
    )

    def mock_find(dag_id, state=None):
        if state == DagRunState.RUNNING:
            return []
        if state == DagRunState.FAILED:
            return [leaked_run, bad_conf_run]
        if state is None:
            return [leaked_run, bad_conf_run]
        return []

    mock_dagrun.find.side_effect = mock_find

    context = {
        "dag": MagicMock(dag_id=MONTHLY_HIST_DAG_ID),
        "dag_run": MagicMock(run_id="curr_monthly", start_date=pendulum.datetime(2026, 1, 3, 10, 0)),
        "ti": MagicMock(),
    }
    assert check_other_historical_dag_idle(DAILY_HIST_DAG_ID, **context) is False
    assert _latest_run_failed_cleanup(DAILY_HIST_DAG_ID) is True


def test_check_step_state_handles_null_failure_details():
    """Verifies _check_step_state safely handles null FailureDetails from AWS API without AttributeError."""
    desc = {
        "Step": {
            "Status": {
                "State": "FAILED",
                "FailureDetails": None,
            }
        }
    }
    mock_ti = MagicMock()
    with pytest.raises(AirflowException) as exc:
        _check_step_state(desc, "test_step", "s-12345", mock_ti)
    assert "failed with state 'FAILED'" in str(exc.value)
    assert "Reason: Unknown" in str(exc.value)


def test_resolve_poll_interval_handles_invalid_or_empty_env():
    """Verifies _resolve_poll_interval handles non-numeric and empty env vars gracefully."""
    with patch.dict(os.environ, {"AIRFLOW_EMR_POLL_INTERVAL": "invalid"}):
        assert _resolve_poll_interval(15) == 15

    with patch.dict(os.environ, {"AIRFLOW_EMR_POLL_INTERVAL": ""}):
        assert _resolve_poll_interval(20) == 20

    with patch.dict(os.environ, {"AIRFLOW_EMR_POLL_INTERVAL": "45"}):
        assert _resolve_poll_interval(15) == 45


@patch("cdp_airflow_optima_dm_utils.historical_generator.EmrHook")
def test_historical_termination_operator_reads_custom_termination_timeout_variable(mock_hook_cls):
    """Verifies termination operator respects optima_historical_cluster_termination_timeout_seconds Variable."""
    mock_emr = MagicMock()
    mock_emr.terminate_job_flows.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}
    mock_emr.describe_cluster.return_value = {"Cluster": {"Status": {"State": "TERMINATING"}}}
    mock_hook_cls.return_value.get_conn.return_value = mock_emr

    operator = HistoricalEmrTerminateJobFlowOperator(
        task_id="terminate_test",
        job_flow_id="j-created",
        aws_conn_id="aws_default",
        poll_interval=0,
        termination_timeout=3600,
    )
    with patch("cdp_airflow_optima_dm_utils.historical_generator.Variable.get", return_value="0"):
        with pytest.raises(AirflowException) as exc:
            operator.execute(context={})
    assert "did not reach terminal state within 0s" in str(exc.value)


@patch("cdp_airflow_optima_dm_utils.historical_generator.DagRun")
def test_cleanup_gate_blocks_when_older_run_leaked_cluster_and_newer_run_failed_validation(mock_dagrun):
    """Verifies cleanup gate retains block when older run leaked cluster and newer run failed validation."""
    leaked_run = MagicMock(
        run_id="failed_daily_leaked",
        state=DagRunState.FAILED,
        start_date=pendulum.datetime(2026, 1, 1, 9, 0),
    )
    create_ti_leaked = MagicMock(
        task_id="create_emr_cdp_optima_daily_hist_load_dm",
        state=TaskInstanceState.SUCCESS,
    )
    term_ti_leaked = MagicMock(
        task_id="terminate_emr_cdp_optima_daily_hist_load_dm",
        state=TaskInstanceState.FAILED,
    )
    leaked_run.get_task_instances.return_value = [create_ti_leaked, term_ti_leaked]
    leaked_run.get_task_instance.side_effect = lambda tid: (
        term_ti_leaked if "terminate_emr" in tid else create_ti_leaked
    )

    invalid_run = MagicMock(
        run_id="failed_daily_invalid_conf",
        state=DagRunState.FAILED,
        start_date=pendulum.datetime(2026, 1, 2, 9, 0),
    )
    val_ti_bad = MagicMock(
        task_id="validate_conf",
        state=TaskInstanceState.FAILED,
    )
    create_ti_unrun = MagicMock(
        task_id="create_emr_cdp_optima_daily_hist_load_dm",
        state=TaskInstanceState.UPSTREAM_FAILED,
    )
    term_ti_no_cluster = MagicMock(
        task_id="terminate_emr_cdp_optima_daily_hist_load_dm",
        state=TaskInstanceState.SUCCESS,
    )
    invalid_run.get_task_instances.return_value = [val_ti_bad, create_ti_unrun, term_ti_no_cluster]
    invalid_run.get_task_instance.side_effect = lambda tid: (
        term_ti_no_cluster if "terminate_emr" in tid else create_ti_unrun
    )

    def mock_find(dag_id, state=None):
        if state == DagRunState.RUNNING:
            return []
        if state == DagRunState.FAILED:
            return [leaked_run, invalid_run]
        if state is None:
            return [leaked_run, invalid_run]
        return []

    mock_dagrun.find.side_effect = mock_find

    context = {
        "dag": MagicMock(dag_id=MONTHLY_HIST_DAG_ID),
        "dag_run": MagicMock(run_id="curr_monthly", start_date=pendulum.datetime(2026, 1, 3, 10, 0)),
        "ti": MagicMock(),
    }
    assert _latest_run_failed_cleanup(DAILY_HIST_DAG_ID) is True
    assert check_other_historical_dag_idle(DAILY_HIST_DAG_ID, **context) is False


@patch("cdp_airflow_optima_dm_utils.historical_generator.DagRun")
def test_cleanup_gate_propagates_metadata_read_error_on_task_instances(mock_dagrun):
    """Verifies cleanup inspection propagates metadata read errors instead of treating cleanup as unblocked."""
    failed_run = MagicMock(
        run_id="failed_daily_db_err",
        state=DagRunState.FAILED,
        start_date=pendulum.datetime(2026, 1, 1, 9, 0),
    )
    failed_run.get_task_instances.side_effect = RuntimeError("Airflow metadata DB connection timeout")
    failed_run.get_task_instance.side_effect = RuntimeError("Airflow metadata DB connection timeout")

    def mock_find(dag_id, state=None):
        if state == DagRunState.RUNNING:
            return []
        if state == DagRunState.FAILED:
            return [failed_run]
        if state is None:
            return [failed_run]
        return []

    mock_dagrun.find.side_effect = mock_find

    context = {
        "dag": MagicMock(dag_id=MONTHLY_HIST_DAG_ID),
        "dag_run": MagicMock(run_id="curr_monthly", start_date=pendulum.datetime(2026, 1, 2, 10, 0)),
        "ti": MagicMock(),
    }
    with pytest.raises(AirflowException) as exc_gate:
        check_other_historical_dag_idle(DAILY_HIST_DAG_ID, **context)
    assert "Failed to inspect task instances" in str(exc_gate.value)

    with pytest.raises(AirflowException) as exc_latest:
        _latest_run_failed_cleanup(DAILY_HIST_DAG_ID)
    assert "Failed to inspect task instances" in str(exc_latest.value)


@patch("cdp_airflow_optima_dm_utils.historical_generator.DagRun")
def test_cleanup_gate_fails_closed_when_get_task_instances_raises(mock_dagrun):
    """Bulk lookup errors block cleanup even when named lookup could succeed."""
    failed_run = MagicMock(
        run_id="failed_daily_fallback",
        state=DagRunState.FAILED,
        start_date=pendulum.datetime(2026, 1, 1, 9, 0),
    )
    failed_run.get_task_instances.side_effect = RuntimeError("Bulk task instance query failed")
    failed_run.get_task_instance.return_value = MagicMock(state=TaskInstanceState.FAILED)

    def mock_find(dag_id, state=None):
        if state == DagRunState.RUNNING:
            return []
        if state == DagRunState.FAILED:
            return [failed_run]
        if state is None:
            return [failed_run]
        return []

    mock_dagrun.find.side_effect = mock_find

    context = {
        "dag": MagicMock(dag_id=MONTHLY_HIST_DAG_ID),
        "dag_run": MagicMock(run_id="curr_monthly", start_date=pendulum.datetime(2026, 1, 2, 10, 0)),
        "ti": MagicMock(),
    }
    with pytest.raises(AirflowException) as exc:
        _latest_run_failed_cleanup(DAILY_HIST_DAG_ID)
    assert "Bulk task instance query failed" in str(exc.value)
    failed_run.get_task_instance.assert_not_called()

    with pytest.raises(AirflowException):
        check_other_historical_dag_idle(DAILY_HIST_DAG_ID, **context)


def test_tis_cleaned_up_successfully_requires_cluster_creation():
    """Verifies _tis_cleaned_up_successfully requires create_emr SUCCESS and terminate_emr SUCCESS."""
    create_ok = MagicMock(task_id="create_emr_cdp_optima_daily_hist_load_dm", state=TaskInstanceState.SUCCESS)
    create_unrun = MagicMock(
        task_id="create_emr_cdp_optima_daily_hist_load_dm",
        state=TaskInstanceState.UPSTREAM_FAILED,
    )
    term_ok = MagicMock(task_id="terminate_emr_cdp_optima_daily_hist_load_dm", state=TaskInstanceState.SUCCESS)
    term_fail = MagicMock(task_id="terminate_emr_cdp_optima_daily_hist_load_dm", state=TaskInstanceState.FAILED)

    # Both succeeded -> True
    assert _tis_cleaned_up_successfully([create_ok, term_ok]) is True

    # No cluster was created (validation failure) but termination succeeded -> False
    assert _tis_cleaned_up_successfully([create_unrun, term_ok]) is False

    # No create_emr task present -> False
    assert _tis_cleaned_up_successfully([term_ok]) is False

    # Cluster created but termination failed -> False
    assert _tis_cleaned_up_successfully([create_ok, term_fail]) is False


def test_query_run_task_instances_returns_bulk_results_without_named_fallback():
    """Bulk lookup is the only cleanup metadata path and returns a task list."""
    run = MagicMock(run_id="bulk_run", spec=["get_task_instances", "get_task_instance"])
    task_instances = [MagicMock(task_id="create_emr", state=TaskInstanceState.SUCCESS)]
    run.get_task_instances.return_value = task_instances

    result = _query_run_task_instances(run)

    assert result == task_instances
    run.get_task_instances.assert_called_once_with()
    run.get_task_instance.assert_not_called()


def test_query_run_task_instances_raises_when_run_uninspectable():
    """Verifies missing bulk lookup is wrapped as an AirflowException."""
    uninspectable_run = object()
    with pytest.raises(AirflowException) as exc:
        _query_run_task_instances(uninspectable_run)
    assert "Failed to inspect task instances for DagRun 'unknown'" in str(exc.value)


def test_query_run_task_instances_raises_when_bulk_results_are_empty_even_if_named_lookup_succeeds():
    """Empty bulk results fail closed without attempting named lookup."""
    run = MagicMock(run_id="empty_run", spec=["get_task_instances", "get_task_instance"])
    run.get_task_instances.return_value = []
    run.get_task_instance.return_value = MagicMock(state=TaskInstanceState.SUCCESS)
    with pytest.raises(AirflowException) as exc:
        _query_run_task_instances(run)
    assert "could not be verified" in str(exc.value)
    run.get_task_instance.assert_not_called()


def test_query_run_task_instances_propagates_bulk_lookup_exception_without_named_fallback():
    """Bulk lookup errors retain their cause and do not attempt named lookup."""
    run = MagicMock(run_id="error_run", spec=["get_task_instances", "get_task_instance"])
    error = RuntimeError("Database unreachable")
    run.get_task_instances.side_effect = error
    run.get_task_instance.return_value = MagicMock(state=TaskInstanceState.SUCCESS)
    with pytest.raises(AirflowException) as exc:
        _query_run_task_instances(run)
    assert "Database unreachable" in str(exc.value)
    assert exc.value.__cause__ is error
    run.get_task_instance.assert_not_called()


def test_failed_cleanup_state_uses_one_bulk_lookup_for_both_evaluators():
    """A failed run is queried once before both list evaluators inspect it."""
    run = MagicMock(run_id="clean_run", state=DagRunState.FAILED)
    run.get_task_instances.return_value = [
        MagicMock(task_id="create_emr_cdp_optima_daily_hist_load_dm", state=TaskInstanceState.SUCCESS),
        MagicMock(task_id="terminate_emr_cdp_optima_daily_hist_load_dm", state=TaskInstanceState.SUCCESS),
    ]

    from cdp_airflow_optima_dm_utils.historical_generator import _evaluate_run_cleanup_state

    assert _evaluate_run_cleanup_state(run) is False
    run.get_task_instances.assert_called_once_with()


@patch("cdp_airflow_optima_dm_utils.historical_generator.DagRun")
def test_cleanup_gate_propagates_error_when_task_instances_empty_and_named_finds_nothing(mock_dagrun):
    """Verifies cleanup gate raises AirflowException instead of silently proceeding when tis cannot be retrieved."""
    unverifiable_run = MagicMock(
        run_id="failed_daily_unverifiable",
        state=DagRunState.FAILED,
        start_date=pendulum.datetime(2026, 1, 1, 9, 0),
    )
    unverifiable_run.get_task_instances.return_value = []
    unverifiable_run.get_task_instance.return_value = MagicMock(state=TaskInstanceState.SUCCESS)

    def mock_find(dag_id, state=None):
        if state == DagRunState.RUNNING:
            return []
        if state == DagRunState.FAILED:
            return [unverifiable_run]
        if state is None:
            return [unverifiable_run]
        return []

    mock_dagrun.find.side_effect = mock_find

    context = {
        "dag": MagicMock(dag_id=MONTHLY_HIST_DAG_ID),
        "dag_run": MagicMock(run_id="curr_monthly", start_date=pendulum.datetime(2026, 1, 2, 10, 0)),
        "ti": MagicMock(),
    }
    with pytest.raises(AirflowException) as exc:
        check_other_historical_dag_idle(DAILY_HIST_DAG_ID, **context)
    assert "could not be verified" in str(exc.value)
    unverifiable_run.get_task_instance.assert_not_called()


def test_cdp_serialization(dags):
    from airflow.serialization.serialized_objects import SerializedDAG

    for dag in dags.values():
        SerializedDAG.from_dict(SerializedDAG.to_dict(dag))
