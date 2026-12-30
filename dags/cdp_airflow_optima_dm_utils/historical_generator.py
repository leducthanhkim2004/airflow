from datetime import date as dt_date, datetime, timedelta
import json
import os
import re
import time
from typing import Any, Dict, List, Optional, Tuple

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.models import DagRun, Variable
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.emr import EmrHook
from airflow.sensors.python import PythonSensor
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.trigger_rule import TriggerRule

from cdp_airflow_emr_tasks.submit import build_emr_step
from cdp_airflow_emr_tasks.create import create_create_step
from cdp_airflow_optima_dm_utils.config import (
    MWAA,
    CUSTOM_AMI_ID,
    INSTANCES,
    get_config,
)
from cdp_airflow_optima_dm_utils.connection import get_aws_connection_name
from cdp_airflow_optima_dm_utils.dag_docs import (
    DAILY_HISTORICAL_DOC,
    MONTHLY_HISTORICAL_DOC,
)
from cdp_airflow_optima_dm_utils.dag_generator import (
    DagGenerator,
    calculate_spark_config,
    derive_pipeline_name,
)
from airflow.providers.amazon.aws.operators.emr import (
    EmrClusterLink,
    EmrTerminateJobFlowOperator,
)


def get_catalog_tables(catalog: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    """Extracts table name to table configuration mapping from the catalog.

    Resolves table names using the explicit 'pipeline' attribute if configured,
    or falls back to stripping standard prefixes and suffixes from the DAG ID.
    Never resolves through user-supplied job names or target paths.

    Args:
        catalog: Dictionary mapping DAG identifiers to their configuration dictionaries.

    Returns:
        Dict[str, Dict[str, Any]]: Mapping of table name to configuration dictionary.
    """
    tables: Dict[str, Dict[str, Any]] = {}
    for dag_id, cfg in catalog.items():
        table_name = derive_pipeline_name(dag_id, cfg)
        tables[table_name] = {**cfg, "dag_id": dag_id, "table_name": table_name}
    return tables


def _validate_non_empty_conf(conf: Any, cadence_label: str) -> None:
    """Ensures conf is a non-empty dictionary."""
    if not conf or not isinstance(conf, dict):
        raise AirflowException(f"{cadence_label} historical load requires a non-empty configuration dictionary.")


def _check_forbidden_keys(conf: Dict[str, Any], forbidden: List[str], error_prefix: str) -> None:
    """Rejects forbidden keys to prevent conflicting input configurations."""
    for key in forbidden:
        if key in conf:
            raise AirflowException(f"{error_prefix} received conflicting field: '{key}'.")


def _validate_monthly_table(table_raw: Any, catalog_tables: Dict[str, Dict[str, Any]]) -> str:
    """Validates the monthly table parameter against the catalog."""
    if not table_raw:
        raise AirflowException("'table' is required for monthly historical load.")
    if not isinstance(table_raw, str):
        raise AirflowException(f"'table' must be a string, got {type(table_raw).__name__}.")
    if table_raw not in catalog_tables:
        raise AirflowException(f"Unknown table '{table_raw}'. Table must be configured in catalog.")

    table_cfg = catalog_tables[table_raw]
    cadence = table_cfg.get("business_date_cadence") or ("monthly" if table_cfg.get("business_date_check") else "daily")
    if cadence != "monthly":
        raise AirflowException(f"Table '{table_raw}' has cadence '{cadence}', expected 'monthly'.")
    return table_raw


def _parse_iso_date(date_raw: Any, field_name: str) -> dt_date:
    """Strictly parses and validates an ISO calendar date string (YYYY-MM-DD).

    Args:
        date_raw: Raw date input to parse.
        field_name: Name of the input field for error reporting.

    Returns:
        dt_date: The parsed date object.

    Raises:
        AirflowException: If date_raw is not a string, does not match YYYY-MM-DD,
            or is not a valid calendar date.
    """
    if not isinstance(date_raw, str) or not re.match(r"^\d{4}-\d{2}-\d{2}$", date_raw):
        raise AirflowException(f"Malformed date in '{field_name}': {date_raw!r}. Expected ISO format YYYY-MM-DD.")
    try:
        return datetime.strptime(date_raw, "%Y-%m-%d").date()
    except ValueError as exc:
        raise AirflowException(f"Malformed date in '{field_name}': {date_raw!r}. {exc}") from exc


def _coerce_date_list(dates_raw: Any, field_name: str) -> List[Any]:
    """Coerces and validates that dates_raw is a non-empty list."""
    if dates_raw is None:
        raise AirflowException(f"'{field_name}' is required for monthly historical load.")
    dates = dates_raw
    if isinstance(dates, str):
        try:
            dates = json.loads(dates)
        except (TypeError, ValueError):
            raise AirflowException(f"'{field_name}' must be a list of ISO dates (YYYY-MM-DD), not a plain string.")
    if not isinstance(dates, list) or not dates:
        raise AirflowException(f"'{field_name}' must be a non-empty list of ISO dates (YYYY-MM-DD).")
    return dates


def _check_monthly_date_rules(normalized: List[str]) -> None:
    """Enforces uniqueness, ascending order, and distinct months for monthly dates."""
    if len(set(normalized)) != len(normalized):
        raise AirflowException("'dates_to_process' must not contain duplicate dates.")
    if normalized != sorted(normalized):
        raise AirflowException("'dates_to_process' must be in ascending order.")
    months = [d[:7] for d in normalized]
    if len(set(months)) != len(months):
        raise AirflowException("Monthly historical load must not contain duplicate months in 'dates_to_process'.")


def _parse_and_validate_monthly_dates(dates_raw: Any) -> List[str]:
    """Validates and normalizes dates_to_process for monthly historical backfills."""
    dates = _coerce_date_list(dates_raw, "dates_to_process")
    normalized = []
    for d in dates:
        parsed_dt = _parse_iso_date(d, "dates_to_process")
        normalized.append(parsed_dt.strftime("%Y-%m-%d"))

    _check_monthly_date_rules(normalized)
    return normalized


def resolve_monthly_conf(conf: Dict[str, Any], catalog: Dict[str, Any]) -> Dict[str, Any]:
    """Validates and normalizes dag_run.conf for monthly historical backfills.

    Requires exactly one configured monthly table and a sorted, duplicate-free date
    list with distinct months.

    Args:
        conf: The dag_run.conf dictionary supplied to the DAG trigger.
        catalog: The datamart configuration catalog dictionary.

    Returns:
        Dict[str, Any]: Normalized execution plan.

    Raises:
        AirflowException: If validation fails or conflicting/malformed inputs exist.
    """
    _validate_non_empty_conf(conf, "Monthly")
    _check_forbidden_keys(
        conf,
        forbidden=["tables", "start_date", "end_date", "business_date", "emr_cluster_id"],
        error_prefix="Monthly historical load",
    )
    catalog_tables = get_catalog_tables(catalog)
    table_name = _validate_monthly_table(conf.get("table"), catalog_tables)
    normalized_dates = _parse_and_validate_monthly_dates(conf.get("dates_to_process"))

    return {
        "cadence": "monthly",
        "table": table_name,
        "tables": [table_name],
        "dates_to_process": normalized_dates,
        "execution_dates": normalized_dates,
    }


def _coerce_table_list(tables_raw: Any) -> List[Any]:
    """Coerces and validates that tables_raw is a non-empty list without duplicates."""
    if tables_raw is None:
        raise AirflowException("'tables' is required for daily historical load.")
    tables = tables_raw
    if isinstance(tables, str):
        try:
            tables = json.loads(tables)
        except (TypeError, ValueError):
            raise AirflowException("'tables' must be a list of table names, not a plain string.")
    if not isinstance(tables, list) or not tables:
        raise AirflowException("'tables' must be a non-empty list of table names.")
    if len(set(tables)) != len(tables):
        raise AirflowException("'tables' must not contain duplicate tables.")
    return tables


def _check_single_daily_table(tbl: Any, catalog_tables: Dict[str, Dict[str, Any]]) -> str:
    """Validates that a single table string is present in the catalog with daily cadence."""
    if not isinstance(tbl, str):
        raise AirflowException(f"Table name in 'tables' must be a string, got {type(tbl).__name__}.")
    if tbl not in catalog_tables:
        raise AirflowException(f"Unknown table '{tbl}'. Table must be configured in catalog.")
    tbl_cfg = catalog_tables[tbl]
    cadence = tbl_cfg.get("business_date_cadence") or ("monthly" if tbl_cfg.get("business_date_check") else "daily")
    if cadence != "daily":
        raise AirflowException(f"Table '{tbl}' has cadence '{cadence}', expected 'daily'.")
    return tbl


def _validate_daily_tables(tables_raw: Any, catalog_tables: Dict[str, Dict[str, Any]]) -> List[str]:
    """Validates tables list for daily historical backfills."""
    tables = _coerce_table_list(tables_raw)
    for tbl in tables:
        _check_single_daily_table(tbl, catalog_tables)
    return tables


def _parse_and_validate_daily_range(start_raw: Any, end_raw: Any) -> Tuple[dt_date, dt_date, List[str]]:
    """Parses and validates inclusive daily date range."""
    if not start_raw:
        raise AirflowException("'start_date' is required for daily historical load.")
    if not end_raw:
        raise AirflowException("'end_date' is required for daily historical load.")

    start_dt = _parse_iso_date(start_raw, "start_date")
    end_dt = _parse_iso_date(end_raw, "end_date")

    if start_dt > end_dt:
        raise AirflowException(f"'start_date' ({start_dt}) cannot be after 'end_date' ({end_dt}).")

    all_dates = []
    curr = start_dt
    while curr <= end_dt:
        all_dates.append(curr.strftime("%Y-%m-%d"))
        curr += timedelta(days=1)
    return start_dt, end_dt, all_dates


def resolve_daily_conf(conf: Dict[str, Any], catalog: Dict[str, Any]) -> Dict[str, Any]:
    """Validates and normalizes dag_run.conf for daily historical backfills.

    Requires configured daily tables and an inclusive date range. Calendar dates are
    processed directly without T-1 adjustment.

    Args:
        conf: The dag_run.conf dictionary supplied to the DAG trigger.
        catalog: The datamart configuration catalog dictionary.

    Returns:
        Dict[str, Any]: Normalized execution plan.

    Raises:
        AirflowException: If validation fails or conflicting/malformed inputs exist.
    """
    _validate_non_empty_conf(conf, "Daily")
    _check_forbidden_keys(
        conf,
        forbidden=["table", "dates_to_process", "business_date", "emr_cluster_id"],
        error_prefix="Daily historical load",
    )
    catalog_tables = get_catalog_tables(catalog)
    tables = _validate_daily_tables(conf.get("tables"), catalog_tables)
    start_dt, end_dt, all_dates = _parse_and_validate_daily_range(conf.get("start_date"), conf.get("end_date"))

    return {
        "cadence": "daily",
        "tables": tables,
        "start_date": start_dt.strftime("%Y-%m-%d"),
        "end_date": end_dt.strftime("%Y-%m-%d"),
        "dates_to_process": all_dates,
        "execution_dates": all_dates,
    }


def _sort_jobs_topologically(jobs_cfg: Dict[str, Any]) -> List[str]:
    """Sorts job keys topologically based on their declared dependencies.

    Args:
        jobs_cfg: Dictionary mapping job identifiers to their job configuration.

    Returns:
        List[str]: Ordered job identifier list.

    Raises:
        AirflowException: If a dependency is undeclared or cyclic.
    """
    visited: set = set()
    visiting: set = set()
    result: List[str] = []

    def visit(name: str):
        if name in visiting:
            raise AirflowException(f"Cyclic job dependency detected involving '{name}'.")
        if name in visited:
            return
        if name not in jobs_cfg:
            raise AirflowException(f"Job dependency '{name}' is not configured in jobs.")
        visiting.add(name)
        for dep in jobs_cfg[name].get("dependencies", []):
            visit(dep)
        visiting.remove(name)
        visited.add(name)
        result.append(name)

    for job_name in jobs_cfg:
        visit(job_name)
    return result


def _get_cluster_id(ti: Any, emr_create_task_id: str) -> str:
    """Retrieves the active EMR cluster identifier."""
    cluster_id = ti.xcom_pull(task_ids=emr_create_task_id, key="return_value")
    if not cluster_id:
        raise AirflowException(f"No EMR cluster ID found from task '{emr_create_task_id}'.")
    return cluster_id


def _resolve_poll_interval(default_interval: int) -> int:
    """Safely extracts poll interval from environment or falls back to default."""
    env_val = os.environ.get("AIRFLOW_EMR_POLL_INTERVAL")
    if env_val is not None and str(env_val).strip().isdigit():
        return int(str(env_val).strip())
    return default_interval


def _resolve_step_timeout(step_timeout_seconds: Optional[int]) -> int:
    """Resolves step timeout in seconds with fallback to Variable or default 14400."""
    if step_timeout_seconds is not None:
        return step_timeout_seconds
    try:
        val = Variable.get("optima_historical_step_timeout_seconds", default_var="14400")
        return int(str(val).strip())
    except Exception:
        return 14400


def _check_step_state(desc: Dict[str, Any], emr_step_name: str, step_id: str, ti: Any) -> bool:
    """Checks step state. Returns True if COMPLETED, raises on failure, False if pending."""
    status = desc["Step"]["Status"]
    state = status["State"]

    if state == "COMPLETED":
        ti.log.info(f"EMR step '{emr_step_name}' ({step_id}) finished successfully.")
        return True
    if state in ("FAILED", "CANCELLED", "INTERRUPTED"):
        details = status.get("FailureDetails") or {}
        reason = details.get("Reason", "Unknown")
        log_file = details.get("LogFile", "N/A")
        raise AirflowException(
            f"EMR step '{emr_step_name}' ({step_id}) failed with state '{state}'. "
            f"Reason: {reason}. LogFile: {log_file}"
        )
    return False


def _poll_emr_step(
    client: Any,
    cluster_id: str,
    step_id: str,
    emr_step_name: str,
    poll_interval: int,
    ti: Any,
    step_timeout_seconds: Optional[int] = None,
) -> None:
    """Polls an EMR step until COMPLETED, terminal failure, or timeout."""
    timeout = _resolve_step_timeout(step_timeout_seconds)
    effective_interval = _resolve_poll_interval(poll_interval)
    start_time = time.monotonic()
    while True:
        if time.monotonic() - start_time > timeout:
            raise AirflowException(f"EMR step '{emr_step_name}' ({step_id}) timed out after {timeout} seconds.")

        try:
            desc = client.describe_step(ClusterId=cluster_id, StepId=step_id)
        except Exception as exc:
            raise AirflowException(f"Error describing EMR step '{step_id}' ({emr_step_name}): {exc}") from exc

        if _check_step_state(desc, emr_step_name, step_id, ti):
            return

        if effective_interval > 0:
            time.sleep(effective_interval)


def _execute_table_steps(
    client: Any,
    cluster_id: str,
    table_name: str,
    business_date: str,
    catalog_tables: Dict[str, Dict[str, Any]],
    executables: List[str],
    app_env: Any,
    env: str,
    dag_id: str,
    poll_interval: int,
    ti: Any,
    step_timeout_seconds: Optional[int] = None,
) -> None:
    """Executes all jobs for a given table and business_date in dependency order."""
    table_cfg = catalog_tables[table_name]
    jobs_cfg = table_cfg.get("jobs", {})
    sorted_job_names = _sort_jobs_topologically(jobs_cfg)

    for job_key in sorted_job_names:
        job_cfg = jobs_cfg[job_key]
        spark_job_name = job_cfg["job_name"]
        spark_config = calculate_spark_config(job_cfg.get("spark_config"))

        emr_step_name = f"{table_name}_{business_date}"
        if len(jobs_cfg) > 1:
            emr_step_name = f"{table_name}_{job_key}_{business_date}"

        script_config = {
            "env": env,
            "job_names": [spark_job_name],
            "business_date": business_date,
            "spark_config": spark_config,
            "lineage_tracking_enabled": getattr(app_env, "lineage_tracking_enabled", "false"),
            "metrics_enabled": getattr(app_env, "metrics_enabled", "false"),
            "dag_id": dag_id,
        }

        step = build_emr_step(
            step_name=emr_step_name,
            script_config=script_config,
            executables=executables,
        )

        ti.log.info(f"Submitting step '{emr_step_name}' for table '{table_name}'...")
        try:
            response = client.add_job_flow_steps(
                JobFlowId=cluster_id,
                Steps=[step],
            )
            step_id = response["StepIds"][0]
        except Exception as exc:
            raise AirflowException(
                f"Failed to submit EMR step '{emr_step_name}' to cluster '{cluster_id}': {exc}"
            ) from exc

        ti.log.info(f"Step '{emr_step_name}' submitted with StepId '{step_id}'. Monitoring...")
        _poll_emr_step(
            client=client,
            cluster_id=cluster_id,
            step_id=step_id,
            emr_step_name=emr_step_name,
            poll_interval=poll_interval,
            ti=ti,
            step_timeout_seconds=step_timeout_seconds,
        )


def execute_historical_steps(
    emr_create_task_id: str,
    resolve_conf_task_id: str,
    catalog: Dict[str, Any],
    executables: List[str],
    app_env: Any,
    aws_connection: str,
    poll_interval: int = 15,
    step_timeout_seconds: Optional[int] = None,
    **context,
) -> None:
    """Executes ordered historical backfill steps across dates and tables on EMR.

    Processes dates chronologically, finishing all selected tables for a date
    before advancing. Preserves configured job dependencies, exposes table and
    business_date in step names, and stops immediately on any failure.

    Args:
        emr_create_task_id: Task ID of the cluster creation operator.
        resolve_conf_task_id: Task ID of the config resolution operator.
        catalog: Datamart configuration catalog dictionary.
        executables: PySpark package executables.
        app_env: Application environment variables.
        aws_connection: Airflow AWS connection ID.
        poll_interval: Seconds between status polls for active EMR steps.
        step_timeout_seconds: Optional maximum seconds allowed per step.
        **context: Airflow task execution context.

    Raises:
        AirflowException: On provisioning absence, submission failure, or Spark failure.
    """
    ti = context["ti"]
    dag_id = context["dag"].dag_id
    poll_interval = _resolve_poll_interval(poll_interval)

    cluster_id = _get_cluster_id(ti, emr_create_task_id)
    plan = ti.xcom_pull(task_ids=resolve_conf_task_id)
    if not plan:
        raise AirflowException(f"No resolved plan found from task '{resolve_conf_task_id}'.")

    execution_dates: List[str] = plan["execution_dates"]
    tables: List[str] = plan["tables"]
    catalog_tables = get_catalog_tables(catalog)

    hook = EmrHook(aws_conn_id=aws_connection, region_name=MWAA["region"])
    client = hook.get_conn()
    env = MWAA["env"]

    ti.log.info(
        f"Starting historical execution for {len(execution_dates)} date(s) across "
        f"{len(tables)} table(s) on cluster '{cluster_id}'."
    )

    for business_date in execution_dates:
        ti.log.info(f"Processing business_date '{business_date}'...")
        for table_name in tables:
            _execute_table_steps(
                client=client,
                cluster_id=cluster_id,
                table_name=table_name,
                business_date=business_date,
                catalog_tables=catalog_tables,
                executables=executables,
                app_env=app_env,
                env=env,
                dag_id=dag_id,
                poll_interval=poll_interval,
                ti=ti,
                step_timeout_seconds=step_timeout_seconds,
            )


def _normalize_dt(dt_val: Any) -> float:
    """Converts a datetime/timestamp object to a float timestamp for safe comparison."""
    if dt_val is None:
        return 0.0
    if isinstance(dt_val, (int, float)):
        return float(dt_val)
    if isinstance(dt_val, pendulum.DateTime):
        return dt_val.timestamp()
    if isinstance(dt_val, datetime):
        if dt_val.tzinfo is None:
            return dt_val.replace(tzinfo=pendulum.timezone("UTC")).timestamp()
        return dt_val.timestamp()
    return 0.0


def _tis_failed_cleanup(tis: List[Any]) -> bool:
    """Evaluates task instances for uncleaned cluster failures."""
    term_ti = next((t for t in tis if getattr(t, "task_id", "").startswith("terminate_emr")), None)
    if term_ti and getattr(term_ti, "state", None) == TaskInstanceState.FAILED:
        return True
    create_ti = next((t for t in tis if getattr(t, "task_id", "").startswith("create_emr")), None)
    cluster_created = bool(create_ti and getattr(create_ti, "state", None) == TaskInstanceState.SUCCESS)
    cluster_terminated = bool(term_ti and getattr(term_ti, "state", None) == TaskInstanceState.SUCCESS)
    return cluster_created and not cluster_terminated


def _should_wait_for_active_run(
    other_run: Any,
    other_dag_id: str,
    current_dag_id: str,
    current_start: Any,
    ti: Any,
) -> bool:
    """Evaluates whether an active partner DagRun requires the current DAG to wait."""
    partner_sensor_task = f"wait_for_{current_dag_id}"
    other_sensor_ti = (
        other_run.get_task_instance(partner_sensor_task) if hasattr(other_run, "get_task_instance") else None
    )
    if other_sensor_ti and getattr(other_sensor_ti, "state", None) == TaskInstanceState.SUCCESS:
        if ti:
            run_id = getattr(other_run, "run_id", "unknown")
            ti.log.info(
                f"Partner historical DAG '{other_dag_id}' run '{run_id}' "
                "has already entered cluster execution. Waiting."
            )
        return True

    other_start = getattr(other_run, "start_date", None) or getattr(other_run, "execution_date", None)
    if current_start and other_start:
        curr_ts = _normalize_dt(current_start)
        other_ts = _normalize_dt(other_start)
        if curr_ts < other_ts:
            return False
        if curr_ts == other_ts and current_dag_id < other_dag_id:
            return False
    if ti:
        run_id = getattr(other_run, "run_id", "unknown")
        ti.log.info(f"Waiting for partner historical DAG '{other_dag_id}' run '{run_id}' to complete.")
    return True


def _tis_cleaned_up_successfully(tis: List[Any]) -> bool:
    """Evaluates task instances to determine if an EMR cluster was terminated successfully.

    A run only cleaned up successfully if it provisioned a cluster (create_emr succeeded)
    and subsequently terminated it cleanly (terminate_emr succeeded).
    """
    create_ti = next((t for t in tis if getattr(t, "task_id", "").startswith("create_emr")), None)
    term_ti = next((t for t in tis if getattr(t, "task_id", "").startswith("terminate_emr")), None)
    cluster_created = bool(create_ti and getattr(create_ti, "state", None) == TaskInstanceState.SUCCESS)
    cluster_terminated = bool(term_ti and getattr(term_ti, "state", None) == TaskInstanceState.SUCCESS)
    return cluster_created and cluster_terminated


def _query_run_task_instances(run: Any) -> List[Any]:
    """Return all task instances for a DagRun, failing closed when unverifiable."""
    run_id = getattr(run, "run_id", "unknown")
    try:
        tis = run.get_task_instances()
    except Exception as exc:
        raise AirflowException(f"Failed to inspect task instances for DagRun '{run_id}': {exc}") from exc
    if not tis:
        raise AirflowException(
            f"Task instances for DagRun '{run_id}' could not be verified: task instance query returned empty."
        )
    return list(tis)


def _evaluate_run_cleanup_state(run: Any) -> Optional[bool]:
    """Evaluates a completed DagRun for cluster cleanup status.

    Returns:
        True: If the run created a cluster and failed cleanup (block retained).
        False: If the run cleanly terminated its cluster or was successful.
        None: If the run failed before creating a cluster (e.g. invalid conf).
    """
    state = getattr(run, "state", None)
    if state == DagRunState.SUCCESS:
        return False
    if state == DagRunState.FAILED:
        tis = _query_run_task_instances(run)
        if _tis_failed_cleanup(tis):
            return True
        if _tis_cleaned_up_successfully(tis):
            return False
    return None


def _latest_run_failed_cleanup(dag_id: str, exclude_run_id: Optional[str] = None) -> bool:
    """Checks whether any completed run involving cluster operations failed cleanup.

    Walks completed DagRuns in reverse chronological order. A successful or cleanly
    terminated newer run does not resolve an older unresolved cluster cleanup failure.
    Non-cluster failures (e.g. invalid config) are skipped.
    """
    runs = DagRun.find(dag_id=dag_id)
    if not runs:
        runs = DagRun.find(dag_id=dag_id, state=DagRunState.FAILED) or []
    if not runs:
        return False

    completed_runs = []
    for run in runs:
        if getattr(run, "state", None) not in (DagRunState.SUCCESS, DagRunState.FAILED):
            continue
        if exclude_run_id and getattr(run, "run_id", None) == exclude_run_id:
            continue
        completed_runs.append(run)
    if not completed_runs:
        return False

    sorted_runs = sorted(
        completed_runs,
        key=lambda r: _normalize_dt(getattr(r, "start_date", None) or getattr(r, "execution_date", None)),
        reverse=True,
    )

    for run in sorted_runs:
        cleanup_state = _evaluate_run_cleanup_state(run)
        if cleanup_state is True:
            return True

    return False


def check_other_historical_dag_idle(other_dag_id: str, **context) -> bool:
    """Checks whether the other historical DAG has active running DagRuns or failed cleanup.

    Ensures that at most one historical DAG runs on an EMR cluster at a time.
    1. If the partner DAG has already passed its sensor and entered the cluster
       provisioning/execution lifecycle, the current run MUST wait.
    2. If both historical DAGs are contending at the sensor, deterministic priority
       allows the earlier run (or lexicographically first DAG ID in an exact tie)
       to proceed while the other run waits.
    3. If prior runs failed during cluster termination or left an uncleaned cluster,
       the sensor retains a block until manual/operational intervention clears the state.

    Args:
        other_dag_id: DAG ID of the partner historical DAG to monitor.
        **context: Airflow task execution context.

    Returns:
        bool: True if safe to proceed; False to reschedule sensor.
    """
    ti = context.get("ti")
    dag_run = context.get("dag_run")
    current_dag_id = context["dag"].dag_id
    current_start = (
        dag_run.start_date
        if (dag_run and dag_run.start_date)
        else (dag_run.execution_date if dag_run else pendulum.now("UTC"))
    )

    active_runs = DagRun.find(dag_id=other_dag_id, state=DagRunState.RUNNING)
    if active_runs:
        for other_run in active_runs:
            if _should_wait_for_active_run(other_run, other_dag_id, current_dag_id, current_start, ti):
                return False

    if _latest_run_failed_cleanup(other_dag_id):
        if ti:
            ti.log.warning(
                f"Partner historical DAG '{other_dag_id}' has an unresolved cluster cleanup failure. "
                "Retaining block to prevent concurrent cluster."
            )
        return False

    current_run_id = getattr(dag_run, "run_id", None) if dag_run else None
    if _latest_run_failed_cleanup(current_dag_id, exclude_run_id=current_run_id):
        if ti:
            ti.log.warning(
                f"Current historical DAG '{current_dag_id}' has an unresolved cluster cleanup failure. "
                "Retaining block until cleanup is resolved."
            )
        return False

    return True


def _resolve_termination_timeout(configured_timeout: int) -> int:
    """Resolves termination timeout in seconds with fallback to Variable or configured default."""
    try:
        val = Variable.get(
            "optima_historical_cluster_termination_timeout_seconds",
            default_var=str(configured_timeout),
        )
        return int(str(val).strip())
    except Exception:
        return configured_timeout


class HistoricalEmrTerminateJobFlowOperator(EmrTerminateJobFlowOperator):
    """Terminates an on-demand EMR cluster and synchronously waits for terminal status.

    Guarantees that the cluster reaches TERMINATED or TERMINATED_WITH_ERRORS before
    the task completes, ensuring the cluster ownership gate is not released
    prematurely while hardware resources or VPC subnets are still allocated.
    """

    def __init__(
        self,
        *,
        poll_interval: int = 15,
        termination_timeout: int = 3600,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.poll_interval = poll_interval
        self.termination_timeout = termination_timeout

    def execute(self, context: Any) -> None:
        cluster_id = self.job_flow_id
        if not cluster_id or str(cluster_id).strip() in ("", "None"):
            self.log.info(f"No EMR cluster ID resolved for task '{self.task_id}'; skipping cluster termination.")
            return

        emr_hook = EmrHook(aws_conn_id=self.aws_conn_id, region_name=MWAA["region"])
        emr = emr_hook.get_conn()

        try:
            EmrClusterLink.persist(
                context=context,
                operator=self,
                region_name=getattr(emr_hook, "conn_region_name", None),
                aws_partition=getattr(emr_hook, "conn_partition", "aws"),
                job_flow_id=cluster_id,
            )
        except Exception:
            pass

        self.log.info("Terminating JobFlow %s", cluster_id)
        response = emr.terminate_job_flows(JobFlowIds=[cluster_id])

        if response.get("ResponseMetadata", {}).get("HTTPStatusCode") != 200:
            raise AirflowException(f"JobFlow termination request failed for '{cluster_id}': {response}")

        self.log.info("JobFlow '%s' termination requested. Waiting for cluster to terminate...", cluster_id)
        self._wait_for_cluster_termination(emr, cluster_id)

    def _wait_for_cluster_termination(self, emr: Any, cluster_id: str) -> None:
        timeout = _resolve_termination_timeout(self.termination_timeout)
        start_time = time.monotonic()
        poll_interval = _resolve_poll_interval(self.poll_interval)
        while True:
            if time.monotonic() - start_time > timeout:
                raise AirflowException(f"Cluster '{cluster_id}' did not reach terminal state within {timeout}s.")
            try:
                desc = emr.describe_cluster(ClusterId=cluster_id)
            except Exception as exc:
                raise AirflowException(
                    f"Error describing cluster '{cluster_id}' during termination wait: {exc}"
                ) from exc

            state = desc["Cluster"]["Status"]["State"]
            if state in ("TERMINATED", "TERMINATED_WITH_ERRORS"):
                self.log.info(f"Cluster '{cluster_id}' reached terminal state '{state}'.")
                return
            if state in ("SHUTTING_DOWN", "TERMINATING"):
                self.log.info(f"Cluster '{cluster_id}' is in '{state}'. Waiting for termination...")
            else:
                self.log.info(f"Cluster '{cluster_id}' state is '{state}'. Waiting for termination...")

            if poll_interval > 0:
                time.sleep(poll_interval)


class HistoricalDagGenerator(DagGenerator):
    """Generator for unscheduled historical backfill DAGs.

    Builds unified historical backfill DAGs ('cdp_t_optima_monthly_hist_load' and
    'cdp_t_optima_daily_hist_load') that execute ordered work within a single
    DagRun on a single reusable EMR cluster.
    """

    tags = ["historical", "transform", "optima", "manual"]

    def __init__(self, cadence: str, catalog: Optional[Dict[str, Any]] = None):
        """Initializes the historical DAG generator for a given cadence.

        Args:
            cadence: Cadence string, either 'monthly' or 'daily'.
            catalog: Optional dictionary mapping dag_ids to DAG configurations.
                Defaults to the parsed catalog from 'optima_dm_config.yml'.
        """
        if cadence not in ("monthly", "daily"):
            raise ValueError(f"Invalid historical cadence '{cadence}'. Must be 'monthly' or 'daily'.")
        self.cadence = cadence
        self.catalog = catalog if catalog is not None else get_config().get("dags", {})
        dag_id = f"cdp_t_optima_{cadence}_hist_load"
        super().__init__(dag_id, dag_config={})
        self.description = f"Optima Datamart Historical Backfill ({cadence.capitalize()})"
        self.doc = MONTHLY_HISTORICAL_DOC if cadence == "monthly" else DAILY_HISTORICAL_DOC

    def create_base_dag(self, dag_id: str, schedule: Optional[str] = None) -> DAG:
        """Instantiates the base DAG with schedule=None and max_active_runs=1."""
        dag = super().create_base_dag(dag_id, schedule=None)
        dag.max_active_runs = 1
        return dag

    def get_cluster_name(self) -> str:
        """Constructs the EMR cluster name for this historical backfill DAG."""
        return f"cdp_optima_{self.cadence}_hist_load_dm"

    def get_cluster_operators(self) -> Tuple[Any, Any]:
        """Instantiates creation and synchronous termination operators for historical cluster."""
        cluster_name = self.get_cluster_name()
        concurrency = self.dag_config.get("cluster_concurrency", 1) if self.dag_config else 1
        emr_create = create_create_step(
            dag=self.dag,
            aws_connection=get_aws_connection_name(),
            instances=INSTANCES,
            concurrency=concurrency,
            name=cluster_name,
            custom_ami_id=CUSTOM_AMI_ID,
        )
        emr_terminate = HistoricalEmrTerminateJobFlowOperator(
            task_id=f"terminate_emr_{cluster_name}",
            job_flow_id=f"{{{{ task_instance.xcom_pull(task_ids='{emr_create.task_id}', key='return_value') }}}}",
            aws_conn_id=get_aws_connection_name(),
            trigger_rule=TriggerRule.ALL_DONE,
            dag=self.dag,
        )
        return emr_create, emr_terminate

    def run(self) -> DAG:
        """Builds and returns the configured historical DAG."""
        self.dag = self.create_base_dag(self.dag_name)
        start, end = self.create_dummys()
        emr_create, emr_terminate = self.get_cluster_operators()

        other_dag_id = "cdp_t_optima_daily_hist_load" if self.cadence == "monthly" else "cdp_t_optima_monthly_hist_load"
        resolver = resolve_monthly_conf if self.cadence == "monthly" else resolve_daily_conf

        def _resolve_and_validate(**context):
            conf = (context.get("dag_run") and context["dag_run"].conf) or {}
            return resolver(conf, self.catalog)

        validate_conf = PythonOperator(
            task_id="validate_conf",
            python_callable=_resolve_and_validate,
            dag=self.dag,
        )

        wait_for_other_hist = PythonSensor(
            task_id=f"wait_for_{other_dag_id}",
            python_callable=check_other_historical_dag_idle,
            op_kwargs={"other_dag_id": other_dag_id},
            mode="reschedule",
            poke_interval=60,
            timeout=86400 * 7,
            dag=self.dag,
        )

        execute_steps = PythonOperator(
            task_id="execute_historical_steps",
            python_callable=execute_historical_steps,
            retries=0,
            execution_timeout=timedelta(hours=24),
            op_kwargs={
                "emr_create_task_id": emr_create.task_id,
                "resolve_conf_task_id": validate_conf.task_id,
                "catalog": self.catalog,
                "executables": self.executables,
                "app_env": self.app_env,
                "aws_connection": get_aws_connection_name(),
            },
            dag=self.dag,
        )

        # Graph wiring:
        # 1. Validation runs before any EMR provisioning.
        # 2. Serialization sensor ensures no concurrent historical cluster on partner DAG.
        # 3. Cluster is created, steps executed, cluster terminated.
        # 4. Terminal 'end' task requires both step execution and cluster termination success.
        start >> validate_conf >> wait_for_other_hist >> emr_create >> execute_steps
        execute_steps >> emr_terminate
        emr_create >> emr_terminate
        execute_steps >> end
        emr_terminate >> end

        return self.dag


def create_monthly_historical_dag(catalog: Optional[Dict[str, Any]] = None) -> DAG:
    """Instantiates the monthly historical backfill DAG (cdp_t_optima_monthly_hist_load).

    Args:
        catalog: Optional dictionary mapping dag_ids to DAG configurations.

    Returns:
        DAG: The monthly historical backfill Airflow DAG.
    """
    generator = HistoricalDagGenerator("monthly", catalog)
    return generator.run()


def create_daily_historical_dag(catalog: Optional[Dict[str, Any]] = None) -> DAG:
    """Instantiates the daily historical backfill DAG (cdp_t_optima_daily_hist_load).

    Args:
        catalog: Optional dictionary mapping dag_ids to DAG configurations.

    Returns:
        DAG: The daily historical backfill Airflow DAG.
    """
    generator = HistoricalDagGenerator("daily", catalog)
    return generator.run()
