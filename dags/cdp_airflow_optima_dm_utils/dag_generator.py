from datetime import timedelta
from typing import Optional

import pendulum
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.trigger_rule import TriggerRule
from cdp_airflow_emr_tasks.create import create_create_step
from cdp_airflow_emr_tasks.submit import create_submit_step
from cdp_airflow_emr_tasks.terminate import create_terminate_step
from cdp_airflow_holiday_check.holiday_check_operator import HolidayCheckOperator

from cdp_airflow_optima_dm_utils.business_date import (
    DAILY_BUSINESS_DATE,
    FIRST_AND_THIRD_BUSINESS_DAY_QUERY,
    FIRST_BUSINESS_DAY_QUERY,
    MANUAL_DAILY_BUSINESS_DATE,
    MANUAL_MONTHLY_BUSINESS_DATE,
    MONTHLY_BUSINESS_DATE,
)
from cdp_airflow_optima_dm_utils.config import (
    MWAA,
    CUSTOM_AMI_ID,
    DEFAULT_SPARK_CONFIG,
    INSTANCES,
    get_config,
)
from cdp_airflow_optima_dm_utils.connection import get_aws_connection_name
from cdp_airflow_optima_dm_utils.dag_docs import (
    MANUAL_DAG_DOC,
    SCHEDULED_DAG_DOC,
    VALIDATION_DAG_DOC,
)
from cdp_airflow_optima_dm_utils.os_variables import (
    get_common_env_variables,
    get_schedule_interval,
)

VALIDATION_CONFIG_FILE = "optima_dm_validation_config.yml"


def derive_pipeline_name(dag_id: str, cfg: Optional[dict]) -> str:
    """Resolve a pipeline name from explicit configuration or the DAG ID."""
    if cfg and cfg.get("pipeline"):
        return cfg["pipeline"]

    name = dag_id
    for prefix in ("cdp_t_optima_", "cdp_optima_"):
        if name.startswith(prefix):
            name = name[len(prefix) :]
            break
    for suffix in ("_manual", "_hist_load", "_validation"):
        if name.endswith(suffix):
            name = name[: -len(suffix)]
            break
    return name


def calculate_spark_config(spark_config=None):
    defaults = DEFAULT_SPARK_CONFIG if MWAA["profile"] == "cdp" else {}
    return {**defaults, **(spark_config or {})}


class DspGapHolidayCheckOperator(HolidayCheckOperator):
    """Checks holidays using the DSP GAP calendar database."""

    def get_database(self) -> str:
        """Resolves the calendar database from Parameter Store."""
        return self.get_ssm_variable("db_name_dsp_gap_files_prepared")


class DagGenerator:
    """Base generator for Optima report datamart DAGs.

    Manages common infrastructure, EMR step creation, cluster operators,
    holiday checks, and scheduled DAG generation for Optima
    reporting datamarts.

    Attributes:
        repo_name: Repository name of the underlying Spark application.
        zip_name: Package ZIP filename containing the PySpark application code.
        tags: List of Airflow tag strings associated with the generated DAGs.
        description: User-facing descriptive summary of the DAG purpose.
        doc: Markdown documentation string rendered in the Airflow UI.
        args: Default task arguments dictionary passed to the DAG.
    """

    repo_name = "cdp_spark_app_optima_dm"
    zip_name = "cdp_optima_dm.zip"
    tags = ["transform", "optima"]
    description = "Optima Datamart Scheduled ETL Pipeline"
    doc = SCHEDULED_DAG_DOC
    monthly_business_date_expr = MONTHLY_BUSINESS_DATE
    daily_business_date_expr = DAILY_BUSINESS_DATE
    business_date_expr = MONTHLY_BUSINESS_DATE

    def __init__(self, dag_id, dag_config=None):
        self.app_env = get_common_env_variables()
        prefix = self.app_env.spark_app_path
        if MWAA["profile"] == "spark-app":
            archives = ",".join(f"{prefix}/{name}.zip" for name in ("spark_app", "spark_env", "deps"))
            self.executables = [archives, f"{prefix}/main.py"]
        else:
            self.executables = [f"{prefix}/{self.repo_name}/{name}" for name in (self.zip_name, "main.py")]
        self.dag_config = dag_config or {}
        self.dag_name = dag_id
        self.dag: Optional[DAG] = None
        if self.dag_config and "external_dags" in self.dag_config:
            raise ValueError(
                f"DAG '{self.dag_name}' config contains 'external_dags', which is no longer "
                "supported after decoupling from upstream sensors."
            )
        cadence = self.dag_config.get("business_date_cadence") if self.dag_config else None
        is_monthly = cadence == "monthly" or (
            cadence is None and self.dag_config and self.dag_config.get("business_date_check")
        )
        if is_monthly:
            self.business_date_expr = self.monthly_business_date_expr
        else:
            self.business_date_expr = self.daily_business_date_expr

    def create_dummys(self):
        start = EmptyOperator(task_id="start", dag=self.dag)
        end = EmptyOperator(task_id="end", dag=self.dag)
        return start, end

    def get_default_dag_args(self):
        return {
            "owner": "airflow",
            "email_on_failure": bool(self.app_env.email_dl),
            "email": self.app_env.email_dl,
            "retries": 1,
            "retry_delay": timedelta(minutes=5),
        }

    def get_schedule(self, dag_id):
        return get_schedule_interval(dag_id)

    def create_base_dag(self, dag_id, schedule=None):
        # An explicit schedule=None must disable scheduling. The scheduled
        # generator resolves its Airflow Variable explicitly in run_scheduled.
        dag = DAG(
            dag_id,
            default_args=self.get_default_dag_args(),
            schedule=schedule,
            catchup=False,
            max_active_tasks=10,
            start_date=pendulum.from_format(
                self.app_env.start_date,
                "YYYY-MM-DD",
                tz="Asia/Manila",
            ),
            tags=self.tags,
            description=self.description,
        )
        dag.doc_md = (
            self.doc
            if MWAA["profile"] == "cdp"
            else (
                "Run `automated_cic_loan` with spark-app on EMR. "
                + (
                    'Use `{"table":"automated_cic_loan","dates_to_process":["2026-03-01"]}`.'
                    if dag_id.endswith("_hist_load")
                    else 'Optional conf `{"business_date":"2026-03-01"}`.'
                )
            )
        )
        return dag

    def get_pipeline_name(self) -> str:
        """Resolves the pipeline name for this DAG.

        Uses explicit 'pipeline' in dag_config if present, otherwise strips
        standard prefixes ('cdp_t_optima_', 'cdp_optima_') and suffixes
        ('_manual', '_hist_load', '_validation') from the dag_name.
        """
        return derive_pipeline_name(self.dag_name, self.dag_config)

    def get_cluster_name(self) -> str:
        """Constructs the EMR cluster name: cdp_optima_<pipeline>_dm."""
        pipeline = self.get_pipeline_name()
        return f"cdp_optima_{pipeline}_dm"

    def get_cluster_operators(self):
        concurrency = self.dag_config.get("cluster_concurrency", 1) if self.dag_config else 1
        cluster_name = self.get_cluster_name()
        aws_connection = get_aws_connection_name()
        emr_create = create_create_step(
            dag=self.dag,
            aws_connection=aws_connection,
            instances=INSTANCES,
            concurrency=concurrency,
            name=cluster_name,
            custom_ami_id=CUSTOM_AMI_ID,
        )
        emr_terminate = create_terminate_step(
            dag=self.dag,
            aws_connection=aws_connection,
            name=cluster_name,
            create_cluster_task_id=emr_create.task_id,
        )
        return emr_create, emr_terminate

    def get_emr_task_pair(self, step_name, step_config, emr_create_task_id):
        return create_submit_step(
            configuration={
                "env": self.app_env.env,
                "job_names": [step_config["job_name"]],
                "business_date": self.business_date_expr,
                "spark_config": calculate_spark_config(step_config.get("spark_config")),
                "lineage_tracking_enabled": self.app_env.lineage_tracking_enabled,
                "metrics_enabled": self.app_env.metrics_enabled,
                "dag_id": self.dag.dag_id,
            },
            dag=self.dag,
            aws_connection=get_aws_connection_name(),
            step_name=step_name,
            executables=self.executables,
            create_cluster_task_id=emr_create_task_id,
            freeform_submit_args=["--driver-memory", "8g"],
        )

    def build_emr_pipeline(self, emr_create, emr_terminate, end):
        checks = {}
        for step_name, step_config in self.dag_config["jobs"].items():
            run_step, check_step = self.get_emr_task_pair(step_name, step_config, emr_create.task_id)
            dependencies = step_config.get("dependencies", [])
            ([checks[name] for name in dependencies] or [emr_create]) >> run_step
            run_step >> check_step
            checks[step_name] = check_step

        depended_on = {
            dependency
            for step_config in self.dag_config["jobs"].values()
            for dependency in step_config.get("dependencies", [])
        }
        leaf_checks = [check for name, check in checks.items() if name not in depended_on]
        for check_step in leaf_checks:
            check_step >> [emr_terminate, end]
        return leaf_checks

    def run_scheduled(self):
        self.dag = self.create_base_dag(self.dag_name, schedule=self.get_schedule(self.dag_name))
        start, end = self.create_dummys()
        end.sla = timedelta(hours=2)
        emr_create, emr_terminate = self.get_cluster_operators()
        emr_terminate.trigger_rule = TriggerRule.NONE_SKIPPED

        if self.dag_config.get("business_date_check"):
            business_date_query = (
                FIRST_BUSINESS_DAY_QUERY
                if self.get_pipeline_name() == "automated_cic_loan"
                else FIRST_AND_THIRD_BUSINESS_DAY_QUERY
            )
            business_date_check = DspGapHolidayCheckOperator(
                dag=self.dag,
                task_id="business_date_check",
                scheduled_business_date=self.business_date_expr,
                query=business_date_query,
                skip_if_holiday=True,
                aws_conn_id=get_aws_connection_name(),
                env=self.app_env.env,
                region_name=MWAA["region"],
                output_location=f"s3://{MWAA['infra_bucket']}/athena-results/",
                workgroup="{{ var.value.cdp_athena_workgroup }}",
            )
            business_date_check >> start

        start >> emr_create
        leaf_checks = self.build_emr_pipeline(emr_create, emr_terminate, end)

        if self.dag_config.get("trigger_validation"):
            validation_dag_id = self.dag_config.get(
                "validation_dag_id",
                f"cdp_optima_{self.dag_name.replace('cdp_t_optima_', '')}_validation",
            )
            trigger_validation = TriggerDagRunOperator(
                task_id="trigger_validation",
                trigger_dag_id=validation_dag_id,
                trigger_rule=TriggerRule.ALL_SUCCESS,
                conf={"business_date": self.business_date_expr},
                dag=self.dag,
            )
            # Gate on the leaf step checks as well as cleanup: emr_terminate is
            # NONE_SKIPPED and succeeds even when a Spark check failed, so it
            # alone must not satisfy ALL_SUCCESS.
            leaf_checks >> trigger_validation
            emr_terminate >> trigger_validation >> end
        else:
            emr_terminate >> end

        return self.dag


class ManualDagGenerator(DagGenerator):
    """Generator for on-demand manual companion DAGs for ad-hoc reruns and reprocessing.

    Creates unscheduled companion DAGs (<dag_id>_manual) that bypass holiday
    gates, executing immediately on dedicated on-demand EMR clusters.
    """

    tags = ["transform", "optima", "manual"]
    description = "Optima Datamart Manual / Ad-hoc ETL Pipeline"
    doc = MANUAL_DAG_DOC
    monthly_business_date_expr = MANUAL_MONTHLY_BUSINESS_DATE
    daily_business_date_expr = MANUAL_DAILY_BUSINESS_DATE
    business_date_expr = MANUAL_MONTHLY_BUSINESS_DATE

    def get_emr_task_pair(self, step_name, step_config, emr_create_task_id):
        if MWAA["profile"] == "spark-app":
            return super().get_emr_task_pair(step_name, step_config, emr_create_task_id)
        default_job = step_config.get("manual_job_name") or step_config["job_name"]
        job_name = (
            f"{{{{ (dag_run.conf.get('{step_name}_job_name') or "
            f"dag_run.conf.get('job_name') or "
            f"'{default_job}') if dag_run and dag_run.conf else '{default_job}' }}}}"
        )
        return super().get_emr_task_pair(
            step_name,
            {**step_config, "job_name": job_name},
            emr_create_task_id,
        )

    def run_manual(self):
        self.dag = self.create_base_dag(f"{self.dag_name}_manual")
        start, end = self.create_dummys()
        emr_create, emr_terminate = self.get_cluster_operators()
        emr_terminate.trigger_rule = TriggerRule.ALL_DONE

        start >> emr_create
        self.build_emr_pipeline(emr_create, emr_terminate, end)
        emr_terminate >> end
        return self.dag


class ValidationDagGenerator(DagGenerator):
    """Generator for the standalone Data Quality validation DAG for Optima datamarts.

    Orchestrates execution of the DQJob validation suite on an ad-hoc EMR cluster.
    Triggered automatically downstream of active scheduled runs or triggerable on-demand.

    Attributes:
        config_file: Configuration filename containing validation step specifications.
    """

    tags = ["validation", "optima"]
    description = "Optima Datamart Validation Pipeline"
    doc = VALIDATION_DAG_DOC
    config_file = VALIDATION_CONFIG_FILE
    monthly_business_date_expr = MANUAL_MONTHLY_BUSINESS_DATE
    daily_business_date_expr = MANUAL_DAILY_BUSINESS_DATE
    business_date_expr = MANUAL_MONTHLY_BUSINESS_DATE

    def run_validation(self, validation_config=None):
        config = validation_config or get_config(self.config_file)
        self.dag = self.create_base_dag(self.dag_name)
        start, end = self.create_dummys()
        emr_create, emr_terminate = self.get_cluster_operators()
        emr_terminate.trigger_rule = TriggerRule.ALL_DONE

        run_step, check_step = self.get_emr_task_pair(
            step_name="validation",
            step_config=config,
            emr_create_task_id=emr_create.task_id,
        )
        start >> emr_create >> run_step >> check_step >> [emr_terminate, end]
        emr_terminate >> end
        return self.dag


def create_optima_dag(dag_id, dag_config):
    generator = DagGenerator(dag_id, dag_config)
    return generator.run_scheduled()


def create_manual_dag(dag_id, dag_config):
    generator = ManualDagGenerator(dag_id, dag_config)
    return generator.run_manual()


def create_validation_dag(dag_id, validation_config):
    generator = ValidationDagGenerator(dag_id, validation_config)
    return generator.run_validation(validation_config)
