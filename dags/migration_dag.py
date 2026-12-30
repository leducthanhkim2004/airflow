"""Optima Datamart schema migration DAG definition."""

import os
from typing import Optional

import pendulum
from airflow import DAG
from airflow.operators.empty import EmptyOperator


from cdp_airflow_emr_tasks.create import create_create_step
from cdp_airflow_emr_tasks.submit import create_submit_step
from cdp_airflow_emr_tasks.terminate import create_terminate_step
from cdp_airflow_optima_dm_utils.config import (
    MWAA,
    CUSTOM_AMI_ID,
    DEFAULT_SPARK_CONFIG,
    INSTANCES,
    get_config,
)
from cdp_airflow_optima_dm_utils.connection import get_aws_connection_name
from cdp_airflow_optima_dm_utils.dag_docs import MIGRATION_DAG_DOC
from cdp_airflow_optima_dm_utils.os_variables import (
    get_common_env_variables,
)


class MigrationDagGenerator:
    """Generates the Optima migration DAG.

    Reads migration jobs from `optima_dm_config.yml` and submits them to EMR.
    """

    dag_name = "cdp_t_optima_dm_migration"
    repo_name = "cdp_spark_app_optima_dm"
    zip_name = "cdp_optima_dm.zip"
    tags = ["transform", "optima", "migration"]

    args = {
        "owner": "airflow",
        "email_on_failure": bool(MWAA.get("email")),
        "retries": 0,
    }

    def __init__(self):
        self.app_env = get_common_env_variables()
        self.executables = [
            os.path.join(self.app_env.spark_app_path, self.repo_name, self.zip_name),
            os.path.join(self.app_env.spark_app_path, self.repo_name, "main.py"),
        ]
        self.dag_config = get_config().get("migration_jobs", {})
        self.migration_job_map = {
            params["target_table"]: params["job_name"]
            for params in self.dag_config.values()
            if params.get("target_table") and params.get("job_name")
        }
        self.dag: Optional[DAG] = None

    def _get_default_dag_args(self) -> dict:
        return {
            **self.args,
            "email": self.app_env.email_dl,
        }

    def _create_base_dag(self) -> DAG:
        dag = DAG(
            self.dag_name,
            default_args=self._get_default_dag_args(),
            schedule=None,
            catchup=False,
            max_active_tasks=1,  # run one migration at a time
            start_date=pendulum.from_format(self.app_env.start_date, "YYYY-MM-DD", tz="Asia/Manila"),
            tags=self.tags,
            description="Optima Datamart Schema Migration (manual)",
        )
        dag.doc_md = MIGRATION_DAG_DOC
        return dag

    def _get_cluster_operators(self):
        cluster_name = "cdp_optima_migration"
        aws_connection = get_aws_connection_name()
        emr_create = create_create_step(
            dag=self.dag,
            aws_connection=aws_connection,
            instances=INSTANCES,
            concurrency=1,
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

    def _get_emr_task_pair(self, job_name: str, emr_create_task_id: str, spark_config=None):
        return create_submit_step(
            configuration={
                "env": self.app_env.env,
                "job_names": [job_name],
                "spark_config": {**DEFAULT_SPARK_CONFIG, **(spark_config or {})},
                # Required by the shared main.py runtime; schema migration itself
                # operates on the whole table and does not use a date partition.
                "business_date": "{{ dag_run.conf.get('business_date', ds) }}",
            },
            dag=self.dag,
            aws_connection=get_aws_connection_name(),
            step_name="migration",
            executables=self.executables,
            create_cluster_task_id=emr_create_task_id,
        )

    def run(self) -> DAG:
        self.dag = self._create_base_dag()
        start = EmptyOperator(task_id="start", dag=self.dag)
        end = EmptyOperator(task_id="end", dag=self.dag)
        emr_create, emr_terminate = self._get_cluster_operators()
        migration_spark_config = {}
        for params in self.dag_config.values():
            migration_spark_config.update(params.get("spark_config", {}))

        job_mapping = ", ".join(f"'{target}': '{job}'" for target, job in self.migration_job_map.items())
        job_name = "{{ {" + job_mapping + "}.get(dag_run.conf['target_table'], '') }}"

        start >> emr_create

        run_task, check_task = self._get_emr_task_pair(
            job_name=job_name,
            emr_create_task_id=emr_create.task_id,
            spark_config=migration_spark_config,
        )
        emr_create >> run_task >> check_task >> [emr_terminate, end]
        emr_terminate >> end

        return self.dag


if MWAA["profile"] == "cdp":
    migration_dag = MigrationDagGenerator().run()
