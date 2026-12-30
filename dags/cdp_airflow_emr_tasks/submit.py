"""EMR submission for both Spark entrypoints, shared with historical runs."""

import json

from airflow.providers.amazon.aws.operators.emr import EmrAddStepsOperator
from airflow.providers.amazon.aws.sensors.emr import EmrStepSensor

from cdp_airflow_emr_tasks.templated import _get_emr_cluster_id_variable_template
from cdp_airflow_optima_dm_utils.config import MWAA


def build_emr_step(step_name, script_config, executables, freeform_submit_args=None):
    if MWAA["profile"] == "spark-app":
        args = ["--deploy-mode", "client", "--conf", "spark.pyspark.python=/opt/optima/bin/python3.8"]
        for key, value in script_config["spark_config"].items():
            args.extend(["--conf", f"{key}={value}"])
        app_args = [
            "--env",
            script_config["env"],
            "--actual-date",
            script_config["business_date"],
            "--job-names",
            ",".join(script_config["job_names"]),
        ]
    else:
        args = freeform_submit_args or ["--driver-memory", "8g"]
        app_args = [json.dumps(script_config)]
    return {
        "Name": step_name,
        "HadoopJarStep": {
            "Jar": "command-runner.jar",
            "Args": ["/usr/bin/spark-submit", *args, "--py-files", *executables, *app_args],
        },
        "ActionOnFailure": "CONTINUE",
    }


def create_submit_step(
    dag, configuration, aws_connection, step_name, executables, create_cluster_task_id, freeform_submit_args=None
):
    cluster_id = _get_emr_cluster_id_variable_template(create_cluster_task_id)
    add_step = EmrAddStepsOperator(
        task_id=f"run_{step_name}",
        dag=dag,
        aws_conn_id=aws_connection,
        region_name=MWAA["region"],
        job_flow_id=cluster_id,
        deferrable=False,
        retries=0,
        steps=[build_emr_step(step_name, configuration, executables, freeform_submit_args)],
    )
    check = EmrStepSensor(
        task_id=f"check_{step_name}",
        dag=dag,
        aws_conn_id=aws_connection,
        region_name=MWAA["region"],
        job_flow_id=cluster_id,
        deferrable=False,
        mode="reschedule",
        poke_interval=60,
        timeout=14400,
        step_id=f"{{{{ task_instance.xcom_pull(task_ids='{add_step.task_id}', key='return_value')[0] }}}}",
    )
    return add_step, check
