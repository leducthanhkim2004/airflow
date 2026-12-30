"""MWAA adaptation of cdp-core-airflow-aws-emr-tasks 3.0.1."""

from airflow.providers.amazon.aws.operators.emr import EmrCreateJobFlowOperator

from cdp_airflow_emr_tasks.emr_manifest_parts import _default_configurations_template_part
from cdp_airflow_optima_dm_utils.config import MWAA


def create_create_step(dag, aws_connection, name, instances, concurrency=1, custom_ami_id=None):
    manifest = {
        "Name": name,
        "Applications": [{"Name": "Hadoop"}, {"Name": "Spark"}, {"Name": "Hive"}],
        "LogUri": f"s3://{MWAA['infra_bucket']}/emr-logs/",
        "VisibleToAllUsers": True,
        "JobFlowRole": MWAA["instance_profile"],
        "ServiceRole": MWAA["service_role"],
        "ReleaseLabel": MWAA["emr_release"],
        "Instances": instances,
        "StepConcurrencyLevel": concurrency,
        "Tags": [{"Key": "project", "Value": "optima"}, {"Key": "env", "Value": MWAA["env"]}],
        "Configurations": _default_configurations_template_part(),
        "AutoTerminationPolicy": {"IdleTimeout": 3600},
    }
    if MWAA["profile"] == "spark-app":
        prefix = f"s3://{MWAA['infra_bucket']}/{MWAA['env']}"
        manifest["BootstrapActions"] = [
            {
                "Name": "Install Optima Python runtime",
                "ScriptBootstrapAction": {
                    "Path": f"{prefix}/bootstrap.sh",
                    "Args": [f"{prefix}/python38.tar.gz", MWAA["runtime_sha256"]],
                },
            }
        ]
    if custom_ami_id:
        manifest["CustomAmiId"] = custom_ami_id
    return EmrCreateJobFlowOperator(
        task_id=f"create_emr_{name}",
        job_flow_overrides=manifest,
        dag=dag,
        aws_conn_id=aws_connection,
        region_name=MWAA["region"],
        emr_conn_id=None,
        deferrable=False,
        retries=0,
    )
