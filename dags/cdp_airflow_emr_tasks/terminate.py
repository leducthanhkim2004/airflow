from airflow.providers.amazon.aws.operators.emr import EmrTerminateJobFlowOperator

from cdp_airflow_optima_dm_utils.config import MWAA
from cdp_airflow_emr_tasks.templated import _get_emr_cluster_id_variable_template


class TerminateCreatedCluster(EmrTerminateJobFlowOperator):
    def execute(self, context):
        if self.job_flow_id and self.job_flow_id != "None":
            return super().execute(context)
        self.log.info("No cluster ID returned by the create task.")


def create_terminate_step(dag, aws_connection, name, create_cluster_task_id):
    return TerminateCreatedCluster(
        task_id=f"terminate_emr_{name}",
        dag=dag,
        aws_conn_id=aws_connection,
        region_name=MWAA["region"],
        job_flow_id=_get_emr_cluster_id_variable_template(create_cluster_task_id),
        trigger_rule="all_done",
        deferrable=False,
    )
