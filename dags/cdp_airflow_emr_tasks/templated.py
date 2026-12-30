def _get_emr_cluster_id_variable_template(task_id: str):
    """Only the current run's cluster may receive steps or be terminated."""
    return f"{{{{ task_instance.xcom_pull(task_ids='{task_id}', key='return_value') }}}}"
