from cdp_airflow_optima_dm_utils.config import MWAA


def get_aws_connection_name() -> str | None:
    """None selects the MWAA execution role via the default boto3 credential chain."""
    return MWAA.get("aws_conn_id")
