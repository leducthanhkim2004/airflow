"""Local deployment settings. Never call AWS or the Airflow metastore during parsing."""

from dataclasses import dataclass

from cdp_airflow_optima_dm_utils.config import MWAA


@dataclass(frozen=True)
class AppEnv:
    env: str
    start_date: str
    email_dl: str | None
    spark_app_path: str
    lineage_tracking_enabled: str = "false"
    metrics_enabled: str = "false"


def get_common_env_variables() -> AppEnv:
    prefix = MWAA["cdp_packages"] if MWAA["profile"] == "cdp" else f"s3://{MWAA['infra_bucket']}/{MWAA['env']}"
    return AppEnv(
        env=MWAA["env"],
        start_date=MWAA["start_date"],
        email_dl=MWAA.get("email"),
        spark_app_path=prefix.rstrip("/"),
        lineage_tracking_enabled=str(MWAA.get("lineage_tracking_enabled", False)).lower(),
        metrics_enabled=str(MWAA.get("metrics_enabled", False)).lower(),
    )


def get_schedule_interval(dag_name: str) -> str | None:
    return MWAA["schedules"].get(dag_name)
