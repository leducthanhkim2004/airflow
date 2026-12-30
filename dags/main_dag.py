"""Optima airflow DAGs for the selected Spark distribution."""

from cdp_airflow_optima_dm_utils.config import MWAA, get_config
from cdp_airflow_optima_dm_utils.dag_generator import (
    VALIDATION_CONFIG_FILE,
    create_manual_dag,
    create_optima_dag,
    create_validation_dag,
)
from cdp_airflow_optima_dm_utils.historical_generator import (
    create_daily_historical_dag,
    create_monthly_historical_dag,
)

CDP = MWAA["profile"] == "cdp"
DAG_CONFIGS = get_config("optima_dm_config.yml" if CDP else "optima_spark_app.yml")["dags"]
for dag_name, config in DAG_CONFIGS.items():
    globals()[dag_name] = create_optima_dag(dag_name, config)
    globals()[f"{dag_name}_manual"] = create_manual_dag(dag_name, config)

monthly_hist_dag = create_monthly_historical_dag(DAG_CONFIGS)
if CDP:
    for dag_name, config in get_config(VALIDATION_CONFIG_FILE)["validation_dags"].items():
        globals()[dag_name] = create_validation_dag(dag_name, config)
    daily_hist_dag = create_daily_historical_dag(DAG_CONFIGS)
