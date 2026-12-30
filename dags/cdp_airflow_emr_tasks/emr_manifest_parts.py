from cdp_airflow_optima_dm_utils.config import MWAA


def _default_configurations_template_part() -> list:
    """Select the interpreter installed by the bootstrap action for spark-app."""
    python = "/opt/optima/bin/python3.8" if MWAA["profile"] == "spark-app" else "/usr/bin/python3"
    return [
        {
            "Classification": classification,
            "Properties": {
                "hive.metastore.client.factory.class": "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory"
            },
        }
        for classification in ("hive-site", "spark-hive-site")
    ] + [
        {
            "Classification": "spark-env",
            "Configurations": [{"Classification": "export", "Properties": {"PYSPARK_PYTHON": python}}],
        }
    ]
