from pathlib import Path

import yaml

DEFAULT_SPARK_CONFIG = {
    "spark.dynamicAllocation.enabled": "true",
    "spark.dynamicAllocation.minExecutors": "5",
    "spark.dynamicAllocation.maxExecutors": "100",
    "spark.dynamicAllocation.initialExecutors": "10",
    "spark.sql.broadcastTimeout": "1800",
    "spark.sql.legacy.parquet.datetimeRebaseModeInWrite": "CORRECTED",
}


def get_config(file: str = "optima_dm_config.yml") -> dict:
    """Loads and parses a YAML configuration file from the DAG folder.

    Args:
        file: Relative filename of the YAML configuration to load.
            Defaults to 'optima_dm_config.yml'.

    Returns:
        dict: Parsed YAML configuration dictionary.
    """
    with (Path(__file__).parent.parent / file).open(encoding="utf-8") as stream:
        return yaml.safe_load(stream)


MWAA = get_config("optima_mwaa.yml")
if MWAA["profile"] not in ("spark-app", "cdp"):
    raise ValueError("optima_mwaa.yml profile must be spark-app or cdp")

CUSTOM_AMI_ID = MWAA.get("custom_ami_id")
INSTANCES = {
    "Ec2SubnetId": MWAA["subnet_id"],
    "InstanceGroups": [
        {
            "Name": "Master",
            "Market": "ON_DEMAND",
            "InstanceRole": "MASTER",
            "InstanceType": "m5.xlarge",
            "InstanceCount": 1,
        },
        {
            "Name": "Core",
            "Market": "SPOT",
            "InstanceRole": "CORE",
            "InstanceType": "m5.xlarge",
            "InstanceCount": 1,
        },
    ],
    "KeepJobFlowAliveWhenNoSteps": True,
    "TerminationProtected": False,
}
